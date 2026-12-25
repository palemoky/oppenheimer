package service

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc/codes"

	"github.com/palemoky/oppenheimer/api/eventx"
	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/idgen"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/stockgate"
	"github.com/palemoky/oppenheimer/pkg/testredis"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// 领券第二版的测试（设计文档 8b（五），ADR-0072）。闸门对着真的 Redis；Kafka 用 queue 代替：
// 受理发出去的消息留在内存里，测试决定什么时候把它们交给落库（land），这样“放行了还没落库”是一个可以停住的时刻。

// queue 是假的 kafkax.Sender。
type queue struct {
	mu   sync.Mutex
	recs []kafkax.Record
	// fail 不为 nil 时 Send 返回它，消息不进队列；drop 为真时 Send 说成功、消息却丢掉（进程在放行之后、发出之前崩溃）。
	fail error
	drop bool
}

func (q *queue) Send(_ context.Context, recs ...kafkax.Record) ([]error, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.fail != nil {
		errs := make([]error, len(recs))
		for i := range errs {
			errs[i] = q.fail
		}
		return errs, q.fail
	}
	if !q.drop {
		q.recs = append(q.recs, recs...)
	}
	return make([]error, len(recs)), nil
}

// take 取走队列里的全部消息。
func (q *queue) take() []kafkax.Message {
	q.mu.Lock()
	defer q.mu.Unlock()
	msgs := make([]kafkax.Message, len(q.recs))
	for i, r := range q.recs {
		msgs[i] = kafkax.Message{Topic: r.Topic, Partition: r.Partition, Key: r.Key, Value: r.Value}
	}
	q.recs = nil
	return msgs
}

func (q *queue) set(fail error, drop bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.fail, q.drop = fail, drop
}

type gatedEnv struct {
	*env
	rdb    redis.UniversalClient
	prefix string
	gate   *stockgate.Gate
	q      *queue
}

func newGatedEnv(t *testing.T, backlog stockgate.BacklogLimit) *gatedEnv {
	t.Helper()
	client, prefix := testredis.New(t)
	single, ok := client.(*redis.Client)
	if !ok {
		t.Fatalf("test redis client is %T, want *redis.Client", client)
	}
	// 读写超时放长。默认的 1 秒正好等于丢包后的初始重传时间：连接池里的连接在第一次使用时才握手，
	// 本机到 Redis 的端口转发停顿 1 秒就报 i/o timeout，而且 go-redis 不重试握手的超时。
	rdb := single.WithTimeout(5 * time.Second)
	// WithRequestTime：占用的年龄按测试的时钟算，回收任务的宽限期才能用 setNow 走过去。
	g := &gatedEnv{rdb: rdb, prefix: prefix, gate: stockgate.New(rdb, prefix, stockgate.WithRequestTime()), q: &queue{}}
	g.env = newEnvWith(t, WithGate(g.gate, g.q, GateConfig{Topic: eventx.TopicCouponClaims, Backlog: backlog, Timeout: 10 * time.Second}))
	return g
}

// gatedBatch 建一个现在可以领的 gated 批次。
func (g *gatedEnv) gatedBatch(t *testing.T, total int64, perUser int32) int64 {
	t.Helper()
	id, err := g.store.CreateBatch(t.Context(), store.Batch{
		TemplateID: g.template(t, fixed20), Total: total, PerUserLimit: perUser,
		ClaimFrom: t0.Add(-time.Hour), ClaimUntil: t0.Add(time.Hour), Gated: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// land 把队列里的消息交给落库，一个分区一批，各分区并行（和消费者一样）。
func (g *gatedEnv) land(t *testing.T) landStats {
	t.Helper()
	return g.landMsgs(t, g.q.take())
}

func (g *gatedEnv) landMsgs(t *testing.T, msgs []kafkax.Message) landStats {
	t.Helper()
	byPartition := map[int32][]kafkax.Message{}
	for _, m := range msgs {
		byPartition[m.Partition] = append(byPartition[m.Partition], m)
	}
	var (
		mu    sync.Mutex
		total landStats
		wg    sync.WaitGroup
	)
	for _, batch := range byPartition {
		wg.Go(func() {
			st, err := g.svc.handleClaims(t.Context(), batch)
			if err != nil {
				t.Errorf("land: %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			total.landed += st.landed
			total.lost += st.lost
		})
	}
	wg.Wait()
	return total
}

// wipe 删掉闸门在 Redis 里的全部数据。
func (g *gatedEnv) wipe(t *testing.T) {
	t.Helper()
	iter := g.rdb.Scan(t.Context(), 0, g.prefix+"*", 1000).Iterator()
	for iter.Next(t.Context()) {
		if err := g.rdb.Del(t.Context(), iter.Val()).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if err := iter.Err(); err != nil {
		t.Fatal(err)
	}
}

func (g *gatedEnv) coupons(t *testing.T, batch int64) (n int) {
	t.Helper()
	if err := g.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM user_coupon WHERE batch_id = ?`, batch).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// checkBooks 核对一个批次的账：库里的张数、各 slot 的已领数之和都是 want；全局分出去的等于各 slot 的配额之和，不超过总量；
// 闸门里没有留下占用。
func (g *gatedEnv) checkBooks(t *testing.T, batch int64, want int) {
	t.Helper()
	if n := g.coupons(t, batch); n != want {
		t.Errorf("%d coupons in the database, want %d", n, want)
	}
	b, _, err := g.store.GetBatch(t.Context(), batch)
	if err != nil {
		t.Fatal(err)
	}
	var quota, claimed int64
	for slot := range g.store.Slots() {
		q, _, err := g.store.GetSlotQuota(t.Context(), slot, batch)
		if err != nil {
			t.Fatal(err)
		}
		global, err := g.store.GlobalSlotQuota(t.Context(), batch, slot)
		if err != nil {
			t.Fatal(err)
		}
		if q.Quota > global || q.Claimed > q.Quota {
			t.Errorf("slot %d: quota %d (global %d), claimed %d", slot, q.Quota, global, q.Claimed)
		}
		quota += global
		claimed += q.Claimed
	}
	if claimed != int64(want) || quota != b.Allocated || b.Allocated > b.Total {
		t.Errorf("claimed %d (want %d), slot quotas %d, allocated %d, total %d", claimed, want, quota, b.Allocated, b.Total)
	}
	unclaimed, held, err := g.gate.Queued(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if unclaimed != 0 || held != 0 {
		t.Errorf("gate still has %d unclaimed and %d claimed holds", unclaimed, held)
	}
}

func sameCoupon(t *testing.T, got, want *couponv1.UserCoupon) {
	t.Helper()
	if got.GetUserCouponId() != want.GetUserCouponId() || !got.GetClaimTime().AsTime().Equal(want.GetClaimTime().AsTime()) ||
		!got.GetValidFrom().AsTime().Equal(want.GetValidFrom().AsTime()) || !got.GetValidUntil().AsTime().Equal(want.GetValidUntil().AsTime()) ||
		got.GetStatus() != want.GetStatus() || got.GetBatchId() != want.GetBatchId() {
		t.Errorf("coupon = %v, want %v", got, want)
	}
}

// 受理时答的券、落库之前重放答的券、落库之后重放答的券、库里的券是同一张。
func TestGatedClaim(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	batch := g.gatedBatch(t, 10, 1)

	first := g.mustClaim(t, 7, batch, "k")
	if first.GetStatus() != couponv1.UserCouponStatus_USER_COUPON_STATUS_AVAILABLE {
		t.Errorf("status = %v", first.GetStatus())
	}
	if n := g.coupons(t, batch); n != 0 {
		t.Fatalf("%d coupons in the database before landing", n)
	}
	sameCoupon(t, g.mustClaim(t, 7, batch, "k"), first)

	if st := g.land(t); st.landed != 1 || st.lost != 0 {
		t.Fatalf("land = %+v", st)
	}
	g.checkBooks(t, batch, 1)
	sameCoupon(t, g.mustClaim(t, 7, batch, "k"), first)
	list, err := g.svc.ListUserCoupons(t.Context(), &couponv1.ListUserCouponsRequest{UserId: 7})
	if err != nil || len(list.GetCoupons()) != 1 {
		t.Fatalf("list = %v, %v", list, err)
	}
	sameCoupon(t, list.GetCoupons()[0], first)

	// 重放不产生新的消息（占用已经结清，券从库里读）。同一个键用在另一个批次上被认出来。
	if msgs := g.q.take(); len(msgs) != 0 {
		t.Errorf("replay after landing queued %d messages", len(msgs))
	}
	_, err = g.claim(t.Context(), 7, g.gatedBatch(t, 10, 1), "k")
	wantErr(t, err, codes.AlreadyExists, errx.ReasonIdempotencyKeyReused)
	_, err = g.claim(t.Context(), 7, batch, "k2")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponClaimLimitReached)
}

// 300 个人同时抢 50 张：闸门正好放行 50 个，其余的得到“领完了”；落库之后库里正好 50 张，没有人丢。
// 放行的 50 个人落在哪个 slot 是随机的，配额要多少给多少，所以没有哪个 slot 要不到（设计文档的 4.2）。
func TestGatedConcurrentNoOversell(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	g.noRetry()
	const total, users = 50, 300
	batch := g.gatedBatch(t, total, 1)

	var ok, soldOut atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for u := range users {
		wg.Go(func() {
			<-start
			_, err := g.claim(t.Context(), int64(u+1), batch, "k")
			switch {
			case err == nil:
				ok.Add(1)
			case errx.Is(err, errx.ReasonCouponSoldOut):
				soldOut.Add(1)
			default:
				t.Errorf("user %d: unexpected error %v", u+1, err)
			}
		})
	}
	close(start)
	wg.Wait()
	if ok.Load() != total || soldOut.Load() != users-total {
		t.Fatalf("%d admitted, %d sold out; want %d, %d", ok.Load(), soldOut.Load(), total, users-total)
	}
	if st := g.land(t); st.landed != total || st.lost != 0 {
		t.Errorf("land = %+v, want %d landed and none lost", st, total)
	}
	g.checkBooks(t, batch, total)
	b, _, err := g.store.GetBatch(t.Context(), batch)
	if err != nil {
		t.Fatal(err)
	}
	if b.Allocated != total {
		t.Errorf("allocated = %d, want exactly %d: quota must be granted in the size that lands", b.Allocated, total)
	}
}

// 一个用户用 40 个不同的键同时领，上限 3 张：闸门正好放行 3 次。
func TestGatedConcurrentPerUserLimit(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	batch := g.gatedBatch(t, 100, 3)
	var ok, limited atomic.Int64
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Go(func() {
			_, err := g.claim(t.Context(), 7, batch, "k"+strconv.Itoa(i))
			switch {
			case err == nil:
				ok.Add(1)
			case errx.Is(err, errx.ReasonCouponClaimLimitReached):
				limited.Add(1)
			default:
				t.Errorf("unexpected error %v", err)
			}
		})
	}
	wg.Wait()
	if ok.Load() != 3 || limited.Load() != 37 {
		t.Fatalf("%d admitted, %d limited", ok.Load(), limited.Load())
	}
	if st := g.land(t); st.landed != 3 || st.lost != 0 {
		t.Errorf("land = %+v", st)
	}
	g.checkBooks(t, batch, 3)
}

// 同一个用户、同一个键同时来 20 次：都成功，是同一张券，库里只有一张。
// 重放遇到还没被认领的占用会把消息再发一遍，所以消息可能不止一条，落库认得出来。
func TestGatedConcurrentSameKey(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	batch := g.gatedBatch(t, 100, 1)
	ids := make([]int64, 20)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() {
			c, err := g.claim(t.Context(), 7, batch, "k")
			if err != nil {
				t.Errorf("claim: %v", err)
			}
			ids[i] = c.GetUserCouponId()
		})
	}
	wg.Wait()
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("coupon ids differ: %v", ids)
		}
	}
	if st := g.land(t); st.landed != 1 || st.lost != 0 {
		t.Errorf("land = %+v", st)
	}
	g.checkBooks(t, batch, 1)
}

// 落库的每一步之后崩溃、消息重新投递，结果都一样：券一张、配额不多分。
func TestGatedLandingIsRedeliverable(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	batch := g.gatedBatch(t, 10, 1)
	c := g.mustClaim(t, 7, batch, "k")
	msgs := g.q.take()
	slot := g.store.SlotOfUser(7)

	// 认领之后崩溃：占用留在“已认领”里。
	if _, held, err := g.gate.Claim(t.Context(), c.GetUserCouponId(), t0); err != nil || !held {
		t.Fatalf("claim hold: %v, %v", held, err)
	}
	// 全局库分了配额、落库的事务没有提交时崩溃。
	if _, _, err := g.store.GrantUpTo(t.Context(), batch, slot, 1); err != nil {
		t.Fatal(err)
	}
	if st := g.landMsgs(t, msgs); st.landed != 1 || st.lost != 0 {
		t.Fatalf("land = %+v", st)
	}
	g.checkBooks(t, batch, 1)

	// 整批再投递一次：占用已经结清，券在库里，什么都不该变。
	if st := g.landMsgs(t, msgs); st.landed != 0 || st.lost != 0 {
		t.Errorf("redelivery = %+v, want nothing", st)
	}
	g.checkBooks(t, batch, 1)
	if b, _, _ := g.store.GetBatch(t.Context(), batch); b.Allocated != 1 {
		t.Errorf("allocated = %d after redelivery, want 1", b.Allocated)
	}
}

// 同一批里同一张券的消息出现两次（受理时的重放会把消息再发一遍），以及一个人在一批里领到两张。
// 一批是几条多行语句，同一批里前后两条之间的关系要在内存里认出来：逐条发语句的那一版在每人限领不止 1 张时，
// 两条都去插入，第二条撞唯一键，整批被当成数据错误。
func TestGatedLandingRepeatsWithinOneBatch(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	batch := g.gatedBatch(t, 10, 3)
	first := g.mustClaim(t, 7, batch, "a")
	sameCoupon(t, g.mustClaim(t, 7, batch, "a"), first) // 占用还没认领：重放把消息再发一遍
	g.mustClaim(t, 7, batch, "b")
	msgs := g.q.take()
	if len(msgs) != 3 {
		t.Fatalf("%d messages queued, want 3 (the replay resends)", len(msgs))
	}
	if st := g.landMsgs(t, msgs); st.landed != 2 || st.lost != 0 {
		t.Fatalf("land = %+v, want 2 landed", st)
	}
	g.checkBooks(t, batch, 2)
	// 已领数是 2，不是 3：还能再领一张，再多就到上限了。
	g.mustClaim(t, 7, batch, "c")
	if st := g.land(t); st.landed != 1 || st.lost != 0 {
		t.Fatalf("third coupon: land = %+v", st)
	}
	_, err := g.claim(t.Context(), 7, batch, "d")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponClaimLimitReached)
	g.checkBooks(t, batch, 3)
}

// Redis 丢了一个幂等键，同一个键被放行了两次，两条消息落在同一批里：写前一张，后一张是“这个键已经有券了”。
func TestGatedLandingSameKeyTwoCouponsInOneBatch(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	batch := g.gatedBatch(t, 10, 3)
	first := g.mustClaim(t, 7, batch, "k")
	if n, err := g.rdb.Del(t.Context(), g.prefix+"gate:idem:7:k").Result(); err != nil || n != 1 {
		t.Fatalf("delete idempotency key: %d, %v", n, err)
	}
	second := g.mustClaim(t, 7, batch, "k")
	if second.GetUserCouponId() == first.GetUserCouponId() {
		t.Fatal("the gate still recognised the key")
	}
	if st := g.land(t); st.landed != 1 || st.lost != 1 {
		t.Fatalf("land = %+v, want 1 landed and 1 lost", st)
	}
	g.checkBooks(t, batch, 1)
	// 键被指回了写进去的那一张。
	sameCoupon(t, g.mustClaim(t, 7, batch, "k"), first)
	if msgs := g.q.take(); len(msgs) != 0 {
		t.Errorf("replay of a landed coupon queued %d messages", len(msgs))
	}
}

// lostReply 让闸门的受理脚本在 Redis 里照常执行，回复却“丢了”：调用方看到的是超时。
type lostReply struct{ on atomic.Bool }

func (*lostReply) DialHook(next redis.DialHook) redis.DialHook { return next }
func (*lostReply) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *lostReply) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if n := cmd.Name(); (n == "evalsha" || n == "eval") && h.on.CompareAndSwap(true, false) {
			err = errors.New("i/o timeout (reply dropped by the test)")
			cmd.SetErr(err)
		}
		return err
	}
}

// 受理时闸门调用超时、其实执行了：过一会儿核对到占用还在，把消息补发出去，这张券照常落库；
// 用户带同一个键重试拿到的是同一张。没有这一步时，这笔占用要等回收任务，过载时成堆的这种占用会触发背压（C1）。
func TestGatedAdmissionWithLostReplyIsFinished(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	g.svc.unknownDelay = 0
	hook := &lostReply{}
	g.rdb.AddHook(hook)
	batch := g.gatedBatch(t, 10, 1)
	g.mustClaim(t, 6, batch, "warm") // 批次装进闸门

	hook.on.Store(true)
	_, err := g.claim(t.Context(), 7, batch, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponUnavailable)
	g.svc.unknown.Wait()
	if st := g.land(t); st.landed != 2 || st.lost != 0 {
		t.Fatalf("land = %+v, want the warm-up claim and the finished one", st)
	}
	g.checkBooks(t, batch, 2)
	// 重试是重放：同一张券，已经在库里，不再发消息。
	c := g.mustClaim(t, 7, batch, "k")
	if msgs := g.q.take(); len(msgs) != 0 {
		t.Errorf("replay queued %d messages", len(msgs))
	}
	got, found, err := g.store.GetUserCoupon(t.Context(), 7, c.GetUserCouponId())
	if err != nil || !found || !got.ClaimedAt.Equal(c.GetClaimTime().AsTime()) {
		t.Errorf("landed coupon = %+v (found %v, err %v), replay answered %v", got, found, err, c)
	}
}

// 重试先到（重放把消息发了），核对后到：消息多发一遍，落库只写一张，没有人丢券。
// 这是选“补发”而不选“归还”的那个次序：归还的话，重放发出去的那条消息会认领不到占用。
func TestGatedAdmissionWithLostReplyRacesTheRetry(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	g.svc.unknownDelay = 200 * time.Millisecond
	hook := &lostReply{}
	g.rdb.AddHook(hook)
	batch := g.gatedBatch(t, 10, 1)
	g.mustClaim(t, 6, batch, "warm")
	g.land(t)

	hook.on.Store(true)
	_, err := g.claim(t.Context(), 7, batch, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponUnavailable)
	retried := g.mustClaim(t, 7, batch, "k") // 重放：占用在、没被认领，补发消息并答 200
	g.svc.unknown.Wait()
	msgs := g.q.take()
	if len(msgs) != 2 {
		t.Fatalf("%d messages queued, want 2 (the replay's and the follow-up's)", len(msgs))
	}
	if st := g.landMsgs(t, msgs); st.landed != 1 || st.lost != 0 {
		t.Fatalf("land = %+v, want 1 landed and nobody lost", st)
	}
	g.checkBooks(t, batch, 2)
	sameCoupon(t, g.mustClaim(t, 7, batch, "k"), retried)
}

// 闸门调用出错而且确实没有执行：核对不到占用，什么都不发。
func TestGatedAdmissionThatNeverRanIsLeftAlone(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	batch := g.gatedBatch(t, 10, 1)
	c := g.svc.mint(store.Batch{ID: batch}, store.Template{}, 7, 922697686360391687, "k", t0)
	g.svc.resolveUnknownAdmission(t.Context(), c)
	if msgs := g.q.take(); len(msgs) != 0 {
		t.Errorf("%d messages queued for a hold that does not exist", len(msgs))
	}
}

// 事务提交之后、结清之前崩溃：重新投递时认出券已经在库里，只把占用结清，不多要配额。
func TestGatedLandingSettlesAfterCrashBeforeSettle(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	batch := g.gatedBatch(t, 10, 1)
	g.mustClaim(t, 7, batch, "k")
	msgs := g.q.take()

	// 让结清失败：落库的事务照常提交，之后闸门“坏了”。
	ev, err := eventx.UnmarshalCouponClaim(msgs[0].Value)
	if err != nil {
		t.Fatal(err)
	}
	l, err := g.svc.landingOf(t.Context(), ev)
	if err != nil {
		t.Fatal(err)
	}
	slot := g.store.SlotOfUser(7)
	if _, held, err := g.gate.Claim(t.Context(), l.coupon.ID, t0); err != nil || !held {
		t.Fatalf("claim hold: %v, %v", held, err)
	}
	if err := g.store.InSlotTx(t.Context(), slot, func(tx *store.Tx) error { return landTx(t.Context(), tx, []*landing{l}, g.svc.grantUpTo) }); err != nil {
		t.Fatal(err)
	}
	if _, claimed, _ := g.gate.Queued(t.Context()); claimed != 1 {
		t.Fatalf("%d claimed holds before redelivery, want 1", claimed)
	}

	if st := g.landMsgs(t, msgs); st.landed != 0 || st.lost != 0 {
		t.Errorf("redelivery = %+v, want nothing new", st)
	}
	g.checkBooks(t, batch, 1)
	if b, _, _ := g.store.GetBatch(t.Context(), batch); b.Allocated != 1 {
		t.Errorf("allocated = %d, want 1", b.Allocated)
	}
}

// 发消息失败：受理被撤销，用户得到“暂时不可用”，这一张回到闸门；带同一个键重试是一次全新的受理。
func TestGatedSendFailureUndoesAdmission(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	batch := g.gatedBatch(t, 1, 1)
	g.q.set(errors.New("broker down"), false)
	_, err := g.claim(t.Context(), 7, batch, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponUnavailable)

	g.q.set(nil, false)
	g.mustClaim(t, 7, batch, "k")
	if st := g.land(t); st.landed != 1 || st.lost != 0 {
		t.Errorf("land = %+v", st)
	}
	g.checkBooks(t, batch, 1)
}

// 放行之后、发消息之前崩溃：占用没有消息。宽限期之前重放会把消息补发出去；
// 没有人重放的，过了宽限期被回收，这一张和这个用户的名额都回到闸门。
func TestGatedReaperReturnsOrphans(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	batch := g.gatedBatch(t, 2, 1)
	reaper, err := NewGateReaper(g.svc, GateReaperConfig{})
	if err != nil {
		t.Fatal(err)
	}

	g.q.set(nil, true)
	g.mustClaim(t, 7, batch, "k") // 这个人以为领到了，消息没有发出去
	g.mustClaim(t, 8, batch, "k")
	g.q.set(nil, false)

	// 用户 8 在宽限期之内重试：占用还没被认领，消息补发。
	g.mustClaim(t, 8, batch, "k")
	if n := reaper.RunOnce(t.Context()); n != 0 {
		t.Fatalf("reaped %d holds within the grace period", n)
	}
	_, err = g.claim(t.Context(), 9, batch, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponSoldOut)

	g.setNow(t0.Add(DefaultGateReapGrace + time.Second))
	// 用户 8 的消息这时才被消费（排了超过宽限期）也没有关系的前提是它先被认领；这里先落库再回收。
	if st := g.land(t); st.landed != 1 || st.lost != 0 {
		t.Fatalf("land = %+v", st)
	}
	if n := reaper.RunOnce(t.Context()); n != 1 {
		t.Fatalf("reaped %d holds, want 1 (user 7's orphan)", n)
	}
	// 用户 7 的那一张回来了，别人可以领；用户 7 自己带同一个键再来也是一次全新的受理。
	g.mustClaim(t, 9, batch, "k")
	_, err = g.claim(t.Context(), 7, batch, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponSoldOut)
	if st := g.land(t); st.landed != 1 || st.lost != 0 {
		t.Fatalf("land = %+v", st)
	}
	g.checkBooks(t, batch, 2)
}

// 回收和落库抢同一批占用（都过了宽限期）：每一笔要么被落库认领并写进库里，要么被回收还给闸门，不会两样都发生。
// 被回收的那些人得到过 200，落库时记成丢失。最后闸门里剩的数加上库里的张数正好是总量。
func TestGatedReaperRacesLanding(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	const total = 200
	batch := g.gatedBatch(t, total, 1)
	reaper, err := NewGateReaper(g.svc, GateReaperConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for u := range total {
		g.mustClaim(t, int64(u+1), batch, "k")
	}
	g.setNow(t0.Add(DefaultGateReapGrace + time.Second))

	var (
		wg       sync.WaitGroup
		returned int
		st       landStats
	)
	wg.Go(func() { returned = reaper.RunOnce(t.Context()) })
	wg.Go(func() { st = g.land(t) })
	wg.Wait()

	if st.landed+returned != total || st.lost != returned {
		t.Errorf("landed %d, reaped %d, lost %d; want landed + reaped = %d and lost = reaped", st.landed, returned, st.lost, total)
	}
	g.checkBooks(t, batch, st.landed)
	stock, _, err := g.gate.Stock(t.Context(), batch)
	if err != nil {
		t.Fatal(err)
	}
	if stock.Avail != int64(returned) || stock.Held != 0 {
		t.Errorf("gate has %d available and %d held, want %d and 0", stock.Avail, stock.Held, returned)
	}
	t.Logf("landed %d, reaped %d", st.landed, returned)
}

// downService 返回另一个“副本”：闸门、时钟、全局库和 g 的一样，分片库却连不上（地址上没有人听）。
// 它落库的每一批都在写库那一步失败，像断库时的消费者。
func (g *gatedEnv) downService(t *testing.T, backlog stockgate.BacklogLimit) *Service {
	t.Helper()
	dead := make([]*sql.DB, testShardDBs)
	for i := range dead {
		db, err := sql.Open("mysql", "nobody@tcp(127.0.0.1:1)/nothing?timeout=500ms")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		dead[i] = db
	}
	st, err := store.New(g.global, dead)
	if err != nil {
		t.Fatal(err)
	}
	gen, err := idgen.New(2)
	if err != nil {
		t.Fatal(err)
	}
	svc := New(st, gen, slog.New(slog.NewTextHandler(t.Output(), nil)),
		WithClock(func() time.Time { return *g.now.Load() }),
		WithGate(g.gate, g.q, GateConfig{Topic: eventx.TopicCouponClaims, Backlog: backlog, Timeout: 10 * time.Second}))
	svc.txRetry.MaxAttempts = 1
	return svc
}

// behind 报告闸门里“落库跟不上”的记号是不是在最近一分钟之内。
func (g *gatedEnv) behind(t *testing.T) bool {
	t.Helper()
	b, err := g.gate.LandingBehindWithin(t.Context(), g.svc.now(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// byPartition 把消息按分区分开，分区号从小到大。
func byPartition(msgs []kafkax.Message) [][]kafkax.Message {
	m := map[int32][]kafkax.Message{}
	for _, msg := range msgs {
		m[msg.Partition] = append(m[msg.Partition], msg)
	}
	out := make([][]kafkax.Message, 0, len(m))
	for _, p := range slices.Sorted(maps.Keys(m)) {
		out = append(out, m[p])
	}
	return out
}

// 断库（2026-12-22 的实验的缩小版）：放行了 40 个人，落库的消费者连不上库，一直在重试手里那一批。
// 过了宽限期，回收任务不能把排在后面的占用当成孤儿还掉：这些人都得到过 200。库恢复之后全部落进去，一个不丢。
// 落库不再报告之后再过一段，真正的孤儿照样被回收。
func TestGatedReaperWaitsWhileLandingFails(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	const users = 40
	batch := g.gatedBatch(t, users+1, 1)
	reaper, err := NewGateReaper(g.svc, GateReaperConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for u := range users {
		g.mustClaim(t, int64(u+1), batch, "k")
	}
	// 另有一个真正的孤儿：放行了、消息没有发出去。
	g.q.set(nil, true)
	g.mustClaim(t, 999, batch, "k")
	g.q.set(nil, false)

	parts := byPartition(g.q.take())
	if len(parts) < 2 {
		t.Fatalf("%d users landed in %d partitions, the test needs at least 2", users, len(parts))
	}
	down := g.downService(t, stockgate.BacklogLimit{})
	// 消费者卡在第一个分区的那一批上，每隔一会儿重试一次；别的分区的消息排在后面，没有人认领。
	retry := func() {
		t.Helper()
		if err := down.HandleClaims(t.Context(), parts[0]); err == nil {
			t.Fatal("landing against unreachable shard databases succeeded")
		}
	}
	retry()
	for _, after := range []time.Duration{20 * time.Second, 40 * time.Second, DefaultGateReapGrace + time.Second, 3 * time.Minute} {
		g.setNow(t0.Add(after))
		retry()
		if n := reaper.RunOnce(t.Context()); n != 0 {
			t.Fatalf("%v into the outage the reaper returned %d holds of users who had been told they got a coupon", after, n)
		}
	}

	// 库恢复：消息按原样落库，包括卡住的那一批（已经认领过，再认领一次没有关系）。
	var st landStats
	for _, msgs := range parts {
		one, err := g.svc.handleClaims(t.Context(), msgs)
		if err != nil {
			t.Fatal(err)
		}
		st.landed += one.landed
		st.lost += one.lost
	}
	if st.landed != users || st.lost != 0 {
		t.Fatalf("after the outage landed %d and lost %d, want %d and 0", st.landed, st.lost, users)
	}
	// 落库刚恢复，回收任务还在等；最后一次失败之后过了宽限期，孤儿（只有用户 999 的那一个）才被回收。
	if n := reaper.RunOnce(t.Context()); n != 0 {
		t.Fatalf("reaped %d holds right after the landing recovered", n)
	}
	g.setNow(t0.Add(3*time.Minute + DefaultGateReapGrace + time.Second))
	if n := reaper.RunOnce(t.Context()); n != 1 {
		t.Fatalf("reaped %d holds once the landing had been quiet for the grace period, want 1 (the orphan)", n)
	}
	g.checkBooks(t, batch, users)
}

// 落库没有失败，只是慢（消费者停了一阵又起来）：它刚落的消息已经排了超过背压许诺的等待，说明后面排着的只会更久。
// 回收任务这时也不回收；积压消化完、落库安静下来之后才回收。
func TestGatedReaperWaitsWhileLandingDrainsBacklog(t *testing.T) {
	backlog := stockgate.BacklogLimit{MaxWait: DefaultGateReapGrace / 2, MaxStale: 1000}
	g := newGatedEnv(t, backlog)
	const users = 40
	batch := g.gatedBatch(t, users, 1)
	reaper, err := NewGateReaper(g.svc, GateReaperConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for u := range users {
		g.mustClaim(t, int64(u+1), batch, "k")
	}
	parts := byPartition(g.q.take())
	if len(parts) < 2 {
		t.Fatalf("%d users landed in %d partitions, the test needs at least 2", users, len(parts))
	}

	// 排得不久的消息不算跟不上。
	g.setNow(t0.Add(backlog.MaxWait - time.Second))
	if err := g.svc.HandleClaims(t.Context(), parts[0]); err != nil {
		t.Fatal(err)
	}
	if g.behind(t) {
		t.Fatal("landing messages that waited less than MaxWait marked the landing as behind")
	}

	// 过了宽限期才轮到第二个分区：它的消息排了一分多钟。落完这一批，剩下的分区还没有人认领。
	g.setNow(t0.Add(DefaultGateReapGrace + time.Second))
	if err := g.svc.HandleClaims(t.Context(), parts[1]); err != nil {
		t.Fatal(err)
	}
	if !g.behind(t) {
		t.Fatal("landing messages that waited longer than MaxWait did not mark the landing as behind")
	}
	if n := reaper.RunOnce(t.Context()); n != 0 {
		t.Fatalf("reaped %d queued holds while the landing was working through its backlog", n)
	}
	for _, msgs := range parts[2:] {
		if err := g.svc.HandleClaims(t.Context(), msgs); err != nil {
			t.Fatal(err)
		}
	}
	g.setNow(t0.Add(2*DefaultGateReapGrace + 2*time.Second))
	if n := reaper.RunOnce(t.Context()); n != 0 {
		t.Fatalf("reaped %d holds after everything had landed", n)
	}
	g.checkBooks(t, batch, users)
}

// 只有“重试可能成功”的失败才记成跟不上：数据本身不对的（进死信，分区照常往下走）和自己被取消的不记。
func TestHandleClaimsMarksBehindOnlyForRetryableFailures(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	batch := g.gatedBatch(t, 10, 1)
	g.mustClaim(t, 1, batch, "k")
	msgs := g.q.take()
	down := g.downService(t, stockgate.BacklogLimit{})

	err := g.svc.HandleClaims(t.Context(), []kafkax.Message{{Value: []byte("not a claim")}})
	if !kafkax.IsPermanent(err) {
		t.Fatalf("garbage message: err = %v, want a permanent error", err)
	}
	if g.behind(t) {
		t.Error("a permanent error marked the landing as behind")
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := down.HandleClaims(ctx, msgs); err == nil {
		t.Fatal("landing with a cancelled context succeeded")
	}
	if g.behind(t) {
		t.Error("a cancelled landing marked the landing as behind")
	}

	if err := down.HandleClaims(t.Context(), msgs); err == nil || kafkax.IsPermanent(err) {
		t.Fatalf("landing against unreachable shard databases: err = %v, want a retryable error", err)
	}
	if !g.behind(t) {
		t.Error("a failed landing did not mark the landing as behind")
	}
}

// Redis 的数据整个没了（放行了 20 个、还没落库）：批次重新装载，又放行 20 个。
// 先放行的 20 个的占用没有了，落库时丢掉、记成丢失；库里正好 20 张，不超发。
func TestGatedRedisWipedBeforeLanding(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	const total = 20
	batch := g.gatedBatch(t, total, 1)
	for u := range total {
		g.mustClaim(t, int64(u+1), batch, "k")
	}
	g.wipe(t)
	for u := range total {
		g.mustClaim(t, int64(1000+u), batch, "k")
	}
	_, err := g.claim(t.Context(), 5000, batch, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponSoldOut)

	st := g.land(t)
	if st.landed != total || st.lost != total {
		t.Errorf("land = %+v, want %d landed and %d lost", st, total, total)
	}
	g.checkBooks(t, batch, total)
}

// Redis 丢了数据之后，库是最后一道。三种多放各试一次，每一种被拒之后闸门里的偏差都要变小，而不是原样还回去：
//
//   - 用户的已领数没了：到了上限的人又被放行。库拒绝；这一张回到闸门给别人，这个用户不能再被放行。
//   - 幂等键没了：同一个键被当成新的请求放行。库拒绝；键指回原来的那张券。
//   - 数量偏大：没有货了还放行。库拒绝；数量不加回去，下一个人得到“领完了”。
func TestGatedDatabaseIsTheLastLine(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	batch := g.gatedBatch(t, 3, 1)
	first := g.mustClaim(t, 7, batch, "k")
	g.mustClaim(t, 8, batch, "k")
	if st := g.land(t); st.landed != 2 {
		t.Fatalf("land = %+v", st)
	}

	g.wipe(t) // 重新装载时数量是 3 - 2 = 1，是对的；每个人的已领数和幂等键没有了

	// 用户 8 换一个键：闸门放行，库说到上限了。
	g.mustClaim(t, 8, batch, "k2")
	if st := g.land(t); st.landed != 0 || st.lost != 1 {
		t.Fatalf("user limit: land = %+v", st)
	}
	_, err := g.claim(t.Context(), 8, batch, "k3")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponClaimLimitReached)

	// 用户 7 带原来的键重放：闸门不认识这个键，当成新的放行（答的是一张新券号，这是丢数据的代价）；库说这个键已经有券了。
	again := g.mustClaim(t, 7, batch, "k")
	if again.GetUserCouponId() == first.GetUserCouponId() {
		t.Fatal("the wiped gate recognised the old key")
	}
	if st := g.land(t); st.landed != 0 || st.lost != 1 {
		t.Fatalf("duplicate key: land = %+v", st)
	}
	sameCoupon(t, g.mustClaim(t, 7, batch, "k"), first)

	// 剩下的一张还在：上面两次被拒都把数量还回去了。
	g.mustClaim(t, 9, batch, "k")
	if st := g.land(t); st.landed != 1 || st.lost != 0 {
		t.Fatalf("last coupon: land = %+v", st)
	}

	// 数量偏大：库里 3 张都发完了，闸门却以为还有 1 张。
	if _, err := g.rdb.HSet(t.Context(), g.prefix+"gate:sku:"+strconv.FormatInt(batch, 10), "avail", 1).Result(); err != nil {
		t.Fatal(err)
	}
	g.mustClaim(t, 10, batch, "k")
	if st := g.land(t); st.landed != 0 || st.lost != 1 {
		t.Fatalf("no stock: land = %+v", st)
	}
	_, err = g.claim(t.Context(), 11, batch, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponSoldOut)
	// 用户 10 没有领到，再来不该被“到上限”挡住，而是“领完了”。
	_, err = g.claim(t.Context(), 10, batch, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponSoldOut)
	g.checkBooks(t, batch, 3)
}

// 领取时间过了之后只答重放：还没落库的从闸门里答，落库之后的从库里答，没领过的是“不在领取时间”。
func TestGatedReplayAfterClaimWindow(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	batch := g.gatedBatch(t, 10, 1)
	first := g.mustClaim(t, 7, batch, "k")

	g.setNow(t0.Add(time.Hour + time.Second))
	sameCoupon(t, g.mustClaim(t, 7, batch, "k"), first)
	_, err := g.claim(t.Context(), 8, batch, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponBatchNotOpen)

	if st := g.land(t); st.landed != 1 || st.lost != 0 {
		t.Fatalf("land = %+v", st)
	}
	sameCoupon(t, g.mustClaim(t, 7, batch, "k"), first)
	// 幂等键过期之后（这里直接删掉）按幂等键读库。
	g.wipe(t)
	sameCoupon(t, g.mustClaim(t, 7, batch, "k"), first)
	g.checkBooks(t, batch, 1)
}

// 落库跟不上时回收任务不回收（ADR-0082），占用会活过宽限期。背压要照样数得到它们：还有一堆排了五分钟的占用没落，
// 就不该再往这个 slot 里放人。索引的保留时间取原来的“两倍宽限期加一轮”时数不到（2026-12-23 实验里的洞），
// 取 DefaultGateIndexHorizon 时数得到。
func TestGatedBacklogCountsHoldsKeptPastTheGrace(t *testing.T) {
	for _, tc := range []struct {
		name     string
		horizon  time.Duration
		admitted bool
	}{
		{"old horizon forgets them", 2*DefaultGateReapGrace + DefaultGateReapInterval, true},
		{"default horizon counts them", DefaultGateIndexHorizon, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newGatedEnv(t, stockgate.BacklogLimit{MaxWait: DefaultGateReapGrace / 2, MaxStale: 1, IndexHorizon: tc.horizon})
			batch := g.gatedBatch(t, 100, 1)
			// 先落一张，让落库有心跳：没有心跳时拒绝人的是背压的第三条，这里要看的是第二条。
			g.mustClaim(t, 9, batch, "k")
			if st := g.land(t); st.landed != 1 {
				t.Fatalf("land = %+v", st)
			}
			// 用户号低三位相同的在同一个 slot：8、16、24 排在一条队列里。
			for _, u := range []int64{8, 16, 24} {
				g.mustClaim(t, u, batch, "k")
			}
			g.setNow(t0.Add(5 * time.Minute))
			// 落库是活的，只是慢：五分钟后才落了这条队列里的第一张，还有两张排着。
			if st := g.landMsgs(t, g.q.take()[:1]); st.landed != 1 {
				t.Fatalf("land = %+v", st)
			}
			_, err := g.claim(t.Context(), 32, batch, "k")
			if tc.admitted {
				if err != nil {
					t.Fatalf("claim into a slot whose old holds fell out of the index: %v", err)
				}
				return
			}
			wantErr(t, err, codes.ResourceExhausted, errx.ReasonBacklogged)
		})
	}
}

// 背压按 slot 计数：一个 slot 的队列满了只拒绝会排进它的人。
func TestGatedBacklog(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{MaxQueue: 2})
	batch := g.gatedBatch(t, 100, 1)
	// 用户号低三位相同的在同一个 slot。
	g.mustClaim(t, 8, batch, "k")
	g.mustClaim(t, 16, batch, "k")
	_, err := g.claim(t.Context(), 24, batch, "k")
	wantErr(t, err, codes.ResourceExhausted, errx.ReasonBacklogged)
	g.mustClaim(t, 9, batch, "k") // 另一个 slot

	if st := g.land(t); st.landed != 3 {
		t.Fatalf("land = %+v", st)
	}
	g.mustClaim(t, 24, batch, "k")
	g.land(t)
	g.checkBooks(t, batch, 4)
}

// 闸门用不了、没有配、被开关关掉时，gated 的批次答降级错误，不改走第一版；direct 的批次不受影响。
func TestGatedUnavailable(t *testing.T) {
	dead := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 100 * time.Millisecond})
	t.Cleanup(func() { _ = dead.Close() })
	off := atomic.Bool{}
	e := newEnvWith(t, WithGate(stockgate.New(dead, "x:"), &queue{}, GateConfig{Topic: eventx.TopicCouponClaims, Off: off.Load}))
	tmpl := e.template(t, fixed20)
	gated, err := e.store.CreateBatch(t.Context(), store.Batch{
		TemplateID: tmpl, Total: 10, PerUserLimit: 1, ClaimFrom: t0.Add(-time.Hour), ClaimUntil: t0.Add(time.Hour), Gated: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.claim(t.Context(), 7, gated, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponUnavailable)
	off.Store(true)
	_, err = e.claim(t.Context(), 7, gated, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponUnavailable)
	e.mustClaim(t, 7, e.batch(t, tmpl, 10, 1), "k")

	plain := newEnv(t)
	gated, err = plain.store.CreateBatch(t.Context(), store.Batch{
		TemplateID: plain.template(t, fixed20), Total: 10, PerUserLimit: 1, ClaimFrom: t0.Add(-time.Hour), ClaimUntil: t0.Add(time.Hour), Gated: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = plain.claim(t.Context(), 7, gated, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponUnavailable)
}

// 闸门的内存到水位：新的领券答降级错误、什么都不写；已经放行的照常落库；降到水位以下恢复；
// 采样过期（采不到新的数）之后照常受理，不能因为一个旧数永远关着。
func TestGatedMemoryWatermark(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	g.svc.gateCfg.MemoryWatermarkPercent = 70
	var used atomic.Int64
	var probeErr atomic.Pointer[error]
	g.svc.gateMemProbe = func(context.Context) (int64, int64, error) {
		if e := probeErr.Load(); e != nil {
			return 0, 0, *e
		}
		return used.Load(), 1000, nil
	}
	w, err := NewGateMemoryWatcher(g.svc, 0)
	if err != nil {
		t.Fatal(err)
	}
	batch := g.gatedBatch(t, 10, 1)

	// 没有采样时照常受理。
	g.mustClaim(t, 7, batch, "k7")

	used.Store(699)
	w.RunOnce(t.Context())
	g.mustClaim(t, 8, batch, "k8")

	used.Store(700)
	w.RunOnce(t.Context())
	_, err = g.claim(t.Context(), 9, batch, "k9")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponUnavailable)
	if st, _, err := g.gate.Stock(t.Context(), batch); err != nil || st.Avail != 8 || st.Held != 2 {
		t.Fatalf("gate after a rejected claim = %+v, %v; want avail=8 held=2", st, err)
	}
	if unclaimed, _, err := g.gate.Queued(t.Context()); err != nil || unclaimed != 2 {
		t.Fatalf("%d holds waiting to land (%v), want 2", unclaimed, err)
	}
	// 已经放行的两笔照常落库。
	if st := g.land(t); st.landed != 2 || st.lost != 0 {
		t.Fatalf("land above the watermark = %+v", st)
	}

	// 采不到新的数：10 秒之内还按旧的拒绝，之后当作不知道、照常受理。
	boom := errors.New("redis down")
	probeErr.Store(&boom)
	w.RunOnce(t.Context())
	_, err = g.claim(t.Context(), 9, batch, "k9")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponUnavailable)
	g.setNow(t0.Add(gateMemoryMaxAge + time.Second))
	g.mustClaim(t, 9, batch, "k9")

	// 降到水位以下恢复。
	probeErr.Store(nil)
	used.Store(900)
	w.RunOnce(t.Context())
	_, err = g.claim(t.Context(), 10, batch, "k10")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponUnavailable)
	used.Store(100)
	w.RunOnce(t.Context())
	g.mustClaim(t, 10, batch, "k10")

	if st := g.land(t); st.landed != 2 || st.lost != 0 {
		t.Fatalf("land = %+v", st)
	}
	g.checkBooks(t, batch, 4)
}

// 领取结束、过了 UnloadAfter 的批次从闸门里卸掉（数量、每人已领数、登记）；还在领的、还有占用的不动；
// 卸掉之后的重放照旧拿到原来那张券，新的请求是“不在领取时间”，闸门里不会再长出这个批次。
func TestGatedReaperUnloadsEndedBatches(t *testing.T) {
	g := newGatedEnv(t, stockgate.BacklogLimit{})
	ctx := t.Context()
	reaper, err := NewGateReaper(g.svc, GateReaperConfig{UnloadAfter: 10 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	ended := g.gatedBatch(t, 10, 1) // 领取到 t0 加 1 小时为止
	open, err := g.store.CreateBatch(ctx, store.Batch{
		TemplateID: g.template(t, fixed20), Total: 10, PerUserLimit: 1,
		ClaimFrom: t0.Add(-time.Hour), ClaimUntil: t0.Add(48 * time.Hour), Gated: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	first := g.mustClaim(t, 7, ended, "k")
	g.mustClaim(t, 8, ended, "k")
	g.mustClaim(t, 7, open, "ko")
	loaded := func() []int64 {
		t.Helper()
		ids, err := g.gate.SKUs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(ids)
		return ids
	}
	both := []int64{ended, open}
	slices.Sort(both)

	// 领取还没结束：不动。
	if n := reaper.UnloadEnded(ctx); n != 0 || !slices.Equal(loaded(), both) {
		t.Fatalf("unloaded %d batches while both are open; loaded = %v", n, loaded())
	}
	// 领取结束了，但还没过 UnloadAfter：不动。
	g.setNow(t0.Add(time.Hour + 5*time.Minute))
	if n := reaper.UnloadEnded(ctx); n != 0 {
		t.Fatalf("unloaded %d batches before UnloadAfter", n)
	}
	// 过了 UnloadAfter，但两笔占用还没落库：闸门拒绝，不动。
	g.setNow(t0.Add(time.Hour + 11*time.Minute))
	if n := reaper.UnloadEnded(ctx); n != 0 || !slices.Equal(loaded(), both) {
		t.Fatalf("unloaded %d batches with live holds; loaded = %v", n, loaded())
	}
	if n, err := g.rdb.HLen(ctx, g.prefix+"gate:bought:"+strconv.FormatInt(ended, 10)).Result(); err != nil || n != 2 {
		t.Fatalf("bought entries = %d, %v; want 2", n, err)
	}

	if st := g.land(t); st.landed != 3 || st.lost != 0 {
		t.Fatalf("land = %+v", st)
	}
	if n := reaper.UnloadEnded(ctx); n != 1 || !slices.Equal(loaded(), []int64{open}) {
		t.Fatalf("unloaded %d batches, loaded = %v; want 1 and [%d]", n, loaded(), open)
	}
	for _, k := range []string{"gate:sku:", "gate:bought:"} {
		if n, err := g.rdb.Exists(ctx, g.prefix+k+strconv.FormatInt(ended, 10)).Result(); err != nil || n != 0 {
			t.Errorf("%s%d still exists (%v)", k, ended, err)
		}
	}
	// 还在领的那个批次的每人已领数没有被碰：同一个人换个键再领是“到上限”。
	_, err = g.claim(ctx, 7, open, "k2")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponClaimLimitReached)

	// 卸掉之后：重放拿到原来那张，新的请求不在领取时间，闸门里没有再长出这个批次。
	sameCoupon(t, g.mustClaim(t, 7, ended, "k"), first)
	_, err = g.claim(ctx, 9, ended, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponBatchNotOpen)
	if n := reaper.UnloadEnded(ctx); n != 0 || !slices.Equal(loaded(), []int64{open}) {
		t.Fatalf("second pass unloaded %d, loaded = %v", n, loaded())
	}
	g.checkBooks(t, ended, 2)

	// RunOnce 按 UnloadEvery 带着做：把另一个批次也走到结束之后。
	g.setNow(t0.Add(49 * time.Hour))
	reaper.RunOnce(ctx)
	if got := loaded(); len(got) != 0 {
		t.Fatalf("loaded after RunOnce past the second batch's end = %v, want none", got)
	}
}
