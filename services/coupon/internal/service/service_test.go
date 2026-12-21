package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/idgen"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/sharding"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	coupon "github.com/palemoky/oppenheimer/services/coupon"
	"github.com/palemoky/oppenheimer/services/coupon/internal/rule"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// testMaxOpenConns 限制测试的连接池：并发测试里几百个 goroutine 抢这些连接，和线上“请求比连接多”是一个形状。
const testMaxOpenConns = 20

// t0 是测试里的“现在”。库里的时间列精确到微秒，取一个整秒的时刻，读回来的值和写进去的一样。
var t0 = time.Date(2026, 12, 19, 8, 0, 0, 0, time.UTC)

// testShardDBs 是测试里分片库的个数。2 个：和线上一样，一个用户的事务在一个库里，不同用户可以落在不同的库。
const testShardDBs = 2

type env struct {
	// db 是一个只有视图的库：每张按 slot 拆的表有一个同名的视图，把所有 slot 的表并在一起。
	// 测试直接查库核对的地方（“这张券有几条流水”）仍然写不带 slot 的表名，只能读；要改数据用 execSlots。
	db     *sql.DB
	global *sql.DB
	shards []*sql.DB
	store  *store.Store
	svc    *Service
	now    atomic.Pointer[time.Time]
}

func newEnv(t *testing.T) *env {
	t.Helper()
	return newEnvWith(t)
}

func newEnvWith(t *testing.T, opts ...Option) *env {
	t.Helper()
	router, err := sharding.New(sharding.CouponLayout(testShardDBs))
	if err != nil {
		t.Fatal(err)
	}
	e := &env{global: testdb.New(t, coupon.Migrations, coupon.MigrationsDir)}
	e.global.SetMaxOpenConns(testMaxOpenConns)
	for i := range testShardDBs {
		db := testdb.NewTemplate(t, coupon.ShardMigrations, coupon.ShardMigrationsDir, coupon.ShardMigrationData{Slots: router.SlotsOf(i)})
		db.SetMaxOpenConns(testMaxOpenConns)
		e.shards = append(e.shards, db)
	}
	if e.store, err = store.New(e.global, e.shards); err != nil {
		t.Fatal(err)
	}
	e.db = unionViews(t, e.shards, router)
	gen, err := idgen.New(1)
	if err != nil {
		t.Fatal(err)
	}
	e.now.Store(&t0)
	opts = append([]Option{WithClock(func() time.Time { return *e.now.Load() })}, opts...)
	e.svc = New(e.store, gen, slog.New(slog.NewTextHandler(t.Output(), nil)), opts...)
	return e
}

// slotTables 是按 slot 拆的表。
var slotTables = []string{"user_coupon", "user_batch_claim", "batch_quota", "coupon_lock", "coupon_lock_item", "coupon_refund", "coupon_flow"}

// unionViews 建一个新库，里面给每张按 slot 拆的表建一个同名的视图（所有 slot 并在一起，多一列 slot），
// 再给 outbox 建一个（两个分片库的并在一起，多一列 db）。
func unionViews(t *testing.T, shards []*sql.DB, router *sharding.Router) *sql.DB {
	t.Helper()
	names := make([]string, len(shards))
	for i, db := range shards {
		if err := db.QueryRowContext(t.Context(), `SELECT DATABASE()`).Scan(&names[i]); err != nil {
			t.Fatal(err)
		}
	}
	views, _ := testdb.Empty(t)
	for _, base := range slotTables {
		parts := make([]string, router.Slots())
		for slot := range parts {
			parts[slot] = fmt.Sprintf("SELECT t.*, %d AS slot FROM `%s`.%s t", slot, names[router.DB(slot)], sharding.Table(base, slot))
		}
		testdb.MustExec(t, views, "CREATE VIEW "+base+" AS "+strings.Join(parts, " UNION ALL "))
	}
	parts := make([]string, len(names))
	for i, name := range names {
		parts[i] = fmt.Sprintf("SELECT t.*, %d AS db FROM `%s`.outbox t", i, name)
	}
	testdb.MustExec(t, views, "CREATE VIEW outbox AS "+strings.Join(parts, " UNION ALL "))
	return views
}

// execSlots 在每个 slot 的 base 表上执行一条语句，query 里用 %s 占表名的位置。
// 给“直接把库里的数据改坏”的测试用：视图是并出来的，改不了。返回一共改了几行。
func (e *env) execSlots(t *testing.T, base, query string, args ...any) int64 {
	t.Helper()
	var total int64
	for slot := range e.store.Slots() {
		res, err := e.shards[e.store.DBOf(slot)].ExecContext(t.Context(), fmt.Sprintf(query, sharding.Table(base, slot)), args...)
		if err != nil {
			t.Fatalf("slot %d: %v", slot, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			t.Fatal(err)
		}
		total += n
	}
	return total
}

// 测试里的订单用小的整数起名（501、1001），辅助函数（lockReq、wantLock、wantCoupon、orderEvent 等）在用之前
// 把它换成一个“真的”订单号：带着下单用户的基因，和这个用户的券在同一个 slot（真的订单号由 idgen 按用户生成）。
// 直接写请求、直接调 redeem 和 release 的地方自己调 o。
const orderMark = int64(1) << 40

// oid 把名字 n 换成属于 user 的订单号。0、负数（非法输入的用例）和已经换过的原样返回。
func oid(user, n int64) int64 {
	if n <= 0 || n >= orderMark {
		return n
	}
	return orderMark | n<<8 | idgen.GeneOf(user)
}

// o 是用户 7 的订单：测试里下单的几乎都是他。
func o(n int64) int64 { return oid(7, n) }

// noRetry 关掉死锁重试。并发测试用它证明场景本身不会死锁，而不是靠重试掩盖。
func (e *env) noRetry() { e.svc.txRetry.MaxAttempts = 1 }

func (e *env) setNow(t time.Time) { e.now.Store(&t) }

// 测试里用的几种规则。
var (
	fixed20 = rule.Rule{Kind: rule.KindFixed, Currency: "CNY", FaceValue: 2000, Scope: rule.ScopeAll}
	over100 = rule.Rule{Kind: rule.KindThreshold, Currency: "CNY", Threshold: 10000, FaceValue: 2000, Scope: rule.ScopeAll}
)

// template 建一个固定有效期（t0 前一天到后三十天）的平台券模板。
func (e *env) template(t *testing.T, r rule.Rule) int64 {
	t.Helper()
	return e.layered(t, r, rule.LayerPlatform, false)
}

// layered 建一个指定层的模板，exclusive 为真时只能单独用。
func (e *env) layered(t *testing.T, r rule.Rule, layer rule.Layer, exclusive bool) int64 {
	t.Helper()
	if err := r.Validate(); err != nil {
		t.Fatalf("invalid rule: %v", err)
	}
	id, err := e.store.CreateTemplate(t.Context(), store.Template{
		Title: "test coupon", Rule: r, ValidFrom: t0.Add(-24 * time.Hour), ValidUntil: t0.Add(30 * 24 * time.Hour),
		Layer: layer, Exclusive: exclusive,
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// batch 建一个现在可以领的批次（t0 前一小时到后一小时）。
func (e *env) batch(t *testing.T, templateID, total int64, perUser int32) int64 {
	t.Helper()
	id, err := e.store.CreateBatch(t.Context(), store.Batch{
		TemplateID: templateID, Total: total, PerUserLimit: perUser,
		ClaimFrom: t0.Add(-time.Hour), ClaimUntil: t0.Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (e *env) claim(ctx context.Context, user, batch int64, key string) (*couponv1.UserCoupon, error) {
	resp, err := e.svc.Claim(ctx, &couponv1.ClaimRequest{UserId: user, BatchId: batch, IdempotencyKey: key})
	return resp.GetCoupon(), err
}

func (e *env) mustClaim(t *testing.T, user, batch int64, key string) *couponv1.UserCoupon {
	t.Helper()
	c, err := e.claim(t.Context(), user, batch, key)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	return c
}

// lockReq 是一个 12000 分、两行的订单用 coupon 这张券的锁定请求。
func lockReq(order, user, coupon int64) *couponv1.LockRequest {
	return &couponv1.LockRequest{
		OrderId: oid(user, order), UserId: user, UserCouponId: coupon, MerchantId: 7, Currency: "CNY",
		Lines: []*couponv1.LockLine{{SkuId: 1, Amount: 9000}, {SkuId: 2, Amount: 3000}},
	}
}

func wantErr(t *testing.T, err error, code codes.Code, reason string) {
	t.Helper()
	if status.Code(err) != code || errx.Reason(err) != reason {
		t.Fatalf("err = %v (code %v, reason %q), want %v %s", err, status.Code(err), errx.Reason(err), code, reason)
	}
}

// batchClaimed 返回一个批次已领的张数，并核对“不超发”靠的四条关系（设计文档 8b（四）的 4.3）：
//
//  1. 全局库：各 slot 的累计配额之和等于 allocated，不超过 total。
//  2. 每个 slot：分片库里的配额不超过全局库里记的。
//  3. 每个 slot：已领数不超过配额。
//  4. 每个 slot：已领数等于这个 slot 里这个批次的券的张数。
func (e *env) batchClaimed(t *testing.T, batch int64) int64 {
	t.Helper()
	ctx := t.Context()
	b, found, err := e.store.GetBatch(ctx, batch)
	if err != nil || !found {
		t.Fatalf("get batch: found %v, err %v", found, err)
	}
	var granted, claimed int64
	for slot := range e.store.Slots() {
		global, err := e.store.GlobalSlotQuota(ctx, batch, slot)
		if err != nil {
			t.Fatal(err)
		}
		granted += global
		q, _, err := e.store.GetSlotQuota(ctx, slot, batch)
		if err != nil {
			t.Fatal(err)
		}
		n, err := e.store.CountSlotCoupons(ctx, slot, batch)
		if err != nil {
			t.Fatal(err)
		}
		if q.Quota > global {
			t.Errorf("batch %d slot %d: quota %d in the shard, only %d granted in the global db", batch, slot, q.Quota, global)
		}
		if q.Claimed > q.Quota {
			t.Errorf("batch %d slot %d: claimed %d of a quota of %d", batch, slot, q.Claimed, q.Quota)
		}
		if q.Claimed != n {
			t.Errorf("batch %d slot %d: claimed = %d, but it has %d coupons", batch, slot, q.Claimed, n)
		}
		claimed += n
	}
	if granted != b.Allocated {
		t.Errorf("batch %d: allocated = %d, but the slots were granted %d", batch, b.Allocated, granted)
	}
	if b.Allocated > b.Total {
		t.Errorf("batch %d: allocated %d of %d", batch, b.Allocated, b.Total)
	}
	if claimed > b.Total {
		t.Errorf("batch %d: oversold, %d coupons of %d", batch, claimed, b.Total)
	}
	return claimed
}

func (e *env) userClaimed(t *testing.T, user, batch int64) int {
	t.Helper()
	var n int
	err := e.db.QueryRowContext(t.Context(),
		`SELECT COALESCE((SELECT claimed FROM user_batch_claim WHERE user_id = ? AND batch_id = ?), 0)`, user, batch).Scan(&n)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// couponState 读一张券的状态和它记的订单。
func (e *env) couponState(t *testing.T, user, coupon int64) (store.CouponStatus, int64) {
	t.Helper()
	c, found, err := e.store.GetUserCoupon(t.Context(), user, coupon)
	if err != nil || !found {
		t.Fatalf("get coupon %d: found %v, err %v", coupon, found, err)
	}
	return c.Status, c.OrderID
}

func (e *env) wantCoupon(t *testing.T, user, coupon int64, st store.CouponStatus, order int64) {
	t.Helper()
	order = oid(user, order)
	if gotSt, gotOrder := e.couponState(t, user, coupon); gotSt != st || gotOrder != order {
		t.Errorf("coupon %d: status %d, order %d; want status %d, order %d", coupon, gotSt, gotOrder, st, order)
	}
}

// wantLock 核对一笔订单的锁定记录的状态；st 为 0 表示不应该有记录。
func (e *env) wantLock(t *testing.T, order int64, st store.LockStatus) {
	t.Helper()
	order = o(order)
	l, found, err := e.store.GetLock(t.Context(), order)
	if err != nil {
		t.Fatal(err)
	}
	if st == 0 {
		if found {
			t.Errorf("order %d has a coupon lock in %v, want none", order, l.Status)
		}
		return
	}
	if !found || l.Status != st {
		t.Errorf("coupon lock of order %d: found %v, status %v; want %v", order, found, l.Status, st)
	}
}

func (e *env) flows(t *testing.T, coupon int64) []store.FlowAction {
	t.Helper()
	rows, err := e.db.QueryContext(t.Context(), `SELECT action FROM coupon_flow WHERE user_coupon_id = ? ORDER BY flow_id`, coupon)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []store.FlowAction
	for rows.Next() {
		var a store.FlowAction
		if err := rows.Scan(&a); err != nil {
			t.Fatal(err)
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestClaim(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, over100), 10, 2)

	c := e.mustClaim(t, 7, batch, "k1")
	if c.GetUserId() != 7 || c.GetBatchId() != batch || c.GetStatus() != couponv1.UserCouponStatus_USER_COUPON_STATUS_AVAILABLE {
		t.Fatalf("unexpected coupon: %v", c)
	}
	// 券号带着用户的基因：以后按用户分片时，从券号就能算出分片。
	if idgen.Gene(c.GetUserCouponId()) != idgen.GeneOf(7) {
		t.Errorf("coupon id %d does not carry the gene of user 7", c.GetUserCouponId())
	}
	r := c.GetRule()
	if r.GetKind() != couponv1.CouponKind_COUPON_KIND_THRESHOLD || r.GetThreshold().GetAmount() != 10000 ||
		r.GetFaceValue().GetAmount() != 2000 || r.GetFaceValue().GetCurrency() != "CNY" || r.GetScope() != couponv1.CouponScope_COUPON_SCOPE_ALL {
		t.Errorf("unexpected rule: %v", r)
	}
	if !c.GetValidFrom().AsTime().Equal(t0.Add(-24*time.Hour)) || !c.GetValidUntil().AsTime().Equal(t0.Add(30*24*time.Hour)) ||
		!c.GetClaimTime().AsTime().Equal(t0) {
		t.Errorf("unexpected times: %v", c)
	}

	// 同一个键再来：同一张券，什么都不多。
	again := e.mustClaim(t, 7, batch, "k1")
	if again.GetUserCouponId() != c.GetUserCouponId() {
		t.Errorf("replay returned coupon %d, want %d", again.GetUserCouponId(), c.GetUserCouponId())
	}
	if n := e.batchClaimed(t, batch); n != 1 {
		t.Errorf("claimed = %d after a replay, want 1", n)
	}
	// 换一个键：第二张。再换一个：到上限了。
	second := e.mustClaim(t, 7, batch, "k2")
	if second.GetUserCouponId() == c.GetUserCouponId() {
		t.Error("a new key returned the old coupon")
	}
	_, err := e.claim(t.Context(), 7, batch, "k3")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponClaimLimitReached)
	if n, u := e.batchClaimed(t, batch), e.userClaimed(t, 7, batch); n != 2 || u != 2 {
		t.Errorf("claimed = %d, user claimed = %d; want 2, 2", n, u)
	}
	// 被拒绝的那一次什么都没留下：没有券，没有流水。
	if _, found, _ := e.store.GetUserCouponByClaimKey(t.Context(), 7, "k3"); found {
		t.Error("a rejected claim left a coupon behind")
	}
	if got := e.flows(t, c.GetUserCouponId()); len(got) != 1 || got[0] != store.FlowClaim {
		t.Errorf("flows = %v, want one claim", got)
	}
}

func TestClaimRejections(t *testing.T) {
	e := newEnv(t)
	tmpl := e.template(t, fixed20)
	batch := e.batch(t, tmpl, 10, 1)
	other := e.batch(t, tmpl, 10, 1)

	_, err := e.claim(t.Context(), 7, 999999, "k")
	wantErr(t, err, codes.NotFound, errx.ReasonCouponBatchNotFound)

	for name, req := range map[string]*couponv1.ClaimRequest{
		"no user":      {BatchId: batch, IdempotencyKey: "k"},
		"no batch":     {UserId: 7, IdempotencyKey: "k"},
		"no key":       {UserId: 7, BatchId: batch},
		"key too long": {UserId: 7, BatchId: batch, IdempotencyKey: fmt.Sprintf("%065d", 0)},
	} {
		_, err := e.svc.Claim(t.Context(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: err = %v", name, err)
		}
	}

	// 同一个键上次用在另一个批次上。
	e.mustClaim(t, 7, batch, "k")
	_, err = e.claim(t.Context(), 7, other, "k")
	wantErr(t, err, codes.AlreadyExists, errx.ReasonIdempotencyKeyReused)
	if n := e.batchClaimed(t, other); n != 0 {
		t.Errorf("the other batch has %d claims", n)
	}

	// 领取时间之外：前一刻还没开始，结束的那一刻已经不能领（左闭右开）。
	e.setNow(t0.Add(-time.Hour - time.Second))
	_, err = e.claim(t.Context(), 8, batch, "early")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponBatchNotOpen)
	e.setNow(t0.Add(time.Hour))
	_, err = e.claim(t.Context(), 8, batch, "late")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponBatchNotOpen)
	// 但以前领到的人带着旧键重试，仍然拿到那张券。
	if c := e.mustClaim(t, 7, batch, "k"); c.GetUserId() != 7 {
		t.Errorf("replay after the window closed: %v", c)
	}
	if n := e.batchClaimed(t, batch); n != 1 {
		t.Errorf("claimed = %d, want 1", n)
	}
}

func TestClaimSoldOut(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, fixed20), 2, 1)
	e.mustClaim(t, 1, batch, "a")
	first := e.mustClaim(t, 2, batch, "b")

	// 总量 2，一份配额只有一张：用户 1、2 各在自己的 slot 上要到一张，全局就分完了。
	for range 3 { // 第一次是向全局库要配额时发现分完了，之后是进程里记着的“在这个 slot 上领完了”
		_, err := e.claim(t.Context(), 3, batch, "c")
		wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponSoldOut)
	}
	if _, gone := e.svc.soldOut.Load(slotBatch{batch, e.store.SlotOfUser(3)}); !gone {
		t.Error("the sold-out batch is not remembered")
	}
	// 被拒绝的人没有留下已领数：事务整个回滚了。
	if u := e.userClaimed(t, 3, batch); u != 0 {
		t.Errorf("rejected user has claimed = %d", u)
	}
	// 领完之后，以前领到的人重试仍然拿到自己的券；键用在别的批次上仍然被认出来。
	if again := e.mustClaim(t, 2, batch, "b"); again.GetUserCouponId() != first.GetUserCouponId() {
		t.Errorf("replay after sold out returned %d, want %d", again.GetUserCouponId(), first.GetUserCouponId())
	}
	if n := e.batchClaimed(t, batch); n != 2 {
		t.Errorf("claimed = %d, want 2", n)
	}

	// 另一个实例（没有进程里的记忆）第一次有人来领时就知道它领完了。
	fresh := New(e.store, e.svc.ids, e.svc.logger, WithClock(e.svc.now))
	_, err := fresh.Claim(t.Context(), &couponv1.ClaimRequest{UserId: 4, BatchId: batch, IdempotencyKey: "d"})
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponSoldOut)
	if _, gone := fresh.soldOut.Load(slotBatch{batch, e.store.SlotOfUser(4)}); !gone {
		t.Error("a fresh instance did not notice the batch is sold out")
	}
}

// 幂等键逐字节比较：只差大小写、只差尾部空格的是不同的键，各领各的。
// （库的默认排序规则不分大小写，claim_key 这一列专门用了二进制的规则。）
func TestClaimKeysAreComparedByteForByte(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, fixed20), 10, 10)
	seen := map[int64]string{}
	for _, key := range []string{"ka", "kA", "KA", "ka ", "ká"} {
		id := e.mustClaim(t, 7, batch, key).GetUserCouponId()
		if prev, dup := seen[id]; dup {
			t.Errorf("keys %q and %q returned the same coupon", prev, key)
		}
		seen[id] = key
	}
	if n := e.batchClaimed(t, batch); n != 5 {
		t.Errorf("claimed = %d, want 5", n)
	}
}

// 领取后若干天有效的券：有效期从领的那一刻算起。
func TestClaimRelativeValidity(t *testing.T) {
	e := newEnv(t)
	tmpl, err := e.store.CreateTemplate(t.Context(), store.Template{Layer: rule.LayerPlatform, Title: "7 days", Rule: fixed20, ValidDays: 7})
	if err != nil {
		t.Fatal(err)
	}
	c := e.mustClaim(t, 7, e.batch(t, tmpl, 10, 1), "k")
	if !c.GetValidFrom().AsTime().Equal(t0) || !c.GetValidUntil().AsTime().Equal(t0.Add(7*24*time.Hour)) {
		t.Errorf("validity = [%v, %v)", c.GetValidFrom().AsTime(), c.GetValidUntil().AsTime())
	}
}

// 防超发：200 个用户同时抢 50 张，正好 50 个人领到，一张不多。
// 不开死锁重试：加锁的次序是固定的，这个场景本身不应该死锁。
func TestClaimConcurrentNoOversell(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	const total, users = 50, 200
	batch := e.batch(t, e.template(t, fixed20), total, 1)

	var ok, soldOut atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for u := range users {
		wg.Go(func() {
			<-start
			_, err := e.claim(t.Context(), int64(u+1), batch, "k")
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
		t.Errorf("%d claimed, %d sold out; want %d, %d", ok.Load(), soldOut.Load(), total, users-total)
	}
	if n := e.batchClaimed(t, batch); n != total {
		t.Errorf("claimed = %d, want %d", n, total)
	}
	// 没领到的人没有留下已领数。
	var holders int
	if err := e.db.QueryRowContext(t.Context(),
		`SELECT COUNT(*) FROM user_batch_claim WHERE batch_id = ? AND claimed > 0`, batch).Scan(&holders); err != nil {
		t.Fatal(err)
	}
	if holders != total {
		t.Errorf("%d users have a claim count, want %d", holders, total)
	}
}

// 每人限领：一个用户用 40 个不同的键同时领，上限 3 张，正好领到 3 张。
func TestClaimConcurrentPerUserLimit(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	const limit, attempts = 3, 40
	batch := e.batch(t, e.template(t, fixed20), 1000, limit)

	var ok, limited atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range attempts {
		wg.Go(func() {
			<-start
			_, err := e.claim(t.Context(), 7, batch, fmt.Sprintf("k%d", i))
			switch {
			case err == nil:
				ok.Add(1)
			case errx.Is(err, errx.ReasonCouponClaimLimitReached):
				limited.Add(1)
			default:
				t.Errorf("attempt %d: unexpected error %v", i, err)
			}
		})
	}
	close(start)
	wg.Wait()
	if ok.Load() != limit || limited.Load() != attempts-limit {
		t.Errorf("%d claimed, %d limited; want %d, %d", ok.Load(), limited.Load(), limit, attempts-limit)
	}
	if n, u := e.batchClaimed(t, batch), e.userClaimed(t, 7, batch); n != limit || u != limit {
		t.Errorf("claimed = %d, user claimed = %d; want %d", n, u, limit)
	}
}

// 幂等：同一个用户用同一个键同时发 30 次（连点、超时重试），只领到一张，每一次拿到的都是它。
func TestClaimConcurrentSameKey(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	batch := e.batch(t, e.template(t, fixed20), 1000, 5)

	ids := make([]int64, 30)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range ids {
		wg.Go(func() {
			<-start
			c, err := e.claim(t.Context(), 7, batch, "same")
			if err != nil {
				t.Errorf("attempt %d: %v", i, err)
				return
			}
			ids[i] = c.GetUserCouponId()
		})
	}
	close(start)
	wg.Wait()
	for i, id := range ids {
		if id != ids[0] || id == 0 {
			t.Fatalf("attempt %d got coupon %d, attempt 0 got %d", i, id, ids[0])
		}
	}
	if n, u := e.batchClaimed(t, batch), e.userClaimed(t, 7, batch); n != 1 || u != 1 {
		t.Errorf("claimed = %d, user claimed = %d; want 1, 1", n, u)
	}
}

func TestListUserCoupons(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, fixed20), 100, 10)
	var ids []int64
	for i := range 5 {
		e.setNow(t0.Add(time.Duration(i) * time.Second)) // 券号按时间递增
		ids = append(ids, e.mustClaim(t, 7, batch, fmt.Sprintf("k%d", i)).GetUserCouponId())
	}
	e.mustClaim(t, 8, batch, "other user")
	e.setNow(t0.Add(time.Minute))

	list := func(req *couponv1.ListUserCouponsRequest) *couponv1.ListUserCouponsResponse {
		t.Helper()
		req.UserId = 7
		resp, err := e.svc.ListUserCoupons(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	got := func(resp *couponv1.ListUserCouponsResponse) []int64 {
		out := make([]int64, 0, len(resp.GetCoupons()))
		for _, c := range resp.GetCoupons() {
			out = append(out, c.GetUserCouponId())
		}
		return out
	}
	want := func(name string, resp *couponv1.ListUserCouponsResponse, ids ...int64) {
		t.Helper()
		g := got(resp)
		if len(g) != len(ids) {
			t.Fatalf("%s: got %v, want %v", name, g, ids)
		}
		for i := range ids {
			if g[i] != ids[i] {
				t.Fatalf("%s: got %v, want %v", name, g, ids)
			}
		}
	}

	// 从新到旧，两张一页，翻三页。
	p1 := list(&couponv1.ListUserCouponsRequest{PageSize: 2})
	want("page 1", p1, ids[4], ids[3])
	if p1.GetNextBeforeUserCouponId() != ids[3] {
		t.Errorf("page 1 cursor = %d, want %d", p1.GetNextBeforeUserCouponId(), ids[3])
	}
	p2 := list(&couponv1.ListUserCouponsRequest{PageSize: 2, BeforeUserCouponId: p1.GetNextBeforeUserCouponId()})
	want("page 2", p2, ids[2], ids[1])
	p3 := list(&couponv1.ListUserCouponsRequest{PageSize: 2, BeforeUserCouponId: p2.GetNextBeforeUserCouponId()})
	want("page 3", p3, ids[0])
	if p3.GetNextBeforeUserCouponId() != 0 {
		t.Errorf("last page has a cursor %d", p3.GetNextBeforeUserCouponId())
	}
	// 正好一页装下时没有下一页。
	if all := list(&couponv1.ListUserCouponsRequest{PageSize: 5}); len(all.GetCoupons()) != 5 || all.GetNextBeforeUserCouponId() != 0 {
		t.Errorf("exact page: %d coupons, cursor %d", len(all.GetCoupons()), all.GetNextBeforeUserCouponId())
	}

	// 一张被订单锁着：按状态筛。
	if _, err := e.svc.Lock(t.Context(), lockReq(501, 7, ids[1])); err != nil {
		t.Fatal(err)
	}
	locked := list(&couponv1.ListUserCouponsRequest{Status: couponv1.UserCouponStatus_USER_COUPON_STATUS_LOCKED})
	want("locked", locked, ids[1])
	if c := locked.GetCoupons()[0]; c.GetOrderId() != o(501) || c.GetStatus() != couponv1.UserCouponStatus_USER_COUPON_STATUS_LOCKED {
		t.Errorf("locked coupon: %v", c)
	}
	want("available", list(&couponv1.ListUserCouponsRequest{Status: couponv1.UserCouponStatus_USER_COUPON_STATUS_AVAILABLE}),
		ids[4], ids[3], ids[2], ids[0])

	// 过了有效期：库里还标着可用的券，对用户来说已经过期。筛可用的不带它们，筛过期的带；锁着的不受影响。
	e.setNow(t0.Add(31 * 24 * time.Hour))
	want("available after expiry", list(&couponv1.ListUserCouponsRequest{Status: couponv1.UserCouponStatus_USER_COUPON_STATUS_AVAILABLE}))
	expired := list(&couponv1.ListUserCouponsRequest{Status: couponv1.UserCouponStatus_USER_COUPON_STATUS_EXPIRED})
	want("expired", expired, ids[4], ids[3], ids[2], ids[0])
	for _, c := range expired.GetCoupons() {
		if c.GetStatus() != couponv1.UserCouponStatus_USER_COUPON_STATUS_EXPIRED {
			t.Errorf("coupon %d shown as %v", c.GetUserCouponId(), c.GetStatus())
		}
	}
	want("locked after expiry", list(&couponv1.ListUserCouponsRequest{Status: couponv1.UserCouponStatus_USER_COUPON_STATUS_LOCKED}), ids[1])

	// 没有券的用户：空列表。参数不对：拒绝。
	empty, err := e.svc.ListUserCoupons(t.Context(), &couponv1.ListUserCouponsRequest{UserId: 99})
	if err != nil || len(empty.GetCoupons()) != 0 {
		t.Errorf("user without coupons: %v, %v", empty, err)
	}
	for name, req := range map[string]*couponv1.ListUserCouponsRequest{
		"no user":         {},
		"page too large":  {UserId: 7, PageSize: 101},
		"negative page":   {UserId: 7, PageSize: -1},
		"negative cursor": {UserId: 7, BeforeUserCouponId: -1},
		"unknown status":  {UserId: 7, Status: 9},
	} {
		if _, err := e.svc.ListUserCoupons(t.Context(), req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func orderEvent(order, coupon int64, body string) *eventv1.OrderEvent {
	ev := &eventv1.OrderEvent{OrderId: o(order), UserId: 7, UserCouponId: coupon}
	switch body {
	case "paid":
		ev.Body = &eventv1.OrderEvent_Paid{Paid: &eventv1.OrderPaid{PaymentId: 1}}
	case "cancelled":
		ev.Body = &eventv1.OrderEvent_Cancelled{Cancelled: &eventv1.OrderCancelled{}}
	case "closed":
		ev.Body = &eventv1.OrderEvent_Closed{Closed: &eventv1.OrderClosed{}}
	case "failed":
		ev.Body = &eventv1.OrderEvent_Failed{Failed: &eventv1.OrderFailed{}}
	case "handled":
		ev.Body = &eventv1.OrderEvent_PaymentResultHandled{PaymentResultHandled: &eventv1.PaymentResultHandled{}}
	}
	return ev
}

func TestHandleOrderEvent(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, fixed20), 100, 10)
	lock := func(order int64, key string) int64 {
		t.Helper()
		c := e.mustClaim(t, 7, batch, key)
		if _, err := e.svc.Lock(t.Context(), lockReq(order, 7, c.GetUserCouponId())); err != nil {
			t.Fatal(err)
		}
		return c.GetUserCouponId()
	}
	handle := func(ev *eventv1.OrderEvent) error { return e.svc.HandleOrderEvent(t.Context(), ev) }

	// 没有用券的订单：什么都不做，也不留“已释放”的标记。
	for _, body := range []string{"paid", "cancelled", "closed", "failed"} {
		if err := handle(orderEvent(900, 0, body)); err != nil {
			t.Errorf("%s without a coupon: %v", body, err)
		}
	}
	e.wantLock(t, 900, 0)
	// 与券无关的事件：跳过。
	if err := handle(orderEvent(901, 5, "handled")); err != nil {
		t.Errorf("payment_result_handled: %v", err)
	}
	e.wantLock(t, 901, 0)

	// paid 核销，重复投递不变。
	paid := lock(101, "paid")
	for range 2 {
		if err := handle(orderEvent(101, paid, "paid")); err != nil {
			t.Fatalf("paid: %v", err)
		}
	}
	e.wantCoupon(t, 7, paid, store.CouponRedeemed, 101)
	e.wantLock(t, 101, store.LockRedeemed)
	if got := e.flows(t, paid); len(got) != 3 || got[2] != store.FlowRedeem {
		t.Errorf("flows = %v, want claim, lock, redeem", got)
	}

	// cancelled、closed、failed 释放，重复投递不变。
	for i, body := range []string{"cancelled", "closed", "failed"} {
		order := int64(200 + i)
		id := lock(order, body)
		for range 2 {
			if err := handle(orderEvent(order, id, body)); err != nil {
				t.Fatalf("%s: %v", body, err)
			}
		}
		e.wantCoupon(t, 7, id, store.CouponAvailable, 0)
		e.wantLock(t, order, store.LockReleased)
		if got := e.flows(t, id); len(got) != 3 || got[2] != store.FlowRelease {
			t.Errorf("%s: flows = %v, want claim, lock, release", body, got)
		}
	}

	// failed 先于 Lock 到达（订单创建超时被置为失败，Lock 还在路上）：留下标记，迟到的 Lock 被拒绝，券没有被占住。
	late := e.mustClaim(t, 7, batch, "late")
	if err := handle(orderEvent(300, late.GetUserCouponId(), "failed")); err != nil {
		t.Fatalf("failed before lock: %v", err)
	}
	e.wantLock(t, 300, store.LockReleased)
	_, err := e.svc.Lock(t.Context(), lockReq(300, 7, late.GetUserCouponId()))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponLockReleased)
	e.wantCoupon(t, 7, late.GetUserCouponId(), store.CouponAvailable, 0)

	// 不可能的组合进死信，不改任何东西：已支付的订单的券却已经释放了、或者根本没锁过；被取消的订单的券却已经核销了。
	for name, ev := range map[string]*eventv1.OrderEvent{
		"paid after release":  orderEvent(200, 1, "paid"),
		"paid without a lock": orderEvent(999, 1, "paid"),
		"cancel after redeem": orderEvent(101, paid, "cancelled"),
		"no order id":         orderEvent(0, 1, "paid"),
		"negative coupon id":  orderEvent(5, -1, "closed"),
	} {
		if err := handle(ev); !kafkax.IsPermanent(err) {
			t.Errorf("%s: err = %v, want a permanent error", name, err)
		}
	}
	e.wantCoupon(t, 7, paid, store.CouponRedeemed, 101)
	e.wantLock(t, 999, 0)
}

// brokenIDs 是一个暂时发不了号的发号器。
type brokenIDs struct{ err error }

func (b brokenIDs) Next(int64) (int64, error) { return 0, b.err }

// 发号器暂时发不了号（节点号的租约续不上、时钟回拨）时领券答降级错误，不是内部错误：
// 内部错误会被调用方的边车算成 coupon 的失败（2026-12-21 的实验 R1）。发号器恢复后同一个键照常领到。
func TestClaimDegradesWhenIDsCannotBeIssued(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, over100), 10, 2)
	working := e.svc.ids

	for _, cause := range []error{idgen.ErrLeaseExpired, fmt.Errorf("wrapped: %w", idgen.ErrClockMovedBackwards)} {
		e.svc.ids = brokenIDs{cause}
		_, err := e.claim(t.Context(), 7, batch, "k1")
		if status.Code(err) != codes.FailedPrecondition || errx.Reason(err) != errx.ReasonCouponUnavailable {
			t.Fatalf("claim with %v: got %v (reason %q), want a degraded COUPON_UNAVAILABLE", cause, err, errx.Reason(err))
		}
	}
	// 别的错误不改：照旧原样向上。
	other := errors.New("boom")
	e.svc.ids = brokenIDs{other}
	if _, err := e.claim(t.Context(), 7, batch, "k1"); errx.Reason(err) == errx.ReasonCouponUnavailable {
		t.Fatalf("an unrelated id error was reported as degraded: %v", err)
	}

	e.svc.ids = working
	if c := e.mustClaim(t, 7, batch, "k1"); c.GetUserId() != 7 {
		t.Fatalf("unexpected coupon after ids recovered: %v", c)
	}
}
