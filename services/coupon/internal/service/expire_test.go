package service

import (
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/coupon/internal/rule"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// afterExpiry 是测试模板（t0 前一天到后三十天）的券都已经过期的一个时刻。
var afterExpiry = t0.Add(31 * 24 * time.Hour)

// fastExpire 是测试用的过期任务参数：批间不停。
var fastExpire = SweepConfig{Pause: -1}

func (e *env) expire(t *testing.T, cfg SweepConfig) ExpireResult {
	t.Helper()
	res, err := e.svc.ExpireRound(t.Context(), cfg)
	if err != nil {
		t.Fatalf("expire round: %v", err)
	}
	return res
}

// claimN 给 user 从一个新批次里领 n 张券，返回券号。
func (e *env) claimN(t *testing.T, user int64, r rule.Rule, n int) []int64 {
	t.Helper()
	b := e.batch(t, e.template(t, r), int64(n), int32(n))
	ids := make([]int64, n)
	for i := range n {
		ids[i] = e.mustClaim(t, user, b, "b"+strconv.FormatInt(b, 10)+"-"+strconv.Itoa(i)).GetUserCouponId()
	}
	return ids
}

func (e *env) wantFlows(t *testing.T, coupon int64, want ...store.FlowAction) {
	t.Helper()
	if got := e.flows(t, coupon); !slices.Equal(got, want) {
		t.Errorf("coupon %d: flows %v, want %v", coupon, got, want)
	}
}

// 到期之前任务什么都不做；到期之后只动“还标着可用”的券：锁着的、用掉的不动。再跑一轮没有东西可做。
func TestExpireRound(t *testing.T) {
	e := newEnv(t)
	ids := e.claimN(t, 7, fixed20, 4)
	idle, locked, redeemed, released := ids[0], ids[1], ids[2], ids[3]
	for i, c := range []int64{locked, redeemed, released} {
		if _, err := e.svc.Lock(t.Context(), lockReq(int64(100+i), 7, c)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.svc.Redeem(t.Context(), &couponv1.RedeemRequest{OrderId: o(101)}); err != nil {
		t.Fatal(err)
	}

	if res := e.expire(t, fastExpire); res.Expired != 0 || res.Lag != 0 || res.More || res.Skipped {
		t.Fatalf("before expiry: %+v, want nothing", res)
	}
	e.wantCoupon(t, 7, idle, store.CouponAvailable, 0)

	e.setNow(afterExpiry)
	res := e.expire(t, fastExpire)
	if res.Expired != 1 || res.Lag != 24*time.Hour || res.More {
		t.Fatalf("after expiry: %+v, want 1 expired with a lag of 24h", res)
	}
	e.wantCoupon(t, 7, idle, store.CouponExpired, 0)
	e.wantFlows(t, idle, store.FlowClaim, store.FlowExpire)
	e.wantCoupon(t, 7, locked, store.CouponLocked, 100)
	e.wantCoupon(t, 7, redeemed, store.CouponRedeemed, 101)

	// 订单取消，锁着的券回到可用：它已经过了有效期，下一轮被收走。
	if _, err := e.svc.Release(t.Context(), &couponv1.ReleaseRequest{OrderId: o(102)}); err != nil {
		t.Fatal(err)
	}
	e.wantCoupon(t, 7, released, store.CouponAvailable, 0)
	if res := e.expire(t, fastExpire); res.Expired != 1 {
		t.Fatalf("after release: %+v, want 1 expired", res)
	}
	e.wantCoupon(t, 7, released, store.CouponExpired, 0)
	e.wantFlows(t, released, store.FlowClaim, store.FlowLock, store.FlowRelease, store.FlowExpire)

	if res := e.expire(t, fastExpire); res.Expired != 0 || res.Lag != 0 {
		t.Fatalf("third round: %+v, want nothing", res)
	}
	e.wantFlows(t, idle, store.FlowClaim, store.FlowExpire)
}

// 任务改不改状态，请求的答案都一样：过期的券锁不了，“我的券”里算过期。
func TestExpireDoesNotChangeAnswers(t *testing.T) {
	e := newEnv(t)
	c := e.claimN(t, 7, fixed20, 1)[0]
	e.setNow(afterExpiry)

	answers := func() (lockReason string, listed couponv1.UserCouponStatus) {
		_, err := e.svc.Lock(t.Context(), lockReq(time.Now().UnixNano()%1_000_000+1, 7, c))
		resp, lerr := e.svc.ListUserCoupons(t.Context(), &couponv1.ListUserCouponsRequest{UserId: 7, PageSize: 10})
		if lerr != nil || len(resp.GetCoupons()) != 1 {
			t.Fatalf("list: %v, %d coupons", lerr, len(resp.GetCoupons()))
		}
		return errx.Reason(err), resp.GetCoupons()[0].GetStatus()
	}
	r1, s1 := answers()
	if res := e.expire(t, fastExpire); res.Expired != 1 {
		t.Fatalf("%+v, want 1 expired", res)
	}
	r2, s2 := answers()
	if r1 != errx.ReasonCouponExpired || r2 != r1 || s1 != couponv1.UserCouponStatus_USER_COUPON_STATUS_EXPIRED || s2 != s1 {
		t.Errorf("before the job: %s, %v; after: %s, %v; want COUPON_EXPIRED and EXPIRED both times", r1, s1, r2, s2)
	}
}

// 一轮分批做，做满上限就停、留给下一轮；先到期的先处理。
func TestExpireRoundInBatches(t *testing.T) {
	e := newEnv(t)
	ids := e.claimN(t, 7, fixed20, 25)
	e.setNow(afterExpiry)

	cfg := SweepConfig{BatchSize: 10, MaxBatches: 2, Pause: -1}
	if res := e.expire(t, cfg); res.Expired != 20 || !res.More {
		t.Fatalf("first round: %+v, want 20 expired and more to do", res)
	}
	if res := e.expire(t, cfg); res.Expired != 5 || res.More {
		t.Fatalf("second round: %+v, want 5 expired and nothing left", res)
	}
	for _, c := range ids {
		e.wantCoupon(t, 7, c, store.CouponExpired, 0)
		e.wantFlows(t, c, store.FlowClaim, store.FlowExpire)
	}
}

// 互斥锁被别的实例拿着时，这一轮直接跳过。
func TestExpireRoundSkipsWhenAnotherHoldsTheLock(t *testing.T) {
	e := newEnv(t)
	c := e.claimN(t, 7, fixed20, 1)[0]
	e.setNow(afterExpiry)

	// 每个分片库各有一把锁，都被占着这一轮才算跳过。
	var releases []func()
	for db := range e.store.DBs() {
		release, err := e.store.LockExpirer(t.Context(), db)
		if err != nil {
			t.Fatal(err)
		}
		releases = append(releases, release)
	}
	if res := e.expire(t, fastExpire); !res.Skipped || res.Expired != 0 {
		t.Fatalf("%+v, want skipped", res)
	}
	e.wantCoupon(t, 7, c, store.CouponAvailable, 0)
	// 只放开用户 7 所在的那个库：那个库照常做，另一个库被占着不算错。
	releases[e.store.DBOf(e.store.SlotOfUser(7))]()
	defer releases[1-e.store.DBOf(e.store.SlotOfUser(7))]()
	if res := e.expire(t, fastExpire); res.Skipped || res.Expired != 1 {
		t.Fatalf("after release: %+v, want 1 expired", res)
	}
}

// 互斥锁只是省事用的。绕过它，让几个任务同时做同一批：每张券仍然只过期一次、只有一条流水。
// 关掉死锁重试：几个任务按同一个次序（券号）加锁，不会死锁。
func TestExpireConcurrentBatchesWithoutTheLock(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	ids := e.claimN(t, 7, fixed20, 60)
	e.setNow(afterExpiry)

	cfg := SweepConfig{BatchSize: 25}.withDefaults()
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		total int
	)
	start := make(chan struct{})
	for range 8 {
		wg.Go(func() {
			<-start
			for {
				b, err := e.svc.expireBatch(t.Context(), cfg, e.store.SlotOfUser(7), afterExpiry)
				if err != nil {
					t.Errorf("expire batch: %v", err)
					return
				}
				mu.Lock()
				total += b.expired
				mu.Unlock()
				if b.seen == 0 {
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()
	if total != len(ids) {
		t.Errorf("batches reported %d coupons expired in total, want %d", total, len(ids))
	}
	for _, c := range ids {
		e.wantCoupon(t, 7, c, store.CouponExpired, 0)
		e.wantFlows(t, c, store.FlowClaim, store.FlowExpire)
	}
}

// 过期任务和下单抢同一对券。两笔订单按相反的次序要 {A, B}（Lock 内部都排成券号从小到大），任务同时在收这两张。
// 关掉死锁重试：三方的加锁次序一样，谁都不会拿着一张等另一张。两张券已经过期，订单都被拒绝，券最后都是 EXPIRED。
func TestExpireRacesLockOnCrossedPairs(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	shop := e.batch(t, e.layered(t, fixed20, rule.LayerShop, false), 1000, 1000)
	plat := e.batch(t, e.layered(t, over100By30, rule.LayerPlatform, false), 1000, 1000)
	const rounds = 30
	pairs := make([][2]int64, rounds)
	for i := range rounds {
		k := strconv.Itoa(i)
		pairs[i] = [2]int64{
			e.mustClaim(t, 7, shop, "s"+k).GetUserCouponId(),
			e.mustClaim(t, 7, plat, "p"+k).GetUserCouponId(),
		}
	}
	e.setNow(afterExpiry)
	// 每一批只收一对，让任务和这一对上的两笔订单撞在一起的机会多一些。
	cfg := SweepConfig{BatchSize: 2}.withDefaults()

	for i, p := range pairs {
		a, b := p[0], p[1]
		var wg sync.WaitGroup
		start := make(chan struct{})
		for j, ids := range [][]int64{{a, b}, {b, a}} {
			wg.Go(func() {
				<-start
				_, err := e.svc.Lock(t.Context(), lockReq2(int64(5000+2*i+j), 7, ids...))
				if !errx.Is(err, errx.ReasonCouponExpired) {
					t.Errorf("round %d: lock %v: %v, want COUPON_EXPIRED", i, ids, err)
				}
			})
		}
		wg.Go(func() {
			<-start
			if _, err := e.svc.expireBatch(t.Context(), cfg, e.store.SlotOfUser(7), afterExpiry); err != nil {
				t.Errorf("round %d: expire batch: %v", i, err)
			}
		})
		close(start)
		wg.Wait()
		for _, c := range []int64{a, b} {
			e.wantCoupon(t, 7, c, store.CouponExpired, 0)
			e.wantFlows(t, c, store.FlowClaim, store.FlowExpire)
		}
	}
}

// 过期任务和释放抢同一张券：券在到期前被锁，到期后订单取消。任务这一轮可能赶上、也可能没赶上刚放回来的券，
// 再跑一轮之后它一定是 EXPIRED，释放和过期各记一条流水，锁定记录是 RELEASED。
func TestExpireRacesRelease(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	const rounds = 30
	ids := e.claimN(t, 7, fixed20, rounds)
	for i, c := range ids {
		if _, err := e.svc.Lock(t.Context(), lockReq(int64(7000+i), 7, c)); err != nil {
			t.Fatal(err)
		}
	}
	e.setNow(afterExpiry)

	for i, c := range ids {
		order := int64(7000 + i)
		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Go(func() {
			<-start
			if _, err := e.svc.Release(t.Context(), &couponv1.ReleaseRequest{OrderId: o(order)}); err != nil {
				t.Errorf("round %d: release: %v", i, err)
			}
		})
		wg.Go(func() {
			<-start
			if _, err := e.svc.ExpireRound(t.Context(), fastExpire); err != nil {
				t.Errorf("round %d: expire: %v", i, err)
			}
		})
		close(start)
		wg.Wait()
		e.expire(t, fastExpire)
		e.wantCoupon(t, 7, c, store.CouponExpired, 0)
		e.wantFlows(t, c, store.FlowClaim, store.FlowLock, store.FlowRelease, store.FlowExpire)
		e.wantLock(t, order, store.LockReleased)
	}
}
