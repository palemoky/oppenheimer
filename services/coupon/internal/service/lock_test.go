package service

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/coupon/internal/rule"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

func TestLock(t *testing.T) {
	e := newEnv(t)
	c := e.mustClaim(t, 7, e.batch(t, e.template(t, over100), 10, 5), "k")
	id := c.GetUserCouponId()

	resp, err := e.svc.Lock(t.Context(), lockReq(501, 7, id))
	if err != nil {
		t.Fatal(err)
	}
	// 12000 分的订单满 100 减 20：两行 9000 和 3000，按比例摊 1500 和 500。
	if resp.GetUserCouponId() != id || resp.GetDiscount().GetAmount() != 2000 || resp.GetDiscount().GetCurrency() != "CNY" {
		t.Fatalf("unexpected response: %v", resp)
	}
	if l := resp.GetLines(); len(l) != 2 || l[0].GetSkuId() != 1 || l[0].GetDiscount() != 1500 || l[1].GetSkuId() != 2 || l[1].GetDiscount() != 500 {
		t.Errorf("unexpected lines: %v", l)
	}
	e.wantCoupon(t, 7, id, store.CouponLocked, 501)
	e.wantLock(t, 501, store.LockLocked)

	// 同一个请求再来：原样的结果，不多一条流水。时间过了有效期也一样，重放不重新判断。
	e.setNow(t0.Add(365 * 24 * time.Hour))
	again, err := e.svc.Lock(t.Context(), lockReq(501, 7, id))
	if err != nil {
		t.Fatal(err)
	}
	if again.GetDiscount().GetAmount() != 2000 || again.GetLines()[0].GetDiscount() != 1500 || again.GetLines()[1].GetDiscount() != 500 {
		t.Errorf("replay returned %v", again)
	}
	if got := e.flows(t, id); len(got) != 2 || got[1] != store.FlowLock {
		t.Errorf("flows = %v, want claim, lock", got)
	}
	e.setNow(t0)

	// 同一笔订单、内容不同的请求：拒绝。
	changed := lockReq(501, 7, id)
	changed.Lines[0].Amount = 9001
	_, err = e.svc.Lock(t.Context(), changed)
	wantErr(t, err, codes.AlreadyExists, errx.ReasonCouponLockMismatch)
	otherCoupon := e.mustClaim(t, 7, c.GetBatchId(), "k2").GetUserCouponId()
	_, err = e.svc.Lock(t.Context(), lockReq(501, 7, otherCoupon))
	wantErr(t, err, codes.AlreadyExists, errx.ReasonCouponLockMismatch)
	e.wantCoupon(t, 7, otherCoupon, store.CouponAvailable, 0)

	// 另一笔订单要用同一张券：被占着。它没有留下锁定记录。
	_, err = e.svc.Lock(t.Context(), lockReq(502, 7, id))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponAlreadyUsed)
	e.wantLock(t, 502, 0)
	e.wantCoupon(t, 7, id, store.CouponLocked, 501)
}

// 券不能用的各种情况：每一种都不改券，也不留下锁定记录（之后条件变了，同一笔订单还可以再来）。
func TestLockRejections(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, over100), 10, 5)
	id := e.mustClaim(t, 7, batch, "k").GetUserCouponId()
	merchantOnly := rule.Rule{Kind: rule.KindFixed, Currency: "CNY", FaceValue: 500, Scope: rule.ScopeMerchant, MerchantID: 8}
	otherMerchant := e.mustClaim(t, 7, e.batch(t, e.template(t, merchantOnly), 10, 5), "m").GetUserCouponId()

	small := lockReq(600, 7, id)
	small.Lines = []*couponv1.LockLine{{SkuId: 1, Amount: 9999}}
	usd := lockReq(600, 7, id)
	usd.Currency = "USD"
	dup := lockReq(600, 7, id)
	dup.Lines = []*couponv1.LockLine{{SkuId: 1, Amount: 9000}, {SkuId: 1, Amount: 3000}}

	for _, tc := range []struct {
		name   string
		req    *couponv1.LockRequest
		code   codes.Code
		reason string
	}{
		{"unknown coupon", lockReq(600, 7, 424242), codes.NotFound, errx.ReasonCouponNotFound},
		{"someone else's coupon", lockReq(600, 8, id), codes.NotFound, errx.ReasonCouponNotFound},
		{"below the threshold", small, codes.FailedPrecondition, errx.ReasonCouponNotApplicable},
		{"other currency", usd, codes.FailedPrecondition, errx.ReasonCouponNotApplicable},
		{"other merchant", lockReq(600, 7, otherMerchant), codes.FailedPrecondition, errx.ReasonCouponNotApplicable},
		{"duplicate sku", dup, codes.InvalidArgument, errx.ReasonInvalidArgument},
	} {
		_, err := e.svc.Lock(t.Context(), tc.req)
		if status.Code(err) != tc.code || errx.Reason(err) != tc.reason {
			t.Errorf("%s: err = %v, want %v %s", tc.name, err, tc.code, tc.reason)
		}
		e.wantLock(t, 600, 0)
	}
	for name, mutate := range map[string]func(*couponv1.LockRequest){
		"no order":     func(r *couponv1.LockRequest) { r.OrderId = 0 },
		"no user":      func(r *couponv1.LockRequest) { r.UserId = 0 },
		"no coupon":    func(r *couponv1.LockRequest) { r.UserCouponId = 0 },
		"no merchant":  func(r *couponv1.LockRequest) { r.MerchantId = 0 },
		"bad currency": func(r *couponv1.LockRequest) { r.Currency = "RMB¥" },
		"no lines":     func(r *couponv1.LockRequest) { r.Lines = nil },
		"negative":     func(r *couponv1.LockRequest) { r.Lines[0].Amount = -1 },
	} {
		req := lockReq(600, 7, id)
		mutate(req)
		if _, err := e.svc.Lock(t.Context(), req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: err = %v", name, err)
		}
	}

	// 有效期：还没开始、已经结束（结束的那一刻就不能用）都是过期；库里已经被标成 EXPIRED 的也是。
	e.setNow(t0.Add(-25 * time.Hour))
	_, err := e.svc.Lock(t.Context(), lockReq(600, 7, id))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponExpired)
	e.setNow(t0.Add(30 * 24 * time.Hour))
	_, err = e.svc.Lock(t.Context(), lockReq(600, 7, id))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponExpired)
	e.setNow(t0)
	marked := e.mustClaim(t, 7, batch, "marked").GetUserCouponId()
	testdb.MustExec(t, e.db, `UPDATE user_coupon SET status = ? WHERE user_coupon_id = ?`, store.CouponExpired, marked)
	_, err = e.svc.Lock(t.Context(), lockReq(601, 7, marked))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponExpired)

	// 全部被拒绝之后，券原封不动，同一笔订单带着合格的内容仍然锁得上。
	e.wantCoupon(t, 7, id, store.CouponAvailable, 0)
	if _, err := e.svc.Lock(t.Context(), lockReq(600, 7, id)); err != nil {
		t.Fatalf("lock after rejections: %v", err)
	}
	e.wantCoupon(t, 7, id, store.CouponLocked, 600)
}

func TestRedeemAndRelease(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, fixed20), 10, 5)
	a := e.mustClaim(t, 7, batch, "a").GetUserCouponId()
	b := e.mustClaim(t, 7, batch, "b").GetUserCouponId()
	redeem := func(order int64) error {
		_, err := e.svc.Redeem(t.Context(), &couponv1.RedeemRequest{OrderId: order})
		return err
	}
	release := func(order int64) error {
		_, err := e.svc.Release(t.Context(), &couponv1.ReleaseRequest{OrderId: order})
		return err
	}

	// 没锁过的订单：核销不了；释放成功并留下标记。
	wantErr(t, redeem(700), codes.NotFound, errx.ReasonCouponLockNotFound)
	e.wantLock(t, 700, 0)
	if err := release(701); err != nil {
		t.Fatal(err)
	}
	e.wantLock(t, 701, store.LockReleased)

	// 锁定 → 核销 → 再核销（幂等）→ 释放被拒绝。
	if _, err := e.svc.Lock(t.Context(), lockReq(702, 7, a)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := redeem(702); err != nil {
			t.Fatal(err)
		}
	}
	wantErr(t, release(702), codes.FailedPrecondition, errx.ReasonCouponLockRedeemed)
	e.wantCoupon(t, 7, a, store.CouponRedeemed, 702)
	e.wantLock(t, 702, store.LockRedeemed)
	// 核销之后同一个 Lock 请求重放：仍然是原来的结果（订单服务重试 advance 时会这样）。
	if resp, err := e.svc.Lock(t.Context(), lockReq(702, 7, a)); err != nil || resp.GetDiscount().GetAmount() != 2000 {
		t.Errorf("lock replay after redeem: %v, %v", resp, err)
	}
	// 用过的券别的订单锁不了。
	_, err := e.svc.Lock(t.Context(), lockReq(703, 7, a))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponAlreadyUsed)

	// 锁定 → 释放 → 再释放（幂等）→ 核销被拒绝 → 同一笔订单不能再锁 → 别的订单可以用这张券。
	if _, err := e.svc.Lock(t.Context(), lockReq(704, 7, b)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := release(704); err != nil {
			t.Fatal(err)
		}
	}
	wantErr(t, redeem(704), codes.FailedPrecondition, errx.ReasonCouponLockReleased)
	_, err = e.svc.Lock(t.Context(), lockReq(704, 7, b))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponLockReleased)
	e.wantCoupon(t, 7, b, store.CouponAvailable, 0)
	if _, err := e.svc.Lock(t.Context(), lockReq(705, 7, b)); err != nil {
		t.Fatalf("reuse after release: %v", err)
	}
	e.wantCoupon(t, 7, b, store.CouponLocked, 705)
	if got := e.flows(t, b); len(got) != 4 {
		t.Errorf("flows = %v, want claim, lock, release, lock", got)
	}

	for _, err := range []error{redeem(0), release(-1)} {
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("non-positive order id: %v", err)
		}
	}
}

// 两张表对不上（锁定记录说锁着，券却不是被这笔订单锁着）：核销和释放都报错，什么都不改。
func TestSettleDetectsMismatch(t *testing.T) {
	e := newEnv(t)
	id := e.mustClaim(t, 7, e.batch(t, e.template(t, fixed20), 10, 5), "k").GetUserCouponId()
	if _, err := e.svc.Lock(t.Context(), lockReq(800, 7, id)); err != nil {
		t.Fatal(err)
	}
	testdb.MustExec(t, e.db, `UPDATE user_coupon SET order_id = 801 WHERE user_coupon_id = ?`, id)

	if err := e.svc.redeem(t.Context(), 800); err == nil || errx.Reason(err) != "" {
		t.Errorf("redeem: err = %v, want a plain error", err)
	}
	if err := e.svc.release(t.Context(), 800); err == nil || errx.Reason(err) != "" {
		t.Errorf("release: err = %v, want a plain error", err)
	}
	// 对外是 INTERNAL，不带细节。
	if _, err := e.svc.Redeem(t.Context(), &couponv1.RedeemRequest{OrderId: 800}); status.Code(err) != codes.Internal {
		t.Errorf("Redeem: %v", err)
	}
	e.wantLock(t, 800, store.LockLocked)
	e.wantCoupon(t, 7, id, store.CouponLocked, 801)
}

// 一张券只能被一笔订单锁住：30 笔订单同时锁同一张券，正好一笔成功，其余的没有留下锁定记录。
func TestLockConcurrentOrdersOneCoupon(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	id := e.mustClaim(t, 7, e.batch(t, e.template(t, fixed20), 10, 5), "k").GetUserCouponId()

	const orders = 30
	var won atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range orders {
		wg.Go(func() {
			<-start
			order := int64(1000 + i)
			_, err := e.svc.Lock(t.Context(), lockReq(order, 7, id))
			switch {
			case err == nil:
				won.Store(order)
			case errx.Is(err, errx.ReasonCouponAlreadyUsed):
			default:
				t.Errorf("order %d: unexpected error %v", order, err)
			}
		})
	}
	close(start)
	wg.Wait()
	winner := won.Load()
	if winner == 0 {
		t.Fatal("no order locked the coupon")
	}
	e.wantCoupon(t, 7, id, store.CouponLocked, winner)
	var locks int
	if err := e.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM coupon_lock`).Scan(&locks); err != nil {
		t.Fatal(err)
	}
	if locks != 1 {
		t.Errorf("%d coupon locks, want 1", locks)
	}
	if got := e.flows(t, id); len(got) != 2 {
		t.Errorf("flows = %v, want claim and one lock", got)
	}
}

// 同一笔订单的 Lock 重复到达（订单服务重试）：20 个同时来，都拿到同一个结果，券只锁一次。
func TestLockConcurrentSameOrder(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	id := e.mustClaim(t, 7, e.batch(t, e.template(t, fixed20), 10, 5), "k").GetUserCouponId()

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 20 {
		wg.Go(func() {
			<-start
			resp, err := e.svc.Lock(t.Context(), lockReq(1100, 7, id))
			if err != nil || resp.GetDiscount().GetAmount() != 2000 {
				t.Errorf("attempt %d: %v, %v", i, resp, err)
			}
		})
	}
	close(start)
	wg.Wait()
	e.wantCoupon(t, 7, id, store.CouponLocked, 1100)
	if got := e.flows(t, id); len(got) != 2 {
		t.Errorf("flows = %v, want claim and one lock", got)
	}
}

// Lock 和 Release 抢同一笔订单（订单创建超时被置为失败的同时，Lock 的请求还在路上）。
// 不管谁先，结局都一样：锁定记录是 RELEASED，券是可用的，没有被一笔已经结束的订单占住。
func TestLockRacesRelease(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	batch := e.batch(t, e.template(t, fixed20), 1000, 1000)

	const rounds = 40
	var lockedFirst, releasedFirst atomic.Int64
	var wg sync.WaitGroup
	for i := range rounds {
		order := int64(2000 + i)
		id := e.mustClaim(t, 7, batch, fmt.Sprintf("k%d", i)).GetUserCouponId()
		start := make(chan struct{})
		wg.Go(func() {
			<-start
			_, err := e.svc.Lock(t.Context(), lockReq(order, 7, id))
			switch {
			case err == nil:
				lockedFirst.Add(1)
			case errx.Is(err, errx.ReasonCouponLockReleased):
				releasedFirst.Add(1)
			default:
				t.Errorf("order %d lock: unexpected error %v", order, err)
			}
		})
		wg.Go(func() {
			<-start
			if _, err := e.svc.Release(t.Context(), &couponv1.ReleaseRequest{OrderId: order}); err != nil {
				t.Errorf("order %d release: %v", order, err)
			}
		})
		close(start)
		wg.Wait()
		e.wantLock(t, order, store.LockReleased)
		e.wantCoupon(t, 7, id, store.CouponAvailable, 0)
	}
	t.Logf("lock won %d rounds, release won %d", lockedFirst.Load(), releasedFirst.Load())
}

// 核销和释放抢同一笔已经锁定的订单（不该发生：订单要么已支付要么不是；这里只证明就算发生也只有一个生效）。
// 两张表的结局必须一致：要么都是核销，要么都是释放。
func TestRedeemRacesRelease(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	batch := e.batch(t, e.template(t, fixed20), 1000, 1000)

	for i := range 40 {
		order := int64(3000 + i)
		id := e.mustClaim(t, 7, batch, fmt.Sprintf("k%d", i)).GetUserCouponId()
		if _, err := e.svc.Lock(t.Context(), lockReq(order, 7, id)); err != nil {
			t.Fatal(err)
		}
		var redeemErr, releaseErr error
		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Go(func() {
			<-start
			redeemErr = e.svc.redeem(t.Context(), order)
		})
		wg.Go(func() {
			<-start
			releaseErr = e.svc.release(t.Context(), order)
		})
		close(start)
		wg.Wait()
		switch {
		case redeemErr == nil && errx.Is(releaseErr, errx.ReasonCouponLockRedeemed):
			e.wantLock(t, order, store.LockRedeemed)
			e.wantCoupon(t, 7, id, store.CouponRedeemed, order)
		case releaseErr == nil && errx.Is(redeemErr, errx.ReasonCouponLockReleased):
			e.wantLock(t, order, store.LockReleased)
			e.wantCoupon(t, 7, id, store.CouponAvailable, 0)
		default:
			t.Fatalf("order %d: redeem %v, release %v; want exactly one to win", order, redeemErr, releaseErr)
		}
		if got := e.flows(t, id); len(got) != 3 {
			t.Errorf("order %d: flows = %v, want claim, lock and one of redeem or release", order, got)
		}
	}
}
