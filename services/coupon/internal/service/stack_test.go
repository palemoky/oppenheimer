package service

import (
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/coupon/internal/rule"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

var over100By30 = rule.Rule{Kind: rule.KindThreshold, Currency: "CNY", Threshold: 10000, FaceValue: 3000, Scope: rule.ScopeAll}

// coupon 给 user 领一张这个规则、这一层的券，返回券号。
func (e *env) coupon(t *testing.T, user int64, r rule.Rule, layer rule.Layer, exclusive bool) int64 {
	t.Helper()
	b := e.batch(t, e.layered(t, r, layer, exclusive), 100, 10)
	// 领券的幂等键是每个用户一个空间、不分批次：每个批次用自己的键。
	return e.mustClaim(t, user, b, "k"+strconv.FormatInt(b, 10)).GetUserCouponId()
}

// lockReq2 是 lockReq 的那笔订单（12000 分，9000 加 3000 两行）用几张券的锁定请求。
func lockReq2(order, user int64, coupons ...int64) *couponv1.LockRequest {
	r := lockReq(order, user, 0)
	r.UserCouponIds = coupons
	return r
}

func (e *env) lockItems(t *testing.T, order int64) []store.LockItem {
	t.Helper()
	items, err := e.store.GetLockItems(t.Context(), order)
	if err != nil {
		t.Fatal(err)
	}
	return items
}

func TestLockTwoCoupons(t *testing.T) {
	e := newEnv(t)
	shop := e.coupon(t, 7, fixed20, rule.LayerShop, false)
	plat := e.coupon(t, 7, over100By30, rule.LayerPlatform, false)
	lo, hi := min(shop, plat), max(shop, plat)

	// 传入的次序是“平台券在前”：计算的先后仍然是店铺券在前。
	// 店铺券 2000 摊在 9000、3000 上是 1500、500；平台券 3000 摊在剩下的 7500、2500 上是 2250、750。
	resp, err := e.svc.Lock(t.Context(), lockReq2(1001, 7, plat, shop))
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetDiscount().GetAmount() != 5000 || resp.GetUserCouponId() != lo {
		t.Errorf("discount = %d, user_coupon_id = %d; want 5000 and the smaller id %d", resp.GetDiscount().GetAmount(), resp.GetUserCouponId(), lo)
	}
	if ls := resp.GetLines(); len(ls) != 2 || ls[0].GetDiscount() != 3750 || ls[1].GetDiscount() != 1250 {
		t.Errorf("lines = %v, want 3750 and 1250", ls)
	}
	cs := resp.GetCoupons()
	if len(cs) != 2 || cs[0].GetUserCouponId() != shop || cs[0].GetDiscount() != 2000 || cs[1].GetUserCouponId() != plat || cs[1].GetDiscount() != 3000 {
		t.Errorf("coupons = %v, want shop 2000 then platform 3000", cs)
	}
	e.wantCoupon(t, 7, shop, store.CouponLocked, 1001)
	e.wantCoupon(t, 7, plat, store.CouponLocked, 1001)
	e.wantLock(t, 1001, store.LockLocked)
	items := e.lockItems(t, 1001)
	if len(items) != 2 || items[0].UserCouponID != shop || items[1].UserCouponID != plat ||
		!slices.Equal(items[0].Lines, []store.LineDiscount{{SKUID: 1, Discount: 1500}, {SKUID: 2, Discount: 500}}) ||
		!slices.Equal(items[1].Lines, []store.LineDiscount{{SKUID: 1, Discount: 2250}, {SKUID: 2, Discount: 750}}) {
		t.Errorf("lock items = %+v", items)
	}

	// 重放：次序换一下是同一个请求，拿到同一个结果，不多写流水。
	again, err := e.svc.Lock(t.Context(), lockReq2(1001, 7, shop, plat))
	if err != nil || again.GetDiscount().GetAmount() != 5000 || len(again.GetCoupons()) != 2 || again.GetCoupons()[0].GetUserCouponId() != shop {
		t.Fatalf("replay = %v, %v", again, err)
	}
	if got := e.flows(t, shop); len(got) != 2 {
		t.Errorf("flows of the shop coupon = %v, want claim and one lock", got)
	}
	// 同一笔订单换了一组券（少一张）是另一个请求。
	_, err = e.svc.Lock(t.Context(), lockReq2(1001, 7, shop))
	wantErr(t, err, codes.AlreadyExists, errx.ReasonCouponLockMismatch)
	_, err = e.svc.Lock(t.Context(), lockReq(1001, 7, hi))
	wantErr(t, err, codes.AlreadyExists, errx.ReasonCouponLockMismatch)

	// 核销：两张一起。再核销一次没有变化。
	for range 2 {
		if _, err := e.svc.Redeem(t.Context(), &couponv1.RedeemRequest{OrderId: 1001}); err != nil {
			t.Fatal(err)
		}
	}
	e.wantCoupon(t, 7, shop, store.CouponRedeemed, 1001)
	e.wantCoupon(t, 7, plat, store.CouponRedeemed, 1001)
	e.wantLock(t, 1001, store.LockRedeemed)
	for _, id := range []int64{shop, plat} {
		if got := e.flows(t, id); !slices.Equal(got, []store.FlowAction{store.FlowClaim, store.FlowLock, store.FlowRedeem}) {
			t.Errorf("flows of coupon %d = %v", id, got)
		}
	}
}

func TestReleaseTwoCoupons(t *testing.T) {
	e := newEnv(t)
	shop := e.coupon(t, 7, fixed20, rule.LayerShop, false)
	plat := e.coupon(t, 7, over100By30, rule.LayerPlatform, false)
	if _, err := e.svc.Lock(t.Context(), lockReq2(1001, 7, shop, plat)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := e.svc.Release(t.Context(), &couponv1.ReleaseRequest{OrderId: 1001}); err != nil {
			t.Fatal(err)
		}
	}
	e.wantCoupon(t, 7, shop, store.CouponAvailable, 0)
	e.wantCoupon(t, 7, plat, store.CouponAvailable, 0)
	e.wantLock(t, 1001, store.LockReleased)
	// 退回来的两张券能被另一笔订单一起用。
	if _, err := e.svc.Lock(t.Context(), lockReq2(1002, 7, shop, plat)); err != nil {
		t.Fatalf("lock again after release: %v", err)
	}
}

// 写 user_coupon_ids 只有一张，和 8a 的 user_coupon_id 是同一个请求：摘要一样，互相是对方的重放。
func TestLockOneCouponEitherField(t *testing.T) {
	e := newEnv(t)
	id := e.coupon(t, 7, fixed20, rule.LayerPlatform, false)
	first, err := e.svc.Lock(t.Context(), lockReq(1001, 7, id))
	if err != nil {
		t.Fatal(err)
	}
	second, err := e.svc.Lock(t.Context(), lockReq2(1001, 7, id))
	if err != nil {
		t.Fatalf("the list form is not a replay of the single form: %v", err)
	}
	if second.GetDiscount().GetAmount() != first.GetDiscount().GetAmount() || len(second.GetCoupons()) != 1 || second.GetCoupons()[0].GetDiscount() != 2000 {
		t.Errorf("replay = %v, first = %v", second, first)
	}
	if got := e.flows(t, id); len(got) != 2 {
		t.Errorf("flows = %v, want claim and one lock", got)
	}
}

// 升级途中：迁移已经跑过，旧版本的实例还在锁券，写下的锁定记录没有明细。新版本要能重放、核销、释放它。
func TestLockWrittenByOldVersion(t *testing.T) {
	e := newEnv(t)
	id := e.coupon(t, 7, fixed20, rule.LayerPlatform, false)
	other := e.coupon(t, 7, fixed20, rule.LayerShop, false)
	for _, order := range []int64{1001, 1002} {
		c := id
		if order == 1002 {
			c = other
		}
		if _, err := e.svc.Lock(t.Context(), lockReq(order, 7, c)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.db.ExecContext(t.Context(), `DELETE FROM coupon_lock_item`); err != nil {
		t.Fatal(err)
	}
	resp, err := e.svc.Lock(t.Context(), lockReq(1001, 7, id))
	if err != nil || len(resp.GetCoupons()) != 1 || resp.GetCoupons()[0].GetUserCouponId() != id || resp.GetCoupons()[0].GetDiscount() != 2000 {
		t.Fatalf("replay of a lock without items = %v, %v", resp, err)
	}
	if _, err := e.svc.Redeem(t.Context(), &couponv1.RedeemRequest{OrderId: 1001}); err != nil {
		t.Fatal(err)
	}
	e.wantCoupon(t, 7, id, store.CouponRedeemed, 1001)
	if _, err := e.svc.Release(t.Context(), &couponv1.ReleaseRequest{OrderId: 1002}); err != nil {
		t.Fatal(err)
	}
	e.wantCoupon(t, 7, other, store.CouponAvailable, 0)
}

func TestLockTwoCouponsRejections(t *testing.T) {
	e := newEnv(t)
	shop := e.coupon(t, 7, fixed20, rule.LayerShop, false)
	shop2 := e.coupon(t, 7, fixed20, rule.LayerShop, false)
	plat := e.coupon(t, 7, over100By30, rule.LayerPlatform, false)
	alone := e.coupon(t, 7, fixed20, rule.LayerPlatform, true)
	// 店铺券减 2500 之后 12000 的订单剩 9500，平台券满 100 的门槛不满足。
	bigShop := e.coupon(t, 7, rule.Rule{Kind: rule.KindFixed, Currency: "CNY", FaceValue: 2500, Scope: rule.ScopeAll}, rule.LayerShop, false)
	used := e.coupon(t, 7, fixed20, rule.LayerPlatform, false)
	if _, err := e.svc.Lock(t.Context(), lockReq(900, 7, used)); err != nil {
		t.Fatal(err)
	}
	others := e.coupon(t, 8, fixed20, rule.LayerPlatform, false)

	tests := []struct {
		name    string
		req     *couponv1.LockRequest
		code    codes.Code
		reason  string
		untouch []int64 // 这些券必须还是可用的：一张都不锁
	}{
		{"same layer", lockReq2(1001, 7, shop, shop2), codes.FailedPrecondition, errx.ReasonCouponNotStackable, []int64{shop, shop2}},
		{"exclusive with another", lockReq2(1002, 7, shop, alone), codes.FailedPrecondition, errx.ReasonCouponNotStackable, []int64{shop, alone}},
		{"the later threshold is no longer met", lockReq2(1003, 7, bigShop, plat), codes.FailedPrecondition, errx.ReasonCouponNotApplicable, []int64{bigShop, plat}},
		{"one is held by another order", lockReq2(1004, 7, shop, used), codes.FailedPrecondition, errx.ReasonCouponAlreadyUsed, []int64{shop}},
		{"one belongs to someone else", lockReq2(1005, 7, shop, others), codes.NotFound, errx.ReasonCouponNotFound, []int64{shop}},
		{"one does not exist", lockReq2(1006, 7, shop, 424242), codes.NotFound, errx.ReasonCouponNotFound, []int64{shop}},
		{"both fields", func() *couponv1.LockRequest { r := lockReq(1007, 7, shop); r.UserCouponIds = []int64{plat}; return r }(), codes.InvalidArgument, errx.ReasonInvalidArgument, []int64{shop, plat}},
		{"three coupons", lockReq2(1008, 7, shop, plat, alone), codes.InvalidArgument, errx.ReasonInvalidArgument, []int64{shop, plat, alone}},
		{"same coupon twice", lockReq2(1009, 7, shop, shop), codes.InvalidArgument, errx.ReasonInvalidArgument, []int64{shop}},
		{"no coupon", lockReq2(1010, 7), codes.InvalidArgument, errx.ReasonInvalidArgument, nil},
		{"non-positive id", lockReq2(1011, 7, shop, -1), codes.InvalidArgument, errx.ReasonInvalidArgument, []int64{shop}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := e.svc.Lock(t.Context(), tt.req)
			wantErr(t, err, tt.code, tt.reason)
			for _, id := range tt.untouch {
				e.wantCoupon(t, 7, id, store.CouponAvailable, 0)
			}
			// 被拒绝的 Lock 不留锁定记录，也不留明细：同一笔订单之后换一组能用的券可以锁上。
			if _, found, err := e.store.GetLock(t.Context(), tt.req.GetOrderId()); err != nil || found {
				t.Errorf("a rejected lock left a record: found=%v err=%v", found, err)
			}
			if items := e.lockItems(t, tt.req.GetOrderId()); len(items) != 0 {
				t.Errorf("a rejected lock left items: %+v", items)
			}
		})
	}
	// 上面每一个都没有动过这两张：现在一起用是成的。
	if _, err := e.svc.Lock(t.Context(), lockReq2(1001, 7, shop, plat)); err != nil {
		t.Fatalf("lock after the rejections: %v", err)
	}
}

// 两笔订单要同一对券，给的次序相反。加锁的次序固定（券号从小到大），所以不会各拿一张等另一张：
// 关掉死锁重试，每一轮都正好一笔成功，另一笔看到券已经被占；两张券都在赢的那笔名下，没有“各占一张”。
func TestLockConcurrentCrossedPairs(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	shopT := e.batch(t, e.layered(t, fixed20, rule.LayerShop, false), 1000, 1000)
	platT := e.batch(t, e.layered(t, over100By30, rule.LayerPlatform, false), 1000, 1000)
	const rounds = 40
	for i := range rounds {
		key := "k" + string(rune('a'+i%26)) + string(rune('a'+i/26))
		a := e.mustClaim(t, 7, shopT, key+"s").GetUserCouponId()
		b := e.mustClaim(t, 7, platT, key+"p").GetUserCouponId()
		o1, o2 := int64(2000+2*i), int64(2001+2*i)
		var wins atomic.Int64
		var winner atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})
		for _, c := range []struct {
			order int64
			ids   []int64
		}{{o1, []int64{a, b}}, {o2, []int64{b, a}}} {
			wg.Go(func() {
				<-start
				_, err := e.svc.Lock(t.Context(), lockReq2(c.order, 7, c.ids...))
				switch {
				case err == nil:
					wins.Add(1)
					winner.Store(c.order)
				case errx.Is(err, errx.ReasonCouponAlreadyUsed):
				default:
					t.Errorf("round %d, order %d: unexpected error %v", i, c.order, err)
				}
			})
		}
		close(start)
		wg.Wait()
		if wins.Load() != 1 {
			t.Fatalf("round %d: %d orders locked the pair, want exactly 1", i, wins.Load())
		}
		e.wantCoupon(t, 7, a, store.CouponLocked, winner.Load())
		e.wantCoupon(t, 7, b, store.CouponLocked, winner.Load())
	}
}

// 三笔订单各要一对，两两共用一张：{A,B}、{B,C}、{A,C}。无论谁先，成功的订单占的券互不重叠，
// 每一张被占的券都记在一笔成功的订单名下，失败的订单一张都没有占。
func TestLockConcurrentOverlappingPairs(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	shopT := e.batch(t, e.layered(t, fixed20, rule.LayerShop, false), 1000, 1000)
	platT := e.batch(t, e.layered(t, over100By30, rule.LayerPlatform, false), 1000, 1000)
	for i := range 20 {
		key := "r" + string(rune('a'+i))
		a := e.mustClaim(t, 7, shopT, key+"a").GetUserCouponId()
		b := e.mustClaim(t, 7, platT, key+"b").GetUserCouponId()
		c := e.mustClaim(t, 7, shopT, key+"c").GetUserCouponId()
		d := e.mustClaim(t, 7, platT, key+"d").GetUserCouponId()
		// a、c 是店铺券，b、d 是平台券：{a,b}、{c,b}、{a,d} 都能同用，{a,b} 和另外两组各共用一张。
		pairs := map[int64][]int64{int64(5000 + 3*i): {a, b}, int64(5001 + 3*i): {b, c}, int64(5002 + 3*i): {d, a}}
		var mu sync.Mutex
		won := map[int64]bool{}
		var wg sync.WaitGroup
		start := make(chan struct{})
		for order, ids := range pairs {
			wg.Go(func() {
				<-start
				_, err := e.svc.Lock(t.Context(), lockReq2(order, 7, ids...))
				switch {
				case err == nil:
					mu.Lock()
					won[order] = true
					mu.Unlock()
				case errx.Is(err, errx.ReasonCouponAlreadyUsed):
				default:
					t.Errorf("round %d, order %d: unexpected error %v", i, order, err)
				}
			})
		}
		close(start)
		wg.Wait()
		if len(won) == 0 {
			t.Fatalf("round %d: no order won", i)
		}
		held := map[int64]int64{}
		for order := range won {
			for _, id := range pairs[order] {
				if prev, dup := held[id]; dup {
					t.Fatalf("round %d: coupon %d is held by orders %d and %d", i, id, prev, order)
				}
				held[id] = order
			}
		}
		for _, id := range []int64{a, b, c, d} {
			if order, ok := held[id]; ok {
				e.wantCoupon(t, 7, id, store.CouponLocked, order)
			} else {
				e.wantCoupon(t, 7, id, store.CouponAvailable, 0)
			}
		}
	}
}

// 同一笔两张券的订单，Lock 重复到达 20 次：都拿到同一个结果，每张券只锁一次。
func TestLockTwoCouponsConcurrentSameOrder(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	shop := e.coupon(t, 7, fixed20, rule.LayerShop, false)
	plat := e.coupon(t, 7, over100By30, rule.LayerPlatform, false)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 20 {
		wg.Go(func() {
			<-start
			ids := []int64{shop, plat}
			if i%2 == 1 {
				slices.Reverse(ids)
			}
			resp, err := e.svc.Lock(t.Context(), lockReq2(1001, 7, ids...))
			if err != nil || resp.GetDiscount().GetAmount() != 5000 || len(resp.GetCoupons()) != 2 {
				t.Errorf("lock %d = %v, %v", i, resp, err)
			}
		})
	}
	close(start)
	wg.Wait()
	for _, id := range []int64{shop, plat} {
		e.wantCoupon(t, 7, id, store.CouponLocked, 1001)
		if got := e.flows(t, id); len(got) != 2 {
			t.Errorf("flows of coupon %d = %v, want claim and one lock", id, got)
		}
	}
	if items := e.lockItems(t, 1001); len(items) != 2 {
		t.Errorf("lock items = %+v", items)
	}
}

// 两张券的订单，释放和锁定同时到（订单创建超时被置为失败，Lock 还在路上）：结局都是“已释放”，两张券都可用。
func TestLockTwoCouponsRacesRelease(t *testing.T) {
	e := newEnv(t)
	shop := e.coupon(t, 7, fixed20, rule.LayerShop, false)
	plat := e.coupon(t, 7, over100By30, rule.LayerPlatform, false)
	for i := range 30 {
		order := int64(3000 + i)
		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Go(func() {
			<-start
			if _, err := e.svc.Lock(t.Context(), lockReq2(order, 7, shop, plat)); err != nil && !errx.Is(err, errx.ReasonCouponLockReleased) {
				t.Errorf("round %d: lock: %v", i, err)
			}
		})
		wg.Go(func() {
			<-start
			if _, err := e.svc.Release(t.Context(), &couponv1.ReleaseRequest{OrderId: order}); err != nil {
				t.Errorf("round %d: release: %v", i, err)
			}
		})
		close(start)
		wg.Wait()
		// Release 先到时 Lock 被拒绝；Lock 先到时 Release 把它退回。迟到的 Release 再来一次也一样。
		if _, err := e.svc.Release(t.Context(), &couponv1.ReleaseRequest{OrderId: order}); err != nil {
			t.Fatal(err)
		}
		e.wantLock(t, order, store.LockReleased)
		e.wantCoupon(t, 7, shop, store.CouponAvailable, 0)
		e.wantCoupon(t, 7, plat, store.CouponAvailable, 0)
	}
}

func quoteReq(user int64, selected ...int64) *couponv1.QuoteRequest {
	l := lockReq(0, user, 0)
	return &couponv1.QuoteRequest{UserId: user, MerchantId: l.GetMerchantId(), Currency: l.GetCurrency(), Lines: l.GetLines(), UserCouponIds: selected}
}

func TestQuote(t *testing.T) {
	e := newEnv(t)
	shop := e.coupon(t, 7, fixed20, rule.LayerShop, false)
	plat := e.coupon(t, 7, over100By30, rule.LayerPlatform, false)
	// 八折、只能单独用：12000 的订单减 2400，比不过上面两张合起来的 5000。
	alone := e.coupon(t, 7, rule.Rule{Kind: rule.KindPercent, Currency: "CNY", PayRateBps: 8000, Scope: rule.ScopeAll}, rule.LayerPlatform, true)
	// 门槛 200 元：用不上。
	tooHigh := e.coupon(t, 7, rule.Rule{Kind: rule.KindThreshold, Currency: "CNY", Threshold: 20000, FaceValue: 5000, Scope: rule.ScopeAll}, rule.LayerPlatform, false)
	// 被别的订单占着的券和别人的券不在列表里。
	held := e.coupon(t, 7, fixed20, rule.LayerPlatform, false)
	if _, err := e.svc.Lock(t.Context(), lockReq(900, 7, held)); err != nil {
		t.Fatal(err)
	}
	others := e.coupon(t, 8, fixed20, rule.LayerPlatform, false)

	resp, err := e.svc.Quote(t.Context(), quoteReq(7))
	if err != nil {
		t.Fatal(err)
	}
	got := map[int64]*couponv1.QuotedCoupon{}
	for _, qc := range resp.GetCoupons() {
		got[qc.GetCoupon().GetUserCouponId()] = qc
	}
	if len(got) != 4 || resp.GetTruncated() {
		t.Fatalf("%d coupons quoted (truncated=%v), want the 4 usable ones: %v", len(got), resp.GetTruncated(), resp.GetCoupons())
	}
	for id, want := range map[int64]int64{shop: 2000, plat: 3000, alone: 2400} {
		if qc := got[id]; qc == nil || !qc.GetUsable() || qc.GetDiscount() != want || qc.GetReason() != "" {
			t.Errorf("coupon %d alone = %v, want usable with %d off", id, qc, want)
		}
	}
	if qc := got[tooHigh]; qc == nil || qc.GetUsable() || qc.GetDiscount() != 0 || qc.GetReason() != errx.ReasonCouponNotApplicable {
		t.Errorf("coupon below its threshold = %v", qc)
	}
	if l := got[shop].GetCoupon().GetRule().GetLayer(); l != couponv1.CouponLayer_COUPON_LAYER_SHOP {
		t.Errorf("layer of the shop coupon = %v", l)
	}
	if !got[alone].GetCoupon().GetRule().GetExclusive() {
		t.Error("the exclusive coupon is not marked exclusive")
	}
	best := resp.GetBest()
	if best.GetDiscount().GetAmount() != 5000 || len(best.GetCoupons()) != 2 || best.GetCoupons()[0].GetUserCouponId() != shop || best.GetCoupons()[1].GetUserCouponId() != plat {
		t.Errorf("best = %v, want shop then platform for 5000", best)
	}
	if ls := best.GetLines(); len(ls) != 2 || ls[0].GetDiscount() != 3750 || ls[1].GetDiscount() != 1250 {
		t.Errorf("best lines = %v", ls)
	}
	if resp.GetSelected() != nil || resp.GetSelectedError() != nil {
		t.Errorf("nothing was selected, got %v / %v", resp.GetSelected(), resp.GetSelectedError())
	}

	// 试算不动任何东西。
	for _, id := range []int64{shop, plat, alone, tooHigh} {
		e.wantCoupon(t, 7, id, store.CouponAvailable, 0)
	}

	// 试算说的最优组合，Lock 给出的是同一个数。
	locked, err := e.svc.Lock(t.Context(), lockReq2(1001, 7, shop, plat))
	if err != nil || locked.GetDiscount().GetAmount() != best.GetDiscount().GetAmount() {
		t.Fatalf("lock of the quoted best = %v, %v; quote said %d", locked, err, best.GetDiscount().GetAmount())
	}
	for i, l := range locked.GetLines() {
		if l.GetDiscount() != best.GetLines()[i].GetDiscount() {
			t.Errorf("line %d: lock %d, quote %d", i, l.GetDiscount(), best.GetLines()[i].GetDiscount())
		}
	}
	_ = others
}

func TestQuoteSelected(t *testing.T) {
	e := newEnv(t)
	shop := e.coupon(t, 7, fixed20, rule.LayerShop, false)
	shop2 := e.coupon(t, 7, fixed20, rule.LayerShop, false)
	plat := e.coupon(t, 7, over100By30, rule.LayerPlatform, false)
	bigShop := e.coupon(t, 7, rule.Rule{Kind: rule.KindFixed, Currency: "CNY", FaceValue: 2500, Scope: rule.ScopeAll}, rule.LayerShop, false)
	held := e.coupon(t, 7, fixed20, rule.LayerPlatform, false)
	if _, err := e.svc.Lock(t.Context(), lockReq(900, 7, held)); err != nil {
		t.Fatal(err)
	}
	others := e.coupon(t, 8, fixed20, rule.LayerPlatform, false)

	ok, err := e.svc.Quote(t.Context(), quoteReq(7, plat, shop))
	if err != nil {
		t.Fatal(err)
	}
	if sel := ok.GetSelected(); sel.GetDiscount().GetAmount() != 5000 || len(sel.GetCoupons()) != 2 || sel.GetCoupons()[0].GetUserCouponId() != shop || ok.GetSelectedError() != nil {
		t.Errorf("selected = %v, error = %v", sel, ok.GetSelectedError())
	}
	one, err := e.svc.Quote(t.Context(), quoteReq(7, plat))
	if err != nil || one.GetSelected().GetDiscount().GetAmount() != 3000 {
		t.Errorf("one selected = %v, %v", one.GetSelected(), err)
	}

	tests := []struct {
		name   string
		ids    []int64
		reason string
		coupon int64
	}{
		{"same layer", []int64{shop, shop2}, errx.ReasonCouponNotStackable, 0},
		{"the later threshold is no longer met", []int64{bigShop, plat}, errx.ReasonCouponNotApplicable, plat},
		{"held by an order", []int64{shop, held}, errx.ReasonCouponAlreadyUsed, held},
		{"someone else's", []int64{others}, errx.ReasonCouponNotFound, others},
		{"missing", []int64{424242}, errx.ReasonCouponNotFound, 424242},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := e.svc.Quote(t.Context(), quoteReq(7, tt.ids...))
			if err != nil {
				t.Fatal(err)
			}
			if qe := resp.GetSelectedError(); resp.GetSelected() != nil || qe.GetReason() != tt.reason || qe.GetUserCouponId() != tt.coupon {
				t.Errorf("selected = %v, error = %v; want %s for coupon %d", resp.GetSelected(), qe, tt.reason, tt.coupon)
			}
			// 指定的一组不能用，推荐照样给。
			if resp.GetBest() == nil {
				t.Error("no best combination")
			}
			// 同一组券交给 Lock，被拒绝的原因是同一个。
			_, lerr := e.svc.Lock(t.Context(), lockReq2(7000, 7, tt.ids...))
			if errx.Reason(lerr) != tt.reason {
				t.Errorf("Lock rejects with %q, Quote said %q", errx.Reason(lerr), tt.reason)
			}
		})
	}

	for _, bad := range []*couponv1.QuoteRequest{
		quoteReq(0),
		quoteReq(7, shop, shop),
		quoteReq(7, shop, plat, held),
		quoteReq(7, -1),
		{UserId: 7, MerchantId: 7, Currency: "CNY"},
		{UserId: 7, MerchantId: 7, Currency: "CNY", Lines: []*couponv1.LockLine{{SkuId: 1, Amount: -5}}},
		{UserId: 7, MerchantId: 7, Currency: "CNY", Lines: []*couponv1.LockLine{{SkuId: 1, Amount: 5}, {SkuId: 1, Amount: 5}}},
	} {
		_, err := e.svc.Quote(t.Context(), bad)
		wantErr(t, err, codes.InvalidArgument, errx.ReasonInvalidArgument)
	}
}

func TestQuoteNothingUsable(t *testing.T) {
	e := newEnv(t)
	resp, err := e.svc.Quote(t.Context(), quoteReq(7))
	if err != nil || len(resp.GetCoupons()) != 0 || resp.GetBest() != nil {
		t.Fatalf("user without coupons: %v, %v", resp, err)
	}
	// 过了有效期的券不在列表里，也不参加推荐。
	id := e.coupon(t, 7, fixed20, rule.LayerPlatform, false)
	e.setNow(t0.Add(31 * 24 * time.Hour))
	resp, err = e.svc.Quote(t.Context(), quoteReq(7))
	if err != nil || len(resp.GetCoupons()) != 0 || resp.GetBest() != nil {
		t.Fatalf("after expiry: %v, %v", resp, err)
	}
	resp, err = e.svc.Quote(t.Context(), quoteReq(7, id))
	if err != nil || resp.GetSelectedError().GetReason() != errx.ReasonCouponExpired {
		t.Fatalf("selecting the expired coupon: %v, %v", resp, err)
	}
}

// 可用的券超过一次试算看的上限：只看最先到期的那些，并且说明没有看全。
func TestQuoteTruncates(t *testing.T) {
	e := newEnv(t)
	b := e.batch(t, e.template(t, fixed20), 1000, 1000)
	for i := range rule.MaxCandidates + 3 {
		e.mustClaim(t, 7, b, "k"+string(rune('0'+i/100))+string(rune('0'+i/10%10))+string(rune('0'+i%10)))
	}
	resp, err := e.svc.Quote(t.Context(), quoteReq(7))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetCoupons()) != rule.MaxCandidates || !resp.GetTruncated() || resp.GetBest().GetDiscount().GetAmount() != 2000 {
		t.Errorf("%d coupons, truncated=%v, best=%v", len(resp.GetCoupons()), resp.GetTruncated(), resp.GetBest())
	}
}
