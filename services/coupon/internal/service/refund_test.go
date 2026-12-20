package service

import (
	"sync"
	"testing"
	"time"

	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/services/coupon/internal/rule"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// 这一组测试是带券订单的退款（设计文档 8b（二）第 6 节，ADR-0068）。
//
// 用的订单是 lockReq2 的那一笔：sku 1 是 9000 分，sku 2 是 3000 分。店铺券减 2000（两行上是 1500、500），
// 平台券减 3000（两行上是 2250、750）。测试里 sku 1 有 4 件，sku 2 有 1 件。

// rl 是事件里的一行：这一次退 quantity 件，这一行共 lineQuantity 件，算上这一次累计退成功 refunded 件。
func rl(sku int64, quantity, lineQuantity, refunded int32) *eventv1.RefundedLine {
	return &eventv1.RefundedLine{SkuId: sku, Quantity: quantity, LineQuantity: lineQuantity, RefundedQuantity: refunded}
}

func refundedEvent(order, coupon, refund int64, full bool, lines ...*eventv1.RefundedLine) *eventv1.OrderEvent {
	return &eventv1.OrderEvent{
		OrderId: o(order), UserId: 7, UserCouponId: coupon,
		Body: &eventv1.OrderEvent_Refunded{Refunded: &eventv1.OrderRefunded{RefundId: refund, Lines: lines, OrderFullyRefunded: full}},
	}
}

// paidWithTwoCoupons 建一笔用了店铺券和平台券、已经支付的订单，返回两张券的券号。
func (e *env) paidWithTwoCoupons(t *testing.T, order int64) (shop, plat int64) {
	t.Helper()
	shop = e.coupon(t, 7, fixed20, rule.LayerShop, false)
	plat = e.coupon(t, 7, over100By30, rule.LayerPlatform, false)
	if _, err := e.svc.Lock(t.Context(), lockReq2(order, 7, shop, plat)); err != nil {
		t.Fatal(err)
	}
	if err := e.svc.HandleOrderEvent(t.Context(), orderEvent(order, min(shop, plat), "paid")); err != nil {
		t.Fatal(err)
	}
	return shop, plat
}

// shares 返回一笔订单记下的补贴退回：refund → 券 → sku → 金额。
func (e *env) shares(t *testing.T, order int64) map[int64]map[int64]map[int64]int64 {
	t.Helper()
	rows, err := e.store.ListRefundShares(t.Context(), o(order))
	if err != nil {
		t.Fatal(err)
	}
	out := map[int64]map[int64]map[int64]int64{}
	for _, r := range rows {
		if out[r.RefundID] == nil {
			out[r.RefundID] = map[int64]map[int64]int64{}
		}
		if out[r.RefundID][r.UserCouponID] == nil {
			out[r.RefundID][r.UserCouponID] = map[int64]int64{}
		}
		out[r.RefundID][r.UserCouponID][r.SKUID] = r.Amount
	}
	return out
}

// shareTotals 返回每张券在每一行上记下的补贴退回之和，以及一共有几行记录。
func (e *env) shareTotals(t *testing.T, order int64) (map[store.ShareKey]int64, int) {
	t.Helper()
	rows, err := e.store.ListRefundShares(t.Context(), o(order))
	if err != nil {
		t.Fatal(err)
	}
	out := map[store.ShareKey]int64{}
	for _, r := range rows {
		out[store.ShareKey{UserCouponID: r.UserCouponID, SKUID: r.SKUID}] += r.Amount
	}
	return out, len(rows)
}

func (e *env) mustHandle(t *testing.T, ev *eventv1.OrderEvent) {
	t.Helper()
	if err := e.svc.HandleOrderEvent(t.Context(), ev); err != nil {
		t.Fatalf("HandleOrderEvent(%v) = %v", ev.GetBody(), err)
	}
}

// 分三次退完：每张券每次退回的补贴按累计件数算，退完时加起来正好是这张券减的钱；最后一次把券退回。
// 每一条事件都投两次，第二次什么都不改。
func TestRefundedRecordsSubsidiesAndReturnsCoupons(t *testing.T) {
	e := newEnv(t)
	shop, plat := e.paidWithTwoCoupons(t, 1001)
	lo := min(shop, plat)

	// 第一次：sku 1 退 1 件（累计 1/4）。店铺券 ⌊1500×1÷4⌋ = 375，平台券 ⌊2250×1÷4⌋ = 562。
	// 第二次：sku 1 退 2 件（累计 3/4）。店铺券 1125−375 = 750，平台券 ⌊2250×3÷4⌋ = 1687，减 562 是 1125。
	// 第三次：sku 1 的最后 1 件和 sku 2 的 1 件，整单退完。店铺券 375 和 500，平台券 563（零头在这里）和 750。
	for _, ev := range []*eventv1.OrderEvent{
		refundedEvent(1001, lo, 71, false, rl(1, 1, 4, 1)),
		refundedEvent(1001, lo, 72, false, rl(1, 2, 4, 3)),
	} {
		e.mustHandle(t, ev)
		e.mustHandle(t, ev)
	}
	// 部分退款不退券。
	e.wantCoupon(t, 7, shop, store.CouponRedeemed, 1001)
	e.wantCoupon(t, 7, plat, store.CouponRedeemed, 1001)
	e.wantLock(t, 1001, store.LockRedeemed)

	last := refundedEvent(1001, lo, 73, true, rl(1, 1, 4, 4), rl(2, 1, 1, 1))
	e.mustHandle(t, last)
	e.mustHandle(t, last)

	want := map[int64]map[int64]map[int64]int64{
		71: {shop: {1: 375}, plat: {1: 562}},
		72: {shop: {1: 750}, plat: {1: 1125}},
		73: {shop: {1: 375, 2: 500}, plat: {1: 563, 2: 750}},
	}
	got := e.shares(t, 1001)
	for refund, coupons := range want {
		for coupon, skus := range coupons {
			for sku, amount := range skus {
				if got[refund][coupon][sku] != amount {
					t.Errorf("refund %d, coupon %d, sku %d: recorded %d, want %d", refund, coupon, sku, got[refund][coupon][sku], amount)
				}
			}
		}
	}
	totals, n := e.shareTotals(t, 1001)
	if n != 8 {
		t.Errorf("%d refund share rows, want 8 (redelivery must not add rows)", n)
	}
	if totals[store.ShareKey{UserCouponID: shop, SKUID: 1}]+totals[store.ShareKey{UserCouponID: shop, SKUID: 2}] != 2000 ||
		totals[store.ShareKey{UserCouponID: plat, SKUID: 1}]+totals[store.ShareKey{UserCouponID: plat, SKUID: 2}] != 3000 {
		t.Errorf("totals = %v, want the shop coupon's 2000 and the platform coupon's 3000 given back exactly", totals)
	}

	// 整单退完：两张券都回到可用，不再记在这笔订单名下；各有一条“退回”的流水。
	e.wantLock(t, 1001, store.LockReturned)
	for _, id := range []int64{shop, plat} {
		e.wantCoupon(t, 7, id, store.CouponAvailable, 0)
		if f := e.flows(t, id); len(f) != 4 || f[3] != store.FlowReturn {
			t.Errorf("coupon %d flows = %v, want claim, lock, redeem, return", id, f)
		}
	}

	// 退回的券可以再用在别的订单上；这时那笔退完的订单迟到的重复事件不能动它。
	if _, err := e.svc.Lock(t.Context(), lockReq2(1002, 7, shop)); err != nil {
		t.Fatalf("lock a returned coupon: %v", err)
	}
	e.mustHandle(t, last)
	e.mustHandle(t, orderEvent(1001, lo, "paid"))
	if err := e.svc.HandleOrderEvent(t.Context(), orderEvent(1001, lo, "cancelled")); !kafkax.IsPermanent(err) {
		t.Errorf("cancelled after a full refund: err = %v, want a permanent error", err)
	}
	e.wantCoupon(t, 7, shop, store.CouponLocked, 1002)
	e.wantLock(t, 1001, store.LockReturned)
	// 原来那笔订单的锁定请求重放，答的还是当初的结果。
	if resp, err := e.svc.Lock(t.Context(), lockReq2(1001, 7, shop, plat)); err != nil || resp.GetDiscount().GetAmount() != 5000 {
		t.Errorf("replay of the original lock = %v, %v; want the original 5000", resp.GetDiscount(), err)
	}
}

// 事件不按次序到（整单退完的那一条先到）：每张券记下的总和不变，券只退一次。
func TestRefundedOutOfOrder(t *testing.T) {
	e := newEnv(t)
	shop, plat := e.paidWithTwoCoupons(t, 1001)
	lo := min(shop, plat)

	e.mustHandle(t, refundedEvent(1001, lo, 73, true, rl(1, 1, 4, 4), rl(2, 1, 1, 1)))
	e.wantLock(t, 1001, store.LockReturned)
	e.mustHandle(t, refundedEvent(1001, lo, 71, false, rl(1, 1, 4, 1)))
	e.mustHandle(t, refundedEvent(1001, lo, 72, false, rl(1, 2, 4, 3)))

	totals, n := e.shareTotals(t, 1001)
	want := map[store.ShareKey]int64{
		{UserCouponID: shop, SKUID: 1}: 1500, {UserCouponID: shop, SKUID: 2}: 500,
		{UserCouponID: plat, SKUID: 1}: 2250, {UserCouponID: plat, SKUID: 2}: 750,
	}
	for k, v := range want {
		if totals[k] != v {
			t.Errorf("coupon %d on sku %d: %d given back, want %d", k.UserCouponID, k.SKUID, totals[k], v)
		}
	}
	if n != 8 {
		t.Errorf("%d refund share rows, want 8", n)
	}
	for _, id := range []int64{shop, plat} {
		e.wantCoupon(t, 7, id, store.CouponAvailable, 0)
		if f := e.flows(t, id); len(f) != 4 {
			t.Errorf("coupon %d flows = %v, want exactly one return", id, f)
		}
	}
}

// 整单退完时已经过期的券不退回：留在已核销。锁定记录照样记成已退回。
func TestRefundedDoesNotReturnExpiredCoupons(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, fixed20), 100, 10)
	id := e.mustClaim(t, 7, batch, "k").GetUserCouponId()
	if _, err := e.svc.Lock(t.Context(), lockReq(1001, 7, id)); err != nil {
		t.Fatal(err)
	}
	e.mustHandle(t, orderEvent(1001, id, "paid"))

	e.setNow(t0.Add(30 * 24 * time.Hour)) // 有效期是左闭右开的，这一刻已经过期
	ev := refundedEvent(1001, id, 71, true, rl(1, 2, 2, 2), rl(2, 1, 1, 1))
	e.mustHandle(t, ev)
	e.mustHandle(t, ev)

	e.wantLock(t, 1001, store.LockReturned)
	e.wantCoupon(t, 7, id, store.CouponRedeemed, 1001)
	if f := e.flows(t, id); len(f) != 3 {
		t.Errorf("flows = %v, want no return", f)
	}
	// 补贴照样记：2000 摊在 9000、3000 上是 1500、500。
	totals, _ := e.shareTotals(t, 1001)
	if totals[store.ShareKey{UserCouponID: id, SKUID: 1}] != 1500 || totals[store.ShareKey{UserCouponID: id, SKUID: 2}] != 500 {
		t.Errorf("totals = %v, want 1500 and 500", totals)
	}
}

// 不该有退款的订单、不自洽的事件：进死信，什么都不记。没有用券的订单直接跳过。
func TestRefundedRejections(t *testing.T) {
	e := newEnv(t)
	shop, plat := e.paidWithTwoCoupons(t, 1001)
	lo := min(shop, plat)

	batch := e.batch(t, e.template(t, fixed20), 100, 10)
	locked := e.mustClaim(t, 7, batch, "locked").GetUserCouponId()
	if _, err := e.svc.Lock(t.Context(), lockReq(2001, 7, locked)); err != nil {
		t.Fatal(err)
	}
	released := e.mustClaim(t, 7, batch, "released").GetUserCouponId()
	if _, err := e.svc.Lock(t.Context(), lockReq(2002, 7, released)); err != nil {
		t.Fatal(err)
	}
	e.mustHandle(t, orderEvent(2002, released, "cancelled"))

	e.mustHandle(t, refundedEvent(3001, 0, 70, true, rl(1, 1, 1, 1)))
	e.wantLock(t, 3001, 0)

	for name, ev := range map[string]*eventv1.OrderEvent{
		"coupons released":         refundedEvent(2002, released, 82, false, rl(1, 1, 2, 1)),
		"no lock at all":           refundedEvent(2003, 5, 83, false, rl(1, 1, 2, 1)),
		"no order id":              refundedEvent(0, lo, 84, false, rl(1, 1, 4, 1)),
		"no refund id":             refundedEvent(1001, lo, 0, false, rl(1, 1, 4, 1)),
		"no lines":                 refundedEvent(1001, lo, 85, false),
		"no sku":                   refundedEvent(1001, lo, 86, false, rl(0, 1, 4, 1)),
		"zero quantity":            refundedEvent(1001, lo, 87, false, rl(1, 0, 4, 1)),
		"zero line quantity":       refundedEvent(1001, lo, 88, false, rl(1, 1, 0, 1)),
		"refunded less than this":  refundedEvent(1001, lo, 89, false, rl(1, 2, 4, 1)),
		"refunded more than line":  refundedEvent(1001, lo, 90, false, rl(1, 1, 4, 5)),
		"the same sku twice":       refundedEvent(1001, lo, 91, false, rl(1, 1, 4, 1), rl(1, 1, 4, 2)),
		"negative user coupon id":  refundedEvent(1001, -1, 92, false, rl(1, 1, 4, 1)),
		"second line inconsistent": refundedEvent(1001, lo, 93, false, rl(1, 1, 4, 1), rl(2, 1, 1, 2)),
	} {
		err := e.svc.HandleOrderEvent(t.Context(), ev)
		if name == "negative user coupon id" {
			// 券号不是正数的事件和没有用券的一样跳过：这一条路不靠事件里的券号，靠锁定记录。
			if err != nil {
				t.Errorf("%s: err = %v, want it skipped", name, err)
			}
			continue
		}
		if !kafkax.IsPermanent(err) {
			t.Errorf("%s: err = %v, want a permanent error", name, err)
		}
	}
	if _, n := e.shareTotals(t, 1001); n != 0 {
		t.Errorf("rejected events recorded %d rows", n)
	}
	for _, order := range []int64{2001, 2002, 2003} {
		if _, n := e.shareTotals(t, order); n != 0 {
			t.Errorf("order %d: rejected events recorded %d rows", order, n)
		}
	}
	e.wantLock(t, 2001, store.LockLocked)
	e.wantLock(t, 2003, 0)
	e.wantCoupon(t, 7, locked, store.CouponLocked, 2001)
}

// refunded 先于 paid 到（outbox 重发让两条换位）：有退款就说明订单付过款，先把核销补上再记退款；
// 迟到的 paid 什么都不改。
func TestRefundedBeforePaid(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, fixed20), 100, 10)
	id := e.mustClaim(t, 7, batch, "k").GetUserCouponId()
	if _, err := e.svc.Lock(t.Context(), lockReq(1001, 7, id)); err != nil {
		t.Fatal(err)
	}

	e.mustHandle(t, refundedEvent(1001, id, 71, false, rl(1, 1, 2, 1)))
	e.wantLock(t, 1001, store.LockRedeemed)
	e.wantCoupon(t, 7, id, store.CouponRedeemed, 1001)
	if totals, _ := e.shareTotals(t, 1001); totals[store.ShareKey{UserCouponID: id, SKUID: 1}] != 750 { // ⌊1500 × 1 ÷ 2⌋
		t.Errorf("totals = %v, want 750 on sku 1", totals)
	}

	e.mustHandle(t, orderEvent(1001, id, "paid"))
	if f := e.flows(t, id); len(f) != 3 || f[2] != store.FlowRedeem {
		t.Errorf("flows = %v, want claim, lock and exactly one redeem", f)
	}

	// 整单退完的那一条也先于 paid 到：核销、记退款、退券在一个事务里。
	id2 := e.mustClaim(t, 7, batch, "k2").GetUserCouponId()
	if _, err := e.svc.Lock(t.Context(), lockReq(1002, 7, id2)); err != nil {
		t.Fatal(err)
	}
	e.mustHandle(t, refundedEvent(1002, id2, 72, true, rl(1, 2, 2, 2), rl(2, 1, 1, 1)))
	e.wantLock(t, 1002, store.LockReturned)
	e.wantCoupon(t, 7, id2, store.CouponAvailable, 0)
	e.mustHandle(t, orderEvent(1002, id2, "paid"))
	e.wantCoupon(t, 7, id2, store.CouponAvailable, 0)
	if f := e.flows(t, id2); len(f) != 4 || f[2] != store.FlowRedeem || f[3] != store.FlowReturn {
		t.Errorf("flows = %v, want claim, lock, redeem, return", f)
	}
}

// 一笔订单的几笔退款同时到，每一条还重复投递：每笔退款恰好记一次，每张券退回的补贴正好是它减的钱，券只退一次。
// 关掉死锁重试：全程只在锁定记录的行锁上排队，再按券号从小到大锁券，不该死锁。
func TestConcurrentRefundedEvents(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	shop, plat := e.paidWithTwoCoupons(t, 1001)
	lo := min(shop, plat)

	// sku 1 的 4 件一件一件退（事件带的累计件数是 1 到 4），第 5 笔退 sku 2 并标记整单退完。
	events := []*eventv1.OrderEvent{
		refundedEvent(1001, lo, 71, false, rl(1, 1, 4, 1)),
		refundedEvent(1001, lo, 72, false, rl(1, 1, 4, 2)),
		refundedEvent(1001, lo, 73, false, rl(1, 1, 4, 3)),
		refundedEvent(1001, lo, 74, false, rl(1, 1, 4, 4)),
		refundedEvent(1001, lo, 75, true, rl(2, 1, 1, 1)),
	}
	var wg sync.WaitGroup
	for _, ev := range events {
		for range 6 {
			wg.Go(func() {
				if err := e.svc.HandleOrderEvent(t.Context(), ev); err != nil {
					t.Errorf("refund %d: %v", ev.GetRefunded().GetRefundId(), err)
				}
			})
		}
	}
	wg.Wait()

	totals, n := e.shareTotals(t, 1001)
	if n != 10 { // 4 笔 × 2 张券 × 1 行，加 1 笔 × 2 张券 × 1 行
		t.Errorf("%d refund share rows, want 10", n)
	}
	want := map[store.ShareKey]int64{
		{UserCouponID: shop, SKUID: 1}: 1500, {UserCouponID: shop, SKUID: 2}: 500,
		{UserCouponID: plat, SKUID: 1}: 2250, {UserCouponID: plat, SKUID: 2}: 750,
	}
	for k, v := range want {
		if totals[k] != v {
			t.Errorf("coupon %d on sku %d: %d given back, want %d", k.UserCouponID, k.SKUID, totals[k], v)
		}
	}
	e.wantLock(t, 1001, store.LockReturned)
	for _, id := range []int64{shop, plat} {
		e.wantCoupon(t, 7, id, store.CouponAvailable, 0)
		if f := e.flows(t, id); len(f) != 4 || f[3] != store.FlowReturn {
			t.Errorf("coupon %d flows = %v, want exactly one return", id, f)
		}
	}
}
