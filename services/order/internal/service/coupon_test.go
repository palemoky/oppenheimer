package service

import (
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/palemoky/oppenheimer/api/eventx"
	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/services/order/internal/store"
)

// 这一组测试是下单用券（设计文档 8a 第 5 节，coupon.go）。券服务是 fakeCoupon：按 coupon.proto 的契约实现，
// consumeCoupon 扮演它的订单事件消费者。要守住的是验收标准里的那两句：不出现“券用了订单没成”，
// 不出现“订单取消了券没退”。

const (
	couponUser = 1
	// 测试用的订单：skuA×2 加 skuB×1，商品金额 450。
	couponGoods = 2*priceA + priceB
)

func couponItems() []*orderv1.SubmitOrderItem { return items(skuA, 2, skuB, 1) }

func couponReq(key string, couponID int64) *orderv1.SubmitOrderRequest {
	req := submitReq(couponUser, key, couponItems())
	req.UserCouponId = couponID
	return req
}

// submitWithCoupon 受理一个带券的下单请求，要求成功。
func (e *env) submitWithCoupon(t *testing.T, key string, couponID int64) *orderv1.Order {
	t.Helper()
	resp, err := e.svc.SubmitOrder(t.Context(), couponReq(key, couponID))
	if err != nil {
		t.Fatalf("SubmitOrder with coupon %d: %v", couponID, err)
	}
	return resp.GetOrder()
}

// consumeCoupon 扮演券服务消费 outbox 里的全部订单事件（重复消费无害）。
func (e *env) consumeCoupon(t *testing.T) {
	t.Helper()
	e.coupon.consume(e.allEvents(t))
	if bad := e.coupon.impossibles(); len(bad) > 0 {
		t.Fatalf("coupon service saw impossible combinations: %v", bad)
	}
}

func (e *env) wantCoupon(t *testing.T, couponID int64, state couponState, orderID int64) {
	t.Helper()
	if got, by := e.coupon.coupon(couponID); got != state || by != orderID {
		t.Fatalf("coupon %d: state %d held by order %d, want state %d held by order %d", couponID, got, by, state, orderID)
	}
}

// wantEventCoupon 断言 orderID 的每一条状态事件（paid、cancelled、closed、failed）都带着 couponID，且至少有一条。
func (e *env) wantEventCoupon(t *testing.T, orderID, couponID int64) {
	t.Helper()
	n := 0
	for _, ev := range e.allEvents(t) {
		if ev.GetOrderId() != orderID || ev.GetPaymentResultHandled() != nil {
			continue
		}
		n++
		if got := ev.GetUserCouponId(); got != couponID {
			t.Errorf("order %d event %T carries coupon %d, want %d", orderID, ev.GetBody(), got, couponID)
		}
	}
	if n == 0 {
		t.Fatalf("order %d has no state events", orderID)
	}
}

func TestCouponOrderLandsWithDiscount(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	const couponID = 7001
	e.coupon.add(couponID, couponUser, 100, 300)

	o := e.submitWithCoupon(t, "k", couponID)
	// 消息带着券号；受理时不查券。
	m, err := eventx.UnmarshalOrderSubmitted(e.submitMessage(t, o.GetOrderId()).Value)
	if err != nil {
		t.Fatal(err)
	}
	if m.GetUserCouponId() != couponID {
		t.Fatalf("order.submit carries coupon %d, want %d", m.GetUserCouponId(), couponID)
	}
	if n := e.coupon.callCount(); n != 0 {
		t.Fatalf("admission called coupon.Lock %d times, want 0", n)
	}

	e.mustLand(t, o.GetOrderId())
	stored := e.load(t, o.GetOrderId())
	wantStatus(t, stored, orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
	// 优惠 100 按 200:250 摊成 44 和 55，剩下的 1 分给前面的行。
	if stored.TotalAmount != couponGoods-100 || stored.DiscountAmount != 100 || stored.UserCouponID != couponID {
		t.Fatalf("stored total=%d discount=%d coupon=%d, want %d, 100, %d",
			stored.TotalAmount, stored.DiscountAmount, stored.UserCouponID, couponGoods-100, couponID)
	}
	if len(stored.Items) != 2 || stored.Items[0].Discount != 45 || stored.Items[1].Discount != 55 {
		t.Fatalf("stored items = %+v, want discounts 45 and 55", stored.Items)
	}
	e.wantCoupon(t, couponID, couponHeld, o.GetOrderId())

	got, err := e.svc.GetOrder(t.Context(), &orderv1.GetOrderRequest{OrderId: o.GetOrderId(), UserId: couponUser})
	if err != nil {
		t.Fatal(err)
	}
	p := got.GetOrder()
	if p.GetTotal().GetAmount() != couponGoods-100 || p.GetDiscount().GetAmount() != 100 || p.GetUserCouponId() != couponID ||
		p.GetItems()[0].GetDiscount().GetAmount() != 45 || p.GetItems()[1].GetDiscount().GetAmount() != 55 {
		t.Fatalf("GetOrder = %v", p)
	}

	// 应付是减过优惠的：按商品金额付的那一笔金额不符、要退款，按应付付的那一笔才付清。
	reply, err := e.pay(t, o.GetOrderId(), 1, couponGoods, true)
	if err != nil {
		t.Fatal(err)
	}
	if reply.GetDisposition() != refundRequired || reply.GetReason() != errx.ReasonAmountMismatch {
		t.Fatalf("paying the undiscounted amount: %v, want refund for amount mismatch", reply)
	}
	e.wantCoupon(t, couponID, couponHeld, o.GetOrderId())
	reply, err = e.pay(t, o.GetOrderId(), 2, couponGoods-100, true)
	if err != nil {
		t.Fatal(err)
	}
	if reply.GetDisposition() != accepted {
		t.Fatalf("paying the payable amount: %v, want accepted", reply)
	}
	wantStatus(t, e.load(t, o.GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_PAID)
	e.wantEvents(t, o.GetOrderId(), "handled", "paid", "handled")
	e.wantEventCoupon(t, o.GetOrderId(), couponID)
	e.consumeCoupon(t)
	e.wantCoupon(t, couponID, couponRedeemed, o.GetOrderId())
	e.consumeEvents(t)
	e.wantBalanced(t, skuA)
}

// 订单没付就结束了（取消、超时关单），事件带着券号，券退回去。没有用券的订单的事件不带券号。
func TestCouponReleasedWhenOrderEnds(t *testing.T) {
	t.Parallel()
	t.Run("cancelled", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		e.coupon.add(7001, couponUser, 100, 0)
		o := e.submitWithCoupon(t, "k", 7001)
		e.mustLand(t, o.GetOrderId())
		e.wantCoupon(t, 7001, couponHeld, o.GetOrderId())
		if _, err := e.svc.CancelOrder(t.Context(), &orderv1.CancelOrderRequest{OrderId: o.GetOrderId(), UserId: couponUser}); err != nil {
			t.Fatal(err)
		}
		e.wantEvents(t, o.GetOrderId(), "cancelled")
		e.wantEventCoupon(t, o.GetOrderId(), 7001)
		e.consumeCoupon(t)
		e.wantCoupon(t, 7001, couponAvailable, 0)
		// 取消之后订单上的券号和优惠都还在：它们是这笔订单的历史，不随券退回而抹掉。
		if s := e.load(t, o.GetOrderId()); s.UserCouponID != 7001 || s.DiscountAmount != 100 {
			t.Fatalf("cancelled order coupon=%d discount=%d, want 7001, 100", s.UserCouponID, s.DiscountAmount)
		}
	})
	t.Run("closed by the sweeper", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		e.coupon.add(7001, couponUser, 100, 0)
		o := e.submitWithCoupon(t, "k", 7001)
		e.mustLand(t, o.GetOrderId())
		e.clock.Advance(DefaultPaymentTimeout + time.Second)
		e.sweeper.RunOnce(t.Context())
		wantStatus(t, e.load(t, o.GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_CLOSED)
		e.wantEvents(t, o.GetOrderId(), "closed")
		e.wantEventCoupon(t, o.GetOrderId(), 7001)
		e.consumeCoupon(t)
		e.wantCoupon(t, 7001, couponAvailable, 0)
	})
	t.Run("orders without a coupon carry no coupon id", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		o := e.mustPending(t, couponUser, "k")
		if _, err := e.svc.CancelOrder(t.Context(), &orderv1.CancelOrderRequest{OrderId: o.GetOrderId(), UserId: couponUser}); err != nil {
			t.Fatal(err)
		}
		e.wantEventCoupon(t, o.GetOrderId(), 0)
		if n := e.coupon.callCount(); n != 0 {
			t.Fatalf("an order without a coupon called coupon.Lock %d times", n)
		}
		if p := toProto(e.load(t, o.GetOrderId())); p.GetDiscount() != nil || p.GetItems()[0].GetDiscount() != nil || p.GetUserCouponId() != 0 || p.GetFailReason() != "" {
			t.Fatalf("order without a coupon shows a discount: %v", p)
		}
	})
}

// 券不能用：订单置为 FAILED，原因是券服务给的那一个；failed 事件带着券号，库存据此释放。
func TestCouponRejectedFailsOrder(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		setup  func(t *testing.T, e *env) (couponID int64)
		reason string
	}{
		{"unknown coupon", func(*testing.T, *env) int64 { return 9999 }, errx.ReasonCouponNotFound},
		{"someone else's coupon", func(_ *testing.T, e *env) int64 {
			e.coupon.add(7002, couponUser+1, 100, 0)
			return 7002
		}, errx.ReasonCouponNotFound},
		{"expired", func(_ *testing.T, e *env) int64 {
			e.coupon.add(7003, couponUser, 100, 0)
			e.coupon.expire(7003)
			return 7003
		}, errx.ReasonCouponExpired},
		{"below the threshold", func(_ *testing.T, e *env) int64 {
			e.coupon.add(7004, couponUser, 100, couponGoods+1)
			return 7004
		}, errx.ReasonCouponNotApplicable},
		{"held by another order", func(t *testing.T, e *env) int64 {
			e.coupon.add(7005, couponUser, 100, 0)
			other := e.submitWithCoupon(t, "other", 7005)
			e.mustLand(t, other.GetOrderId())
			return 7005
		}, errx.ReasonCouponAlreadyUsed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			couponID := tc.setup(t, e)
			held, holder := couponState(0), int64(0)
			if _, ok := e.coupon.coupons[couponID]; ok {
				held, holder = e.coupon.coupon(couponID)
			}

			// 受理时不查券：先 202。
			o := e.submitWithCoupon(t, "k", couponID)
			e.mustLand(t, o.GetOrderId())
			s := e.load(t, o.GetOrderId())
			wantStatus(t, s, orderv1.OrderStatus_ORDER_STATUS_FAILED)
			if s.FailReason != tc.reason || s.DiscountAmount != 0 || s.TotalAmount != 0 || s.UserCouponID != couponID {
				t.Fatalf("failed order reason=%q discount=%d total=%d coupon=%d, want %q, 0, 0, %d",
					s.FailReason, s.DiscountAmount, s.TotalAmount, s.UserCouponID, tc.reason, couponID)
			}
			// 查询接口把原因码带出去：先答了 202 的客户端靠它知道是券的问题。
			if p := toProto(s); p.GetFailReason() != tc.reason {
				t.Fatalf("order read back with fail_reason %q, want %q", p.GetFailReason(), tc.reason)
			}
			e.wantEvents(t, o.GetOrderId(), "failed")
			e.wantEventCoupon(t, o.GetOrderId(), couponID)
			// 预占是成功了的，由 failed 事件释放。
			if n := e.inv.appliedCount("Reserve"); n < 1 {
				t.Fatalf("Reserve applied %d times, want at least 1", n)
			}
			e.consumeEvents(t)
			e.consumeCoupon(t)
			e.wantBalanced(t, skuA)
			e.wantBalanced(t, skuB)
			// 这笔订单失败不能动别人占着的券。
			if held != 0 {
				e.wantCoupon(t, couponID, held, holder)
			}
			// 重复投递：什么都不再发生。
			calls := e.coupon.callCount()
			e.mustLand(t, o.GetOrderId())
			if e.coupon.callCount() != calls {
				t.Fatal("redelivery of a failed order called coupon.Lock again")
			}
			e.wantEvents(t, o.GetOrderId(), "failed")
		})
	}
}

// Lock 的结果不明：订单留在 CREATING，重试拿到同一个结果，券只锁一次。
func TestCouponLockUnknownThenRetry(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		f    fault
	}{
		{"request lost", fault{err: errTimeout}},
		{"locked but the reply was lost", fault{errAfterApply: errTimeout}},
		{"coupon database down", fault{err: errx.Degraded(errx.ReasonCouponUnavailable, "fake: db down")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			e.coupon.add(7001, couponUser, 100, 0)
			o := e.submitWithCoupon(t, "k", 7001)
			e.coupon.inject(tc.f)
			err := e.land(t, o.GetOrderId())
			if !errors.Is(err, errCouponUnknown) || kafkax.IsPermanent(err) {
				t.Fatalf("land err = %v, want a retryable coupon lock outcome unknown", err)
			}
			wantStatus(t, e.load(t, o.GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_CREATING)
			e.wantEvents(t, o.GetOrderId())
			// 券服务不可用不算落库的失败：它只影响带券的订单。
			if st := e.svc.admissionStatus(); st.Degraded {
				t.Fatalf("landing health degraded after a coupon failure: %s", st.Detail)
			}

			e.mustLand(t, o.GetOrderId())
			s := e.load(t, o.GetOrderId())
			wantStatus(t, s, orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
			if s.DiscountAmount != 100 || s.TotalAmount != couponGoods-100 {
				t.Fatalf("after retry discount=%d total=%d", s.DiscountAmount, s.TotalAmount)
			}
			if n := e.coupon.appliedCount(); n != 1 {
				t.Fatalf("coupon locked %d times, want 1", n)
			}
			if n := e.inv.appliedCount("Reserve"); n != 1 {
				t.Fatalf("Reserve applied %d times, want 1", n)
			}
			e.wantCoupon(t, 7001, couponHeld, o.GetOrderId())
		})
	}
}

// Lock 其实成功了，但 order 没拿到结果，订单随后被创建超时置为失败：failed 事件带着券号，券退回去。
// 这是“券用了订单没成”最直接的一条路径。
func TestCouponLockedThenOrderTimesOut(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.coupon.add(7001, couponUser, 100, 0)
	o := e.submitWithCoupon(t, "k", 7001)
	e.coupon.inject(fault{errAfterApply: errTimeout})
	if err := e.land(t, o.GetOrderId()); !errors.Is(err, errCouponUnknown) {
		t.Fatalf("land err = %v, want coupon lock outcome unknown", err)
	}
	e.wantCoupon(t, 7001, couponHeld, o.GetOrderId())

	e.clock.Advance(DefaultCreateTimeout + time.Second)
	e.sweeper.RunOnce(t.Context())
	s := e.load(t, o.GetOrderId())
	wantStatus(t, s, orderv1.OrderStatus_ORDER_STATUS_FAILED)
	if s.FailReason != ReasonCreateTimeout {
		t.Fatalf("fail reason = %q, want %q", s.FailReason, ReasonCreateTimeout)
	}
	e.wantEventCoupon(t, o.GetOrderId(), 7001)
	e.consumeCoupon(t)
	e.wantCoupon(t, 7001, couponAvailable, 0)

	// 消息再来一次：订单已经是终态，不再碰券。
	calls := e.coupon.callCount()
	e.mustLand(t, o.GetOrderId())
	if e.coupon.callCount() != calls {
		t.Fatal("redelivery after the order failed called coupon.Lock again")
	}
	e.wantCoupon(t, 7001, couponAvailable, 0)
	e.consumeEvents(t)
	e.wantBalanced(t, skuA)
}

// 释放比锁定先到：订单在 Lock 还没到券服务的时候被置为失败，券服务消费了 failed、留下标记，
// 迟到的 Lock 被拒绝，券没有被一笔已经结束的订单占住。
func TestCouponLateLockAfterRelease(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.coupon.add(7001, couponUser, 100, 0)
	o := e.submitWithCoupon(t, "k", 7001)
	e.coupon.inject(fault{before: func(int64) {
		e.clock.Advance(DefaultCreateTimeout + time.Second)
		e.sweeper.RunOnce(t.Context())
		e.consumeCoupon(t)
	}})
	e.mustLand(t, o.GetOrderId())
	s := e.load(t, o.GetOrderId())
	wantStatus(t, s, orderv1.OrderStatus_ORDER_STATUS_FAILED)
	if s.FailReason != ReasonCreateTimeout || s.DiscountAmount != 0 {
		t.Fatalf("fail reason=%q discount=%d, want %q, 0", s.FailReason, s.DiscountAmount, ReasonCreateTimeout)
	}
	e.wantEvents(t, o.GetOrderId(), "failed")
	e.consumeCoupon(t)
	e.wantCoupon(t, 7001, couponAvailable, 0)
	if n := e.coupon.appliedCount(); n != 0 {
		t.Fatalf("coupon locked %d times, want 0", n)
	}
}

// 券服务连续失败之后不再等它：带券的订单直接置为失败、分区继续走，受理时拒绝带券的请求；
// 不带券的订单从头到尾不受影响。冷却之后放一个带券的订单去探测，成功就恢复。
func TestCouponBreaker(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.coupon.add(7001, couponUser, 100, 0)
	e.coupon.add(7002, couponUser, 100, 0)
	o := e.submitWithCoupon(t, "k1", 7001)
	for i := range breaker.DefaultFailures {
		e.coupon.inject(fault{err: errTimeout})
		if err := e.land(t, o.GetOrderId()); !errors.Is(err, errCouponUnknown) {
			t.Fatalf("attempt %d: land err = %v, want coupon lock outcome unknown", i, err)
		}
	}
	if st := e.svc.couponStatus(); !st.Degraded {
		t.Fatalf("coupon status after %d failures = %+v, want degraded", breaker.DefaultFailures, st)
	}

	// 熔断器开着：下一次重试不调用券服务，订单置为失败。
	e.mustLand(t, o.GetOrderId())
	if n := e.coupon.callCount(); n != breaker.DefaultFailures {
		t.Fatalf("coupon.Lock called %d times, want %d", n, breaker.DefaultFailures)
	}
	s := e.load(t, o.GetOrderId())
	wantStatus(t, s, orderv1.OrderStatus_ORDER_STATUS_FAILED)
	if s.FailReason != errx.ReasonCouponUnavailable {
		t.Fatalf("fail reason = %q, want %q", s.FailReason, errx.ReasonCouponUnavailable)
	}
	e.wantEventCoupon(t, o.GetOrderId(), 7001)

	// 受理：带券的拒绝，不带券的照常，落库健康没有受牵连。
	_, err := e.svc.SubmitOrder(t.Context(), couponReq("k2", 7002))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponUnavailable)
	if !errx.IsDegraded(err) {
		t.Fatalf("err = %v, want a degraded error", err)
	}
	if st := e.svc.admissionStatus(); st.Degraded {
		t.Fatalf("landing health degraded by coupon failures: %s", st.Detail)
	}
	plain := e.submit(t, couponUser, "plain", items(skuA, 1))
	e.mustLand(t, plain.GetOrderId())
	wantStatus(t, e.load(t, plain.GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)

	// 冷却之后半开：带券的请求放行，它的 Lock 就是探测。
	e.clock.Advance(breaker.DefaultCooldown + time.Second)
	o2 := e.submitWithCoupon(t, "k2", 7002)
	e.mustLand(t, o2.GetOrderId())
	wantStatus(t, e.load(t, o2.GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
	if st := e.svc.couponStatus(); st.Degraded {
		t.Fatalf("coupon status after a successful probe = %+v, want healthy", st)
	}

	e.consumeEvents(t)
	e.consumeCoupon(t)
	e.wantCoupon(t, 7001, couponAvailable, 0)
	e.wantCoupon(t, 7002, couponHeld, o2.GetOrderId())
	e.wantBalanced(t, skuA)
	e.wantBalanced(t, skuB)
}

// 券服务明确的拒绝不算它的失败：再多也不会把熔断器打开。
func TestCouponRejectionsDoNotOpenBreaker(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	for i := range 2 * breaker.DefaultFailures {
		o := e.submitWithCoupon(t, "k"+strconv.Itoa(i), 9999)
		e.mustLand(t, o.GetOrderId())
		wantStatus(t, e.load(t, o.GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_FAILED)
	}
	if st := e.svc.couponStatus(); st.Degraded {
		t.Fatalf("coupon status = %+v, want healthy", st)
	}
}

// 券服务答了，但答的数不自洽或者和订单对不上：不写进订单，消息进死信，订单留在 CREATING 等创建超时。
func TestCouponInvalidResponse(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		tamper func(*couponv1.LockResponse)
	}{
		{"another coupon", func(r *couponv1.LockResponse) { r.UserCouponId++ }},
		{"no discount", func(r *couponv1.LockResponse) { r.Discount = nil }},
		{"another currency", func(r *couponv1.LockResponse) { r.Discount.Currency = "USD" }},
		{"zero discount", func(r *couponv1.LockResponse) {
			r.Discount.Amount = 0
			for _, l := range r.GetLines() {
				l.Discount = 0
			}
		}},
		{"negative discount", func(r *couponv1.LockResponse) { r.Discount.Amount = -1 }},
		{"free order", func(r *couponv1.LockResponse) {
			r.Discount.Amount = couponGoods
			r.Lines[0].Discount, r.Lines[1].Discount = 2*priceA, priceB
		}},
		{"lines do not add up", func(r *couponv1.LockResponse) { r.Lines[0].Discount-- }},
		{"line above its amount", func(r *couponv1.LockResponse) {
			r.Lines[0].Discount, r.Lines[1].Discount = 2*priceA+1, r.GetDiscount().GetAmount()-2*priceA-1
		}},
		{"negative line", func(r *couponv1.LockResponse) {
			r.Lines[0].Discount, r.Lines[1].Discount = -1, r.GetDiscount().GetAmount()+1
		}},
		{"missing line", func(r *couponv1.LockResponse) { r.Lines = r.GetLines()[:1] }},
		{"duplicate line", func(r *couponv1.LockResponse) { r.Lines[1].SkuId = r.GetLines()[0].GetSkuId() }},
		{"unknown sku", func(r *couponv1.LockResponse) { r.Lines[1].SkuId = skuMissing }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			// 面额 300：摊到两行是 133 和 167，各种改法都有余地。
			e.coupon.add(7001, couponUser, 300, 0)
			o := e.submitWithCoupon(t, "k", 7001)
			e.coupon.tamperNext(tc.tamper)
			err := e.land(t, o.GetOrderId())
			if !errors.Is(err, ErrUnrecoverable) || !kafkax.IsPermanent(err) {
				t.Fatalf("land err = %v, want a permanent unrecoverable error", err)
			}
			s := e.load(t, o.GetOrderId())
			wantStatus(t, s, orderv1.OrderStatus_ORDER_STATUS_CREATING)
			if s.TotalAmount != 0 || s.DiscountAmount != 0 {
				t.Fatalf("order was priced from an invalid coupon response: total=%d discount=%d", s.TotalAmount, s.DiscountAmount)
			}
			// 收尾：创建超时置为失败，券退回去。
			e.clock.Advance(DefaultCreateTimeout + time.Second)
			e.sweeper.RunOnce(t.Context())
			e.consumeCoupon(t)
			e.wantCoupon(t, 7001, couponAvailable, 0)
		})
	}
}

// 这笔订单上次锁的是另一张券：不可能发生，不自作主张修复，进死信。
func TestCouponLockMismatchIsUnrecoverable(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.coupon.add(7001, couponUser, 100, 0)
	o := e.submitWithCoupon(t, "k", 7001)
	e.coupon.inject(fault{err: errx.New(codes.AlreadyExists, errx.ReasonCouponLockMismatch, "fake: mismatch")})
	if err := e.land(t, o.GetOrderId()); !errors.Is(err, ErrUnrecoverable) || !kafkax.IsPermanent(err) {
		t.Fatalf("land err = %v, want a permanent unrecoverable error", err)
	}
	wantStatus(t, e.load(t, o.GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_CREATING)
	if st := e.svc.couponStatus(); st.Degraded {
		t.Fatalf("coupon status = %+v, want healthy", st)
	}
}

func TestCouponAdmission(t *testing.T) {
	t.Parallel()
	t.Run("negative coupon id", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		_, err := e.svc.SubmitOrder(t.Context(), couponReq("k", -1))
		wantErr(t, err, codes.InvalidArgument, errx.ReasonInvalidArgument)
	})
	t.Run("coupon service not configured", func(t *testing.T) {
		t.Parallel()
		e := newEnvWith(t, envOptions{noCoupon: true})
		_, err := e.svc.SubmitOrder(t.Context(), couponReq("k", 7001))
		wantErr(t, err, codes.FailedPrecondition, errx.ReasonFeatureDisabled)
		// 什么都没有发生：同一个幂等键不带券可以下单。
		o := e.submit(t, couponUser, "k", couponItems())
		e.mustLand(t, o.GetOrderId())
		wantStatus(t, e.load(t, o.GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
	})
	t.Run("switched off", func(t *testing.T) {
		t.Parallel()
		set := degrade.New("order", slog.New(slog.DiscardHandler))
		e := newEnvWith(t, envOptions{degrade: set})
		e.coupon.add(7001, couponUser, 100, 0)
		if err := set.SetMode(SwitchCoupon, degrade.ModeOff); err != nil {
			t.Fatal(err)
		}
		_, err := e.svc.SubmitOrder(t.Context(), couponReq("k", 7001))
		wantErr(t, err, codes.FailedPrecondition, errx.ReasonFeatureDisabled)
		e.submit(t, couponUser, "plain", items(skuA, 1))
		if err := set.SetMode(SwitchCoupon, degrade.ModeAuto); err != nil {
			t.Fatal(err)
		}
		e.submitWithCoupon(t, "k", 7001)
	})
}

// 券号算在幂等键对应的请求内容里。
func TestCouponInRequestHash(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	first := e.submitWithCoupon(t, "k", 7001)
	again := e.submitWithCoupon(t, "k", 7001)
	if again.GetOrderId() != first.GetOrderId() {
		t.Fatalf("replay got order %d, want %d", again.GetOrderId(), first.GetOrderId())
	}
	_, err := e.svc.SubmitOrder(t.Context(), couponReq("k", 7002))
	wantErr(t, err, codes.AlreadyExists, errx.ReasonIdempotencyKeyReused)
	_, err = e.svc.SubmitOrder(t.Context(), couponReq("k", 0))
	wantErr(t, err, codes.AlreadyExists, errx.ReasonIdempotencyKeyReused)

	sorted := []store.Item{{SKUID: skuA, Quantity: 2}}
	if string(submitHash(sorted, nil, nil)) != string(requestHash(sorted)) {
		t.Fatal("a request without delivery or coupon must hash as before")
	}
	d := &store.Delivery{StoreID: 5, Lat: 1, Lng: 2}
	seen := map[string]string{}
	for name, h := range map[string][]byte{
		"plain": submitHash(sorted, nil, nil), "coupon": submitHash(sorted, nil, []int64{7001}), "other coupon": submitHash(sorted, nil, []int64{7002}),
		"delivery": submitHash(sorted, d, nil), "delivery and coupon": submitHash(sorted, d, []int64{7001}),
	} {
		if prev, dup := seen[string(h)]; dup {
			t.Fatalf("%s and %s hash the same", name, prev)
		}
		seen[string(h)] = name
	}
}

// 落库的消息里券号不合法：进死信，不落库。
func TestCouponInvalidSubmittedMessage(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.submit(t, couponUser, "k", items(skuA, 1))
	m, err := eventx.UnmarshalOrderSubmitted(e.submitMessage(t, o.GetOrderId()).Value)
	if err != nil {
		t.Fatal(err)
	}
	m.UserCouponId = -5
	if err := e.svc.HandleOrderSubmitted(t.Context(), m); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("err = %v, want invalid event", err)
	}
	if n := e.orderRows(t); n != 0 {
		t.Fatalf("%d order rows, want 0", n)
	}
}

// ---------- 并发 ----------

// 很多订单各用各的券，消息并发、乱序、重复地投递：每笔订单都进待支付，每张券正好锁一次，金额都对。
func TestCouponConcurrentRedelivered(t *testing.T) {
	t.Parallel()
	e := newConcurrentEnv(t)
	const n = 24
	var msgs []kafkax.Message
	orders := make([]*orderv1.Order, n)
	for i := range n {
		couponID := int64(8000 + i)
		// 一半有门槛、一半没有，面额各不相同。
		e.coupon.add(couponID, couponUser, int64(10+i), int64(i%2)*300)
		orders[i] = e.submitWithCoupon(t, "k"+strconv.Itoa(i), couponID)
		m := e.submitMessage(t, orders[i].GetOrderId())
		msgs = append(msgs, m, m, m)
	}
	r := newRand(t)
	r.Shuffle(len(msgs), func(i, j int) { msgs[i], msgs[j] = msgs[j], msgs[i] })
	e.deliverConcurrently(t, msgs, 16)

	if got := e.coupon.appliedCount(); got != n {
		t.Fatalf("coupons locked %d times, want %d", got, n)
	}
	for i, o := range orders {
		s := e.load(t, o.GetOrderId())
		wantStatus(t, s, orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
		want := int64(10 + i)
		var shares int64
		for _, it := range s.Items {
			shares += it.Discount
		}
		if s.DiscountAmount != want || s.TotalAmount != couponGoods-want || shares != want {
			t.Fatalf("order %d: discount=%d total=%d shares=%d, want discount %d", s.OrderID, s.DiscountAmount, s.TotalAmount, shares, want)
		}
		e.wantCoupon(t, int64(8000+i), couponHeld, o.GetOrderId())
	}
}

// 一个用户拿同一张券同时下很多单：正好一笔进待支付，其余的都是 COUPON_ALREADY_USED，库存和券都不泄漏。
func TestCouponConcurrentSameCoupon(t *testing.T) {
	t.Parallel()
	e := newConcurrentEnv(t)
	const n = 16
	e.coupon.add(7001, couponUser, 100, 0)
	var msgs []kafkax.Message
	ids := make([]int64, n)
	for i := range n {
		o := e.submitWithCoupon(t, "k"+strconv.Itoa(i), 7001)
		ids[i] = o.GetOrderId()
		m := e.submitMessage(t, o.GetOrderId())
		msgs = append(msgs, m, m)
	}
	r := newRand(t)
	r.Shuffle(len(msgs), func(i, j int) { msgs[i], msgs[j] = msgs[j], msgs[i] })
	e.deliverConcurrently(t, msgs, 16)

	var winner int64
	for _, id := range ids {
		s := e.load(t, id)
		switch s.Status {
		case orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT:
			if winner != 0 {
				t.Fatalf("orders %d and %d both hold coupon 7001", winner, id)
			}
			winner = id
			if s.DiscountAmount != 100 {
				t.Fatalf("winner discount = %d, want 100", s.DiscountAmount)
			}
		case orderv1.OrderStatus_ORDER_STATUS_FAILED:
			if s.FailReason != errx.ReasonCouponAlreadyUsed || s.DiscountAmount != 0 {
				t.Fatalf("order %d failed with %q, discount %d", id, s.FailReason, s.DiscountAmount)
			}
		default:
			t.Fatalf("order %d is %s", id, s.Status)
		}
	}
	if winner == 0 {
		t.Fatal("no order got the coupon")
	}
	e.consumeEvents(t)
	e.consumeCoupon(t)
	e.wantCoupon(t, 7001, couponHeld, winner)
	e.wantBalanced(t, skuA)
	e.wantBalanced(t, skuB)
	// 输的 15 笔的预占都释放了：只剩赢的那一笔占着。
	wantStock(t, e.inv, skuA, 1000-2, 2, 0)
}

// 同一条消息被几个消费者同时处理（再平衡时新旧持有者并发）：券只锁一次，订单只推进一次。
// kafkax 平时不会这样，但 Lock 按订单号幂等、MarkReserved 带前置条件，这种时候也得是对的。
func TestCouponConcurrentSameMessage(t *testing.T) {
	t.Parallel()
	e := newConcurrentEnv(t)
	e.coupon.add(7001, couponUser, 100, 0)
	o := e.submitWithCoupon(t, "k", 7001)
	msg := e.submitMessage(t, o.GetOrderId())
	handler := e.svc.SubmitHandler(0)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := handler(t.Context(), msg); err != nil {
				t.Errorf("land: %v", err)
			}
		})
	}
	wg.Wait()
	s := e.load(t, o.GetOrderId())
	wantStatus(t, s, orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
	if s.DiscountAmount != 100 || s.TotalAmount != couponGoods-100 || s.Version != 1 {
		t.Fatalf("discount=%d total=%d version=%d, want 100, %d, 1", s.DiscountAmount, s.TotalAmount, s.Version, couponGoods-100)
	}
	if n := e.coupon.appliedCount(); n != 1 {
		t.Fatalf("coupon locked %d times, want 1", n)
	}
	e.wantEvents(t, o.GetOrderId())
}

// 取消和落库的重复投递抢同一笔带券的订单：不管谁先，订单取消了券就退回去。
func TestCouponConcurrentCancelAndRedelivery(t *testing.T) {
	t.Parallel()
	e := newConcurrentEnv(t)
	const n = 12
	ids := make([]int64, n)
	for i := range n {
		couponID := int64(8000 + i)
		e.coupon.add(couponID, couponUser, 100, 0)
		o := e.submitWithCoupon(t, "k"+strconv.Itoa(i), couponID)
		ids[i] = o.GetOrderId()
		e.mustLand(t, o.GetOrderId())
	}
	handler := e.svc.SubmitHandler(0)
	var wg sync.WaitGroup
	for _, id := range ids {
		msg := e.submitMessage(t, id)
		wg.Go(func() {
			if err := handler(t.Context(), msg); err != nil {
				t.Errorf("land %d: %v", id, err)
			}
		})
		wg.Go(func() {
			if _, err := e.svc.CancelOrder(t.Context(), &orderv1.CancelOrderRequest{OrderId: id, UserId: couponUser}); err != nil {
				t.Errorf("cancel %d: %v", id, err)
			}
		})
	}
	wg.Wait()
	e.consumeEvents(t)
	e.consumeCoupon(t)
	for i, id := range ids {
		wantStatus(t, e.load(t, id), orderv1.OrderStatus_ORDER_STATUS_CANCELLED)
		e.wantEventCoupon(t, id, int64(8000+i))
		e.wantCoupon(t, int64(8000+i), couponAvailable, 0)
	}
	e.wantBalanced(t, skuA)
	var kinds []string
	for _, ev := range e.allEvents(t) {
		if _, ok := ev.GetBody().(*eventv1.OrderEvent_Cancelled); ok {
			kinds = append(kinds, "cancelled")
		}
	}
	if len(kinds) != n {
		t.Fatalf("%d cancelled events, want %d", len(kinds), n)
	}
}
