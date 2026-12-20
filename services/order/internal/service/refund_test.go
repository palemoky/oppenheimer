package service

import (
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/common/v1"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/order/internal/archive"
)

// 这一组测试是退款（设计文档 8b（二），ADR-0068）。
//
// 多数用例用同一笔订单：skuA × 3（单价 100），带一张无门槛减 100 的券，应付 200。
// 一行 3 件付了 200，按累计分摊是 66、67、67：⌊200÷3⌋ = 66，⌊400÷3⌋ − 66 = 67，200 − 133 = 67。
const (
	refundCoupon  = 7101
	refundPayable = 3*priceA - 100
	refundPayment = 501
)

const (
	refundProcessing = orderv1.RefundStatus_REFUND_STATUS_PROCESSING
	refundOK         = orderv1.RefundStatus_REFUND_STATUS_SUCCEEDED
	refundKO         = orderv1.RefundStatus_REFUND_STATUS_FAILED
)

// paidThree 下那一笔 skuA × 3、带券的订单并付清。
func (e *env) paidThree(t *testing.T, key string) *orderv1.Order {
	t.Helper()
	e.coupon.add(refundCoupon, couponUser, 100, 0)
	req := submitReq(couponUser, key, items(skuA, 3))
	req.UserCouponId = refundCoupon
	resp, err := e.svc.SubmitOrder(t.Context(), req)
	if err != nil {
		t.Fatalf("SubmitOrder: %v", err)
	}
	id := resp.GetOrder().GetOrderId()
	e.mustLand(t, id)
	if reply, err := e.pay(t, id, refundPayment, refundPayable, true); err != nil || reply.GetDisposition() != accepted {
		t.Fatalf("pay: %v, %v", reply, err)
	}
	o := e.load(t, id)
	wantStatus(t, o, orderv1.OrderStatus_ORDER_STATUS_PAID)
	return toProto(o)
}

func refundReq(o *orderv1.Order, key string, pairs ...int64) *orderv1.RequestRefundRequest {
	req := &orderv1.RequestRefundRequest{OrderId: o.GetOrderId(), UserId: o.GetUserId(), IdempotencyKey: key}
	for i := 0; i+1 < len(pairs); i += 2 {
		req.Items = append(req.Items, &orderv1.RequestRefundItem{SkuId: pairs[i], Quantity: int32(pairs[i+1])})
	}
	return req
}

func (e *env) refund(t *testing.T, o *orderv1.Order, key string, pairs ...int64) *orderv1.Refund {
	t.Helper()
	resp, err := e.svc.RequestRefund(t.Context(), refundReq(o, key, pairs...))
	if err != nil {
		t.Fatalf("RequestRefund %s: %v", key, err)
	}
	return resp.GetRefund()
}

func refundCompletion(r *orderv1.Refund, succeeded bool, reason string) *eventv1.PaymentEvent {
	return &eventv1.PaymentEvent{
		PaymentId: refundPayment, OrderId: r.GetOrderId(), UserId: r.GetUserId(),
		Body: &eventv1.PaymentEvent_RefundCompleted{RefundCompleted: &eventv1.RefundCompleted{
			RefundId: r.GetRefundId(), Succeeded: succeeded, Reason: reason,
			Amount: &commonv1.Money{Amount: r.GetAmount().GetAmount(), Currency: r.GetAmount().GetCurrency()},
		}},
	}
}

// settle 投递支付服务对退款的答复。
func (e *env) settle(t *testing.T, r *orderv1.Refund, succeeded bool) {
	t.Helper()
	reason := ""
	if !succeeded {
		reason = errx.ReasonRefundExceedsPayment
	}
	if err := e.svc.HandlePaymentEvent(t.Context(), refundCompletion(r, succeeded, reason)); err != nil {
		t.Fatalf("settle refund %d: %v", r.GetRefundId(), err)
	}
}

func (e *env) refunds(t *testing.T, o *orderv1.Order) []*orderv1.Refund {
	t.Helper()
	resp, err := e.svc.ListRefunds(t.Context(), &orderv1.ListRefundsRequest{OrderId: o.GetOrderId(), UserId: o.GetUserId()})
	if err != nil {
		t.Fatalf("ListRefunds: %v", err)
	}
	return resp.GetRefunds()
}

// refundEvents 返回 outbox 里这笔订单的 refund_requested 和 refunded，各按写入顺序。
func (e *env) refundEvents(t *testing.T, orderID int64) (requested []*eventv1.OrderEvent, refunded []*eventv1.OrderEvent) {
	t.Helper()
	for _, ev := range e.allEvents(t) {
		if ev.GetOrderId() != orderID {
			continue
		}
		switch {
		case ev.GetRefundRequested() != nil:
			requested = append(requested, ev)
		case ev.GetRefunded() != nil:
			refunded = append(refunded, ev)
		}
	}
	return requested, refunded
}

func wantRefund(t *testing.T, r *orderv1.Refund, st orderv1.RefundStatus, amount int64) {
	t.Helper()
	if r.GetStatus() != st || r.GetAmount().GetAmount() != amount || r.GetAmount().GetCurrency() != "CNY" {
		t.Fatalf("refund %d = %s %v, want %s %d CNY", r.GetRefundId(), r.GetStatus(), r.GetAmount(), st, amount)
	}
}

// 分两次把一笔订单退完：金额按累计分摊，退完时一分不差；订单行自始至终不变；
// 事件带着支付服务和券服务各自要的东西。
func TestRefundInTwoStepsReturnsExactlyWhatWasPaid(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.paidThree(t, "k")
	before := e.load(t, o.GetOrderId())

	first := e.refund(t, o, "r1", skuA, 1)
	wantRefund(t, first, refundProcessing, 66)
	if len(first.GetItems()) != 1 || first.GetItems()[0].GetQuantity() != 1 || first.GetItems()[0].GetAmount().GetAmount() != 66 ||
		first.GetOrderId() != o.GetOrderId() || first.GetUserId() != couponUser || first.GetCompleteTime() != nil {
		t.Fatalf("first refund = %v", first)
	}
	if slot, want := e.router.ForOrder(first.GetRefundId()), e.router.ForOrder(o.GetOrderId()); slot != want {
		t.Fatalf("refund id is in slot %d, its order in slot %d", slot, want)
	}
	requested, refunded := e.refundEvents(t, o.GetOrderId())
	if len(requested) != 1 || len(refunded) != 0 {
		t.Fatalf("after the request: %d refund_requested, %d refunded", len(requested), len(refunded))
	}
	rr := requested[0].GetRefundRequested()
	if rr.GetRefundId() != first.GetRefundId() || rr.GetPaymentId() != refundPayment ||
		rr.GetAmount().GetAmount() != 66 || rr.GetAmount().GetCurrency() != "CNY" {
		t.Fatalf("refund_requested = %v", rr)
	}
	// 给支付服务的事件不带券号：券服务在钱退掉之前没有事可做。
	if requested[0].GetUserCouponId() != 0 || requested[0].GetUserId() != couponUser {
		t.Fatalf("refund_requested envelope = %v", requested[0])
	}

	e.settle(t, first, true)
	_, refunded = e.refundEvents(t, o.GetOrderId())
	if len(refunded) != 1 {
		t.Fatalf("%d refunded events, want 1", len(refunded))
	}
	body := refunded[0].GetRefunded()
	if body.GetRefundId() != first.GetRefundId() || body.GetOrderFullyRefunded() || len(body.GetLines()) != 1 {
		t.Fatalf("refunded = %v", body)
	}
	if l := body.GetLines()[0]; l.GetSkuId() != skuA || l.GetQuantity() != 1 || l.GetLineQuantity() != 3 || l.GetRefundedQuantity() != 1 {
		t.Fatalf("refunded line = %v", l)
	}
	if refunded[0].GetUserCouponId() != refundCoupon || !slices.Equal(refunded[0].GetUserCouponIds(), []int64{refundCoupon}) {
		t.Fatalf("refunded carries coupon %d %v, want %d", refunded[0].GetUserCouponId(), refunded[0].GetUserCouponIds(), refundCoupon)
	}

	second := e.refund(t, o, "r2", skuA, 2)
	wantRefund(t, second, refundProcessing, 134)
	e.settle(t, second, true)
	_, refunded = e.refundEvents(t, o.GetOrderId())
	if len(refunded) != 2 {
		t.Fatalf("%d refunded events, want 2", len(refunded))
	}
	body = refunded[1].GetRefunded()
	if !body.GetOrderFullyRefunded() || body.GetLines()[0].GetQuantity() != 2 || body.GetLines()[0].GetRefundedQuantity() != 3 {
		t.Fatalf("second refunded = %v", body)
	}

	// 从新到旧，两张都成功，加起来正好是付的钱。
	got := e.refunds(t, o)
	if len(got) != 2 || got[0].GetRefundId() != second.GetRefundId() || got[1].GetRefundId() != first.GetRefundId() {
		t.Fatalf("ListRefunds = %v", got)
	}
	wantRefund(t, got[0], refundOK, 134)
	wantRefund(t, got[1], refundOK, 66)
	if got[0].GetCompleteTime() == nil || got[0].GetFailReason() != "" {
		t.Fatalf("settled refund = %v", got[0])
	}
	if sum := got[0].GetAmount().GetAmount() + got[1].GetAmount().GetAmount(); sum != refundPayable {
		t.Fatalf("refunded %d in total, the order was paid %d", sum, refundPayable)
	}

	// 订单行一个字节都没有变：状态仍然是 PAID，版本号没有动（CDC、商家索引、查询缓存都看不到退款）。
	after := e.load(t, o.GetOrderId())
	if after.Status != before.Status || after.Version != before.Version || !after.UpdatedAt.Equal(before.UpdatedAt) ||
		after.TotalAmount != before.TotalAmount || !slices.Equal(after.Items, before.Items) {
		t.Fatalf("order row changed by refunds:\nbefore %+v\nafter  %+v", before, after)
	}
	// 没有东西可退了。
	_, err := e.svc.RequestRefund(t.Context(), refundReq(o, "r3", skuA, 1))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonRefundQuantityExceeded)
	// 假的券服务不认识新事件，但也不该把它当成别的。
	e.consumeCoupon(t)
	e.wantCoupon(t, refundCoupon, couponRedeemed, o.GetOrderId())
}

// 没有用券的两行订单：只退其中一行的一部分，另一行不受影响；整单退完的标记要等每一行都退完。
func TestRefundCoversOnlyTheRequestedLines(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	sub := e.submit(t, 1, "k", items(skuA, 2, skuB, 1))
	e.mustLand(t, sub.GetOrderId())
	if _, err := e.pay(t, sub.GetOrderId(), refundPayment, 2*priceA+priceB, true); err != nil {
		t.Fatal(err)
	}
	o := toProto(e.load(t, sub.GetOrderId()))

	r1 := e.refund(t, o, "r1", skuB, 1)
	wantRefund(t, r1, refundProcessing, priceB)
	e.settle(t, r1, true)
	r2 := e.refund(t, o, "r2", skuA, 2)
	wantRefund(t, r2, refundProcessing, 2*priceA)
	e.settle(t, r2, true)

	_, refunded := e.refundEvents(t, o.GetOrderId())
	if len(refunded) != 2 || refunded[0].GetRefunded().GetOrderFullyRefunded() || !refunded[1].GetRefunded().GetOrderFullyRefunded() {
		t.Fatalf("refunded events = %v", refunded)
	}
	// 没有用券的订单，事件不带券号：券服务不处理它。
	if refunded[0].GetUserCouponId() != 0 || len(refunded[0].GetUserCouponIds()) != 0 {
		t.Fatalf("refunded of an order without coupons carries %d", refunded[0].GetUserCouponId())
	}
}

// 受理时的各种拒绝。拒绝不留下任何东西。
func TestRequestRefundRefusals(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.paidThree(t, "k")
	pending := e.mustPending(t, couponUser, "pending")
	rows := e.outboxRows(t)

	bad := map[string]*orderv1.RequestRefundRequest{
		"no order id":       {UserId: couponUser, IdempotencyKey: "x", Items: refundReq(o, "", skuA, 1).GetItems()},
		"no user id":        {OrderId: o.GetOrderId(), IdempotencyKey: "x", Items: refundReq(o, "", skuA, 1).GetItems()},
		"no key":            refundReq(o, "", skuA, 1),
		"key too long":      refundReq(o, string(make([]byte, maxIdempotencyKeyLen+1)), skuA, 1),
		"no items":          refundReq(o, "x"),
		"zero quantity":     refundReq(o, "x", skuA, 0),
		"negative quantity": refundReq(o, "x", skuA, -1),
		"bad sku":           refundReq(o, "x", 0, 1),
		"duplicate sku":     refundReq(o, "x", skuA, 1, skuA, 1),
		"sku not in order":  refundReq(o, "x", skuB, 1),
	}
	for name, req := range bad {
		if _, err := e.svc.RequestRefund(t.Context(), req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: err = %v, want InvalidArgument", name, err)
		}
	}

	_, err := e.svc.RequestRefund(t.Context(), refundReq(o, "x", skuA, 4))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonRefundQuantityExceeded)
	_, err = e.svc.RequestRefund(t.Context(), refundReq(pending, "x", skuA, 1))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonOrderNotRefundable)

	// 别人的订单、不存在的订单：都是不存在。
	other := refundReq(o, "x", skuA, 1)
	other.UserId = couponUser + 1
	_, err = e.svc.RequestRefund(t.Context(), other)
	wantErr(t, err, codes.NotFound, errx.ReasonOrderNotFound)
	missing := refundReq(o, "x", skuA, 1)
	missing.OrderId = o.GetOrderId() + 64 // 同一个分片基因的另一个订单号
	_, err = e.svc.RequestRefund(t.Context(), missing)
	wantErr(t, err, codes.NotFound, errx.ReasonOrderNotFound)
	_, err = e.svc.ListRefunds(t.Context(), &orderv1.ListRefundsRequest{OrderId: o.GetOrderId(), UserId: couponUser + 1})
	wantErr(t, err, codes.NotFound, errx.ReasonOrderNotFound)

	if n := e.count(t, "refunds", ""); n != 0 {
		t.Fatalf("%d refunds recorded by refused requests", n)
	}
	if got := e.outboxRows(t); got != rows {
		t.Fatalf("refused requests wrote %d outbox rows", got-rows)
	}
	if got := e.refunds(t, o); len(got) != 0 {
		t.Fatalf("ListRefunds of an order without refunds = %v", got)
	}
}

// 退款时限从支付的时刻算起，到点的那一刻就不能退了。在时限内受理的退款之后照常出结果。
func TestRefundWindow(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.paidThree(t, "k")

	e.clock.Advance(RefundWindow - time.Second)
	inTime := e.refund(t, o, "r1", skuA, 1)
	e.clock.Advance(time.Second)
	_, err := e.svc.RequestRefund(t.Context(), refundReq(o, "r2", skuA, 1))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonRefundWindowClosed)

	// 过了时限用原来的幂等键重试，拿到的是原来那一张，不是“超过时限”。
	again := e.refund(t, o, "r1", skuA, 1)
	if again.GetRefundId() != inTime.GetRefundId() {
		t.Fatalf("replay after the window = refund %d, want %d", again.GetRefundId(), inTime.GetRefundId())
	}
	e.settle(t, inTime, true)
	wantRefund(t, e.refunds(t, o)[0], refundOK, 66)
}

// 退款时限必须明显小于订单在热库里至少停留的时间：受理退款只看热库。
func TestRefundWindowFitsInHotAge(t *testing.T) {
	t.Parallel()
	if RefundWindow > archive.MinHotAge/2 {
		t.Fatalf("RefundWindow %s is too close to archive.MinHotAge %s", RefundWindow, archive.MinHotAge)
	}
}

// 同一个幂等键：内容相同返回同一张、不再写任何东西；内容不同（件数、SKU、订单）是复用。
func TestRequestRefundIsIdempotent(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.paidThree(t, "k")
	first := e.refund(t, o, "r1", skuA, 1)
	rows := e.outboxRows(t)

	again := e.refund(t, o, "r1", skuA, 1)
	if again.GetRefundId() != first.GetRefundId() || again.GetAmount().GetAmount() != 66 {
		t.Fatalf("replay = %v, want refund %d", again, first.GetRefundId())
	}
	if n := e.count(t, "refunds", ""); n != 1 {
		t.Fatalf("%d refunds after a replay, want 1", n)
	}
	if got := e.outboxRows(t); got != rows {
		t.Fatalf("replay wrote %d outbox rows", got-rows)
	}

	_, err := e.svc.RequestRefund(t.Context(), refundReq(o, "r1", skuA, 2))
	wantErr(t, err, codes.AlreadyExists, errx.ReasonIdempotencyKeyReused)

	// 同一个用户的另一笔订单用同一个幂等键。
	sub := e.submit(t, couponUser, "k2", items(skuA, 3))
	e.mustLand(t, sub.GetOrderId())
	if _, err := e.pay(t, sub.GetOrderId(), refundPayment+1, 3*priceA, true); err != nil {
		t.Fatal(err)
	}
	_, err = e.svc.RequestRefund(t.Context(), refundReq(toProto(e.load(t, sub.GetOrderId())), "r1", skuA, 1))
	wantErr(t, err, codes.AlreadyExists, errx.ReasonIdempotencyKeyReused)

	// 出了结果之后重放，拿到的是现在的状态。
	e.settle(t, first, true)
	wantRefund(t, e.refund(t, o, "r1", skuA, 1), refundOK, 66)
}

// 在处理的退款占着件数；失败的退款把件数放回来，后面的退款把它没退的钱补齐，退完时仍然一分不差。
func TestFailedRefundReleasesItsQuantity(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.paidThree(t, "k")

	first := e.refund(t, o, "r1", skuA, 1)  // 66
	second := e.refund(t, o, "r2", skuA, 1) // 133 - 66 = 67
	wantRefund(t, second, refundProcessing, 67)
	// 两张都在处理，只剩 1 件可退。
	_, err := e.svc.RequestRefund(t.Context(), refundReq(o, "r3", skuA, 2))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonRefundQuantityExceeded)

	e.settle(t, first, false)
	failed := e.refunds(t, o)[1]
	wantRefund(t, failed, refundKO, 66)
	if failed.GetFailReason() != errx.ReasonRefundExceedsPayment || failed.GetCompleteTime() == nil {
		t.Fatalf("failed refund = %v", failed)
	}
	if _, refunded := e.refundEvents(t, o.GetOrderId()); len(refunded) != 0 {
		t.Fatalf("a failed refund produced %d refunded events", len(refunded))
	}

	// 现在占着 1 件、记了 67。再退 2 件：累计 3 件应退 200，减去 67。
	third := e.refund(t, o, "r3", skuA, 2)
	wantRefund(t, third, refundProcessing, 133)
	e.settle(t, second, true)
	e.settle(t, third, true)

	var sum int64
	for _, r := range e.refunds(t, o) {
		if r.GetStatus() == refundOK {
			sum += r.GetAmount().GetAmount()
		}
	}
	if sum != refundPayable {
		t.Fatalf("succeeded refunds add up to %d, the order was paid %d", sum, refundPayable)
	}
	_, refunded := e.refundEvents(t, o.GetOrderId())
	if len(refunded) != 2 || refunded[0].GetRefunded().GetOrderFullyRefunded() || !refunded[1].GetRefunded().GetOrderFullyRefunded() {
		t.Fatalf("refunded events = %v", refunded)
	}
	// 累计件数只数成功的：第二张成功时 1 件，第三张成功时 3 件。
	if a, b := refunded[0].GetRefunded().GetLines()[0].GetRefundedQuantity(), refunded[1].GetRefunded().GetLines()[0].GetRefundedQuantity(); a != 1 || b != 3 {
		t.Fatalf("cumulative refunded quantities = %d, %d, want 1, 3", a, b)
	}
}

// 支付服务的答复重复投递：只有第一次生效。
func TestRefundCompletionIsIdempotent(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.paidThree(t, "k")
	r := e.refund(t, o, "r1", skuA, 1)

	e.settle(t, r, true)
	rows, kicks := e.outboxRows(t), e.kicks()
	for range 3 {
		e.settle(t, r, true)
	}
	// 迟到的、说法相反的答复也不改已经有结果的退款单。
	e.settle(t, r, false)
	if got := e.outboxRows(t); got != rows || e.kicks() != kicks {
		t.Fatalf("redelivered completions wrote %d outbox rows and kicked %d times", got-rows, e.kicks()-kicks)
	}
	wantRefund(t, e.refunds(t, o)[0], refundOK, 66)
}

// 对不上的答复重试也不会变好：标成 ErrInvalidEvent，什么都不改。
func TestRefundCompletionRejectsInconsistentEvents(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.paidThree(t, "k")
	r := e.refund(t, o, "r1", skuA, 1)
	sub := e.submit(t, couponUser, "k2", items(skuA, 1))
	e.mustLand(t, sub.GetOrderId())

	mutate := func(fn func(ev *eventv1.PaymentEvent)) *eventv1.PaymentEvent {
		ev := refundCompletion(r, true, "")
		fn(ev)
		return ev
	}
	bad := map[string]*eventv1.PaymentEvent{
		"no order id":    mutate(func(ev *eventv1.PaymentEvent) { ev.OrderId = 0 }),
		"no refund id":   mutate(func(ev *eventv1.PaymentEvent) { ev.GetRefundCompleted().RefundId = 0 }),
		"unknown refund": mutate(func(ev *eventv1.PaymentEvent) { ev.GetRefundCompleted().RefundId += 64 }),
		"other order":    mutate(func(ev *eventv1.PaymentEvent) { ev.OrderId = sub.GetOrderId() }),
		"missing order":  mutate(func(ev *eventv1.PaymentEvent) { ev.OrderId += 64 }),
		"wrong amount":   mutate(func(ev *eventv1.PaymentEvent) { ev.GetRefundCompleted().Amount.Amount++ }),
		"wrong currency": mutate(func(ev *eventv1.PaymentEvent) { ev.GetRefundCompleted().Amount.Currency = "USD" }),
		"no amount":      mutate(func(ev *eventv1.PaymentEvent) { ev.GetRefundCompleted().Amount = nil }),
	}
	for name, ev := range bad {
		if err := e.svc.HandlePaymentEvent(t.Context(), ev); !errors.Is(err, ErrInvalidEvent) {
			t.Errorf("%s: err = %v, want ErrInvalidEvent", name, err)
		}
	}
	wantRefund(t, e.refunds(t, o)[0], refundProcessing, 66)
	if _, refunded := e.refundEvents(t, o.GetOrderId()); len(refunded) != 0 {
		t.Fatalf("inconsistent completions produced %d refunded events", len(refunded))
	}
}

// 同一笔订单的很多张退款同时到：订单行锁让它们排队，件数不超，金额加起来正好是付的钱。
func TestConcurrentRefundsNeverExceedTheOrder(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.paidThree(t, "k")

	const callers = 12
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		accepted []*orderv1.Refund
	)
	for i := range callers {
		wg.Go(func() {
			resp, err := e.svc.RequestRefund(t.Context(), refundReq(o, "r"+strconv.Itoa(i), skuA, 1))
			if err != nil {
				if errx.Reason(err) != errx.ReasonRefundQuantityExceeded {
					t.Errorf("caller %d: %v", i, err)
				}
				return
			}
			mu.Lock()
			accepted = append(accepted, resp.GetRefund())
			mu.Unlock()
		})
	}
	wg.Wait()
	if len(accepted) != 3 {
		t.Fatalf("%d refunds accepted for 3 units", len(accepted))
	}
	var sum int64
	for _, r := range accepted {
		sum += r.GetAmount().GetAmount()
	}
	if sum != refundPayable {
		t.Fatalf("accepted refunds add up to %d, the order was paid %d", sum, refundPayable)
	}

	// 答复也同时到，每一张再重复一次：每张退款单恰好一条 refunded，最后一条说整单退完。
	for _, r := range accepted {
		for range 2 {
			wg.Go(func() {
				if err := e.svc.HandlePaymentEvent(t.Context(), refundCompletion(r, true, "")); err != nil {
					t.Errorf("settle refund %d: %v", r.GetRefundId(), err)
				}
			})
		}
	}
	wg.Wait()
	_, refunded := e.refundEvents(t, o.GetOrderId())
	if len(refunded) != 3 {
		t.Fatalf("%d refunded events for 3 refunds", len(refunded))
	}
	for i, ev := range refunded {
		l := ev.GetRefunded().GetLines()[0]
		// 累计件数是在订单行的锁里数的，和事件写入的先后一致。
		if int(l.GetRefundedQuantity()) != i+1 || ev.GetRefunded().GetOrderFullyRefunded() != (i == 2) {
			t.Fatalf("refunded event %d = %v", i, ev.GetRefunded())
		}
	}
}

// 同一个幂等键的请求同时到：只有一张退款单，所有人拿到的都是它。
func TestConcurrentRefundReplaysCreateOneRefund(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.paidThree(t, "k")

	const callers = 10
	ids := make([]int64, callers)
	var wg sync.WaitGroup
	for i := range callers {
		wg.Go(func() {
			resp, err := e.svc.RequestRefund(t.Context(), refundReq(o, "same", skuA, 2))
			if err != nil {
				t.Errorf("caller %d: %v", i, err)
				return
			}
			ids[i] = resp.GetRefund().GetRefundId()
		})
	}
	wg.Wait()
	if n := e.count(t, "refunds", ""); n != 1 {
		t.Fatalf("%d refunds for one idempotency key", n)
	}
	for i, id := range ids {
		if id != ids[0] {
			t.Fatalf("caller %d got refund %d, caller 0 got %d", i, id, ids[0])
		}
	}
	if requested, _ := e.refundEvents(t, o.GetOrderId()); len(requested) != 1 {
		t.Fatalf("%d refund_requested events for one refund", len(requested))
	}
}
