package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	commonv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/common/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	paymentv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/payment/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
)

// fakePayments 是关单前查支付单用的假支付服务：按订单号存支付单，没有的答 PAYMENT_NOT_FOUND。
type fakePayments struct {
	mu       sync.Mutex
	payments map[int64]*paymentv1.Payment // 订单号 → 支付单
	err      error                        // 非空时每次查询都返回它
	lookups  int
}

func newFakePayments() *fakePayments {
	return &fakePayments{payments: map[int64]*paymentv1.Payment{}}
}

func (f *fakePayments) GetPayment(_ context.Context, in *paymentv1.GetPaymentRequest, _ ...grpc.CallOption) (*paymentv1.GetPaymentResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lookups++
	if f.err != nil {
		return nil, f.err
	}
	p, ok := f.payments[in.GetOrderId()]
	// 和支付服务一样：不是这个用户的支付单也答“没有”。
	if !ok || p.GetUserId() != in.GetUserId() {
		return nil, errx.New(codes.NotFound, errx.ReasonPaymentNotFound, "payment for order %d not found", in.GetOrderId())
	}
	return &paymentv1.GetPaymentResponse{Payment: p}, nil
}

// put 记一张支付单，金额取订单的应付金额。
func (f *fakePayments) put(o *orderv1.Order, paymentID int64, st paymentv1.PaymentStatus) {
	f.putAmount(o, paymentID, st, o.GetTotal().GetAmount())
}

func (f *fakePayments) putAmount(o *orderv1.Order, paymentID int64, st paymentv1.PaymentStatus, amount int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.payments[o.GetOrderId()] = &paymentv1.Payment{
		PaymentId: paymentID,
		OrderId:   o.GetOrderId(),
		UserId:    o.GetUserId(),
		Status:    st,
		Amount:    &commonv1.Money{Amount: amount, Currency: "CNY"},
	}
}

func (f *fakePayments) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *fakePayments) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lookups
}

const (
	paySucceeded = paymentv1.PaymentStatus_PAYMENT_STATUS_SUCCEEDED
	statusPaid   = orderv1.OrderStatus_ORDER_STATUS_PAID
	statusClosed = orderv1.OrderStatus_ORDER_STATUS_CLOSED
	statusPend   = orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT
)

// 支付成功而结果没有记到订单上（消息丢了，或者记上的那个事务丢了）：到期时不关单，订单变成已支付，
// 写的事件和正常处理支付结果时一样。sweeper 和延迟关单两条路都是。
func TestCloseAppliesSucceededPaymentFirst(t *testing.T) {
	t.Parallel()
	for _, by := range []string{"sweeper", "delay"} {
		t.Run(by, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			o := e.mustPending(t, 1, "k")
			e.payments.put(o, 501, paySucceeded)
			e.clock.Advance(DefaultPaymentTimeout + time.Second)

			closeBy := func() {
				t.Helper()
				if by == "sweeper" {
					e.sweeper.RunOnce(t.Context())
				} else if err := e.closeDue(t, o.GetOrderId()); err != nil {
					t.Fatalf("close due: %v", err)
				}
			}
			closeBy()
			stored := e.load(t, o.GetOrderId())
			wantStatus(t, stored, statusPaid)
			if stored.PaymentID != 501 {
				t.Errorf("payment_id = %d, want 501", stored.PaymentID)
			}
			e.wantEvents(t, o.GetOrderId(), "paid", "handled")
			wantReply(t, e.reply(t, 501), nil, accepted, "")

			// 再来一次、真正的那条消息晚到：都不再写任何东西。
			closeBy()
			if _, err := e.pay(t, o.GetOrderId(), 501, o.GetTotal().GetAmount(), true); err != nil {
				t.Fatalf("late payment event: %v", err)
			}
			wantStatus(t, e.load(t, o.GetOrderId()), statusPaid)
			e.wantEvents(t, o.GetOrderId(), "paid", "handled")
		})
	}
}

// 没有支付单、支付还没有结果、失败、已退款：照常关单。待出结果的支付之后成功了，走原来的退款。
func TestCloseProceedsWithoutSucceededPayment(t *testing.T) {
	t.Parallel()
	cases := map[string]paymentv1.PaymentStatus{
		"none":     paymentv1.PaymentStatus_PAYMENT_STATUS_UNSPECIFIED,
		"pending":  paymentv1.PaymentStatus_PAYMENT_STATUS_PENDING,
		"failed":   paymentv1.PaymentStatus_PAYMENT_STATUS_FAILED,
		"refunded": paymentv1.PaymentStatus_PAYMENT_STATUS_REFUNDED,
	}
	for name, st := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			o := e.mustPending(t, 1, "k")
			if name != "none" {
				e.payments.put(o, 502, st)
			}
			e.clock.Advance(DefaultPaymentTimeout + time.Second)
			before := e.payments.count()
			e.sweeper.RunOnce(t.Context())
			wantStatus(t, e.load(t, o.GetOrderId()), statusClosed)
			e.wantEvents(t, o.GetOrderId(), "closed")
			if got := e.payments.count() - before; got != 1 {
				t.Errorf("payment lookups = %d, want 1", got)
			}
			if name == "pending" {
				reply, err := e.pay(t, o.GetOrderId(), 502, o.GetTotal().GetAmount(), true)
				wantReply(t, reply, err, refundRequired, errx.ReasonOrderNotPayable)
			}
		})
	}
}

// 别人的支付单不算数：支付服务按用户核对，答“没有”，订单照常关。
func TestCloseIgnoresPaymentOfAnotherUser(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.mustPending(t, 1, "k")
	e.payments.put(&orderv1.Order{OrderId: o.GetOrderId(), UserId: 2, Total: o.GetTotal()}, 503, paySucceeded)
	e.clock.Advance(DefaultPaymentTimeout + time.Second)
	e.sweeper.RunOnce(t.Context())
	wantStatus(t, e.load(t, o.GetOrderId()), statusClosed)
}

// 问不到支付服务（降级、不可用、超时）时不关单：延迟关单返回错误让消费者重试，sweeper 留到下一轮。
// 支付服务回来之后照常关。
func TestCloseWaitsWhilePaymentServiceIsUnreachable(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.mustPending(t, 1, "k")
	e.clock.Advance(DefaultPaymentTimeout + time.Second)

	for _, down := range []error{
		errx.Degraded(errx.ReasonPaymentUnavailable, "payment database is unavailable"),
		errx.New(codes.Unavailable, "", "upstream connect error"),
		context.DeadlineExceeded,
	} {
		e.payments.fail(down)
		err := e.closeDue(t, o.GetOrderId())
		if err == nil {
			t.Fatalf("close due with payment lookup failing with %v: no error", down)
		}
		if errors.Is(err, ErrInvalidEvent) || errors.Is(err, ErrUnrecoverable) {
			t.Fatalf("close due err = %v: must stay retryable, not go to the dead letter topic", err)
		}
		e.sweeper.RunOnce(t.Context())
		wantStatus(t, e.load(t, o.GetOrderId()), statusPend)
		e.wantEvents(t, o.GetOrderId())
	}

	e.payments.fail(nil)
	e.sweeper.RunOnce(t.Context())
	wantStatus(t, e.load(t, o.GetOrderId()), statusClosed)
	e.wantEvents(t, o.GetOrderId(), "closed")
}

// 有一笔成功的支付，但它早就处理过、结论是退款（金额不符），订单一直是待支付：到期照常关，
// 不会因为“有一笔成功的支付”永远关不掉，也不重复写答复。
func TestCloseStillClosesWhenSucceededPaymentWasRejected(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.mustPending(t, 1, "k")
	wrong := o.GetTotal().GetAmount() + 1
	reply, err := e.pay(t, o.GetOrderId(), 504, wrong, true)
	wantReply(t, reply, err, refundRequired, errx.ReasonAmountMismatch)
	e.payments.putAmount(o, 504, paySucceeded, wrong)

	e.clock.Advance(DefaultPaymentTimeout + time.Second)
	e.sweeper.RunOnce(t.Context())
	wantStatus(t, e.load(t, o.GetOrderId()), statusClosed)
	e.wantEvents(t, o.GetOrderId(), "handled", "closed")
}

// 关单前查到的成功支付金额和订单对不上：和正常收到这样一条结果时一样，记下来、要求退款，订单照常关。
func TestCloseRejectsSucceededPaymentWithWrongAmount(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.mustPending(t, 1, "k")
	e.payments.putAmount(o, 505, paySucceeded, o.GetTotal().GetAmount()+1)
	e.clock.Advance(DefaultPaymentTimeout + time.Second)
	e.sweeper.RunOnce(t.Context())
	wantStatus(t, e.load(t, o.GetOrderId()), statusClosed)
	e.wantEvents(t, o.GetOrderId(), "handled", "closed")
	wantReply(t, e.reply(t, 505), nil, refundRequired, errx.ReasonAmountMismatch)
}

// 没有配支付服务（Deps.Payments 为空）时关单前不查，和以前一样。
func TestCloseWithoutPaymentLookupConfigured(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.svc.payments = nil
	o := e.mustPending(t, 1, "k")
	e.payments.put(o, 506, paySucceeded)
	e.clock.Advance(DefaultPaymentTimeout + time.Second)
	e.sweeper.RunOnce(t.Context())
	wantStatus(t, e.load(t, o.GetOrderId()), statusClosed)
	if n := e.payments.count(); n != 0 {
		t.Errorf("payment lookups = %d, want 0", n)
	}
}

// 并发：每个订单都有一笔成功的支付，到期的那一刻延迟关单、几个 sweeper、真正的支付结果消息一起到。
// 不管谁先，每个订单都是已支付，paid 和答复各写一次，没有一个被关掉。
func TestCloseAndPaymentEventRaceEndsPaid(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	const n = 12
	orders := make([]*orderv1.Order, n)
	for i := range orders {
		orders[i] = e.mustPending(t, 1, fmt.Sprintf("k%d", i))
		e.payments.put(orders[i], int64(600+i), paySucceeded)
	}
	e.clock.Advance(DefaultPaymentTimeout + time.Second)

	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 3 {
		sw, err := NewSweeper(e.svc, SweeperConfig{})
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			<-start
			sw.RunOnce(t.Context())
		})
	}
	for i, o := range orders {
		wg.Go(func() {
			<-start
			if err := e.closeDue(t, o.GetOrderId()); err != nil {
				t.Errorf("close due: %v", err)
			}
		})
		wg.Go(func() {
			<-start
			if err := e.svc.HandlePaymentEvent(t.Context(), paymentEvent(o.GetOrderId(), int64(600+i), o.GetTotal().GetAmount(), true)); err != nil {
				t.Errorf("payment event: %v", err)
			}
		})
	}
	close(start)
	wg.Wait()

	for i, o := range orders {
		stored := e.load(t, o.GetOrderId())
		wantStatus(t, stored, statusPaid)
		if stored.PaymentID != int64(600+i) {
			t.Errorf("order %d payment_id = %d, want %d", o.GetOrderId(), stored.PaymentID, 600+i)
		}
		e.wantEvents(t, o.GetOrderId(), "paid", "handled")
		wantReply(t, e.reply(t, int64(600+i)), nil, accepted, "")
	}
}
