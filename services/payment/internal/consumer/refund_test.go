package consumer_test

import (
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/api/eventx"
	commonv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/common/v1"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	paymentv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/payment/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/services/payment/internal/consumer"
	"github.com/palemoky/oppenheimer/services/payment/internal/store"
)

// 这一组测试是已支付订单的退款（设计文档 8b（二）第 5 节，ADR-0068）。测试里的支付单金额是 1999。

func refundRequest(p store.Payment, refundID, amount int64) *eventv1.OrderEvent {
	return &eventv1.OrderEvent{
		OrderId: p.OrderID,
		UserId:  p.UserID,
		Body: &eventv1.OrderEvent_RefundRequested{RefundRequested: &eventv1.RefundRequested{
			RefundId:  refundID,
			PaymentId: p.PaymentID,
			Amount:    &commonv1.Money{Amount: amount, Currency: p.Currency},
		}},
	}
}

// completions 返回 outbox 里的退款答复，按写入顺序，并检查 topic 和 key。
func (e *env) completions(t *testing.T) []*eventv1.PaymentEvent {
	t.Helper()
	rows, err := e.db.QueryContext(t.Context(), "SELECT topic, msg_key, payload FROM outbox ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []*eventv1.PaymentEvent
	for rows.Next() {
		var (
			topic        string
			key, payload []byte
		)
		if err := rows.Scan(&topic, &key, &payload); err != nil {
			t.Fatal(err)
		}
		ev, err := eventx.UnmarshalPaymentEvent(payload)
		if err != nil {
			t.Fatal(err)
		}
		if ev.GetRefundCompleted() == nil {
			t.Fatalf("outbox has a payment event that is not a refund completion: %v", ev)
		}
		wantKey, _, err := eventx.MarshalPaymentEvent(ev)
		if err != nil {
			t.Fatal(err)
		}
		if topic != "test."+eventx.PaymentEvents || string(key) != string(wantKey) {
			t.Fatalf("refund completion on topic %q with key %q", topic, key)
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// wantCompletion 断言 outbox 里对 refundID 恰好有一条答复，并返回它。
func (e *env) wantCompletion(t *testing.T, refundID int64, succeeded bool, amount int64, reason string) *eventv1.PaymentEvent {
	t.Helper()
	var found []*eventv1.PaymentEvent
	for _, ev := range e.completions(t) {
		if ev.GetRefundCompleted().GetRefundId() == refundID {
			found = append(found, ev)
		}
	}
	if len(found) != 1 {
		t.Fatalf("refund %d has %d completions in the outbox, want 1", refundID, len(found))
	}
	c := found[0].GetRefundCompleted()
	if c.GetSucceeded() != succeeded || c.GetAmount().GetAmount() != amount || c.GetAmount().GetCurrency() != "CNY" || c.GetReason() != reason {
		t.Fatalf("completion of refund %d = %v, want succeeded=%v amount=%d reason=%q", refundID, c, succeeded, amount, reason)
	}
	return found[0]
}

func (e *env) refundRows(t *testing.T) int {
	t.Helper()
	var n int
	if err := e.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM refunds").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

type kicks struct{ n atomic.Int64 }

func (k *kicks) Kick() { k.n.Add(1) }

// withOutbox 换成带 topic 前缀和中继的 handler。
func (e *env) withOutbox() *kicks {
	k := &kicks{}
	e.h = consumer.New(e.store, slog.New(e.logs), e.clock.Now, consumer.WithOutbox("test.", k))
	return k
}

// 退一部分：已退金额增加，支付单的状态和“已答复”都不变，答复写进 outbox。重复投递什么都不改。
func TestOrderRefundPaysOutOnce(t *testing.T) {
	e := newEnv(t)
	k := e.withOutbox()
	p := e.insert(t, 1, succeeded)
	e.handle(t, reply(p, accepted, ""))
	before := e.get(t, 1)

	e.clock.Advance(time.Minute)
	e.handle(t, refundRequest(p, 71, 500))
	got := e.get(t, 1)
	if got.RefundedAmount != 500 || got.Status != succeeded || !got.Notified || got.Amount != before.Amount {
		t.Fatalf("payment after a refund = %+v", got)
	}
	ev := e.wantCompletion(t, 71, true, 500, "")
	if ev.GetPaymentId() != p.PaymentID || ev.GetOrderId() != p.OrderID || ev.GetUserId() != p.UserID ||
		!ev.GetOccurTime().AsTime().Equal(e.clock.Now()) {
		t.Fatalf("completion envelope = %v", ev)
	}
	if k.n.Load() != 1 {
		t.Fatalf("relay kicked %d times, want 1", k.n.Load())
	}

	e.clock.Advance(time.Minute)
	for range 3 {
		e.handle(t, refundRequest(p, 71, 500))
	}
	if again := e.get(t, 1); again != got {
		t.Fatalf("redelivery changed the payment:\n once %+v\nagain %+v", got, again)
	}
	e.wantCompletion(t, 71, true, 500, "")
	if e.refundRows(t) != 1 || k.n.Load() != 1 {
		t.Fatalf("after redelivery: %d refund rows, %d kicks", e.refundRows(t), k.n.Load())
	}
	if n := e.logs.errors(); n != 0 {
		t.Fatalf("%d error logs for a successful refund", n)
	}
}

// 几笔退款加起来不能超过收的钱：正好退完可以，再多 1 分就拒绝；被拒绝的也答复、也只处理一次。
func TestOrderRefundsNeverExceedThePayment(t *testing.T) {
	e := newEnv(t)
	e.withOutbox()
	p := e.insert(t, 1, succeeded)

	e.handle(t, refundRequest(p, 71, 1000))
	e.handle(t, refundRequest(p, 72, 1000)) // 只剩 999
	e.wantCompletion(t, 72, false, 1000, errx.ReasonRefundExceedsPayment)
	e.handle(t, refundRequest(p, 73, 999))
	e.wantCompletion(t, 73, true, 999, "")
	e.handle(t, refundRequest(p, 74, 1))
	e.wantCompletion(t, 74, false, 1, errx.ReasonRefundExceedsPayment)
	// 0 分的退款（按件数分摊时零头归最后一件，前面的可以是 0）在退完之后也照常成功。
	e.handle(t, refundRequest(p, 75, 0))
	e.wantCompletion(t, 75, true, 0, "")

	if got := e.get(t, 1); got.RefundedAmount != 1999 || got.Status != succeeded {
		t.Fatalf("payment = %+v, want everything refunded and still SUCCEEDED", got)
	}
	// 被拒绝的重复投递：不改主意，不再答复。
	e.handle(t, refundRequest(p, 72, 1000))
	e.wantCompletion(t, 72, false, 1000, errx.ReasonRefundExceedsPayment)
	if e.refundRows(t) != 5 {
		t.Fatalf("%d refund rows, want 5", e.refundRows(t))
	}
	if n := e.logs.count("order refund refused"); n != 2 {
		t.Fatalf("%d refusals logged, want 2", n)
	}
}

// 不能退的支付单：答复失败，一分钱不动。
func TestOrderRefundRefusedForUnrefundablePayments(t *testing.T) {
	e := newEnv(t)
	e.withOutbox()
	cases := map[string]func(id int64) *eventv1.OrderEvent{
		"pending": func(id int64) *eventv1.OrderEvent { return refundRequest(e.insert(t, id, pending), 70+id, 100) },
		"failed":  func(id int64) *eventv1.OrderEvent { return refundRequest(e.insert(t, id, failed), 70+id, 100) },
		"refunded as a whole": func(id int64) *eventv1.OrderEvent {
			p := e.insert(t, id, succeeded)
			e.handle(t, reply(p, refundRequired, errx.ReasonOrderNotPayable))
			e.want(t, id, refunded, true)
			return refundRequest(p, 70+id, 100)
		},
		"other order": func(id int64) *eventv1.OrderEvent {
			ev := refundRequest(e.insert(t, id, succeeded), 70+id, 100)
			ev.OrderId++
			return ev
		},
		"other currency": func(id int64) *eventv1.OrderEvent {
			ev := refundRequest(e.insert(t, id, succeeded), 70+id, 100)
			ev.GetRefundRequested().Amount.Currency = "USD"
			return ev
		},
		"missing payment": func(id int64) *eventv1.OrderEvent {
			return refundRequest(store.Payment{PaymentID: id, OrderID: id * 10, UserID: 7, Currency: "CNY"}, 70+id, 100)
		},
	}
	var id int64
	for name, mk := range cases {
		id++
		ev := mk(id)
		e.handle(t, ev)
		e.handle(t, ev)
		var found int
		for _, c := range e.completions(t) {
			if c.GetRefundCompleted().GetRefundId() != 70+id {
				continue
			}
			found++
			if c.GetRefundCompleted().GetSucceeded() || c.GetRefundCompleted().GetReason() != errx.ReasonPaymentNotRefundable {
				t.Errorf("%s: completion = %v", name, c.GetRefundCompleted())
			}
		}
		if found != 1 {
			t.Errorf("%s: %d completions, want 1", name, found)
		}
		if p, err := e.store.GetByID(t.Context(), id); err == nil && p.RefundedAmount != 0 {
			t.Errorf("%s: refunded %d from a payment that cannot be refunded", name, p.RefundedAmount)
		}
	}
}

// “接受”的答复还没到（outbox 重发让退款请求先到）：支付单是成功的，退款照常做；答复到了照常标记。
func TestOrderRefundBeforeTheAcceptedReply(t *testing.T) {
	e := newEnv(t)
	e.withOutbox()
	p := e.insert(t, 1, succeeded)
	e.handle(t, refundRequest(p, 71, 300))
	e.wantCompletion(t, 71, true, 300, "")
	e.handle(t, reply(p, accepted, ""))
	if got := e.get(t, 1); got.RefundedAmount != 300 || got.Status != succeeded || !got.Notified {
		t.Fatalf("payment = %+v", got)
	}
}

// 不完整的消息重试也不会变好，进死信。
func TestOrderRefundRejectsIncompleteRequests(t *testing.T) {
	e := newEnv(t)
	p := e.insert(t, 1, succeeded)
	mutate := func(fn func(ev *eventv1.OrderEvent)) *eventv1.OrderEvent {
		ev := refundRequest(p, 71, 100)
		fn(ev)
		return ev
	}
	bad := map[string]*eventv1.OrderEvent{
		"no order id":     mutate(func(ev *eventv1.OrderEvent) { ev.OrderId = 0 }),
		"no refund id":    mutate(func(ev *eventv1.OrderEvent) { ev.GetRefundRequested().RefundId = 0 }),
		"no payment id":   mutate(func(ev *eventv1.OrderEvent) { ev.GetRefundRequested().PaymentId = 0 }),
		"no amount":       mutate(func(ev *eventv1.OrderEvent) { ev.GetRefundRequested().Amount = nil }),
		"negative amount": mutate(func(ev *eventv1.OrderEvent) { ev.GetRefundRequested().Amount.Amount = -1 }),
		"no currency":     mutate(func(ev *eventv1.OrderEvent) { ev.GetRefundRequested().Amount.Currency = "" }),
	}
	for name, ev := range bad {
		if err := e.h.HandleOrderEvent(t.Context(), ev); !kafkax.IsPermanent(err) {
			t.Errorf("%s: err = %v, want a permanent error", name, err)
		}
	}
	if e.refundRows(t) != 0 || e.get(t, 1).RefundedAmount != 0 {
		t.Fatalf("incomplete requests left %d refund rows, refunded %d", e.refundRows(t), e.get(t, 1).RefundedAmount)
	}
}

// 同一张支付单的很多笔退款同时到，每一笔还重复投递：成功的加起来不超过收的钱，每一笔恰好一条答复。
func TestConcurrentOrderRefundsStayWithinThePayment(t *testing.T) {
	e := newEnv(t)
	e.withOutbox()
	p := e.insert(t, 1, succeeded)

	const refunds, each = 25, 100 // 1999 只够 19 笔
	var wg sync.WaitGroup
	for i := range refunds {
		for range 3 {
			wg.Go(func() {
				// 抢行锁输掉的一方可能遇到死锁或主键冲突之外的暂时错误，消费者会重试；这里也重试。
				for range 20 {
					if err := e.h.HandleOrderEvent(t.Context(), refundRequest(p, int64(100+i), each)); err == nil {
						return
					}
				}
				t.Errorf("refund %d never went through", 100+i)
			})
		}
	}
	wg.Wait()

	var ok, refused int
	seen := map[int64]int{}
	for _, c := range e.completions(t) {
		seen[c.GetRefundCompleted().GetRefundId()]++
		if c.GetRefundCompleted().GetSucceeded() {
			ok++
		} else {
			refused++
			if r := c.GetRefundCompleted().GetReason(); r != errx.ReasonRefundExceedsPayment {
				t.Errorf("refused with %q", r)
			}
		}
	}
	if ok != 19 || refused != refunds-19 {
		t.Fatalf("%d refunds succeeded and %d were refused, want 19 and %d", ok, refused, refunds-19)
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("refund %d has %d completions", id, n)
		}
	}
	if got := e.get(t, 1); got.RefundedAmount != 19*each || got.Status != paymentv1.PaymentStatus_PAYMENT_STATUS_SUCCEEDED {
		t.Fatalf("payment = %+v, want %d refunded", got, 19*each)
	}
	if e.refundRows(t) != refunds {
		t.Fatalf("%d refund rows, want %d", e.refundRows(t), refunds)
	}
}
