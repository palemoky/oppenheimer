package recon

import (
	"fmt"
	"testing"

	"github.com/palemoky/oppenheimer/pkg/sharding"
)

const (
	refundProcessing, refundSucceeded, refundFailed = 1, 2, 3
	payRefundSucceeded, payRefundFailed             = 1, 2
)

// refundFix 写退款在三个库里留下的行。和 couponFix 一样，不能用各服务的代码，写的是它们留下的结果。
type refundFix struct {
	f    *fixture
	c    *couponFix
	next int64
}

type testRefund struct {
	id     int64
	o      *testOrder
	amount int64
}

func (r *testRefund) key() string { return fmt.Sprintf("%d|%d", r.o.id, r.id) }

// payKey 是支付单的键（fixture 里支付单号是订单号加 1）。
func payKey(o *testOrder) string { return fmt.Sprintf("%d|%d", o.id, o.id+1) }

func (x *refundFix) clear() {
	x.f.t.Helper()
	for i := range 2 {
		for _, s := range x.f.orderR.SlotsOf(i) {
			x.f.exec(x.f.primaries[i], "DELETE FROM "+sharding.Table("refunds", s))
			x.f.exec(x.f.primaries[i], "DELETE FROM "+sharding.Table("refund_items", s))
		}
	}
	x.f.exec(x.f.payment, "DELETE FROM refunds")
	for slot := range x.c.r.Slots() {
		x.c.onSlot(slot, "DELETE FROM coupon_refund")
	}
	x.next = 0
}

// orderRefund 在订单库里写一张退款单，退 o 的第一行的 1 件。
func (x *refundFix) orderRefund(o *testOrder, status int, amount int64) *testRefund {
	x.f.t.Helper()
	x.next++
	r := &testRefund{id: 700000 + x.next, o: o, amount: amount}
	slot := x.f.slotOf(o)
	x.f.exec(x.f.primaryOf(o), "INSERT INTO "+sharding.Table("refunds", slot)+
		" (refund_id, order_id, user_id, payment_id, status, amount, currency, idempotency_key, request_hash) VALUES (?, ?, ?, ?, ?, ?, 'CNY', ?, ?)",
		r.id, o.id, o.user, o.id+1, status, amount, fmt.Sprintf("r-%d", r.id), requestHash(r.id))
	x.f.exec(x.f.primaryOf(o), "INSERT INTO "+sharding.Table("refund_items", slot)+
		" (refund_id, order_id, sku_id, quantity, amount) VALUES (?, ?, ?, 1, ?)", r.id, o.id, o.items[0].sku, amount)
	return r
}

// paid 在支付库里记下这笔退款的结果；成功的同时加到支付单的已退金额上。
func (x *refundFix) paid(r *testRefund, status int) {
	x.f.t.Helper()
	x.f.exec(x.f.payment, "INSERT INTO refunds (refund_id, payment_id, order_id, user_id, status, amount, currency, created_at) VALUES (?, ?, ?, ?, ?, ?, 'CNY', NOW(6))",
		r.id, r.o.id+1, r.o.id, r.o.user, status, r.amount)
	if status == payRefundSucceeded {
		x.f.exec(x.f.payment, "UPDATE payments SET refunded_amount = refunded_amount + ? WHERE order_id = ?", r.amount, r.o.id)
	}
}

// recorded 在券的分片库里（订单所在的 slot）记下这笔退款的补贴退回（一张券、一行）。
func (x *refundFix) recorded(r *testRefund, couponID int64) {
	x.f.t.Helper()
	x.c.at(r.o.id, "INSERT INTO coupon_refund (refund_id, user_coupon_id, sku_id, order_id, amount) VALUES (?, ?, ?, ?, 1)",
		r.id, couponID, r.o.items[0].sku, r.o.id)
}

type refundSeed struct {
	plain   []*testRefund // 没有用券的订单的成功的退款
	coupon  []*testRefund // 带券订单的成功的退款
	failed  *testRefund
	pending *testRefund // 订单服务还在处理、支付服务没见过的
	coupons map[int64]int64
}

// seed 造一组对得上的退款：没有用券的和带券的订单各几笔成功的（其中一笔订单退了两次，一笔是 0 分的），
// 一笔两边都记成失败的，一笔还在处理中的。
func (x *refundFix) seed() *refundSeed {
	x.f.t.Helper()
	x.clear()
	h := x.c.seed()
	s := &refundSeed{coupons: h.coupon}
	done := func(o *testOrder, amount int64) *testRefund {
		r := x.orderRefund(o, refundSucceeded, amount)
		x.paid(r, payRefundSucceeded)
		return r
	}
	for i := range 3 {
		s.plain = append(s.plain, done(x.f.pick(10+i, where("dense", false, statusPaid)), 10+int64(i)))
	}
	s.plain = append(s.plain, done(s.plain[0].o, 7))                                    // 同一笔订单的第二次
	s.plain = append(s.plain, done(x.f.pick(13, where("dense", false, statusPaid)), 0)) // 0 分的
	for _, o := range h.paid[:3] {
		r := done(o, 20)
		x.recorded(r, h.coupon[o.id])
		s.coupon = append(s.coupon, r)
	}
	s.failed = x.orderRefund(x.f.pick(14, where("dense", false, statusPaid)), refundFailed, 30)
	x.paid(s.failed, payRefundFailed)
	s.pending = x.orderRefund(x.f.pick(15, where("dense", false, statusPaid)), refundProcessing, 40)
	return s
}

func TestRefund(t *testing.T) {
	t.Parallel()
	f := newFixture(t, false)
	x := &refundFix{f: f, c: newCouponFix(t, f)}
	one := func(cmp, id string, cl Class) map[string]want { return map[string]want{cmp: {id: cl}} }
	runMutations(t, f, PairRefund, []mutation{
		{name: "refunds agree in all three services", do: func(*fixture) map[string]want {
			x.seed()
			return nil
		}},
		// refund_completed 丢了：钱退了，订单服务的退款单还停在处理中。
		{name: "paid out, order still processing", do: func(*fixture) map[string]want {
			s := x.seed()
			x.paid(s.pending, payRefundSucceeded)
			return one(PairRefund, s.pending.key(), OnlyRight)
		}},
		{name: "order says refunded, payment has no record", do: func(*fixture) map[string]want {
			s := x.seed()
			r := s.plain[1]
			f.exec(f.payment, "DELETE FROM refunds WHERE refund_id = ?", r.id)
			// 已退金额还在，退款记录没了：支付库自己的两处也对不上。
			return map[string]want{PairRefund: {r.key(): OnlyLeft}, ComparisonRefundPaid: {payKey(r.o): OnlyLeft}}
		}},
		{name: "amount differs", do: func(*fixture) map[string]want {
			s := x.seed()
			r := s.plain[2]
			f.exec(f.payment, "UPDATE refunds SET amount = amount + 1 WHERE refund_id = ?", r.id)
			return map[string]want{PairRefund: {r.key(): Mismatch}, ComparisonRefundPaid: {payKey(r.o): Mismatch}}
		}},
		{name: "order says succeeded, payment says failed", do: func(*fixture) map[string]want {
			s := x.seed()
			r := s.plain[1]
			f.exec(f.payment, "UPDATE refunds SET status = ? WHERE refund_id = ?", payRefundFailed, r.id)
			return map[string]want{PairRefund: {r.key(): Mismatch}, ComparisonRefundPaid: {payKey(r.o): OnlyLeft}}
		}},
		{name: "order says failed, payment paid out", do: func(*fixture) map[string]want {
			s := x.seed()
			f.exec(f.payment, "UPDATE refunds SET status = ? WHERE refund_id = ?", payRefundSucceeded, s.failed.id)
			f.exec(f.payment, "UPDATE payments SET refunded_amount = ? WHERE order_id = ?", s.failed.amount, s.failed.o.id)
			return one(PairRefund, s.failed.key(), Mismatch)
		}},
		{name: "refund against another payment", do: func(*fixture) map[string]want {
			s := x.seed()
			r := s.plain[4] // 0 分的，不动已退金额
			f.exec(f.primaryOf(r.o), "UPDATE "+sharding.Table("refunds", f.slotOf(r.o))+" SET payment_id = payment_id + 1 WHERE refund_id = ?", r.id)
			return one(PairRefund, r.key(), Mismatch)
		}},
		// 支付库自己的不变式。
		{name: "refunded amount lost an update", do: func(*fixture) map[string]want {
			s := x.seed()
			o := s.plain[0].o // 退了两次，10 加 7
			f.exec(f.payment, "UPDATE payments SET refunded_amount = 10 WHERE order_id = ?", o.id)
			return one(ComparisonRefundPaid, payKey(o), Mismatch)
		}},
		{name: "refunded amount without refunds", do: func(*fixture) map[string]want {
			s := x.seed()
			o := s.pending.o
			f.exec(f.payment, "UPDATE payments SET refunded_amount = 5 WHERE order_id = ?", o.id)
			return one(ComparisonRefundPaid, payKey(o), OnlyLeft)
		}},
		{name: "refunded more than was paid", do: func(*fixture) map[string]want {
			s := x.seed()
			r := s.plain[1]
			// 两处一起改，和是对的，但超过了收的钱。订单侧的金额没变，第一个比对也报。
			f.exec(f.payment, "UPDATE refunds SET amount = ? WHERE refund_id = ?", r.o.total+1, r.id)
			f.exec(f.payment, "UPDATE payments SET refunded_amount = ? WHERE order_id = ?", r.o.total+1, r.o.id)
			return map[string]want{PairRefund: {r.key(): Mismatch}, ComparisonRefundPaid: {payKey(r.o): Mismatch}}
		}},
		// 订单对券：refunded 事件丢了。
		{name: "refund of an order with coupons not recorded by coupon", do: func(*fixture) map[string]want {
			s := x.seed()
			r := s.coupon[1]
			x.c.at(r.o.id, "DELETE FROM coupon_refund WHERE refund_id = ?", r.id)
			return one(ComparisonRefundCoupon, r.key(), OnlyLeft)
		}},
		{name: "coupon recorded a refund the order does not have", do: func(*fixture) map[string]want {
			s := x.seed()
			r := &testRefund{id: 799999, o: s.coupon[0].o}
			x.recorded(r, s.coupons[r.o.id])
			return one(ComparisonRefundCoupon, r.key(), OnlyRight)
		}},
		{name: "coupon recorded fewer lines", do: func(*fixture) map[string]want {
			s := x.seed()
			r := s.coupon[2]
			f.exec(f.primaryOf(r.o), "INSERT INTO "+sharding.Table("refund_items", f.slotOf(r.o))+
				" (refund_id, order_id, sku_id, quantity, amount) VALUES (?, ?, 987654, 1, 0)", r.id, r.o.id)
			return one(ComparisonRefundCoupon, r.key(), Mismatch)
		}},
		// 没有用券的订单的退款、失败的退款不该在券服务里有记录，也不要求有。
		{name: "failed refunds are not expected in coupon", do: func(*fixture) map[string]want {
			s := x.seed()
			o := s.coupon[0].o
			r := x.orderRefund(o, refundFailed, 5)
			x.paid(r, payRefundFailed)
			return nil
		}},
	})
}

func TestRefundNeedsPayment(t *testing.T) {
	t.Parallel()
	if _, err := Build(PairRefund, Topology{OrderPrimaries: []*DB{{Name: "o0"}, {Name: "o1"}}}); err == nil {
		t.Error("pair refund built without the payment database")
	}
}

// 没有给券库时只有前两个比对。
func TestRefundWithoutCoupon(t *testing.T) {
	t.Parallel()
	p, err := Build(PairRefund, Topology{OrderPrimaries: []*DB{{Name: "o0"}, {Name: "o1"}}, Payment: &DB{Name: "payment"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Comparisons) != 2 || p.Comparisons[0].Name != PairRefund || p.Comparisons[1].Name != ComparisonRefundPaid {
		t.Errorf("comparisons = %v", p.Comparisons)
	}
}
