package service

import (
	"errors"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/palemoky/oppenheimer/api/eventx"
	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/services/order/internal/store"
)

// 这一组测试是一笔订单用两张券（设计文档 8b（一）第 7 节，ADR-0067）。
//
// 测试用的两张券：店铺券 7002 减 50，平台券 7001 满 300 减 100。平台券的券号更小，
// 所以“券号小的那一张”（7001）和“先算的那一张”（7002）不是同一张，两种次序混不过去。
// 订单的商品金额是 450（200 加 250）：店铺券摊成 23、27，剩 177、223；平台券摊成 45、55。
const (
	platCoupon = 7001
	shopCoupon = 7002
)

func (e *env) twoCoupons() {
	e.coupon.add(platCoupon, couponUser, 100, 300)
	e.coupon.addShop(shopCoupon, couponUser, 50, 0)
}

func couponsReq(key string, ids ...int64) *orderv1.SubmitOrderRequest {
	req := submitReq(couponUser, key, couponItems())
	req.UserCouponIds = ids
	return req
}

func (e *env) submitWithCoupons(t *testing.T, key string, ids ...int64) *orderv1.Order {
	t.Helper()
	resp, err := e.svc.SubmitOrder(t.Context(), couponsReq(key, ids...))
	if err != nil {
		t.Fatalf("SubmitOrder with coupons %v: %v", ids, err)
	}
	return resp.GetOrder()
}

// wantEventCoupons 断言 orderID 的每一条状态事件都带着全部券号（从小到大），user_coupon_id 是最小的那一张。
func (e *env) wantEventCoupons(t *testing.T, orderID int64, ids ...int64) {
	t.Helper()
	e.wantEventCoupon(t, orderID, ids[0])
	for _, ev := range e.allEvents(t) {
		if ev.GetOrderId() != orderID || ev.GetPaymentResultHandled() != nil {
			continue
		}
		if got := ev.GetUserCouponIds(); !slices.Equal(got, ids) {
			t.Errorf("order %d event %T carries coupons %v, want %v", orderID, ev.GetBody(), got, ids)
		}
	}
}

func TestTwoCouponsOrderLandsAndIsPaid(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.twoCoupons()

	// 请求里的次序是“大的在前”：消息里、落库的都是从小到大。
	o := e.submitWithCoupons(t, "k", shopCoupon, platCoupon)
	m, err := eventx.UnmarshalOrderSubmitted(e.submitMessage(t, o.GetOrderId()).Value)
	if err != nil {
		t.Fatal(err)
	}
	if m.GetUserCouponId() != platCoupon || !slices.Equal(m.GetUserCouponIds(), []int64{platCoupon, shopCoupon}) {
		t.Fatalf("order.submit carries coupon %d and %v", m.GetUserCouponId(), m.GetUserCouponIds())
	}

	e.mustLand(t, o.GetOrderId())
	stored := e.load(t, o.GetOrderId())
	wantStatus(t, stored, orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
	if stored.TotalAmount != couponGoods-150 || stored.DiscountAmount != 150 || stored.UserCouponID != platCoupon {
		t.Fatalf("stored total=%d discount=%d coupon=%d", stored.TotalAmount, stored.DiscountAmount, stored.UserCouponID)
	}
	// 按计算的先后：店铺券在前。
	if want := []store.OrderCoupon{{ID: shopCoupon, Discount: 50}, {ID: platCoupon, Discount: 100}}; !slices.Equal(stored.Coupons, want) {
		t.Fatalf("stored coupons = %+v, want %+v", stored.Coupons, want)
	}
	if len(stored.Items) != 2 || stored.Items[0].Discount != 68 || stored.Items[1].Discount != 82 {
		t.Fatalf("stored items = %+v, want discounts 68 and 82", stored.Items)
	}
	e.wantCoupon(t, shopCoupon, couponHeld, o.GetOrderId())
	e.wantCoupon(t, platCoupon, couponHeld, o.GetOrderId())
	if n := e.coupon.callCount(); n != 1 {
		t.Fatalf("coupon.Lock was called %d times, want one call for both coupons", n)
	}

	got, err := e.svc.GetOrder(t.Context(), &orderv1.GetOrderRequest{OrderId: o.GetOrderId(), UserId: couponUser})
	if err != nil {
		t.Fatal(err)
	}
	p := got.GetOrder()
	cs := p.GetCoupons()
	if p.GetTotal().GetAmount() != couponGoods-150 || p.GetDiscount().GetAmount() != 150 || p.GetUserCouponId() != platCoupon ||
		len(cs) != 2 || cs[0].GetUserCouponId() != shopCoupon || cs[0].GetDiscount().GetAmount() != 50 ||
		cs[1].GetUserCouponId() != platCoupon || cs[1].GetDiscount().GetAmount() != 100 || cs[1].GetDiscount().GetCurrency() != "CNY" {
		t.Fatalf("GetOrder = %v", p)
	}

	// 同一个幂等键、同样两张券换个次序是同一个请求；少一张、换一张是另一个请求。
	again, err := e.svc.SubmitOrder(t.Context(), couponsReq("k", platCoupon, shopCoupon))
	if err != nil || again.GetOrder().GetOrderId() != o.GetOrderId() {
		t.Fatalf("replay with the coupons reordered = %v, %v", again, err)
	}
	_, err = e.svc.SubmitOrder(t.Context(), couponsReq("k", platCoupon))
	wantErr(t, err, codes.AlreadyExists, errx.ReasonIdempotencyKeyReused)
	_, err = e.svc.SubmitOrder(t.Context(), couponsReq("k", platCoupon, 7003))
	wantErr(t, err, codes.AlreadyExists, errx.ReasonIdempotencyKeyReused)

	reply, err := e.pay(t, o.GetOrderId(), 1, couponGoods-150, true)
	if err != nil || reply.GetDisposition() != accepted {
		t.Fatalf("paying the payable amount: %v, %v", reply, err)
	}
	e.wantEventCoupons(t, o.GetOrderId(), platCoupon, shopCoupon)
	e.consumeCoupon(t)
	e.wantCoupon(t, shopCoupon, couponRedeemed, o.GetOrderId())
	e.wantCoupon(t, platCoupon, couponRedeemed, o.GetOrderId())
	e.consumeEvents(t)
	e.wantBalanced(t, skuA)
}

// 取消一笔用了两张券的订单：事件带着两张券，两张都退回来，能被下一笔订单一起用。
func TestTwoCouponsReleasedWhenOrderIsCancelled(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.twoCoupons()
	o := e.submitWithCoupons(t, "k", platCoupon, shopCoupon)
	e.mustLand(t, o.GetOrderId())
	if _, err := e.svc.CancelOrder(t.Context(), &orderv1.CancelOrderRequest{OrderId: o.GetOrderId(), UserId: couponUser}); err != nil {
		t.Fatal(err)
	}
	e.wantEventCoupons(t, o.GetOrderId(), platCoupon, shopCoupon)
	e.consumeCoupon(t)
	e.wantCoupon(t, shopCoupon, couponAvailable, 0)
	e.wantCoupon(t, platCoupon, couponAvailable, 0)

	next := e.submitWithCoupons(t, "k2", platCoupon, shopCoupon)
	e.mustLand(t, next.GetOrderId())
	wantStatus(t, e.load(t, next.GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
	e.consumeEvents(t)
}

// 两张里有一张不能用：整笔订单失败，不去掉它继续下单；另一张没有被占，库存退回。
func TestTwoCouponsOneUnusableFailsOrder(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		setup  func(e *env)
		ids    []int64
		reason string
		intact []int64 // 订单失败之后这些券必须是可用的
	}{
		{"one expired", func(e *env) { e.twoCoupons(); e.coupon.expire(shopCoupon) }, []int64{platCoupon, shopCoupon}, errx.ReasonCouponExpired, []int64{platCoupon}},
		{"one missing", func(e *env) { e.twoCoupons() }, []int64{platCoupon, 7999}, errx.ReasonCouponNotFound, []int64{platCoupon}},
		{"same layer", func(e *env) { e.twoCoupons(); e.coupon.add(7003, couponUser, 10, 0) }, []int64{platCoupon, 7003}, errx.ReasonCouponNotStackable, []int64{platCoupon, 7003}},
		// 店铺券减 200 之后剩 250，平台券满 300 的门槛不满足。
		{"later threshold not met", func(e *env) { e.twoCoupons(); e.coupon.addShop(7004, couponUser, 200, 0) }, []int64{platCoupon, 7004}, errx.ReasonCouponNotApplicable, []int64{platCoupon, 7004}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			tc.setup(e)
			o := e.submitWithCoupons(t, "k", tc.ids...)
			e.mustLand(t, o.GetOrderId())
			s := e.load(t, o.GetOrderId())
			wantStatus(t, s, orderv1.OrderStatus_ORDER_STATUS_FAILED)
			if s.FailReason != tc.reason || s.TotalAmount != 0 || s.DiscountAmount != 0 {
				t.Fatalf("fail_reason=%q total=%d discount=%d, want %s and no amounts", s.FailReason, s.TotalAmount, s.DiscountAmount, tc.reason)
			}
			e.wantEventCoupons(t, o.GetOrderId(), slices.Sorted(slices.Values(tc.ids))...)
			e.consumeCoupon(t)
			for _, id := range tc.intact {
				e.wantCoupon(t, id, couponAvailable, 0)
			}
			e.consumeEvents(t)
			e.wantBalanced(t, skuA)
		})
	}
}

func TestTwoCouponsAdmission(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	both := couponsReq("k", platCoupon)
	both.UserCouponId = shopCoupon
	for name, req := range map[string]*orderv1.SubmitOrderRequest{
		"both fields":  both,
		"three":        couponsReq("k", 1, 2, 3),
		"duplicate":    couponsReq("k", 5, 5),
		"zero":         couponsReq("k", 0, 5),
		"negative":     couponsReq("k", -1),
		"negative one": couponReq("k", -1),
	} {
		_, err := e.svc.SubmitOrder(t.Context(), req)
		if errx.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: err = %v, want INVALID_ARGUMENT", name, err)
		}
	}
	if n := e.orderRows(t); n != 0 {
		t.Fatalf("%d order rows, want 0", n)
	}
}

// 只有一张券时，写在哪个字段里都是同一个请求：哈希和 8a 的一样，升级前受理的订单升级后重放仍然认得。
func TestCouponListHash(t *testing.T) {
	t.Parallel()
	sorted := []store.Item{{SKUID: skuA, Quantity: 2}}
	d := &store.Delivery{StoreID: 5, Lat: 1, Lng: 2}
	seen := map[string]string{}
	for name, h := range map[string][]byte{
		"plain": submitHash(sorted, nil, nil), "one": submitHash(sorted, nil, []int64{7001}),
		"other one": submitHash(sorted, nil, []int64{7002}), "two": submitHash(sorted, nil, []int64{7001, 7002}),
		"another two": submitHash(sorted, nil, []int64{7001, 7003}),
		"delivery":    submitHash(sorted, d, nil), "delivery and two": submitHash(sorted, d, []int64{7001, 7002}),
	} {
		if prev, dup := seen[string(h)]; dup {
			t.Fatalf("%s and %s hash the same", name, prev)
		}
		seen[string(h)] = name
	}

	e := newEnv(t)
	e.coupon.add(7001, couponUser, 100, 0)
	o := e.submitWithCoupon(t, "k", 7001)
	again, err := e.svc.SubmitOrder(t.Context(), couponsReq("k", 7001))
	if err != nil || again.GetOrder().GetOrderId() != o.GetOrderId() {
		t.Fatalf("the list form is not a replay of the single form: %v, %v", again, err)
	}
	// 只有一张券时发给券服务的是 8a 的写法，还没升级的券服务也认得。
	e.coupon.setLegacy(true)
	e.mustLand(t, o.GetOrderId())
	s := e.load(t, o.GetOrderId())
	wantStatus(t, s, orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
	if want := []store.OrderCoupon{{ID: 7001, Discount: 100}}; s.DiscountAmount != 100 || !slices.Equal(s.Coupons, want) {
		t.Fatalf("discount=%d coupons=%+v, want 100 and %+v", s.DiscountAmount, s.Coupons, want)
	}
	e.consumeEvents(t)
}

// 券服务对两张券的答复不自洽：不写进订单，进死信。
func TestTwoCouponsInvalidResponse(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		tamper func(*couponv1.LockResponse)
	}{
		{"no per-coupon breakdown", func(r *couponv1.LockResponse) { r.Coupons = nil }},
		{"one coupon missing", func(r *couponv1.LockResponse) { r.Coupons = r.GetCoupons()[:1] }},
		{"a coupon the order does not use", func(r *couponv1.LockResponse) { r.Coupons[0].UserCouponId = 7999 }},
		{"same coupon twice", func(r *couponv1.LockResponse) { r.Coupons[0].UserCouponId = r.GetCoupons()[1].GetUserCouponId() }},
		{"coupons do not add up", func(r *couponv1.LockResponse) { r.Coupons[0].Discount-- }},
		{"a coupon that takes nothing off", func(r *couponv1.LockResponse) {
			r.Coupons[1].Discount += r.GetCoupons()[0].GetDiscount()
			r.Coupons[0].Discount = 0
		}},
		{"a negative coupon", func(r *couponv1.LockResponse) {
			r.Coupons[1].Discount += r.GetCoupons()[0].GetDiscount() + 1
			r.Coupons[0].Discount = -1
		}},
		{"answers for the larger id", func(r *couponv1.LockResponse) { r.UserCouponId = shopCoupon }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			e.twoCoupons()
			o := e.submitWithCoupons(t, "k", platCoupon, shopCoupon)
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
			// 收尾：创建超时置为失败，两张券都退回去。
			e.clock.Advance(DefaultCreateTimeout + time.Second)
			e.sweeper.RunOnce(t.Context())
			e.wantEventCoupons(t, o.GetOrderId(), platCoupon, shopCoupon)
			e.consumeCoupon(t)
			e.wantCoupon(t, platCoupon, couponAvailable, 0)
			e.wantCoupon(t, shopCoupon, couponAvailable, 0)
		})
	}
}

func TestTwoCouponsInvalidSubmittedMessage(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.submit(t, couponUser, "k", items(skuA, 1))
	base, err := eventx.UnmarshalOrderSubmitted(e.submitMessage(t, o.GetOrderId()).Value)
	if err != nil {
		t.Fatal(err)
	}
	for name, set := range map[string]func(m *eventv1.OrderSubmitted){
		"not ascending":            func(m *eventv1.OrderSubmitted) { m.UserCouponId, m.UserCouponIds = 9, []int64{9, 7} },
		"duplicate":                func(m *eventv1.OrderSubmitted) { m.UserCouponId, m.UserCouponIds = 7, []int64{7, 7} },
		"first is not the smaller": func(m *eventv1.OrderSubmitted) { m.UserCouponId, m.UserCouponIds = 9, []int64{7, 9} },
		"first is missing":         func(m *eventv1.OrderSubmitted) { m.UserCouponIds = []int64{7, 9} },
		"three":                    func(m *eventv1.OrderSubmitted) { m.UserCouponId, m.UserCouponIds = 1, []int64{1, 2, 3} },
		"non-positive":             func(m *eventv1.OrderSubmitted) { m.UserCouponId, m.UserCouponIds = 0, []int64{0, 3} },
	} {
		m, err := eventx.UnmarshalOrderSubmitted(e.submitMessage(t, o.GetOrderId()).Value)
		if err != nil {
			t.Fatal(err)
		}
		set(m)
		if err := e.svc.HandleOrderSubmitted(t.Context(), m); !errors.Is(err, ErrInvalidEvent) {
			t.Errorf("%s: err = %v, want invalid event", name, err)
		}
	}
	if n := e.orderRows(t); n != 0 {
		t.Fatalf("%d order rows, want 0", n)
	}
	_ = base
}

// 两张券的订单，消息重复、并发地投递，同时用户在取消：券要么都在这笔订单名下（待支付），要么都退回去了（已取消）。
func TestTwoCouponsConcurrentRedeliveryAndCancel(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	const orders = 12
	var ids []int64
	for i := range orders {
		plat, shop := int64(8000+2*i), int64(8001+2*i)
		e.coupon.add(plat, couponUser, 100, 300)
		e.coupon.addShop(shop, couponUser, 50, 0)
		ids = append(ids, e.submitWithCoupons(t, "k"+string(rune('a'+i)), shop, plat).GetOrderId())
	}
	done := make(chan struct{})
	for _, id := range ids {
		for range 3 {
			go func() {
				defer func() { done <- struct{}{} }()
				if err := e.land(t, id); err != nil {
					t.Errorf("land %d: %v", id, err)
				}
			}()
		}
		go func() {
			defer func() { done <- struct{}{} }()
			// 订单还没落库时取消会被拒绝，都可以。
			_, _ = e.svc.CancelOrder(t.Context(), &orderv1.CancelOrderRequest{OrderId: id, UserId: couponUser})
		}()
	}
	for range orders * 4 {
		<-done
	}
	e.consumeCoupon(t)
	for i, id := range ids {
		plat, shop := int64(8000+2*i), int64(8001+2*i)
		switch s := e.load(t, id); s.Status {
		case orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT:
			if s.DiscountAmount != 150 || len(s.Coupons) != 2 {
				t.Errorf("order %d: discount=%d coupons=%+v", id, s.DiscountAmount, s.Coupons)
			}
			e.wantCoupon(t, plat, couponHeld, id)
			e.wantCoupon(t, shop, couponHeld, id)
		case orderv1.OrderStatus_ORDER_STATUS_CANCELLED:
			e.wantCoupon(t, plat, couponAvailable, 0)
			e.wantCoupon(t, shop, couponAvailable, 0)
		default:
			t.Errorf("order %d ended in %v", id, s.Status)
		}
	}
	e.consumeEvents(t)
}
