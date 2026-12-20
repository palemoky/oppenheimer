package e2e

import (
	"net/http"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

// 本文件是一笔订单用两张券和下单之前的试算（设计文档 8b（一），ADR-0067）。
// 平台券是 coupon_test.go 的那个批次（满 30 元减 5 元）；店铺券是这里建的：无门槛减 3 元。
// 两张同用：先减店铺券的 3 元，平台券按减过之后的金额看门槛，再减 5 元。

const shopCouponFace = 300

var shopCouponBatch = sync.OnceValues(func() (string, error) {
	tpl, err := couponAdmin("template_id", "template", "-title", "e2e 店铺券减 3", "-kind", "fixed",
		"-face", strconv.Itoa(shopCouponFace), "-layer", "shop", "-valid-days", "1")
	if err != nil {
		return "", err
	}
	return couponAdmin("batch_id", "batch", "-template", tpl, "-total", "100000", "-per-user", "3")
})

type couponDiscount struct {
	UserCouponID string `json:"user_coupon_id"`
	Discount     money  `json:"discount"`
}

type stackQuote struct {
	Coupons  []couponDiscount `json:"coupons"`
	Discount money            `json:"discount"`
	Payable  money            `json:"payable"`
}

type couponQuote struct {
	GoodsAmount money `json:"goods_amount"`
	Coupons     []struct {
		Coupon   userCoupon `json:"coupon"`
		Usable   bool       `json:"usable"`
		Discount *money     `json:"discount"`
		Reason   string     `json:"reason"`
	} `json:"coupons"`
	Best          *stackQuote `json:"best"`
	Selected      *stackQuote `json:"selected"`
	SelectedError *struct {
		Reason       string `json:"reason"`
		UserCouponID string `json:"user_coupon_id"`
	} `json:"selected_error"`
}

// stackedOrder 是用了券的订单里这组用例多看的一个字段。
type stackedOrder struct {
	couponOrder
	Coupons []couponDiscount `json:"coupons"`
}

func quoteCoupons(t *testing.T, userID, skuID int64, quantity int, selected ...string) couponQuote {
	t.Helper()
	body := createOrderBody(skuID, quantity)
	if len(selected) > 0 {
		body["user_coupon_ids"] = selected
	}
	r := mustCall(t, http.MethodPost, "/api/v1/coupons/quote", userID, "", body)
	if r.status != http.StatusOK {
		t.Fatalf("quote: status %d: %s", r.status, r.body)
	}
	var q couponQuote
	r.decode(t, &q)
	return q
}

func submitWithCoupons(t *testing.T, userID, skuID int64, quantity int, couponIDs ...string) string {
	t.Helper()
	body := createOrderBody(skuID, quantity)
	body["user_coupon_ids"] = couponIDs
	r := mustCall(t, http.MethodPost, "/api/v1/orders", userID, newKey(), body)
	if r.status != http.StatusAccepted {
		t.Fatalf("create order with coupons %v: status %d: %s", couponIDs, r.status, r.body)
	}
	var o couponOrder
	r.decode(t, &o)
	return o.OrderID
}

func getStackedOrder(t *testing.T, userID int64, orderID string) stackedOrder {
	t.Helper()
	waitCouponOrder(t, userID, orderID)
	r := mustCall(t, http.MethodGet, "/api/v1/orders/"+orderID, userID, "", nil)
	if r.status != http.StatusOK {
		t.Fatalf("get order %s: status %d: %s", orderID, r.status, r.body)
	}
	var o stackedOrder
	r.decode(t, &o)
	return o
}

// 试算、用两张券下单、支付：试算说的应付就是订单的应付，两张券一起锁、一起核销。
func TestTwoCouponsQuotedOrderedAndPaid(t *testing.T) {
	t.Parallel()
	sku, user := newSKU(t, 10), newUser()
	plat, shop := claimCoupon(t, user), claimFrom(t, user, shopCouponBatch)
	const quantity = 2
	goods := int64(quantity) * unitPrice
	total := int64(shopCouponFace + couponFace)
	want := stackQuote{
		// 按计算的先后：店铺券在前。
		Coupons: []couponDiscount{
			{UserCouponID: shop, Discount: money{Amount: shopCouponFace, Currency: "CNY"}},
			{UserCouponID: plat, Discount: money{Amount: couponFace, Currency: "CNY"}},
		},
		Discount: money{Amount: total, Currency: "CNY"},
		Payable:  money{Amount: goods - total, Currency: "CNY"},
	}
	same := func(got *stackQuote) bool {
		return got != nil && slices.Equal(got.Coupons, want.Coupons) && got.Discount == want.Discount && got.Payable == want.Payable
	}

	// 不指定券：两张都单独可用，推荐的是两张一起。
	q := quoteCoupons(t, user, sku, quantity)
	if q.GoodsAmount.Amount != goods || len(q.Coupons) != 2 || !q.Coupons[0].Usable || !q.Coupons[1].Usable || !same(q.Best) || q.Selected != nil {
		t.Fatalf("quote = %+v, best = %+v; want two usable coupons and best = %+v", q, q.Best, want)
	}
	// 指定这两张（次序无关）：结果和推荐的一样。试算不占券。
	if q := quoteCoupons(t, user, sku, quantity, plat, shop); !same(q.Selected) || q.SelectedError != nil {
		t.Fatalf("selected = %+v, error = %+v; want %+v", q.Selected, q.SelectedError, want)
	}
	wantCoupon(t, user, plat, "available", "")
	wantCoupon(t, user, shop, "available", "")

	id := submitWithCoupons(t, user, sku, quantity, plat, shop)
	o := getStackedOrder(t, user, id)
	if o.Status != "pending_payment" || o.Total != want.Payable || o.Discount == nil || *o.Discount != want.Discount || !slices.Equal(o.Coupons, want.Coupons) {
		t.Fatalf("order = %+v; want pending_payment, total %+v, discount %+v, coupons %+v", o, want.Payable, want.Discount, want.Coupons)
	}
	// user_coupon_id 是券号小的那一张。
	lo := plat
	if mustInt(t, shop) < mustInt(t, plat) {
		lo = shop
	}
	if o.UserCouponID != lo {
		t.Errorf("user_coupon_id = %s, want the smaller id %s", o.UserCouponID, lo)
	}
	var shared int64
	for _, it := range o.Items {
		if it.Discount == nil {
			t.Fatalf("line %s has no discount", it.SKUID)
		}
		shared += it.Discount.Amount
	}
	if shared != total {
		t.Errorf("line discounts add up to %d, want %d", shared, total)
	}
	wantCoupon(t, user, plat, "locked", id)
	wantCoupon(t, user, shop, "locked", id)
	// 占着的券不再出现在试算里。
	if q := quoteCoupons(t, user, sku, quantity); len(q.Coupons) != 0 || q.Best != nil {
		t.Errorf("quote while both coupons are locked = %+v", q)
	}

	if r := mustCall(t, http.MethodPost, "/api/v1/orders/"+id+"/pay", user, "", nil); r.status != http.StatusAccepted {
		t.Fatalf("pay: status %d: %s", r.status, r.body)
	}
	eventually(t, 10*time.Second, "order to become paid", func() bool {
		return getOrder(t, user, id).Status == "paid"
	})
	wantCoupon(t, user, plat, "redeemed", id)
	wantCoupon(t, user, shop, "redeemed", id)
	eventually(t, 10*time.Second, "payment to be acknowledged", func() bool {
		p, found := getPayment(t, user, id)
		return found && p.Status == "succeeded" && p.Notified
	})
	if p, _ := getPayment(t, user, id); p.Amount != want.Payable {
		t.Errorf("payment amount %+v, want the payable %+v", p.Amount, want.Payable)
	}
}

func mustInt(t *testing.T, s string) int64 {
	t.Helper()
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// 取消用了两张券的订单：两张都退回，能再一起用。
func TestTwoCouponsReturnedOnCancel(t *testing.T) {
	t.Parallel()
	sku, user := newSKU(t, 10), newUser()
	plat, shop := claimCoupon(t, user), claimFrom(t, user, shopCouponBatch)
	id := submitWithCoupons(t, user, sku, 2, shop, plat)
	if o := getStackedOrder(t, user, id); o.Status != "pending_payment" {
		t.Fatalf("order %s became %q: %+v", id, o.Status, o)
	}
	if r := mustCall(t, http.MethodPost, "/api/v1/orders/"+id+"/cancel", user, "", nil); r.status != http.StatusOK {
		t.Fatalf("cancel: status %d: %s", r.status, r.body)
	}
	wantCoupon(t, user, plat, "available", "")
	wantCoupon(t, user, shop, "available", "")
	wantStock(t, sku, stock{Available: 10, Reserved: 0, Sold: 0})

	again := submitWithCoupons(t, user, sku, 2, plat, shop)
	if o := getStackedOrder(t, user, again); o.Status != "pending_payment" || len(o.Coupons) != 2 {
		t.Fatalf("second order = %+v, want pending_payment with both coupons", o)
	}
	wantCoupon(t, user, plat, "locked", again)
	wantCoupon(t, user, shop, "locked", again)
}

// 两张不能同用（同一层的两张）：试算说明原因，下单整笔失败，库存退回，两张券都没有被占。
func TestTwoCouponsOfOneLayer(t *testing.T) {
	t.Parallel()
	sku, user := newSKU(t, 10), newUser()
	a, b := claimCoupon(t, user), claimCoupon(t, user)

	q := quoteCoupons(t, user, sku, 2, a, b)
	if q.Selected != nil || q.SelectedError == nil || q.SelectedError.Reason != "COUPON_NOT_STACKABLE" {
		t.Fatalf("selected = %+v, error = %+v; want COUPON_NOT_STACKABLE", q.Selected, q.SelectedError)
	}
	// 推荐照样给：只用其中一张。
	if q.Best == nil || len(q.Best.Coupons) != 1 || q.Best.Discount.Amount != couponFace {
		t.Errorf("best = %+v, want one platform coupon", q.Best)
	}

	id := submitWithCoupons(t, user, sku, 2, a, b)
	wantFailedByCoupon(t, user, id, "COUPON_NOT_STACKABLE")
	wantStock(t, sku, stock{Available: 10, Reserved: 0, Sold: 0})
	wantCoupon(t, user, a, "available", "")
	wantCoupon(t, user, b, "available", "")
}

// 两张里有一张已经被别的订单占着：整笔失败，另一张没有被占。
func TestTwoCouponsOneAlreadyUsed(t *testing.T) {
	t.Parallel()
	sku, user := newSKU(t, 10), newUser()
	plat, shop := claimCoupon(t, user), claimFrom(t, user, shopCouponBatch)
	first := mustLandWithCoupon(t, user, sku, 2, plat)

	if q := quoteCoupons(t, user, sku, 2, plat, shop); q.SelectedError == nil || q.SelectedError.Reason != "COUPON_ALREADY_USED" || q.SelectedError.UserCouponID != plat {
		t.Fatalf("selected error = %+v, want COUPON_ALREADY_USED for coupon %s", q.SelectedError, plat)
	}
	id := submitWithCoupons(t, user, sku, 2, plat, shop)
	wantFailedByCoupon(t, user, id, "COUPON_ALREADY_USED")
	wantCoupon(t, user, plat, "locked", first.OrderID)
	wantCoupon(t, user, shop, "available", "")
	wantStock(t, sku, stock{Available: 8, Reserved: 2, Sold: 0})
}
