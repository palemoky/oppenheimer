package e2e

import (
	"net/http"
	"strconv"
	"testing"
	"time"
)

// 本文件是已支付订单的退款（设计文档 8b（二），ADR-0068）：按行、按件数退，钱按累计件数算，
// 整单退完时券退回，退款不改订单和支付单的状态，也不退库存。

type refundItem struct {
	SKUID    string `json:"sku_id"`
	Quantity int    `json:"quantity"`
	Amount   money  `json:"amount"`
}

type refund struct {
	RefundID   string       `json:"refund_id"`
	OrderID    string       `json:"order_id"`
	Status     string       `json:"status"`
	Amount     money        `json:"amount"`
	Items      []refundItem `json:"items"`
	FailReason string       `json:"fail_reason"`
}

func requestRefund(t testing.TB, userID int64, orderID, key string, skuID int64, quantity int) response {
	t.Helper()
	return mustCall(t, http.MethodPost, "/api/v1/orders/"+orderID+"/refunds", userID, key, map[string]any{
		"items": []map[string]any{{"sku_id": strconv.FormatInt(skuID, 10), "quantity": quantity}},
	})
}

func mustRefund(t testing.TB, userID int64, orderID, key string, skuID int64, quantity int) refund {
	t.Helper()
	r := requestRefund(t, userID, orderID, key, skuID, quantity)
	if r.status != http.StatusAccepted {
		t.Fatalf("request refund: status %d: %s", r.status, r.body)
	}
	var out refund
	r.decode(t, &out)
	return out
}

func listRefunds(t testing.TB, userID int64, orderID string) []refund {
	t.Helper()
	r := mustCall(t, http.MethodGet, "/api/v1/orders/"+orderID+"/refunds", userID, "", nil)
	if r.status != http.StatusOK {
		t.Fatalf("list refunds: status %d: %s", r.status, r.body)
	}
	var out struct {
		Refunds []refund `json:"refunds"`
	}
	r.decode(t, &out)
	return out.Refunds
}

// waitRefund 等一张退款单出结果，返回它。
func waitRefund(t testing.TB, userID int64, orderID, refundID string) refund {
	t.Helper()
	var got refund
	eventually(t, 10*time.Second, "refund "+refundID+" to complete", func() bool {
		for _, r := range listRefunds(t, userID, orderID) {
			if r.RefundID == refundID {
				got = r
				return r.Status != "processing"
			}
		}
		return false
	})
	return got
}

// refundedAmount 读支付单上的已退金额和状态；没退过时金额是 0。
func refundedAmount(t testing.TB, userID int64, orderID string) (amount int64, status string) {
	t.Helper()
	r := mustCall(t, http.MethodGet, "/api/v1/orders/"+orderID+"/payment", userID, "", nil)
	if r.status != http.StatusOK {
		t.Fatalf("get payment: status %d: %s", r.status, r.body)
	}
	var p struct {
		Status         string `json:"status"`
		RefundedAmount *money `json:"refunded_amount"`
	}
	r.decode(t, &p)
	if p.RefundedAmount != nil {
		amount = p.RefundedAmount.Amount
	}
	return amount, p.Status
}

// 用了两张券的订单分两次退完：两次的钱加起来正好是付的钱，支付单上的已退金额跟着涨，
// 第一次不退券、退完时两张券都退回；订单和支付单的状态、库存都不变。
func TestRefundInTwoStepsReturnsEverything(t *testing.T) {
	t.Parallel()
	sku, user := newSKU(t, 10), newUser()
	plat, shop := claimCoupon(t, user), claimFrom(t, user, shopCouponBatch)
	const quantity = 3
	paid := int64(quantity)*unitPrice - shopCouponFace - couponFace // 5197，除不尽 3

	id := submitWithCoupons(t, user, sku, quantity, plat, shop)
	getStackedOrder(t, user, id)
	if r := mustCall(t, http.MethodPost, "/api/v1/orders/"+id+"/pay", user, "", nil); r.status != http.StatusAccepted {
		t.Fatalf("pay: status %d: %s", r.status, r.body)
	}
	eventually(t, 10*time.Second, "order to become paid", func() bool { return getOrder(t, user, id).Status == "paid" })
	wantCoupon(t, user, plat, "redeemed", id)
	wantCoupon(t, user, shop, "redeemed", id)

	// 第一次退 1 件：⌊5197 × 1 ÷ 3⌋。同一个幂等键重试拿回同一张退款单。
	key := newKey()
	first := mustRefund(t, user, id, key, sku, 1)
	if first.OrderID != id || first.Amount.Amount != paid/quantity || first.Amount.Currency != "CNY" ||
		len(first.Items) != 1 || first.Items[0].Quantity != 1 || first.Items[0].Amount != first.Amount {
		t.Fatalf("first refund = %+v, want %d for one unit", first, paid/quantity)
	}
	if again := mustRefund(t, user, id, key, sku, 1); again.RefundID != first.RefundID {
		t.Fatalf("retry with the same key made refund %s, want %s", again.RefundID, first.RefundID)
	}
	// 同一个键、不同的内容：拒绝。
	if r := requestRefund(t, user, id, key, sku, 2); r.status != http.StatusConflict || r.errorCode() != "IDEMPOTENCY_KEY_REUSED" {
		t.Errorf("same key, different body: status %d, code %q", r.status, r.errorCode())
	}
	if got := waitRefund(t, user, id, first.RefundID); got.Status != "succeeded" {
		t.Fatalf("first refund ended as %+v", got)
	}
	eventually(t, 10*time.Second, "payment to show the first refund", func() bool {
		amount, _ := refundedAmount(t, user, id)
		return amount == first.Amount.Amount
	})
	// 退了一部分：券不退。
	wantCoupon(t, user, plat, "redeemed", id)
	wantCoupon(t, user, shop, "redeemed", id)

	// 超过剩下的件数：拒绝。
	if r := requestRefund(t, user, id, newKey(), sku, 3); r.status != http.StatusConflict || r.errorCode() != "REFUND_QUANTITY_EXCEEDED" {
		t.Errorf("refund 3 of the remaining 2: status %d, code %q", r.status, r.errorCode())
	}
	// 别人的订单：看不到。
	if r := requestRefund(t, newUser(), id, newKey(), sku, 1); r.status != http.StatusNotFound {
		t.Errorf("other user's refund: status %d, want 404", r.status)
	}

	// 第二次退剩下的 2 件：付的钱减去第一次退的，零头在这里。
	second := mustRefund(t, user, id, newKey(), sku, 2)
	if second.Amount.Amount != paid-first.Amount.Amount {
		t.Fatalf("second refund = %d, want the rest %d", second.Amount.Amount, paid-first.Amount.Amount)
	}
	if got := waitRefund(t, user, id, second.RefundID); got.Status != "succeeded" {
		t.Fatalf("second refund ended as %+v", got)
	}
	eventually(t, 10*time.Second, "payment to show everything refunded", func() bool {
		amount, _ := refundedAmount(t, user, id)
		return amount == paid
	})
	// 整单退完：两张券都回到可用。
	wantCoupon(t, user, plat, "available", "")
	wantCoupon(t, user, shop, "available", "")

	// 订单和支付单的状态不变，库存不退。
	if o := getOrder(t, user, id); o.Status != "paid" {
		t.Errorf("order status after a full refund = %s, want paid", o.Status)
	}
	if _, status := refundedAmount(t, user, id); status != "succeeded" {
		t.Errorf("payment status after a full refund = %s, want succeeded", status)
	}
	wantStock(t, sku, stock{Available: 7, Reserved: 0, Sold: 3})
	if rs := listRefunds(t, user, id); len(rs) != 2 {
		t.Errorf("order has %d refunds, want 2: %+v", len(rs), rs)
	}
	// 退完了：再退被拒绝。
	if r := requestRefund(t, user, id, newKey(), sku, 1); r.status != http.StatusConflict || r.errorCode() != "REFUND_QUANTITY_EXCEEDED" {
		t.Errorf("refund after everything was refunded: status %d, code %q", r.status, r.errorCode())
	}
	// 退回的券能再用。
	next := submitWithCoupons(t, user, sku, 2, plat, shop)
	if o := getStackedOrder(t, user, next); o.Status != "pending_payment" || o.Discount == nil || o.Discount.Amount != shopCouponFace+couponFace {
		t.Errorf("order with the returned coupons = %+v", o)
	}
}

// 没有付款的订单不能退；订单里没有的商品不能退。
func TestRefundRefusals(t *testing.T) {
	t.Parallel()
	sku, user := newSKU(t, 10), newUser()
	o := mustCreateOrder(t, user, sku, 2)
	if r := requestRefund(t, user, o.OrderID, newKey(), sku, 1); r.status != http.StatusConflict || r.errorCode() != "ORDER_NOT_REFUNDABLE" {
		t.Errorf("refund of an unpaid order: status %d, code %q: %s", r.status, r.errorCode(), r.body)
	}
	if r := mustCall(t, http.MethodPost, "/api/v1/orders/"+o.OrderID+"/pay", user, "", nil); r.status != http.StatusAccepted {
		t.Fatalf("pay: status %d: %s", r.status, r.body)
	}
	eventually(t, 10*time.Second, "order to become paid", func() bool { return getOrder(t, user, o.OrderID).Status == "paid" })
	if r := requestRefund(t, user, o.OrderID, newKey(), sku+1, 1); r.status != http.StatusBadRequest && r.status != http.StatusConflict {
		t.Errorf("refund of a sku not in the order: status %d: %s", r.status, r.body)
	}
	if rs := listRefunds(t, user, o.OrderID); len(rs) != 0 {
		t.Errorf("refused requests left refunds: %+v", rs)
	}
	// 没有用券的订单一次退完：退的就是付的。
	all := mustRefund(t, user, o.OrderID, newKey(), sku, 2)
	if all.Amount.Amount != 2*unitPrice {
		t.Fatalf("full refund = %d, want %d", all.Amount.Amount, 2*unitPrice)
	}
	if got := waitRefund(t, user, o.OrderID, all.RefundID); got.Status != "succeeded" {
		t.Fatalf("refund ended as %+v", got)
	}
	eventually(t, 10*time.Second, "payment to show the refund", func() bool {
		amount, status := refundedAmount(t, user, o.OrderID)
		return amount == 2*unitPrice && status == "succeeded"
	})
}
