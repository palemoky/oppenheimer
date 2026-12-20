package httpapi_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/common/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	paymentv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/payment/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
)

func sampleRefund() *orderv1.Refund {
	return &orderv1.Refund{
		RefundId: bigID + 2, OrderId: bigID, UserId: 7,
		Status: orderv1.RefundStatus_REFUND_STATUS_PROCESSING,
		Amount: &commonv1.Money{Amount: 666, Currency: "CNY"},
		Items: []*orderv1.RefundItem{
			{SkuId: 42, Quantity: 1, Amount: &commonv1.Money{Amount: 666, Currency: "CNY"}},
			{SkuId: 43, Quantity: 2, Amount: &commonv1.Money{Amount: 0, Currency: "CNY"}},
		},
		CreateTime: timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)),
	}
}

func TestRequestRefund(t *testing.T) {
	e := newEnv(t)
	e.order.refund = func(*orderv1.RequestRefundRequest) (*orderv1.RequestRefundResponse, error) {
		return &orderv1.RequestRefundResponse{Refund: sampleRefund()}, nil
	}
	r := do(t, e.h, "POST", "/api/v1/orders/9007199254741994/refunds", "7",
		`{"items":[{"sku_id":"42","quantity":1},{"sku_id":43,"quantity":2}]}`, "Idempotency-Key", "k1")
	if r.status != http.StatusAccepted || r.body["status"] != "processing" {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
	for _, want := range []string{
		`"refund_id":"9007199254741996"`, `"order_id":"9007199254741994"`, `"amount":{"amount":666,"currency":"CNY"}`,
		`{"amount":{"amount":0,"currency":"CNY"},"quantity":2,"sku_id":"43"}`, // 0 分的行照样带金额
	} {
		if !strings.Contains(r.raw, want) {
			t.Errorf("body lacks %s: %s", want, r.raw)
		}
	}
	for _, absent := range []string{"fail_reason", "complete_time"} {
		if strings.Contains(r.raw, absent) {
			t.Errorf("a processing refund has %s: %s", absent, r.raw)
		}
	}
	got := e.order.lastRefund
	if got.GetOrderId() != bigID || got.GetUserId() != 7 || got.GetIdempotencyKey() != "k1" || len(got.GetItems()) != 2 ||
		got.GetItems()[0].GetSkuId() != 42 || got.GetItems()[0].GetQuantity() != 1 ||
		got.GetItems()[1].GetSkuId() != 43 || got.GetItems()[1].GetQuantity() != 2 {
		t.Errorf("unexpected downstream request: %v", got)
	}
}

// 形状不对的请求在这里就拒绝，不打到 order。
func TestRequestRefundRejectsBadRequests(t *testing.T) {
	e := newEnv(t)
	ok := `{"items":[{"sku_id":"42","quantity":1}]}`
	tests := []struct {
		name, path, body string
		hdr              []string
	}{
		{"no idempotency key", "/api/v1/orders/5/refunds", ok, nil},
		{"empty idempotency key", "/api/v1/orders/5/refunds", ok, []string{"Idempotency-Key", ""}},
		{"long idempotency key", "/api/v1/orders/5/refunds", ok, []string{"Idempotency-Key", strings.Repeat("k", 65)}},
		{"bad order id", "/api/v1/orders/abc/refunds", ok, []string{"Idempotency-Key", "k"}},
		{"empty body", "/api/v1/orders/5/refunds", ``, []string{"Idempotency-Key", "k"}},
		{"no items", "/api/v1/orders/5/refunds", `{"items":[]}`, []string{"Idempotency-Key", "k"}},
		{"zero quantity", "/api/v1/orders/5/refunds", `{"items":[{"sku_id":"42","quantity":0}]}`, []string{"Idempotency-Key", "k"}},
		{"negative sku", "/api/v1/orders/5/refunds", `{"items":[{"sku_id":"-1","quantity":1}]}`, []string{"Idempotency-Key", "k"}},
		{"repeated sku", "/api/v1/orders/5/refunds", `{"items":[{"sku_id":"42","quantity":1},{"sku_id":"42","quantity":1}]}`, []string{"Idempotency-Key", "k"}},
		{"unknown field", "/api/v1/orders/5/refunds", `{"items":[{"sku_id":"42","quantity":1}],"amount":1}`, []string{"Idempotency-Key", "k"}},
	}
	for _, tt := range tests {
		if r := do(t, e.h, "POST", tt.path, "7", tt.body, tt.hdr...); r.status != http.StatusBadRequest {
			t.Errorf("%s: status = %d, body %s", tt.name, r.status, r.raw)
		}
	}
	if e.order.calls != 0 {
		t.Errorf("bad requests reached order %d times", e.order.calls)
	}
	if r := do(t, e.h, "POST", "/api/v1/orders/5/refunds", "", ok, "Idempotency-Key", "k"); r.status != http.StatusUnauthorized {
		t.Errorf("no user: status = %d", r.status)
	}
}

// order 的拒绝按原因码原样带给客户端。
func TestRequestRefundErrors(t *testing.T) {
	tests := []struct {
		err    error
		status int
		code   string
	}{
		{errx.New(codes.NotFound, errx.ReasonOrderNotFound, "no"), 404, errx.ReasonOrderNotFound},
		{errx.New(codes.FailedPrecondition, errx.ReasonOrderNotRefundable, "no"), 409, errx.ReasonOrderNotRefundable},
		{errx.New(codes.FailedPrecondition, errx.ReasonRefundWindowClosed, "no"), 409, errx.ReasonRefundWindowClosed},
		{errx.New(codes.FailedPrecondition, errx.ReasonRefundQuantityExceeded, "no"), 409, errx.ReasonRefundQuantityExceeded},
		{errx.New(codes.AlreadyExists, errx.ReasonIdempotencyKeyReused, "no"), 409, errx.ReasonIdempotencyKeyReused},
	}
	for _, tt := range tests {
		e := newEnv(t)
		e.order.refund = func(*orderv1.RequestRefundRequest) (*orderv1.RequestRefundResponse, error) { return nil, tt.err }
		r := do(t, e.h, "POST", "/api/v1/orders/5/refunds", "7", `{"items":[{"sku_id":"42","quantity":1}]}`, "Idempotency-Key", "k")
		if r.status != tt.status || !strings.Contains(r.raw, tt.code) {
			t.Errorf("%s: status = %d, body %s", tt.code, r.status, r.raw)
		}
	}
}

func TestListRefunds(t *testing.T) {
	e := newEnv(t)
	failed := sampleRefund()
	failed.Status = orderv1.RefundStatus_REFUND_STATUS_FAILED
	failed.FailReason = errx.ReasonRefundExceedsPayment
	failed.CompleteTime = timestamppb.New(time.Date(2026, 1, 2, 3, 4, 6, 0, time.UTC))
	e.order.refunds = func(*orderv1.ListRefundsRequest) (*orderv1.ListRefundsResponse, error) {
		return &orderv1.ListRefundsResponse{Refunds: []*orderv1.Refund{sampleRefund(), failed}}, nil
	}
	r := do(t, e.h, "GET", "/api/v1/orders/5/refunds", "7", "")
	if r.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
	list, _ := r.body["refunds"].([]any)
	if len(list) != 2 {
		t.Fatalf("refunds = %s", r.raw)
	}
	second, _ := list[1].(map[string]any)
	if second["status"] != "failed" || second["fail_reason"] != errx.ReasonRefundExceedsPayment || second["complete_time"] != "2026-01-02T03:04:06Z" {
		t.Errorf("failed refund = %v", second)
	}
	if e.order.lastRefunds.GetOrderId() != 5 || e.order.lastRefunds.GetUserId() != 7 {
		t.Errorf("unexpected downstream request: %v", e.order.lastRefunds)
	}

	// 没有退款单时是空数组，不是 null。
	e.order.refunds = func(*orderv1.ListRefundsRequest) (*orderv1.ListRefundsResponse, error) {
		return &orderv1.ListRefundsResponse{}, nil
	}
	if r := do(t, e.h, "GET", "/api/v1/orders/5/refunds", "7", ""); r.status != http.StatusOK || !strings.Contains(r.raw, `"refunds":[]`) {
		t.Errorf("empty list: status = %d, body %s", r.status, r.raw)
	}
}

// 支付单上的已退金额：退过才出现。
func TestPaymentShowsRefundedAmount(t *testing.T) {
	e := newEnv(t)
	pay := &paymentv1.Payment{
		PaymentId: 9, OrderId: 5, UserId: 7, Status: paymentv1.PaymentStatus_PAYMENT_STATUS_SUCCEEDED,
		Amount: &commonv1.Money{Amount: 1999, Currency: "CNY"},
	}
	e.payment.get = func(*paymentv1.GetPaymentRequest) (*paymentv1.GetPaymentResponse, error) {
		return &paymentv1.GetPaymentResponse{Payment: pay}, nil
	}
	if r := do(t, e.h, "GET", "/api/v1/orders/5/payment", "7", ""); r.status != http.StatusOK || strings.Contains(r.raw, "refunded_amount") {
		t.Errorf("no refunds: status = %d, body %s", r.status, r.raw)
	}
	pay.RefundedAmount = &commonv1.Money{Amount: 500, Currency: "CNY"}
	if r := do(t, e.h, "GET", "/api/v1/orders/5/payment", "7", ""); !strings.Contains(r.raw, `"refunded_amount":{"amount":500,"currency":"CNY"}`) || r.body["status"] != "succeeded" {
		t.Errorf("after a refund: body %s", r.raw)
	}
}
