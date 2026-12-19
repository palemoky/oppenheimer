package httpapi_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/common/v1"
	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi"
)

// fakeCoupon 记录调用次数和最后一次请求；没设对应的函数时调用它是测试的错误（会 panic）。
type fakeCoupon struct {
	couponv1.CouponServiceClient
	claim     func(*couponv1.ClaimRequest) (*couponv1.ClaimResponse, error)
	list      func(*couponv1.ListUserCouponsRequest) (*couponv1.ListUserCouponsResponse, error)
	lastClaim *couponv1.ClaimRequest
	lastList  *couponv1.ListUserCouponsRequest
	calls     int
}

func (f *fakeCoupon) Claim(_ context.Context, in *couponv1.ClaimRequest, _ ...grpc.CallOption) (*couponv1.ClaimResponse, error) {
	f.calls++
	f.lastClaim = in
	return f.claim(in)
}

func (f *fakeCoupon) ListUserCoupons(_ context.Context, in *couponv1.ListUserCouponsRequest, _ ...grpc.CallOption) (*couponv1.ListUserCouponsResponse, error) {
	f.calls++
	f.lastList = in
	return f.list(in)
}

// couponHandler 建一个带券服务的 gateway；coupon 传 nil 表示没配 COUPON_ADDR。
func couponHandler(t *testing.T, coupon couponv1.CouponServiceClient) (http.Handler, *fakeOrder) {
	t.Helper()
	order := &fakeOrder{}
	return httpapi.New(httpapi.Deps{Order: order, Coupon: coupon}, httpapi.Config{CallTimeout: time.Second}), order
}

func money(amount int64) *commonv1.Money { return &commonv1.Money{Amount: amount, Currency: "CNY"} }

func sampleCoupons() (threshold, percent *couponv1.UserCoupon) {
	from := timestamppb.New(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	until := timestamppb.New(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	claimed := timestamppb.New(time.Date(2026, 12, 19, 8, 0, 0, 0, time.UTC))
	threshold = &couponv1.UserCoupon{
		UserCouponId: bigID, UserId: 7, BatchId: 11, TemplateId: 3, Title: "满 100 减 20",
		Status: couponv1.UserCouponStatus_USER_COUPON_STATUS_AVAILABLE,
		Rule: &couponv1.CouponRule{
			Kind: couponv1.CouponKind_COUPON_KIND_THRESHOLD, Threshold: money(10000), FaceValue: money(2000),
			Scope: couponv1.CouponScope_COUPON_SCOPE_ALL,
			Layer: couponv1.CouponLayer_COUPON_LAYER_PLATFORM,
		},
		ValidFrom: from, ValidUntil: until, ClaimTime: claimed,
	}
	percent = &couponv1.UserCoupon{
		UserCouponId: 8, UserId: 7, BatchId: 12, TemplateId: 4, Title: "指定商品八折",
		Status: couponv1.UserCouponStatus_USER_COUPON_STATUS_LOCKED, OrderId: 555,
		Rule: &couponv1.CouponRule{
			Kind: couponv1.CouponKind_COUPON_KIND_PERCENT, Threshold: money(0), PayRateBps: 8000, MaxDiscount: money(5000),
			Scope: couponv1.CouponScope_COUPON_SCOPE_SKUS, SkuIds: []int64{42, bigID},
			Layer: couponv1.CouponLayer_COUPON_LAYER_SHOP, Exclusive: true,
		},
		ValidFrom: from, ValidUntil: until, ClaimTime: claimed,
	}
	return threshold, percent
}

func TestClaimCoupon(t *testing.T) {
	c := &fakeCoupon{}
	threshold, _ := sampleCoupons()
	c.claim = func(*couponv1.ClaimRequest) (*couponv1.ClaimResponse, error) {
		return &couponv1.ClaimResponse{Coupon: threshold}, nil
	}
	h, _ := couponHandler(t, c)
	r := do(t, h, "POST", "/api/v1/coupon-batches/11/claim", "7", "", "Idempotency-Key", "k1")
	if r.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
	// 没有门槛以外的可选字段（折扣率、封顶、商家、SKU、订单）时都不出现；ID 是字符串。
	want := `{"user_coupon_id":"9007199254741994","batch_id":"11","title":"满 100 减 20","status":"available",
		"kind":"threshold","threshold":{"amount":10000,"currency":"CNY"},"face_value":{"amount":2000,"currency":"CNY"},
		"scope":"all","layer":"platform","exclusive":false,"valid_from":"2026-12-01T00:00:00Z","valid_until":"2027-01-01T00:00:00Z","claim_time":"2026-12-19T08:00:00Z"}`
	if !jsonEqual(t, []byte(r.raw), []byte(want)) {
		t.Errorf("body = %s", r.raw)
	}
	in := c.lastClaim
	if in.GetUserId() != 7 || in.GetBatchId() != 11 || in.GetIdempotencyKey() != "k1" {
		t.Errorf("unexpected downstream request: %v", in)
	}
}

func TestClaimCouponRejectsBadInput(t *testing.T) {
	c := &fakeCoupon{}
	h, _ := couponHandler(t, c)
	longKey := make([]byte, 65)
	for i := range longKey {
		longKey[i] = 'k'
	}
	for _, tc := range []struct {
		name, path string
		hdr        []string
	}{
		{"no key", "/api/v1/coupon-batches/11/claim", nil},
		{"empty key", "/api/v1/coupon-batches/11/claim", []string{"Idempotency-Key", ""}},
		{"key too long", "/api/v1/coupon-batches/11/claim", []string{"Idempotency-Key", string(longKey)}},
		{"zero batch", "/api/v1/coupon-batches/0/claim", []string{"Idempotency-Key", "k"}},
		{"non-numeric batch", "/api/v1/coupon-batches/abc/claim", []string{"Idempotency-Key", "k"}},
	} {
		r := do(t, h, "POST", tc.path, "7", "", tc.hdr...)
		if r.status != http.StatusBadRequest || errCode(t, r) != "INVALID_ARGUMENT" {
			t.Errorf("%s: status = %d, body %s", tc.name, r.status, r.raw)
		}
	}
	if r := do(t, h, "POST", "/api/v1/coupon-batches/11/claim", "", "", "Idempotency-Key", "k"); r.status != http.StatusUnauthorized {
		t.Errorf("no user: status = %d, body %s", r.status, r.raw)
	}
	if c.calls != 0 {
		t.Errorf("downstream called %d times for invalid requests", c.calls)
	}
}

// 抢不到的两种结果是确定的，映射成 409 加各自的原因码；批次不存在是 404。
func TestClaimCouponDownstreamErrors(t *testing.T) {
	for _, tc := range []struct {
		code   codes.Code
		reason string
		status int
	}{
		{codes.FailedPrecondition, "COUPON_SOLD_OUT", http.StatusConflict},
		{codes.FailedPrecondition, "COUPON_CLAIM_LIMIT_REACHED", http.StatusConflict},
		{codes.FailedPrecondition, "COUPON_BATCH_NOT_OPEN", http.StatusConflict},
		{codes.AlreadyExists, errx.ReasonIdempotencyKeyReused, http.StatusConflict},
		{codes.NotFound, "COUPON_BATCH_NOT_FOUND", http.StatusNotFound},
	} {
		c := &fakeCoupon{claim: func(*couponv1.ClaimRequest) (*couponv1.ClaimResponse, error) {
			return nil, errx.New(tc.code, tc.reason, "no")
		}}
		h, _ := couponHandler(t, c)
		r := do(t, h, "POST", "/api/v1/coupon-batches/11/claim", "7", "", "Idempotency-Key", "k")
		if r.status != tc.status || errCode(t, r) != tc.reason {
			t.Errorf("%s: status = %d, body %s", tc.reason, r.status, r.raw)
		}
	}
}

func TestListCoupons(t *testing.T) {
	c := &fakeCoupon{}
	threshold, percent := sampleCoupons()
	c.list = func(*couponv1.ListUserCouponsRequest) (*couponv1.ListUserCouponsResponse, error) {
		return &couponv1.ListUserCouponsResponse{Coupons: []*couponv1.UserCoupon{percent, threshold}, NextBeforeUserCouponId: 8}, nil
	}
	h, _ := couponHandler(t, c)
	r := do(t, h, "GET", "/api/v1/coupons?status=locked&limit=2&cursor=99", "7", "")
	if r.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
	coupons := r.body["coupons"].([]any)
	if len(coupons) != 2 || r.body["next_cursor"] != "8" {
		t.Fatalf("body = %s", r.raw)
	}
	// 折扣券：没有面额，门槛为 0 不出现，有折扣率、封顶、SKU 和占着它的订单。
	want := `{"user_coupon_id":"8","batch_id":"12","title":"指定商品八折","status":"locked","kind":"percent",
		"pay_rate_bps":8000,"max_discount":{"amount":5000,"currency":"CNY"},"scope":"skus","sku_ids":["42","9007199254741994"],"layer":"shop","exclusive":true,
		"valid_from":"2026-12-01T00:00:00Z","valid_until":"2027-01-01T00:00:00Z","claim_time":"2026-12-19T08:00:00Z","order_id":"555"}`
	got, err := json.Marshal(coupons[0])
	if err != nil {
		t.Fatal(err)
	}
	if !jsonEqual(t, got, []byte(want)) {
		t.Errorf("first coupon = %s", got)
	}
	in := c.lastList
	if in.GetUserId() != 7 || in.GetStatus() != couponv1.UserCouponStatus_USER_COUPON_STATUS_LOCKED || in.GetPageSize() != 2 || in.GetBeforeUserCouponId() != 99 {
		t.Errorf("unexpected downstream request: %v", in)
	}
}

func TestListCouponsDefaultsAndEmpty(t *testing.T) {
	c := &fakeCoupon{list: func(*couponv1.ListUserCouponsRequest) (*couponv1.ListUserCouponsResponse, error) {
		return &couponv1.ListUserCouponsResponse{}, nil
	}}
	h, _ := couponHandler(t, c)
	r := do(t, h, "GET", "/api/v1/coupons", "7", "")
	if r.status != http.StatusOK || !jsonEqual(t, []byte(r.raw), []byte(`{"coupons":[]}`)) {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
	if in := c.lastList; in.GetPageSize() != 20 || in.GetBeforeUserCouponId() != 0 || in.GetStatus() != couponv1.UserCouponStatus_USER_COUPON_STATUS_UNSPECIFIED {
		t.Errorf("unexpected defaults: %v", in)
	}
	for _, q := range []string{"limit=0", "limit=101", "cursor=abc", "cursor=-1", "status=paid"} {
		calls := c.calls
		if r := do(t, h, "GET", "/api/v1/coupons?"+q, "7", ""); r.status != http.StatusBadRequest {
			t.Errorf("%s: status = %d, body %s", q, r.status, r.raw)
		}
		if c.calls != calls {
			t.Errorf("%s: downstream called for an invalid request", q)
		}
	}
}

// 没配 COUPON_ADDR：两个券的接口答 503 FEATURE_DISABLED，下单（包括带券的）照常转给 order。
func TestCouponRoutesWithoutCoupon(t *testing.T) {
	h, order := couponHandler(t, nil)
	for _, rt := range []struct{ method, path string }{
		{"POST", "/api/v1/coupon-batches/11/claim"},
		{"GET", "/api/v1/coupons"},
	} {
		r := do(t, h, rt.method, rt.path, "7", "", "Idempotency-Key", "k")
		if r.status != http.StatusServiceUnavailable || errCode(t, r) != errx.ReasonFeatureDisabled {
			t.Errorf("%s %s: status = %d, body %s", rt.method, rt.path, r.status, r.raw)
		}
		if r.header.Get("Retry-After") == "" {
			t.Errorf("%s %s: no Retry-After", rt.method, rt.path)
		}
	}
	order.create = func(*orderv1.SubmitOrderRequest) (*orderv1.SubmitOrderResponse, error) {
		return &orderv1.SubmitOrderResponse{Order: sampleOrder()}, nil
	}
	r := do(t, h, "POST", "/api/v1/orders", "7", `{"items":[{"sku_id":"42","quantity":2}],"user_coupon_id":"8"}`, "Idempotency-Key", "k")
	if r.status != http.StatusAccepted || order.lastCreate.GetUserCouponId() != 8 {
		t.Errorf("status = %d, coupon passed down = %d, body %s", r.status, order.lastCreate.GetUserCouponId(), r.raw)
	}
}

func TestCreateOrderPassesCouponThrough(t *testing.T) {
	h, order := couponHandler(t, &fakeCoupon{})
	order.create = func(*orderv1.SubmitOrderRequest) (*orderv1.SubmitOrderResponse, error) {
		return &orderv1.SubmitOrderResponse{Order: sampleOrder()}, nil
	}
	const items = `"items":[{"sku_id":"42","quantity":2}]`
	// 不带券：下游收到 0，响应里没有券的字段。
	r := do(t, h, "POST", "/api/v1/orders", "7", `{`+items+`}`, "Idempotency-Key", "k")
	if r.status != http.StatusAccepted || order.lastCreate.GetUserCouponId() != 0 {
		t.Fatalf("status = %d, coupon = %d", r.status, order.lastCreate.GetUserCouponId())
	}
	for _, f := range []string{"user_coupon_id", "discount"} {
		if _, ok := r.body[f]; ok {
			t.Errorf("order without a coupon has %s: %s", f, r.raw)
		}
	}
	if _, ok := r.body["items"].([]any)[0].(map[string]any)["discount"]; ok {
		t.Errorf("item without a coupon has discount: %s", r.raw)
	}
	// 字符串和整数形式的券号都收。
	for _, id := range []string{`"9007199254741994"`, `9007199254741994`} {
		r := do(t, h, "POST", "/api/v1/orders", "7", `{`+items+`,"user_coupon_id":`+id+`}`, "Idempotency-Key", "k")
		if r.status != http.StatusAccepted || order.lastCreate.GetUserCouponId() != bigID {
			t.Errorf("%s: status = %d, coupon = %d", id, r.status, order.lastCreate.GetUserCouponId())
		}
	}
	calls := order.calls
	for _, id := range []string{`"0"`, `"-3"`, `"abc"`, `1.5`} {
		r := do(t, h, "POST", "/api/v1/orders", "7", `{`+items+`,"user_coupon_id":`+id+`}`, "Idempotency-Key", "k")
		if r.status != http.StatusBadRequest {
			t.Errorf("%s: status = %d, body %s", id, r.status, r.raw)
		}
	}
	if order.calls != calls {
		t.Errorf("order called for invalid coupon ids")
	}
}

// 用了券的订单：应付、总优惠、每行的分摊都原样给客户端。
func TestOrderWithCouponInResponse(t *testing.T) {
	h, order := couponHandler(t, &fakeCoupon{})
	o := sampleOrder()
	o.Total = money(1799)
	o.UserCouponId = 8
	o.Discount = money(199)
	o.Items[0].Discount = money(199)
	order.get = func(*orderv1.GetOrderRequest) (*orderv1.GetOrderResponse, error) {
		return &orderv1.GetOrderResponse{Order: o}, nil
	}
	r := do(t, h, "GET", "/api/v1/orders/9007199254741994", "7", "")
	if r.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
	want := `{"order_id":"9007199254741994","user_id":"7","status":"pending_payment","total":{"amount":1799,"currency":"CNY"},
		"items":[{"sku_id":"42","quantity":2,"unit_price":{"amount":999,"currency":"CNY"},"discount":{"amount":199,"currency":"CNY"}}],
		"create_time":"2026-01-02T03:04:05Z","expire_time":"2026-01-02T03:19:05Z",
		"user_coupon_id":"8","discount":{"amount":199,"currency":"CNY"}}`
	if !jsonEqual(t, []byte(r.raw), []byte(want)) {
		t.Errorf("body = %s", r.raw)
	}
}

// 下单失败的订单把原因码给客户端；别的状态没有这个字段。
func TestFailedOrderCarriesReason(t *testing.T) {
	h, order := couponHandler(t, &fakeCoupon{})
	o := sampleOrder()
	order.get = func(*orderv1.GetOrderRequest) (*orderv1.GetOrderResponse, error) {
		return &orderv1.GetOrderResponse{Order: o}, nil
	}
	r := do(t, h, "GET", "/api/v1/orders/9007199254741994", "7", "")
	if _, ok := r.body["fail_reason"]; r.status != http.StatusOK || ok {
		t.Fatalf("status = %d, order that did not fail has fail_reason: %s", r.status, r.raw)
	}

	o.Status = orderv1.OrderStatus_ORDER_STATUS_FAILED
	o.UserCouponId = 8
	o.FailReason = errx.ReasonCouponExpired
	r = do(t, h, "GET", "/api/v1/orders/9007199254741994", "7", "")
	if r.status != http.StatusOK || r.body["status"] != "failed" || r.body["fail_reason"] != errx.ReasonCouponExpired {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
}

// TestCreateOrderCouponFields：下单请求里券的两种写法。一张券不管写在哪个字段里，带给 order 的都是 user_coupon_id；
// 两个字段都给、张数不对、重复、不是正数是 400；两张券在 order 接入之前明说还不能用，不带下去。
func TestCreateOrderCouponFields(t *testing.T) {
	h, order := couponHandler(t, &fakeCoupon{})
	calls := 0
	order.create = func(*orderv1.SubmitOrderRequest) (*orderv1.SubmitOrderResponse, error) {
		calls++
		return &orderv1.SubmitOrderResponse{Order: sampleOrder()}, nil
	}
	post := func(coupons string) result {
		return do(t, h, "POST", "/api/v1/orders", "7", `{"items":[{"sku_id":"42","quantity":2}],`+coupons+`}`, "Idempotency-Key", "k")
	}
	if r := post(`"user_coupon_ids":["8"]`); r.status != http.StatusAccepted || order.lastCreate.GetUserCouponId() != 8 || len(order.lastCreate.GetUserCouponIds()) != 0 {
		t.Errorf("one coupon in the list: status = %d, passed down %d %v", r.status, order.lastCreate.GetUserCouponId(), order.lastCreate.GetUserCouponIds())
	}
	calls = 0
	for _, bad := range []string{
		`"user_coupon_id":"8","user_coupon_ids":["8"]`,
		`"user_coupon_ids":[]`,
		`"user_coupon_ids":["8","9","10"]`,
		`"user_coupon_ids":["8","8"]`,
		`"user_coupon_ids":["8","0"]`,
		`"user_coupon_ids":["-1"]`,
	} {
		if r := post(bad); r.status != http.StatusBadRequest {
			t.Errorf("%s: status = %d, body %s", bad, r.status, r.raw)
		}
	}
	if r := post(`"user_coupon_ids":["8","9"]`); r.status != http.StatusServiceUnavailable || errCode(t, r) != errx.ReasonFeatureDisabled {
		t.Errorf("two coupons: status = %d, body %s", r.status, r.raw)
	}
	if calls != 0 {
		t.Errorf("order was called %d times for requests that must not reach it", calls)
	}
}

func TestQuoteCouponsNotAvailableYet(t *testing.T) {
	h, _ := couponHandler(t, &fakeCoupon{})
	r := do(t, h, "POST", "/api/v1/coupons/quote", "7", `{"items":[{"sku_id":"42","quantity":2}]}`)
	if r.status != http.StatusServiceUnavailable || errCode(t, r) != errx.ReasonFeatureDisabled {
		t.Errorf("status = %d, body %s", r.status, r.raw)
	}
}
