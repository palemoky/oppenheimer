package httpapi_test

import (
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi"
)

func TestListNearbyStores(t *testing.T) {
	e := newEnv(t)
	e.location.nearby = func(*locationv1.NearbyStoresRequest) (*locationv1.NearbyStoresResponse, error) {
		return &locationv1.NearbyStoresResponse{Stores: []*locationv1.StoreHit{
			{StoreId: bigID, MerchantId: 3, Position: &locationv1.Point{Lat: 31.231, Lng: 121.472}, DistanceM: 125.5},
			{StoreId: 8, MerchantId: 4, Position: &locationv1.Point{Lat: 31.24, Lng: 121.48}, DistanceM: 1400},
		}}, nil
	}
	r := do(t, e.h, "GET", "/api/v1/stores/nearby?lat=31.23&lng=121.47&radius_m=2000&limit=5", "7", "")
	if r.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
	want := `{"stores":[
		{"store_id":"9007199254741994","merchant_id":"3","position":{"lat":31.231,"lng":121.472},"distance_m":125.5},
		{"store_id":"8","merchant_id":"4","position":{"lat":31.24,"lng":121.48},"distance_m":1400}]}`
	if !jsonEqual(t, []byte(r.raw), []byte(want)) {
		t.Errorf("body = %s", r.raw)
	}
	in := e.location.lastNearby
	if in.GetCenter().GetLat() != 31.23 || in.GetCenter().GetLng() != 121.47 || in.GetRadiusM() != 2000 || in.GetLimit() != 5 {
		t.Errorf("unexpected downstream request: %v", in)
	}
}

func TestListNearbyStoresDefaultsAndEmpty(t *testing.T) {
	e := newEnv(t)
	e.location.nearby = func(*locationv1.NearbyStoresRequest) (*locationv1.NearbyStoresResponse, error) {
		return &locationv1.NearbyStoresResponse{}, nil
	}
	r := do(t, e.h, "GET", "/api/v1/stores/nearby?lat=31.23&lng=121.47&radius_m=500", "7", "")
	if r.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
	// 没有门店时是空数组，不是 null。
	if !jsonEqual(t, []byte(r.raw), []byte(`{"stores":[]}`)) {
		t.Errorf("body = %s", r.raw)
	}
	if got := e.location.lastNearby.GetLimit(); got != 20 {
		t.Errorf("limit = %d, want the default 20", got)
	}
}

func TestStoreRoutesRejectBadParams(t *testing.T) {
	e := newEnv(t)
	for _, path := range []string{
		"/api/v1/stores/nearby?lng=121.47&radius_m=500",                 // 缺 lat
		"/api/v1/stores/nearby?lat=31.23&radius_m=500",                  // 缺 lng
		"/api/v1/stores/nearby?lat=31.23&lng=121.47",                    // 缺 radius_m
		"/api/v1/stores/nearby?lat=north&lng=121.47&radius_m=500",       // 不是数字
		"/api/v1/stores/nearby?lat=31.23&lng=121.47&radius_m=far",       // 不是数字
		"/api/v1/stores/nearby?lat=31.23&lng=121.47&radius_m=5&limit=x", // 不是整数
		"/api/v1/stores/5/deliverable?lng=121.47",                       // 缺 lat
		"/api/v1/stores/5/deliverable?lat=31.23",                        // 缺 lng
		"/api/v1/stores/5/deliverable?lat=31.23&lng=east",               // 不是数字
		"/api/v1/stores/0/deliverable?lat=31.23&lng=121.47",             // 门店号不是正整数
		"/api/v1/stores/abc/deliverable?lat=31.23&lng=121.47",
	} {
		r := do(t, e.h, "GET", path, "7", "")
		if r.status != http.StatusBadRequest || errCode(t, r) != "INVALID_ARGUMENT" {
			t.Errorf("%s: status = %d, body %s", path, r.status, r.raw)
		}
	}
	if e.location.nearbyCalls != 0 || e.location.checkCalls != 0 {
		t.Errorf("downstream called %d+%d times for invalid requests", e.location.nearbyCalls, e.location.checkCalls)
	}
}

// 范围由 location 校验：它答 INVALID_ARGUMENT，gateway 映射成 400。
func TestNearbyStoresOutOfRangeFromDownstream(t *testing.T) {
	e := newEnv(t)
	e.location.nearby = func(*locationv1.NearbyStoresRequest) (*locationv1.NearbyStoresResponse, error) {
		return nil, errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument, "radius_m must be in (0, 10000]")
	}
	r := do(t, e.h, "GET", "/api/v1/stores/nearby?lat=31.23&lng=121.47&radius_m=50000", "7", "")
	if r.status != http.StatusBadRequest || errCode(t, r) != "INVALID_ARGUMENT" {
		t.Errorf("status = %d, body %s", r.status, r.raw)
	}
}

func TestCheckDelivery(t *testing.T) {
	e := newEnv(t)
	e.location.check = func(*locationv1.CheckDeliveryRequest) (*locationv1.CheckDeliveryResponse, error) {
		return &locationv1.CheckDeliveryResponse{Deliverable: true, ZoneVersion: 42}, nil
	}
	r := do(t, e.h, "GET", "/api/v1/stores/9007199254741994/deliverable?lat=31.23&lng=-121.47", "7", "")
	if r.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
	if want := `{"store_id":"9007199254741994","deliverable":true,"zone_version":42}`; !jsonEqual(t, []byte(r.raw), []byte(want)) {
		t.Errorf("body = %s", r.raw)
	}
	in := e.location.lastCheck
	if in.GetStoreId() != bigID || in.GetDestination().GetLat() != 31.23 || in.GetDestination().GetLng() != -121.47 {
		t.Errorf("unexpected downstream request: %v", in)
	}
	// 收货坐标是用户的住址，不进日志。
	if strings.Contains(e.logs.String(), "31.23") || strings.Contains(e.logs.String(), "121.47") {
		t.Errorf("logs contain the destination coordinates: %s", e.logs.String())
	}
}

func TestCheckDeliveryNotDeliverable(t *testing.T) {
	e := newEnv(t)
	e.location.check = func(*locationv1.CheckDeliveryRequest) (*locationv1.CheckDeliveryResponse, error) {
		return &locationv1.CheckDeliveryResponse{Deliverable: false, ZoneVersion: 7}, nil
	}
	r := do(t, e.h, "GET", "/api/v1/stores/5/deliverable?lat=31.23&lng=121.47", "7", "")
	// deliverable 为 false 时也要出现在响应里，不能被省略。
	if want := `{"store_id":"5","deliverable":false,"zone_version":7}`; r.status != http.StatusOK || !jsonEqual(t, []byte(r.raw), []byte(want)) {
		t.Errorf("status = %d, body %s", r.status, r.raw)
	}
}

func TestCheckDeliveryStoreNotFound(t *testing.T) {
	e := newEnv(t)
	e.location.check = func(*locationv1.CheckDeliveryRequest) (*locationv1.CheckDeliveryResponse, error) {
		return nil, errx.New(codes.NotFound, errx.ReasonStoreNotFound, "store 5 not found")
	}
	r := do(t, e.h, "GET", "/api/v1/stores/5/deliverable?lat=31.23&lng=121.47", "7", "")
	if r.status != http.StatusNotFound || errCode(t, r) != errx.ReasonStoreNotFound {
		t.Errorf("status = %d, body %s", r.status, r.raw)
	}
}

func TestStoreRoutesDownstreamErrors(t *testing.T) {
	for _, tt := range []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{"degraded", errx.Degraded(errx.ReasonRiderLocationUnavailable, "rider location index unavailable"), http.StatusServiceUnavailable, errx.ReasonRiderLocationUnavailable},
		{"unavailable", status.Error(codes.Unavailable, "no healthy upstream"), http.StatusServiceUnavailable, "UNAVAILABLE"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t)
			e.location.nearby = func(*locationv1.NearbyStoresRequest) (*locationv1.NearbyStoresResponse, error) { return nil, tt.err }
			e.location.check = func(*locationv1.CheckDeliveryRequest) (*locationv1.CheckDeliveryResponse, error) { return nil, tt.err }
			for _, path := range []string{
				"/api/v1/stores/nearby?lat=31.23&lng=121.47&radius_m=500",
				"/api/v1/stores/5/deliverable?lat=31.23&lng=121.47",
			} {
				r := do(t, e.h, "GET", path, "7", "")
				if r.status != tt.wantStatus || errCode(t, r) != tt.wantCode {
					t.Errorf("%s: status = %d, body %s", path, r.status, r.raw)
				}
				if degraded := tt.wantCode != "UNAVAILABLE"; degraded && r.header.Get("Retry-After") != wantDegradedRetryAfter {
					t.Errorf("%s: Retry-After = %q, want %q", path, r.header.Get("Retry-After"), wantDegradedRetryAfter)
				}
			}
		})
	}
}

// 没配 LOCATION_ADDR（Deps.Location 为 nil）时 gateway 照常工作，门店的两个接口答 503 FEATURE_DISABLED。
func TestStoreRoutesWithoutLocation(t *testing.T) {
	e := newEnv(t)
	h := httpapi.New(httpapi.Deps{Order: e.order, Payment: e.payment, Inventory: e.inventory, OrderIndex: e.orderIndex}, httpapi.Config{
		Logger:      slog.New(slog.DiscardHandler),
		CallTimeout: time.Second,
	})
	for _, path := range []string{
		"/api/v1/stores/nearby?lat=31.23&lng=121.47&radius_m=500",
		"/api/v1/stores/5/deliverable?lat=31.23&lng=121.47",
	} {
		r := do(t, h, "GET", path, "7", "")
		if r.status != http.StatusServiceUnavailable || errCode(t, r) != errx.ReasonFeatureDisabled {
			t.Errorf("%s: status = %d, body %s", path, r.status, r.raw)
		}
		if got := r.header.Get("Retry-After"); got != wantDegradedRetryAfter {
			t.Errorf("%s: Retry-After = %q, want %q", path, got, wantDegradedRetryAfter)
		}
	}
}

// 下单请求里的配送信息原样带给 order；不带时下游的请求里也没有。
func TestCreateOrderPassesDeliveryThrough(t *testing.T) {
	e := newEnv(t)
	e.order.create = func(*orderv1.SubmitOrderRequest) (*orderv1.SubmitOrderResponse, error) {
		return &orderv1.SubmitOrderResponse{Order: sampleOrder()}, nil
	}

	r := do(t, e.h, "POST", "/api/v1/orders", "7",
		`{"items":[{"sku_id":"42","quantity":2}],"delivery":{"store_id":"99","destination":{"lat":31.25,"lng":121.5}}}`,
		"Idempotency-Key", "k1")
	if r.status != http.StatusAccepted {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
	if d := e.order.lastCreate.GetDelivery(); d.GetStoreId() != 99 || d.GetLat() != 31.25 || d.GetLng() != 121.5 {
		t.Errorf("downstream delivery = %v", d)
	}

	r = do(t, e.h, "POST", "/api/v1/orders", "7", `{"items":[{"sku_id":"42","quantity":2}]}`, "Idempotency-Key", "k2")
	if r.status != http.StatusAccepted {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
	if d := e.order.lastCreate.GetDelivery(); d != nil {
		t.Errorf("downstream delivery = %v for a request without delivery, want nil", d)
	}

	// 门店号不合法：400，不调下游。
	e.order.lastCreate = nil
	r = do(t, e.h, "POST", "/api/v1/orders", "7",
		`{"items":[{"sku_id":"42","quantity":2}],"delivery":{"store_id":"0","destination":{"lat":31.25,"lng":121.5}}}`,
		"Idempotency-Key", "k3")
	if r.status != http.StatusBadRequest || e.order.lastCreate != nil {
		t.Errorf("status = %d, downstream called = %v; want 400 and no call", r.status, e.order.lastCreate != nil)
	}

	// order 的两种拒绝：不在范围里是 409，门店不存在是 404，原因码原样给客户端。
	for reason, tt := range map[string]struct {
		code   codes.Code
		status int
	}{
		errx.ReasonOutOfDeliveryRange: {codes.FailedPrecondition, http.StatusConflict},
		errx.ReasonStoreNotFound:      {codes.NotFound, http.StatusNotFound},
	} {
		e.order.create = func(*orderv1.SubmitOrderRequest) (*orderv1.SubmitOrderResponse, error) {
			return nil, errx.New(tt.code, reason, "rejected")
		}
		r = do(t, e.h, "POST", "/api/v1/orders", "7",
			`{"items":[{"sku_id":"42","quantity":2}],"delivery":{"store_id":"99","destination":{"lat":31.25,"lng":121.5}}}`,
			"Idempotency-Key", "k4")
		if r.status != tt.status || !strings.Contains(r.raw, reason) {
			t.Errorf("%s: status = %d, body %s; want %d", reason, r.status, r.raw, tt.status)
		}
	}
}
