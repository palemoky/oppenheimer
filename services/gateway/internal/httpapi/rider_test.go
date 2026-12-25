package httpapi_test

import (
	"encoding/json/v2"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi"
)

// 测试里用的坐标。小数位取得长，在日志里按字符串查找时不会和别的数字撞上。
const (
	riderLat = 31.2304567
	riderLng = 121.4737891
	destLat  = 31.2512345
	destLng  = 121.5098765
)

var coordStrings = []string{"31.2304567", "121.4737891", "31.2512345", "121.5098765"}

// riderHeaders 是合法的骑手身份：骑手 8，城市 310。
var riderHeaders = []string{"X-Rider-Id", "8", "X-Rider-City", "310"}

const locationBody = `{"position":{"lat":31.2304567,"lng":121.4737891},"reported_at_ms":1764720000000}`

// riderRoute 是一条配送的路由和一个合法的请求。
type riderRoute struct {
	name, method, path, body string
	// user 为 true 的是用户的接口（带 X-User-Id），其余是骑手的接口。
	user bool
	// switchName 是它的降级开关。
	switchName string
	// ok 是成功时的状态码。
	ok int
}

var riderRoutes = []riderRoute{
	{"reportRiderLocation", "POST", "/api/v1/rider/location", locationBody, false, httpapi.SwitchRiderLocationReport, http.StatusOK},
	{"setRiderOffline", "POST", "/api/v1/rider/offline", "", false, httpapi.SwitchRiderOffline, http.StatusNoContent},
	{"getRiderDispatch", "GET", "/api/v1/rider/dispatch", "", false, httpapi.SwitchRiderDispatchQuery, http.StatusOK},
	{"acceptDispatch", "POST", "/api/v1/rider/dispatches/5/accept", `{"attempt":2}`, false, httpapi.SwitchDispatchAccept, http.StatusNoContent},
	{"rejectDispatch", "POST", "/api/v1/rider/dispatches/5/reject", `{"attempt":2}`, false, httpapi.SwitchDispatchReject, http.StatusNoContent},
	{"completeDispatch", "POST", "/api/v1/rider/dispatches/5/complete", "", false, httpapi.SwitchDispatchComplete, http.StatusNoContent},
	{"getDelivery", "GET", "/api/v1/orders/5/delivery", "", true, httpapi.SwitchDeliveryQuery, http.StatusOK},
}

// send 用这条路由的身份发请求。
func (rt riderRoute) send(t *testing.T, h http.Handler) rawResult {
	t.Helper()
	if rt.user {
		return call(t, h, rt.method, rt.path, rt.body, "X-User-Id", "7")
	}
	return call(t, h, rt.method, rt.path, rt.body, riderHeaders...)
}

// rawResult 是不要求响应体是 JSON 的结果（204 没有响应体）。
type rawResult struct {
	status int
	header http.Header
	raw    string
}

// code 返回错误响应里的原因码。
func (r rawResult) code(t *testing.T) string {
	t.Helper()
	var body struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(r.raw), &body); err != nil {
		t.Fatalf("response is not an error object: %v: %s", err, r.raw)
	}
	return body.Error.Code
}

// call 发请求，hdr 是成对的请求头。不带任何默认的身份头。
func call(t *testing.T, h http.Handler, method, path, body string, hdr ...string) rawResult {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rawResult{status: rec.Code, header: rec.Header(), raw: rec.Body.String()}
}

// newRiderEnv 是所有下游都成功的 env。
func newRiderEnv(t *testing.T) *env {
	t.Helper()
	e := newEnv(t)
	setRiderFakes(e)
	return e
}

func setRiderFakes(e *env) {
	e.location.report = func(*locationv1.ReportRiderLocationRequest) (*locationv1.ReportRiderLocationResponse, error) {
		return &locationv1.ReportRiderLocationResponse{Accepted: true}, nil
	}
	e.location.offline = func(*locationv1.SetRiderOfflineRequest) (*locationv1.SetRiderOfflineResponse, error) {
		return &locationv1.SetRiderOfflineResponse{}, nil
	}
	e.dispatch.riderGet = func(*locationv1.GetRiderDispatchRequest) (*locationv1.GetRiderDispatchResponse, error) {
		return &locationv1.GetRiderDispatchResponse{}, nil
	}
	e.dispatch.accept = func(*locationv1.AcceptDispatchRequest) (*locationv1.AcceptDispatchResponse, error) {
		return &locationv1.AcceptDispatchResponse{}, nil
	}
	e.dispatch.reject = func(*locationv1.RejectDispatchRequest) (*locationv1.RejectDispatchResponse, error) {
		return &locationv1.RejectDispatchResponse{}, nil
	}
	e.dispatch.complete = func(*locationv1.CompleteDispatchRequest) (*locationv1.CompleteDispatchResponse, error) {
		return &locationv1.CompleteDispatchResponse{}, nil
	}
	e.dispatch.get = func(*locationv1.GetDispatchRequest) (*locationv1.GetDispatchResponse, error) {
		return &locationv1.GetDispatchResponse{Dispatch: &locationv1.Dispatch{OrderId: 5, StoreId: 9, Status: locationv1.DispatchStatus_DISPATCH_STATUS_PENDING, Attempt: 1}}, nil
	}
}

// downstreamCalls 是配送的下游一共被调用的次数。
func (e *env) downstreamCalls() int {
	return e.location.reportCalls + e.location.offlineCalls + e.dispatch.calls
}

// assertNoCoordinates 检查日志里没有坐标：访问日志、错误日志都不能有。
func assertNoCoordinates(t *testing.T, logs string) {
	t.Helper()
	for _, c := range coordStrings {
		if strings.Contains(logs, c) {
			t.Errorf("logs contain the coordinate %s: %s", c, logs)
		}
	}
}

func TestReportRiderLocation(t *testing.T) {
	e := newRiderEnv(t)
	e.location.report = func(*locationv1.ReportRiderLocationRequest) (*locationv1.ReportRiderLocationResponse, error) {
		return &locationv1.ReportRiderLocationResponse{Accepted: true, HasDispatch: true}, nil
	}
	// 骑手的接口不要 X-User-Id。
	r := call(t, e.h, "POST", "/api/v1/rider/location", locationBody, riderHeaders...)
	if r.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
	if !jsonEqual(t, []byte(r.raw), []byte(`{"accepted":true,"has_dispatch":true}`)) {
		t.Errorf("body = %s", r.raw)
	}
	in := e.location.lastReport
	if in.GetRiderId() != 8 || in.GetCityId() != 310 || in.GetReportedAtMs() != 1764720000000 ||
		in.GetPosition().GetLat() != riderLat || in.GetPosition().GetLng() != riderLng {
		t.Errorf("unexpected downstream request: %v", in)
	}

	// 被丢掉的上报（不比已有的新）：false 也要出现在响应里，不能被省略。
	e.location.report = func(*locationv1.ReportRiderLocationRequest) (*locationv1.ReportRiderLocationResponse, error) {
		return &locationv1.ReportRiderLocationResponse{}, nil
	}
	r = call(t, e.h, "POST", "/api/v1/rider/location", locationBody, riderHeaders...)
	if r.status != http.StatusOK || !jsonEqual(t, []byte(r.raw), []byte(`{"accepted":false,"has_dispatch":false}`)) {
		t.Errorf("status = %d, body %s", r.status, r.raw)
	}
	assertNoCoordinates(t, e.logs.String())
}

func TestReportRiderLocationRejectsBadBody(t *testing.T) {
	e := newRiderEnv(t)
	for _, body := range []string{
		``,
		`not json`,
		`{"reported_at_ms":1764720000000}`, // 缺 position
		`{"position":{"lng":121.47},"reported_at_ms":1764720000000}`,               // 缺 lat：不能当成 0
		`{"position":{"lat":31.23},"reported_at_ms":1764720000000}`,                // 缺 lng
		`{"position":null,"reported_at_ms":1764720000000}`,                         // position 是 null
		`{"position":{"lat":31.23,"lng":121.47}}`,                                  // 缺 reported_at_ms
		`{"position":{"lat":31.23,"lng":121.47},"reported_at_ms":0}`,               // 不是正数
		`{"position":{"lat":31.23,"lng":121.47},"reported_at_ms":-5}`,              // 不是正数
		`{"position":{"lat":"north","lng":121.47},"reported_at_ms":1764720000000}`, // 不是数字
		`{"position":{"lat":31.23,"lng":121.47},"reported_at_ms":1,"speed":3}`,     // 未定义的字段
	} {
		r := call(t, e.h, "POST", "/api/v1/rider/location", body, riderHeaders...)
		if r.status != http.StatusBadRequest || r.code(t) != "INVALID_ARGUMENT" {
			t.Errorf("%s: status = %d, body %s", body, r.status, r.raw)
		}
	}
	if e.location.reportCalls != 0 {
		t.Errorf("downstream called %d times for invalid requests", e.location.reportCalls)
	}
}

// 坐标范围由 location 校验：它答 INVALID_ARGUMENT，gateway 映射成 400。
func TestReportRiderLocationOutOfRangeFromDownstream(t *testing.T) {
	e := newRiderEnv(t)
	e.location.report = func(*locationv1.ReportRiderLocationRequest) (*locationv1.ReportRiderLocationResponse, error) {
		return nil, errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument, "position is not a valid WGS84 coordinate")
	}
	r := call(t, e.h, "POST", "/api/v1/rider/location", `{"position":{"lat":95,"lng":121.47},"reported_at_ms":1}`, riderHeaders...)
	if r.status != http.StatusBadRequest || r.code(t) != "INVALID_ARGUMENT" {
		t.Errorf("status = %d, body %s", r.status, r.raw)
	}
}

// 骑手的身份头缺了或不合法：400，不调下游。X-User-Id 代替不了它们。
func TestRiderRoutesRequireRiderHeaders(t *testing.T) {
	e := newRiderEnv(t)
	for _, hdr := range [][]string{
		{},
		{"X-User-Id", "7"},
		{"X-Rider-City", "310"},
		{"X-Rider-Id", "8"},
		{"X-Rider-Id", "0", "X-Rider-City", "310"},
		{"X-Rider-Id", "-8", "X-Rider-City", "310"},
		{"X-Rider-Id", "abc", "X-Rider-City", "310"},
		{"X-Rider-Id", "8", "X-Rider-City", "0"},
		{"X-Rider-Id", "8", "X-Rider-City", "-1"},
		{"X-Rider-Id", "8", "X-Rider-City", "2147483648"}, // 超出 int32
		{"X-Rider-Id", "8", "X-Rider-City", "shanghai"},
		{"X-Rider-Id", "8", "X-Rider-City", ""},
	} {
		for _, rt := range riderRoutes {
			if rt.user {
				continue
			}
			r := call(t, e.h, rt.method, rt.path, rt.body, hdr...)
			if r.status != http.StatusBadRequest || r.code(t) != "INVALID_ARGUMENT" {
				t.Errorf("%s with %v: status = %d, body %s", rt.name, hdr, r.status, r.raw)
			}
		}
	}
	if n := e.downstreamCalls(); n != 0 {
		t.Errorf("downstream called %d times for requests without a valid rider", n)
	}
}

// 用户的接口仍然要 X-User-Id：带了骑手的头也是 401。
func TestDeliveryRequiresUser(t *testing.T) {
	e := newRiderEnv(t)
	r := call(t, e.h, "GET", "/api/v1/orders/5/delivery", "", riderHeaders...)
	if r.status != http.StatusUnauthorized || r.code(t) != "UNAUTHENTICATED" {
		t.Errorf("status = %d, body %s", r.status, r.raw)
	}
	if e.dispatch.calls != 0 {
		t.Errorf("downstream called %d times", e.dispatch.calls)
	}
}

func TestSetRiderOffline(t *testing.T) {
	e := newRiderEnv(t)
	r := call(t, e.h, "POST", "/api/v1/rider/offline", "", riderHeaders...)
	if r.status != http.StatusNoContent || r.raw != "" {
		t.Fatalf("status = %d, body %q", r.status, r.raw)
	}
	if in := e.location.lastOffline; in.GetRiderId() != 8 || in.GetCityId() != 310 {
		t.Errorf("unexpected downstream request: %v", in)
	}
}

func TestGetRiderDispatch(t *testing.T) {
	e := newRiderEnv(t)
	e.dispatch.riderGet = func(*locationv1.GetRiderDispatchRequest) (*locationv1.GetRiderDispatchResponse, error) {
		return &locationv1.GetRiderDispatchResponse{Dispatch: &locationv1.Dispatch{
			OrderId:         bigID,
			StoreId:         9,
			Status:          locationv1.DispatchStatus_DISPATCH_STATUS_OFFERED,
			Attempt:         2,
			RiderId:         8,
			OfferExpireAtMs: time.Date(2026, 12, 3, 10, 0, 15, 0, time.UTC).UnixMilli(),
			CreatedAtMs:     time.Date(2026, 12, 3, 9, 59, 0, 0, time.UTC).UnixMilli(),
			UpdatedAtMs:     time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC).UnixMilli(),
			StorePosition:   &locationv1.Point{Lat: riderLat, Lng: riderLng},
			Destination:     &locationv1.Point{Lat: destLat, Lng: destLng},
		}}, nil
	}
	r := call(t, e.h, "GET", "/api/v1/rider/dispatch", "", riderHeaders...)
	if r.status != http.StatusOK {
		t.Fatalf("status = %d, body %s", r.status, r.raw)
	}
	want := `{"dispatch":{"order_id":"9007199254741994","store_id":"9","status":"offered","attempt":2,
		"offer_expire_time":"2026-12-03T10:00:15Z",
		"store_position":{"lat":31.2304567,"lng":121.4737891},"destination":{"lat":31.2512345,"lng":121.5098765},
		"create_time":"2026-12-03T09:59:00Z","update_time":"2026-12-03T10:00:00Z"}}`
	if !jsonEqual(t, []byte(r.raw), []byte(want)) {
		t.Errorf("body = %s", r.raw)
	}
	if got := e.dispatch.lastRiderGet.GetRiderId(); got != 8 {
		t.Errorf("downstream rider_id = %d, want 8", got)
	}
	assertNoCoordinates(t, e.logs.String())

	// 接了单正在送：没有截止时间。
	e.dispatch.riderGet = func(*locationv1.GetRiderDispatchRequest) (*locationv1.GetRiderDispatchResponse, error) {
		return &locationv1.GetRiderDispatchResponse{Dispatch: &locationv1.Dispatch{
			OrderId: 5, StoreId: 9, Status: locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED, Attempt: 1, RiderId: 8,
			StorePosition: &locationv1.Point{Lat: 1, Lng: 2}, Destination: &locationv1.Point{Lat: 3, Lng: 4},
		}}, nil
	}
	r = call(t, e.h, "GET", "/api/v1/rider/dispatch", "", riderHeaders...)
	if strings.Contains(r.raw, "offer_expire_time") || !strings.Contains(r.raw, `"status":"accepted"`) {
		t.Errorf("accepted dispatch: body = %s", r.raw)
	}
}

// 骑手空闲：dispatch 是 null，不是省略，也不是错误。
func TestGetRiderDispatchIdle(t *testing.T) {
	e := newRiderEnv(t)
	r := call(t, e.h, "GET", "/api/v1/rider/dispatch", "", riderHeaders...)
	if r.status != http.StatusOK || r.raw != `{"dispatch":null}` {
		t.Errorf("status = %d, body %s", r.status, r.raw)
	}
}

func TestDispatchActions(t *testing.T) {
	e := newRiderEnv(t)
	for _, tt := range []struct {
		action string
		check  func() bool
	}{
		{"accept", func() bool {
			in := e.dispatch.lastAccept
			return in.GetOrderId() == bigID && in.GetRiderId() == 8 && in.GetAttempt() == 3
		}},
		{"reject", func() bool {
			in := e.dispatch.lastReject
			return in.GetOrderId() == bigID && in.GetRiderId() == 8 && in.GetAttempt() == 3
		}},
	} {
		r := call(t, e.h, "POST", "/api/v1/rider/dispatches/9007199254741994/"+tt.action, `{"attempt":3}`, riderHeaders...)
		if r.status != http.StatusNoContent || r.raw != "" {
			t.Errorf("%s: status = %d, body %q", tt.action, r.status, r.raw)
		}
		if !tt.check() {
			t.Errorf("%s: unexpected downstream request", tt.action)
		}
	}

	r := call(t, e.h, "POST", "/api/v1/rider/dispatches/9007199254741994/complete", "", riderHeaders...)
	if r.status != http.StatusNoContent || r.raw != "" {
		t.Errorf("complete: status = %d, body %q", r.status, r.raw)
	}
	if in := e.dispatch.lastComplete; in.GetOrderId() != bigID || in.GetRiderId() != 8 {
		t.Errorf("complete: unexpected downstream request: %v", in)
	}
}

func TestDispatchActionsRejectBadParams(t *testing.T) {
	e := newRiderEnv(t)
	for _, tt := range []struct{ path, body string }{
		{"/api/v1/rider/dispatches/0/accept", `{"attempt":1}`},
		{"/api/v1/rider/dispatches/abc/accept", `{"attempt":1}`},
		{"/api/v1/rider/dispatches/5/accept", ``},
		{"/api/v1/rider/dispatches/5/accept", `{}`},
		{"/api/v1/rider/dispatches/5/accept", `{"attempt":0}`},
		{"/api/v1/rider/dispatches/5/accept", `{"attempt":-1}`},
		{"/api/v1/rider/dispatches/5/accept", `{"attempt":"1"}`},
		{"/api/v1/rider/dispatches/5/accept", `{"attempt":1,"reason":"far"}`},
		{"/api/v1/rider/dispatches/5/reject", `{"attempt":0}`},
		{"/api/v1/rider/dispatches/-5/reject", `{"attempt":1}`},
		{"/api/v1/rider/dispatches/0/complete", ``},
		{"/api/v1/rider/dispatches/x/complete", ``},
	} {
		r := call(t, e.h, "POST", tt.path, tt.body, riderHeaders...)
		if r.status != http.StatusBadRequest || r.code(t) != "INVALID_ARGUMENT" {
			t.Errorf("%s %s: status = %d, body %s", tt.path, tt.body, r.status, r.raw)
		}
	}
	if e.dispatch.calls != 0 {
		t.Errorf("downstream called %d times for invalid requests", e.dispatch.calls)
	}
}

// 用户看的配送进展：门店和收货地址的位置一直有；骑手的位置只在 accepted 时发出去（ADR-0086）。
func TestGetDelivery(t *testing.T) {
	created := time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC).UnixMilli()
	updated := time.Date(2026, 12, 3, 9, 5, 0, 0, time.UTC).UnixMilli()
	reported := time.Date(2026, 12, 3, 9, 4, 57, 250e6, time.UTC).UnixMilli()
	store := &locationv1.Point{Lat: 31.5, Lng: 121.25}
	dest := &locationv1.Point{Lat: destLat, Lng: destLng}
	riderAt := &locationv1.RiderLocation{Position: &locationv1.Point{Lat: riderLat, Lng: riderLng}, ReportedAtMs: reported}
	const (
		head   = `{"order_id":"9007199254741994","store_id":"9",`
		points = `"store_position":{"lat":31.5,"lng":121.25},"destination":{"lat":31.2512345,"lng":121.5098765},`
		times  = `"create_time":"2026-12-03T09:00:00Z","update_time":"2026-12-03T09:05:00Z"}`
	)
	dispatch := func(st locationv1.DispatchStatus, riderID int64) *locationv1.Dispatch {
		return &locationv1.Dispatch{
			OrderId: bigID, StoreId: 9, Status: st, Attempt: 2, RiderId: riderID,
			StorePosition: store, Destination: dest, CreatedAtMs: created, UpdatedAtMs: updated,
		}
	}
	failed := dispatch(locationv1.DispatchStatus_DISPATCH_STATUS_FAILED, 0)
	failed.FailReason = "NO_RIDER"
	for _, tt := range []struct {
		name string
		resp *locationv1.GetDispatchResponse
		want string
	}{
		{
			"accepted shows the rider and where he is",
			&locationv1.GetDispatchResponse{Dispatch: dispatch(locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED, 8), RiderLocation: riderAt},
			head + `"status":"accepted","rider_id":"8",` + points +
				`"rider_location":{"position":{"lat":31.2304567,"lng":121.4737891},"report_time":"2026-12-03T09:04:57.25Z"},` + times,
		},
		{
			// 骑手断线，或者位置索引降级：location 不带位置，进展照常。
			"accepted without a location still shows the progress",
			&locationv1.GetDispatchResponse{Dispatch: dispatch(locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED, 8)},
			head + `"status":"accepted","rider_id":"8",` + points + times,
		},
		{
			"offered hides the rider who may still reject",
			&locationv1.GetDispatchResponse{Dispatch: dispatch(locationv1.DispatchStatus_DISPATCH_STATUS_OFFERED, 8), RiderLocation: riderAt},
			head + `"status":"offered",` + points + times,
		},
		{
			"pending has no rider",
			&locationv1.GetDispatchResponse{Dispatch: dispatch(locationv1.DispatchStatus_DISPATCH_STATUS_PENDING, 0)},
			head + `"status":"pending",` + points + times,
		},
		{
			"failed carries the reason",
			&locationv1.GetDispatchResponse{Dispatch: failed},
			head + `"status":"failed","fail_reason":"NO_RIDER",` + points + times,
		},
		{
			// location 只在 accepted 时带骑手的位置；万一别的状态带了，gateway 也不发出去。
			"a rider location from downstream is dropped once the order is delivered",
			&locationv1.GetDispatchResponse{Dispatch: dispatch(locationv1.DispatchStatus_DISPATCH_STATUS_DELIVERED, 8), RiderLocation: riderAt},
			head + `"status":"delivered","rider_id":"8",` + points + times,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newRiderEnv(t)
			e.dispatch.get = func(*locationv1.GetDispatchRequest) (*locationv1.GetDispatchResponse, error) {
				return tt.resp, nil
			}
			r := call(t, e.h, "GET", "/api/v1/orders/9007199254741994/delivery", "", "X-User-Id", "7")
			if r.status != http.StatusOK || !jsonEqual(t, []byte(r.raw), []byte(tt.want)) {
				t.Errorf("status = %d, body %s\nwant %s", r.status, r.raw, tt.want)
			}
			if in := e.dispatch.lastGet; in.GetOrderId() != bigID || in.GetUserId() != 7 {
				t.Errorf("unexpected downstream request: %v", in)
			}
			// 坐标在应答里，但访问日志和错误日志里都不能有。
			assertNoCoordinates(t, e.logs.String())
		})
	}
}

func TestGetDeliveryBadParamsAndEmptyResponse(t *testing.T) {
	e := newRiderEnv(t)
	for _, path := range []string{"/api/v1/orders/0/delivery", "/api/v1/orders/abc/delivery"} {
		r := call(t, e.h, "GET", path, "", "X-User-Id", "7")
		if r.status != http.StatusBadRequest || r.code(t) != "INVALID_ARGUMENT" {
			t.Errorf("%s: status = %d, body %s", path, r.status, r.raw)
		}
	}
	if e.dispatch.calls != 0 {
		t.Errorf("downstream called %d times for invalid requests", e.dispatch.calls)
	}
	// 成功却没有派单：违反契约，500。
	e.dispatch.get = func(*locationv1.GetDispatchRequest) (*locationv1.GetDispatchResponse, error) {
		return &locationv1.GetDispatchResponse{}, nil
	}
	if r := call(t, e.h, "GET", "/api/v1/orders/5/delivery", "", "X-User-Id", "7"); r.status != http.StatusInternalServerError {
		t.Errorf("empty response: status = %d, body %s", r.status, r.raw)
	}
}

// 新的原因码经过现有的映射得到约定的状态码；降级的带 Retry-After，别的不带。
// 每条路由都试一遍每个错误（不是每个组合都会真的出现，但映射和路由无关，这样也确认了每条路由都走 writeGRPCError）。
func TestRiderRoutesErrorMapping(t *testing.T) {
	for _, tt := range []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
		retryAfter string
	}{
		{"dispatch not found", errx.New(codes.NotFound, errx.ReasonDispatchNotFound, "no dispatch"), http.StatusNotFound, errx.ReasonDispatchNotFound, ""},
		{"dispatch not offered", errx.New(codes.FailedPrecondition, errx.ReasonDispatchNotOffered, "not yours"), http.StatusConflict, errx.ReasonDispatchNotOffered, ""},
		{"city not found", errx.New(codes.NotFound, errx.ReasonCityNotFound, "unknown city"), http.StatusNotFound, errx.ReasonCityNotFound, ""},
		{"rider location unavailable", errx.Degraded(errx.ReasonRiderLocationUnavailable, "rider location index unavailable"), http.StatusServiceUnavailable, errx.ReasonRiderLocationUnavailable, wantDegradedRetryAfter},
		{"unavailable", status.Error(codes.Unavailable, "no healthy upstream"), http.StatusServiceUnavailable, "UNAVAILABLE", ""},
		{"invalid argument", errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument, "bad"), http.StatusBadRequest, "INVALID_ARGUMENT", ""},
		{"deadline", status.Error(codes.DeadlineExceeded, "slow"), http.StatusGatewayTimeout, "DEADLINE_EXCEEDED", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t)
			setFailingRiderFakes(e, tt.err)
			for _, rt := range riderRoutes {
				r := rt.send(t, e.h)
				if r.status != tt.wantStatus || r.code(t) != tt.wantCode {
					t.Errorf("%s: status = %d, body %s; want %d %s", rt.name, r.status, r.raw, tt.wantStatus, tt.wantCode)
				}
				if got := r.header.Get("Retry-After"); got != tt.retryAfter {
					t.Errorf("%s: Retry-After = %q, want %q", rt.name, got, tt.retryAfter)
				}
			}
			assertNoCoordinates(t, e.logs.String())
		})
	}
}

// 下游的 500 记错误日志，日志里也不能有坐标（请求里的、下游错误里的都没有）。
func TestRiderRoutesInternalErrorLogsNoCoordinates(t *testing.T) {
	e := newEnv(t)
	setFailingRiderFakes(e, status.Error(codes.Internal, "redis: connection reset"))
	for _, rt := range riderRoutes {
		if r := rt.send(t, e.h); r.status != http.StatusInternalServerError || strings.Contains(r.raw, "redis") {
			t.Errorf("%s: status = %d, body %s; want 500 without internal details", rt.name, r.status, r.raw)
		}
	}
	logs := e.logs.String()
	if !strings.Contains(logs, "downstream call failed") {
		t.Fatalf("no error log for the 500s: %s", logs)
	}
	assertNoCoordinates(t, logs)
	// 访问日志用路由模板，不是实际路径（订单号不进日志的维度）。
	if !strings.Contains(logs, "/api/v1/rider/dispatches/:order_id/accept") {
		t.Errorf("access log does not use the route template: %s", logs)
	}
}

func setFailingRiderFakes(e *env, err error) {
	e.location.report = func(*locationv1.ReportRiderLocationRequest) (*locationv1.ReportRiderLocationResponse, error) {
		return nil, err
	}
	e.location.offline = func(*locationv1.SetRiderOfflineRequest) (*locationv1.SetRiderOfflineResponse, error) { return nil, err }
	e.dispatch.get = func(*locationv1.GetDispatchRequest) (*locationv1.GetDispatchResponse, error) { return nil, err }
	e.dispatch.riderGet = func(*locationv1.GetRiderDispatchRequest) (*locationv1.GetRiderDispatchResponse, error) {
		return nil, err
	}
	e.dispatch.accept = func(*locationv1.AcceptDispatchRequest) (*locationv1.AcceptDispatchResponse, error) { return nil, err }
	e.dispatch.reject = func(*locationv1.RejectDispatchRequest) (*locationv1.RejectDispatchResponse, error) { return nil, err }
	e.dispatch.complete = func(*locationv1.CompleteDispatchRequest) (*locationv1.CompleteDispatchResponse, error) {
		return nil, err
	}
}

// 没配 LOCATION_ADDR（Deps.Location、Deps.Dispatch 为 nil）时 gateway 照常工作，配送的接口答 503 FEATURE_DISABLED。
func TestRiderRoutesWithoutLocation(t *testing.T) {
	e := newEnv(t)
	h := httpapi.New(httpapi.Deps{Order: e.order, Payment: e.payment, Inventory: e.inventory, OrderIndex: e.orderIndex}, httpapi.Config{
		Logger:      slog.New(slog.DiscardHandler),
		CallTimeout: time.Second,
	})
	for _, rt := range riderRoutes {
		r := rt.send(t, h)
		if r.status != http.StatusServiceUnavailable || r.code(t) != errx.ReasonFeatureDisabled {
			t.Errorf("%s: status = %d, body %s", rt.name, r.status, r.raw)
		}
		if got := r.header.Get("Retry-After"); got != wantDegradedRetryAfter {
			t.Errorf("%s: Retry-After = %q, want %q", rt.name, got, wantDegradedRetryAfter)
		}
	}
}

// 每条路由有自己的开关：关掉时 503，不调下游，在身份校验之前（没带身份头也是 503）；只影响自己。
func TestRiderFeatureSwitches(t *testing.T) {
	for _, rt := range riderRoutes {
		t.Run(rt.name, func(t *testing.T) {
			e := newSwitchEnv(t)
			setRiderFakes(e.env)
			if r := rt.send(t, e.h); r.status != rt.ok || e.downstreamCalls() != 1 {
				t.Fatalf("switch on: status = %d, downstream calls = %d; body %s", r.status, e.downstreamCalls(), r.raw)
			}

			e.setMode(t, rt.switchName, degrade.ModeOff)
			r := rt.send(t, e.h)
			if r.status != http.StatusServiceUnavailable || r.code(t) != errx.ReasonFeatureDisabled {
				t.Fatalf("switch off: status = %d, body %s", r.status, r.raw)
			}
			if got := r.header.Get("Retry-After"); got != wantDegradedRetryAfter {
				t.Errorf("Retry-After = %q, want %q", got, wantDegradedRetryAfter)
			}
			if e.downstreamCalls() != 1 {
				t.Errorf("downstream called %d more times while switched off", e.downstreamCalls()-1)
			}
			if r := call(t, e.h, rt.method, rt.path, rt.body); r.status != http.StatusServiceUnavailable {
				t.Errorf("switch off without identity: status = %d, want 503", r.status)
			}
			// 别的配送路由不受影响。
			for _, other := range riderRoutes {
				if other.name == rt.name {
					continue
				}
				if r := other.send(t, e.h); r.status != other.ok {
					t.Errorf("%s with only %s off: status = %d, body %s", other.name, rt.switchName, r.status, r.raw)
				}
			}

			e.setMode(t, rt.switchName, degrade.ModeAuto)
			if r := rt.send(t, e.h); r.status != rt.ok {
				t.Fatalf("switch back on: status = %d, body %s", r.status, r.raw)
			}
		})
	}
}
