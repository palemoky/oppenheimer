package main

import (
	"context"
	"encoding/json/v2"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

var quiet = slog.New(slog.DiscardHandler)

var (
	testStore = geo.Point{Lat: 31.23, Lng: 121.47}
	testDest  = geo.Point{Lat: 31.235, Lng: 121.475}
)

// fakeGateway 是一个只够演示程序用的 gateway：记下每个请求，按订单的进度答骑手和用户的接口。
type fakeGateway struct {
	t  *testing.T
	mu sync.Mutex
	// calls 是收到的请求，"方法 路径"，按到达的先后。
	calls []string
	// reports 是骑手上报过的位置。
	reports []geo.Point
	// orderGets 数 GET /orders/555 被调了几次：头两次答“还没落库”。
	orderGets int
	paid      bool
	accepted  bool
	completed bool
	offline   bool

	// failOrder 为 true 时下单答 409。degradeAfterAccept 为 true 时接单之后的上报答 503（位置服务降级）。
	// failCompleteOnce 为 true 时第一次送达答 500。
	failOrder          bool
	degradeAfterAccept bool
	failCompleteOnce   bool
	refusedReports     int
}

func (g *fakeGateway) seen() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.calls)
}

func (g *fakeGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	key := r.Method + " " + r.URL.Path
	g.calls = append(g.calls, key)
	rider := strings.HasPrefix(r.URL.Path, "/api/v1/rider/")
	// 骑手的接口带骑手的身份、不带用户的；用户的接口反过来。
	if rider != (r.Header.Get("X-Rider-Id") == "7" && r.Header.Get("X-Rider-City") == "3" && r.Header.Get("X-User-Id") == "") {
		g.t.Errorf("%s: unexpected identity headers %v", key, r.Header)
	}
	if !rider && r.Header.Get("X-User-Id") == "" {
		g.t.Errorf("%s: no X-User-Id", key)
	}
	reply := func(status int, body string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
	switch key {
	case "GET /api/v1/stores/nearby":
		if q := r.URL.Query(); q.Get("lat") != "31.235" || q.Get("lng") != "121.475" || q.Get("radius_m") != "3000" {
			g.t.Errorf("nearby query = %v", q)
		}
		// 按离收货地址有多接近 -ride（700 米）来挑：最合适的那家属于没有配 SKU 的商家，要跳过它；
		// 其次是 12；最近的 13 排在最后，轮不到问它。
		reply(200, `{"stores":[
			{"store_id":"13","merchant_id":"1","position":{"lat":31.2351,"lng":121.4751},"distance_m":15},
			{"store_id":"11","merchant_id":"9","position":{"lat":31.229,"lng":121.471},"distance_m":705},
			{"store_id":"12","merchant_id":"1","position":{"lat":31.23,"lng":121.47},"distance_m":730}]}`)
	case "GET /api/v1/stores/12/deliverable":
		reply(200, `{"store_id":"12","deliverable":true,"zone_version":1}`)
	case "POST /api/v1/rider/location":
		if g.degradeAfterAccept && g.accepted {
			g.refusedReports++
			reply(503, `{"error":{"code":"RIDER_LOCATION_UNAVAILABLE","message":"down"}}`)
			return
		}
		var body struct {
			Position     point `json:"position"`
			ReportedAtMs int64 `json:"reported_at_ms"`
		}
		if err := json.UnmarshalRead(r.Body, &body); err != nil || body.ReportedAtMs <= 0 {
			g.t.Errorf("report body: %v, %+v", err, body)
		}
		g.reports = append(g.reports, body.Position.geo())
		reply(200, `{"accepted":true,"has_dispatch":false}`)
	case "POST /api/v1/orders":
		if r.Header.Get("Idempotency-Key") == "" {
			g.t.Error("create order without an Idempotency-Key")
		}
		if g.failOrder {
			reply(409, `{"error":{"code":"INSUFFICIENT_STOCK","message":"sold out"}}`)
			return
		}
		var body struct {
			Items []struct {
				SkuID    string `json:"sku_id"`
				Quantity int    `json:"quantity"`
			} `json:"items"`
			Delivery struct {
				StoreID     string `json:"store_id"`
				Destination point  `json:"destination"`
			} `json:"delivery"`
		}
		if err := json.UnmarshalRead(r.Body, &body); err != nil || len(body.Items) != 1 || body.Items[0].SkuID != "1001" ||
			body.Delivery.StoreID != "12" || body.Delivery.Destination != pointOf(testDest) {
			g.t.Errorf("create order body: %v, %+v", err, body)
		}
		reply(202, `{"order_id":"555","status":"creating"}`)
	case "GET /api/v1/orders/555":
		g.orderGets++
		switch g.orderGets {
		case 1:
			reply(200, `{"order_id":"555","status":"creating"}`)
		case 2:
			reply(503, `{"error":{"code":"STOCK_GATE_UNAVAILABLE","message":"not landed yet"}}`)
		default:
			reply(200, `{"order_id":"555","status":"pending_payment"}`)
		}
	case "POST /api/v1/orders/555/pay":
		g.paid = true
		reply(202, `{}`)
	case "GET /api/v1/rider/dispatch":
		switch {
		case !g.paid || g.completed:
			reply(200, `{"dispatch":null}`)
		case g.accepted:
			reply(200, `{"dispatch":{"order_id":"555","status":"accepted","attempt":2}}`)
		default:
			reply(200, `{"dispatch":{"order_id":"555","status":"offered","attempt":2}}`)
		}
	case "POST /api/v1/rider/dispatches/555/accept", "POST /api/v1/rider/dispatches/555/complete":
		var body struct {
			Attempt int32 `json:"attempt"`
		}
		if err := json.UnmarshalRead(r.Body, &body); err != nil || body.Attempt != 2 {
			g.t.Errorf("%s body: %v, attempt %d, want 2", key, err, body.Attempt)
		}
		switch {
		case strings.HasSuffix(key, "accept"):
			g.accepted = true
		case g.failCompleteOnce:
			g.failCompleteOnce = false
			reply(500, `{"error":{"code":"INTERNAL","message":"boom"}}`)
			return
		default:
			g.completed = true
		}
		w.WriteHeader(204)
	case "POST /api/v1/rider/offline":
		g.offline = true
		w.WriteHeader(204)
	default:
		g.t.Errorf("unexpected request %s", key)
		reply(404, `{"error":{"code":"NOT_FOUND","message":"no such route"}}`)
	}
}

// newDemo 起一个假的 gateway 和接在它上面的演示程序，返回演示程序的地址。
func newDemo(t *testing.T, g *fakeGateway) (demoURL string) {
	t.Helper()
	g.t = t
	gw := httptest.NewServer(g)
	t.Cleanup(gw.Close)
	gwURL, err := url.Parse(gw.URL)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config{
		gateway: gwURL, skus: map[int64]int64{1: 1001}, rider: 7, city: 3, center: testStore,
		// 骑得飞快、上报得很勤：一单在几十毫秒里走完。
		rideM: 700, speed: 1e5, report: 2 * time.Millisecond, poll: time.Second, acceptDelay: 4 * time.Millisecond,
	}
	sim := newSimulator(t.Context(), cfg, gw.Client(), quiet)
	sim.tick = 2 * time.Millisecond
	mux, err := newMux(cfg, sim, quiet)
	if err != nil {
		t.Fatal(err)
	}
	demo := httptest.NewServer(mux)
	t.Cleanup(func() {
		sim.wait()
		demo.Close()
	})
	return demo.URL
}

// request 向演示程序发一个请求，返回应答（调用方关 Body）。
func request(t *testing.T, method, target, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, target, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// start 在 testDest 下一单，等演示走完，返回最后的状态。
func start(t *testing.T, demoURL string) *session {
	t.Helper()
	body, err := json.Marshal(pointOf(testDest))
	if err != nil {
		t.Fatal(err)
	}
	resp := request(t, http.MethodPost, demoURL+"/demo/orders", string(body))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /demo/orders: status %d", resp.StatusCode)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		resp := request(t, http.MethodGet, demoURL+"/demo/session", "")
		var got struct {
			Session *session `json:"session"`
		}
		err := json.UnmarshalRead(resp.Body, &got)
		_ = resp.Body.Close()
		if err != nil || got.Session == nil {
			t.Fatalf("GET /demo/session: %v, %+v", err, got)
		}
		if got.Session.State != "running" {
			return got.Session
		}
		if time.Now().After(deadline) {
			t.Fatalf("the demo is still running: %+v", got.Session)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// indexOf 返回 calls 里第一次出现 call 的位置，没有时让测试失败。
func indexOf(t *testing.T, calls []string, call string) int {
	t.Helper()
	i := slices.Index(calls, call)
	if i < 0 {
		t.Fatalf("the demo never called %q; calls: %v", call, calls)
	}
	return i
}

// 一单从头走到尾：找门店、骑手上线、下单、等落库、付款、接单、到店、送达、下线，次序对，位置对。
func TestDemoWalksOneDeliveryFromOrderToDoorstep(t *testing.T) {
	g := &fakeGateway{}
	s := start(t, newDemo(t, g))
	if s.State != "done" || s.OrderID != "555" || s.Error != "" || len(s.Steps) < 6 {
		t.Fatalf("session = %+v, want done with order 555", s)
	}
	calls := g.seen()
	order := []string{
		"GET /api/v1/stores/nearby", "GET /api/v1/stores/12/deliverable", "POST /api/v1/rider/location", "POST /api/v1/orders",
		"POST /api/v1/orders/555/pay", "POST /api/v1/rider/dispatches/555/accept", "POST /api/v1/rider/dispatches/555/complete",
		"POST /api/v1/rider/offline",
	}
	for i := 1; i < len(order); i++ {
		if indexOf(t, calls, order[i-1]) >= indexOf(t, calls, order[i]) {
			t.Errorf("%q came after %q; calls: %v", order[i-1], order[i], calls)
		}
	}
	// 没有配 SKU 的那家门店没有被问；排在后面的那家也没有。
	if slices.Contains(calls, "GET /api/v1/stores/11/deliverable") || slices.Contains(calls, "GET /api/v1/stores/13/deliverable") {
		t.Errorf("the demo asked a store it should not have: %v", calls)
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.accepted || !g.completed || !g.offline {
		t.Errorf("accepted=%v completed=%v offline=%v, want all true", g.accepted, g.completed, g.offline)
	}
	// 骑手从离门店 400 米的地方上线，经过门店，最后在收货地址。
	if d := geo.Haversine(g.reports[0], testStore); d < 390 || d > 410 {
		t.Errorf("the rider came online %.0f m from the store, want about %d", d, riderStartM)
	}
	if geo.Haversine(g.reports[0], testDest) < geo.Haversine(testStore, testDest) {
		t.Error("the rider came online between the store and the destination, want the far side of the store")
	}
	if !slices.ContainsFunc(g.reports, func(p geo.Point) bool { return geo.Haversine(p, testStore) < 1 }) {
		t.Error("the rider never reported from the store")
	}
	if last := g.reports[len(g.reports)-1]; geo.Haversine(last, testDest) > 1 {
		t.Errorf("the rider's last report is %.0f m from the destination", geo.Haversine(last, testDest))
	}
}

// 下单失败：演示停下来，把错误说清楚，骑手下线，没有去接单。
func TestDemoStopsAndTakesTheRiderOfflineWhenTheOrderFails(t *testing.T) {
	g := &fakeGateway{failOrder: true}
	s := start(t, newDemo(t, g))
	if s.State != "failed" || !strings.Contains(s.Error, "INSUFFICIENT_STOCK") {
		t.Fatalf("session = %+v, want failed with INSUFFICIENT_STOCK", s)
	}
	calls := g.seen()
	indexOf(t, calls, "POST /api/v1/rider/offline")
	if slices.Contains(calls, "POST /api/v1/rider/dispatches/555/accept") || slices.Contains(calls, "POST /api/v1/orders/555/pay") {
		t.Errorf("the demo went on after the order failed: %v", calls)
	}
}

// 接单之后出了错（这里是送达的那一次调用失败）：骑手手里的单要再了结一次、然后下线，
// 不然他一直占着这一单，下一次演示派不到他。
func TestDemoCompletesTheDispatchWhenItFailsMidway(t *testing.T) {
	g := &fakeGateway{failCompleteOnce: true}
	s := start(t, newDemo(t, g))
	if s.State != "failed" || !strings.Contains(s.Error, "INTERNAL") {
		t.Fatalf("session = %+v, want failed with INTERNAL", s)
	}
	calls := g.seen()
	completes := 0
	for _, c := range calls {
		if c == "POST /api/v1/rider/dispatches/555/complete" {
			completes++
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if completes != 2 || !g.completed || !g.offline || calls[len(calls)-1] != "POST /api/v1/rider/offline" {
		t.Errorf("want a second complete during cleanup and then offline; completed=%v offline=%v calls: %v", g.completed, g.offline, calls)
	}
}

// 位置服务降级（上报答 503 RIDER_LOCATION_UNAVAILABLE）不让演示停下来：骑手接着骑，这一单照常送达。
func TestDemoKeepsRidingWhileLocationReportingIsDegraded(t *testing.T) {
	g := &fakeGateway{degradeAfterAccept: true}
	s := start(t, newDemo(t, g))
	if s.State != "done" {
		t.Fatalf("session = %+v, want done", s)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.completed || !g.offline || g.refusedReports == 0 {
		t.Errorf("completed=%v offline=%v refused reports=%d", g.completed, g.offline, g.refusedReports)
	}
	notes := 0
	for _, st := range s.Steps {
		if strings.Contains(st.Text, "位置上报被拒了") {
			notes++
		}
	}
	if notes != 1 {
		t.Errorf("the refusal was noted %d times, want once; steps: %+v", notes, s.Steps)
	}
}

// 请求体不对的不开始，也不碰 gateway。
func TestDemoRejectsBadBodies(t *testing.T) {
	g := &fakeGateway{}
	demoURL := newDemo(t, g)
	for _, body := range []string{``, `{"lat":95,"lng":10}`, `{"lat":0,"lng":0}`, `not json`} {
		resp := request(t, http.MethodPost, demoURL+"/demo/orders", body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("body %q: status %d, want 400", body, resp.StatusCode)
		}
	}
	if len(g.seen()) != 0 {
		t.Errorf("bad bodies reached the gateway: %v", g.seen())
	}
}

// 演示程序听在局域网上：/api/ 下只转发页面要用的两个只读接口，别的一律不转发。
func TestProxyForwardsOnlyTheReadOnlyQueries(t *testing.T) {
	var (
		mu  sync.Mutex
		got []string
	)
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = append(got, r.Method+" "+r.URL.RequestURI()+" user="+r.Header.Get("X-User-Id")+" host="+r.Host)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	t.Cleanup(gw.Close)
	gwURL, err := url.Parse(gw.URL)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config{gateway: gwURL, host: "api.oppenheimer.test", poll: time.Second}
	mux, err := newMux(cfg, newSimulator(context.Background(), cfg, gw.Client(), quiet), quiet)
	if err != nil {
		t.Fatal(err)
	}
	demo := httptest.NewServer(mux)
	t.Cleanup(demo.Close)

	do := func(method, path string) int {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, demo.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-User-Id", "42")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	for _, path := range []string{"/api/v1/orders/9007199254741994/delivery", "/api/v1/stores/nearby?lat=31.2&lng=121.4&radius_m=3000&limit=50"} {
		if code := do(http.MethodGet, path); code != http.StatusOK {
			t.Errorf("GET %s: status %d, want 200", path, code)
		}
	}
	for _, tt := range []struct{ method, path string }{
		{http.MethodPost, "/api/v1/orders"},
		{http.MethodPost, "/api/v1/orders/5/pay"},
		{http.MethodGet, "/api/v1/orders/5"},
		{http.MethodGet, "/api/v1/orders/abc/delivery"},
		{http.MethodGet, "/api/v1/orders/5/delivery/extra"},
		{http.MethodGet, "/api/v1/rider/dispatch"},
		{http.MethodPost, "/api/v1/rider/location"},
		{http.MethodDelete, "/api/v1/orders/5/delivery"},
		{http.MethodPost, "/api/v1/streams/orders/5/delivery"},
		{http.MethodGet, "/api/v1/streams/orders/abc/delivery"},
		{http.MethodGet, "/api/v1/streams/orders/5"},
		{http.MethodGet, "/api/v1/streams/anything"},
	} {
		if code := do(tt.method, tt.path); code != http.StatusForbidden {
			t.Errorf("%s %s: status %d, want 403", tt.method, tt.path, code)
		}
	}
	// 推送：EventSource 带不了头，用户号在查询参数里；代理把它换成头，参数不往后传。
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, demo.URL+"/api/v1/streams/orders/77/delivery?user_id=43", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("GET the stream: status %d, want 200", resp.StatusCode)
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{
		"GET /api/v1/orders/9007199254741994/delivery user=42 host=api.oppenheimer.test",
		"GET /api/v1/stores/nearby?lat=31.2&lng=121.4&radius_m=3000&limit=50 user=42 host=api.oppenheimer.test",
		"GET /api/v1/streams/orders/77/delivery user=43 host=api.oppenheimer.test",
	}
	if !slices.Equal(got, want) {
		t.Errorf("the gateway saw %v, want %v", got, want)
	}
}

func TestLoadConfig(t *testing.T) {
	cfg, err := loadConfig([]string{"-skus", "1=1001, 2=2001", "-at", "39.9, 116.4", "-rider", "8", "-city", "2", "-speed", "8"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.skus[1] != 1001 || cfg.skus[2] != 2001 || cfg.center != (geo.Point{Lat: 39.9, Lng: 116.4}) ||
		cfg.rider != 8 || cfg.city != 2 || cfg.speed != 8 || cfg.rideM != 1000 || cfg.gateway.Host != "127.0.0.1:8080" {
		t.Errorf("config = %+v", cfg)
	}
	for _, args := range [][]string{
		{"-skus", "1"}, {"-skus", "a=b"}, {"-at", "91,0"}, {"-at", "31.2"}, {"-gateway", "not a url"}, {"-speed", "0"}, {"-rider", "0"},
	} {
		if _, err := loadConfig(args); err == nil {
			t.Errorf("loadConfig(%v) succeeded, want an error", args)
		}
	}
}
