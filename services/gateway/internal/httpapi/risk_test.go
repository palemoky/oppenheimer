package httpapi_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	paymentv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/payment/v1"
	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/grpcx"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi"
)

// fakeRisk 记录调用次数和最后一次请求。decide 为 nil 时一律通过。
type fakeRisk struct {
	riskv1.RiskServiceClient
	decide func(*riskv1.DecideRequest) (*riskv1.DecideResponse, error)
	last   *riskv1.DecideRequest
	calls  int
}

func (f *fakeRisk) Decide(_ context.Context, in *riskv1.DecideRequest, _ ...grpc.CallOption) (*riskv1.DecideResponse, error) {
	f.calls++
	f.last = in
	if f.decide == nil {
		return &riskv1.DecideResponse{Decision: riskv1.Decision_DECISION_PASS}, nil
	}
	return f.decide(in)
}

// riskEnv 是接了风控、券、订单、支付的 gateway，记录各下游被调用的次数。
type riskEnv struct {
	h       http.Handler
	risk    *fakeRisk
	order   *fakeOrder
	payment *fakePayment
	coupon  *fakeCoupon
	set     *degrade.Set
	// downstream 是三个下游被调用次数的总和。
	downstream func() int
	payCalls   int
	claimCalls int
}

func newRiskEnv(t *testing.T, withRisk bool, cfg httpapi.Config) *riskEnv {
	t.Helper()
	e := &riskEnv{risk: &fakeRisk{}, order: &fakeOrder{}, payment: &fakePayment{}, coupon: &fakeCoupon{}}
	e.order.create = func(*orderv1.SubmitOrderRequest) (*orderv1.SubmitOrderResponse, error) {
		return &orderv1.SubmitOrderResponse{Order: sampleOrder()}, nil
	}
	e.order.get = func(*orderv1.GetOrderRequest) (*orderv1.GetOrderResponse, error) {
		return &orderv1.GetOrderResponse{Order: sampleOrder()}, nil
	}
	e.payment.create = func(*paymentv1.CreatePaymentRequest) (*paymentv1.CreatePaymentResponse, error) {
		e.payCalls++
		return &paymentv1.CreatePaymentResponse{Payment: &paymentv1.Payment{PaymentId: 1, OrderId: 5, UserId: 7}}, nil
	}
	threshold, _ := sampleCoupons()
	e.coupon.claim = func(*couponv1.ClaimRequest) (*couponv1.ClaimResponse, error) {
		e.claimCalls++
		return &couponv1.ClaimResponse{Coupon: threshold}, nil
	}
	deps := httpapi.Deps{Order: e.order, Payment: e.payment, Coupon: e.coupon}
	if withRisk {
		deps.Risk = e.risk
	}
	if cfg.CallTimeout == 0 {
		cfg.CallTimeout = time.Second
	}
	cfg.Logger = slog.New(slog.DiscardHandler)
	e.set = cfg.Degrade
	e.h = httpapi.New(deps, cfg)
	e.downstream = func() int { return e.order.calls + e.payCalls + e.claimCalls }
	return e
}

// 三个接入点：场景、请求、通过时下游应该被调用的次数计数器。
type riskRoute struct {
	name   string
	scene  riskv1.Scene
	path   string
	body   string
	hdr    []string
	called func(*riskEnv) int
}

const orderBody = `{"items":[{"sku_id":"42","quantity":2},{"sku_id":"43","quantity":3}]}`

func riskRoutes() []riskRoute {
	return []riskRoute{
		{"order", riskv1.Scene_SCENE_ORDER_SUBMIT, "/api/v1/orders", orderBody, []string{"Idempotency-Key", "k"}, func(e *riskEnv) int { return e.order.calls }},
		{"coupon", riskv1.Scene_SCENE_COUPON_CLAIM, "/api/v1/coupon-batches/11/claim", "", []string{"Idempotency-Key", "k"}, func(e *riskEnv) int { return e.claimCalls }},
		{"pay", riskv1.Scene_SCENE_PAY, "/api/v1/orders/5/pay", "", nil, func(e *riskEnv) int { return e.payCalls }},
	}
}

func (e *riskEnv) send(t *testing.T, rt riskRoute, extra ...string) result {
	t.Helper()
	return do(t, e.h, "POST", rt.path, "7", rt.body, append(append([]string(nil), rt.hdr...), extra...)...)
}

func errDetail(t *testing.T, r result) map[string]any {
	t.Helper()
	m, ok := r.body["error"].(map[string]any)
	if !ok {
		t.Fatalf("no error object in %s", r.raw)
	}
	return m
}

func TestRiskNilKeepsBehaviour(t *testing.T) {
	e := newRiskEnv(t, false, httpapi.Config{})
	for _, rt := range riskRoutes() {
		t.Run(rt.name, func(t *testing.T) {
			r := e.send(t, rt)
			if r.status/100 != 2 || rt.called(e) != 1 {
				t.Errorf("status = %d, downstream calls = %d, body %s", r.status, rt.called(e), r.raw)
			}
		})
	}
	if e.risk.calls != 0 {
		t.Errorf("risk called %d times without Deps.Risk", e.risk.calls)
	}
}

func TestRiskPassSendsRequest(t *testing.T) {
	for _, rt := range riskRoutes() {
		t.Run(rt.name, func(t *testing.T) {
			e := newRiskEnv(t, true, httpapi.Config{})
			r := e.send(t, rt, "X-Device-Id", "dev-1")
			if r.status/100 != 2 || rt.called(e) != 1 || e.risk.calls != 1 {
				t.Fatalf("status = %d, downstream calls = %d, risk calls = %d, body %s", r.status, rt.called(e), e.risk.calls, r.raw)
			}
			in := e.risk.last
			if in.GetScene() != rt.scene || in.GetUserId() != 7 || in.GetDeviceId() != "dev-1" {
				t.Errorf("unexpected risk request: %v", in)
			}
			switch rt.scene {
			case riskv1.Scene_SCENE_ORDER_SUBMIT:
				if in.GetItemQuantity() != 5 || in.GetCouponCount() != 0 || in.GetAddressKey() != "" {
					t.Errorf("order fields: %v", in)
				}
			case riskv1.Scene_SCENE_COUPON_CLAIM:
				if in.GetBatchId() != 11 {
					t.Errorf("batch_id: %v", in)
				}
			case riskv1.Scene_SCENE_PAY:
				if in.GetOrderId() != 5 {
					t.Errorf("order_id: %v", in)
				}
			case riskv1.Scene_SCENE_UNSPECIFIED:
				t.Fatal("unexpected scene")
			}
		})
	}
}

func TestRiskOrderFields(t *testing.T) {
	for _, tc := range []struct {
		name, body                string
		wantAddr                  string
		wantQuantity, wantCoupons int64
	}{
		{"delivery rounds to 4 decimals", `{"items":[{"sku_id":"42","quantity":4}],"delivery":{"store_id":"5","destination":{"lat":31.23456789,"lng":121.4737001}}}`, "31.2346,121.4737", 4, 0},
		{"no delivery", orderBody, "", 5, 0},
		{"one coupon", `{"items":[{"sku_id":"42","quantity":1}],"user_coupon_id":"8"}`, "", 1, 1},
		{"two coupons", `{"items":[{"sku_id":"42","quantity":1}],"user_coupon_ids":["8","9"]}`, "", 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newRiskEnv(t, true, httpapi.Config{})
			r := do(t, e.h, "POST", "/api/v1/orders", "7", tc.body, "Idempotency-Key", "k")
			if r.status != http.StatusAccepted {
				t.Fatalf("status = %d, body %s", r.status, r.raw)
			}
			in := e.risk.last
			if in.GetAddressKey() != tc.wantAddr || in.GetItemQuantity() != tc.wantQuantity || int64(in.GetCouponCount()) != tc.wantCoupons {
				t.Errorf("risk request = %v", in)
			}
		})
	}
}

func TestRiskDeviceID(t *testing.T) {
	for _, tc := range []struct {
		name string
		hdr  []string
		want string
	}{
		{"absent", nil, ""},
		{"normal", []string{"X-Device-Id", "abc"}, "abc"},
		{"128 bytes", []string{"X-Device-Id", strings.Repeat("d", 128)}, strings.Repeat("d", 128)},
		// 太长的当成没带，请求照常处理。
		{"129 bytes", []string{"X-Device-Id", strings.Repeat("d", 129)}, ""},
	} {
		for _, rt := range riskRoutes() {
			t.Run(tc.name+"/"+rt.name, func(t *testing.T) {
				e := newRiskEnv(t, true, httpapi.Config{})
				r := e.send(t, rt, tc.hdr...)
				if r.status/100 != 2 || rt.called(e) != 1 {
					t.Fatalf("status = %d, downstream calls = %d, body %s", r.status, rt.called(e), r.raw)
				}
				if got := e.risk.last.GetDeviceId(); got != tc.want {
					t.Errorf("device_id = %q, want %q", got, tc.want)
				}
			})
		}
	}
}

func TestRiskClientIP(t *testing.T) {
	trusted, err := httpapi.ParseTrustedProxies("10.0.0.0/8")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, remote string
		hdr          []string
		trusted      bool
		want         string
	}{
		{"ipv4", "203.0.113.9:1234", nil, false, "203.0.113.9"},
		{"xff ignored from untrusted peer", "203.0.113.9:1234", []string{"X-Forwarded-For", "1.1.1.1"}, true, "203.0.113.9"},
		{"xff without trusted config", "10.0.0.1:1", []string{"X-Forwarded-For", "198.51.100.1"}, false, "10.0.0.1"},
		{"xff from trusted proxy", "10.0.0.1:1", []string{"X-Forwarded-For", "198.51.100.1"}, true, "198.51.100.1"},
		{"ipv6 is the /64 prefix", "[2001:db8:1:2:aaaa:bbbb:cccc:dddd]:1234", nil, false, "2001:db8:1:2::/64"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := httpapi.Config{}
			if tc.trusted {
				cfg.RateLimit = &httpapi.RateLimit{TrustedProxies: trusted}
			}
			e := newRiskEnv(t, true, cfg)
			req := httptest.NewRequestWithContext(t.Context(), "POST", "/api/v1/orders/5/pay", nil)
			req.RemoteAddr = tc.remote
			req.Header.Set("X-User-Id", "7")
			for i := 0; i+1 < len(tc.hdr); i += 2 {
				req.Header.Add(tc.hdr[i], tc.hdr[i+1])
			}
			rec := httptest.NewRecorder()
			e.h.ServeHTTP(rec, req)
			if rec.Code/100 != 2 || e.risk.calls != 1 {
				t.Fatalf("status = %d, risk calls = %d, body %s", rec.Code, e.risk.calls, rec.Body.String())
			}
			if got := e.risk.last.GetClientIp(); got != tc.want {
				t.Errorf("client_ip = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRiskBlocked(t *testing.T) {
	for _, tc := range []struct {
		name     string
		decision riskv1.Decision
		code     string
	}{
		{"reject", riskv1.Decision_DECISION_REJECT, "RISK_REJECTED"},
		{"verify", riskv1.Decision_DECISION_VERIFY, "RISK_VERIFY_REQUIRED"},
	} {
		for _, rt := range riskRoutes() {
			t.Run(tc.name+"/"+rt.name, func(t *testing.T) {
				e := newRiskEnv(t, true, httpapi.Config{})
				const decisionID = 9007199254741994
				e.risk.decide = func(*riskv1.DecideRequest) (*riskv1.DecideResponse, error) {
					return &riskv1.DecideResponse{
						Decision: tc.decision, Reason: "SECRET_REASON_CODE", DecisionId: decisionID, RuleSetVersion: 77,
						Hits: []*riskv1.RuleHit{{RuleId: "secret_rule_id", Action: tc.decision, Reason: "SECRET_REASON_CODE"}},
					}, nil
				}
				r := e.send(t, rt)
				if r.status != http.StatusForbidden || errCode(t, r) != tc.code {
					t.Fatalf("status = %d, body %s", r.status, r.raw)
				}
				if got := errDetail(t, r)["decision_id"]; got != strconv.Itoa(decisionID) {
					t.Errorf("decision_id = %v, want %d as a string", got, decisionID)
				}
				if rt.called(e) != 0 {
					t.Errorf("downstream called %d times for a blocked request", rt.called(e))
				}
				for _, leak := range []string{"SECRET_REASON_CODE", "secret_rule_id"} {
					if strings.Contains(r.raw, leak) {
						t.Errorf("response leaks %q: %s", leak, r.raw)
					}
				}
			})
		}
	}
}

func riskErrors() map[string]error {
	return map[string]error{
		"unavailable":       status.Error(codes.Unavailable, "no healthy upstream"),
		"deadline exceeded": status.Error(codes.DeadlineExceeded, "slow"),
		"degraded":          errx.Degraded("RISK_UNAVAILABLE", "no rule set"),
	}
}

func TestRiskErrorDefaultPolicy(t *testing.T) {
	for name, riskErr := range riskErrors() {
		for _, rt := range riskRoutes() {
			t.Run(name+"/"+rt.name, func(t *testing.T) {
				e := newRiskEnv(t, true, httpapi.Config{})
				e.risk.decide = func(*riskv1.DecideRequest) (*riskv1.DecideResponse, error) { return nil, riskErr }
				r := e.send(t, rt)
				if rt.scene == riskv1.Scene_SCENE_COUPON_CLAIM {
					if r.status != http.StatusServiceUnavailable || errCode(t, r) != "RISK_UNAVAILABLE" ||
						r.header.Get("Retry-After") == "" || rt.called(e) != 0 {
						t.Errorf("status = %d, Retry-After = %q, downstream calls = %d, body %s",
							r.status, r.header.Get("Retry-After"), rt.called(e), r.raw)
					}
					return
				}
				if r.status/100 != 2 || rt.called(e) != 1 {
					t.Errorf("status = %d, downstream calls = %d, body %s", r.status, rt.called(e), r.raw)
				}
			})
		}
	}
}

func TestRiskErrorOverriddenPolicy(t *testing.T) {
	policy, err := httpapi.ParseRiskFailPolicy("order_submit:closed,coupon_claim:open,pay:closed")
	if err != nil {
		t.Fatal(err)
	}
	for name, riskErr := range riskErrors() {
		for _, rt := range riskRoutes() {
			t.Run(name+"/"+rt.name, func(t *testing.T) {
				e := newRiskEnv(t, true, httpapi.Config{RiskFailPolicy: &policy})
				e.risk.decide = func(*riskv1.DecideRequest) (*riskv1.DecideResponse, error) { return nil, riskErr }
				r := e.send(t, rt)
				if rt.scene == riskv1.Scene_SCENE_COUPON_CLAIM {
					if r.status/100 != 2 || rt.called(e) != 1 {
						t.Errorf("status = %d, downstream calls = %d, body %s", r.status, rt.called(e), r.raw)
					}
					return
				}
				if r.status != http.StatusServiceUnavailable || errCode(t, r) != "RISK_UNAVAILABLE" ||
					r.header.Get("Retry-After") == "" || rt.called(e) != 0 {
					t.Errorf("status = %d, downstream calls = %d, body %s", r.status, rt.called(e), r.raw)
				}
			})
		}
	}
}

func TestRiskSwitchOff(t *testing.T) {
	for _, rt := range riskRoutes() {
		t.Run(rt.name, func(t *testing.T) {
			set := degrade.New("gateway", slog.New(slog.DiscardHandler))
			e := newRiskEnv(t, true, httpapi.Config{Degrade: set})
			// 关掉之后风控不被调用，连默认拒绝的领券也放行。
			e.risk.decide = func(*riskv1.DecideRequest) (*riskv1.DecideResponse, error) {
				return nil, status.Error(codes.Unavailable, "down")
			}
			if err := set.SetMode(httpapi.SwitchRisk, degrade.ModeOff); err != nil {
				t.Fatal(err)
			}
			r := e.send(t, rt)
			if r.status/100 != 2 || rt.called(e) != 1 || e.risk.calls != 0 {
				t.Errorf("switch off: status = %d, downstream calls = %d, risk calls = %d, body %s", r.status, rt.called(e), e.risk.calls, r.raw)
			}
			// 开回去之后又问风控。
			if err := set.SetMode(httpapi.SwitchRisk, degrade.ModeAuto); err != nil {
				t.Fatal(err)
			}
			e.send(t, rt)
			if e.risk.calls != 1 {
				t.Errorf("switch back on: risk calls = %d, want 1", e.risk.calls)
			}
		})
	}
}

// 参数校验在风控之前：不合法的请求不消耗风控的计数。
func TestRiskAfterValidation(t *testing.T) {
	e := newRiskEnv(t, true, httpapi.Config{})
	for _, tc := range []struct {
		name, path, body string
		hdr              []string
	}{
		{"empty items", "/api/v1/orders", `{"items":[]}`, []string{"Idempotency-Key", "k"}},
		{"no idempotency key on order", "/api/v1/orders", orderBody, nil},
		{"no idempotency key on claim", "/api/v1/coupon-batches/11/claim", "", nil},
		{"bad batch", "/api/v1/coupon-batches/abc/claim", "", []string{"Idempotency-Key", "k"}},
		{"bad order id on pay", "/api/v1/orders/abc/pay", "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := do(t, e.h, "POST", tc.path, "7", tc.body, tc.hdr...)
			if r.status != http.StatusBadRequest {
				t.Errorf("status = %d, body %s", r.status, r.raw)
			}
		})
	}
	if e.risk.calls != 0 || e.downstream() != 0 {
		t.Errorf("risk calls = %d, downstream calls = %d, want none", e.risk.calls, e.downstream())
	}
}

// 客户端断开时风控报错：499，不走预案（预案放行的场景也不调下游）。
func TestRiskClientClosed(t *testing.T) {
	for _, rt := range riskRoutes() {
		t.Run(rt.name, func(t *testing.T) {
			e := newRiskEnv(t, true, httpapi.Config{})
			e.risk.decide = func(*riskv1.DecideRequest) (*riskv1.DecideResponse, error) {
				return nil, status.Error(codes.Canceled, "context canceled")
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			req := httptest.NewRequestWithContext(ctx, "POST", rt.path, strings.NewReader(rt.body))
			req.Header.Set("X-User-Id", "7")
			for i := 0; i+1 < len(rt.hdr); i += 2 {
				req.Header.Set(rt.hdr[i], rt.hdr[i+1])
			}
			rec := httptest.NewRecorder()
			e.h.ServeHTTP(rec, req)
			if rec.Code != 499 || rt.called(e) != 0 {
				t.Errorf("status = %d, downstream calls = %d, body %s", rec.Code, rt.called(e), rec.Body.String())
			}
		})
	}
}

func TestRiskHopTimeouts(t *testing.T) {
	if httpapi.RiskHopTimeout != httpapi.RiskHopBudget+grpcx.SidecarMargin {
		t.Errorf("RiskHopTimeout %v != RiskHopBudget %v + SidecarMargin %v", httpapi.RiskHopTimeout, httpapi.RiskHopBudget, grpcx.SidecarMargin)
	}
	if httpapi.RiskHopBudget >= httpapi.DownstreamHopBudget {
		t.Errorf("RiskHopBudget %v must be below DownstreamHopBudget %v", httpapi.RiskHopBudget, httpapi.DownstreamHopBudget)
	}
}
