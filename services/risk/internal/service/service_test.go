package service

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/idgen"
	"github.com/palemoky/oppenheimer/services/risk/internal/engine"
	"github.com/palemoky/oppenheimer/services/risk/internal/list"
	"github.com/palemoky/oppenheimer/services/risk/internal/window"
)

// ---- 假依赖 ----

type fakeRules struct{ cur atomic.Pointer[engine.Set] }

func (f *fakeRules) Load() *engine.Set { return f.cur.Load() }

type fakeLists struct {
	res   list.Result
	err   error
	calls atomic.Int64
}

func (f *fakeLists) Check(context.Context, time.Time, []list.Key) (list.Result, error) {
	f.calls.Add(1)
	return f.res, f.err
}

// fakeCounters 按计数器名字写值：values 里没有的名字写 0。block 为真时一直等到 ctx 结束。
type fakeCounters struct {
	mu     sync.Mutex
	values map[string]int64
	err    error
	block  bool
	calls  atomic.Int64
}

func (f *fakeCounters) Apply(ctx context.Context, _ time.Time, ops []window.Op, out []int64) error {
	f.calls.Add(1)
	if f.block {
		<-ctx.Done()
		return ctx.Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	for i, op := range ops {
		out[i] = f.values[op.Spec.Name]
	}
	return nil
}

type recorded struct {
	rec     *riskv1.DecisionRecord
	blocked bool
}

type fakeRecorder struct {
	mu   sync.Mutex
	recs []recorded
}

func (f *fakeRecorder) Record(_ context.Context, rec *riskv1.DecisionRecord, blocked bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recs = append(f.recs, recorded{rec, blocked})
}

func (f *fakeRecorder) only(t *testing.T) recorded {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.recs) != 1 {
		t.Fatalf("recorded %d decisions, want 1", len(f.recs))
	}
	return f.recs[0]
}

// ---- 规则集 ----

const rulesV1 = `{
  "counters": [
    {"name": "user.order_cnt_1m", "kind": "count", "dim": "user", "scenes": ["order_submit"], "window": "1m", "buckets": 6}
  ],
  "rules": [
    {"id": "order.blacklist", "scene": "order_submit", "expr": "list.black", "action": "reject", "reason": "BLACKLISTED", "mode": "enforce"},
    {"id": "order.burst", "scene": "order_submit", "expr": "user.order_cnt_1m > 20", "action": "reject", "reason": "ORDER_TOO_FREQUENT", "mode": "enforce"},
    {"id": "order.warm", "scene": "order_submit", "expr": "user.order_cnt_1m > 10", "action": "verify", "reason": "ORDER_FREQUENT", "mode": "enforce"}
  ]
}`

// v2 换了计数器（名字和个数都变）和规则。
const rulesV2 = `{
  "counters": [
    {"name": "user.order_cnt_10m", "kind": "count", "dim": "user", "scenes": ["order_submit"], "window": "10m", "buckets": 10},
    {"name": "device.order_cnt_1h", "kind": "count", "dim": "device", "scenes": ["order_submit"], "window": "1h", "buckets": 6}
  ],
  "rules": [
    {"id": "v2.warm", "scene": "order_submit", "expr": "user.order_cnt_10m > 5", "action": "verify", "reason": "V2_WARM", "mode": "enforce"}
  ]
}`

func compileSet(t testing.TB, version int64, content string) *engine.Set {
	t.Helper()
	src, err := engine.Parse([]byte(content))
	if err != nil {
		t.Fatal(err)
	}
	set, err := engine.Compile(version, src)
	if err != nil {
		t.Fatal(err)
	}
	return set
}

// ---- 测试装置 ----

type fixture struct {
	svc      *Service
	rules    *fakeRules
	lists    *fakeLists
	counters *fakeCounters
	rec      *fakeRecorder
	switches *degrade.Set
}

func newFixture(t testing.TB, mutate func(*Deps)) *fixture {
	t.Helper()
	ids, err := idgen.New(1)
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{
		rules:    &fakeRules{},
		lists:    &fakeLists{},
		counters: &fakeCounters{values: map[string]int64{}},
		rec:      &fakeRecorder{},
	}
	logger := slog.New(slog.DiscardHandler)
	f.switches = degrade.New("risk", logger)
	f.rules.cur.Store(compileSet(t, 1, rulesV1))
	d := Deps{
		Rules: f.rules, Lists: f.lists, Counters: f.counters, Trail: f.rec,
		IDs: ids, Switches: f.switches, Logger: logger,
	}
	if mutate != nil {
		mutate(&d)
	}
	f.svc = New(d)
	return f
}

func orderReq() *riskv1.DecideRequest {
	return &riskv1.DecideRequest{
		Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserId: 42,
		DeviceId: "dev-1", ClientIp: "1.2.3.4", AddressKey: "addr-1",
	}
}

func hitIDs(r *riskv1.DecideResponse) []string {
	var ids []string
	for _, h := range r.GetHits() {
		ids = append(ids, h.GetRuleId())
	}
	return ids
}

func TestServiceDecideValidation(t *testing.T) {
	long := func(n int) string { return string(make([]byte, n)) }
	tests := []struct {
		name   string
		mutate func(*riskv1.DecideRequest)
	}{
		{"unspecified scene", func(r *riskv1.DecideRequest) { r.Scene = riskv1.Scene_SCENE_UNSPECIFIED }},
		{"unknown scene", func(r *riskv1.DecideRequest) { r.Scene = riskv1.Scene(99) }},
		{"zero user", func(r *riskv1.DecideRequest) { r.UserId = 0 }},
		{"negative user", func(r *riskv1.DecideRequest) { r.UserId = -1 }},
		{"long device", func(r *riskv1.DecideRequest) { r.DeviceId = long(maxDeviceIDLen + 1) }},
		{"long ip", func(r *riskv1.DecideRequest) { r.ClientIp = long(maxClientIPLen + 1) }},
		{"long address", func(r *riskv1.DecideRequest) { r.AddressKey = long(maxAddressLen + 1) }},
		{"negative quantity", func(r *riskv1.DecideRequest) { r.ItemQuantity = -1 }},
		{"negative coupon count", func(r *riskv1.DecideRequest) { r.CouponCount = -1 }},
		{"negative batch", func(r *riskv1.DecideRequest) { r.BatchId = -1 }},
		{"negative order", func(r *riskv1.DecideRequest) { r.OrderId = -1 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, nil)
			req := orderReq()
			tt.mutate(req)
			resp, err := f.svc.Decide(t.Context(), req)
			if err == nil || resp != nil {
				t.Fatalf("Decide = %v, %v; want an error", resp, err)
			}
			if errx.Code(err) != codes.InvalidArgument || errx.Reason(err) != ReasonInvalidArgument {
				t.Errorf("code %v reason %q", errx.Code(err), errx.Reason(err))
			}
			if f.lists.calls.Load() != 0 || f.counters.calls.Load() != 0 {
				t.Error("a rejected request reached lists or counters")
			}
		})
	}
	t.Run("limits are inclusive", func(t *testing.T) {
		f := newFixture(t, nil)
		req := orderReq()
		req.DeviceId = string(make([]byte, maxDeviceIDLen))
		req.ClientIp = string(make([]byte, maxClientIPLen))
		req.AddressKey = string(make([]byte, maxAddressLen))
		if _, err := f.svc.Decide(t.Context(), req); err != nil {
			t.Fatalf("Decide at the limits: %v", err)
		}
	})
}

func TestServiceDecideNoRuleSet(t *testing.T) {
	f := newFixture(t, nil)
	f.rules.cur.Store(nil)
	_, err := f.svc.Decide(t.Context(), orderReq())
	if err == nil {
		t.Fatal("want an error")
	}
	if errx.Code(err) != codes.FailedPrecondition || errx.Reason(err) != ReasonUnavailable {
		t.Errorf("code %v, reason %q", errx.Code(err), errx.Reason(err))
	}
	if !errx.IsDegraded(err) {
		t.Error("the no-rule-set error is not a degraded error: callers would count it as a failure of risk")
	}
	if f.rec.recs != nil {
		t.Error("an unavailable answer was recorded")
	}
}

func TestServiceDecideThresholds(t *testing.T) {
	tests := []struct {
		name       string
		count      int64
		wantDec    riskv1.Decision
		wantReason string
		wantHits   []string
	}{
		{"pass", 3, riskv1.Decision_DECISION_PASS, "", nil},
		{"at threshold passes", 10, riskv1.Decision_DECISION_PASS, "", nil},
		{"verify", 15, riskv1.Decision_DECISION_VERIFY, "ORDER_FREQUENT", []string{"order.warm"}},
		{"reject wins over verify", 25, riskv1.Decision_DECISION_REJECT, "ORDER_TOO_FREQUENT", []string{"order.burst", "order.warm"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, nil)
			f.counters.values["user.order_cnt_1m"] = tt.count
			resp, err := f.svc.Decide(t.Context(), orderReq())
			if err != nil {
				t.Fatal(err)
			}
			if resp.GetDecision() != tt.wantDec || resp.GetReason() != tt.wantReason {
				t.Errorf("decision %v reason %q", resp.GetDecision(), resp.GetReason())
			}
			if resp.GetRuleSetVersion() != 1 || resp.GetDecisionId() <= 0 || resp.GetDegraded() {
				t.Errorf("version %d id %d degraded %v", resp.GetRuleSetVersion(), resp.GetDecisionId(), resp.GetDegraded())
			}
			got := hitIDs(resp)
			slices.Sort(got)
			if !slices.Equal(got, tt.wantHits) {
				t.Errorf("hits %v, want %v", got, tt.wantHits)
			}
		})
	}
}

func TestServiceDecideWhitelist(t *testing.T) {
	f := newFixture(t, nil)
	f.lists.res = list.Result{White: true}
	// 即使同时命中黑名单和高频，白名单也直接放行。
	f.lists.res.Black = true
	f.counters.values["user.order_cnt_1m"] = 100
	resp, err := f.svc.Decide(t.Context(), orderReq())
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetDecision() != riskv1.Decision_DECISION_PASS || resp.GetDegraded() {
		t.Errorf("decision %v degraded %v", resp.GetDecision(), resp.GetDegraded())
	}
	if got := hitIDs(resp); !slices.Equal(got, []string{WhitelistRuleID}) {
		t.Errorf("hits %v", got)
	}
	if f.counters.calls.Load() != 0 {
		t.Error("counters were called for a whitelisted user")
	}
	if r := f.rec.only(t); r.blocked {
		t.Error("a whitelist pass was recorded as blocked")
	}
}

func TestServiceDecideBlacklist(t *testing.T) {
	f := newFixture(t, nil)
	f.lists.res = list.Result{Black: true}
	resp, err := f.svc.Decide(t.Context(), orderReq())
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetDecision() != riskv1.Decision_DECISION_REJECT || resp.GetReason() != "BLACKLISTED" {
		t.Errorf("decision %v reason %q", resp.GetDecision(), resp.GetReason())
	}
	if resp.GetDegraded() {
		t.Error("degraded without a reason")
	}
}

func TestServiceDecideListsDegraded(t *testing.T) {
	t.Run("not ready", func(t *testing.T) {
		f := newFixture(t, nil)
		f.lists.err = list.ErrNotReady
		// 名单没加载好时，读 list.black 的规则跳过；计数的规则照常。
		f.counters.values["user.order_cnt_1m"] = 25
		resp, err := f.svc.Decide(t.Context(), orderReq())
		if err != nil {
			t.Fatal(err)
		}
		if !resp.GetDegraded() {
			t.Error("not degraded")
		}
		if resp.GetDecision() != riskv1.Decision_DECISION_REJECT || resp.GetReason() != "ORDER_TOO_FREQUENT" {
			t.Errorf("counter rule did not work: %v %q", resp.GetDecision(), resp.GetReason())
		}
		r := f.rec.only(t)
		if !slices.Contains(r.rec.GetSkippedRuleIds(), "order.blacklist") {
			t.Errorf("skipped %v", r.rec.GetSkippedRuleIds())
		}
	})
	t.Run("not ready and low count passes degraded", func(t *testing.T) {
		f := newFixture(t, nil)
		f.lists.err = list.ErrNotReady
		resp, err := f.svc.Decide(t.Context(), orderReq())
		if err != nil {
			t.Fatal(err)
		}
		if resp.GetDecision() != riskv1.Decision_DECISION_PASS || !resp.GetDegraded() {
			t.Errorf("decision %v degraded %v", resp.GetDecision(), resp.GetDegraded())
		}
	})
	t.Run("other list error", func(t *testing.T) {
		f := newFixture(t, nil)
		f.lists.err = errors.New("boom")
		resp, err := f.svc.Decide(t.Context(), orderReq())
		if err != nil || !resp.GetDegraded() {
			t.Fatalf("resp %v err %v", resp, err)
		}
	})
	t.Run("unconfirmed", func(t *testing.T) {
		f := newFixture(t, nil)
		f.lists.res = list.Result{Unconfirmed: true}
		resp, err := f.svc.Decide(t.Context(), orderReq())
		if err != nil {
			t.Fatal(err)
		}
		if !resp.GetDegraded() || resp.GetDecision() != riskv1.Decision_DECISION_PASS {
			t.Errorf("decision %v degraded %v", resp.GetDecision(), resp.GetDegraded())
		}
	})
}

func TestServiceDecideCountersDown(t *testing.T) {
	t.Run("error", func(t *testing.T) {
		f := newFixture(t, nil)
		f.counters.err = errors.New("redis down")
		resp, err := f.svc.Decide(t.Context(), orderReq())
		if err != nil {
			t.Fatal(err)
		}
		if !resp.GetDegraded() || resp.GetDecision() != riskv1.Decision_DECISION_PASS {
			t.Errorf("decision %v degraded %v", resp.GetDecision(), resp.GetDegraded())
		}
		skipped := f.rec.only(t).rec.GetSkippedRuleIds()
		slices.Sort(skipped)
		if !slices.Equal(skipped, []string{"order.burst", "order.warm"}) {
			t.Errorf("skipped %v", skipped)
		}
	})
	t.Run("blacklist still rejects", func(t *testing.T) {
		f := newFixture(t, nil)
		f.counters.err = errors.New("redis down")
		f.lists.res = list.Result{Black: true}
		resp, err := f.svc.Decide(t.Context(), orderReq())
		if err != nil {
			t.Fatal(err)
		}
		if resp.GetDecision() != riskv1.Decision_DECISION_REJECT || !resp.GetDegraded() {
			t.Errorf("decision %v degraded %v", resp.GetDecision(), resp.GetDegraded())
		}
	})
	t.Run("breaker opens after 5 failures", func(t *testing.T) {
		f := newFixture(t, nil)
		f.counters.err = errors.New("redis down")
		for range 5 {
			if _, err := f.svc.Decide(t.Context(), orderReq()); err != nil {
				t.Fatal(err)
			}
		}
		if n := f.counters.calls.Load(); n != 5 {
			t.Fatalf("calls before open = %d", n)
		}
		for range 3 {
			resp, err := f.svc.Decide(t.Context(), orderReq())
			if err != nil || !resp.GetDegraded() {
				t.Fatalf("resp %v err %v", resp, err)
			}
		}
		if n := f.counters.calls.Load(); n != 5 {
			t.Errorf("counters called %d times, breaker did not stop calls", n)
		}
	})
	t.Run("slow counters are cut off by the timeout", func(t *testing.T) {
		const timeout = 40 * time.Millisecond
		f := newFixture(t, func(d *Deps) { d.CounterTimeout = timeout })
		f.counters.block = true
		start := time.Now()
		resp, err := f.svc.Decide(t.Context(), orderReq())
		if err != nil {
			t.Fatal(err)
		}
		if took := time.Since(start); took < timeout || took > 2*time.Second {
			t.Errorf("Decide took %v, want about %v", took, timeout)
		}
		if !resp.GetDegraded() {
			t.Error("not degraded")
		}
	})
	t.Run("caller cancel does not count against the breaker", func(t *testing.T) {
		f := newFixture(t, nil)
		f.counters.block = true
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		for range 8 {
			if _, err := f.svc.Decide(ctx, orderReq()); err != nil {
				t.Fatal(err)
			}
		}
		if n := f.counters.calls.Load(); n != 8 {
			t.Errorf("calls = %d, want 8: caller cancellation must not open the breaker", n)
		}
	})
}

func TestServiceDecideCountersSwitchOff(t *testing.T) {
	f := newFixture(t, nil)
	if err := f.switches.SetMode(SwitchCounters, degrade.ModeOff); err != nil {
		t.Fatal(err)
	}
	f.counters.values["user.order_cnt_1m"] = 100
	resp, err := f.svc.Decide(t.Context(), orderReq())
	if err != nil {
		t.Fatal(err)
	}
	if f.counters.calls.Load() != 0 {
		t.Error("counters were called with the switch off")
	}
	if !resp.GetDegraded() || resp.GetDecision() != riskv1.Decision_DECISION_PASS {
		t.Errorf("decision %v degraded %v", resp.GetDecision(), resp.GetDegraded())
	}
	// 打开后恢复。
	if err := f.switches.SetMode(SwitchCounters, degrade.ModeAuto); err != nil {
		t.Fatal(err)
	}
	resp, err = f.svc.Decide(t.Context(), orderReq())
	if err != nil || resp.GetDecision() != riskv1.Decision_DECISION_REJECT || resp.GetDegraded() {
		t.Errorf("after switching on: %v, %v", resp, err)
	}
}

func TestServiceDecideRecord(t *testing.T) {
	tests := []struct {
		name        string
		count       int64
		wantBlocked bool
	}{
		{"pass", 1, false},
		{"verify", 15, true},
		{"reject", 25, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			f := newFixture(t, func(d *Deps) { d.Now = func() time.Time { return now } })
			f.counters.values["user.order_cnt_1m"] = tt.count
			req := orderReq()
			resp, err := f.svc.Decide(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			r := f.rec.only(t)
			if r.blocked != tt.wantBlocked {
				t.Errorf("blocked = %v", r.blocked)
			}
			rec := r.rec
			if rec.GetDecisionId() != resp.GetDecisionId() || rec.GetDecision() != resp.GetDecision() ||
				rec.GetReason() != resp.GetReason() || rec.GetRuleSetVersion() != 1 {
				t.Errorf("record %v does not match response %v", rec, resp)
			}
			if rec.GetRequest().GetUserId() != 42 || rec.GetRequest().GetDeviceId() != "dev-1" {
				t.Errorf("request %v", rec.GetRequest())
			}
			if !rec.GetDecideTime().AsTime().Equal(now) {
				t.Errorf("decide_time %v", rec.GetDecideTime().AsTime())
			}
			if rec.GetElapsedMicros() < 0 {
				t.Errorf("elapsed %d", rec.GetElapsedMicros())
			}
			feats := map[string]int64{}
			for _, ft := range rec.GetFeatures() {
				if _, ok := ft.GetValue().(*riskv1.Feature_IntValue); ok {
					feats[ft.GetName()] = ft.GetIntValue()
				}
			}
			if v, ok := feats["user.order_cnt_1m"]; !ok || v != tt.count {
				t.Errorf("counter feature = %d, %v; features %v", v, ok, feats)
			}
			if feats["req.user_id"] != 42 {
				t.Errorf("req.user_id = %d", feats["req.user_id"])
			}
			if len(rec.GetSkippedRuleIds()) != 0 {
				t.Errorf("skipped %v", rec.GetSkippedRuleIds())
			}
		})
	}
	t.Run("skipped and degraded", func(t *testing.T) {
		f := newFixture(t, nil)
		f.counters.err = errors.New("down")
		if _, err := f.svc.Decide(t.Context(), orderReq()); err != nil {
			t.Fatal(err)
		}
		rec := f.rec.only(t).rec
		if !rec.GetDegraded() || len(rec.GetSkippedRuleIds()) != 2 {
			t.Errorf("degraded %v skipped %v", rec.GetDegraded(), rec.GetSkippedRuleIds())
		}
		for _, ft := range rec.GetFeatures() {
			if ft.GetName() == "user.order_cnt_1m" {
				t.Error("an unavailable counter appears in the snapshot")
			}
		}
	})
	t.Run("record is not corrupted by later decisions", func(t *testing.T) {
		// 留痕里的 hits 和 skipped 不能引用被复用的工作区内存。
		f := newFixture(t, nil)
		f.counters.values["user.order_cnt_1m"] = 25
		if _, err := f.svc.Decide(t.Context(), orderReq()); err != nil {
			t.Fatal(err)
		}
		f.counters.values["user.order_cnt_1m"] = 1
		for range 5 {
			if _, err := f.svc.Decide(t.Context(), orderReq()); err != nil {
				t.Fatal(err)
			}
		}
		first := f.rec.recs[0].rec
		if len(first.GetHits()) != 2 || first.GetHits()[0].GetRuleId() == "" {
			t.Errorf("first record hits changed: %v", first.GetHits())
		}
	})
	t.Run("nil trail", func(t *testing.T) {
		f := newFixture(t, func(d *Deps) { d.Trail = nil })
		if _, err := f.svc.Decide(t.Context(), orderReq()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestServiceDecideRuleSetSwitch(t *testing.T) {
	f := newFixture(t, nil)
	f.counters.values["user.order_cnt_1m"] = 25
	f.counters.values["user.order_cnt_10m"] = 7
	resp, err := f.svc.Decide(t.Context(), orderReq())
	if err != nil || resp.GetDecision() != riskv1.Decision_DECISION_REJECT || resp.GetRuleSetVersion() != 1 {
		t.Fatalf("v1: %v, %v", resp, err)
	}
	f.rules.cur.Store(compileSet(t, 2, rulesV2))
	for range 3 { // 多做几次，池里可能还有 v1 的工作区。
		resp, err = f.svc.Decide(t.Context(), orderReq())
		if err != nil {
			t.Fatal(err)
		}
		if resp.GetRuleSetVersion() != 2 || resp.GetDecision() != riskv1.Decision_DECISION_VERIFY || resp.GetReason() != "V2_WARM" {
			t.Fatalf("v2: %v", resp)
		}
	}
	rec := f.rec.recs[len(f.rec.recs)-1].rec
	var has10m bool
	for _, ft := range rec.GetFeatures() {
		has10m = has10m || ft.GetName() == "user.order_cnt_10m"
		if ft.GetName() == "user.order_cnt_1m" {
			t.Error("v1 counter leaked into a v2 snapshot")
		}
	}
	if !has10m {
		t.Error("v2 counter missing from the snapshot")
	}
}

func TestServiceDecideConcurrentRuleSetSwap(t *testing.T) {
	f := newFixture(t, nil)
	f.counters.values["user.order_cnt_1m"] = 25
	f.counters.values["user.order_cnt_10m"] = 7
	sets := [2]*engine.Set{compileSet(t, 1, rulesV1), compileSet(t, 2, rulesV2)}
	f.rules.cur.Store(sets[0])

	ctx, cancel := context.WithCancel(t.Context())
	var swapper sync.WaitGroup
	swapper.Go(func() {
		for i := 0; ctx.Err() == nil; i++ {
			f.rules.cur.Store(sets[i%2])
			time.Sleep(50 * time.Microsecond)
		}
	})

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 300 {
				req := orderReq()
				req.UserId = int64(g*1000 + i + 1)
				resp, err := f.svc.Decide(t.Context(), req)
				if err != nil {
					t.Errorf("Decide: %v", err)
					return
				}
				// 结果必须和它报的版本一致，不能一半用 v1 一半用 v2。
				want := riskv1.Decision_DECISION_REJECT
				if resp.GetRuleSetVersion() == 2 {
					want = riskv1.Decision_DECISION_VERIFY
				}
				if resp.GetDecision() != want {
					t.Errorf("version %d decision %v", resp.GetRuleSetVersion(), resp.GetDecision())
					return
				}
			}
		})
	}
	wg.Wait()
	cancel()
	swapper.Wait()
}
