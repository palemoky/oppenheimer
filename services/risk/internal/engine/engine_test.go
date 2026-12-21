package engine

import (
	"fmt"
	"strings"
	"testing"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/services/risk/internal/window"
)

const (
	sOrder  = "order_submit"
	sCoupon = "coupon_claim"
	sPay    = "pay"
)

// baseCounters 覆盖四个维度、两种 kind、多个场景。
func baseCounters() []CounterSource {
	return []CounterSource{
		{Name: "user.cnt", Kind: "count", Dim: "user", Scenes: []string{sOrder}, Window: "1m", Buckets: 6},
		{Name: "dev.users", Kind: "distinct", Dim: "device", Member: "user", Scenes: []string{sCoupon}, Window: "10m", Buckets: 10},
		{Name: "ip.cnt", Kind: "count", Dim: "ip", Scenes: []string{sOrder, sCoupon}, Window: "1m", Buckets: 6},
		{Name: "addr.devs", Kind: "distinct", Dim: "address", Member: "device", Scenes: []string{sPay}, Window: "1h", Buckets: 12},
		{Name: "dev.orders", Kind: "count", Dim: "device", Scenes: []string{sOrder}, Window: "1m", Buckets: 6},
	}
}

func rl(id, scene, e, action, reason string) RuleSource {
	return RuleSource{ID: id, Scene: scene, Expr: e, Action: action, Reason: reason, Mode: "enforce"}
}

func mustCompile(t testing.TB, counters []CounterSource, rules ...RuleSource) *Set {
	t.Helper()
	s, err := Compile(1, SetSource{Counters: counters, Rules: rules})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	return s
}

// ---------- Parse ----------

func TestEngineParse(t *testing.T) {
	valid := `{"counters":[{"name":"c","kind":"count","dim":"user","scenes":["pay"],"window":"1m","buckets":6}],
	"rules":[{"id":"r1","scene":"pay","expr":"c > 1","action":"reject","reason":"X","mode":"enforce","rollout":50}]}`
	big := `{"rules":[],"counters":[]}` + strings.Repeat(" ", MaxSourceBytes)
	tests := []struct {
		name    string
		in      string
		wantErr string
	}{
		{"valid", valid, ""},
		{"unknown field: 拼错的 rollout 不能被悄悄忽略", strings.Replace(valid, `"rollout"`, `"rolout"`, 1), "parse"},
		{"unknown top-level field", `{"rules":[],"counters":[],"extra":1}`, "parse"},
		{"oversize", big, "limit"},
		{"malformed", `{"rules":[`, "parse"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src, err := Parse([]byte(tt.in))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(src.Counters) != 1 || len(src.Rules) != 1 || *src.Rules[0].Rollout != 50 {
				t.Fatalf("unexpected parse result: %+v", src)
			}
			if _, err := Compile(1, src); err != nil {
				t.Fatalf("Compile: %v", err)
			}
		})
	}
}

// ---------- Compile ----------

func TestEngineCompileValidation(t *testing.T) {
	good := func() SetSource {
		return SetSource{
			Counters: []CounterSource{{Name: "c1", Kind: "count", Dim: "user", Scenes: []string{sOrder}, Window: "1m", Buckets: 6}},
			Rules:    []RuleSource{rl("r1", sOrder, "c1 > 3", "reject", "TOO_MANY")},
		}
	}
	ctr := func(f func(*CounterSource)) func(*SetSource) {
		return func(s *SetSource) { f(&s.Counters[0]) }
	}
	rul := func(f func(*RuleSource)) func(*SetSource) {
		return func(s *SetSource) { f(&s.Rules[0]) }
	}
	tests := []struct {
		name   string
		mutate func(*SetSource)
		want   []string // 错误信息必须包含这些
	}{
		{"baseline ok", func(*SetSource) {}, nil},
		{"counter bad kind", ctr(func(c *CounterSource) { c.Kind = "sum" }), []string{"c1", "kind"}},
		{"counter bad dim", ctr(func(c *CounterSource) { c.Dim = "region" }), []string{"c1", "dim"}},
		{"distinct bad member", ctr(func(c *CounterSource) { c.Kind, c.Member = "distinct", "region" }), []string{"c1", "member"}},
		{"distinct empty member", ctr(func(c *CounterSource) { c.Kind = "distinct" }), []string{"c1", "member"}},
		{"distinct member == dim", ctr(func(c *CounterSource) { c.Kind, c.Member = "distinct", "user" }), []string{"c1", "member"}},
		{"count with member", ctr(func(c *CounterSource) { c.Member = "device" }), []string{"c1", "member"}},
		{"empty scenes", ctr(func(c *CounterSource) { c.Scenes = nil }), []string{"c1", "scenes"}},
		{"bad scene", ctr(func(c *CounterSource) { c.Scenes = []string{"login"} }), []string{"c1", "login"}},
		{"duplicate scene", ctr(func(c *CounterSource) { c.Scenes = []string{sOrder, sOrder} }), []string{"c1", "twice"}},
		{"bad window", ctr(func(c *CounterSource) { c.Window = "soon" }), []string{"c1", "window"}},
		{"window not divisible", ctr(func(c *CounterSource) { c.Window, c.Buckets = "1m", 7 }), []string{"c1", "window"}},
		{"zero buckets", ctr(func(c *CounterSource) { c.Buckets = 0 }), []string{"c1", "buckets"}},
		{"too many buckets", ctr(func(c *CounterSource) { c.Buckets = 100000 }), []string{"c1", "buckets"}},
		{"counter shadows builtin", ctr(func(c *CounterSource) { c.Name = "req.user_id" }), []string{"req.user_id"}},
		{"counter name collides with list feature", ctr(func(c *CounterSource) { c.Name = "list.black" }), []string{"list.black"}},
		{"duplicate counter names", func(s *SetSource) { s.Counters = append(s.Counters, s.Counters[0]) }, []string{"c1"}},
		{"rule id uppercase", rul(func(r *RuleSource) { r.ID = "R1" }), []string{"R1", "id"}},
		{"rule id empty", rul(func(r *RuleSource) { r.ID = "" }), []string{"id"}},
		{"rule id too long", rul(func(r *RuleSource) { r.ID = strings.Repeat("a", 65) }), []string{"id"}},
		{"duplicate rule id", func(s *SetSource) { s.Rules = append(s.Rules, s.Rules[0]) }, []string{"r1", "duplicate"}},
		{"rule bad scene", rul(func(r *RuleSource) { r.Scene = "login" }), []string{"r1", "scene"}},
		{"rule bad action", rul(func(r *RuleSource) { r.Action = "block" }), []string{"r1", "action"}},
		{"rule bad mode", rul(func(r *RuleSource) { r.Mode = "on" }), []string{"r1", "mode"}},
		{"rule empty mode", rul(func(r *RuleSource) { r.Mode = "" }), []string{"r1", "mode"}},
		{"rule lowercase reason", rul(func(r *RuleSource) { r.Reason = "too_many" }), []string{"r1", "reason"}},
		{"rule reason with value spliced in", rul(func(r *RuleSource) { r.Reason = "USER_42" + "-x" }), []string{"r1", "reason"}},
		{"rollout negative", rul(func(r *RuleSource) { r.Rollout = new(-1) }), []string{"r1", "rollout"}},
		{"rollout 101", rul(func(r *RuleSource) { r.Rollout = new(101) }), []string{"r1", "rollout"}},
		{"expr unknown feature", rul(func(r *RuleSource) { r.Expr = "nope > 1" }), []string{"r1", "nope"}},
		{"expr not bool", rul(func(r *RuleSource) { r.Expr = "c1 + 1" }), []string{"r1"}},
		{"expr syntax", rul(func(r *RuleSource) { r.Expr = "c1 >" }), []string{"r1"}},
		{"off rule with broken expr still fails", rul(func(r *RuleSource) { r.Mode, r.Expr = "off", "nope > 1" }), []string{"r1", "nope"}},
		{"off rule with bad action still fails", rul(func(r *RuleSource) { r.Mode, r.Action = "off", "x" }), []string{"r1", "action"}},
		{"too many rules", func(s *SetSource) {
			s.Rules = nil
			for i := range MaxRules + 1 {
				s.Rules = append(s.Rules, rl(fmt.Sprintf("r%d", i), sOrder, "c1 > 3", "reject", "X"))
			}
		}, []string{"rules", "limit"}},
		{"max rules ok", func(s *SetSource) {
			s.Rules = nil
			for i := range MaxRules {
				s.Rules = append(s.Rules, rl(fmt.Sprintf("r%d", i), sOrder, "c1 > 3", "reject", "X"))
			}
		}, nil},
		{"too many counters", func(s *SetSource) {
			s.Counters = nil
			for i := range MaxCounters + 1 {
				s.Counters = append(s.Counters, CounterSource{Name: fmt.Sprintf("c%d", i), Kind: "count", Dim: "user", Scenes: []string{sOrder}, Window: "1m", Buckets: 6})
			}
			s.Rules = nil
		}, []string{"counters", "limit"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := good()
			tt.mutate(&src)
			set, err := Compile(7, src)
			if tt.want == nil {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if set.Version() != 7 {
					t.Fatalf("Version = %d", set.Version())
				}
				return
			}
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			for _, w := range tt.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q does not mention %q", err, w)
				}
			}
		})
	}
}

func TestEngineOffRuleNotEvaluated(t *testing.T) {
	off := rl("off1", sOrder, "req.user_id > 0", "reject", "OFF")
	off.Mode = "off"
	set := mustCompile(t, baseCounters(), off)
	sc := set.NewScratch()
	in := &Input{Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserID: 5, ListsKnown: true}
	set.Prepare(sc, in)
	res := set.Decide(sc, in, true)
	if res.Decision != riskv1.Decision_DECISION_PASS || len(res.Hits) != 0 {
		t.Fatalf("off rule took part in evaluation: %+v", res)
	}
	// 关着的规则读的计数也不应让场景去取它。
	off2 := rl("off2", sOrder, "dev.users > 1", "reject", "OFF")
	off2.Mode = "off"
	set = mustCompile(t, baseCounters(), off2)
	sc = set.NewScratch()
	set.Prepare(sc, &Input{Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserID: 5, DeviceID: "d", ClientIP: "1.1.1.1", ListsKnown: true})
	for _, op := range sc.Ops {
		if op.Spec.Name == "dev.users" {
			t.Fatal("counter read only by an off rule is in Ops")
		}
	}
}

// ---------- Prepare ----------

type opView struct {
	Name   string
	Key    string
	Incr   int64
	Member string
}

func opsOf(sc *Scratch) []opView {
	var out []opView
	for _, op := range sc.Ops {
		out = append(out, opView{op.Spec.Name, op.Key, op.Incr, op.Member})
	}
	return out
}

func TestEnginePrepare(t *testing.T) {
	rules := []RuleSource{
		// order_submit：读 user.cnt（自己加）、dev.users（只读，别的场景加）。
		rl("o1", sOrder, "user.cnt > 5 && dev.users > 3", "reject", "A"),
		// coupon_claim：读 user.cnt（只读）。ip.cnt、dev.users 自己加。
		rl("c1", sCoupon, "user.cnt > 5", "verify", "B"),
		// pay：读 ip.cnt（只读）；addr.devs 自己加；dev.orders 没人读也不加。
		rl("p1", sPay, "ip.cnt > 5", "verify", "C"),
	}
	set := mustCompile(t, baseCounters(), rules...)
	full := func(sc riskv1.Scene) *Input {
		return &Input{Scene: sc, UserID: 123456789012, DeviceID: "dev-1", ClientIP: "9.9.9.9", AddressKey: "addr-1", ListsKnown: true}
	}
	noDev := func(sc riskv1.Scene) *Input { in := full(sc); in.DeviceID = ""; return in }
	noAddr := func(sc riskv1.Scene) *Input { in := full(sc); in.AddressKey = ""; return in }

	tests := []struct {
		name string
		in   *Input
		want []opView
	}{
		{
			"order: incr user/ip/device counters, dev.users read-only, addr.devs/dev.orders rules",
			full(riskv1.Scene_SCENE_ORDER_SUBMIT),
			[]opView{
				{"user.cnt", "123456789012", 1, ""},
				{"dev.users", "dev-1", 0, ""},
				{"ip.cnt", "9.9.9.9", 1, ""},
				{"dev.orders", "dev-1", 1, ""},
			},
		},
		{
			"order without device: no device-dimension ops",
			noDev(riskv1.Scene_SCENE_ORDER_SUBMIT),
			[]opView{
				{"user.cnt", "123456789012", 1, ""},
				{"ip.cnt", "9.9.9.9", 1, ""},
			},
		},
		{
			"coupon: dev.users adds member user, user.cnt read-only, ip.cnt incr",
			full(riskv1.Scene_SCENE_COUPON_CLAIM),
			[]opView{
				{"user.cnt", "123456789012", 0, ""},
				{"dev.users", "dev-1", 0, "123456789012"},
				{"ip.cnt", "9.9.9.9", 1, ""},
			},
		},
		{
			"coupon without device: dev.users absent",
			noDev(riskv1.Scene_SCENE_COUPON_CLAIM),
			[]opView{
				{"user.cnt", "123456789012", 0, ""},
				{"ip.cnt", "9.9.9.9", 1, ""},
			},
		},
		{
			"pay: addr.devs adds member device; ip.cnt read-only; others absent",
			full(riskv1.Scene_SCENE_PAY),
			[]opView{
				{"ip.cnt", "9.9.9.9", 0, ""},
				{"addr.devs", "addr-1", 0, "dev-1"},
			},
		},
		{
			"pay without device: distinct counter whose member is empty is read-only (Incr 0, Member empty)",
			noDev(riskv1.Scene_SCENE_PAY),
			[]opView{
				{"ip.cnt", "9.9.9.9", 0, ""},
				{"addr.devs", "addr-1", 0, ""},
			},
		},
		{
			"pay without address: addr.devs absent",
			noAddr(riskv1.Scene_SCENE_PAY),
			[]opView{{"ip.cnt", "9.9.9.9", 0, ""}},
		},
		{"invalid scene: no ops", &Input{Scene: 0, UserID: 1}, nil},
		{"unknown scene number: no ops", &Input{Scene: 99, UserID: 1}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sc := set.NewScratch()
			set.Prepare(sc, tt.in)
			got := opsOf(sc)
			if fmt.Sprint(got) != fmt.Sprint(tt.want) {
				t.Fatalf("ops\n got  %v\n want %v", got, tt.want)
			}
		})
	}
}

// ---------- Decide ----------

type decideCase struct {
	name       string
	rules      []RuleSource
	in         Input
	counters   map[string]int64 // 按计数名填 Out
	countersOK bool

	wantDecision riskv1.Decision
	wantReason   string
	wantHits     []string // 规则号，按序
	wantSkipped  []string
	wantErrored  []string
	wantDegraded bool
	wantModes    map[string]riskv1.RuleMode
}

func runDecide(set *Set, sc *Scratch, in *Input, counters map[string]int64, ok bool) Result {
	set.Prepare(sc, in)
	for i, op := range sc.Ops {
		sc.Out[i] = counters[op.Spec.Name]
	}
	return set.Decide(sc, in, ok)
}

func hitIDs(r Result) []string {
	var ids []string
	for _, h := range r.Hits {
		ids = append(ids, h.RuleID)
	}
	return ids
}

func TestEngineDecide(t *testing.T) {
	const (
		pass   = riskv1.Decision_DECISION_PASS
		verify = riskv1.Decision_DECISION_VERIFY
		reject = riskv1.Decision_DECISION_REJECT
		shadow = riskv1.RuleMode_RULE_MODE_SHADOW
		enf    = riskv1.RuleMode_RULE_MODE_ENFORCE
	)
	order := riskv1.Scene_SCENE_ORDER_SUBMIT
	base := Input{Scene: order, UserID: 42, DeviceID: "d1", ClientIP: "1.2.3.4", ListsKnown: true}
	with := func(f func(*Input)) Input { in := base; f(&in); return in }

	shadowRule := rl("sh", sOrder, "user.cnt > 5", "reject", "SHADOW_R")
	shadowRule.Mode = "shadow"
	r0 := rl("r0", sOrder, "user.cnt > 5", "reject", "ROLL0")
	r0.Rollout = new(0)
	r100 := rl("r100", sOrder, "user.cnt > 5", "reject", "ROLL100")
	r100.Rollout = new(100)
	off := rl("off", sOrder, "user.cnt > 5", "reject", "OFF")
	off.Mode = "off"

	tests := []decideCase{
		{
			name:  "no hit passes with empty reason",
			rules: []RuleSource{rl("a", sOrder, "user.cnt > 5", "reject", "A")},
			in:    base, counters: map[string]int64{"user.cnt": 1}, countersOK: true,
			wantDecision: pass,
		},
		{
			name:  "reject beats verify regardless of order (verify first)",
			rules: []RuleSource{rl("v", sOrder, "user.cnt > 5", "verify", "V"), rl("r", sOrder, "user.cnt > 5", "reject", "R")},
			in:    base, counters: map[string]int64{"user.cnt": 9}, countersOK: true,
			wantDecision: reject, wantReason: "R", wantHits: []string{"v", "r"},
		},
		{
			name:  "reject beats verify regardless of order (reject first)",
			rules: []RuleSource{rl("r", sOrder, "user.cnt > 5", "reject", "R"), rl("v", sOrder, "user.cnt > 5", "verify", "V")},
			in:    base, counters: map[string]int64{"user.cnt": 9}, countersOK: true,
			wantDecision: reject, wantReason: "R", wantHits: []string{"r", "v"},
		},
		{
			name:  "equal severity: earlier rule's reason wins",
			rules: []RuleSource{rl("a", sOrder, "user.cnt > 5", "verify", "FIRST"), rl("b", sOrder, "user.cnt > 5", "verify", "SECOND")},
			in:    base, counters: map[string]int64{"user.cnt": 9}, countersOK: true,
			wantDecision: verify, wantReason: "FIRST", wantHits: []string{"a", "b"},
		},
		{
			name:  "shadow hit is listed but does not decide",
			rules: []RuleSource{shadowRule},
			in:    base, counters: map[string]int64{"user.cnt": 9}, countersOK: true,
			wantDecision: pass, wantHits: []string{"sh"}, wantModes: map[string]riskv1.RuleMode{"sh": shadow},
		},
		{
			name:  "shadow reject does not mask a weaker enforce verify",
			rules: []RuleSource{shadowRule, rl("v", sOrder, "user.cnt > 5", "verify", "V")},
			in:    base, counters: map[string]int64{"user.cnt": 9}, countersOK: true,
			wantDecision: verify, wantReason: "V", wantHits: []string{"sh", "v"},
			wantModes: map[string]riskv1.RuleMode{"sh": shadow, "v": enf},
		},
		{
			name:  "rollout 0 is always shadow",
			rules: []RuleSource{r0},
			in:    base, counters: map[string]int64{"user.cnt": 9}, countersOK: true,
			wantDecision: pass, wantHits: []string{"r0"}, wantModes: map[string]riskv1.RuleMode{"r0": shadow},
		},
		{
			name:  "rollout 100 is enforce",
			rules: []RuleSource{r100},
			in:    base, counters: map[string]int64{"user.cnt": 9}, countersOK: true,
			wantDecision: reject, wantReason: "ROLL100", wantHits: []string{"r100"}, wantModes: map[string]riskv1.RuleMode{"r100": enf},
		},
		{
			name:  "off rule never hits",
			rules: []RuleSource{off},
			in:    base, counters: map[string]int64{"user.cnt": 9}, countersOK: true,
			wantDecision: pass,
		},
		{
			name: "all matching rules are listed, not just the first",
			rules: []RuleSource{
				rl("a", sOrder, "user.cnt > 5", "verify", "A"),
				rl("b", sOrder, "ip.cnt > 5", "verify", "B"),
				rl("c", sOrder, "dev.orders > 100", "verify", "C"),
				rl("d", sOrder, "req.user_id == 42", "verify", "D"),
			},
			in: base, counters: map[string]int64{"user.cnt": 9, "ip.cnt": 9}, countersOK: true,
			wantDecision: verify, wantReason: "A", wantHits: []string{"a", "b", "d"},
		},
		{
			name:  "counters down: counter rules skipped and degraded",
			rules: []RuleSource{rl("a", sOrder, "user.cnt > 5", "reject", "A")},
			in:    base, countersOK: false,
			wantDecision: pass, wantSkipped: []string{"a"}, wantDegraded: true,
		},
		{
			name:  "counters down: rules not reading counters still decide",
			rules: []RuleSource{rl("bl", sOrder, "list.black", "reject", "BLACK"), rl("a", sOrder, "user.cnt > 5", "reject", "A")},
			in:    with(func(i *Input) { i.Black = true }), countersOK: false,
			wantDecision: reject, wantReason: "BLACK", wantHits: []string{"bl"}, wantSkipped: []string{"a"}, wantDegraded: true,
		},
		{
			name:  "short circuit: black || counter, counters down, Black=true hits and is not skipped",
			rules: []RuleSource{rl("sc", sOrder, "list.black || user.cnt > 5", "reject", "SC")},
			in:    with(func(i *Input) { i.Black = true }), countersOK: false,
			wantDecision: reject, wantReason: "SC", wantHits: []string{"sc"},
		},
		{
			name:  "short circuit: black || counter, counters down, Black=false is skipped",
			rules: []RuleSource{rl("sc", sOrder, "list.black || user.cnt > 5", "reject", "SC")},
			in:    base, countersOK: false,
			wantDecision: pass, wantSkipped: []string{"sc"}, wantDegraded: true,
		},
		{
			name:  "lists unknown: rules reading list.black skipped and degraded",
			rules: []RuleSource{rl("bl", sOrder, "list.black", "reject", "BLACK"), rl("g", sOrder, "list.grey", "verify", "GREY"), rl("u", sOrder, "req.user_id == 42", "verify", "U")},
			in:    with(func(i *Input) { i.ListsKnown = false; i.Black = true }), counters: nil, countersOK: true,
			wantDecision: verify, wantReason: "U", wantHits: []string{"u"}, wantSkipped: []string{"bl", "g"}, wantDegraded: true,
		},
		{
			name:  "no device: device-counter rule is inapplicable, not skipped, not degraded",
			rules: []RuleSource{rl("d", sOrder, "dev.orders > 3", "reject", "D")},
			in:    with(func(i *Input) { i.DeviceID = "" }), countersOK: true,
			wantDecision: pass,
		},
		{
			name:  "no device with counters down: device rule still not degraded (never fetched)",
			rules: []RuleSource{rl("d", sOrder, "dev.orders > 3", "reject", "D")},
			in:    with(func(i *Input) { i.DeviceID = "" }), countersOK: false,
			wantDecision: pass,
		},
		{
			name: "runtime error is Errored, counts as no hit, others unaffected",
			rules: []RuleSource{
				rl("div", sOrder, "req.item_quantity / req.coupon_count > 1", "reject", "DIV"),
				rl("ok", sOrder, "user.cnt > 5", "verify", "OK"),
			},
			in: with(func(i *Input) { i.ItemQuantity = 5; i.CouponCount = 0 }), counters: map[string]int64{"user.cnt": 9}, countersOK: true,
			wantDecision: verify, wantReason: "OK", wantHits: []string{"ok"}, wantErrored: []string{"div"},
		},
		{
			name:  "runtime error not hit when divisor non-zero",
			rules: []RuleSource{rl("div", sOrder, "req.item_quantity / req.coupon_count > 1", "reject", "DIV")},
			in:    with(func(i *Input) { i.ItemQuantity = 5; i.CouponCount = 2 }), countersOK: true,
			wantDecision: reject, wantReason: "DIV", wantHits: []string{"div"},
		},
		{
			name:  "invalid scene passes",
			rules: []RuleSource{rl("a", sOrder, "req.user_id > 0", "reject", "A")},
			in:    with(func(i *Input) { i.Scene = 0 }), countersOK: true,
			wantDecision: pass,
		},
		{
			name:  "rules of other scenes are not evaluated",
			rules: []RuleSource{rl("p", sPay, "req.user_id > 0", "reject", "P")},
			in:    base, countersOK: true,
			wantDecision: pass,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			set := mustCompile(t, baseCounters(), tt.rules...)
			sc := set.NewScratch()
			in := tt.in
			res := runDecide(set, sc, &in, tt.counters, tt.countersOK)
			if res.Decision != tt.wantDecision || res.Reason != tt.wantReason {
				t.Errorf("decision = %v/%q, want %v/%q", res.Decision, res.Reason, tt.wantDecision, tt.wantReason)
			}
			if got := hitIDs(res); fmt.Sprint(got) != fmt.Sprint(tt.wantHits) {
				t.Errorf("hits = %v, want %v", got, tt.wantHits)
			}
			if fmt.Sprint(res.Skipped) != fmt.Sprint(tt.wantSkipped) {
				t.Errorf("skipped = %v, want %v", res.Skipped, tt.wantSkipped)
			}
			if fmt.Sprint(res.Errored) != fmt.Sprint(tt.wantErrored) {
				t.Errorf("errored = %v, want %v", res.Errored, tt.wantErrored)
			}
			if res.Degraded != tt.wantDegraded {
				t.Errorf("degraded = %v, want %v", res.Degraded, tt.wantDegraded)
			}
			for _, h := range res.Hits {
				if m, ok := tt.wantModes[h.RuleID]; ok && h.Mode != m {
					t.Errorf("hit %s mode = %v, want %v", h.RuleID, h.Mode, m)
				}
			}
		})
	}
}

// ---------- Rollout ----------

func TestEngineRolloutDeterministic(t *testing.T) {
	for i := range 1000 {
		u := int64(1<<39 + i)
		first := inRollout(u, 12345, 30)
		for range 3 {
			if inRollout(u, 12345, 30) != first {
				t.Fatalf("user %d flipped", u)
			}
		}
	}
	if !inRollout(1, 1, 100) || inRollout(1, 1, 0) {
		t.Fatal("100 must always be in, 0 never")
	}
}

func TestEngineRolloutDistribution(t *testing.T) {
	seedOf := func(id string) uint64 {
		set := mustCompile(t, nil, RuleSource{ID: id, Scene: sOrder, Expr: "req.user_id > 0", Action: "reject", Reason: "X", Mode: "enforce"})
		return set.scenes[riskv1.Scene_SCENE_ORDER_SUBMIT].rules[0].seed
	}
	const n = 100_000
	const start = int64(1 << 39)
	t.Run("10 percent of consecutive ids lands within 9-11 percent", func(t *testing.T) {
		seed := seedOf("rollout.a")
		in := 0
		for i := range int64(n) {
			if inRollout(start+i, seed, 10) {
				in++
			}
		}
		if frac := float64(in) / n; frac < 0.09 || frac > 0.11 {
			t.Fatalf("fraction = %.4f", frac)
		}
	})
	t.Run("no clustering: every 1000-id block sees 5-15 percent", func(t *testing.T) {
		seed := seedOf("rollout.a")
		for b := range int64(n / 1000) {
			in := 0
			for i := range int64(1000) {
				if inRollout(start+b*1000+i, seed, 10) {
					in++
				}
			}
			if in < 50 || in > 150 {
				t.Fatalf("block %d has %d/1000", b, in)
			}
		}
	})
	t.Run("different rule ids pick different users: overlap of two 50 percent rules is about 25 percent", func(t *testing.T) {
		a, b := seedOf("rule-a"), seedOf("rule-b")
		if a == b {
			t.Fatal("same seed")
		}
		both := 0
		for i := range int64(n) {
			if inRollout(start+i, a, 50) && inRollout(start+i, b, 50) {
				both++
			}
		}
		if frac := float64(both) / n; frac < 0.23 || frac > 0.27 {
			t.Fatalf("overlap = %.4f, want ~0.25", frac)
		}
	})
}

// ---------- Scratch reuse ----------

func TestEngineScratchReuse(t *testing.T) {
	rules := []RuleSource{
		rl("a", sOrder, "user.cnt > 5", "reject", "A"),
		rl("b", sOrder, "list.grey", "verify", "G"),
	}
	set := mustCompile(t, baseCounters(), rules...)
	sc := set.NewScratch()
	in1 := &Input{Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserID: 1, DeviceID: "d", ClientIP: "ip", ListsKnown: true, Grey: true}
	r1 := runDecide(set, sc, in1, map[string]int64{"user.cnt": 9}, true)
	if r1.Decision != riskv1.Decision_DECISION_REJECT || len(r1.Hits) != 2 {
		t.Fatalf("first: %+v", r1)
	}
	// 第二次：没有 device、名单不可知、计数低。上一次的特征值不能漏过来。
	in2 := &Input{Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserID: 2, ClientIP: "ip"}
	r2 := runDecide(set, sc, in2, map[string]int64{"user.cnt": 1}, true)
	if r2.Decision != riskv1.Decision_DECISION_PASS || len(r2.Hits) != 0 {
		t.Fatalf("second decision leaked state: %+v", r2)
	}
	if fmt.Sprint(r2.Skipped) != "[b]" || !r2.Degraded {
		t.Fatalf("second: skipped=%v degraded=%v", r2.Skipped, r2.Degraded)
	}
	for _, op := range sc.Ops {
		if op.Spec.Name == "dev.orders" || op.Key == "1" {
			t.Fatalf("stale op %+v", op)
		}
	}
}

func TestEngineOwns(t *testing.T) {
	a := mustCompile(t, baseCounters(), rl("a", sOrder, "user.cnt > 5", "reject", "A"))
	b := mustCompile(t, baseCounters(), rl("a", sOrder, "user.cnt > 5", "reject", "A"))
	sa, sb := a.NewScratch(), b.NewScratch()
	if !a.Owns(sa) || !b.Owns(sb) {
		t.Fatal("set must own its scratch")
	}
	if a.Owns(sb) || b.Owns(sa) {
		t.Fatal("set must not own another set's scratch")
	}
	if a.Owns(nil) {
		t.Fatal("nil is nobody's")
	}
}

func allocSet(t testing.TB) (*Set, *Scratch, *Input) {
	rules := []RuleSource{
		rl("r1", sOrder, "user.cnt > 5", "reject", "A"),
		rl("r2", sOrder, "ip.cnt > 50 && req.item_quantity > 2", "verify", "B"),
		rl("r3", sOrder, "list.black", "reject", "C"),
		rl("r4", sOrder, "dev.orders > 20 || req.coupon_count > 3", "verify", "D"),
		rl("r5", sOrder, "req.client_ip in [\"6.6.6.6\", \"7.7.7.7\"]", "reject", "E"),
	}
	set := mustCompile(t, baseCounters(), rules...)
	return set, set.NewScratch(), &Input{Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserID: 1<<39 + 17, DeviceID: "dev", ClientIP: "1.1.1.1", ItemQuantity: 1, ListsKnown: true}
}

func TestEngineAllocs(t *testing.T) {
	set, sc, in := allocSet(t)
	cycle := func() {
		set.Prepare(sc, in)
		for i := range sc.Ops {
			sc.Out[i] = 1
		}
		_ = set.Decide(sc, in, true)
	}
	cycle()
	allocs := testing.AllocsPerRun(1000, cycle)
	t.Logf("allocs per Prepare+Decide cycle (no hits): %v", allocs)
	if allocs != 0 {
		// 目标是 0；不是 0 时只报告是哪个调用分配，不断言（Prepare 里 string(userKey) 的转换会分配一次）。
		// 逐个定位
		t.Logf("Prepare allocs: %v", testing.AllocsPerRun(1000, func() { set.Prepare(sc, in) }))
		t.Logf("Decide allocs: %v", testing.AllocsPerRun(1000, func() { _ = set.Decide(sc, in, true) }))
	}
}

// ---------- Benchmark ----------

func BenchmarkEngineDecide(b *testing.B) {
	var counters []CounterSource
	for i := range 8 {
		counters = append(counters, CounterSource{
			Name: fmt.Sprintf("c%d", i), Kind: "count", Dim: "user",
			Scenes: []string{sOrder}, Window: "1m", Buckets: 6,
		})
	}
	var rules []RuleSource
	for i := range 20 {
		rules = append(rules, rl(fmt.Sprintf("r%d", i), sOrder,
			fmt.Sprintf("c%d > %d && req.item_quantity < 100 || list.black", i%8, 1000+i), "reject", "X"))
	}
	set := mustCompile(b, counters, rules...)
	sc := set.NewScratch()
	in := &Input{Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserID: 1<<39 + 5, ItemQuantity: 1, ListsKnown: true}
	set.Prepare(sc, in)
	if len(sc.Ops) != 8 {
		b.Fatalf("ops = %d", len(sc.Ops))
	}
	var _ window.Op
	b.ReportAllocs()
	for b.Loop() {
		set.Prepare(sc, in)
		for i := range sc.Ops {
			sc.Out[i] = 3
		}
		_ = set.Decide(sc, in, true)
	}
}
