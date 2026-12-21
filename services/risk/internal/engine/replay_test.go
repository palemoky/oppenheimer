package engine

import (
	"slices"
	"strconv"
	"testing"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
)

const (
	decPass   = riskv1.Decision_DECISION_PASS
	decVerify = riskv1.Decision_DECISION_VERIFY
	decReject = riskv1.Decision_DECISION_REJECT

	sceneOrder = riskv1.Scene_SCENE_ORDER_SUBMIT
)

func fi(name string, v int64) *riskv1.Feature {
	return &riskv1.Feature{Name: name, Value: &riskv1.Feature_IntValue{IntValue: v}}
}

func fs(name, v string) *riskv1.Feature {
	return &riskv1.Feature{Name: name, Value: &riskv1.Feature_StringValue{StringValue: v}}
}

func fb(name string, v bool) *riskv1.Feature {
	return &riskv1.Feature{Name: name, Value: &riskv1.Feature_BoolValue{BoolValue: v}}
}

func ruleMode(id, e, action, mode string, rollout *int) RuleSource {
	return RuleSource{ID: id, Scene: sOrder, Expr: e, Action: action, Reason: "R", Mode: mode, Rollout: rollout}
}

func TestEngineReplayOutcome(t *testing.T) {
	tests := []struct {
		name  string
		expr  string
		feats []*riskv1.Feature
		want  Outcome
	}{
		{"int hit", "user.cnt < 5", []*riskv1.Feature{fi("user.cnt", 3)}, OutcomeHit},
		{"int miss", "user.cnt < 5", []*riskv1.Feature{fi("user.cnt", 7)}, OutcomeMiss},
		// 缺的特征不能当 0：否则 cnt < 5 会对所有没记录的请求命中。
		{"absent feature is missing, not zero", "user.cnt < 5", nil, OutcomeMissing},
		{"absent among others", "user.cnt < 5", []*riskv1.Feature{fi("req.item_quantity", 1)}, OutcomeMissing},
		{"string hit", `req.device_id == "d1"`, []*riskv1.Feature{fs("req.device_id", "d1")}, OutcomeHit},
		{"string miss", `req.device_id == "d1"`, []*riskv1.Feature{fs("req.device_id", "d2")}, OutcomeMiss},
		{"bool hit", "list.black", []*riskv1.Feature{fb("list.black", true)}, OutcomeHit},
		{"bool miss", "list.black", []*riskv1.Feature{fb("list.black", false)}, OutcomeMiss},
		{"bool absent", "list.black", nil, OutcomeMissing},
		{"divide by zero is error", "req.item_quantity / user.cnt > 1", []*riskv1.Feature{fi("req.item_quantity", 4), fi("user.cnt", 0)}, OutcomeError},
		{"divide ok", "req.item_quantity / user.cnt > 1", []*riskv1.Feature{fi("req.item_quantity", 4), fi("user.cnt", 2)}, OutcomeHit},
		// 短路：左边已经定了结果，右边缺不缺无所谓。
		{"short-circuit or: left true, right missing", "list.black || user.cnt > 5", []*riskv1.Feature{fb("list.black", true)}, OutcomeHit},
		{"or: left false, right missing", "list.black || user.cnt > 5", []*riskv1.Feature{fb("list.black", false)}, OutcomeMissing},
		{"or: left false, right true", "list.black || user.cnt > 5", []*riskv1.Feature{fb("list.black", false), fi("user.cnt", 9)}, OutcomeHit},
		{"short-circuit and: left false, right missing", "list.black && user.cnt > 5", []*riskv1.Feature{fb("list.black", false)}, OutcomeMiss},
		// 规则集里没有的特征名：忽略，不影响别的特征。
		{"unknown feature name ignored", "user.cnt < 5", []*riskv1.Feature{fi("gone.feature", 1), fi("user.cnt", 3)}, OutcomeHit},
		// 名字对得上、类型对不上：按没有算。
		{"int feature given as string", "user.cnt < 5", []*riskv1.Feature{fs("user.cnt", "3")}, OutcomeMissing},
		{"int feature given as bool", "user.cnt < 5", []*riskv1.Feature{fb("user.cnt", true)}, OutcomeMissing},
		{"string feature given as int", `req.device_id == "d1"`, []*riskv1.Feature{fi("req.device_id", 1)}, OutcomeMissing},
		{"bool feature given as int", "list.black", []*riskv1.Feature{fi("list.black", 1)}, OutcomeMissing},
		{"nil feature entry and empty value are skipped", "user.cnt < 5", []*riskv1.Feature{nil, {Name: "user.cnt"}}, OutcomeMissing},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			set := mustCompile(t, baseCounters(), ruleMode("r", tt.expr, "reject", "enforce", nil))
			res := set.Replay(set.NewScratch(), sceneOrder, 1, tt.feats)
			if len(res.Rules) != 1 {
				t.Fatalf("len(Rules) = %d", len(res.Rules))
			}
			if got := res.Rules[0]; got.Outcome != tt.want || got.ID != "r" || got.Action != decReject {
				t.Fatalf("rule = %+v, want outcome %v", got, tt.want)
			}
			wantDec := decPass
			if tt.want == OutcomeHit {
				wantDec = decReject
			}
			if res.AsWritten != wantDec || res.AllEnforced != wantDec {
				t.Fatalf("decisions = %v/%v, want %v", res.AsWritten, res.AllEnforced, wantDec)
			}
		})
	}
}

func TestEngineReplayModes(t *testing.T) {
	zero := 0
	feats := []*riskv1.Feature{fi("user.cnt", 9)}
	tests := []struct {
		name         string
		rules        []RuleSource
		wantWritten  riskv1.Decision
		wantAll      riskv1.Decision
		wantEnforced []bool // 按规则次序
	}{
		{"enforce hit", []RuleSource{ruleMode("a", "user.cnt > 5", "reject", "enforce", nil)}, decReject, decReject, []bool{true}},
		{"shadow hit: as written passes, all-enforced acts", []RuleSource{ruleMode("a", "user.cnt > 5", "reject", "shadow", nil)}, decPass, decReject, []bool{false}},
		{"rollout 0 hit: same as shadow", []RuleSource{ruleMode("a", "user.cnt > 5", "verify", "enforce", &zero)}, decPass, decVerify, []bool{false}},
		{"rollout 100 explicit", []RuleSource{ruleMode("a", "user.cnt > 5", "verify", "enforce", new(100))}, decVerify, decVerify, []bool{true}},
		{
			"verify and reject both hit: reject wins, verify first",
			[]RuleSource{ruleMode("v", "user.cnt > 5", "verify", "enforce", nil), ruleMode("r", "user.cnt > 5", "reject", "enforce", nil)},
			decReject, decReject,
			[]bool{true, true},
		},
		{
			"verify and reject both hit: reject wins, reject first",
			[]RuleSource{ruleMode("r", "user.cnt > 5", "reject", "enforce", nil), ruleMode("v", "user.cnt > 5", "verify", "enforce", nil)},
			decReject, decReject,
			[]bool{true, true},
		},
		{
			"reject in shadow, verify enforced",
			[]RuleSource{ruleMode("r", "user.cnt > 5", "reject", "shadow", nil), ruleMode("v", "user.cnt > 5", "verify", "enforce", nil)},
			decVerify, decReject,
			[]bool{false, true},
		},
		{"miss does not count", []RuleSource{ruleMode("a", "user.cnt > 50", "reject", "enforce", nil)}, decPass, decPass, []bool{true}},
		{
			"off rule is not listed",
			[]RuleSource{ruleMode("off", "user.cnt > 5", "reject", "off", nil), ruleMode("on", "user.cnt > 5", "verify", "enforce", nil)},
			decVerify, decVerify,
			[]bool{true},
		},
		{"enforced flag does not depend on hit", []RuleSource{ruleMode("a", "user.cnt > 50", "reject", "shadow", nil), ruleMode("b", "user.cnt > 50", "reject", "enforce", &zero)}, decPass, decPass, []bool{false, false}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			set := mustCompile(t, baseCounters(), tt.rules...)
			res := set.Replay(set.NewScratch(), sceneOrder, 77, feats)
			if res.AsWritten != tt.wantWritten || res.AllEnforced != tt.wantAll {
				t.Fatalf("AsWritten/AllEnforced = %v/%v, want %v/%v", res.AsWritten, res.AllEnforced, tt.wantWritten, tt.wantAll)
			}
			var enforced []bool
			for _, r := range res.Rules {
				enforced = append(enforced, r.Enforced)
			}
			if !slices.Equal(enforced, tt.wantEnforced) {
				t.Fatalf("Enforced = %v, want %v", enforced, tt.wantEnforced)
			}
		})
	}
}

func TestEngineReplayRuleOrder(t *testing.T) {
	rules := []RuleSource{
		ruleMode("c", "user.cnt > 5", "reject", "enforce", nil),
		ruleMode("skip", "user.cnt > 5", "reject", "off", nil),
		ruleMode("a", "user.cnt > 50", "verify", "shadow", nil),
		ruleMode("b", "list.black", "verify", "enforce", nil),
		// 别的场景的规则不出现在这个场景的结果里。
		{ID: "pay", Scene: sPay, Expr: "user.cnt > 1", Action: "reject", Reason: "R", Mode: "enforce"},
	}
	set := mustCompile(t, baseCounters(), rules...)
	res := set.Replay(set.NewScratch(), sceneOrder, 1, []*riskv1.Feature{fi("user.cnt", 9)})
	var ids []string
	var outs []Outcome
	for _, r := range res.Rules {
		ids = append(ids, r.ID)
		outs = append(outs, r.Outcome)
	}
	if want := []string{"c", "a", "b"}; !slices.Equal(ids, want) {
		t.Fatalf("ids = %v, want %v", ids, want)
	}
	if want := []Outcome{OutcomeHit, OutcomeMiss, OutcomeMissing}; !slices.Equal(outs, want) {
		t.Fatalf("outcomes = %v, want %v", outs, want)
	}
}

func TestEngineReplayRolloutStable(t *testing.T) {
	fifty := 50
	set := mustCompile(t, baseCounters(), ruleMode("g", "user.cnt > 5", "reject", "enforce", &fifty))
	sc := set.NewScratch()
	feats := []*riskv1.Feature{fi("user.cnt", 9)}
	var in, out int
	for uid := range int64(400) {
		first := set.Replay(sc, sceneOrder, uid, feats)
		firstDec, firstEnf := first.AsWritten, first.Rules[0].Enforced
		second := set.Replay(sc, sceneOrder, uid, feats)
		if second.AsWritten != firstDec || second.Rules[0].Enforced != firstEnf {
			t.Fatalf("user %d: result changed between calls", uid)
		}
		// 和线上 Decide 用同一个判定，回放才能说明“发布之后会怎样”。
		if want := inRollout(uid, set.scenes[riskv1.Scene_SCENE_ORDER_SUBMIT].rules[0].seed, 50); firstEnf != want {
			t.Fatalf("user %d: Enforced = %v, inRollout = %v", uid, firstEnf, want)
		}
		if firstEnf {
			in++
			if firstDec != decReject {
				t.Fatalf("user %d: enforced but AsWritten = %v", uid, firstDec)
			}
		} else {
			out++
			if firstDec != decPass || first.AllEnforced != decReject {
				t.Fatalf("user %d: observed but %v/%v", uid, firstDec, first.AllEnforced)
			}
		}
	}
	if in == 0 || out == 0 {
		t.Fatalf("50%% rollout put %d in and %d out of 400 users", in, out)
	}
}

func TestEngineReplayInvalidScene(t *testing.T) {
	set := mustCompile(t, baseCounters(), ruleMode("a", "user.cnt > 5", "reject", "enforce", nil))
	sc := set.NewScratch()
	for _, scene := range []riskv1.Scene{0, 4, 99, -1} {
		t.Run(strconv.Itoa(int(scene)), func(t *testing.T) {
			res := set.Replay(sc, scene, 1, []*riskv1.Feature{fi("user.cnt", 9)})
			if res.AsWritten != decPass || res.AllEnforced != decPass || len(res.Rules) != 0 {
				t.Fatalf("res = %+v", res)
			}
		})
	}
}

// 工作区复位：第二条记录不能看到第一条记录的特征，否则缺的特征会被上一条的值顶替，悄悄命中。
func TestEngineReplayScratchReset(t *testing.T) {
	set := mustCompile(t, baseCounters(),
		ruleMode("a", "user.cnt > 5", "reject", "enforce", nil),
		ruleMode("b", "list.black", "reject", "enforce", nil))
	sc := set.NewScratch()
	r1 := set.Replay(sc, sceneOrder, 1, []*riskv1.Feature{fi("user.cnt", 9), fb("list.black", true)})
	if r1.AsWritten != decReject || r1.Rules[0].Outcome != OutcomeHit || r1.Rules[1].Outcome != OutcomeHit {
		t.Fatalf("first = %+v", r1)
	}
	r2 := set.Replay(sc, sceneOrder, 1, []*riskv1.Feature{fi("req.item_quantity", 1)})
	if r2.AsWritten != decPass || len(r2.Rules) != 2 {
		t.Fatalf("second = %+v", r2)
	}
	for _, r := range r2.Rules {
		if r.Outcome != OutcomeMissing {
			t.Fatalf("rule %s: outcome %v, want missing (leaked from the previous record)", r.ID, r.Outcome)
		}
	}
	// 无效场景也复位：之前的 Rules 不能留着。
	r3 := set.Replay(sc, 0, 1, nil)
	if len(r3.Rules) != 0 {
		t.Fatalf("invalid scene returned %d rules", len(r3.Rules))
	}
}

func TestEngineReplayAllocs(t *testing.T) {
	set, sc, _ := allocSet(t)
	feats := []*riskv1.Feature{
		fi("user.cnt", 1), fi("ip.cnt", 1), fi("dev.orders", 1), fi("req.item_quantity", 1),
		fi("req.coupon_count", 0), fb("list.black", false), fs("req.client_ip", "1.1.1.1"),
	}
	run := func() { _ = set.Replay(sc, sceneOrder, 1<<39+17, feats) }
	run()
	allocs := testing.AllocsPerRun(1000, run)
	t.Logf("allocs per Replay (5 rules, 7 features): %v", allocs)
	if allocs > 3 {
		t.Fatalf("allocs per Replay = %v, want <= 3", allocs)
	}
}

func BenchmarkEngineReplay(b *testing.B) {
	set, sc, _ := allocSet(b)
	feats := []*riskv1.Feature{fi("user.cnt", 1), fi("ip.cnt", 1), fi("dev.orders", 1), fb("list.black", false)}
	b.ReportAllocs()
	for b.Loop() {
		_ = set.Replay(sc, sceneOrder, 1, feats)
	}
}
