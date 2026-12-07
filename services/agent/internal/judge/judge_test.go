package judge

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/report"
)

// scripted 按脚本回放模型的回复，并记下系统提示和每一轮收到的输入。
type scripted struct {
	t       *testing.T
	replies []llm.Reply
	system  string
	defs    []llm.ToolDef
	turns   []llm.Turn
}

func (s *scripted) NewConversation(system string, tools []llm.ToolDef) llm.Conversation {
	s.system, s.defs = system, tools
	return s
}

func (s *scripted) Send(ctx context.Context, turn llm.Turn) (*llm.Reply, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	i := len(s.turns)
	s.turns = append(s.turns, turn)
	if i >= len(s.replies) {
		s.t.Fatalf("model called %d times, script has %d replies", i+1, len(s.replies))
	}
	r := s.replies[i]
	r.Model = "judge-model"
	r.Usage = llm.Usage{Input: 100, Output: 10}
	return &r, nil
}

func verdictCall(id, input string) llm.Reply {
	return llm.Reply{Stop: llm.StopToolUse, Calls: []llm.ToolCall{{ID: id, Name: toolName, Input: jsontext.Value(input)}}}
}

const truthMD = `# s999 的答案

## 标准根因

网关到库存服务的包被延迟了 200 毫秒。

## 定位必需的关键证据

- 网关调库存的客户端延迟涨了，
  库存服务端的延迟没有变。
- 没有重启。
- 只有这一条边受影响。

## 容易误判成的原因

- 库存服务自己变慢。
- 数据库慢查询。

## 备注

- 这一栏不给判分器：SECRET-NOTE。
`

func testTruth(t *testing.T) Truth {
	t.Helper()
	truth, err := ParseTruth([]byte(truthMD))
	if err != nil {
		t.Fatalf("ParseTruth: %v", err)
	}
	return truth
}

func testReport() *report.Report {
	return &report.Report{
		Summary:          "stock reads are slow",
		RootCause:        "network delay between gateway and inventory",
		Confidence:       "CONFIDENCE-MARK",
		Evidence:         []report.Evidence{{Claim: "client latency up, server latency flat", Steps: []string{"s1"}}},
		RuledOut:         []report.RuledOut{{Hypothesis: "inventory restarted", Steps: []string{"s2"}}},
		NextChecks:       []string{"NEXT-MARK"},
		SuggestedActions: []string{"ACTION-MARK"},
	}
}

func TestParseTruth(t *testing.T) {
	truth := testTruth(t)
	if truth.RootCause != "网关到库存服务的包被延迟了 200 毫秒。" {
		t.Errorf("RootCause = %q", truth.RootCause)
	}
	wantEvidence := []string{"网关调库存的客户端延迟涨了， 库存服务端的延迟没有变。", "没有重启。", "只有这一条边受影响。"}
	if !slices.Equal(truth.Evidence, wantEvidence) {
		t.Errorf("Evidence = %q, want %q", truth.Evidence, wantEvidence)
	}
	if len(truth.Misleading) != 2 {
		t.Errorf("Misleading = %q, want 2 items", truth.Misleading)
	}
}

func TestParseTruthRejectsMissingSections(t *testing.T) {
	for name, md := range map[string]string{
		"no root cause":    strings.Replace(truthMD, "## 标准根因", "## 别的", 1),
		"no evidence list": strings.Replace(truthMD, "## 定位必需的关键证据", "## 别的", 1),
		"no misleading":    strings.Replace(truthMD, "## 容易误判成的原因", "## 别的", 1),
	} {
		if _, err := ParseTruth([]byte(md)); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}

func TestJudgeAcceptsValidVerdict(t *testing.T) {
	model := &scripted{t: t, replies: []llm.Reply{
		verdictCall("c1", `{"rationale":"same mechanism","root_cause":"hit","evidence_covered":[3,1,1],"fell_for":0}`),
	}}
	res, err := (&Judge{LLM: model}).Judge(t.Context(), testTruth(t), testReport())
	if err != nil {
		t.Fatalf("Judge: %v", err)
	}
	if res.Verdict.RootCause != Hit || !slices.Equal(res.Verdict.EvidenceCovered, []int{1, 3}) || res.Verdict.FellFor != 0 {
		t.Errorf("verdict = %+v", res.Verdict)
	}
	if res.Asks != 1 || res.Model != "judge-model" || res.Usage.Input != 100 {
		t.Errorf("asks = %d, model = %q, usage = %+v", res.Asks, res.Model, res.Usage)
	}
	if model.system != prompt || len(model.defs) != 1 || model.defs[0].Name != toolName {
		t.Errorf("conversation was not opened with the judge prompt and the single verdict tool")
	}

	// 判分器看得到的和看不到的。
	q := model.turns[0].Text
	for _, want := range []string{"网关到库存服务的包被延迟了", "1. 网关调库存", "3. 只有这一条边", "2. 数据库慢查询", "network delay between gateway", "client latency up", "inventory restarted"} {
		if !strings.Contains(q, want) {
			t.Errorf("question lacks %q", want)
		}
	}
	for _, hidden := range []string{"SECRET-NOTE", "CONFIDENCE-MARK", "NEXT-MARK", "ACTION-MARK", "s1", "s2"} {
		if strings.Contains(q, hidden) {
			t.Errorf("question leaks %q", hidden)
		}
	}
}

func TestJudgeReasksOnce(t *testing.T) {
	cases := map[string]llm.Reply{
		"no tool call":          {Stop: llm.StopEndTurn, Text: "it is a hit"},
		"unknown class":         verdictCall("c1", `{"rationale":"r","root_cause":"mostly","evidence_covered":[],"fell_for":0}`),
		"evidence out of range": verdictCall("c1", `{"rationale":"r","root_cause":"miss","evidence_covered":[4],"fell_for":0}`),
		"fell_for out of range": verdictCall("c1", `{"rationale":"r","root_cause":"miss","evidence_covered":[],"fell_for":3}`),
		"hit with fell_for":     verdictCall("c1", `{"rationale":"r","root_cause":"hit","evidence_covered":[],"fell_for":1}`),
		"empty rationale":       verdictCall("c1", `{"rationale":" ","root_cause":"miss","evidence_covered":[],"fell_for":0}`),
		"unknown field":         verdictCall("c1", `{"rationale":"r","root_cause":"miss","evidence_covered":[],"fell_for":0,"score":5}`),
		"malformed arguments":   {Stop: llm.StopToolUse, Calls: []llm.ToolCall{{ID: "c1", Name: toolName, Input: jsontext.Value(`"{"`), Malformed: "unexpected EOF"}}},
	}
	for name, bad := range cases {
		t.Run(name, func(t *testing.T) {
			model := &scripted{t: t, replies: []llm.Reply{
				bad,
				verdictCall("c2", `{"rationale":"r","root_cause":"miss","evidence_covered":[],"fell_for":2}`),
			}}
			res, err := (&Judge{LLM: model}).Judge(t.Context(), testTruth(t), testReport())
			if err != nil {
				t.Fatalf("Judge: %v", err)
			}
			if res.Asks != 2 || res.Verdict.RootCause != Miss || res.Verdict.FellFor != 2 || res.Usage.Input != 200 {
				t.Errorf("asks = %d, verdict = %+v, usage = %+v", res.Asks, res.Verdict, res.Usage)
			}
			// 第一轮的每个工具调用，第二轮都要回一个结果。
			second := model.turns[1]
			if len(second.Results) != len(bad.Calls) || second.Text == "" {
				t.Errorf("re-ask turn = %+v, want %d results and an explanation", second, len(bad.Calls))
			}
		})
	}
}

func TestJudgeGivesUpAfterSecondBadVerdict(t *testing.T) {
	bad := verdictCall("c1", `{"rationale":"r","root_cause":"mostly","evidence_covered":[],"fell_for":0}`)
	model := &scripted{t: t, replies: []llm.Reply{bad, bad}}
	res, err := (&Judge{LLM: model}).Judge(t.Context(), testTruth(t), testReport())
	if err == nil {
		t.Fatalf("want an error, got verdict %+v", res.Verdict)
	}
	if res.Asks != 2 || res.Usage.Input != 200 {
		t.Errorf("asks = %d, usage = %+v: the cost of a failed judgement must still be reported", res.Asks, res.Usage)
	}
}

func TestJudgeStopsOnRefusalAndCancel(t *testing.T) {
	model := &scripted{t: t, replies: []llm.Reply{{Stop: llm.StopRefusal}}}
	if _, err := (&Judge{LLM: model}).Judge(t.Context(), testTruth(t), testReport()); err == nil {
		t.Error("refusal: want an error")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := (&Judge{LLM: &scripted{t: t}}).Judge(ctx, testTruth(t), testReport())
	if !errors.Is(err, context.Canceled) {
		t.Errorf("canceled: err = %v", err)
	}
}

func TestAgree(t *testing.T) {
	// 手算：10 份。参照 hit 4、partial 2、miss 3、no_answer 1。
	pairs := []Pair{
		{Hit, Hit}, {Hit, Hit}, {Hit, Hit}, {Hit, Partial}, // 一份判严了
		{Partial, Hit}, {Partial, Partial}, // 一份判松了
		{Miss, Miss}, {Miss, Miss}, {Miss, Partial}, // 一份判松了
		{NoAnswer, NoAnswer},
	}
	a, err := Agree(pairs)
	if err != nil {
		t.Fatalf("Agree: %v", err)
	}
	if a.N != 10 || a.Exact != 7 || a.Binary != 8 || a.Lenient != 2 || a.Strict != 1 {
		t.Errorf("N=%d Exact=%d Binary=%d Lenient=%d Strict=%d, want 10 7 8 2 1", a.N, a.Exact, a.Binary, a.Lenient, a.Strict)
	}
	if a.Matrix[Partial][Hit] != 1 || a.Matrix[Hit][Hit] != 3 || a.Matrix[Miss][Partial] != 1 {
		t.Errorf("matrix = %v", a.Matrix)
	}
	// 判分器一侧：hit 4、partial 3、miss 2、no_answer 1。
	// 期望的一致率 = (4*4 + 2*3 + 3*2 + 1*1) / 100 = 0.29，kappa = (0.7 - 0.29) / 0.71。
	if want := (0.7 - 0.29) / 0.71; math.Abs(a.Kappa-want) > 1e-9 {
		t.Errorf("Kappa = %v, want %v", a.Kappa, want)
	}

	if _, err := Agree([]Pair{{Hit, "mostly"}}); err == nil {
		t.Error("unknown class: want an error")
	}
	if a, _ := Agree([]Pair{{Miss, Miss}, {Miss, Miss}}); a.Kappa != 1 {
		t.Errorf("single class, full agreement: Kappa = %v, want 1", a.Kappa)
	}
}

func TestFilesRoundTripAndLabels(t *testing.T) {
	dir := t.TempDir()
	truth := testTruth(t)
	f := NewFile("s999", truth, Result{Verdict: Verdict{Rationale: "r", RootCause: Partial, EvidenceCovered: []int{2}}, Model: "m", Asks: 1}, 0.001, time.Unix(1_800_000_000, 0))
	path := filepath.Join(dir, "verdict.json")
	if err := WriteFile(path, f); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	got, err := ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if !got.Current() || got.Verdict.RootCause != Partial || got.EvidenceTotal != 3 || got.Scenario != "s999" {
		t.Errorf("round trip = %+v", got)
	}
	got.PromptSHA256 = "stale"
	if got.Current() {
		t.Error("a verdict judged with another prompt must not count as current")
	}

	if _, err := LoadTruth(TruthDirs{Scenarios: dir, Controls: dir}, "../etc"); err == nil {
		t.Error("LoadTruth must reject an id that is not sNNN")
	}
	if err := os.MkdirAll(filepath.Join(dir, "s999"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "s999", "truth.md"), []byte(truthMD), 0o644); err != nil {
		t.Fatal(err)
	}
	if loaded, err := LoadTruth(TruthDirs{Scenarios: dir}, "s999"); err != nil || len(loaded.Evidence) != 3 {
		t.Errorf("LoadTruth = %+v, %v", loaded, err)
	}
	if _, err := LoadReport(filepath.Join(dir, "missing.json")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("LoadReport(missing) err = %v, want os.ErrNotExist", err)
	}

	labels := filepath.Join(dir, "labels.jsonl")
	good := `{"run":"r1","scenario":"s999","reference":"hit"}` + "\n\n" + `{"run":"r2","scenario":"s999","reference":"miss","unsure":true,"note":"n"}` + "\n"
	if err := os.WriteFile(labels, []byte(good), 0o644); err != nil {
		t.Fatal(err)
	}
	ls, err := ReadLabels(labels)
	if err != nil || len(ls) != 2 || !ls[1].Unsure {
		t.Fatalf("ReadLabels = %+v, %v", ls, err)
	}
	for name, bad := range map[string]string{
		"unknown class": `{"run":"r1","scenario":"s999","reference":"mostly"}`,
		"path in run":   `{"run":"../r1","scenario":"s999","reference":"hit"}`,
		"bad scenario":  `{"run":"r1","scenario":"x","reference":"hit"}`,
		"duplicate":     `{"run":"r1","scenario":"s999","reference":"hit"}` + "\n" + `{"run":"r1","scenario":"s999","reference":"miss"}`,
		"unknown field": `{"run":"r1","scenario":"s999","reference":"hit","score":1}`,
	} {
		if err := os.WriteFile(labels, []byte(bad), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadLabels(labels); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}
