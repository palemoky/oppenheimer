package main

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/palemoky/oppenheimer/services/agent/internal/judge"
	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
)

// judgeModel 是假的判分模型：报告的 root_cause 里写着哪个判法就判成哪个，并数被调了几次。
// 可以并发调用（判分是并发的）。
type judgeModel struct {
	mu    sync.Mutex
	calls int
}

func (m *judgeModel) NewConversation(string, []llm.ToolDef) llm.Conversation { return m }

func (m *judgeModel) Send(_ context.Context, turn llm.Turn) (*llm.Reply, error) {
	m.mu.Lock()
	m.calls++
	m.mu.Unlock()
	class := judge.Miss
	for _, c := range judge.Classes {
		if strings.Contains(turn.Text, "SAYS-"+c) {
			class = c
		}
	}
	input := `{"rationale":"r","root_cause":"` + class + `","evidence_covered":[],"fell_for":0}`
	return &llm.Reply{
		Model: "deepseek-flash", Stop: llm.StopToolUse, Usage: llm.Usage{Input: 1000, Output: 100},
		Calls: []llm.ToolCall{{ID: "c", Name: "submit_verdict", Input: jsontext.Value(input)}},
	}, nil
}

func useJudgeModel(t *testing.T) *judgeModel {
	t.Helper()
	m := &judgeModel{}
	old := newJudgeClient
	newJudgeClient = func(llm.Options) (llm.Client, error) { return m, nil }
	t.Cleanup(func() { newJudgeClient = old })
	t.Setenv("DEEPSEEK_API_KEY", "test")
	return m
}

func mustWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

const testTruthMD = "## 标准根因\n\n根因。\n\n## 定位必需的关键证据\n\n- 证据一。\n\n## 容易误判成的原因\n\n- 误判一。\n"

func testReportJSON(says string) string {
	return `{"summary":"s","root_cause":"SAYS-` + says + `","confidence":"high","evidence":[{"claim":"c","steps":["s1"]}],"ruled_out":[],"next_checks":[],"suggested_actions":[]}`
}

func TestEvalJudgeWalksPassAndSkipsJudged(t *testing.T) {
	model := useJudgeModel(t)
	dir := t.TempDir()
	scen := filepath.Join(dir, "scenarios")
	pass := filepath.Join(dir, "pass")
	mustWrite(t, filepath.Join(scen, "s001", "truth.md"), testTruthMD)
	for run, says := range map[string]string{"A-1": judge.Hit, "A-2": judge.Partial} {
		mustWrite(t, filepath.Join(pass, "s001", run, "meta.json"), "{}")
		mustWrite(t, filepath.Join(pass, "s001", run, "report.json"), testReportJSON(says))
	}
	mustWrite(t, filepath.Join(pass, "s001", "A-3", "meta.json"), "{}")                              // 没交报告
	mustWrite(t, filepath.Join(pass, "s001.old-20261203T000000Z", "A-1", "report.json"), "not json") // 改过名的旧目录不看
	mustWrite(t, filepath.Join(pass, "s001", "orchestrate.log"), "x")

	args := []string{"eval", "judge", "-pass-dir", pass, "-scenarios-dir", scen, "-force"}
	var stdout, stderr bytes.Buffer
	if code := run(args, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "to judge: 2, already judged by v1: 0, runs without a report: 1") {
		t.Errorf("output = %q", stdout.String())
	}
	for run, want := range map[string]string{"A-1": judge.Hit, "A-2": judge.Partial} {
		f, err := judge.ReadFile(filepath.Join(pass, "s001", run, "verdict.json"))
		if err != nil || f.Verdict.RootCause != want || f.Scenario != "s001" || f.EvidenceTotal != 1 || f.CostUSD <= 0 {
			t.Errorf("%s verdict = %+v, %v", run, f, err)
		}
	}

	// 再跑一遍：已经按现在的口径判过的不重判，不调模型。
	stdout.Reset()
	if code := run(args, &stdout, &stderr); code != 0 || model.calls != 2 {
		t.Errorf("second run: exit %d, model calls %d (want 2): %s", code, model.calls, stdout.String())
	}
	if code := run(append(args, "-rejudge"), &stdout, &stderr); code != 0 || model.calls != 4 {
		t.Errorf("-rejudge: exit %d, model calls %d (want 4)", code, model.calls)
	}
}

func TestEvalJudgeRefusesInPeakHoursAndWithoutKey(t *testing.T) {
	useJudgeModel(t)
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, "scenarios", "s001", "truth.md"), testTruthMD)
	mustWrite(t, filepath.Join(dir, "pass", "s001", "A-1", "meta.json"), "{}")
	mustWrite(t, filepath.Join(dir, "pass", "s001", "A-1", "report.json"), testReportJSON(judge.Hit))
	args := []string{"eval", "judge", "-pass-dir", filepath.Join(dir, "pass"), "-scenarios-dir", filepath.Join(dir, "scenarios")}

	t.Setenv("DEEPSEEK_API_KEY", "")
	var stdout, stderr bytes.Buffer
	if code := run(append(args, "-force"), &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "DEEPSEEK_API_KEY") {
		t.Errorf("no key: exit %d, stderr %q", code, stderr.String())
	}
	// 没有价格的模型：卡不了费用。
	t.Setenv("DEEPSEEK_API_KEY", "test")
	stderr.Reset()
	if code := run(append(args, "-force", "-model", "no-such-model"), &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "no price") {
		t.Errorf("unknown model: exit %d, stderr %q", code, stderr.String())
	}
}

func TestEvalAgree(t *testing.T) {
	model := useJudgeModel(t)
	dir := t.TempDir()
	scen := filepath.Join(dir, "scenarios")
	runs := filepath.Join(dir, "runs")
	out := filepath.Join(dir, "verdicts")
	mustWrite(t, filepath.Join(scen, "s001", "truth.md"), testTruthMD)
	// 四份：三份判得和参照一样，一份参照是 partial、判分器判成 hit（判松了）。
	var labels strings.Builder
	for run, c := range map[string][2]string{
		"r1": {judge.Hit, judge.Hit}, "r2": {judge.Miss, judge.Miss}, "r3": {judge.NoAnswer, judge.NoAnswer}, "r4": {judge.Partial, judge.Hit},
	} {
		mustWrite(t, filepath.Join(runs, run, "report.json"), testReportJSON(c[1]))
		labels.WriteString(`{"run":"` + run + `","scenario":"s001","reference":"` + c[0] + `"}` + "\n")
	}
	mustWrite(t, filepath.Join(dir, "labels.jsonl"), labels.String())

	args := []string{"eval", "agree", "-labels", filepath.Join(dir, "labels.jsonl"), "-runs-dir", runs, "-out", out, "-scenarios-dir", scen, "-force"}
	var stdout, stderr bytes.Buffer
	code := run(args, &stdout, &stderr)
	got := stdout.String()
	// 二分一致 3/4 = 75%，低于默认的九成：退出码 1。
	if code != 1 || !strings.Contains(got, "hit/not-hit agreement 3/4 (75%)") || !strings.Contains(got, "judge more lenient 1, stricter 0") ||
		!strings.Contains(got, "s001 r4  reference=partial judge=hit") || !strings.Contains(got, "FAIL") {
		t.Errorf("exit %d, output:\n%s%s", code, got, stderr.String())
	}
	if !strings.Contains(got, "0 of 4 reports got different classes across 2 judgements") || model.calls != 8 {
		t.Errorf("self-consistency line missing or model calls = %d (want 8):\n%s", model.calls, got)
	}
	// 门槛放低就过；判过的直接读，不再调模型。
	stdout.Reset()
	if code := run(append(args, "-min-binary", "0.7"), &stdout, &stderr); code != 0 || model.calls != 8 {
		t.Errorf("-min-binary 0.7: exit %d, model calls %d (want 8):\n%s", code, model.calls, stdout.String())
	}
}
