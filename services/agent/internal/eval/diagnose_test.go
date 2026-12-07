package eval

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/runlog"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

// scriptedModel 每段对话都按同一个剧本回放：第一轮并发调两个工具，第二轮交报告。不调真的 API。
// 它记下同时在答的对话数的最大值，和每段对话收到的第一轮问题。
type scriptedModel struct {
	model string
	// block 为真时每一轮都等到 ctx 结束（测取消）。
	block bool
	// panics 为真时第一轮就 panic（测一个参赛者崩了不影响别的）。
	panics bool
	// started 每开始一轮就收到一个值，可以为 nil。
	started chan struct{}

	// conc 是所有模型共用的“同时在答的对话数”。
	conc *concurrency

	mu        sync.Mutex
	questions []string
}

type concurrency struct{ inflight, peak atomic.Int32 }

func (m *scriptedModel) NewConversation(string, []llm.ToolDef) llm.Conversation {
	return &scriptedConversation{m: m}
}

type scriptedConversation struct {
	m *scriptedModel
	n int
}

func (c *scriptedConversation) Send(ctx context.Context, turn llm.Turn) (*llm.Reply, error) {
	m := c.m
	n := m.conc.inflight.Add(1)
	defer m.conc.inflight.Add(-1)
	for {
		p := m.conc.peak.Load()
		if n <= p || m.conc.peak.CompareAndSwap(p, n) {
			break
		}
	}
	if m.started != nil {
		m.started <- struct{}{}
	}
	if m.panics {
		panic("model adapter bug")
	}
	if m.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	// 留一点时间让并发的运行真的重叠。
	time.Sleep(5 * time.Millisecond)
	c.n++
	usage := llm.Usage{Input: 1000, Output: 100}
	if c.n == 1 {
		m.mu.Lock()
		m.questions = append(m.questions, turn.Text)
		m.mu.Unlock()
		return &llm.Reply{Model: m.model, Stop: llm.StopToolUse, Usage: usage, Calls: []llm.ToolCall{
			{ID: "t1", Name: "echo", Input: jsontext.Value(`{"q":"up"}`)},
			{ID: "t2", Name: "scoped", Input: jsontext.Value(`{}`)},
		}}, nil
	}
	return &llm.Reply{Model: m.model, Stop: llm.StopToolUse, Usage: usage, Calls: []llm.ToolCall{{
		ID: "t3", Name: "submit_report", Input: jsontext.Value(`{"summary":"db down","root_cause":"mysql pod gone","confidence":"high",` +
			`"evidence":[{"claim":"up is 0","steps":["s1","s2"]}],"ruled_out":[],"next_checks":[],"suggested_actions":[]}`),
	}}}, nil
}

type echoTool struct{}

func (echoTool) Def() llm.ToolDef { return llm.ToolDef{Name: "echo", Schema: map[string]any{}} }
func (echoTool) Call(_ context.Context, input jsontext.Value) (tool.Result, error) {
	return tool.Result{Text: "up 0", Raw: []byte(input)}, nil
}

// scopedTool 用 tool.Scope 记这次运行里被调了几次：共用一个注册表时，每次运行的状态必须是各自的。
type scopedTool struct{ calls atomic.Int32 }

type scopedKey struct{}

func (*scopedTool) Def() llm.ToolDef { return llm.ToolDef{Name: "scoped", Schema: map[string]any{}} }

func (s *scopedTool) Call(ctx context.Context, _ jsontext.Value) (tool.Result, error) {
	s.calls.Add(1)
	scope, _ := tool.CallFrom(ctx)
	if scope == nil {
		return tool.Result{}, errors.New("no scope")
	}
	n := scope.Value(scopedKey{}, func() any { return new(atomic.Int32) }).(*atomic.Int32)
	if got := n.Add(1); got != 1 {
		return tool.Result{}, fmt.Errorf("run %s: scoped state shared, count %d", scope.RunID, got)
	}
	return tool.Result{Text: "run " + scope.RunID}, nil
}

type fixture struct {
	models map[string]*scriptedModel
	scoped *scopedTool
	conc   concurrency
	cs     []Contestant
}

// prepare 用按脚本回放的模型准备参赛者。manifest 里每个变体的 model 字段决定它的行为（见 scriptedModel）。
func prepare(t *testing.T, manifest string, tweak func(name string, m *scriptedModel)) *fixture {
	t.Helper()
	m, err := ParseManifest([]byte(manifest))
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{models: map[string]*scriptedModel{}, scoped: &scopedTool{}}
	reg, err := tool.NewRegistry(echoTool{}, f.scoped)
	if err != nil {
		t.Fatal(err)
	}
	i := 0
	f.cs, err = Prepare(m, PrepareConfig{
		DefaultSystem: "you diagnose", Tools: reg,
		Getenv: func(string) string { return "key" },
		NewClient: func(o llm.Options) (llm.Client, error) {
			name := m.Variants[i].Name
			i++
			sm := &scriptedModel{model: o.Model, conc: &f.conc}
			if tweak != nil {
				tweak(name, sm)
			}
			f.models[name] = sm
			return sm, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

const threeVariants = `{"variants":[
{"name":"A","provider":"anthropic","model":"claude-haiku-5-5","effort":"low","max_turns":5,"repeats":3},
{"name":"B","provider":"anthropic","model":"claude-haiku-5-5","question_suffix":"Be brief.","repeats":3},
{"name":"C_1","provider":"anthropic","model":"claude-haiku-5-5","repeats":2}]}`

func baseConfig(t *testing.T, f *fixture) DiagnoseConfig {
	return DiagnoseConfig{
		Out: filepath.Join(t.TempDir(), "out"), Question: "What is wrong?", Contestants: f.cs,
		VariantsSHA256: "abc", Concurrency: 4, MaxTotalCost: 10, Version: "test",
	}
}

func TestDiagnoseRunsAllConcurrently(t *testing.T) {
	f := prepare(t, threeVariants, nil)
	cfg := baseConfig(t, f)
	faultEnds := time.Now().Add(time.Hour)
	cfg.FaultEndsAt = faultEnds

	sum, err := Diagnose(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(sum.Runs) != 8 || !sum.Reported() {
		t.Fatalf("runs = %d, reported = %v", len(sum.Runs), sum.Reported())
	}
	// 先每个变体的第 1 遍，再第 2 遍。
	var order []string
	for _, r := range sum.Runs {
		order = append(order, r.Dir)
	}
	if got := strings.Join(order, " "); got != "A-1 B-1 C_1-1 A-2 B-2 C_1-2 A-3 B-3" {
		t.Errorf("order = %s", got)
	}
	var total float64
	for _, r := range sum.Runs {
		if r.Outcome != string(loop.OutcomeReported) || r.Turns != 2 || r.ToolCalls != 2 || r.CostUSD <= 0 {
			t.Errorf("run %s = %+v", r.Dir, r)
		}
		if r.FaultActiveAtEnd == nil || !*r.FaultActiveAtEnd {
			t.Errorf("run %s: fault_active_at_end = %v, want true", r.Dir, r.FaultActiveAtEnd)
		}
		total += r.CostUSD
		for _, name := range []string{"meta.json", "events.jsonl", "report.json", "report.md", "summary.json", "raw/s1.json"} {
			if _, err := os.Stat(filepath.Join(cfg.Out, r.Dir, name)); err != nil {
				t.Errorf("run %s: %v", r.Dir, err)
			}
		}
	}
	if sum.TotalCostUSD != total {
		t.Errorf("total = %v, want %v", sum.TotalCostUSD, total)
	}
	if f.scoped.calls.Load() != 8 {
		t.Errorf("scoped tool called %d times, want 8", f.scoped.calls.Load())
	}
	if peak := f.conc.peak.Load(); peak > 4 || peak < 2 {
		t.Errorf("%d model turns in flight at once, want between 2 and the concurrency 4", peak)
	}

	// meta.json 里带着变体、第几遍、清单和系统提示的摘要；问题带着变体的后缀。
	var meta runlog.Meta
	readJSON(t, filepath.Join(cfg.Out, "B-2", "meta.json"), &meta)
	if meta.Eval == nil || meta.Eval.Variant != "B" || meta.Eval.Repeat != 2 || meta.Eval.VariantsSHA256 != "abc" ||
		meta.Prompt != digest([]byte("you diagnose")) || meta.Trigger != TriggerEval || meta.Model != "claude-haiku-5-5" {
		t.Errorf("meta = %+v", meta)
	}
	if meta.Question != "What is wrong?\n\nBe brief." {
		t.Errorf("question = %q", meta.Question)
	}
	var metaA runlog.Meta
	readJSON(t, filepath.Join(cfg.Out, "A-1", "meta.json"), &metaA)
	if limits, _ := metaA.Limits.(map[string]any); limits["max_turns"] != 5.0 {
		t.Errorf("A limits = %v, want max_turns 5", metaA.Limits)
	}
	if limits, _ := meta.Limits.(map[string]any); limits["max_turns"] != float64(loop.DefaultLimits().MaxTurns) {
		t.Errorf("B limits = %v, want the default max_turns", meta.Limits)
	}

	var onDisk Summary
	readJSON(t, filepath.Join(cfg.Out, SummaryFile), &onDisk)
	if len(onDisk.Runs) != 8 || onDisk.Question != "What is wrong?" {
		t.Errorf("diagnose.json = %+v", onDisk)
	}
	var table bytes.Buffer
	if err := WriteTable(&table, sum); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(table.String(), "C_1-2") || !strings.Contains(table.String(), "active") {
		t.Errorf("table:\n%s", table.String())
	}

	// 同一个目录不能再跑一次：不往上一轮的记录里混。
	if _, err := Diagnose(t.Context(), cfg); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Errorf("second run into the same -out: err = %v", err)
	}
}

func readJSON(t *testing.T, path string, v any) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}

func TestDiagnoseStopsStartingAtTotalCost(t *testing.T) {
	f := prepare(t, threeVariants, nil)
	cfg := baseConfig(t, f)
	cfg.Concurrency = 1
	cfg.MaxTotalCost = 1e-9 // 第一次运行一结束就到了上限
	sum, err := Diagnose(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if sum.Runs[0].Outcome != string(loop.OutcomeReported) {
		t.Errorf("first run = %+v", sum.Runs[0])
	}
	for _, r := range sum.Runs[1:] {
		if r.Outcome != OutcomeSkipped || r.SkipReason != SkipBudget || r.Dir != "" {
			t.Errorf("run %s-%d = %+v, want skipped for the budget", r.Variant, r.Repeat, r)
		}
		if _, err := os.Stat(filepath.Join(cfg.Out, fmt.Sprintf("%s-%d", r.Variant, r.Repeat))); err == nil {
			t.Errorf("skipped run %s-%d has a directory", r.Variant, r.Repeat)
		}
	}
	if sum.TotalCostUSD != sum.Runs[0].CostUSD {
		t.Errorf("total = %v, want only the first run's %v", sum.TotalCostUSD, sum.Runs[0].CostUSD)
	}
}

func TestDiagnosePanicDoesNotStopOthers(t *testing.T) {
	f := prepare(t, threeVariants, func(name string, m *scriptedModel) { m.panics = name == "B" })
	cfg := baseConfig(t, f)
	sum, err := Diagnose(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range sum.Runs {
		want := string(loop.OutcomeReported)
		if r.Variant == "B" {
			want = OutcomePanic
		}
		if r.Outcome != want {
			t.Errorf("run %s = %s (%s), want %s", r.Dir, r.Outcome, r.Error, want)
		}
	}
	// 崩了的那次也有完整的记录。
	var s runlog.Summary
	readJSON(t, filepath.Join(cfg.Out, "B-1", "summary.json"), &s)
	if s.Outcome != OutcomePanic || !strings.Contains(s.Error, "model adapter bug") {
		t.Errorf("B-1 summary = %+v", s)
	}
}

func TestDiagnoseCanceled(t *testing.T) {
	started := make(chan struct{}, 16)
	f := prepare(t, threeVariants, func(_ string, m *scriptedModel) {
		m.block = true
		m.started = started
	})
	cfg := baseConfig(t, f)
	cfg.Concurrency = 3
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	var sum *Summary
	var err error
	go func() {
		defer close(done)
		sum, err = Diagnose(ctx, cfg)
	}()
	for range 3 {
		<-started
	}
	cancel()
	<-done
	if err != nil {
		t.Fatal(err)
	}
	if sum.Reported() {
		t.Error("canceled runs reported")
	}
	for i, r := range sum.Runs {
		switch {
		case i < 3 && r.Outcome != string(loop.OutcomeCanceled):
			t.Errorf("run %d = %+v, want canceled", i, r)
		case i >= 3 && (r.Outcome != OutcomeSkipped || r.SkipReason != SkipCanceled):
			t.Errorf("run %d = %+v, want skipped (canceled)", i, r)
		}
	}
	for _, dir := range []string{"A-1", "B-1", "C_1-1"} {
		var s runlog.Summary
		readJSON(t, filepath.Join(cfg.Out, dir, "summary.json"), &s)
		if s.Outcome != string(loop.OutcomeCanceled) {
			t.Errorf("%s summary outcome = %s", dir, s.Outcome)
		}
	}
	if _, err := os.Stat(filepath.Join(cfg.Out, SummaryFile)); err != nil {
		t.Errorf("diagnose.json not written after cancel: %v", err)
	}
}

func TestDiagnoseRefusesPeakHoursWithoutForce(t *testing.T) {
	f := prepare(t, `{"variants":[{"name":"D","provider":"deepseek","model":"deepseek-flash","repeats":1}]}`, nil)
	cfg := baseConfig(t, f)
	peak := time.Date(2026, 12, 3, 2, 30, 0, 0, time.UTC) // 周四 UTC 02:30，DeepSeek 的高峰
	cfg.Now = func() time.Time { return peak }
	_, err := Diagnose(t.Context(), cfg)
	if err == nil || !strings.Contains(err.Error(), "until 2026-12-03T04:00:00Z") {
		t.Fatalf("err = %v, want a refusal naming when the peak ends", err)
	}
	if _, err := os.Stat(cfg.Out); err == nil {
		t.Error("refused run created the output directory")
	}
	cfg.Force = true
	sum, err := Diagnose(t.Context(), cfg)
	if err != nil || !sum.Reported() {
		t.Fatalf("forced run: %v", err)
	}
	if r := sum.Runs[0]; r.FaultActiveAtEnd != nil {
		t.Errorf("fault_active_at_end set without -fault-ends-at: %+v", r)
	}
}

func TestOpsNotesBlock(t *testing.T) {
	if got := OpsNotesBlock(" \n"); got != "" {
		t.Errorf("empty notes = %q", got)
	}
	got := OpsNotesBlock("load test since 09:25\n")
	if !strings.HasPrefix(got, "\n\nOperator notes (") || !strings.HasSuffix(got, ":\nload test since 09:25") {
		t.Errorf("block = %q", got)
	}
}

func TestDiagnoseVariantSwitches(t *testing.T) {
	const manifest = `{"variants":[
{"name":"A","provider":"anthropic","model":"claude-haiku-5-5","repeats":1},
{"name":"N","provider":"anthropic","model":"claude-haiku-5-5","ops_notes":true,"question_suffix":"Be brief.","repeats":1}]}`
	f := prepare(t, manifest, nil)
	cfg := baseConfig(t, f)
	cfg.OpsNotes = "steady load since 09:25\n"
	if _, err := Diagnose(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	// 备注只进打开了 ops_notes 的变体，排在问题和后缀之间；写进 meta.json 的就是模型拿到的问题。
	var a, n runlog.Meta
	readJSON(t, filepath.Join(cfg.Out, "A-1", "meta.json"), &a)
	readJSON(t, filepath.Join(cfg.Out, "N-1", "meta.json"), &n)
	if a.Question != "What is wrong?" {
		t.Errorf("A question = %q", a.Question)
	}
	if want := "What is wrong?" + OpsNotesBlock(cfg.OpsNotes) + "\n\nBe brief."; n.Question != want {
		t.Errorf("N question = %q, want %q", n.Question, want)
	}
}

func TestPrepareBriefAndTurnNotice(t *testing.T) {
	m, err := ParseManifest([]byte(`{"variants":[
{"name":"A","provider":"deepseek","repeats":1},
{"name":"K","provider":"deepseek","brief":true,"turn_notice":true,"ops_notes":true,"repeats":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	cfg := PrepareConfig{DefaultSystem: "s", NewClient: fakeClient, Getenv: func(string) string { return "k" }}
	if _, err := Prepare(m, cfg); err == nil || !strings.Contains(err.Error(), "variant K: brief is on") {
		t.Fatalf("Prepare without an overview source = %v", err)
	}
	cfg.Brief = func(context.Context) []loop.BriefSection { return nil }
	cs, err := Prepare(m, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if cs[0].Runner.Brief != nil || cs[0].Runner.TurnNotice {
		t.Errorf("A has the switches on: %+v", cs[0].Runner)
	}
	if cs[1].Runner.Brief == nil || !cs[1].Runner.TurnNotice {
		t.Errorf("K lacks the switches: %+v", cs[1].Runner)
	}
}
