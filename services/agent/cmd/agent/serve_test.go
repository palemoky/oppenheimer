package main

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/mcpserver"
	"github.com/palemoky/oppenheimer/services/agent/internal/runlog"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
	"github.com/palemoky/oppenheimer/services/agent/internal/trigger"
)

// fakeModel 每段对话都走同一个剧本：先查一次，再交报告。
type fakeModel struct {
	mu        sync.Mutex
	questions []string
}

func (f *fakeModel) NewConversation(string, []llm.ToolDef) llm.Conversation {
	return &fakeConversation{model: f}
}

type fakeConversation struct {
	model *fakeModel
	n     int
}

func (c *fakeConversation) Send(_ context.Context, turn llm.Turn) (*llm.Reply, error) {
	c.n++
	usage := llm.Usage{Input: 1000, Output: 100}
	if c.n == 1 {
		c.model.mu.Lock()
		c.model.questions = append(c.model.questions, turn.Text)
		c.model.mu.Unlock()
		return &llm.Reply{
			Model: "claude-opus-5-5", Stop: llm.StopToolUse, Usage: usage, Thinking: []string{"check up"},
			Calls: []llm.ToolCall{{ID: "t1", Name: "echo", Input: jsontext.Value(`{"query":"up"}`)}},
		}, nil
	}
	return &llm.Reply{
		Model: "claude-opus-5-5", Stop: llm.StopToolUse, Usage: usage,
		Calls: []llm.ToolCall{{ID: "t2", Name: "submit_report", Input: jsontext.Value(
			`{"summary":"db down","root_cause":"mysql pod gone","confidence":"high",` +
				`"evidence":[{"claim":"up is 0","steps":["s1"]}],"ruled_out":[],"next_checks":[],"suggested_actions":[]}`)}},
	}, nil
}

type echoTool struct{}

func (echoTool) Def() llm.ToolDef { return llm.ToolDef{Name: "echo", Schema: map[string]any{}} }
func (echoTool) Call(_ context.Context, input jsontext.Value) (tool.Result, error) {
	return tool.Result{Text: "up{job=\"mysql\"} 0", Raw: []byte(input)}, nil
}

func newTestApp(t *testing.T, dailyBudget float64, opts ...func(*app)) (*app, *fakeModel, *httptest.Server) {
	t.Helper()
	// 日志打到测试的输出里：留痕写失败只打日志，测试失败时要看得到。
	logger := slog.New(slog.NewTextHandler(t.Output(), nil))
	store, err := runlog.Open(t.TempDir(), logger)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := tool.NewRegistry(echoTool{})
	if err != nil {
		t.Fatal(err)
	}
	price, _ := llm.PriceOf("claude-opus-5-5")
	model := &fakeModel{}
	budget := trigger.NewDailyBudget(dailyBudget, 0, nil)
	a := &app{
		cfg:    serveConfig{model: "claude-opus-5-5", effort: "high", runsDir: store.Dir(), limits: loop.DefaultLimits(), queueSize: 2},
		logger: logger, store: store, budget: budget,
		runner:     &loop.Runner{LLM: model, Tools: tools, System: systemPrompt, Limits: loop.DefaultLimits(), Price: price},
		dispatcher: trigger.NewDispatcher(trigger.Config{Cooldown: time.Hour, QueueSize: 2, Budget: budget}),
	}
	for _, opt := range opts {
		opt(a)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { a.work(ctx); close(done) }()
	srv := httptest.NewServer(a.mux())
	t.Cleanup(func() {
		srv.Close()
		cancel()
		<-done
		_ = store.Close()
	})
	return a, model, srv
}

func post(t *testing.T, url, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

const webhookBody = `{"version":"4","receiver":"webhook","status":"firing","groupKey":"{}:{alertname=\"MySQLDown\"}",
"alerts":[{"status":"firing","fingerprint":"abc","startsAt":"2026-11-24T03:00:00Z",
"labels":{"alertname":"MySQLDown","severity":"critical","instance":"mysql-order-0"},
"annotations":{"summary":"MySQL is down","runbook_url":"https://example.invalid/mysql.md"}}]}`

func TestAlertToReportEndToEnd(t *testing.T) {
	a, model, srv := newTestApp(t, 20)

	for _, body := range []string{"{not json", strings.Repeat("x", maxBodyBytes+1)} {
		if code, _ := post(t, srv.URL+"/alerts", body); code/100 != 4 {
			t.Errorf("bad body: status %d, want 4xx", code)
		}
	}
	if code, _ := post(t, srv.URL+"/alerts", webhookBody); code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	// 同一组马上再来一次：照样 200，但不再诊断。
	if code, _ := post(t, srv.URL+"/alerts", webhookBody); code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}

	var runs []runlog.Summary
	deadline := time.Now().Add(10 * time.Second)
	for {
		runs, _ = a.store.List()
		if len(runs) == 1 && runs[0].Outcome != runlog.OutcomeIncomplete {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("run did not finish: %+v", runs)
		}
		time.Sleep(10 * time.Millisecond)
	}
	run := runs[0]
	if run.Outcome != "reported" || run.Trigger != trigger.KindAlert || run.Turns != 2 || run.ToolCalls["echo"] != 1 || run.CostUSD <= 0 {
		t.Errorf("summary = %+v", run)
	}
	if len(model.questions) != 1 || !strings.Contains(model.questions[0], "Alert 1: MySQLDown") ||
		!strings.Contains(model.questions[0], `instance="mysql-order-0"`) {
		t.Errorf("questions = %q", model.questions)
	}

	code, list := get(t, srv.URL+"/runs")
	if code != http.StatusOK || !strings.Contains(list, run.ID) {
		t.Errorf("GET /runs = %d %s", code, list)
	}
	code, md := get(t, srv.URL+"/runs/"+run.ID+"/report.md")
	if code != http.StatusOK || !strings.Contains(md, "mysql pod gone") || !strings.Contains(md, `up{job="mysql"} 0`) {
		t.Errorf("report.md = %d\n%s", code, md)
	}
	if code, raw := get(t, srv.URL+"/runs/"+run.ID+"/raw/s1.json"); code != http.StatusOK || raw != `{"query":"up"}` {
		t.Errorf("raw = %d %q", code, raw)
	}
	if code, _ := get(t, srv.URL+"/runs/"+run.ID+"/nope"); code != http.StatusNotFound {
		t.Errorf("missing file: status %d", code)
	}
	var meta runlog.Meta
	_, metaJSON := get(t, srv.URL+"/runs/"+run.ID+"/meta.json")
	if err := json.Unmarshal([]byte(metaJSON), &meta); err != nil || meta.Prompt != promptHash() || !strings.Contains(string(meta.Alert), "MySQLDown") {
		t.Errorf("meta = %+v, err = %v", meta, err)
	}

	// 回放：只读磁盘，按顺序看得到模型的思考、调用、工具的结果和结局。
	var out, errOut bytes.Buffer
	if code := replayCmd([]string{"-runs-dir", a.cfg.runsDir, run.ID}, &out, &errOut); code != 0 {
		t.Fatalf("replay exit %d: %s", code, errOut.String())
	}
	for _, want := range []string{
		"turn 1", "Alert 1: MySQLDown", "[thinking]", "check up", `→ echo {"query":"up"}`,
		`[s1] echo {"query":"up"} → ok`, `up{job="mysql"} 0`, "→ submit_report", "end: reported",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("replay lacks %q:\n%s", want, out.String())
		}
	}
	out.Reset()
	if code := replayCmd([]string{"-runs-dir", a.cfg.runsDir}, &out, &errOut); code != 0 || !strings.Contains(out.String(), run.ID) {
		t.Errorf("replay list: exit %d, out %q", code, out.String())
	}
}

func TestAskEndToEnd(t *testing.T) {
	a, _, srv := newTestApp(t, 20)
	if code, _ := post(t, srv.URL+"/ask", `{}`); code != http.StatusBadRequest {
		t.Errorf("empty question: status %d", code)
	}
	reply, err := ask(t.Context(), srv.URL, "is anything wrong?", false)
	if err != nil {
		t.Fatal(err)
	}
	if reply.Outcome != "reported" || reply.RunID == "" || !strings.Contains(reply.Report, "is anything wrong?") {
		t.Errorf("reply = %+v", reply)
	}
	// 重启后的预算从运行记录里加出来。
	if spent := spentToday(a.store, time.Now(), a.logger); spent <= 0 {
		t.Errorf("spentToday = %v", spent)
	}
}

func TestAskOverBudget(t *testing.T) {
	_, _, srv := newTestApp(t, 0)
	if _, err := ask(t.Context(), srv.URL, "q", false); err == nil || !strings.Contains(err.Error(), "429") {
		t.Errorf("err = %v, want 429", err)
	}
}

func TestModelPrice(t *testing.T) {
	deepseek, _ := llm.PriceOf("deepseek-v4-pro")
	for _, tc := range []struct {
		name, model, flag string
		want              llm.Price
		wantErr           bool
	}{
		{name: "from the table", model: "deepseek-v4-pro", want: deepseek},
		{name: "unknown model needs -price", model: "qwen-local", wantErr: true},
		{name: "unknown model with -price", model: "qwen-local", flag: "0,0", want: llm.Price{}},
		{name: "-price must not shadow the table", model: "deepseek-v4-pro", flag: "1,1", wantErr: true},
		{name: "bad -price", model: "qwen-local", flag: "cheap", wantErr: true},
	} {
		got, err := modelPrice(serveConfig{model: tc.model, price: tc.flag})
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("%s: price = %+v, err = %v", tc.name, got, err)
		}
	}
}

// 高峰时段（-peak=defer，模型分时段计价）：告警的诊断留着不跑，高峰结束才跑；手动提问被拒，带 force 才跑。
func TestPeakHoursDeferAlertsAndGateAsk(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 11, 24, 7, 0, 0, 0, time.UTC) // 周二，DeepSeek 的高峰是 06:00 到 10:00
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	wake := make(chan time.Time)
	waits := make(chan time.Duration, 1)
	a, model, srv := newTestApp(t, 20, func(a *app) {
		price, err := llm.PriceOf("deepseek-flash")
		if err != nil {
			t.Fatal(err)
		}
		a.runner.Price = price
		a.cfg.model, a.cfg.peak = "deepseek-flash", peakDefer
		a.now = clock
		a.after = func(d time.Duration) <-chan time.Time { waits <- d; return wake }
	})
	asked := func() int { model.mu.Lock(); defer model.mu.Unlock(); return len(model.questions) }

	if code, _ := post(t, srv.URL+"/alerts", webhookBody); code != http.StatusOK {
		t.Fatalf("webhook status = %d", code)
	}
	// 工作协程收下了这一个并定了闹钟：等到 10:00，也就是 3 小时。
	if d := <-waits; d != 3*time.Hour {
		t.Errorf("wait = %s, want 3h", d)
	}
	if n := asked(); n != 0 {
		t.Fatalf("model was called %d times during peak hours", n)
	}

	code, body := post(t, srv.URL+"/ask", `{"question":"anything wrong?"}`)
	if code != http.StatusConflict || !strings.Contains(body, "2026-11-24T10:00:00Z") {
		t.Errorf("ask during peak = %d %q", code, body)
	}
	if code, body := post(t, srv.URL+"/ask", `{"question":"anything wrong?","force":true}`); code != http.StatusOK || !strings.Contains(body, "reported") {
		t.Errorf("forced ask = %d %q", code, body)
	}
	if n := asked(); n != 1 {
		t.Fatalf("model calls after the forced ask = %d, want 1 (the held alert must still be waiting)", n)
	}

	// 高峰结束：留着的那一个现在跑，问题里写明了它是被推迟的、现在几点。
	mu.Lock()
	now = time.Date(2026, 11, 24, 10, 0, 1, 0, time.UTC)
	mu.Unlock()
	wake <- now
	deadline := time.Now().Add(10 * time.Second)
	for asked() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the held diagnosis did not run after the peak ended")
		}
		time.Sleep(10 * time.Millisecond)
	}
	model.mu.Lock()
	q := model.questions[1]
	model.mu.Unlock()
	if !strings.Contains(q, "MySQLDown") || !strings.Contains(q, "held back during peak pricing hours") || !strings.Contains(q, "2026-11-24T10:00:01Z") {
		t.Errorf("deferred question = %q", q)
	}
	// 低谷：提问不用 force。
	if code, _ := post(t, srv.URL+"/ask", `{"question":"and now?"}`); code != http.StatusOK {
		t.Errorf("ask off-peak = %d", code)
	}
	_ = a
}

// configMapDir 造一个和 kubelet 挂 ConfigMap 时一样的目录：数据在带时间戳的隐藏目录里，..data 指向它，每个键是指向 ..data/<键> 的符号链接。
func configMapDir(t *testing.T, data map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	stamp := filepath.Join(dir, "..2026_12_19_00_00_00.1")
	if err := os.Mkdir(stamp, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Base(stamp), filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
	for k, v := range data {
		if err := os.WriteFile(filepath.Join(stamp, k), []byte(v), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join("..data", k), filepath.Join(dir, k)); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestReadOpsNotes(t *testing.T) {
	t.Run("sorted by key, blank notes dropped, kubelet entries skipped", func(t *testing.T) {
		dir := configMapDir(t, map[string]string{"steady-load": "k6 at 570 req/s\n", "backup": "  nightly backup 19:00 UTC", "empty": " \n"})
		got, err := readOpsNotes(dir)
		if err != nil {
			t.Fatal(err)
		}
		if want := "nightly backup 19:00 UTC\n\nk6 at 570 req/s"; got != want {
			t.Errorf("notes = %q, want %q", got, want)
		}
	})
	t.Run("no directory given or it does not exist", func(t *testing.T) {
		for _, dir := range []string{"", filepath.Join(t.TempDir(), "missing")} {
			if got, err := readOpsNotes(dir); err != nil || got != "" {
				t.Errorf("readOpsNotes(%q) = %q, %v", dir, got, err)
			}
		}
	})
	t.Run("empty ConfigMap", func(t *testing.T) {
		if got, err := readOpsNotes(configMapDir(t, nil)); err != nil || got != "" {
			t.Errorf("notes = %q, %v", got, err)
		}
	})
	t.Run("too long is cut", func(t *testing.T) {
		got, err := readOpsNotes(configMapDir(t, map[string]string{"long": strings.Repeat("备注", maxOpsNotesBytes)}))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) > maxOpsNotesBytes+40 || !strings.HasSuffix(got, "[operator notes truncated]") || !utf8.ValidString(got) {
			t.Errorf("len = %d, valid = %v, tail = %q", len(got), utf8.ValidString(got), got[max(0, len(got)-40):])
		}
	})
}

// 运维备注接在问题后面交给模型，也记进运行记录的问题里；每次诊断现读，所以中途改了下一次就用上。
func TestAskAppendsOpsNotes(t *testing.T) {
	dir := t.TempDir()
	_, model, srv := newTestApp(t, 20, func(a *app) { a.cfg.opsNotesDir = dir })
	lastQuestion := func() string {
		model.mu.Lock()
		defer model.mu.Unlock()
		return model.questions[len(model.questions)-1]
	}
	if _, err := ask(t.Context(), srv.URL, "is anything wrong?", false); err != nil {
		t.Fatal(err)
	}
	if q := lastQuestion(); strings.Contains(q, "Operator notes") {
		t.Errorf("no notes yet, but the question is %q", q)
	}
	if err := os.WriteFile(filepath.Join(dir, "steady-load"), []byte("k6 at 570 req/s until 07:30 UTC"), 0o644); err != nil {
		t.Fatal(err)
	}
	reply, err := ask(t.Context(), srv.URL, "is anything wrong?", false)
	if err != nil {
		t.Fatal(err)
	}
	if q := lastQuestion(); !strings.Contains(q, "Operator notes") || !strings.Contains(q, "k6 at 570 req/s until 07:30 UTC") {
		t.Errorf("question given to the model = %q", q)
	}
	if !strings.Contains(reply.Report, "k6 at 570 req/s until 07:30 UTC") {
		t.Errorf("the recorded question lacks the notes: %q", reply.Report)
	}
}

// 线上编译进去的系统提示就是评测选出来的那一版：改提示词要先在评测里量过，再把两份一起换。
func TestSystemPromptIsTheEvaluatedOne(t *testing.T) {
	evaluated, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "chaos", "eval", "variants", "system-v3.md"))
	if err != nil {
		t.Fatal(err)
	}
	if systemPrompt != string(evaluated) {
		t.Error("cmd/agent/system.md differs from chaos/eval/variants/system-v3.md")
	}
}

func withMCP(a *app) {
	a.mcp = mcpHandler(newMCPServer(a.runner.Tools, nil, a.logger))
}

// /mcp 走 Streamable HTTP：SDK 的客户端能列工具、调工具，用的是登记表里那个工具。
func TestMCPOverHTTP(t *testing.T) {
	_, _, srv := newTestApp(t, 20, withMCP)
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil)
	cs, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: srv.URL + "/mcp", DisableStandaloneSSE: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cs.Close() }()
	tools, err := cs.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(tools.Tools) != 1 || tools.Tools[0].Name != "echo" {
		t.Fatalf("tools = %+v", tools.Tools)
	}
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "echo", Arguments: map[string]any{"query": "up"}})
	if err != nil {
		t.Fatal(err)
	}
	if tc, ok := res.Content[0].(*mcp.TextContent); !ok || res.IsError || tc.Text != `up{job="mysql"} 0` {
		t.Errorf("result = %+v", res)
	}
}

// 无状态：没有可以用 GET 打开的流。网页发起的跨站请求在进到 MCP 之前就被拒绝。
func TestMCPRejectsStreamsAndCrossSiteRequests(t *testing.T) {
	_, _, srv := newTestApp(t, 20, withMCP)
	if code, _ := get(t, srv.URL+"/mcp"); code != http.StatusMethodNotAllowed {
		t.Errorf("GET /mcp: status %d, want 405", code)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/mcp",
		strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	req.Header.Set("Origin", "https://example.invalid")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("cross-site POST /mcp: status %d, want 403", resp.StatusCode)
	}
}

// 没有配 MCP 的 app（a.mcp 是 nil）不挂这个路径。
func TestMCPIsNotMountedWithoutAHandler(t *testing.T) {
	_, _, srv := newTestApp(t, 20)
	if code, _ := post(t, srv.URL+"/mcp", `{}`); code != http.StatusNotFound {
		t.Errorf("POST /mcp: status %d, want 404", code)
	}
}

// agent mcp 在 stdio 上跑同一个 server：给了 Prometheus 的地址就有 prom_* 和概况；客户端关掉输入后正常退出。
func TestMCPCommandOverStdio(t *testing.T) {
	toServer, clientOut := io.Pipe()
	serverOut, toClient := io.Pipe()
	var stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- mcpCmd([]string{"-prometheus-url", "http://127.0.0.1:1"}, toServer, toClient, &stderr)
		_ = toClient.Close()
	}()
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil)
	cs, err := client.Connect(t.Context(), &mcp.IOTransport{Reader: serverOut, Writer: clientOut}, nil)
	if err != nil {
		t.Fatalf("connect: %v\n%s", err, stderr.String())
	}
	tools, err := cs.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	names := make(map[string]bool)
	for _, tl := range tools.Tools {
		names[tl.Name] = true
	}
	if !names["prom_query"] || !names[mcpserver.OverviewTool] || names["loki_query"] {
		t.Errorf("tools = %v", names)
	}
	_ = cs.Close()
	select {
	case code := <-done:
		if code != 0 {
			t.Errorf("exit code %d\n%s", code, stderr.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("agent mcp did not exit after the client closed its side")
	}
}

func TestResourceAttr(t *testing.T) {
	const attrs = "service.version=fb4c21b, k8s.namespace.name=monitoring,k8s.pod.name=agent-0"
	for _, c := range []struct{ attrs, key, want string }{
		{attrs, "service.version", "fb4c21b"},
		{attrs, "k8s.namespace.name", "monitoring"},
		{attrs, "k8s.node.name", ""},
		{attrs, "version", ""},
		{"", "service.version", ""},
		{"service.version", "service.version", ""},
		{"service.version=a,service.version=b", "service.version", "b"},
	} {
		if got := resourceAttr(c.attrs, c.key); got != c.want {
			t.Errorf("resourceAttr(%q, %q) = %q, want %q", c.attrs, c.key, got, c.want)
		}
	}
}
