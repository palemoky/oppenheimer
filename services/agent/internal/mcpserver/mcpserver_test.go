package mcpserver

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

// fakeTool 的行为由 call 决定。
type fakeTool struct {
	name string
	call func(ctx context.Context, input jsontext.Value) (tool.Result, error)
}

func (f fakeTool) Def() llm.ToolDef {
	return llm.ToolDef{
		Name: f.name, Description: "fake " + f.name,
		Schema: map[string]any{"type": "object", "properties": map[string]any{"query": map[string]any{"type": "string"}}},
	}
}

func (f fakeTool) Call(ctx context.Context, input jsontext.Value) (tool.Result, error) {
	return f.call(ctx, input)
}

type recorded struct{ name, result string }

type calls struct {
	mu   sync.Mutex
	seen []recorded
}

func (c *calls) record(_ context.Context, name, result string, _ time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen = append(c.seen, recorded{name, result})
}

func (c *calls) results() []recorded {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]recorded(nil), c.seen...)
}

// connect 用内存里的一对传输把一个客户端接到 server 上。
func connect(t *testing.T, cfg Config, tools ...tool.Tool) *mcp.ClientSession {
	t.Helper()
	reg, err := tool.NewRegistry(tools...)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Tools = reg
	serverSide, clientSide := mcp.NewInMemoryTransports()
	ss, err := New(cfg).Connect(t.Context(), serverSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil).Connect(t.Context(), clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cs.Close()
		_ = ss.Wait()
	})
	return cs
}

func text(t *testing.T, res *mcp.CallToolResult) string {
	t.Helper()
	if len(res.Content) != 1 {
		t.Fatalf("content has %d parts, want 1", len(res.Content))
	}
	tc, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("content is %T, want text", res.Content[0])
	}
	return tc.Text
}

func ok(text string) func(context.Context, jsontext.Value) (tool.Result, error) {
	return func(context.Context, jsontext.Value) (tool.Result, error) {
		return tool.Result{Text: text, Raw: []byte(`{"raw":"must not reach the client"}`)}, nil
	}
}

func TestListToolsMirrorsTheRegistry(t *testing.T) {
	cs := connect(t, Config{Overview: func(context.Context) []loop.BriefSection { return nil }},
		fakeTool{name: "prom_query", call: ok("")}, fakeTool{name: "loki_query", call: ok("")})
	res, err := cs.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tl := range res.Tools {
		names = append(names, tl.Name)
		if tl.Annotations == nil || !tl.Annotations.ReadOnlyHint || tl.Annotations.OpenWorldHint == nil || *tl.Annotations.OpenWorldHint {
			t.Errorf("%s: annotations = %+v, want read-only and closed-world", tl.Name, tl.Annotations)
		}
		schema, _ := tl.InputSchema.(map[string]any)
		if schema["type"] != "object" {
			t.Errorf("%s: input schema = %v", tl.Name, tl.InputSchema)
		}
		if tl.Name != OverviewTool {
			if tl.Description != "fake "+tl.Name {
				t.Errorf("%s: description = %q", tl.Name, tl.Description)
			}
			if props, _ := schema["properties"].(map[string]any); props["query"] == nil {
				t.Errorf("%s: the tool's own schema did not come through: %v", tl.Name, schema)
			}
		}
	}
	if got, want := strings.Join(names, " "), "loki_query prom_query "+OverviewTool; got != want {
		t.Errorf("tools = %q, want %q", got, want)
	}
}

func TestOverviewIsNotListedWithoutOne(t *testing.T) {
	cs := connect(t, Config{}, fakeTool{name: "prom_query", call: ok("")})
	res, err := cs.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Tools) != 1 || res.Tools[0].Name != "prom_query" {
		t.Errorf("tools = %+v", res.Tools)
	}
}

func TestCallPassesArgumentsAndReturnsOnlyTheTrimmedText(t *testing.T) {
	var got string
	var rec calls
	cs := connect(t, Config{OnCall: rec.record}, fakeTool{name: "prom_query", call: func(_ context.Context, input jsontext.Value) (tool.Result, error) {
		got = string(input)
		return tool.Result{Text: strings.Repeat("x", tool.MaxResultBytes+100), Raw: []byte("raw")}, nil
	}})
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "prom_query", Arguments: map[string]any{"query": "up"}})
	if err != nil {
		t.Fatal(err)
	}
	if got != `{"query":"up"}` {
		t.Errorf("tool got %s", got)
	}
	out := text(t, res)
	if res.IsError || !strings.Contains(out, "[truncated:") || len(out) > tool.MaxResultBytes+200 || res.StructuredContent != nil {
		t.Errorf("isError = %v, len = %d, structured = %v", res.IsError, len(out), res.StructuredContent)
	}
	if got := rec.results(); len(got) != 1 || got[0] != (recorded{"prom_query", loop.CallOK}) {
		t.Errorf("recorded = %v", got)
	}
}

func TestCallWithoutArgumentsGetsAnEmptyObject(t *testing.T) {
	var got string
	cs := connect(t, Config{}, fakeTool{name: "prom_alerts", call: func(_ context.Context, input jsontext.Value) (tool.Result, error) {
		got = string(input)
		return tool.Result{Text: "none"}, nil
	}})
	if _, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "prom_alerts"}); err != nil {
		t.Fatal(err)
	}
	if got != `{}` {
		t.Errorf("tool got %q", got)
	}
}

// 工具的错误是结果的一部分（isError），客户端的模型看得见；不是协议错误。
func TestToolErrorsComeBackInTheResult(t *testing.T) {
	var rec calls
	cs := connect(t, Config{OnCall: rec.record, ToolTimeout: 50 * time.Millisecond},
		fakeTool{name: "bad_input", call: func(context.Context, jsontext.Value) (tool.Result, error) {
			return tool.Result{}, errors.New(`"query" is required`)
		}},
		fakeTool{name: "slow", call: func(ctx context.Context, _ jsontext.Value) (tool.Result, error) {
			<-ctx.Done()
			return tool.Result{}, ctx.Err()
		}},
		fakeTool{name: "self_timed", call: func(context.Context, jsontext.Value) (tool.Result, error) {
			return tool.Result{}, &tool.TimeoutError{After: 15 * time.Second}
		}},
		fakeTool{name: "crash", call: func(context.Context, jsontext.Value) (tool.Result, error) { panic("boom") }},
	)
	for _, tc := range []struct{ name, want, result string }{
		{"bad_input", `Error: "query" is required`, loop.CallError},
		{"slow", "Timed out after 50ms", loop.CallTimeout},
		{"self_timed", "Timed out after 15s", loop.CallTimeout},
		{"crash", "Error: tool crashed: boom", loop.CallError},
	} {
		res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: tc.name})
		if err != nil {
			t.Fatalf("%s: protocol error %v", tc.name, err)
		}
		if out := text(t, res); !res.IsError || !strings.HasPrefix(out, tc.want) {
			t.Errorf("%s: isError = %v, text = %q", tc.name, res.IsError, out)
		}
	}
	got := rec.results()
	if len(got) != 4 || got[0].result != loop.CallError || got[1].result != loop.CallTimeout || got[2].result != loop.CallTimeout || got[3].result != loop.CallError {
		t.Errorf("recorded = %v", got)
	}
	// 没登记的工具是协议错误。
	if _, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "kubectl_delete"}); err == nil {
		t.Error("calling an unknown tool did not fail")
	}
}

// 名额占满时后来的调用排队，排不到就回“忙”、不执行；名额空出来之后照常。
func TestCallsBeyondTheLimitQueueThenReportBusy(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var ran int
	var mu sync.Mutex
	var rec calls
	cs := connect(t, Config{MaxInFlight: 1, QueueWait: 50 * time.Millisecond, ToolTimeout: 10 * time.Second, OnCall: rec.record},
		fakeTool{name: "hold", call: func(context.Context, jsontext.Value) (tool.Result, error) {
			close(entered)
			<-release
			return tool.Result{Text: "held"}, nil
		}},
		fakeTool{name: "quick", call: func(context.Context, jsontext.Value) (tool.Result, error) {
			mu.Lock()
			ran++
			mu.Unlock()
			return tool.Result{Text: "quick"}, nil
		}},
	)
	held := make(chan *mcp.CallToolResult, 1)
	go func() {
		res, err := cs.CallTool(context.WithoutCancel(t.Context()), &mcp.CallToolParams{Name: "hold"})
		if err != nil {
			t.Error(err)
		}
		held <- res
	}()
	<-entered
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "quick"})
	if err != nil {
		t.Fatal(err)
	}
	if out := text(t, res); !res.IsError || !strings.HasPrefix(out, "Busy: 1 tool calls are already running") {
		t.Errorf("isError = %v, text = %q", res.IsError, out)
	}
	mu.Lock()
	if ran != 0 {
		t.Errorf("the busy call was executed %d times", ran)
	}
	mu.Unlock()
	close(release)
	if res := <-held; res == nil || text(t, res) != "held" {
		t.Errorf("held call = %+v", res)
	}
	res, err = cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "quick"})
	if err != nil {
		t.Fatal(err)
	}
	if res.IsError || text(t, res) != "quick" {
		t.Errorf("after the slot was freed: %+v", res)
	}
	var busy int
	for _, r := range rec.results() {
		if r.result == CallBusy {
			busy++
		}
	}
	if busy != 1 {
		t.Errorf("recorded = %v, want exactly one busy", rec.results())
	}
}

func TestOverview(t *testing.T) {
	sections := []loop.BriefSection{
		{Title: "Alerts", Text: "only Watchdog is firing", Raw: []byte("raw")},
		{Title: "Recent changes", Text: "kubernetes is not configured", Failed: true},
	}
	cs := connect(t, Config{Overview: func(context.Context) []loop.BriefSection { return sections }})
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: OverviewTool})
	if err != nil {
		t.Fatal(err)
	}
	out := text(t, res)
	for _, want := range []string{"## Alerts\nonly Watchdog is firing", "## Recent changes (this section failed", "kubernetes is not configured", "does not mean nothing is wrong"} {
		if !strings.Contains(out, want) {
			t.Errorf("overview lacks %q:\n%s", want, out)
		}
	}
	if res.IsError || strings.Contains(out, "raw") {
		t.Errorf("isError = %v, text = %q", res.IsError, out)
	}

	sections = nil
	res, err = cs.CallTool(t.Context(), &mcp.CallToolParams{Name: OverviewTool})
	if err != nil {
		t.Fatal(err)
	}
	if !res.IsError {
		t.Errorf("an empty overview is not an error: %q", text(t, res))
	}
}

// schema 里没写 type 的工具也能登记（SDK 对这种 schema 会 panic），原来的 map 不被改动。
func TestSchemaWithoutTypeIsStillRegistered(t *testing.T) {
	for _, schema := range []map[string]any{nil, {}, {"properties": map[string]any{}}} {
		got := objectSchema(schema)
		if got["type"] != "object" {
			t.Errorf("objectSchema(%v) = %v", schema, got)
		}
		if _, changed := schema["type"]; changed {
			t.Errorf("the tool's own schema was modified: %v", schema)
		}
	}
	bare := bareTool{}
	cs := connect(t, Config{}, bare)
	res, err := cs.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if schema, _ := res.Tools[0].InputSchema.(map[string]any); len(res.Tools) != 1 || schema["type"] != "object" {
		t.Errorf("tools = %+v", res.Tools)
	}
}

type bareTool struct{}

func (bareTool) Def() llm.ToolDef { return llm.ToolDef{Name: "bare", Schema: map[string]any{}} }
func (bareTool) Call(context.Context, jsontext.Value) (tool.Result, error) {
	return tool.Result{}, nil
}
