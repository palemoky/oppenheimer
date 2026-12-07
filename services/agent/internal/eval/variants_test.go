package eval

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

func TestParseManifestRejects(t *testing.T) {
	for _, tc := range []struct{ body, want string }{
		{`{"variants":[{"name":"A","provider":"anthropic","repeats":1,"temperature":1}]}`, "temperature"},
		{`{"variants":[{"name":"A","provider":"anthropic","repeats":1}],"extra":1}`, "extra"},
		{`{"variants":[]}`, "empty"},
		{`{"variants":[{"name":"A-1","provider":"anthropic","repeats":1}]}`, "must match"},
		{`{"variants":[{"name":"","provider":"anthropic","repeats":1}]}`, "must match"},
		{`{"variants":[{"name":"A","repeats":1},{"name":"A","repeats":1}]}`, "duplicate"},
		{`{"variants":[{"name":"A","provider":"anthropic"}]}`, "repeats"},
		{`{"variants":[{"name":"A","provider":"anthropic","repeats":1,"max_turns":-1}]}`, "max_turns"},
	} {
		_, err := ParseManifest([]byte(tc.body))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("ParseManifest(%s) = %v, want an error about %q", tc.body, err, tc.want)
		}
	}
}

func fakeClient(llm.Options) (llm.Client, error) { return &scriptedModel{conc: &concurrency{}}, nil }

func TestPrepare(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "terse.md"), []byte("be terse"), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := ParseManifest([]byte(`{"variants":[
{"name":"A","provider":"deepseek","repeats":1},
{"name":"B","provider":"anthropic","model":"claude-haiku-5-5","system_file":"terse.md","max_turns":7,"repeats":2}]}`))
	if err != nil {
		t.Fatal(err)
	}
	cs, err := Prepare(m, PrepareConfig{
		Dir: dir, DefaultSystem: "default", NewClient: fakeClient,
		Getenv: func(k string) string { return map[string]string{"DEEPSEEK_API_KEY": "d", "ANTHROPIC_API_KEY": "a"}[k] },
	})
	if err != nil {
		t.Fatal(err)
	}
	if cs[0].Model != "deepseek-flash" || cs[0].Runner.System != "default" || cs[0].Runner.Limits.MaxTurns != loop.DefaultLimits().MaxTurns || cs[0].Price.Peak == nil {
		t.Errorf("A = %+v", cs[0])
	}
	if cs[1].Runner.System != "be terse" || cs[1].SystemSHA256 != digest([]byte("be terse")) || cs[1].Runner.Limits.MaxTurns != 7 {
		t.Errorf("B = %+v", cs[1])
	}
}

func TestPrepareFailsAtStartup(t *testing.T) {
	keys := func(string) string { return "k" }
	for _, tc := range []struct {
		body   string
		getenv func(string) string
		want   string
	}{
		{`{"variants":[{"name":"A","provider":"deepseek","repeats":1}]}`, func(string) string { return "" }, "DEEPSEEK_API_KEY"},
		{`{"variants":[{"name":"A","provider":"anthropic","model":"claude-unknown","repeats":1}]}`, keys, "no price"},
		{`{"variants":[{"name":"A","provider":"nope","repeats":1}]}`, keys, "unknown provider"},
		{`{"variants":[{"name":"A","provider":"anthropic","system_file":"missing.md","repeats":1}]}`, keys, "system prompt"},
	} {
		m, err := ParseManifest([]byte(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		_, err = Prepare(m, PrepareConfig{Dir: t.TempDir(), DefaultSystem: "s", Getenv: tc.getenv, NewClient: fakeClient})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("Prepare(%s) = %v, want an error about %q", tc.body, err, tc.want)
		}
	}
}

// namedTool 是只有名字的工具，用来核对每个变体拿到的工具列表。
type namedTool string

func (n namedTool) Def() llm.ToolDef { return llm.ToolDef{Name: string(n), Schema: map[string]any{}} }

func (namedTool) Call(context.Context, jsontext.Value) (tool.Result, error) {
	return tool.Result{}, nil
}

func defNames(r *tool.Registry) []string {
	var names []string
	for _, d := range r.Defs() {
		names = append(names, d.Name)
	}
	return names
}

func TestPrepareToolGroups(t *testing.T) {
	base, err := tool.NewRegistry(namedTool("prom_query"), namedTool("loki_query"))
	if err != nil {
		t.Fatal(err)
	}
	m, err := ParseManifest([]byte(`{"variants":[
{"name":"A","provider":"deepseek","repeats":1},
{"name":"T","provider":"deepseek","tool_groups":["tempo"],"repeats":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	cfg := PrepareConfig{
		DefaultSystem: "s", NewClient: fakeClient, Getenv: func(string) string { return "k" }, Tools: base,
		Groups: map[string][]tool.Tool{"tempo": {namedTool("tempo_trace"), namedTool("tempo_search")}},
	}
	cs, err := Prepare(m, cfg)
	if err != nil {
		t.Fatal(err)
	}
	// 没有 tool_groups 的变体拿到的就是共用的那个注册表：工具定义的列表和顺序一个字节都不变。
	if cs[0].Runner.Tools != base {
		t.Errorf("A: got another registry %v, want the shared base one", defNames(cs[0].Runner.Tools))
	}
	if got, want := defNames(cs[1].Runner.Tools), []string{"loki_query", "prom_query", "tempo_search", "tempo_trace"}; !slices.Equal(got, want) {
		t.Errorf("T: tools = %v, want %v", got, want)
	}
	// 组里的工具和基础工具是同一个实例（排队这类状态在参赛者之间共用）。
	if tl, _ := cs[1].Runner.Tools.Get("prom_query"); tl != tool.Tool(namedTool("prom_query")) {
		t.Errorf("prom_query is not the base tool: %v", tl)
	}

	for _, tc := range []struct{ body, want string }{
		{`{"variants":[{"name":"T","provider":"deepseek","tool_groups":["tempo"],"repeats":1}]}`, `variant T: tool group "tempo" is not provided (provided: []); the "tempo" group needs -tempo-url`},
		{`{"variants":[{"name":"T","provider":"deepseek","tool_groups":["tempo","tempo"],"repeats":1}]}`, `listed twice`},
	} {
		m, err := ParseManifest([]byte(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		cfg := cfg
		if strings.Contains(tc.want, "not provided") {
			cfg.Groups, cfg.GroupHint = nil, `the "tempo" group needs -tempo-url`
		}
		if _, err := Prepare(m, cfg); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("Prepare(%s) = %v, want %q", tc.body, err, tc.want)
		}
	}
}

func TestToolGroupsOmittedFromJSON(t *testing.T) {
	// 变体会原样写进运行记录：没有 tool_groups 时序列化的结果里不能多出这个字段。
	b, err := json.Marshal(Variant{Name: "A", Provider: "deepseek", Repeats: 1})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "tool_groups") {
		t.Errorf("tool_groups is not omitted: %s", b)
	}
}
