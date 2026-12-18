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
{"name":"T","provider":"deepseek","tool_groups":["tempo"],"repeats":1},
{"name":"M","provider":"deepseek","tool_groups":["mysql","tempo"],"repeats":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	cfg := PrepareConfig{
		DefaultSystem: "s", NewClient: fakeClient, Getenv: func(string) string { return "k" }, Tools: base,
		Groups: map[string][]tool.Tool{
			"tempo": {namedTool("tempo_trace"), namedTool("tempo_search")},
			"mysql": {namedTool("mysql_inspect")},
		},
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
	if got, want := defNames(cs[2].Runner.Tools), []string{"loki_query", "mysql_inspect", "prom_query", "tempo_search", "tempo_trace"}; !slices.Equal(got, want) {
		t.Errorf("M: tools = %v, want %v", got, want)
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

// variantTool 是带说明的工具：名字相同、说明不同，用来分出基础工具和组里替换它的那个。
type variantTool struct{ name, desc string }

func (v variantTool) Def() llm.ToolDef {
	return llm.ToolDef{Name: v.name, Description: v.desc, Schema: map[string]any{}}
}

func (variantTool) Call(context.Context, jsontext.Value) (tool.Result, error) {
	return tool.Result{}, nil
}

// 组里和基础工具同名的工具替换基础的那个（istio 组给的是打开了开关的 kube_get）；两个组给同名的工具是错误。
func TestPrepareToolGroupsReplace(t *testing.T) {
	base, err := tool.NewRegistry(namedTool("prom_query"), variantTool{"kube_get", "base"}, variantTool{"kube_describe", "base"})
	if err != nil {
		t.Fatal(err)
	}
	cfg := PrepareConfig{
		DefaultSystem: "s", NewClient: fakeClient, Getenv: func(string) string { return "k" }, Tools: base,
		Groups: map[string][]tool.Tool{
			"tempo": {namedTool("tempo_search"), namedTool("tempo_trace")},
			"istio": {variantTool{"kube_get", "mesh"}, variantTool{"kube_describe", "mesh"}},
			"other": {variantTool{"kube_get", "other"}},
		},
	}
	m, err := ParseManifest([]byte(`{"variants":[
{"name":"A","provider":"deepseek","repeats":1},
{"name":"I","provider":"deepseek","tool_groups":["istio"],"repeats":1},
{"name":"IT","provider":"deepseek","tool_groups":["tempo","istio"],"repeats":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	cs, err := Prepare(m, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if cs[0].Runner.Tools != base {
		t.Error("A: does not get the shared base registry")
	}
	for i, want := range map[int][]string{
		1: {"kube_describe", "kube_get", "prom_query"},
		2: {"kube_describe", "kube_get", "prom_query", "tempo_search", "tempo_trace"},
	} {
		reg := cs[i].Runner.Tools
		if got := defNames(reg); !slices.Equal(got, want) {
			t.Errorf("%s: tools = %v, want %v", cs[i].Name, got, want)
		}
		for _, name := range []string{"kube_get", "kube_describe"} {
			if tl, _ := reg.Get(name); tl.Def().Description != "mesh" {
				t.Errorf("%s: %s is not the istio group's", cs[i].Name, name)
			}
		}
	}
	// 基础注册表本身没有被改。
	if tl, _ := base.Get("kube_get"); tl.Def().Description != "base" {
		t.Error("the base registry was modified")
	}

	m, err = ParseManifest([]byte(`{"variants":[{"name":"X","provider":"deepseek","tool_groups":["istio","other"],"repeats":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Prepare(m, cfg); err == nil || !strings.Contains(err.Error(), `tool groups "istio" and "other" both provide kube_get`) {
		t.Errorf("two groups with the same tool: err = %v", err)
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

func TestPrepareGroupBrief(t *testing.T) {
	brief := func(title string) func(context.Context) []loop.BriefSection {
		return func(context.Context) []loop.BriefSection { return []loop.BriefSection{{Title: title}} }
	}
	cfg := PrepareConfig{
		DefaultSystem: "s", NewClient: fakeClient, Getenv: func(string) string { return "k" },
		Groups: map[string][]tool.Tool{"tempo": {namedTool("tempo_search")}, "podstat": {namedTool("prom_query")}, "other": {namedTool("other")}},
		Brief:  brief("plain"), GroupBrief: map[string]func(context.Context) []loop.BriefSection{"podstat": brief("podstat"), "other": brief("other")},
	}
	m, err := ParseManifest([]byte(`{"variants":[
{"name":"F","provider":"deepseek","brief":true,"tool_groups":["tempo"],"repeats":1},
{"name":"O","provider":"deepseek","brief":true,"tool_groups":["tempo","podstat"],"repeats":1},
{"name":"N","provider":"deepseek","tool_groups":["podstat"],"repeats":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	cs, err := Prepare(m, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"plain", "podstat"} {
		if got := cs[i].Runner.Brief(t.Context())[0].Title; got != want {
			t.Errorf("%s: overview = %s, want %s", cs[i].Name, got, want)
		}
	}
	if cs[2].Runner.Brief != nil {
		t.Error("N: has an overview although brief is off")
	}
	m, err = ParseManifest([]byte(`{"variants":[{"name":"X","provider":"deepseek","brief":true,"tool_groups":["podstat","other"],"repeats":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Prepare(m, cfg); err == nil || !strings.Contains(err.Error(), "both replace the overview") {
		t.Errorf("two groups with an overview: err = %v", err)
	}
}
