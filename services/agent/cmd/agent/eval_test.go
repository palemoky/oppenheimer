package main

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/eval"
	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool/knowledge"
)

func TestEvalDispatch(t *testing.T) {
	for _, tc := range []struct {
		args []string
		code int
		out  string
	}{
		{[]string{"eval"}, 2, "commands:"},
		{[]string{"eval", "help"}, 0, "diagnose"},
		{[]string{"eval", "nope"}, 2, `unknown eval command "nope"`},
		{[]string{"eval", "question"}, 2, "-prometheus-url and -since"},
		{[]string{"eval", "diagnose"}, 2, "-variants, -question-file and -out are required"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(tc.args, &stdout, &stderr); code != tc.code || !strings.Contains(stdout.String()+stderr.String(), tc.out) {
			t.Errorf("run(%v) = %d, output %q; want %d and %q", tc.args, code, stdout.String()+stderr.String(), tc.code, tc.out)
		}
	}
}

// writeKubeconfig 写一个指着本机回环的 kubeconfig。建客户端不会去连它。
func writeKubeconfig(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "kubeconfig")
	const kc = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster: {server: "https://127.0.0.1:6443"}
users:
- name: u
  user: {token: "t"}
contexts:
- name: x
  context: {cluster: c, user: u}
current-context: x
`
	if err := os.WriteFile(path, []byte(kc), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestKubeConfigImpersonate(t *testing.T) {
	path := writeKubeconfig(t)
	c, err := kubeConfig(serveConfig{kubeconfig: path, impersonate: "system:serviceaccount:monitoring:agent"})
	if err != nil {
		t.Fatal(err)
	}
	if c.Impersonate.UserName != "system:serviceaccount:monitoring:agent" {
		t.Errorf("impersonate = %q", c.Impersonate.UserName)
	}
	c, err = kubeConfig(serveConfig{kubeconfig: path})
	if err != nil || c.Impersonate.UserName != "" {
		t.Errorf("without -impersonate: %+v, %v", c.Impersonate, err)
	}
	if _, err := kubeConfig(serveConfig{impersonate: "x"}); err == nil {
		t.Error("-impersonate without a way to reach the apiserver was accepted")
	}
}

// TestEvalToolsKeepTheBase 钉住：给了 -tempo-url、-mysql-instances 时评测的基础工具也不含 tempo_*、mysql_inspect，
// 工具定义的列表和顺序和以前逐字节一样；
// 现有的变体清单（没有 tool_groups）原样准备出来，每个参赛者拿到的都是这个基础注册表。
func TestEvalToolsKeepTheBase(t *testing.T) {
	cfg := serveConfig{
		limits: loop.DefaultLimits(), prometheusURL: "http://prom.test", lokiURL: "http://loki.test", tempoURL: "http://tempo.test",
		lokiMaxInFlight: 4, lokiQueueWait: time.Minute, tempoMaxInFlight: 4, tempoQueueWait: time.Minute,
		hiddenNamespaces: tool.DefaultHiddenNamespaces, hiddenAPIGroups: tool.DefaultHiddenAPIGroups,
		// 端口 1 上没有 MySQL：连接是懒的，建工具不去连。
		mysqlInstances: "mysql-main=127.0.0.1:1", mysqlUser: "agent", mysqlPassword: "pw",
	}
	logger := slog.New(slog.DiscardHandler)
	base, groups, err := evalTools(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	// 引入 tempo 之前，给了 Prometheus 和 Loki 的地址时就是这六个（kube_*、pprof_capture 要 kubeconfig）。
	want := []string{"loki_labels", "loki_query", "prom_alerts", "prom_query", "prom_query_range", "prom_rule"}
	var names []string
	for _, d := range base.Defs() {
		names = append(names, d.Name)
	}
	if !slices.Equal(names, want) {
		t.Errorf("base tools = %v, want %v", names, want)
	}
	noTempo := cfg
	noTempo.tempoURL = ""
	noTempo.mysqlInstances = ""
	ref, err := buildTools(noTempo, logger)
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(base.Defs(), json.Deterministic(true))
	if err != nil {
		t.Fatal(err)
	}
	wantDefs, err := json.Marshal(ref.Defs(), json.Deterministic(true))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, wantDefs) {
		t.Error("the base tool definitions changed when -tempo-url or -mysql-instances is given")
	}
	var group []string
	for _, tl := range groups[tempoGroup] {
		group = append(group, tl.Def().Name)
	}
	if !slices.Equal(group, []string{"tempo_search", "tempo_trace"}) {
		t.Errorf("tempo group = %v", group)
	}
	if g := groups[mysqlGroup]; len(g) != 1 || g[0].Def().Name != "mysql_inspect" {
		t.Errorf("mysql group = %v", g)
	}
	if _, groups, _ := evalTools(noTempo, logger); !slices.Equal(slices.Collect(maps.Keys(groups)), []string{podStatGroup}) {
		t.Errorf("without -tempo-url and -mysql-instances only the podstat group should be provided, got %v", slices.Collect(maps.Keys(groups)))
	}

	// 线上（serve、agent tool）给了地址就登记。
	all, err := buildTools(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := all.Get("tempo_trace"); !ok {
		t.Error("buildTools did not register tempo_trace with -tempo-url")
	}
	if _, ok := all.Get("mysql_inspect"); !ok {
		t.Error("buildTools did not register mysql_inspect with -mysql-instances")
	}

	path := filepath.Join("..", "..", "..", "..", "chaos", "eval", "variants", "r1-v1.json")
	manifest, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	m, err := eval.ParseManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	cs, err := eval.Prepare(m, eval.PrepareConfig{
		Dir: filepath.Dir(path), DefaultSystem: systemPrompt, Tools: base, Groups: groups,
		Getenv:    func(string) string { return "k" },
		Brief:     func(context.Context) []loop.BriefSection { return nil },
		NewClient: func(llm.Options) (llm.Client, error) { return nil, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cs {
		if c.Runner.Tools != base {
			t.Errorf("variant %s does not get the base registry", c.Name)
		}
	}
}

// TestIstioGroup 钉住 -kube-mesh-kinds 的接线：线上（buildTools）打开时 kube_get 认 Istio 的资源，关着时和以前一样；
// 评测的基础工具永远关着，打开的版本在 "istio" 组里，点了它的变体用组里的替换同名的基础工具。
func TestIstioGroup(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	cfg := serveConfig{limits: loop.DefaultLimits(), kubeconfig: writeKubeconfig(t), kubeMeshKinds: true}
	description := func(r *tool.Registry, name string) string {
		t.Helper()
		tl, ok := r.Get(name)
		if !ok {
			t.Fatalf("%s is not registered", name)
		}
		return tl.Def().Description
	}

	on, err := buildTools(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	off := cfg
	off.kubeMeshKinds = false
	ref, err := buildTools(off, logger)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(description(on, "kube_get"), "VirtualService") || strings.Contains(description(ref, "kube_get"), "VirtualService") {
		t.Error("-kube-mesh-kinds does not switch the Istio kinds in buildTools")
	}

	base, groups, err := evalTools(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(base.Defs(), json.Deterministic(true))
	want, _ := json.Marshal(ref.Defs(), json.Deterministic(true))
	if !bytes.Equal(got, want) {
		t.Error("the eval base tools changed with -kube-mesh-kinds")
	}
	var names []string
	for _, tl := range groups[istioGroup] {
		names = append(names, tl.Def().Name)
	}
	if !slices.Equal(names, []string{"kube_get", "kube_describe", "kube_events", "kube_logs"}) {
		t.Errorf("istio group = %v", names)
	}

	m, err := eval.ParseManifest([]byte(`{"variants":[
{"name":"A","provider":"deepseek","repeats":1},
{"name":"I","provider":"deepseek","tool_groups":["istio"],"repeats":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	cs, err := eval.Prepare(m, eval.PrepareConfig{
		DefaultSystem: systemPrompt, Tools: base, Groups: groups, GroupHint: groupHint,
		Getenv: func(string) string { return "k" }, NewClient: func(llm.Options) (llm.Client, error) { return nil, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if cs[0].Runner.Tools != base {
		t.Error("a variant without tool_groups does not get the base registry")
	}
	toolNames := func(r *tool.Registry) []string {
		var out []string
		for _, d := range r.Defs() {
			out = append(out, d.Name)
		}
		return out
	}
	if got, want := toolNames(cs[1].Runner.Tools), toolNames(base); !slices.Equal(got, want) {
		t.Errorf("istio variant tools = %v, want the base names %v", got, want)
	}
	if !strings.Contains(description(cs[1].Runner.Tools, "kube_describe"), "Istio") {
		t.Error("the istio variant's kube_describe does not read the Istio kinds")
	}

	// 没有 Kubernetes 的连接方式时不提供这个组，点了它的报错带着提示。
	_, groups, err = evalTools(serveConfig{limits: loop.DefaultLimits()}, logger)
	if err != nil {
		t.Fatal(err)
	}
	m, _ = eval.ParseManifest([]byte(`{"variants":[{"name":"I","provider":"deepseek","tool_groups":["istio"],"repeats":1}]}`))
	_, err = eval.Prepare(m, eval.PrepareConfig{
		DefaultSystem: systemPrompt, Groups: groups, GroupHint: groupHint,
		Getenv: func(string) string { return "k" }, NewClient: func(llm.Options) (llm.Client, error) { return nil, nil },
	})
	if err == nil || !strings.Contains(err.Error(), `the "istio" group needs -kubeconfig or -in-cluster`) {
		t.Errorf("istio group without a cluster: %v", err)
	}
}

// TestMySQLGroup 钉住 mysql_inspect 的接线：给了实例没有密码是启动时的错误，说清楚缺哪个环境变量；
// 实例写错是错误；点了 "mysql" 组的变体在基础工具之外多一个 mysql_inspect，没点的拿到的仍是基础注册表。
func TestMySQLGroup(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	cfg := serveConfig{limits: loop.DefaultLimits(), prometheusURL: "http://prom.test", mysqlInstances: "mysql-main=127.0.0.1:1", mysqlUser: "agent"}
	if _, err := buildTools(cfg, logger); err == nil || !strings.Contains(err.Error(), "MYSQL_AGENT_PASSWORD") {
		t.Errorf("instances without a password: %v", err)
	}
	if _, _, err := evalTools(cfg, logger); err == nil || !strings.Contains(err.Error(), "MYSQL_AGENT_PASSWORD") {
		t.Errorf("eval: instances without a password: %v", err)
	}
	bad := cfg
	bad.mysqlPassword, bad.mysqlInstances = "pw", "mysql-main"
	if _, err := buildTools(bad, logger); err == nil || !strings.Contains(err.Error(), "-mysql-instances") {
		t.Errorf("malformed instances: %v", err)
	}

	cfg.mysqlPassword = "pw"
	base, groups, err := evalTools(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := base.Get("mysql_inspect"); ok {
		t.Error("mysql_inspect is in the eval base tools")
	}
	m, err := eval.ParseManifest([]byte(`{"variants":[
{"name":"A","provider":"deepseek","repeats":1},
{"name":"M","provider":"deepseek","tool_groups":["mysql"],"repeats":1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	cs, err := eval.Prepare(m, eval.PrepareConfig{
		DefaultSystem: systemPrompt, Tools: base, Groups: groups, GroupHint: groupHint,
		Getenv: func(string) string { return "k" }, NewClient: func(llm.Options) (llm.Client, error) { return nil, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if cs[0].Runner.Tools != base {
		t.Error("a variant without tool_groups does not get the base registry")
	}
	var names []string
	for _, d := range cs[1].Runner.Tools.Defs() {
		names = append(names, d.Name)
	}
	if want := []string{"mysql_inspect", "prom_alerts", "prom_query", "prom_query_range", "prom_rule"}; !slices.Equal(names, want) {
		t.Errorf("mysql variant tools = %v, want %v", names, want)
	}

	// 没有给实例时不提供这个组，点了它的报错带着提示。
	_, groups, err = evalTools(serveConfig{limits: loop.DefaultLimits()}, logger)
	if err != nil {
		t.Fatal(err)
	}
	m, _ = eval.ParseManifest([]byte(`{"variants":[{"name":"M","provider":"deepseek","tool_groups":["mysql"],"repeats":1}]}`))
	_, err = eval.Prepare(m, eval.PrepareConfig{
		DefaultSystem: systemPrompt, Groups: groups, GroupHint: groupHint,
		Getenv: func(string) string { return "k" }, NewClient: func(llm.Options) (llm.Client, error) { return nil, nil },
	})
	if err == nil || !strings.Contains(err.Error(), `the "mysql" group needs -mysql-instances and $MYSQL_AGENT_PASSWORD`) {
		t.Errorf("mysql group without instances: %v", err)
	}
}

// TestKnowledgeGroup 钉住 knowledge_* 的接线：点了组的变体多两个工具，没点的仍是基础注册表；
// 语料里有场景编号或答案标注时评测不启动。
func TestKnowledgeGroup(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	write := func(body string) string {
		root := t.TempDir()
		dir := filepath.Join(root, "docs", "runbooks")
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
		md := "# 磁盘快满\n\n## 先看什么\n\n" + body + "，看清楚是哪个目录在涨，再决定先清理哪一部分的数据，不要直接删。\n\n" +
			"## 怎么人为触发它\n\n照 s014 的办法写满它，这一节不应该被载入，载入了下面的检查就会报错，用例也就过不了。\n"
		if err := os.WriteFile(filepath.Join(dir, "disk.md"), []byte(md), 0o600); err != nil {
			t.Fatal(err)
		}
		return root
	}
	cfg := serveConfig{
		limits: loop.DefaultLimits(), prometheusURL: "http://prom.test",
		knowledgeDir: write("用 df 看"), knowledgeExclude: "历史, 怎么人为触发它",
	}
	base, groups, err := evalTools(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tl := range groups[knowledgeGroup] {
		names = append(names, tl.Def().Name)
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{knowledge.ReadName, knowledge.SearchName}) {
		t.Errorf("knowledge group = %v", names)
	}
	if _, ok := base.Get(knowledge.SearchName); ok {
		t.Error("knowledge_search is in the eval base tools")
	}
	online, err := buildTools(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := online.Get(knowledge.ReadName); !ok {
		t.Error("serve does not register knowledge_read")
	}

	for _, body := range []string{"见s014的记录", "见 r20261124-105613-f5f7", "在 chaos/scenarios 里", "评测用标注"} {
		bad := cfg
		bad.knowledgeDir = write(body)
		if _, _, err := evalTools(bad, logger); err == nil || !strings.Contains(err.Error(), "mentions an evaluation scenario") {
			t.Errorf("%s: err = %v", body, err)
		}
		if _, err := buildTools(bad, logger); err != nil {
			t.Errorf("%s: serve must accept the full docs: %v", body, err)
		}
	}
	// 现在的 docs/ 一定要被拒绝：这正是最容易指错的目录。
	live := cfg
	live.knowledgeDir = filepath.Join("..", "..", "..", "..")
	if _, _, err := evalTools(live, logger); err == nil || !strings.Contains(err.Error(), "mentions an evaluation scenario") {
		t.Errorf("the current docs are accepted for an evaluation: %v", err)
	}
}

// 没有点 podstat 组的变体看不到这些指标（R3 的对照靠它），点了的看得到，工具定义两边一样；线上不隐藏。
func TestPodStatGroup(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		result := ""
		if strings.Contains(r.FormValue("query"), podStatMetrics) {
			result = `{"metric":{"pod":"order-1"},"value":[1795489200,"1"]}`
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[` + result + `]}}`))
	}))
	t.Cleanup(srv.Close)
	cfg := serveConfig{limits: loop.DefaultLimits(), prometheusURL: srv.URL}
	logger := slog.New(slog.DiscardHandler)
	base, groups, err := evalTools(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	online, err := buildTools(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	sees := func(tl tool.Tool) bool {
		res, err := tl.Call(t.Context(), jsontext.Value(`{"query":"sum by (pod) (podstat_tcp_out_segs_total)"}`))
		if err != nil {
			t.Fatal(err)
		}
		return strings.Contains(res.Text, "order-1")
	}
	var names []string
	for _, tl := range groups[podStatGroup] {
		names = append(names, tl.Def().Name)
		b, _ := base.Get(tl.Def().Name)
		if b.Def().Description != tl.Def().Description {
			t.Errorf("%s: the definition gives the group away", tl.Def().Name)
		}
	}
	if !slices.Equal(names, []string{"prom_query", "prom_query_range"}) {
		t.Fatalf("podstat group = %v", names)
	}
	inBase, _ := base.Get("prom_query")
	inOnline, _ := online.Get("prom_query")
	if sees(inBase) {
		t.Error("the base prom_query sees podstat metrics")
	}
	if !sees(groups[podStatGroup][0]) || !sees(inOnline) {
		t.Error("the podstat group or the online prom_query does not see podstat metrics")
	}

	if err := checkPodStat(t.Context(), srv.URL); err != nil {
		t.Errorf("checkPodStat with data: %v", err)
	}
	empty := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
	}))
	t.Cleanup(empty.Close)
	if err := checkPodStat(t.Context(), empty.URL); err == nil || !strings.Contains(err.Error(), "is the exporter deployed") {
		t.Errorf("checkPodStat without data: %v", err)
	}
}
