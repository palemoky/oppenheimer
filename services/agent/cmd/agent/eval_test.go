package main

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"log/slog"
	"maps"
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

func TestKubeConfigImpersonate(t *testing.T) {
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

// TestEvalToolsKeepTheBase 钉住：给了 -tempo-url 时评测的基础工具也不含 tempo_*，工具定义的列表和顺序和以前逐字节一样；
// 现有的变体清单（没有 tool_groups）原样准备出来，每个参赛者拿到的都是这个基础注册表。
func TestEvalToolsKeepTheBase(t *testing.T) {
	cfg := serveConfig{
		limits: loop.DefaultLimits(), prometheusURL: "http://prom.test", lokiURL: "http://loki.test", tempoURL: "http://tempo.test",
		lokiMaxInFlight: 4, lokiQueueWait: time.Minute, tempoMaxInFlight: 4, tempoQueueWait: time.Minute,
		hiddenNamespaces: tool.DefaultHiddenNamespaces, hiddenAPIGroups: tool.DefaultHiddenAPIGroups,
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
		t.Error("the base tool definitions changed when -tempo-url is given")
	}
	var group []string
	for _, tl := range groups[tempoGroup] {
		group = append(group, tl.Def().Name)
	}
	if !slices.Equal(group, []string{"tempo_search", "tempo_trace"}) {
		t.Errorf("tempo group = %v", group)
	}
	if _, groups, _ := evalTools(noTempo, logger); len(groups) != 0 {
		t.Errorf("without -tempo-url no group should be provided, got %v", slices.Collect(maps.Keys(groups)))
	}

	// 线上（serve、agent tool）给了地址就登记。
	all, err := buildTools(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := all.Get("tempo_trace"); !ok {
		t.Error("buildTools did not register tempo_trace with -tempo-url")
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
