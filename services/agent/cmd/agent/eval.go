package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/palemoky/oppenheimer/pkg/logx"
	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/services/agent/internal/eval"
	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool/kube"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool/prom"
)

// evalCommand 是 agent eval 的一个子命令。加一个子命令就是在 evalCommands 里加一项。
type evalCommand struct {
	name    string
	summary string
	run     func(args []string, stdout, stderr io.Writer) int
}

var evalCommands = []evalCommand{
	{"question", "decide the question for one fault experiment and write trigger.json", evalQuestionCmd},
	{"diagnose", "run every variant's contestants concurrently on that question", evalDiagnoseCmd},
	{"judge", "grade the reports of one evaluation pass against the scenarios' truth", evalJudgeCmd},
	{"agree", "check the judge against reference labels", evalAgreeCmd},
	{"report", "summarize one judged evaluation pass (aggregates only, no scenario content)", evalReportCmd},
}

func evalUsage() string {
	var b strings.Builder
	b.WriteString("usage: agent eval <command> [flags]\n\ncommands:\n")
	for _, c := range evalCommands {
		fmt.Fprintf(&b, "  %-9s %s\n", c.name, c.summary)
	}
	return b.String()
}

// evalCmd 分发 agent eval 的子命令。评测在本机跑，不调 otelx.Setup：评测的次数不进线上 Agent 的指标。
func evalCmd(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, evalUsage())
		return 2
	}
	for _, c := range evalCommands {
		if c.name == args[0] {
			return c.run(args[1:], stdout, stderr)
		}
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Fprint(stdout, evalUsage())
		return 0
	}
	fmt.Fprintf(stderr, "unknown eval command %q\n\n%s", args[0], evalUsage())
	return 2
}

func evalQuestionCmd(args []string, stdout, stderr io.Writer) int {
	var (
		promURL, since, report, out, hidden string
		wait, poll, pendingWait             time.Duration
	)
	fs := flag.NewFlagSet("eval question", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&promURL, "prometheus-url", os.Getenv("PROMETHEUS_URL"), "Prometheus base URL (default $PROMETHEUS_URL)")
	fs.StringVar(&since, "since", "", "when the fault was injected (RFC3339); alerts active before it are ignored")
	fs.DurationVar(&wait, "wait", 4*time.Minute, "how long to wait for an alert before falling back to -report or the routine check")
	fs.DurationVar(&pendingWait, "pending-wait", 6*time.Minute,
		"after -wait, keep waiting this much longer while an alert that appeared after -since is still pending; 0 turns it off")
	fs.DurationVar(&poll, "poll", 15*time.Second, "how often to read the Prometheus alerts")
	fs.StringVar(&report, "report", "", "one-sentence report to ask about when no alert fires (empty: the routine check question)")
	fs.StringVar(&out, "out", "trigger.json", "where to write trigger.json")
	fs.StringVar(&hidden, "hidden-namespaces", tool.DefaultHiddenNamespaces,
		"comma-separated namespaces whose alerts are ignored (the fault injection tooling); empty hides none")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	sinceAt, err := time.Parse(time.RFC3339, since)
	if err != nil || promURL == "" {
		fmt.Fprintln(stderr, "eval question: -prometheus-url and -since (RFC3339) are required")
		return 2
	}
	logger := logx.New(serviceName, stderr, logx.ParseLevel(os.Getenv(logx.LevelEnv)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	promCfg := prom.Config{BaseURL: promURL, HTTP: &http.Client{}, Hidden: tool.NewHidden(hidden, "")}
	tr, err := eval.DecideQuestion(ctx, eval.QuestionConfig{
		Since: sinceAt, Wait: wait, PendingWait: pendingWait, Poll: poll, Report: report, Logger: logger,
		Alerts: func(ctx context.Context) ([]prom.Alert, error) { return prom.Alerts(ctx, promCfg) },
	})
	if err != nil {
		fmt.Fprintln(stderr, "eval question:", err)
		return 1
	}
	if err := eval.WriteTrigger(out, tr); err != nil {
		fmt.Fprintln(stderr, "eval question:", err)
		return 1
	}
	fmt.Fprintf(stdout, "source: %s (%d alerts), written to %s\n\n%s\n", tr.Source, len(tr.Alerts), out, tr.Question)
	return 0
}

func evalDiagnoseCmd(args []string, stdout, stderr io.Writer) int {
	var (
		cfg                                      serveConfig
		variantsPath, questionPath, out, faultAt string
		opsNotesPath                             string
		concurrency                              int
		maxTotal                                 float64
		force                                    bool
	)
	fs := flag.NewFlagSet("eval diagnose", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&variantsPath, "variants", "", "variants manifest (JSON)")
	fs.StringVar(&questionPath, "question-file", "", "trigger.json written by agent eval question")
	fs.StringVar(&out, "out", "", "output directory: one run directory per contestant plus diagnose.json")
	fs.IntVar(&concurrency, "concurrency", 9, "how many runs may be in flight at once")
	fs.Float64Var(&maxTotal, "max-total-cost", 10, "USD: stop starting runs once the finished ones cost this much in total")
	fs.StringVar(&faultAt, "fault-ends-at", "", "when the fault ends (RFC3339); records per run whether it ended before that")
	fs.BoolVar(&force, "force", false, "run even during a model's peak pricing hours")
	fs.StringVar(&opsNotesPath, "ops-notes-file", "",
		"file with the operator notes (planned activity such as a running load test); appended to the question of variants with ops_notes")
	fs.IntVar(&cfg.lokiMaxInFlight, "loki-max-inflight", 4, "how many Loki requests all contestants together may have in flight; 0 means no limit")
	fs.DurationVar(&cfg.lokiQueueWait, "loki-queue-wait", 2*time.Minute, "how long a Loki request may wait in that queue")
	fs.IntVar(&cfg.tempoMaxInFlight, "tempo-max-inflight", 4,
		"how many Tempo requests all contestants together may have in flight (the tempo tool group, only with -tempo-url); 0 means no limit")
	fs.DurationVar(&cfg.tempoQueueWait, "tempo-queue-wait", 2*time.Minute, "how long a Tempo request may wait in that queue")
	cfg.limits = loop.DefaultLimits()
	toolFlags(fs, &cfg)
	fs.DurationVar(&cfg.pprofCPUWait, "pprof-cpu-wait", 2*time.Minute,
		"how long a contestant's CPU profile waits for another contestant's CPU profile of the same pod to finish")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if variantsPath == "" || questionPath == "" || out == "" {
		fmt.Fprintln(stderr, "eval diagnose: -variants, -question-file and -out are required")
		return 2
	}
	var faultEnds time.Time
	if faultAt != "" {
		t, err := time.Parse(time.RFC3339, faultAt)
		if err != nil {
			fmt.Fprintln(stderr, "eval diagnose: -fault-ends-at:", err)
			return 2
		}
		faultEnds = t
	}
	logger := logx.New(serviceName, stderr, logx.ParseLevel(os.Getenv(logx.LevelEnv)))
	fail := func(err error) int {
		fmt.Fprintln(stderr, "eval diagnose:", err)
		return 1
	}

	manifest, err := os.ReadFile(variantsPath)
	if err != nil {
		return fail(err)
	}
	m, err := eval.ParseManifest(manifest)
	if err != nil {
		return fail(err)
	}
	tr, err := eval.ReadTrigger(questionPath)
	if err != nil {
		return fail(err)
	}
	// 客户端各建一份、所有参赛者共用：注册表建好之后只读，每次运行的状态在 loop 给的 tool.Scope 里。
	tools, groups, err := evalTools(cfg, logger)
	if err != nil {
		return fail(fmt.Errorf("tools: %w", err))
	}
	cfg.podStat = false
	briefFn, err := buildBrief(cfg)
	if err != nil {
		return fail(fmt.Errorf("overview: %w", err))
	}
	cfg.podStat = true
	podStatBrief, err := buildBrief(cfg)
	if err != nil {
		return fail(fmt.Errorf("overview: %w", err))
	}
	var opsNotes string
	if opsNotesPath != "" {
		b, err := os.ReadFile(opsNotesPath)
		if err != nil {
			return fail(fmt.Errorf("operator notes: %w", err))
		}
		opsNotes = string(b)
	}
	contestants, err := eval.Prepare(m, eval.PrepareConfig{
		Dir: filepath.Dir(variantsPath), DefaultSystem: systemPrompt, Tools: tools, Brief: briefFn,
		Groups: groups, GroupHint: groupHint,
		GroupBrief: map[string]func(context.Context) []loop.BriefSection{podStatGroup: podStatBrief},
	})
	if err != nil {
		return fail(err)
	}
	sha := sha256.Sum256(manifest)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if slices.ContainsFunc(m.Variants, func(v eval.Variant) bool { return slices.Contains(v.ToolGroups, podStatGroup) }) {
		if err := checkPodStat(ctx, cfg.prometheusURL); err != nil {
			return fail(err)
		}
	}
	sum, err := eval.Diagnose(ctx, eval.DiagnoseConfig{
		Out: out, Question: tr.Question, OpsNotes: opsNotes, Contestants: contestants, VariantsSHA256: hex.EncodeToString(sha[:]),
		Concurrency: concurrency, MaxTotalCost: maxTotal, FaultEndsAt: faultEnds, Force: force,
		Version: version(), Logger: logger,
	})
	if sum == nil {
		return fail(err)
	}
	if werr := eval.WriteTable(stdout, sum); werr != nil {
		logger.Warn("print table failed", "error", werr)
	}
	if err != nil {
		return fail(err)
	}
	if !sum.Reported() {
		fmt.Fprintln(stderr, "eval diagnose: no run submitted a report")
		return 1
	}
	return 0
}

// tempoGroup 是评测里 tempo_* 两个工具的组名（变体清单的 tool_groups）。
const tempoGroup = "tempo"

// istioGroup 是评测里打开了 Istio 资源的 kube_* 工具的组名（变体清单的 tool_groups）。组里的工具和基础工具同名，
// 点了它的变体用组里的替换基础的那几个（eval.PrepareConfig.Groups）。
const istioGroup = "istio"

// mysqlGroup 是评测里 mysql_inspect 的组名（变体清单的 tool_groups）。
const mysqlGroup = "mysql"

// knowledgeGroup 是评测里 knowledge_* 两个工具的组名（变体清单的 tool_groups）。
const knowledgeGroup = "knowledge"

// podStatGroup 是评测里看得到 podstat 指标的组名（变体清单的 tool_groups）。组里是不隐藏这些指标的 prom_query、prom_query_range，
// 点了它的变体的概况也多一节；没有点它的变体看不到这些指标，两边才能对照（设计 6b 补观测第 9 节）。
const podStatGroup = "podstat"

// podStatMetrics 是 podstat 的指标名前缀。
const podStatMetrics = "podstat_"

// checkPodStat 在 Prometheus 里现在没有 podstat 的数据时返回错误。采集程序没部署或者掉了的时候照跑，
// 点了这一组的变体等于没有点，一整轮的对照就白跑了。
func checkPodStat(ctx context.Context, url string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	v, err := prom.QueryVector(ctx, prom.Config{BaseURL: url}, "count("+podStatMetrics+"tcp_out_segs_total)", time.Now())
	if err != nil {
		return fmt.Errorf("check the podstat series: %w", err)
	}
	if len(v.Samples) == 0 {
		return errors.New(`a variant uses the "` + podStatGroup + `" group but Prometheus has no ` + podStatMetrics + `* series now: is the exporter deployed?`)
	}
	return nil
}

// groupHint 是变体点了没有提供的组时的提示。
const groupHint = `the "` + tempoGroup + `" group needs -tempo-url; the "` + istioGroup + `" group needs -kubeconfig or -in-cluster; ` +
	`the "` + mysqlGroup + `" group needs -mysql-instances and $` + mysqlPasswordEnv +
	`; the "` + knowledgeGroup + `" group needs -knowledge-dir; the "` + podStatGroup + `" group needs -prometheus-url`

// answerMark 认出写着评测答案的文档：场景编号（s014）、运行编号（r20261124-105613）、场景目录、复盘里给评测用的标注。
var answerMark = regexp.MustCompile(`(?i)\bs0\d\d\b|\br20\d{6}-\d{6}|chaos/scenarios|评测用标注`)

// checkNoAnswers 在语料里有上面任何一种痕迹时返回错误。评测的语料是故障实验设计之前的快照，本来一处都没有；
// 有就说明目录指错了（例如指到了现在的 docs/），这时要停下，不能得到一个虚高的命中率（设计 6b 接入检索第 3 节）。
// 它只挡指错目录，不证明语料干净：从实验里学到、但没写编号的内容它认不出来，靠的是按时间切。
func checkNoAnswers(docs []retrieval.Document) error {
	for _, d := range docs {
		for _, c := range d.Chunks {
			if answerMark.MatchString(d.Source + "\n" + c.IndexText()) {
				return fmt.Errorf("%s mentions an evaluation scenario: point -knowledge-dir at the snapshot taken before the experiments, not at the current docs", d.Source)
			}
		}
	}
	return nil
}

// evalTools 返回评测的基础工具和可选的工具组。基础工具和以前一样，不含 tempo_*、mysql_inspect 和 knowledge_*，kube_* 也不认 Istio 的资源
// （不管给没给 -kube-mesh-kinds）：没有 tool_groups 的变体看到的工具定义一个字节都不变，旧的清单能原样重跑。
// 基础的 prom_query、prom_query_range 看不到 podstat 的指标，"podstat" 组里的看得到。
// 给了 -tempo-url 才提供 "tempo" 组，给了 -knowledge-dir 才提供 "knowledge" 组，给了 -mysql-instances（和密码）才提供 "mysql" 组；有 Kubernetes 的连接方式时提供 "istio" 组：打开了 Mesh 的 kube_* 四个工具，
// 共用一个 kube 实例。
func evalTools(cfg serveConfig, logger *slog.Logger) (*tool.Registry, map[string][]tool.Tool, error) {
	base := cfg
	base.tempoURL = ""
	base.mysqlInstances = ""
	base.kubeMeshKinds = false
	base.knowledgeDir = ""
	base.hiddenMetrics = []string{podStatMetrics}
	reg, err := buildTools(base, logger)
	if err != nil {
		return nil, nil, err
	}
	hidden := tool.NewHidden(cfg.hiddenNamespaces, cfg.hiddenAPIGroups)
	groups := map[string][]tool.Tool{}
	if cfg.prometheusURL != "" {
		for _, t := range prom.New(prom.Config{BaseURL: cfg.prometheusURL, HTTP: &http.Client{}, Hidden: hidden}) {
			if name := t.Def().Name; name == "prom_query" || name == "prom_query_range" {
				groups[podStatGroup] = append(groups[podStatGroup], t)
			}
		}
	}
	if t := tempoTools(cfg, &http.Client{}, hidden); len(t) > 0 {
		groups[tempoGroup] = t
	}
	mt, err := mysqlTools(cfg)
	if err != nil {
		return nil, nil, err
	}
	if len(mt) > 0 {
		groups[mysqlGroup] = mt
	}
	kt, docs, err := knowledgeTools(cfg)
	if err != nil {
		return nil, nil, err
	}
	if len(kt) > 0 {
		if err := checkNoAnswers(docs); err != nil {
			return nil, nil, fmt.Errorf("-knowledge-dir: %w", err)
		}
		groups[knowledgeGroup] = kt
	}
	kubeCfg, err := kubeConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	if kubeCfg != nil {
		cs, err := kubernetes.NewForConfig(kubeCfg)
		if err != nil {
			return nil, nil, fmt.Errorf("kubernetes client: %w", err)
		}
		dyn, err := dynamic.NewForConfig(kubeCfg)
		if err != nil {
			return nil, nil, fmt.Errorf("kubernetes dynamic client: %w", err)
		}
		groups[istioGroup] = kube.New(kube.Config{Client: cs, Dynamic: dyn, Mesh: true, Hidden: hidden})
	}
	return reg, groups, nil
}
