package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/evalreport"
	"github.com/palemoky/oppenheimer/services/agent/internal/judge"
	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
)

// 判分的两个子命令（agent eval judge、agent eval agree）。设计见 docs/design/6a-agent-eval.md 的 3.5 和第 2 节第 6、7 项。
// 两个都只读运行记录和场景的答案、只调模型，不碰集群。

// judgeFlags 是两个子命令共有的参数。
type judgeFlags struct {
	scenariosDir string
	controlsDir  string
	provider     string
	model        string
	effort       string
	concurrency  int
	maxCostUSD   float64
	force        bool
}

func (f *judgeFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.scenariosDir, "scenarios-dir", "chaos/scenarios", "directory with <id>/truth.md")
	fs.StringVar(&f.controlsDir, "controls-dir", judge.DefaultControlsDir, "directory with <id>/truth.md of the control scenarios (cNNN, no fault injected)")
	fs.StringVar(&f.provider, "provider", llm.ProviderDeepSeek, "model backend of the judge: "+strings.Join(llm.Providers(), ", "))
	fs.StringVar(&f.model, "model", "", "model id of the judge (default: the provider's default)")
	fs.StringVar(&f.effort, "effort", "high", "thinking effort of the judge")
	fs.IntVar(&f.concurrency, "concurrency", 4, "how many reports are judged at the same time")
	fs.Float64Var(&f.maxCostUSD, "max-total-cost", 2, "stop starting new judgements once this many USD were spent")
	fs.BoolVar(&f.force, "force", false, "run even during the model's peak pricing hours")
}

// grader 是配好的判分器，带着算钱要用的东西。
type grader struct {
	judge *judge.Judge
	model string
	price llm.Price

	mu    sync.Mutex
	spent float64
	limit float64
}

// newGrader 按参数建判分器。和 serve 不同，这里缺密钥、模型没有价格、现在在高峰价里都直接拒绝：
// 判分是人起的一批活，跑到一半才发现每一份都失败没有意义。
func newGrader(f judgeFlags, now time.Time) (*grader, error) {
	opts := llm.Options{Provider: f.provider, Model: f.model, Effort: f.effort}
	if err := opts.Resolve(os.Getenv); err != nil {
		return nil, err
	}
	if opts.APIKey == "" && opts.Provider != llm.ProviderAnthropic {
		return nil, fmt.Errorf("no API key: set $%s", llm.KeyEnv(opts.Provider))
	}
	price, err := llm.PriceOf(opts.Model)
	if err != nil {
		return nil, err
	}
	if until, peak := price.PeakUntil(now); peak && !f.force {
		return nil, fmt.Errorf("model %s is in its peak pricing hours until %s; wait or pass -force", opts.Model, until.UTC().Format(time.RFC3339))
	}
	client, err := newJudgeClient(opts)
	if err != nil {
		return nil, err
	}
	return &grader{judge: &judge.Judge{LLM: client}, model: opts.Model, price: price, limit: f.maxCostUSD}, nil
}

// newJudgeClient 建判分用的模型客户端；测试里换成按脚本回放的假实现。
var newJudgeClient = llm.New

var errBudget = errors.New("judging budget exhausted")

// grade 判一份报告并写到 out。超过总费用上限之后不再开始新的。
func (g *grader) grade(ctx context.Context, scenario string, truth judge.Truth, reportPath, out string) (judge.File, error) {
	g.mu.Lock()
	over := g.spent >= g.limit
	g.mu.Unlock()
	if over {
		return judge.File{}, errBudget
	}
	rep, err := judge.LoadReport(reportPath)
	if err != nil {
		return judge.File{}, err
	}
	res, err := g.judge.Judge(ctx, truth, rep)
	now := time.Now()
	cost := llm.CostOf(res.Model, g.price, res.Usage, now)
	g.mu.Lock()
	g.spent += cost
	g.mu.Unlock()
	if err != nil {
		return judge.File{}, err
	}
	file := judge.NewFile(scenario, truth, res, cost, now)
	if err := judge.WriteFile(out, file); err != nil {
		return judge.File{}, err
	}
	return file, nil
}

// job 是一份待判的报告。
type job struct {
	scenario   string
	name       string // 打印用：运行目录的名字
	reportPath string
	out        string
}

// gradeAll 并发判一批，返回每个 job 的结果（和 jobs 一一对应；失败的那一项 err 不为 nil）。
func gradeAll(ctx context.Context, g *grader, dirs judge.TruthDirs, jobs []job, concurrency int, stderr io.Writer) ([]judge.File, []error) {
	files := make([]judge.File, len(jobs))
	errs := make([]error, len(jobs))
	truths := make(map[string]judge.Truth)
	for i, j := range jobs {
		if _, ok := truths[j.scenario]; ok {
			continue
		}
		t, err := judge.LoadTruth(dirs, j.scenario)
		if err != nil {
			errs[i] = err
			continue
		}
		truths[j.scenario] = t
	}
	sem := make(chan struct{}, max(1, concurrency))
	var wg sync.WaitGroup
	for i, j := range jobs {
		truth, ok := truths[j.scenario]
		if !ok {
			if errs[i] == nil {
				errs[i] = fmt.Errorf("no truth for %s", j.scenario)
			}
			continue
		}
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			if ctx.Err() != nil {
				errs[i] = ctx.Err()
				return
			}
			files[i], errs[i] = g.grade(ctx, j.scenario, truth, j.reportPath, j.out)
			if errs[i] != nil && !errors.Is(errs[i], errBudget) {
				fmt.Fprintf(stderr, "%s %s: %v\n", j.scenario, j.name, errs[i])
			}
		})
	}
	wg.Wait()
	return files, errs
}

// evalJudgeCmd 给一轮评测里每个参赛者的报告判分，写到它的运行目录下的 verdict.json。
func evalJudgeCmd(args []string, stdout, stderr io.Writer) int {
	var f judgeFlags
	var passDir string
	var rejudge bool
	fs := flag.NewFlagSet("eval judge", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&passDir, "pass-dir", "", "directory of one evaluation pass (chaos/eval/runs/<pass>)")
	fs.BoolVar(&rejudge, "rejudge", false, "judge again even when a verdict by the current judge version exists")
	f.register(fs)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if passDir == "" {
		fmt.Fprintln(stderr, "eval judge: -pass-dir is required")
		return 2
	}

	// 布局：<pass>/<场景>/<变体>-<第几遍>/report.json。场景目录按名字认（故障场景 sNNN、对照场景 cNNN），改过名留着的旧目录（.old-…）不算。
	var jobs []job
	var noReport, kept int
	scenarios, err := os.ReadDir(passDir)
	if err != nil {
		fmt.Fprintf(stderr, "eval judge: %v\n", err)
		return 1
	}
	for _, s := range scenarios {
		if !s.IsDir() || !judge.ValidID(s.Name()) {
			continue
		}
		runs, err := os.ReadDir(filepath.Join(passDir, s.Name()))
		if err != nil {
			fmt.Fprintf(stderr, "eval judge: %v\n", err)
			return 1
		}
		for _, r := range runs {
			if !r.IsDir() {
				continue
			}
			dir := filepath.Join(passDir, s.Name(), r.Name())
			if _, err := os.Stat(filepath.Join(dir, "meta.json")); err != nil {
				continue // 不是运行目录
			}
			if _, err := os.Stat(filepath.Join(dir, "report.json")); err != nil {
				noReport++
				continue
			}
			out := filepath.Join(dir, "verdict.json")
			if old, err := judge.ReadFile(out); err == nil && old.Current() && !rejudge {
				kept++
				continue
			}
			jobs = append(jobs, job{scenario: s.Name(), name: r.Name(), reportPath: filepath.Join(dir, "report.json"), out: out})
		}
	}
	fmt.Fprintf(stdout, "to judge: %d, already judged by %s: %d, runs without a report: %d\n", len(jobs), judge.Version, kept, noReport)
	if len(jobs) == 0 {
		return 0
	}

	g, err := newGrader(f, time.Now())
	if err != nil {
		fmt.Fprintf(stderr, "eval judge: %v\n", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	_, errs := gradeAll(ctx, g, judge.TruthDirs{Scenarios: f.scenariosDir, Controls: f.controlsDir}, jobs, f.concurrency, stderr)
	failed := 0
	for _, err := range errs {
		if err != nil {
			failed++
		}
	}
	fmt.Fprintf(stdout, "judged: %d, failed: %d, spent: $%.4f (%s, judge %s)\n", len(jobs)-failed, failed, g.spent, g.model, judge.Version)
	if failed > 0 {
		return 1
	}
	return 0
}

// evalAgreeCmd 拿一批有参照标注的报告校验判分器：每份判 -repeat 遍，算和参照标注的一致程度、判分器自己稳不稳。
// 输出只有运行号、场景编号和判法，没有场景的内容。
func evalAgreeCmd(args []string, stdout, stderr io.Writer) int {
	var f judgeFlags
	var labelsPath, runsDir, outDir string
	var repeat int
	var minBinary float64
	fs := flag.NewFlagSet("eval agree", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&labelsPath, "labels", "", "reference labels (JSON lines)")
	fs.StringVar(&runsDir, "runs-dir", "", "directory with <run>/report.json for the labelled runs")
	fs.StringVar(&outDir, "out", "", "directory for the verdicts (<run>.<n>.json); existing verdicts by the current judge version are reused")
	fs.IntVar(&repeat, "repeat", 2, "how many times each report is judged")
	fs.Float64Var(&minBinary, "min-binary", 0.9, "exit 1 when the hit / not-hit agreement of the first judgement is below this")
	f.register(fs)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if labelsPath == "" || runsDir == "" || outDir == "" || repeat < 1 {
		fmt.Fprintln(stderr, "eval agree: -labels, -runs-dir and -out are required, -repeat must be at least 1")
		return 2
	}
	labels, err := judge.ReadLabels(labelsPath)
	if err != nil {
		fmt.Fprintf(stderr, "eval agree: %v\n", err)
		return 1
	}
	if err := os.MkdirAll(outDir, 0o750); err != nil {
		fmt.Fprintf(stderr, "eval agree: %v\n", err)
		return 1
	}

	// verdicts[i][n] 是第 i 份报告第 n 遍的判法；空串表示没判成。
	verdicts := make([][]string, len(labels))
	type slot struct{ label, n int }
	var jobs []job
	var slots []slot
	for i, l := range labels {
		verdicts[i] = make([]string, repeat)
		for n := range repeat {
			out := filepath.Join(outDir, fmt.Sprintf("%s.%d.json", l.Run, n+1))
			if old, err := judge.ReadFile(out); err == nil && old.Current() {
				verdicts[i][n] = old.Verdict.RootCause
				continue
			}
			jobs = append(jobs, job{scenario: l.Scenario, name: l.Run, reportPath: filepath.Join(runsDir, l.Run, "report.json"), out: out})
			slots = append(slots, slot{i, n})
		}
	}
	if len(jobs) > 0 {
		g, err := newGrader(f, time.Now())
		if err != nil {
			fmt.Fprintf(stderr, "eval agree: %v\n", err)
			return 1
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		files, errs := gradeAll(ctx, g, judge.TruthDirs{Scenarios: f.scenariosDir, Controls: f.controlsDir}, jobs, f.concurrency, stderr)
		for k, s := range slots {
			if errs[k] == nil {
				verdicts[s.label][s.n] = files[k].Verdict.RootCause
			}
		}
		fmt.Fprintf(stdout, "judged %d reports now, spent $%.4f (%s, judge %s)\n\n", len(jobs), g.spent, g.model, judge.Version)
	}

	return printAgreement(stdout, labels, verdicts, minBinary)
}

// printAgreement 打印一致程度，返回退出码。
func printAgreement(w io.Writer, labels []judge.Label, verdicts [][]string, minBinary float64) int {
	var all, sure []judge.Pair
	missing, unstable, judgedAll := 0, 0, 0
	type diff struct{ run, scenario, ref, got string }
	var diffs []diff
	for i, l := range labels {
		first := verdicts[i][0]
		if first == "" {
			missing++
			continue
		}
		p := judge.Pair{Reference: l.Reference, Judged: first}
		all = append(all, p)
		if !l.Unsure {
			sure = append(sure, p)
		}
		if first != l.Reference {
			diffs = append(diffs, diff{l.Run, l.Scenario, l.Reference, first})
		}
		if !slices.Contains(verdicts[i], "") {
			judgedAll++
			if len(slices.Compact(slices.Sorted(slices.Values(verdicts[i])))) > 1 {
				unstable++
			}
		}
	}
	if len(all) == 0 {
		fmt.Fprintln(w, "no report was judged")
		return 1
	}

	show := func(title string, pairs []judge.Pair) judge.Agreement {
		a, err := judge.Agree(pairs)
		if err != nil {
			fmt.Fprintf(w, "%s: %v\n", title, err)
			return a
		}
		if a.N == 0 {
			fmt.Fprintf(w, "%s: none\n", title)
			return a
		}
		fmt.Fprintf(w, "%s: n=%d  hit/not-hit agreement %d/%d (%.0f%%)  exact %d/%d (%.0f%%)  kappa %.2f  judge more lenient %d, stricter %d\n",
			title, a.N, a.Binary, a.N, 100*float64(a.Binary)/float64(a.N), a.Exact, a.N, 100*float64(a.Exact)/float64(a.N), a.Kappa, a.Lenient, a.Strict)
		return a
	}
	a := show("all labelled reports", all)
	show("without the ones marked unsure", sure)
	if missing > 0 {
		fmt.Fprintf(w, "not judged (errors): %d\n", missing)
	}
	if len(verdicts[0]) > 1 {
		fmt.Fprintf(w, "judge self-consistency: %d of %d reports got different classes across %d judgements\n", unstable, judgedAll, len(verdicts[0]))
	}

	fmt.Fprintf(w, "\nconfusion matrix (rows: reference, columns: judge)\n%-10s", "")
	for _, c := range judge.Classes {
		fmt.Fprintf(w, "%10s", c)
	}
	fmt.Fprintln(w)
	for _, r := range judge.Classes {
		fmt.Fprintf(w, "%-10s", r)
		for _, c := range judge.Classes {
			fmt.Fprintf(w, "%10d", a.Matrix[r][c])
		}
		fmt.Fprintln(w)
	}
	if len(diffs) > 0 {
		fmt.Fprintln(w, "\ndisagreements (first judgement)")
		for _, d := range diffs {
			fmt.Fprintf(w, "  %s %s  reference=%s judge=%s\n", d.scenario, d.run, d.ref, d.got)
		}
	}
	if float64(a.Binary)/float64(a.N) < minBinary {
		fmt.Fprintf(w, "\nFAIL: hit/not-hit agreement is below %.0f%%\n", 100*minBinary)
		return 1
	}
	return 0
}

// evalReportCmd 汇总一轮判过分的评测。只读文件。
func evalReportCmd(args []string, stdout, stderr io.Writer) int {
	var passDir, scenariosDir string
	fs := flag.NewFlagSet("eval report", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&passDir, "pass-dir", "", "directory of one evaluation pass (chaos/eval/runs/<pass>)")
	fs.StringVar(&scenariosDir, "scenarios-dir", "chaos/scenarios", "directory with <id>/scenario.yaml")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if passDir == "" {
		fmt.Fprintln(stderr, "eval report: -pass-dir is required")
		return 2
	}
	rows, warnings, err := evalreport.Load(passDir, scenariosDir)
	if err != nil {
		fmt.Fprintf(stderr, "eval report: %v\n", err)
		return 1
	}
	if len(rows) == 0 {
		fmt.Fprintln(stderr, "eval report: no judged runs in this pass (run agent eval judge first)")
		return 1
	}
	if err := evalreport.Write(stdout, rows, warnings); err != nil {
		fmt.Fprintf(stderr, "eval report: %v\n", err)
		return 1
	}
	return 0
}
