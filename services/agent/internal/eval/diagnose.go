package eval

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/runlog"
)

// 汇总里不是 loop.Outcome 的那几种结束原因。
const (
	// OutcomeSkipped 是没有启动的运行（总费用到了上限，或者收到了停止信号）。
	OutcomeSkipped = "skipped"
	// OutcomePanic 是循环里 panic 了的运行。
	OutcomePanic = "panic"
	// OutcomeRecordError 是建不了运行目录、没有跑的运行。
	OutcomeRecordError = "record_error"
)

// 没有启动的原因。
const (
	SkipBudget   = "max_total_cost"
	SkipCanceled = "canceled"
)

// TriggerEval 是评测的运行写在 meta.json 和 summary.json 里的触发方式。
const TriggerEval = "eval"

// SummaryFile 是汇总的文件名，在输出目录下。
const SummaryFile = "diagnose.json"

// DiagnoseConfig 是 Diagnose 的配置。
type DiagnoseConfig struct {
	// Out 是输出目录：每次运行一个子目录，加上 diagnose.json。
	Out string
	// Question 是所有参赛者拿到的问题（trigger.json 里的）。
	Question    string
	Contestants []Contestant
	// VariantsSHA256 是变体清单文件的摘要。
	VariantsSHA256 string
	// Concurrency 是同时最多跑几个。
	Concurrency int
	// MaxTotalCost 是总费用的上限（美元）：已结束的运行加起来到了它，就不再启动新的运行。
	MaxTotalCost float64
	// OpsNotes 是运维备注（计划内的事，例如正在跑的压测），接在 ops_notes 为真的变体的问题后面。
	// 所有参赛者拿到的是同一份；空的表示没有备注。见设计 6b 第 2 节第 5 项。
	OpsNotes string
	// FaultEndsAt 是故障结束的时刻，零值表示不知道。
	FaultEndsAt time.Time
	// Force 为真时在模型的高峰时段也跑。
	Force bool
	// Version 写进 meta.json。
	Version string
	// Now 为 nil 时用 time.Now。
	Now    func() time.Time
	Logger *slog.Logger
}

// RunSummary 是汇总里的一次运行。
type RunSummary struct {
	Variant    string `json:"variant"`
	Repeat     int    `json:"repeat"`
	Dir        string `json:"dir"`
	Outcome    string `json:"outcome"`
	SkipReason string `json:"skip_reason,omitzero"`
	LimitHit   string `json:"limit_hit"`
	Turns      int    `json:"turns"`
	// ToolCalls 是工具调用数（不含 submit_report）。
	ToolCalls  int       `json:"tool_calls"`
	CostUSD    float64   `json:"cost_usd"`
	StartedAt  time.Time `json:"started_at,omitzero"`
	EndedAt    time.Time `json:"ended_at,omitzero"`
	DurationMS int64     `json:"duration_ms"`
	// FaultActiveAtEnd 是结束时故障是否还在（ended_at 早于 FaultEndsAt）。不知道故障什么时候结束时没有这个字段。
	FaultActiveAtEnd *bool  `json:"fault_active_at_end,omitzero"`
	Error            string `json:"error,omitzero"`
}

// Summary 是 diagnose.json。
type Summary struct {
	Question       string       `json:"question"`
	VariantsSHA256 string       `json:"variants_sha256"`
	StartedAt      time.Time    `json:"started_at"`
	EndedAt        time.Time    `json:"ended_at"`
	TotalCostUSD   float64      `json:"total_cost_usd"`
	Runs           []RunSummary `json:"runs"`
}

// Reported 报告是不是至少有一次运行交了报告。
func (s *Summary) Reported() bool {
	for _, r := range s.Runs {
		if r.Outcome == string(loop.OutcomeReported) || r.Outcome == string(loop.OutcomeReportedTruncated) {
			return true
		}
	}
	return false
}

// job 是一个变体的一遍。
type job struct {
	c      *Contestant
	repeat int
}

func (j job) id() string { return fmt.Sprintf("%s-%d", j.c.Name, j.repeat) }

// schedule 排出启动的顺序：先每个变体的第 1 遍，再第 2 遍……总费用撞到上限时，被砍掉的是各变体靠后的那几遍，
// 而不是清单里靠后的整个变体。
func schedule(cs []Contestant) []job {
	most := 0
	for _, c := range cs {
		most = max(most, c.Repeats)
	}
	var jobs []job
	for r := range most {
		for i := range cs {
			if r < cs[i].Repeats {
				jobs = append(jobs, job{c: &cs[i], repeat: r + 1})
			}
		}
	}
	return jobs
}

// Diagnose 并发跑全部参赛者，写出每次运行的目录和 diagnose.json，返回汇总。
//
// 启动前的检查（输出目录里已经有同名的运行或者汇总、高峰时段没有 Force）不通过时返回错误，什么都不跑。
// ctx 取消时正在跑的运行以 canceled 结束、记录完整，没启动的记成 skipped，汇总照样写出。
func Diagnose(ctx context.Context, cfg DiagnoseConfig) (*Summary, error) {
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if cfg.Concurrency < 1 {
		return nil, errors.New("concurrency must be at least 1")
	}
	if len(cfg.Contestants) == 0 {
		return nil, errors.New("no variants to run")
	}
	if !cfg.Force {
		for _, c := range cfg.Contestants {
			if until, peak := c.Price.PeakUntil(now()); peak {
				return nil, fmt.Errorf("variant %s: %s is in its peak pricing hours until %s; run after that, or pass -force to run now at the peak price",
					c.Name, c.Model, until.Format(time.RFC3339))
			}
		}
	}

	jobs := schedule(cfg.Contestants)
	if err := checkOut(cfg.Out, jobs); err != nil {
		return nil, err
	}
	store, err := runlog.Open(cfg.Out, logger)
	if err != nil {
		return nil, err
	}
	defer func() { _ = store.Close() }()

	sum := &Summary{Question: cfg.Question, VariantsSHA256: cfg.VariantsSHA256, StartedAt: now().UTC(), Runs: make([]RunSummary, len(jobs))}
	var (
		mu    sync.Mutex
		spent float64
		wg    sync.WaitGroup
	)
	slots := make(chan struct{}, cfg.Concurrency)
	for i, j := range jobs {
		skip := func(reason string) {
			sum.Runs[i] = RunSummary{Variant: j.c.Name, Repeat: j.repeat, Outcome: OutcomeSkipped, SkipReason: reason}
		}
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			skip(SkipCanceled)
			continue
		}
		mu.Lock()
		over := spent >= cfg.MaxTotalCost
		mu.Unlock()
		switch {
		case ctx.Err() != nil:
			<-slots
			skip(SkipCanceled)
			continue
		case over:
			<-slots
			skip(SkipBudget)
			continue
		}
		wg.Go(func() {
			defer func() { <-slots }()
			rs := runOne(ctx, cfg, store, now, logger, j)
			mu.Lock()
			spent += rs.CostUSD
			mu.Unlock()
			sum.Runs[i] = rs
		})
	}
	wg.Wait()

	sum.EndedAt = now().UTC()
	for _, r := range sum.Runs {
		sum.TotalCostUSD += r.CostUSD
	}
	if err := writeSummary(filepath.Join(cfg.Out, SummaryFile), sum); err != nil {
		return sum, err
	}
	return sum, nil
}

// checkOut 确认输出目录里还没有这些运行和汇总：不往上一轮的记录里混。
func checkOut(out string, jobs []job) error {
	names := []string{SummaryFile}
	for _, j := range jobs {
		names = append(names, j.id())
	}
	for _, name := range names {
		_, err := os.Stat(filepath.Join(out, name))
		switch {
		case err == nil:
			return fmt.Errorf("%s already exists: use a fresh -out directory", filepath.Join(out, name))
		case !errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("check output directory: %w", err)
		}
	}
	return nil
}

// runOne 跑一次，写完它的运行目录。panic 变成一种结束原因，不影响别的运行。
func runOne(ctx context.Context, cfg DiagnoseConfig, store *runlog.Store, now func() time.Time, logger *slog.Logger, j job) (rs RunSummary) {
	id := j.id()
	c := j.c
	question := cfg.Question
	if c.OpsNotes {
		question += OpsNotesBlock(cfg.OpsNotes)
	}
	if c.QuestionSuffix != "" {
		question += "\n\n" + c.QuestionSuffix
	}
	started := now()
	rs = RunSummary{Variant: c.Name, Repeat: j.repeat, Dir: id, StartedAt: started.UTC()}
	defer func() {
		ended := now()
		rs.EndedAt = ended.UTC()
		rs.DurationMS = ended.Sub(started).Milliseconds()
		if !cfg.FaultEndsAt.IsZero() {
			active := ended.Before(cfg.FaultEndsAt)
			rs.FaultActiveAtEnd = &active
		}
		attrs := []any{
			"run", id, "outcome", rs.Outcome, "turns", rs.Turns, "tool_calls", rs.ToolCalls,
			"cost_usd", rs.CostUSD, "duration_ms", rs.DurationMS,
		}
		if rs.Error != "" {
			logger.ErrorContext(ctx, "eval run finished", append(attrs, "error", rs.Error)...)
		} else {
			logger.InfoContext(ctx, "eval run finished", attrs...)
		}
	}()

	run, err := store.Create(runlog.Meta{
		ID: id, Trigger: TriggerEval, Question: question,
		Provider: c.Provider, Model: c.Model, Effort: c.Effort, Limits: c.Runner.Limits.Record(),
		Version: cfg.Version, Prompt: c.SystemSHA256, StartedAt: started.UTC(),
		Eval: &runlog.EvalMeta{Variant: c.Name, Repeat: j.repeat, VariantsSHA256: cfg.VariantsSHA256},
	})
	if err != nil {
		rs.Outcome, rs.Error = OutcomeRecordError, err.Error()
		return rs
	}
	logger.InfoContext(ctx, "eval run started", "run", id, "model", c.Model)

	res := safeRun(ctx, c.Runner, question, run)
	runlog.Complete(run, id, TriggerEval, question, started, &res)
	_, rs.ToolCalls = res.CallCounts()
	rs.Outcome, rs.LimitHit, rs.Turns, rs.CostUSD = string(res.Outcome), res.LimitHit, res.Turns, res.CostUSD
	if res.Err != nil {
		rs.Error = res.Err.Error()
	}
	return rs
}

// OpsNotesBlock 把运维备注排成接在问题后面的一段；备注是空的时候返回空串。
// 备注是人和压测脚本写的、关于计划内的事的说明，注入故障的脚本不写它。
func OpsNotesBlock(notes string) string {
	notes = strings.TrimSpace(notes)
	if notes == "" {
		return ""
	}
	return "\n\nOperator notes (planned activity and known background, written by the operators; " +
		"what they describe is expected and is not by itself a fault):\n" + notes
}

// safeRun 跑一次循环，把 panic 变成结束原因 panic。panic 之前花掉的钱不知道，按 0 算。
func safeRun(ctx context.Context, r *loop.Runner, question string, rec loop.Recorder) (res loop.Result) {
	defer func() {
		if p := recover(); p != nil {
			res = loop.Result{Outcome: loop.Outcome(OutcomePanic), Err: fmt.Errorf("run panicked: %v", p)}
		}
	}()
	return r.Run(ctx, question, rec)
}

func writeSummary(path string, sum *Summary) error {
	b, err := json.Marshal(sum, jsontext.WithIndent("  "))
	if err != nil {
		return fmt.Errorf("encode %s: %w", SummaryFile, err)
	}
	if err := os.WriteFile(path, append(b, '\n'), 0o600); err != nil {
		return fmt.Errorf("write %s: %w", SummaryFile, err)
	}
	return nil
}

// WriteTable 打印一张简短的表：每次运行一行，最后是总费用。
func WriteTable(w io.Writer, sum *Summary) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "RUN\tOUTCOME\tLIMIT\tTURNS\tTOOLS\tCOST\tDURATION\tFAULT_AT_END")
	for _, r := range sum.Runs {
		outcome := r.Outcome
		if r.SkipReason != "" {
			outcome += " (" + r.SkipReason + ")"
		}
		fault := "-"
		if r.FaultActiveAtEnd != nil {
			fault = "ended"
			if *r.FaultActiveAtEnd {
				fault = "active"
			}
		}
		fmt.Fprintf(tw, "%s-%d\t%s\t%s\t%d\t%d\t$%.4f\t%s\t%s\n", r.Variant, r.Repeat, outcome, orDash(r.LimitHit),
			r.Turns, r.ToolCalls, r.CostUSD, (time.Duration(r.DurationMS) * time.Millisecond).Round(time.Second), fault)
	}
	fmt.Fprintf(tw, "total\t\t\t\t\t$%.4f\t\t\n", sum.TotalCostUSD)
	if err := tw.Flush(); err != nil {
		return fmt.Errorf("print table: %w", err)
	}
	return nil
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
