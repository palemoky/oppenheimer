// Package evalreport 把一轮评测的运行记录和判分汇总成一张表。设计见 docs/design/6a-agent-eval.md 的 3.4。
//
// 输出里只有变体、档、类别、问题来源这些聚合的维度，没有任何一个场景的内容，也不按场景列结果：
// 这张表是给主人看的，主人盲测前不能知道哪个场景是什么。
package evalreport

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/eval"
	"github.com/palemoky/oppenheimer/services/agent/internal/evalstat"
	"github.com/palemoky/oppenheimer/services/agent/internal/judge"
	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/report"
	"github.com/palemoky/oppenheimer/services/agent/internal/runlog"
)

// Row 是一个参赛者的一次运行。
type Row struct {
	Scenario string
	Variant  string
	Repeat   int
	// Risk、Category 来自场景的 scenario.yaml；Source 是问题的来源（alert、report、patrol）。
	Risk, Category, Source string
	Outcome, LimitHit      string
	Turns, ToolCalls       int
	CostUSD                float64
	Duration               time.Duration
	// Confidence 是报告自己写的把握；没交报告时为空。
	Confidence string
	Unverified bool
	// Class 是根因的判法。没交报告的运行算 no_answer（人拿到的就是“没有结论”）。
	Class string
	// FellFor 不为 0 表示掉进了答案里列的某一条误判。
	FellFor                        int
	EvidenceCovered, EvidenceTotal int
	// FaultActive 是交报告时故障还在不在；不知道时为 nil。
	FaultActive *bool
}

// Hit 报告这次运行是不是命中。
func (r Row) Hit() bool { return r.Class == judge.Hit }

var scenarioDir = regexp.MustCompile(`^s[0-9]{3}$`)

// Load 读一轮评测。warnings 是不致命的问题：交了报告但没有按现在的口径判过的运行（不计入，要先 agent eval judge）、
// 场景目录里没有 diagnose.json 的（那个场景没有诊断成）。
func Load(passDir, scenariosDir string) (rows []Row, warnings []string, err error) {
	entries, err := os.ReadDir(passDir)
	if err != nil {
		return nil, nil, fmt.Errorf("read pass: %w", err)
	}
	for _, e := range entries {
		id := e.Name()
		if !e.IsDir() || !scenarioDir.MatchString(id) {
			continue
		}
		dir := filepath.Join(passDir, id)
		var sum eval.Summary
		if err := readJSON(filepath.Join(dir, eval.SummaryFile), &sum); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				warnings = append(warnings, id+": no diagnose.json, scenario not counted")
				continue
			}
			return nil, nil, err
		}
		tr, err := eval.ReadTrigger(filepath.Join(dir, "trigger.json"))
		if err != nil {
			return nil, nil, err
		}
		risk, category, err := scenarioMeta(filepath.Join(scenariosDir, id, "scenario.yaml"))
		if err != nil {
			return nil, nil, err
		}
		for _, r := range sum.Runs {
			if r.Outcome == eval.OutcomeSkipped || r.Outcome == eval.OutcomeRecordError {
				warnings = append(warnings, fmt.Sprintf("%s %s-%d: %s, not counted", id, r.Variant, r.Repeat, r.Outcome))
				continue
			}
			row := Row{
				Scenario: id, Variant: r.Variant, Repeat: r.Repeat, Risk: risk, Category: category, Source: tr.Source,
				Outcome: r.Outcome, LimitHit: r.LimitHit, Turns: r.Turns, ToolCalls: r.ToolCalls, CostUSD: r.CostUSD,
				Duration: time.Duration(r.DurationMS) * time.Millisecond, FaultActive: r.FaultActiveAtEnd,
			}
			runDir := filepath.Join(dir, r.Dir)
			var rs runlog.Summary
			if err := readJSON(filepath.Join(runDir, "summary.json"), &rs); err == nil {
				row.Unverified = rs.Unverified
			}
			var rep report.Report
			switch err := readJSON(filepath.Join(runDir, "report.json"), &rep); {
			case errors.Is(err, fs.ErrNotExist):
				row.Class = judge.NoAnswer
			case err != nil:
				return nil, nil, err
			default:
				row.Confidence = rep.Confidence
				v, err := judge.ReadFile(filepath.Join(runDir, "verdict.json"))
				if err != nil || !v.Current() {
					warnings = append(warnings, fmt.Sprintf("%s %s-%d: no verdict by judge %s, not counted", id, r.Variant, r.Repeat, judge.Version))
					continue
				}
				row.Class, row.FellFor = v.Verdict.RootCause, v.Verdict.FellFor
				row.EvidenceCovered, row.EvidenceTotal = len(v.Verdict.EvidenceCovered), v.EvidenceTotal
			}
			rows = append(rows, row)
		}
	}
	return rows, warnings, nil
}

func readJSON(path string, dst any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}
	if err := json.Unmarshal(data, dst); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	return nil
}

// scenarioMeta 读 scenario.yaml 顶层的 risk 和 category（格式见 chaos/README.md：顶层的 键: 值，没有行尾注释）。
func scenarioMeta(path string) (risk, category string, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", "", fmt.Errorf("read scenario: %w", err)
	}
	for line := range strings.Lines(string(data)) {
		if v, ok := strings.CutPrefix(line, "risk:"); ok {
			risk = strings.TrimSpace(v)
		}
		if v, ok := strings.CutPrefix(line, "category:"); ok {
			category = strings.TrimSpace(v)
		}
	}
	if risk == "" || category == "" {
		return "", "", fmt.Errorf("%s: risk or category missing", path)
	}
	return risk, category, nil
}

// Write 打印汇总（Markdown）。
func Write(w io.Writer, rows []Row, warnings []string) error {
	var b strings.Builder
	variants := distinct(rows, func(r Row) string { return r.Variant })
	scenarios := distinct(rows, func(r Row) string { return r.Scenario })
	fmt.Fprintf(&b, "judge %s, %d scenarios, %d runs, %d variants\n\n", judge.Version, len(scenarios), len(rows), len(variants))

	b.WriteString("## By variant\n\n")
	b.WriteString("| variant | runs | hit | 95% CI (runs) | hit or partial | scenarios mostly hit | 95% CI (scenarios) | truncated | no report | unverified | turns p50/p90 | tool calls p50/p90 | duration p50/p90 | cost per run | key evidence covered |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, v := range variants {
		rs := filter(rows, func(r Row) bool { return r.Variant == v })
		n := len(rs)
		hits := count(rs, Row.Hit)
		lo, hi := evalstat.Wilson(hits, n)
		most, nScen := mostlyHit(rs)
		slo, shi := evalstat.Wilson(most, nScen)
		var cost float64
		var cov, covTotal int
		for _, r := range rs {
			cost += r.CostUSD
			cov += r.EvidenceCovered
			covTotal += r.EvidenceTotal
		}
		fmt.Fprintf(&b, "| %s | %d | %s | %.0f%%–%.0f%% | %s | %s | %.0f%%–%.0f%% | %s | %s | %s | %d / %d | %d / %d | %s / %s | $%.4f | %s |\n",
			v, n, pct(hits, n), 100*lo, 100*hi,
			pct(count(rs, func(r Row) bool { return r.Class == judge.Hit || r.Class == judge.Partial }), n),
			pct(most, nScen), 100*slo, 100*shi,
			pct(count(rs, func(r Row) bool { return r.Outcome == string(loop.OutcomeReportedTruncated) }), n),
			pct(count(rs, func(r Row) bool { return r.Confidence == "" }), n),
			pct(count(rs, func(r Row) bool { return r.Unverified }), n),
			quantile(rs, 0.5, func(r Row) int { return r.Turns }), quantile(rs, 0.9, func(r Row) int { return r.Turns }),
			quantile(rs, 0.5, func(r Row) int { return r.ToolCalls }), quantile(rs, 0.9, func(r Row) int { return r.ToolCalls }),
			seconds(quantile(rs, 0.5, func(r Row) int { return int(r.Duration.Seconds()) })),
			seconds(quantile(rs, 0.9, func(r Row) int { return int(r.Duration.Seconds()) })),
			cost/float64(max(n, 1)), pct(cov, covTotal))
	}
	b.WriteString("\nThe interval over runs treats the repeats of one scenario as independent, which they are not, so it is too narrow; " +
		"the interval over scenarios (a scenario counts when at least half of its repeats hit) is the honest one.\n")

	for _, dim := range []struct {
		title string
		key   func(Row) string
	}{
		{"risk tier", func(r Row) string { return r.Risk }},
		{"category", func(r Row) string { return r.Category }},
		{"question source", func(r Row) string { return r.Source }},
		{"reported confidence (is it calibrated?)", func(r Row) string { return orNone(r.Confidence) }},
		{"fault still active when the report was submitted", func(r Row) string {
			switch {
			case r.FaultActive == nil:
				return "unknown"
			case *r.FaultActive:
				return "active"
			}
			return "ended"
		}},
	} {
		fmt.Fprintf(&b, "\n## Hit rate by %s\n\n| %s |", dim.title, dim.title)
		for _, v := range variants {
			fmt.Fprintf(&b, " %s |", v)
		}
		b.WriteString("\n|---|" + strings.Repeat("---|", len(variants)) + "\n")
		for _, k := range distinct(rows, dim.key) {
			fmt.Fprintf(&b, "| %s |", k)
			for _, v := range variants {
				rs := filter(rows, func(r Row) bool { return r.Variant == v && dim.key(r) == k })
				fmt.Fprintf(&b, " %s |", pct(count(rs, Row.Hit), len(rs)))
			}
			b.WriteString("\n")
		}
	}

	b.WriteString("\n## Misses\n\n| variant | miss | of which a listed wrong explanation | no answer |\n|---|---|---|---|\n")
	for _, v := range variants {
		rs := filter(rows, func(r Row) bool { return r.Variant == v })
		miss := filter(rs, func(r Row) bool { return r.Class == judge.Miss })
		fmt.Fprintf(&b, "| %s | %d | %d | %d |\n", v, len(miss), count(miss, func(r Row) bool { return r.FellFor != 0 }),
			count(rs, func(r Row) bool { return r.Class == judge.NoAnswer }))
	}

	if len(variants) > 1 {
		b.WriteString("\n## Variants compared scenario by scenario\n\n" +
			"A scenario is a win for the variant with more hits among its repeats; ties are left out. p is the two-sided sign test.\n\n" +
			"| pair | first wins | second wins | ties | p |\n|---|---|---|---|---|\n")
		for i, x := range variants {
			for _, y := range variants[i+1:] {
				var wx, wy, ties int
				for _, s := range scenarios {
					hx := count(rows, func(r Row) bool { return r.Scenario == s && r.Variant == x && r.Hit() })
					hy := count(rows, func(r Row) bool { return r.Scenario == s && r.Variant == y && r.Hit() })
					switch {
					case hx > hy:
						wx++
					case hy > hx:
						wy++
					default:
						ties++
					}
				}
				p := evalstat.SignTest(wx, wy)
				verdict := "no difference shown"
				if p < 0.05 {
					verdict = "differs"
				}
				fmt.Fprintf(&b, "| %s vs %s | %d | %d | %d | %.3f (%s) |\n", x, y, wx, wy, ties, p, verdict)
			}
		}
	}

	if len(warnings) > 0 {
		fmt.Fprintf(&b, "\n## Not counted (%d)\n\n", len(warnings))
		for _, wn := range warnings {
			fmt.Fprintf(&b, "- %s\n", wn)
		}
	}
	if _, err := io.WriteString(w, b.String()); err != nil {
		return fmt.Errorf("write report: %w", err)
	}
	return nil
}

// mostlyHit 返回“至少一半的遍数命中”的场景数和场景总数。
func mostlyHit(rs []Row) (most, total int) {
	for _, s := range distinct(rs, func(r Row) string { return r.Scenario }) {
		of := filter(rs, func(r Row) bool { return r.Scenario == s })
		total++
		if 2*count(of, Row.Hit) >= len(of) {
			most++
		}
	}
	return most, total
}

func distinct(rows []Row, key func(Row) string) []string {
	var out []string
	for _, r := range rows {
		if k := key(r); !slices.Contains(out, k) {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

func filter(rows []Row, keep func(Row) bool) []Row {
	var out []Row
	for _, r := range rows {
		if keep(r) {
			out = append(out, r)
		}
	}
	return out
}

func count(rows []Row, is func(Row) bool) int {
	n := 0
	for _, r := range rows {
		if is(r) {
			n++
		}
	}
	return n
}

// quantile 返回最近秩的分位数；空集返回 0。
func quantile(rows []Row, q float64, val func(Row) int) int {
	if len(rows) == 0 {
		return 0
	}
	vals := make([]int, len(rows))
	for i, r := range rows {
		vals[i] = val(r)
	}
	slices.Sort(vals)
	i := int(q*float64(len(vals))+0.999999) - 1
	return vals[min(max(i, 0), len(vals)-1)]
}

func pct(k, n int) string {
	if n == 0 {
		return "–"
	}
	return fmt.Sprintf("%d/%d (%.0f%%)", k, n, 100*float64(k)/float64(n))
}

func seconds(s int) string { return (time.Duration(s) * time.Second).String() }

func orNone(s string) string {
	if s == "" {
		return "(no report)"
	}
	return s
}
