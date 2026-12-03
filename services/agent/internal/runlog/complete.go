package runlog

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/report"
)

// Complete 把一次运行的结果写进记录（report.json、report.md、summary.json）并关闭它，返回 report.md 的内容。
// run 为 nil（运行目录没建成）时只渲染。serve 和 agent eval diagnose 都经它收尾，两边的运行目录才一样。
func Complete(run *Run, id, trigger, question string, started time.Time, res *loop.Result) []byte {
	calls, total := res.CallCounts()
	md := report.Render(res.Report, res.Steps, report.Stats{
		RunID: id, Question: question, Outcome: string(res.Outcome), Unverified: res.Unverified,
		LimitHit: res.LimitHit, Model: res.Model, Turns: res.Turns, ToolCalls: total,
		CostUSD: res.CostUSD, Duration: res.Duration.Round(time.Second).String(),
	})
	if run == nil {
		return md
	}
	if res.Report != nil {
		if b, err := json.Marshal(res.Report, jsontext.WithIndent("  ")); err == nil {
			run.WriteFile("report.json", b)
		}
	}
	run.WriteFile("report.md", md)
	sum := Summary{
		ID: id, Trigger: trigger, Outcome: string(res.Outcome), Unverified: res.Unverified,
		LimitHit: res.LimitHit, Turns: res.Turns, ToolCalls: calls, Usage: res.Usage,
		CostUSD: res.CostUSD, StartedAt: started.UTC(), DurationMS: res.Duration.Milliseconds(),
	}
	if res.Err != nil {
		sum.Error = res.Err.Error()
	}
	run.Finish(sum)
	return md
}
