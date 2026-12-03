package main

import (
	"cmp"
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
)

// 标签都是有限的枚举：触发方式、结束原因、跳过的原因、工具名（登记过的那几个）、调用结果、token 的种类、模型名
// （配置里的那一个，加上它的后备模型；换后端之后新旧的花费和用量要分得开）。
// 告警名、运行号只进日志和运行记录。一次诊断要几十秒到几分钟，这里不是热路径，标签现用现建。
var (
	meter = otelx.Meter("github.com/palemoky/oppenheimer/services/agent")

	runsTotal    = otelx.Counter(meter, "agent.runs", "Diagnosis runs by trigger (alert, ask), outcome and model.")
	skipsTotal   = otelx.Counter(meter, "agent.triggers.skipped", "Triggers that did not start a run, by reason.")
	toolCalls    = otelx.Counter(meter, "agent.tool.calls", "Tool calls by tool and result (ok, error, timeout).")
	tokensTotal  = otelx.Counter(meter, "agent.tokens", "Tokens by kind (input, output, cache_write, cache_read) and model.")
	turnsTotal   = otelx.Counter(meter, "agent.run.turns", "Model turns across all runs.")
	runDuration  = otelx.Histogram(meter, "agent.run.duration", "Wall time of one diagnosis run in seconds.")
	costMicroUSD = otelx.Counter(meter, "agent.cost.micro_usd", "Estimated model cost in millionths of a US dollar, by model.")
)

func recordSkip(ctx context.Context, reason string) {
	skipsTotal.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}

// configured 是配置里的模型名：一轮都没有答成（第一次调用就出错）时 res.Model 是空的，用它。
// 其余时候用最后一轮实际作答的模型（走了后备模型时两者不同）；一次运行中途换了模型的话整次算在后一个上。
func recordRun(ctx context.Context, trigger, configured string, res *loop.Result) {
	model := attribute.String("model", cmp.Or(res.Model, configured))
	runsTotal.Add(ctx, 1, metric.WithAttributes(
		attribute.String("trigger", trigger), attribute.String("outcome", string(res.Outcome)), model))
	for name, byResult := range res.Calls {
		for result, n := range byResult {
			toolCalls.Add(ctx, int64(n), metric.WithAttributes(
				attribute.String("tool", name), attribute.String("result", result)))
		}
	}
	for kind, n := range map[string]int64{
		"input": res.Usage.Input, "output": res.Usage.Output,
		"cache_write": res.Usage.CacheWrite, "cache_read": res.Usage.CacheRead,
	} {
		tokensTotal.Add(ctx, n, metric.WithAttributes(attribute.String("kind", kind), model))
	}
	turnsTotal.Add(ctx, int64(res.Turns), metric.WithAttributes(model))
	runDuration.Record(ctx, res.Duration.Seconds(), metric.WithAttributes(model))
	costMicroUSD.Add(ctx, int64(res.CostUSD*1e6), metric.WithAttributes(model))
}
