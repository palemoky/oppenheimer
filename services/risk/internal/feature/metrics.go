package feature

import (
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/risk/internal/engine"
)

// 事件喂的计数的指标。标签只有事件名和结果，都是有限的枚举；用户号、订单号不进标签。
var (
	meter = otelx.Meter("github.com/palemoky/oppenheimer/services/risk/internal/feature")

	events = otelx.Counter(meter, "risk.feature.events",
		"消费到的事件，按事件名和结果分：applied（写进了计数）、skipped_late（比最长的窗口还早，跳过）、"+
			"ignored（规则集里没有计数用它，或者是不关心的事件类型）")
	// 名字以 .delay 结尾：otelx 给这类直方图用到 30 分钟的桶（WaitBuckets）。消费者落后几分钟是这里要看的事，
	// 用耗时的桶（到 10 秒）的话超过 10 秒的全挤在最后一个桶里。
	lag = otelx.Histogram(meter, "risk.feature.delay",
		"事件发生（occur_time）到被处理的时间（秒）。特征比事实晚这么多；消费者落后时它变大，计数偏少")
)

type outcome uint8

const (
	outcomeApplied outcome = iota
	outcomeSkippedLate
	outcomeIgnored
	numOutcomes
)

// eventOther 是不关心的事件类型在指标里的下标：order.other、payment.other。
const (
	eventOrderOther = numEvents + iota
	eventPaymentOther
	numLabels
)

// numEvents 是 engine 的事件个数。engine 没有导出它，这里按最后一个枚举值算，名字表的长度由编译器核对。
const numEvents = int(engine.EventPaymentFailed) + 1

// eventLabels 是事件在指标里的名字，和规则集里的写法一致。
var eventLabels = [numLabels]string{
	engine.EventOrderPaid:        "order.paid",
	engine.EventOrderCancelled:   "order.cancelled",
	engine.EventOrderClosed:      "order.closed",
	engine.EventOrderFailed:      "order.failed",
	engine.EventPaymentSucceeded: "payment.succeeded",
	engine.EventPaymentFailed:    "payment.failed",
	eventOrderOther:              "order.other",
	eventPaymentOther:            "payment.other",
}

// eventOpts 是预先建好的标签组合：事件名 × 结果。
var eventOpts = func() (out [numLabels][numOutcomes]metric.MeasurementOption) {
	outcomes := [numOutcomes]string{"applied", "skipped_late", "ignored"}
	for e := range numLabels {
		for o := range numOutcomes {
			out[e][o] = metric.WithAttributeSet(attribute.NewSet(
				attribute.String("event", eventLabels[e]), attribute.String("outcome", outcomes[o])))
		}
	}
	return out
}()
