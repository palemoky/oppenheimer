package dispatch

import (
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/palemoky/oppenheimer/pkg/otelx"
)

// 派单的指标（设计文档 10b 第 6 节）。标签只有转换的名字、结果这类有限的枚举；
// 订单号、骑手号、门店号在 span 上，收货坐标哪里都不进。
var (
	meter = otelx.Meter("github.com/palemoky/oppenheimer/services/location/internal/dispatch")

	transitions = otelx.Counter(meter, "dispatch.transitions",
		"派单状态转换的次数，按转换分：created、offered、accepted、rejected、expired、delivered、failed")
	// 占用冲突是贪心匹配在高峰时的代价：很多单同时看中同一个最近的骑手，只有一个占上。
	// 它相对 offered 的比例是要不要做批量匹配的依据。
	offerConflicts = otelx.Counter(meter, "dispatch.offer.conflicts",
		"匹配时候选的骑手占不上的次数（已经被别的单占了，或者被停用了）")
	matchRounds = otelx.Counter(meter, "dispatch.match.rounds",
		"匹配的次数，按结果分：offered、no_rider（圈里没有能派的骑手）、unavailable（位置索引降级）、stale（这一单已经被别人推进了）")
	matchCandidates = otelx.SizeHistogram(meter, "dispatch.match.candidates",
		"一次匹配里试着去占的骑手数", 0, 1, 2, 3, 5, 10, 20, 50)
	// 名字以 .delay 结尾：otelx 给它用到 30 分钟的桶，派单的总时限是 10 分钟。
	acceptDelay = otelx.Histogram(meter, "dispatch.accept.delay",
		"从订单付款到有骑手接单的时长")
	offerDistance = otelx.SizeHistogram(meter, "dispatch.offer.distance",
		"派出去的单里骑手到门店的直线距离，米", 100, 250, 500, 1000, 2000, 4000)
	// 用户轮询配送进展时，接了单的骑手的位置给没给出去（ADR-0086）。offline 多说明骑手端断线多，
	// unavailable 是位置索引降级的那段时间；两样用户看到的都是“状态还在、图上的骑手不动了”。
	trackLocations = otelx.Counter(meter, "dispatch.track.locations",
		"查配送进展时读骑手位置的次数，按结果分：shown（给了）、offline（骑手超过在线的时限没有上报）、unavailable（位置索引降级或读失败）")
	busyReconciled = otelx.Counter(meter, "dispatch.busy.reconciled",
		"对账改掉的 rider:busy 的条目数，按方向分：added（MySQL 说忙、Redis 里没有）、removed（Redis 说忙、MySQL 说闲）")
)

// 标签预先建好。
var (
	trCreated   = metric.WithAttributes(attribute.String("transition", "created"))
	trOffered   = metric.WithAttributes(attribute.String("transition", "offered"))
	trAccepted  = metric.WithAttributes(attribute.String("transition", "accepted"))
	trRejected  = metric.WithAttributes(attribute.String("transition", "rejected"))
	trExpired   = metric.WithAttributes(attribute.String("transition", "expired"))
	trDelivered = metric.WithAttributes(attribute.String("transition", "delivered"))
	trFailed    = metric.WithAttributes(attribute.String("transition", "failed"))

	matchOffered     = metric.WithAttributes(attribute.String("result", "offered"))
	matchNoRider     = metric.WithAttributes(attribute.String("result", "no_rider"))
	matchUnavailable = metric.WithAttributes(attribute.String("result", "unavailable"))
	matchStale       = metric.WithAttributes(attribute.String("result", "stale"))

	trackShown       = metric.WithAttributes(attribute.String("result", "shown"))
	trackOffline     = metric.WithAttributes(attribute.String("result", "offline"))
	trackUnavailable = metric.WithAttributes(attribute.String("result", "unavailable"))

	reconAdded   = metric.WithAttributes(attribute.String("change", "added"))
	reconRemoved = metric.WithAttributes(attribute.String("change", "removed"))
)
