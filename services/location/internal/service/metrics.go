package service

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/palemoky/oppenheimer/pkg/otelx"
)

// location 的业务指标。每个接口的次数、耗时、gRPC 状态码由 pkg/grpcx 自动记，这里只记它看不到的。
//
// 标签只有有限的几种取值：结果、操作、索引的种类。坐标、门店号、骑手号、城市号都不进标签
// （每种标签组合是一条独立的时间序列），门店号和骑手号放在 span 上。
var (
	meter = otelx.Meter("github.com/palemoky/oppenheimer/services/location/internal/service")

	// 候选数是这个服务里最值得看的一个数：它直接决定附近查询的耗时，而且只取决于查询落在哪（商圈还是郊区）和半径多大。
	// p99 涨了而 QPS 没变时先看它：是不是某个区域的门店变密了，该用更细的格子。
	storeCandidates = otelx.SizeHistogram(meter, "location.stores.nearby.candidates",
		"一次附近门店查询里索引取出的候选数（过滤之前），按索引的种类分",
		1, 10, 50, 100, 500, 1000, 5000, 10000, 50000)
	storeHits = otelx.SizeHistogram(meter, "location.stores.nearby.hits",
		"一次附近门店查询返回的门店数", 0, 1, 5, 10, 20, 50, 100)

	deliveryChecks = otelx.Counter(meter, "location.delivery.checks",
		"配送范围判断的次数，按结果分：deliverable、out_of_zone、store_not_found")

	riderReports = otelx.Counter(meter, "location.rider.reports",
		"位置上报的次数，按结果分：accepted（生效）、dropped（过期、乱序、重复、下线之前发出的）")
	riderDegraded = otelx.Counter(meter, "location.rider.degraded",
		"骑手位置索引的操作因为降级没有执行的次数，按操作分（report、offline、nearby、sweep）和原因分（switch_off、breaker_open、failed）")
	riderSwept = otelx.Counter(meter, "location.rider.swept",
		"后台清理删掉的过期骑手数")
)

// 标签预先建好，热路径上不分配。
var (
	checkDeliverable = metric.WithAttributes(attribute.String("result", "deliverable"))
	checkOutOfZone   = metric.WithAttributes(attribute.String("result", "out_of_zone"))
	checkNotFound    = metric.WithAttributes(attribute.String("result", "store_not_found"))

	reportAccepted = metric.WithAttributes(attribute.String("result", "accepted"))
	reportDropped  = metric.WithAttributes(attribute.String("result", "dropped"))
)

// 骑手位置索引的四种操作和三种没有执行的原因。
const (
	opReport  = "report"
	opOffline = "offline"
	opNearby  = "nearby"
	opSweep   = "sweep"

	causeSwitchOff   = "switch_off"
	causeBreakerOpen = "breaker_open"
	causeFailed      = "failed"
)

// degradedOpts 是 riderDegraded 的全部标签组合。
var degradedOpts = func() map[[2]string]metric.AddOption {
	m := map[[2]string]metric.AddOption{}
	for _, op := range []string{opReport, opOffline, opNearby, opSweep} {
		for _, cause := range []string{causeSwitchOff, causeBreakerOpen, causeFailed} {
			m[[2]string{op, cause}] = metric.WithAttributes(attribute.String("op", op), attribute.String("cause", cause))
		}
	}
	return m
}()

func countDegraded(ctx context.Context, op, cause string) {
	if opt, ok := degradedOpts[[2]string{op, cause}]; ok {
		riderDegraded.Add(ctx, 1, opt)
	}
}

// setSpanInt 把一个整数记在 ctx 当前的 span 上。ctx 里没有 span 或者 span 没被采样时什么也不做。
//
// pkg/otelx 里有 SetOrder、SetUser，没有门店和骑手的；10a 不改 pkg/，先放在这里，以后挪过去。
func setSpanInt(ctx context.Context, key string, v int64) {
	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		span.SetAttributes(attribute.Int64(key, v))
	}
}

// span 上的属性名，和 pkg/otelx 的 app.order_id、app.user_id 一个风格。
const (
	spanStoreID = "app.store_id"
	spanRiderID = "app.rider_id"
	spanCityID  = "app.city_id"
)
