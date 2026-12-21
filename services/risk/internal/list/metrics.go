package list

import (
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/palemoky/oppenheimer/pkg/otelx"
)

// 名单的指标。标签只有名单类型、确认的结果和同步的结果这几个枚举；键和值一律不进标签。
// 过滤器全阴性的路径（绝大多数请求）不记任何指标：那条路径要求零分配，而它的次数等于决策次数，别处已经有了。
var (
	meter = otelx.Meter("github.com/palemoky/oppenheimer/services/risk/internal/list")

	confirms = otelx.Counter(meter, "risk.list.confirms",
		"过滤器阳性之后的确认次数，按结果分：cache_hit 缓存命中；shared 等了别人的同一个查询；listed、not_listed 查了库"+
			"（not_listed 是误判，或者已经移除、换了类型的键留下的位）；unavailable 确认不了（库出错、超时、熔断）")
	pollRounds = otelx.Counter(meter, "risk.list.poll.rounds",
		"增量同步的轮数，按结果分：ok、error")
	rebuildRounds = otelx.Counter(meter, "risk.list.rebuild.rounds",
		"全量重建的次数，按结果分：ok、error")
	filterKeys = otelx.Gauge(meter, "risk.list.filter.keys",
		"上一次全量重建时每种名单的过滤器里放了多少个键，按名单类型分")
	filterFPR = otelx.Gauge(meter, "risk.list.filter.fpr_ppm",
		"上一次全量重建后按置位比例估计的过滤器误判率，百万分之几，按名单类型分；目标是 1000")
)

// 标签预先建好。
var (
	outcomeCacheHit    = metric.WithAttributes(attribute.String("outcome", "cache_hit"))
	outcomeShared      = metric.WithAttributes(attribute.String("outcome", "shared"))
	outcomeListed      = metric.WithAttributes(attribute.String("outcome", "listed"))
	outcomeNotListed   = metric.WithAttributes(attribute.String("outcome", "not_listed"))
	outcomeUnavailable = metric.WithAttributes(attribute.String("outcome", "unavailable"))

	resultOK    = metric.WithAttributes(attribute.String("result", "ok"))
	resultError = metric.WithAttributes(attribute.String("result", "error"))

	typeOpts = [...]metric.RecordOption{
		Black: metric.WithAttributes(attribute.String("type", Black.String())),
		White: metric.WithAttributes(attribute.String("type", White.String())),
		Grey:  metric.WithAttributes(attribute.String("type", Grey.String())),
	}
)

// observeSyncAge 登记“离上一次成功同步多久了”（毫秒）。同步一直失败时它一直涨，用来报警：
// 那段时间里用的是旧快照，新加的黑名单不生效。
func observeSyncAge(l *Lists) (unregister func(), err error) {
	return otelx.ObserveGauge(meter, "risk.list.sync.age_ms",
		"离上一次成功同步名单（增量或全量）过了多少毫秒；一直涨说明同步在失败，用的是旧名单",
		func() int64 { return l.SyncAge().Milliseconds() })
}
