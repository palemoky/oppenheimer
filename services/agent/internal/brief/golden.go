package brief

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
)

const titleGolden = "Service golden signals"

// ingressJob 是 Envoy Gateway 入口的抓取任务（deploy/cluster/monitoring/ingress-podmonitor.yaml）。
// 入口只留了按状态码百位的计数，没有延迟的直方图，所以入口那一行没有 p99。
const ingressJob = "monitoring/ingress-envoy"

// grpcErrCodes 是算作服务端故障的 gRPC 状态码。FAILED_PRECONDITION（降级，errx.Degraded）、
// RESOURCE_EXHAUSTED（限流）、NOT_FOUND、INVALID_ARGUMENT 这些是正常的业务结果，不算；
// CANCELLED 是调用方自己放弃，也不算（它多半是上游超时的影子，在上游那一行看）。
const grpcErrCodes = "UNKNOWN|DEADLINE_EXCEEDED|INTERNAL|UNAVAILABLE|DATA_LOSS|UNIMPLEMENTED"

// kind 是一种对外的接口：每个服务按它有的接口出一行或几行。
type kind struct {
	name  string // sig 的前缀，也是表里 kind 那一列
	label string // 表里 service 那一列的写法，%s 是服务名
	p99   bool   // 有没有延迟
}

var kinds = []kind{
	{"ingress", "ingress->%s", false},
	{"http", "%s", true},
	{"grpc", "%s", true},
	{"consumer", "%s", true},
}

// goldenQuery 是一个时刻的黄金信号：入口、HTTP 服务端、gRPC 服务端、Kafka 消费者各三个信号，加上 CDC 管道。
// 每个服务都有的信号，按 service_name 分组，不按服务名单写死：新加的服务自动出现。
func goldenQuery(ns string) string {
	sel := fmt.Sprintf(`k8s_namespace_name=%q`, ns)
	by := "k8s_namespace_name, service_name"
	ingSel := fmt.Sprintf(`job=%q, envoy_cluster_name=~"httproute/%s/.+"`, ingressJob, ns)
	// 入口的集群名是 httproute/<命名空间>/<路由>/rule/<n>，取出路由名，同一个路由的几条规则加在一起。
	ingress := func(metric, extra string) string {
		return fmt.Sprintf(`sum by (service_name) (label_replace(rate(%s{%s%s}[5m]), "service_name", "$1", "envoy_cluster_name", "httproute/[^/]+/([^/]+)/.*"))`, metric, ingSel, extra)
	}
	rate := func(metric, extra string) string {
		return fmt.Sprintf(`sum by (%s) (rate(%s{%s%s}[5m]))`, by, metric, sel, extra)
	}
	p99 := func(metric string) string {
		return fmt.Sprintf(`histogram_quantile(0.99, sum by (%s, le) (rate(%s{%s}[5m])))`, by, metric, sel)
	}
	return union(
		sig{"ingress_req", ingress("envoy_cluster_upstream_rq_total", "")},
		sig{"ingress_err", ingress("envoy_cluster_upstream_rq_xx", `, envoy_response_code_class="5"`)},
		sig{"http_req", rate("http_server_request_duration_seconds_count", "")},
		sig{"http_err", rate("http_server_request_duration_seconds_count", `, http_response_status_code=~"5.."`)},
		sig{"http_p99", p99("http_server_request_duration_seconds_bucket")},
		sig{"grpc_req", rate("rpc_server_call_duration_seconds_count", "")},
		sig{"grpc_err", rate("rpc_server_call_duration_seconds_count", fmt.Sprintf(`, rpc_response_status_code=~%q`, grpcErrCodes))},
		sig{"grpc_p99", p99("rpc_server_call_duration_seconds_bucket")},
		sig{"consumer_req", rate("kafkax_consumer_process_duration_seconds_count", "")},
		sig{"consumer_err", rate("kafkax_consumer_process_duration_seconds_count", `, outcome="error"`)},
		sig{"consumer_p99", p99("kafkax_consumer_process_duration_seconds_bucket")},
		sig{"cdc_events", fmt.Sprintf(`sum by (k8s_namespace_name, pipeline) (rate(cdc_events_total{%s}[5m]))`, sel)},
		sig{"cdc_lag", fmt.Sprintf(`max by (k8s_namespace_name, pipeline) (cdc_lag_ms{%s})`, sel)},
		sig{"cdc_fail", fmt.Sprintf(`sum by (k8s_namespace_name, pipeline) (increase(cdc_pipeline_failures_total{%s}[5m]))`, sel)},
	)
}

// goldenKey：CDC 的几个信号按管道分行，其余按服务。
func goldenKey(l map[string]string) string {
	if p, ok := l["pipeline"]; ok {
		return p
	}
	return l["service_name"]
}

func goldenSection(ctx context.Context, p *promEnv, ns string, now time.Time) loop.BriefSection {
	sec := loop.BriefSection{Title: titleGolden}
	times := []time.Time{now, now.Add(-ago30m), now.Add(-ago3h)}
	names := []string{"now", "30m ago", "3h ago"}
	ss := p.query(ctx, goldenQuery(ns), times, goldenKey)
	sec.Raw = joinRaw(snapshotsRaw("golden signals", ss, times)...)
	if failed, why := allFailed(ss); failed {
		sec.Failed = true
		sec.Text = "not retrieved: " + why
		return sec
	}

	var rows []row
	for _, k := range kinds {
		keys := map[string]bool{}
		for _, s := range ss {
			for _, key := range s.keys(k.name+"_req", k.name+"_p99") {
				keys[key] = true
			}
		}
		for _, svc := range slices.Sorted(maps.Keys(keys)) {
			req := cells(ss, k.name+"_req", svc)
			errs := cells(ss, k.name+"_err", svc)
			ratio := make([]cell, len(req))
			for i, r := range req {
				switch {
				case r.failed:
					ratio[i] = cell{failed: true}
				case !r.ok || r.v == 0:
					ratio[i] = cell{} // 没有请求，比例没有意义
				default:
					e := errs[i]
					ratio[i] = cell{v: e.v / r.v, ok: true} // 没有错误的序列就是 0
				}
			}
			p99 := "n/a"
			var lat []cell
			if k.p99 {
				lat = cells(ss, k.name+"_p99", svc)
				p99 = fmtCells(lat, fmtMs)
			}
			rows = append(rows, row{
				cols:  []string{fmt.Sprintf(k.label, svc), k.name, fmtCells(req, sig3), fmtCells(ratio, fmtPct), p99},
				score: max(change(req), change(ratio)*10, change(lat)),
			})
		}
	}

	var b strings.Builder
	b.WriteString("Per service and interface: request rate (req/s), server error ratio and p99 latency (ms), each over 5m. Each cell is now|30m ago|3h ago; \"-\" = no data then (no traffic, or not running), \"?\" = query failed.\n")
	var cdcRows []row
	cdcKeys := map[string]bool{}
	for _, s := range ss {
		for _, key := range s.keys("cdc_events", "cdc_lag") {
			cdcKeys[key] = true
		}
	}
	for _, pl := range slices.Sorted(maps.Keys(cdcKeys)) {
		ev, lag, fail := cells(ss, "cdc_events", pl), cells(ss, "cdc_lag", pl), cells(ss, "cdc_fail", pl)
		cdcRows = append(cdcRows, row{
			cols:  []string{pl, fmtCells(ev, sig3), fmtCells(lag, sig3), fmtCells(fail, fmtInt)},
			score: max(change(ev), change(lag)),
		})
	}
	// 表后面的说明和指标名大约 900 字节；CDC 的表通常两三行，给它留 400。
	const footerRoom, cdcRoom = 900, 400
	if len(rows) == 0 {
		b.WriteString("No request metrics found for any service.\n")
	} else {
		writeTable(&b, []string{"service", "kind", "req/s", "errors", "p99 ms"}, rows, maxSectionBytes-footerRoom-cdcRoom-b.Len())
	}
	if len(cdcRows) > 0 {
		b.WriteString("CDC pipelines (binlog -> Kafka):\n")
		writeTable(&b, []string{"pipeline", "events/s", "lag ms", "failures/5m"}, cdcRows, max(maxSectionBytes-footerRoom-b.Len(), cdcRoom))
	}
	failedColumns(&b, "column", ss, names)
	b.WriteString("Errors: http = 5xx; grpc = " + strings.ReplaceAll(grpcErrCodes, "|", ", ") + " (FAILED_PRECONDITION = degraded and RESOURCE_EXHAUSTED = rate limited are not counted); consumer = outcome=\"error\". With little traffic p99 is noisy.\n")
	b.WriteString("Not exhaustive: per-method, per-route and client-side metrics exist too.\n")
	fmt.Fprintf(&b, "Queries used (all with k8s_namespace_name=%q, by service_name): http_server_request_duration_seconds_{count,bucket}{http_response_status_code, http_route}, rpc_server_call_duration_seconds_{count,bucket}{rpc_response_status_code, rpc_method}, kafkax_consumer_process_duration_seconds_{count,bucket}{outcome, messaging_destination_name, messaging_consumer_group_name}, cdc_events_total, cdc_lag_ms, cdc_pipeline_failures_total{pipeline}; ingress: envoy_cluster_upstream_rq_total, envoy_cluster_upstream_rq_xx{job=%q, envoy_cluster_name=~\"httproute/%s/.+\", envoy_response_code_class}.\n", ns, ingressJob, ns)
	sec.Text = b.String()
	return sec
}
