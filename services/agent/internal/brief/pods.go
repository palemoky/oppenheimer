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

const titlePods = "Pods"

// appContainers 去掉 cAdvisor 里 Pod 级的汇总（container=""）、pause 容器和 Istio 边车：
// 只看业务容器，边车的资源在 Istio 的大盘里另看，混在一起会掩盖业务进程自己的变化。
const appContainers = `container!~"|POD|istio-proxy"`

// podsQuery 是一个时刻每个 Pod 的资源：cAdvisor 的 CPU 和工作集，OTel 的 goroutine 数和 Go 运行时内存，
// kube-state-metrics 的重启次数。OTel 的标签是 k8s_namespace_name、k8s_pod_name，改名成 namespace、pod 和另外两种对齐。
func podsQuery(ns string) string {
	cad := fmt.Sprintf(`namespace=%q, %s`, ns, appContainers)
	otel := func(metric, extra string) string {
		return fmt.Sprintf(`sum by (namespace, pod) (label_replace(label_replace(%s{k8s_namespace_name=%q%s}, "pod", "$1", "k8s_pod_name", "(.*)"), "namespace", "$1", "k8s_namespace_name", "(.*)"))`, metric, ns, extra)
	}
	return union(
		sig{"cpu", fmt.Sprintf(`sum by (namespace, pod) (rate(container_cpu_usage_seconds_total{%s}[5m]))`, cad)},
		sig{"mem", fmt.Sprintf(`sum by (namespace, pod) (container_memory_working_set_bytes{%s})`, cad)},
		sig{"goroutines", otel("go_goroutine_count", "")},
		sig{"gomem", otel("go_memory_used_bytes", `, go_memory_type="other"`)},
		sig{"restarts", fmt.Sprintf(`sum by (namespace, pod) (kube_pod_container_status_restarts_total{namespace=%q})`, ns)},
	)
}

func podKey(l map[string]string) string { return l["pod"] }

func podsSection(ctx context.Context, p *promEnv, ns string, now time.Time) loop.BriefSection {
	sec := loop.BriefSection{Title: titlePods}
	times := []time.Time{now, now.Add(-ago30m)}
	names := []string{"now", "30m ago"}
	ss := p.query(ctx, podsQuery(ns), times, podKey)
	sec.Raw = joinRaw(snapshotsRaw("pods", ss, times)...)
	if failed, why := allFailed(ss); failed {
		sec.Failed = true
		sec.Text = "not retrieved: " + why
		return sec
	}
	// 一个 Pod 在某个时刻“在”，看 cAdvisor 有没有它的容器：已经结束的 Job 的 Pod 只剩 kube-state-metrics 的序列，不列。
	present := func(s snapshot) map[string]bool {
		m := map[string]bool{}
		for _, k := range s.keys("cpu", "mem") {
			m[k] = true
		}
		return m
	}
	nowPods, pastPods := present(ss[0]), present(ss[1])
	all := maps.Clone(nowPods)
	maps.Copy(all, pastPods)

	var rows []row
	newPods, gone := 0, 0
	for _, pod := range slices.Sorted(maps.Keys(all)) {
		cpu, mem := cells(ss, "cpu", pod), cells(ss, "mem", pod)
		gor, gomem := cells(ss, "goroutines", pod), cells(ss, "gomem", pod)
		name := pod
		score := max(change(cpu), change(mem), change(gor), change(gomem))
		switch {
		case ss[1].err == nil && !pastPods[pod]:
			name += " *"
			newPods++
			score = max(score, 1)
		case ss[0].err == nil && !nowPods[pod]:
			name += " (gone)"
			gone++
			score = max(score, 1)
		}
		restarts := "-"
		if r := ss[0].get("restarts", pod); r.failed {
			restarts = "?"
		} else if r.ok {
			restarts = fmtInt(r.v)
			if past := ss[1].get("restarts", pod); past.ok && r.v > past.v {
				restarts += fmt.Sprintf(" (+%s)", fmtInt(r.v-past.v))
				score = max(score, 10)
			}
		}
		rows = append(rows, row{
			cols:  []string{name, fmtCells(cpu, fmtMilli), fmtCells(mem, fmtMiB), fmtCells(gor, fmtInt), fmtCells(gomem, fmtMiB), restarts},
			score: score,
		})
	}

	var b strings.Builder
	fmt.Fprintf(&b, "Pods in namespace %s. Each cell is now|30m ago; \"-\" = no data, \"?\" = query failed. CPU in millicores (5m rate) and memory working set in MiB, app containers only (no istio-proxy); goroutines and Go runtime memory (non-stack, MiB) from the Go SDK. Restarts: total now (+ since 30m ago).\n", ns)
	if len(rows) == 0 {
		b.WriteString("No running pods found in the metrics.\n")
	} else {
		writeTable(&b, []string{"pod", "cpu m", "mem MiB", "goroutines", "go mem MiB", "restarts"}, rows, maxSectionBytes-700-b.Len())
	}
	if newPods > 0 {
		fmt.Fprintf(&b, "* = not running 30m ago (%d pods).\n", newPods)
	}
	if gone > 0 {
		fmt.Fprintf(&b, "(gone) = running 30m ago but not now (%d pods).\n", gone)
	}
	failedColumns(&b, "column", ss, names)
	fmt.Fprintf(&b, "Queries used: container_cpu_usage_seconds_total, container_memory_working_set_bytes{namespace=%q, pod, container}; go_goroutine_count, go_memory_used_bytes{go_memory_type}{k8s_namespace_name=%q, k8s_pod_name, service_name}; kube_pod_container_status_restarts_total{namespace, pod, container}.\n", ns, ns)
	sec.Text = b.String()
	return sec
}
