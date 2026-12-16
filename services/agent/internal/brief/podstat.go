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

const titlePodStat = "TCP retransmission and memory outside the service"

// 列不列出来的阈值（设计 6b 补观测第 7 节）。对所有 Pod 一样，从平时的底数定，不从哪个场景定：
// 各 Pod 从开机算起的重传率最高 0.044%（含压测），other 平时只有探针脚本那几个进程，接近 0。
const (
	minRetransRatio = 0.005
	minRetransSegs  = 20
	minOtherBytes   = 32 << 20
)

// podStatQuery 是一个时刻所有 Pod 的重传和容器里两类进程的内存。pods 这一项只用来认出“没有采集”：
// 下面的表平时是空的，分不出是没有异常还是没有数据。
func podStatQuery() string {
	rate := func(metric string) string { return fmt.Sprintf(`sum by (namespace, pod, node) (rate(%s[5m]))`, metric) }
	mem := func(origin string) string {
		return fmt.Sprintf(`sum by (namespace, pod, container) (podstat_container_memory_anon_bytes{origin=%q})`, origin)
	}
	return union(
		sig{"pods", `count(podstat_tcp_out_segs_total)`},
		sig{"ratio", rate("podstat_tcp_retrans_segs_total") + ` / (` + rate("podstat_tcp_out_segs_total") + ` > 0)`},
		sig{"segs", `sum by (namespace, pod, node) (increase(podstat_tcp_retrans_segs_total[5m]))`},
		sig{"entrypoint", mem("entrypoint")},
		sig{"other", mem("other")},
	)
}

func podStatKey(l map[string]string) string {
	k := l["namespace"] + "/" + l["pod"]
	if c := l["container"]; c != "" {
		k += "/" + c
	}
	return k
}

// podStatSection 只列现在超过阈值的：几十个 Pod 里平时一个都没有，全列出来是噪声。
func podStatSection(ctx context.Context, p *promEnv, now time.Time) loop.BriefSection {
	sec := loop.BriefSection{Title: titlePodStat}
	times := []time.Time{now, now.Add(-ago30m), now.Add(-ago3h)}
	names := []string{"now", "30m ago", "3h ago"}
	ss := p.query(ctx, podStatQuery(), times, podStatKey)
	sec.Raw = joinRaw(snapshotsRaw("podstat", ss, times)...)
	if err := ss[0].err; err != nil {
		sec.Failed = true
		sec.Text = "not retrieved: " + errText(err)
		return sec
	}
	pods := ss[0].get("pods", "/")
	if !pods.ok || pods.v == 0 {
		sec.Failed = true
		sec.Text = "not retrieved: there are no podstat_* series now, so this says nothing about retransmission or memory"
		return sec
	}

	var tcp, mem []row
	for _, k := range slices.Sorted(maps.Keys(ss[0].vals["ratio"])) {
		ratio, segs := cells(ss, "ratio", k), cells(ss, "segs", k)
		if ratio[0].v <= minRetransRatio || segs[0].v < minRetransSegs {
			continue
		}
		tcp = append(tcp, row{
			cols:  []string{k, ss[0].labels["ratio"][k]["node"], fmtCells(ratio, fmtPct), fmtCells(segs, fmtInt)},
			score: ratio[0].v,
		})
	}
	for _, k := range slices.Sorted(maps.Keys(ss[0].vals["other"])) {
		other := cells(ss, "other", k)
		if other[0].v <= minOtherBytes {
			continue
		}
		mem = append(mem, row{
			cols:  []string{k, fmtCells(other, fmtMiB), fmtCells(cells(ss, "entrypoint", k), fmtMiB)},
			score: other[0].v,
		})
	}

	var b strings.Builder
	fmt.Fprintf(&b, "All namespaces, %s pods covered. Each cell is now|30m ago|3h ago; \"-\" = no data then, \"?\" = query failed. Only pods over a threshold now are listed.\n", fmtInt(pods.v))
	fmt.Fprintf(&b, "\nTCP retransmission over 5m (listed above %s and %d segments):\n", fmtPct(minRetransRatio), minRetransSegs)
	if len(tcp) == 0 {
		b.WriteString("none\n")
	} else {
		writeTable(&b, []string{"pod", "node", "retransmitted", "segments"}, tcp, maxSectionBytes/3)
	}
	fmt.Fprintf(&b, "\nAnonymous memory in MiB of processes that the container's entrypoint did not start (listed above %s MiB):\n", fmtMiB(minOtherBytes))
	if len(mem) == 0 {
		b.WriteString("none\n")
	} else {
		writeTable(&b, []string{"pod/container", "other", "entrypoint"}, mem, maxSectionBytes/3)
	}
	failedColumns(&b, "column", ss, names)
	b.WriteString("\nA retransmission is counted in the pod that sent the segment; traffic to the local sidecar is in the same total and dilutes the ratio. " +
		"Neither memory column includes page cache or tmpfs.\n" +
		"Queries used: podstat_tcp_retrans_segs_total, podstat_tcp_out_segs_total, podstat_tcp_timeouts_total{namespace, pod, node}; " +
		"podstat_container_memory_anon_bytes{namespace, pod, node, container, origin=\"entrypoint|other\"}.\n")
	sec.Text = b.String()
	return sec
}
