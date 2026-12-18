package brief

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool/prom"
)

const titleAlerts = "Alerts"

// metaAlerts 是 kube-prometheus-stack 自带的“告警链路本身活着”的告警，一直在响，和系统的状态无关。
var metaAlerts = []string{"Watchdog", "InfoInhibitor"}

// exporterLabels 是 kube-state-metrics 这类“替别人报指标”的 exporter 自己的标签：
// 告警的对象在 namespace、cronjob、deployment 这些标签里，这几个说的是 exporter 那个 Pod，只会误导。
var exporterLabels = []string{"job", "instance", "pod", "container", "service", "endpoint"}

// maxLabelValue 是一个标签值最多写多长。
const maxLabelValue = 80

func alertsSection(ctx context.Context, cfg prom.Config, now time.Time) loop.BriefSection {
	sec := loop.BriefSection{Title: titleAlerts}
	alerts, raw, err := prom.AlertsWithRaw(ctx, cfg)
	if err != nil {
		sec.Failed = true
		sec.Text = "not retrieved: " + errText(err)
		return sec
	}
	sec.Raw = raw
	alerts = slices.DeleteFunc(alerts, func(a prom.Alert) bool {
		return slices.Contains(metaAlerts, a.Labels["alertname"]) || (a.State != "firing" && a.State != "pending")
	})
	// 新的在前：刚开始响的最可能和这次的问题有关，开始得早的多半是背景。
	slices.SortStableFunc(alerts, func(x, y prom.Alert) int {
		if c := y.ActiveAt.Compare(x.ActiveAt); c != 0 {
			return c
		}
		return cmp.Compare(x.Labels["alertname"], y.Labels["alertname"])
	})

	var b strings.Builder
	if len(alerts) == 0 {
		b.WriteString("No alerts are firing or pending (Watchdog excluded).\n")
	} else {
		firing := 0
		for _, a := range alerts {
			if a.State == "firing" {
				firing++
			}
		}
		fmt.Fprintf(&b, "%d alerts (%d firing, %d pending), newest first. Times are UTC; now is %s.\n",
			len(alerts), firing, len(alerts)-firing, now.UTC().Format(time.RFC3339))
		const footerRoom = 400
		for i, a := range alerts {
			line := alertLine(a, now)
			if b.Len()+len(line)+footerRoom > maxSectionBytes {
				fmt.Fprintf(&b, "(%d older alerts not shown; use prom_alerts for the full list)\n", len(alerts)-i)
				break
			}
			b.WriteString(line)
		}
		b.WriteString("Alerts that started long before the problem you are looking at are usually background, not its cause. prom_rule shows what an alert checks.\n")
	}
	b.WriteString("Queries used: Prometheus /api/v1/alerts (the same as the ALERTS{alertname, alertstate} series).\n")
	sec.Text = b.String()
	return sec
}

func alertLine(a prom.Alert, now time.Time) string {
	var b strings.Builder
	b.WriteString(cmp.Or(a.Labels["alertname"], "(no alertname)") + " " + a.State)
	if sev := a.Labels["severity"]; sev != "" {
		b.WriteString(" severity=" + sev)
	}
	if !a.ActiveAt.IsZero() && a.ActiveAt.Year() > 1 {
		fmt.Fprintf(&b, " since %s (%s ago)", a.ActiveAt.UTC().Format(time.RFC3339), fmtAgo(now.Sub(a.ActiveAt)))
	}
	rest := maps.Clone(a.Labels)
	for _, k := range []string{"alertname", "severity", "prometheus"} {
		delete(rest, k)
	}
	if rest["job"] == "kube-state-metrics" {
		for _, k := range exporterLabels {
			delete(rest, k)
		}
	} else {
		delete(rest, "endpoint")
	}
	for _, k := range slices.Sorted(maps.Keys(rest)) {
		v := rest[k]
		if len(v) > maxLabelValue {
			v = strings.ToValidUTF8(v[:maxLabelValue], "") + "…"
		}
		fmt.Fprintf(&b, " %s=%s", k, v)
	}
	b.WriteString("\n")
	return b.String()
}

// fmtAgo 把时长写成 3h12m、45m、40s 这样。
func fmtAgo(d time.Duration) string {
	if d < 0 {
		return "0s"
	}
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 48*time.Hour:
		h := int(d.Hours())
		m := int(d.Minutes()) - h*60
		if m == 0 {
			return fmt.Sprintf("%dh", h)
		}
		return fmt.Sprintf("%dh%dm", h, m)
	}
	return fmt.Sprintf("%dd", int(d.Hours()/24))
}
