// Package eval 是诊断 Agent 的评测：在一次故障注入期间，在本机并发跑若干次诊断（参赛者），
// 配置各不相同（变体），每个变体跑几遍，所有参赛者拿到同一个问题。
//
//	question  决定问什么、什么时候开始（等注入之后的第一批告警，等不到就用报告或者巡检的问题），写出 trigger.json
//	diagnose  按变体清单并发跑全部参赛者，每次一个和 serve 一样的运行目录，最后写 diagnose.json
//
// 评测不上报 agent.* 指标（不调 otelx.Setup，也不记 runJob 里那些）：评测的次数不能混进线上 Agent 的大盘。
package eval

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/tool/prom"
	"github.com/palemoky/oppenheimer/services/agent/internal/trigger"
)

// 问题的来源。
const (
	// SourceAlert 是注入之后触发的告警。
	SourceAlert = "alert"
	// SourceReport 是等不到告警时，人给的一句话（例如“下单变慢了”）。
	SourceReport = "report"
	// SourcePatrol 是等不到告警、也没有人报告时的例行巡检。
	SourcePatrol = "patrol"
)

// PatrolQuestion 是巡检的问题。
const PatrolQuestion = "Routine check: is anything in the system abnormal right now?"

// pollTimeout 是查一次 Prometheus 告警的时限。
const pollTimeout = 10 * time.Second

// Trigger 是 trigger.json：问什么、为什么问这个、什么时候定下来的。
type Trigger struct {
	Question  string    `json:"question"`
	Source    string    `json:"source"`
	Since     time.Time `json:"since"`
	DecidedAt time.Time `json:"decided_at"`
	// Alerts 是问题里的告警，来源是 alert 时才有。
	Alerts []TriggerAlert `json:"alerts,omitzero"`
}

// TriggerAlert 是问题里的一条告警。
type TriggerAlert struct {
	Name     string    `json:"name"`
	ActiveAt time.Time `json:"active_at"`
}

// QuestionConfig 是 DecideQuestion 的配置。
type QuestionConfig struct {
	// Since 是注入的时刻：activeAt 早于它的告警是注入之前就有的，不算。
	Since time.Time
	// Wait 是最长等多久（从开始等算起）。
	Wait time.Duration
	// Poll 是多久查一次。
	Poll time.Duration
	// PendingWait 大于 0 时：等满 Wait 还没有告警在响，但有注入之后新出现的 pending 告警，就接着等它响，
	// 最多再等这么久；这期间 pending 的都消失了就不再等。见设计 6b 第 2 节第 3 项。
	PendingWait time.Duration
	// Report 是等不到告警时用的一句话，空的用巡检的问题。
	Report string
	// Alerts 读 Prometheus 当前的告警（prom.Alerts，已经去掉了隐藏命名空间的）。测试里换掉。
	Alerts func(ctx context.Context) ([]prom.Alert, error)
	// Now 为 nil 时用 time.Now。
	Now    func() time.Time
	Logger *slog.Logger
}

// DecideQuestion 每 Poll 查一次告警，找到注入之后触发、值得诊断的告警就用它们出问题；
// 等满 Wait 还没有，就用 Report（来源 report）或者巡检的问题（来源 patrol）。
//
// PendingWait 大于 0 时，等满 Wait 那一刻如果最近一次成功的查询里有注入之后新出现、值得诊断的 pending 告警，
// 就接着按 Poll 查：其中有告警响了照常出告警的问题；这样的 pending 告警全没了、或者又过了 PendingWait，
// 才退成 report 或巡检。告警规则的 for 子句会让故障已经被看到、告警却还没响，这时退成巡检就丢了一条现成的线索。
//
// 每一次查询都失败时返回错误：地址写错了不该悄悄变成一次巡检。
func DecideQuestion(ctx context.Context, cfg QuestionConfig) (Trigger, error) {
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	logger := cmp.Or(cfg.Logger, slog.New(slog.DiscardHandler))
	if cfg.Poll <= 0 {
		return Trigger{}, errors.New("poll interval must be positive")
	}
	deadline := now().Add(cfg.Wait)
	var lastErr error
	succeeded := false
	// pending 是最近一次成功的查询里有没有值得等的 pending 告警；extended 是已经在多等 PendingWait 了。
	pending, extended := false, false
	for {
		pollCtx, cancel := context.WithTimeout(ctx, pollTimeout)
		alerts, err := cfg.Alerts(pollCtx)
		cancel()
		switch {
		case err != nil && ctx.Err() != nil:
			return Trigger{}, fmt.Errorf("waiting for alerts: %w", ctx.Err())
		case err != nil:
			lastErr = err
			logger.WarnContext(ctx, "reading Prometheus alerts failed", "error", err)
		default:
			succeeded = true
			if picked := pickAlerts(alerts, cfg.Since, stateFiring); len(picked) > 0 {
				return alertTrigger(picked, cfg.Since, now()), nil
			}
			pending = len(pickAlerts(alerts, cfg.Since, statePending)) > 0
		}

		if extended && !pending {
			logger.InfoContext(ctx, "the pending alerts are gone, not waiting for them any longer")
			break
		}
		remaining := deadline.Sub(now())
		if remaining <= 0 && !extended && pending && cfg.PendingWait > 0 {
			extended = true
			deadline = deadline.Add(cfg.PendingWait)
			remaining = deadline.Sub(now())
			logger.InfoContext(ctx, "no alert is firing yet but some are pending, waiting longer", "pending_wait", cfg.PendingWait)
		}
		if remaining <= 0 {
			break
		}
		t := time.NewTimer(min(cfg.Poll, remaining))
		select {
		case <-ctx.Done():
			t.Stop()
			return Trigger{}, fmt.Errorf("waiting for alerts: %w", ctx.Err())
		case <-t.C:
		}
	}
	if !succeeded {
		return Trigger{}, fmt.Errorf("every read of the Prometheus alerts failed, last: %w", lastErr)
	}

	decided := now()
	tr := Trigger{Source: SourcePatrol, Since: cfg.Since.UTC(), DecidedAt: decided.UTC()}
	text := PatrolQuestion
	if r := strings.TrimSpace(cfg.Report); r != "" {
		tr.Source, text = SourceReport, r
	}
	// 和 POST /ask 把同一句话交给循环时的文本一样。
	tr.Question = trigger.AskQuestion(text, decided)
	return tr, nil
}

// 告警的状态（prom.Alert.State 的取值）。
const (
	stateFiring  = "firing"
	statePending = "pending"
)

// pickAlerts 挑出 since 之后触发、值得诊断、处于 state 的告警，按告警名、再按标签排好（结果确定）。
// firing 和 pending 用同一套筛选：等一条 pending 的告警，等的应该是它响了以后会被选上的那种。
func pickAlerts(alerts []prom.Alert, since time.Time, state string) []prom.Alert {
	var out []prom.Alert
	for _, a := range alerts {
		if a.State == state && !a.ActiveAt.IsZero() && !a.ActiveAt.Before(since) && trigger.Diagnosable(a.Labels) {
			out = append(out, a)
		}
	}
	slices.SortFunc(out, func(x, y prom.Alert) int {
		return cmp.Or(
			cmp.Compare(x.Labels["alertname"], y.Labels["alertname"]),
			cmp.Compare(labelKey(x.Labels), labelKey(y.Labels)),
		)
	})
	return out
}

func labelKey(labels map[string]string) string {
	var b strings.Builder
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		b.WriteString(k + "\x00" + labels[k] + "\x00")
	}
	return b.String()
}

// alertTrigger 用和 webhook 一样的方式（trigger.Question）把告警写成问题。
func alertTrigger(alerts []prom.Alert, since, decided time.Time) Trigger {
	wh := &trigger.Webhook{Status: "firing"}
	tr := Trigger{Source: SourceAlert, Since: since.UTC(), DecidedAt: decided.UTC()}
	for _, a := range alerts {
		wh.Alerts = append(wh.Alerts, trigger.Alert{
			Status: "firing", Labels: a.Labels, Annotations: a.Annotations, StartsAt: a.ActiveAt,
		})
		tr.Alerts = append(tr.Alerts, TriggerAlert{Name: a.Labels["alertname"], ActiveAt: a.ActiveAt.UTC()})
	}
	tr.Question = trigger.Question(wh, wh.Alerts, decided)
	return tr
}

// WriteTrigger 把 t 写到 path。
func WriteTrigger(path string, t Trigger) error {
	b, err := json.Marshal(t, jsontext.WithIndent("  "))
	if err != nil {
		return fmt.Errorf("encode trigger: %w", err)
	}
	if err := os.WriteFile(path, append(b, '\n'), 0o600); err != nil {
		return fmt.Errorf("write trigger: %w", err)
	}
	return nil
}

// ReadTrigger 读 WriteTrigger 写的文件。问题为空时返回错误。
func ReadTrigger(path string) (Trigger, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Trigger{}, fmt.Errorf("read trigger: %w", err)
	}
	var t Trigger
	if err := json.Unmarshal(b, &t); err != nil {
		return Trigger{}, fmt.Errorf("parse trigger %s: %w", path, err)
	}
	if strings.TrimSpace(t.Question) == "" {
		return Trigger{}, fmt.Errorf("trigger %s has no question", path)
	}
	return t, nil
}
