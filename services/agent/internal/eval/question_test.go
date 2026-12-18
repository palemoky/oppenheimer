package eval

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool/prom"
	"github.com/palemoky/oppenheimer/services/agent/internal/trigger"
)

var injectedAt = time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

// alertsBody 里只有 A 的两条和 B 应该被选上：其余的分别是注入之前就有的、pending 的、Watchdog、info、
// 合成的、在隐藏命名空间里的。
const alertsBody = `{"status":"success","data":{"alerts":[
{"labels":{"alertname":"B","severity":"critical","namespace":"oppenheimer"},"annotations":{"summary":"b"},"state":"firing","activeAt":"2026-12-03T12:01:00Z"},
{"labels":{"alertname":"A","severity":"warning","instance":"y"},"annotations":{"summary":"a"},"state":"firing","activeAt":"2026-12-03T12:02:00Z"},
{"labels":{"alertname":"A","severity":"warning","instance":"x"},"annotations":{"summary":"a"},"state":"firing","activeAt":"2026-12-03T12:00:00Z"},
{"labels":{"alertname":"Old","severity":"critical"},"state":"firing","activeAt":"2026-12-03T11:59:59Z"},
{"labels":{"alertname":"Pending","severity":"critical"},"state":"pending","activeAt":"2026-12-03T12:01:00Z"},
{"labels":{"alertname":"Watchdog","severity":"none"},"state":"firing","activeAt":"2026-12-03T12:01:00Z"},
{"labels":{"alertname":"Info","severity":"info"},"state":"firing","activeAt":"2026-12-03T12:01:00Z"},
{"labels":{"alertname":"Synthetic","severity":"critical","synthetic":"true"},"state":"firing","activeAt":"2026-12-03T12:01:00Z"},
{"labels":{"alertname":"Chaos","severity":"critical","namespace":"chaos-mesh"},"state":"firing","activeAt":"2026-12-03T12:01:00Z"}
]}}`

const emptyAlerts = `{"status":"success","data":{"alerts":[]}}`

func promAlerts(base string, client *http.Client) func(context.Context) ([]prom.Alert, error) {
	cfg := prom.Config{BaseURL: base, HTTP: client, Hidden: tool.NewHidden(tool.DefaultHiddenNamespaces, "")}
	return func(ctx context.Context) ([]prom.Alert, error) { return prom.Alerts(ctx, cfg) }
}

func TestQuestionFromAlerts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/alerts" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(alertsBody))
	}))
	defer srv.Close()
	decided := injectedAt.Add(3 * time.Minute)

	tr, err := DecideQuestion(t.Context(), QuestionConfig{
		Since: injectedAt, Wait: time.Minute, Poll: time.Second,
		Alerts: promAlerts(srv.URL, srv.Client()), Now: func() time.Time { return decided },
	})
	if err != nil {
		t.Fatal(err)
	}
	if tr.Source != SourceAlert || !tr.DecidedAt.Equal(decided) || !tr.Since.Equal(injectedAt) {
		t.Errorf("trigger = %+v", tr)
	}
	var names []string
	for _, a := range tr.Alerts {
		names = append(names, a.Name+"@"+a.ActiveAt.Format("15:04"))
	}
	if got, want := strings.Join(names, ","), "A@12:00,A@12:02,B@12:01"; got != want {
		t.Errorf("alerts = %s, want %s (by name, then labels)", got, want)
	}

	// 问题和 webhook 走的是同一段代码。
	wh := &trigger.Webhook{Status: "firing", Alerts: []trigger.Alert{
		{Status: "firing", Labels: map[string]string{"alertname": "A", "severity": "warning", "instance": "x"}, Annotations: map[string]string{"summary": "a"}, StartsAt: injectedAt},
		{Status: "firing", Labels: map[string]string{"alertname": "A", "severity": "warning", "instance": "y"}, Annotations: map[string]string{"summary": "a"}, StartsAt: injectedAt.Add(2 * time.Minute)},
		{Status: "firing", Labels: map[string]string{"alertname": "B", "severity": "critical", "namespace": "oppenheimer"}, Annotations: map[string]string{"summary": "b"}, StartsAt: injectedAt.Add(time.Minute)},
	}}
	if want := trigger.Question(wh, wh.Alerts, decided); tr.Question != want {
		t.Errorf("question:\n%s\nwant:\n%s", tr.Question, want)
	}

	// 写出去再读回来是同一个。
	path := filepath.Join(t.TempDir(), "trigger.json")
	if err := WriteTrigger(path, tr); err != nil {
		t.Fatal(err)
	}
	back, err := ReadTrigger(path)
	if err != nil {
		t.Fatal(err)
	}
	if back.Question != tr.Question || len(back.Alerts) != 3 || back.Source != SourceAlert {
		t.Errorf("read back %+v", back)
	}
}

// handlerTransport 直接调 handler，不走网络：synctest 的气泡里网络上的等待不算“阻塞”，假时钟走不动。
type handlerTransport struct{ h http.Handler }

func (h handlerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	h.h.ServeHTTP(rec, r)
	return rec.Result(), nil
}

func TestQuestionWaitsForLateAlert(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var polls atomic.Int32
		h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			polls.Add(1)
			if time.Since(start) < 70*time.Second {
				_, _ = w.Write([]byte(emptyAlerts))
				return
			}
			_, _ = w.Write([]byte(`{"status":"success","data":{"alerts":[
{"labels":{"alertname":"Late","severity":"critical"},"state":"firing","activeAt":"` + time.Now().UTC().Format(time.RFC3339) + `"}]}}`))
		})
		tr, err := DecideQuestion(t.Context(), QuestionConfig{
			Since: start, Wait: 4 * time.Minute, Poll: 15 * time.Second,
			Alerts: promAlerts("http://prometheus.invalid", &http.Client{Transport: handlerTransport{h}}),
		})
		if err != nil {
			t.Fatal(err)
		}
		// 0、15、30、45、60 秒没有，75 秒那次有。
		if tr.Source != SourceAlert || polls.Load() != 6 || time.Since(start) != 75*time.Second {
			t.Errorf("source %s after %d polls and %s", tr.Source, polls.Load(), time.Since(start))
		}
		if !strings.Contains(tr.Question, "Alert 1: Late") {
			t.Errorf("question:\n%s", tr.Question)
		}
	})
}

func TestQuestionFallsBack(t *testing.T) {
	for _, tc := range []struct {
		report, source, text string
	}{
		{"  orders are slow ", SourceReport, "orders are slow"},
		{"", SourcePatrol, PatrolQuestion},
	} {
		t.Run(tc.source, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var polls atomic.Int32
				tr, err := DecideQuestion(t.Context(), QuestionConfig{
					Since: start, Wait: 4 * time.Minute, Poll: 15 * time.Second, Report: tc.report,
					Alerts: func(context.Context) ([]prom.Alert, error) {
						polls.Add(1)
						// 注入之前就在的告警不算。
						return []prom.Alert{{Labels: map[string]string{"alertname": "Old"}, State: "firing", ActiveAt: start.Add(-time.Second)}}, nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				decided := start.Add(4 * time.Minute)
				if tr.Source != tc.source || !tr.DecidedAt.Equal(decided) || len(tr.Alerts) != 0 {
					t.Errorf("trigger = %+v", tr)
				}
				// 和 POST /ask 交给循环的文本一样。
				if want := trigger.AskQuestion(tc.text, decided); tr.Question != want {
					t.Errorf("question = %q, want %q", tr.Question, want)
				}
				// 0 到 240 秒每 15 秒一次。
				if polls.Load() != 17 {
					t.Errorf("polls = %d, want 17", polls.Load())
				}
			})
		})
	}
}

func TestQuestionFailsWhenPrometheusNeverAnswers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, err := DecideQuestion(t.Context(), QuestionConfig{
			Since: time.Now(), Wait: time.Minute, Poll: 15 * time.Second,
			Alerts: func(context.Context) ([]prom.Alert, error) { return nil, errors.New("connection refused") },
		})
		if err == nil || !strings.Contains(err.Error(), "connection refused") {
			t.Errorf("err = %v, want the last read error", err)
		}
	})
}

func TestQuestionCanceled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		_, err := DecideQuestion(ctx, QuestionConfig{
			Since: time.Now(), Wait: time.Minute, Poll: 15 * time.Second,
			Alerts: func(context.Context) ([]prom.Alert, error) { return nil, nil },
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("err = %v, want the context's error", err)
		}
	})
}

// pendingAlerts 按开始等之后过了多久返回告警：firingAt 之后 P 在响，goneAt 之后 P 消失，其余时候 P 在 pending。
// 负数表示不会发生。另外总带着两条不值得等的 pending：注入之前就有的和 severity 为 info 的。
func pendingAlerts(start time.Time, firingAt, goneAt time.Duration) func(context.Context) ([]prom.Alert, error) {
	return func(context.Context) ([]prom.Alert, error) {
		el := time.Since(start)
		out := []prom.Alert{
			{Labels: map[string]string{"alertname": "OldPending", "severity": "critical"}, State: "pending", ActiveAt: start.Add(-time.Second)},
			{Labels: map[string]string{"alertname": "InfoPending", "severity": "info"}, State: "pending", ActiveAt: start.Add(time.Second)},
		}
		p := prom.Alert{Labels: map[string]string{"alertname": "P", "severity": "critical"}, State: "pending", ActiveAt: start.Add(30 * time.Second)}
		switch {
		case el < 30*time.Second, goneAt >= 0 && el >= goneAt:
			return out, nil
		case firingAt >= 0 && el >= firingAt:
			p.State = "firing"
		}
		return append(out, p), nil
	}
}

func TestQuestionPendingWait(t *testing.T) {
	// Wait 1 分钟、Poll 15 秒：0、15、30、45、60 秒各查一次，30 秒起 P 在 pending。
	for _, tc := range []struct {
		name        string
		pendingWait time.Duration
		firingAt    time.Duration
		goneAt      time.Duration
		source      string
		after       time.Duration
	}{
		// 多等的时候 P 在 100 秒响了：105 秒那次查到，照常出告警的问题。
		{name: "fires", pendingWait: 2 * time.Minute, firingAt: 100 * time.Second, goneAt: -1, source: SourceAlert, after: 105 * time.Second},
		// P 在 100 秒消失：105 秒那次查不到 pending 的了，不再等。
		{name: "gone", pendingWait: 2 * time.Minute, firingAt: -1, goneAt: 100 * time.Second, source: SourceReport, after: 105 * time.Second},
		// P 一直 pending：等满 Wait 之后再等满 PendingWait。
		{name: "still pending", pendingWait: 2 * time.Minute, firingAt: -1, goneAt: -1, source: SourceReport, after: 3 * time.Minute},
		// PendingWait 为 0：和以前一样，等满 Wait 就退。
		{name: "no pending wait", firingAt: -1, goneAt: -1, source: SourceReport, after: time.Minute},
		// 只有不值得等的 pending（注入之前的、info 的）：不多等。
		{name: "only undiagnosable pending", pendingWait: 2 * time.Minute, firingAt: -1, goneAt: 0, source: SourceReport, after: time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				tr, err := DecideQuestion(t.Context(), QuestionConfig{
					Since: start, Wait: time.Minute, Poll: 15 * time.Second, PendingWait: tc.pendingWait,
					Report: "orders are slow", Alerts: pendingAlerts(start, tc.firingAt, tc.goneAt),
				})
				if err != nil {
					t.Fatal(err)
				}
				if tr.Source != tc.source || time.Since(start) != tc.after {
					t.Errorf("source %s after %s, want %s after %s", tr.Source, time.Since(start), tc.source, tc.after)
				}
				if tc.source == SourceAlert && (len(tr.Alerts) != 1 || tr.Alerts[0].Name != "P") {
					t.Errorf("alerts = %+v, want only P", tr.Alerts)
				}
			})
		})
	}
}

// 多等的时候查询失败，按最近一次成功的查询算：P 还在 pending，接着等。
func TestQuestionPendingWaitSurvivesFailedPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		ok := pendingAlerts(start, 100*time.Second, -1)
		tr, err := DecideQuestion(t.Context(), QuestionConfig{
			Since: start, Wait: time.Minute, Poll: 15 * time.Second, PendingWait: 2 * time.Minute,
			Alerts: func(ctx context.Context) ([]prom.Alert, error) {
				if el := time.Since(start); el > time.Minute && el < 100*time.Second {
					return nil, errors.New("connection refused")
				}
				return ok(ctx)
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if tr.Source != SourceAlert || time.Since(start) != 105*time.Second {
			t.Errorf("source %s after %s, want alert after 105s", tr.Source, time.Since(start))
		}
	})
}
