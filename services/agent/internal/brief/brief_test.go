package brief

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool/prom"
)

var testNow = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

// smp 是假 Prometheus 返回的一条序列。
type smp struct {
	labels map[string]string
	v      float64
}

func s(sigName string, v float64, kv ...string) smp {
	l := map[string]string{sigLabel: sigName}
	for i := 0; i+1 < len(kv); i += 2 {
		l[kv[i]] = kv[i+1]
	}
	return smp{labels: l, v: v}
}

// fakeProm 是按查询串回固定结果的 Prometheus。answer 拿到查询属于哪一节（golden、pods、mysql、redis、kafka）
// 和相对 testNow 的时刻（now、30m、3h），返回序列；返回 nil、false 时回 HTTP 500 加 Prometheus 的错误体。
type fakeProm struct {
	alerts string
	answer func(ctx context.Context, section, at string) ([]smp, bool)
}

func sectionOf(q string) string {
	switch {
	case strings.Contains(q, "podstat_"):
		return "podstat"
	case strings.Contains(q, "mysql_up"):
		return "mysql"
	case strings.Contains(q, "redis_up"):
		return "redis"
	case strings.Contains(q, "kafka_brokers"):
		return "kafka"
	case strings.Contains(q, "container_cpu_usage_seconds_total"):
		return "pods"
	case strings.Contains(q, "rpc_server_call_duration_seconds"):
		return "golden"
	}
	return "unknown"
}

func (f *fakeProm) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/api/v1/alerts":
		fmt.Fprintf(w, `{"status":"success","data":{"alerts":[%s]}}`, f.alerts)
		return
	case "/api/v1/query":
	default:
		http.NotFound(w, r)
		return
	}
	sec := sectionOf(r.FormValue("query"))
	ts, _ := strconv.ParseFloat(r.FormValue("time"), 64)
	at := "now"
	switch d := testNow.Sub(time.UnixMilli(int64(ts * 1000))); d {
	case ago30m:
		at = "30m"
	case ago3h:
		at = "3h"
	case 0:
	default:
		at = d.String()
	}
	ss, ok := f.answer(r.Context(), sec, at)
	if !ok {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"status":"error","errorType":"execution","error":"boom"}`)
		return
	}
	type jsmp struct {
		Metric map[string]string `json:"metric"`
		Value  []any             `json:"value"`
	}
	res := make([]jsmp, 0, len(ss))
	for _, x := range ss {
		res = append(res, jsmp{Metric: x.labels, Value: []any{ts, strconv.FormatFloat(x.v, 'f', -1, 64)}})
	}
	body, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": res}})
	_, _ = w.Write(body)
}

// healthy 是一组正常的数据。
func healthy(_ context.Context, sec, at string) ([]smp, bool) {
	ns := "oppenheimer"
	switch sec + "@" + at {
	case "golden@now":
		return []smp{
			s("ingress_req", 10, "service_name", "gateway"),
			s("ingress_err", 0.5, "service_name", "gateway"),
			s("http_req", 10, "service_name", "gateway", "k8s_namespace_name", ns),
			s("http_err", 0.5, "service_name", "gateway", "k8s_namespace_name", ns),
			s("http_p99", 0.25, "service_name", "gateway", "k8s_namespace_name", ns),
			s("grpc_req", 4.5, "service_name", "order", "k8s_namespace_name", ns),
			s("grpc_p99", 0.0123, "service_name", "order", "k8s_namespace_name", ns),
			s("consumer_req", 3, "service_name", "orderindex", "k8s_namespace_name", ns),
			s("consumer_err", 0, "service_name", "orderindex", "k8s_namespace_name", ns),
			s("consumer_p99", math.NaN(), "service_name", "orderindex", "k8s_namespace_name", ns),
			s("cdc_events", 1.5, "pipeline", "order-0", "k8s_namespace_name", ns),
			s("cdc_lag", 27, "pipeline", "order-0", "k8s_namespace_name", ns),
		}, true
	case "golden@30m":
		return []smp{
			s("http_req", 9, "service_name", "gateway", "k8s_namespace_name", ns),
			s("http_p99", 0.02, "service_name", "gateway", "k8s_namespace_name", ns),
			s("grpc_req", 4.4, "service_name", "order", "k8s_namespace_name", ns),
			s("grpc_p99", 0.011, "service_name", "order", "k8s_namespace_name", ns),
		}, true
	case "golden@3h":
		return nil, true
	case "pods@now":
		return []smp{
			s("cpu", 0.0213, "pod", "order-1", "namespace", ns),
			s("mem", 60<<20, "pod", "order-1", "namespace", ns),
			s("goroutines", 209, "pod", "order-1", "namespace", ns),
			s("gomem", 75<<20, "pod", "order-1", "namespace", ns),
			s("restarts", 3, "pod", "order-1", "namespace", ns),
			s("cpu", 0.005, "pod", "order-2", "namespace", ns),
			s("mem", 20<<20, "pod", "order-2", "namespace", ns),
			s("restarts", 0, "pod", "order-2", "namespace", ns),
			// 隐藏的命名空间：QueryVector 要把它去掉。
			s("cpu", 0.5, "pod", "chaos-daemon-x", "namespace", "chaos-mesh"),
			s("mem", 1, "pod", "chaos-daemon-x", "namespace", "chaos-mesh"),
		}, true
	case "pods@30m":
		return []smp{
			s("cpu", 0.017, "pod", "order-1", "namespace", ns),
			s("mem", 58<<20, "pod", "order-1", "namespace", ns),
			s("goroutines", 200, "pod", "order-1", "namespace", ns),
			s("restarts", 1, "pod", "order-1", "namespace", ns),
		}, true
	case "mysql@now", "mysql@30m":
		lag := 0.0
		if at == "now" {
			lag = 42
		}
		return []smp{
			s("up", 1, "instance", "mysql-main-0", "cluster", "mysql-main"),
			s("ro", 0, "instance", "mysql-main-0", "cluster", "mysql-main"),
			s("semi", 1, "instance", "mysql-main-0", "cluster", "mysql-main"),
			s("conn", 17, "instance", "mysql-main-0", "cluster", "mysql-main"),
			s("running", 3, "instance", "mysql-main-0", "cluster", "mysql-main"),
			s("up", 1, "instance", "mysql-main-1", "cluster", "mysql-main"),
			s("ro", 1, "instance", "mysql-main-1", "cluster", "mysql-main"),
			s("lag", lag, "instance", "mysql-main-1", "cluster", "mysql-main"),
		}, true
	case "redis@now", "redis@30m":
		return []smp{
			s("up", 1, "instance", "redis-gate-0", "cluster", "redis-gate"),
			s("info", 1, "instance", "redis-gate-0", "cluster", "redis-gate", "role", "master", "redis_mode", "standalone"),
			s("clients", 392, "instance", "redis-gate-0", "cluster", "redis-gate"),
			s("mem", 107<<20, "instance", "redis-gate-0", "cluster", "redis-gate"),
			s("up", 1, "instance", "redis-gate-sentinel-0", "cluster", "redis-gate"),
			s("info", 1, "instance", "redis-gate-sentinel-0", "cluster", "redis-gate", "redis_mode", "sentinel"),
		}, true
	case "kafka@now", "kafka@30m":
		return []smp{
			s("brokers", 3),
			s("offline", 0),
			s("urp", 0),
			s("lag", 901, "consumergroup", "order.close", "topic", "order.close.delay"),
			s("lag", 0, "consumergroup", "orderindex.cdc", "topic", "cdc.orders"),
			s("members", 2, "consumergroup", "order.close"),
		}, true
	}
	return nil, true
}

const testAlerts = `
{"labels":{"alertname":"Watchdog","severity":"none"},"state":"firing","activeAt":"2026-12-06T08:00:00Z"},
{"labels":{"alertname":"OldOne","severity":"warning","namespace":"mysql","job":"kube-state-metrics","pod":"kps-ksm-1","cronjob":"backup"},"state":"firing","activeAt":"2026-12-06T09:00:00Z"},
{"labels":{"alertname":"NewOne","severity":"critical","service_name":"order"},"state":"pending","activeAt":"2026-12-06T11:55:00Z"},
{"labels":{"alertname":"ChaosThing","namespace":"chaos-mesh"},"state":"firing","activeAt":"2026-12-06T11:59:00Z"}`

func newFake(t *testing.T, f *fakeProm) string {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return srv.URL
}

func testConfig(base string) Config {
	return Config{
		Prom:      prom.Config{BaseURL: base, Hidden: tool.NewHidden(tool.DefaultHiddenNamespaces, tool.DefaultHiddenAPIGroups)},
		Namespace: "oppenheimer",
		Now:       func() time.Time { return testNow },
	}
}

func bySection(t *testing.T, secs []loop.BriefSection) map[string]loop.BriefSection {
	t.Helper()
	m := map[string]loop.BriefSection{}
	for _, s := range secs {
		m[s.Title] = s
	}
	return m
}

// line 返回 text 里以 prefix 开头的那一行（去掉多余空白后比较），找不到时让测试失败。
func line(t *testing.T, text, prefix string) string {
	t.Helper()
	for l := range strings.Lines(text) {
		if f := strings.Join(strings.Fields(l), " "); strings.HasPrefix(f, prefix) {
			return f
		}
	}
	t.Fatalf("no line starting with %q in:\n%s", prefix, text)
	return ""
}

func mustContain(t *testing.T, text string, subs ...string) {
	t.Helper()
	for _, sub := range subs {
		if !strings.Contains(text, sub) {
			t.Errorf("missing %q in:\n%s", sub, text)
		}
	}
}

func mustNotContain(t *testing.T, text string, subs ...string) {
	t.Helper()
	for _, sub := range subs {
		if strings.Contains(text, sub) {
			t.Errorf("unexpected %q in:\n%s", sub, text)
		}
	}
}

func TestHealthy(t *testing.T) {
	base := newFake(t, &fakeProm{alerts: testAlerts, answer: healthy})
	secs := New(testConfig(base))(t.Context())
	if len(secs) != 4 {
		t.Fatalf("got %d sections, want 4 (no Kubernetes)", len(secs))
	}
	for _, sec := range secs {
		if sec.Failed {
			t.Errorf("%s failed: %s", sec.Title, sec.Text)
		}
		if len(sec.Text) > maxSectionBytes {
			t.Errorf("%s is %d bytes", sec.Title, len(sec.Text))
		}
		if len(sec.Raw) == 0 {
			t.Errorf("%s has no raw", sec.Title)
		}
		mustContain(t, sec.Text, "Queries used")
	}
	m := bySection(t, secs)

	t.Run("alerts", func(t *testing.T) {
		text := m[titleAlerts].Text
		mustContain(t, text, "2 alerts (1 firing, 1 pending)")
		mustNotContain(t, text, "Watchdog", "ChaosThing", "chaos-mesh", "kps-ksm-1")
		if got := line(t, text, "NewOne"); got != "NewOne pending severity=critical since 2026-12-06T11:55:00Z (5m ago) service_name=order" {
			t.Errorf("NewOne line = %q", got)
		}
		if got := line(t, text, "OldOne"); got != "OldOne firing severity=warning since 2026-12-06T09:00:00Z (3h ago) cronjob=backup namespace=mysql" {
			t.Errorf("OldOne line = %q", got)
		}
		if strings.Index(text, "NewOne") > strings.Index(text, "OldOne") {
			t.Error("newest alert should come first")
		}
	})

	t.Run("golden", func(t *testing.T) {
		text := m[titleGolden].Text
		if got := line(t, text, "ingress->gateway"); got != "ingress->gateway ingress 10|-|- 5%|-|- n/a" {
			t.Errorf("ingress line = %q", got)
		}
		if got := line(t, text, "gateway http"); got != "gateway http 10|9|- 5%|0%|- 250|20|-" {
			t.Errorf("gateway line = %q", got)
		}
		// 没有错误的序列算 0%；p99 是毫秒。
		if got := line(t, text, "order grpc"); got != "order grpc 4.5|4.4|- 0%|0%|- 12.3|11|-" {
			t.Errorf("order line = %q", got)
		}
		// NaN 的 p99（没有样本）写成没有数据。
		if got := line(t, text, "orderindex consumer"); got != "orderindex consumer 3|-|- 0%|-|- -|-|-" {
			t.Errorf("orderindex line = %q", got)
		}
		if got := line(t, text, "order-0"); got != "order-0 1.5|-|- 27|-|- -|-|-" {
			t.Errorf("cdc line = %q", got)
		}
	})

	t.Run("pods", func(t *testing.T) {
		text := m[titlePods].Text
		if got := line(t, text, "order-1"); got != "order-1 21.3|17 60|58 209|200 75|- 3 (+2)" {
			t.Errorf("order-1 line = %q", got)
		}
		if got := line(t, text, "order-2"); got != "order-2 * 5|- 20|- -|- -|- 0" {
			t.Errorf("order-2 line = %q", got)
		}
		mustContain(t, text, "* = not running 30m ago (1 pods)")
		mustNotContain(t, text, "chaos")
	})

	t.Run("middleware", func(t *testing.T) {
		text := m[titleMiddleware].Text
		if got := line(t, text, "mysql-main-0"); got != "mysql-main-0 source 1|1 -|- on|on 17|17 3|3" {
			t.Errorf("mysql-main-0 line = %q", got)
		}
		if got := line(t, text, "mysql-main-1"); got != "mysql-main-1 replica 1|1 42|0 -|- -|- -|-" {
			t.Errorf("mysql-main-1 line = %q", got)
		}
		if got := line(t, text, "redis-gate-0"); got != "redis-gate-0 master 1|1 392|392 107|107 -|-" {
			t.Errorf("redis-gate-0 line = %q", got)
		}
		mustContain(t, line(t, text, "redis-gate-sentinel-0"), "sentinel")
		mustContain(t, text, "Kafka: brokers 3|3, offline partitions 0|0, under-replicated partitions 0|0")
		if got := line(t, text, "order.close"); got != "order.close order.close.delay 901|901 2|2" {
			t.Errorf("kafka lag line = %q", got)
		}
		if strings.Index(text, "order.close ") > strings.Index(text, "orderindex.cdc") {
			t.Error("largest lag should come first")
		}
	})
}

func TestNoAlerts(t *testing.T) {
	base := newFake(t, &fakeProm{alerts: `{"labels":{"alertname":"Watchdog"},"state":"firing","activeAt":"2026-12-06T08:00:00Z"}`, answer: healthy})
	m := bySection(t, New(testConfig(base))(t.Context()))
	mustContain(t, m[titleAlerts].Text, "No alerts are firing or pending")
}

// 一条查询失败只缺它那一列，别的列和别的节照常。
func TestOneQueryFails(t *testing.T) {
	answer := func(ctx context.Context, sec, at string) ([]smp, bool) {
		if sec == "golden" && at == "30m" || sec == "redis" {
			return nil, false
		}
		return healthy(ctx, sec, at)
	}
	base := newFake(t, &fakeProm{alerts: testAlerts, answer: answer})
	m := bySection(t, New(testConfig(base))(t.Context()))
	g := m[titleGolden]
	if g.Failed {
		t.Fatalf("golden failed: %s", g.Text)
	}
	if got := line(t, g.Text, "order grpc"); got != "order grpc 4.5|?|- 0%|?|- 12.3|?|-" {
		t.Errorf("order line = %q", got)
	}
	mustContain(t, g.Text, "? column 30m ago: not retrieved (prometheus returned an error (execution): boom)")

	mw := m[titleMiddleware]
	if mw.Failed {
		t.Fatalf("middleware failed: %s", mw.Text)
	}
	mustContain(t, mw.Text, "Redis: not retrieved", "mysql-main-0", "Kafka: brokers 3|3")
}

func TestPrometheusUnreachable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	base := srv.URL
	srv.Close() // 地址还在，但没有人听
	secs := New(testConfig(base))(t.Context())
	if len(secs) != 4 {
		t.Fatalf("got %d sections", len(secs))
	}
	for _, sec := range secs {
		if !sec.Failed {
			t.Errorf("%s should have failed: %s", sec.Title, sec.Text)
		}
		mustContain(t, sec.Text, "not retrieved")
		mustNotContain(t, sec.Text, "127.0.0.1")
	}
}

// 总时限到了：卡住的查询那一节写成没查到，别的节照常；整次调用在时限加收尾时间内返回。
func TestTimeout(t *testing.T) {
	answer := func(ctx context.Context, sec, at string) ([]smp, bool) {
		if sec == "pods" {
			<-ctx.Done()
			return nil, false
		}
		if sec == "golden" && at == "3h" {
			<-ctx.Done()
			return nil, false
		}
		return healthy(ctx, sec, at)
	}
	base := newFake(t, &fakeProm{alerts: testAlerts, answer: answer})
	cfg := testConfig(base)
	cfg.Timeout = 300 * time.Millisecond

	// Kubernetes 的列表卡住而且不看 ctx：这一节要靠收尾时间之后的兜底写成没查到。
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	cs := fake.NewClientset()
	cs.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		<-release
		return true, &corev1.PodList{}, nil
	})
	cfg.Kube = cs

	start := time.Now()
	m := bySection(t, New(cfg)(t.Context()))
	if d := time.Since(start); d > cfg.Timeout+lateGrace+500*time.Millisecond {
		t.Errorf("took %s", d)
	}
	if p := m[titlePods]; !p.Failed {
		t.Errorf("pods should have failed: %s", p.Text)
	} else {
		mustContain(t, p.Text, "time limit")
	}
	g := m[titleGolden]
	if g.Failed {
		t.Fatalf("golden failed: %s", g.Text)
	}
	if got := line(t, g.Text, "order grpc"); got != "order grpc 4.5|4.4|? 0%|0%|? 12.3|11|?" {
		t.Errorf("order line = %q", got)
	}
	mustContain(t, g.Text, "3h ago: not retrieved (Prometheus did not answer within the overview's time limit)")
	if c := m[titleChanges]; !c.Failed || !strings.Contains(c.Text, "did not finish in time") {
		t.Errorf("changes = %+v", c)
	}
	if a := m[titleAlerts]; a.Failed {
		t.Errorf("alerts failed: %s", a.Text)
	}
}

// 评测里十几个参赛者同时调用同一个函数（配合 -race）。
func TestConcurrentCalls(t *testing.T) {
	base := newFake(t, &fakeProm{alerts: testAlerts, answer: healthy})
	cfg := testConfig(base)
	cfg.Kube = fake.NewClientset(testPods()...)
	f := New(cfg)
	var wg sync.WaitGroup
	results := make([][]loop.BriefSection, 12)
	for i := range results {
		wg.Go(func() { results[i] = f(t.Context()) })
	}
	wg.Wait()
	for i, r := range results {
		if len(r) != 5 {
			t.Fatalf("call %d: %d sections", i, len(r))
		}
		for j, sec := range r {
			if sec.Failed || sec.Text != results[0][j].Text {
				t.Errorf("call %d section %s differs or failed", i, sec.Title)
			}
		}
	}
}

// ---- 最近的变更 ----

//go:fix inline

func ctrl(kind, name string) []metav1.OwnerReference {
	return []metav1.OwnerReference{{Kind: kind, Name: name, Controller: new(true)}}
}

func readyPod(ns, name string, created time.Time, owner []metav1.OwnerReference) *corev1.Pod {
	return &corev1.Pod{
		Namespace: ns, Name: name, CreationTimestamp: metav1.NewTime(created), OwnerReferences: owner,
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "app", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
		},
	}
}

func testPods() []runtime.Object {
	old := testNow.Add(-48 * time.Hour)

	crashing := readyPod("oppenheimer", "order-abc", old, ctrl("ReplicaSet", "order-7f"))
	crashing.Status.Conditions[0] = corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(testNow.Add(-10 * time.Minute)), Reason: "ContainersNotReady"}
	crashing.Status.ContainerStatuses[0] = corev1.ContainerStatus{
		Name: "app", RestartCount: 4,
		State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137, FinishedAt: metav1.NewTime(testNow.Add(-3 * time.Minute))}},
	}

	// 很久以前重启过：不算最近的变更。
	oldRestart := readyPod("mysql", "mysql-0", old, ctrl("StatefulSet", "mysql"))
	oldRestart.Status.ContainerStatuses[0].RestartCount = 1
	oldRestart.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "Error", ExitCode: 1, FinishedAt: metav1.NewTime(testNow.Add(-5 * time.Hour))}}

	newPod := readyPod("oppenheimer", "payment-new", testNow.Add(-20*time.Minute), ctrl("ReplicaSet", "payment-9c"))
	job1 := readyPod("oppenheimer", "recon-check-111-x", testNow.Add(-30*time.Minute), ctrl("Job", "recon-check-111"))
	job1.Status.Phase = corev1.PodSucceeded
	job2 := readyPod("oppenheimer", "recon-check-222-y", testNow.Add(-10*time.Minute), ctrl("Job", "recon-check-222"))
	job2.Status.Phase = corev1.PodSucceeded

	hidden := readyPod("chaos-mesh", "chaos-daemon-z", testNow.Add(-5*time.Minute), ctrl("DaemonSet", "chaos-daemon"))
	hidden.Status.Phase = corev1.PodPending

	rsNew := &appsv1.ReplicaSet{
		Namespace: "oppenheimer", Name: "payment-9c", CreationTimestamp: metav1.NewTime(testNow.Add(-21 * time.Minute)),
		OwnerReferences: ctrl("Deployment", "payment"), Annotations: map[string]string{"deployment.kubernetes.io/revision": "7"},
		Spec:   appsv1.ReplicaSetSpec{Replicas: new(int32(2))},
		Status: appsv1.ReplicaSetStatus{ReadyReplicas: 1},
	}
	rsOld := &appsv1.ReplicaSet{Namespace: "oppenheimer", Name: "order-7f", CreationTimestamp: metav1.NewTime(old), OwnerReferences: ctrl("Deployment", "order")}
	rollback := &appsv1.Deployment{
		Namespace: "oppenheimer", Name: "gateway",
		Status: appsv1.DeploymentStatus{Replicas: 2, ReadyReplicas: 2, Conditions: []appsv1.DeploymentCondition{{
			Type: appsv1.DeploymentProgressing, Reason: "NewReplicaSetAvailable", Message: `ReplicaSet "gateway-1" has successfully progressed.`,
			LastUpdateTime: metav1.NewTime(testNow.Add(-50 * time.Minute)),
		}}},
	}
	steady := &appsv1.Deployment{
		Namespace: "oppenheimer", Name: "order",
		Status: appsv1.DeploymentStatus{Conditions: []appsv1.DeploymentCondition{{
			Type: appsv1.DeploymentProgressing, Reason: "NewReplicaSetAvailable", LastUpdateTime: metav1.NewTime(old),
		}}},
	}
	return []runtime.Object{crashing, oldRestart, newPod, job1, job2, hidden, rsNew, rsOld, rollback, steady}
}

func TestChanges(t *testing.T) {
	sec := changesSection(t.Context(), &kubeEnv{client: fake.NewClientset(testPods()...), hidden: tool.NewHidden(tool.DefaultHiddenNamespaces, "")}, testNow)
	if sec.Failed {
		t.Fatal(sec.Text)
	}
	text := sec.Text
	mustNotContain(t, text, "chaos", "mysql-0", "oppenheimer/order:", "Nothing changed")
	if got := line(t, text, "oppenheimer/order-abc phase"); got != "oppenheimer/order-abc phase=Running app waiting CrashLoopBackOff since 2026-12-06T11:50:00Z (10m ago)" {
		t.Errorf("not ready line = %q", got)
	}
	if got := line(t, text, "oppenheimer/order-abc container"); got != "oppenheimer/order-abc container=app restarts=4 last terminated 2026-12-06T11:57:00Z (3m ago) reason=OOMKilled exitCode=137" {
		t.Errorf("restart line = %q", got)
	}
	if got := line(t, text, "oppenheimer/payment-new"); got != "oppenheimer/payment-new created 2026-12-06T11:40:00Z (20m ago) by ReplicaSet/payment-9c" {
		t.Errorf("new pod line = %q", got)
	}
	mustContain(t, text, "plus 2 pods created by Jobs (oppenheimer/recon-check x2), 0 of them failed")
	if got := line(t, text, "oppenheimer/payment:"); got != "oppenheimer/payment: new ReplicaSet payment-9c (revision 7) created 2026-12-06T11:39:00Z (21m ago), ready 1/2" {
		t.Errorf("rollout line = %q", got)
	}
	mustContain(t, line(t, text, "oppenheimer/gateway:"), "rollout status changed 2026-12-06T11:10:00Z (50m ago): NewReplicaSetAvailable")
	if len(sec.Raw) == 0 {
		t.Error("no raw")
	}
}

func TestChangesNothing(t *testing.T) {
	cs := fake.NewClientset(readyPod("oppenheimer", "order-1", testNow.Add(-48*time.Hour), ctrl("ReplicaSet", "order-7f")))
	sec := changesSection(t.Context(), &kubeEnv{client: cs}, testNow)
	mustContain(t, sec.Text, "Nothing changed")
	if got := strings.Count(sec.Text, "  none"); got != 4 {
		t.Errorf("%d \"none\" lines:\n%s", got, sec.Text)
	}
}

func TestChangesListFails(t *testing.T) {
	cs := fake.NewClientset()
	cs.PrependReactor("list", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("dial tcp 10.43.0.1:443: connection refused")
	})
	sec := changesSection(t.Context(), &kubeEnv{client: cs}, testNow)
	if !sec.Failed {
		t.Fatalf("want failed: %s", sec.Text)
	}
	mustNotContain(t, sec.Text, "10.43.0.1")
}

func TestSig3(t *testing.T) {
	for _, c := range []struct {
		in   float64
		want string
	}{{0, "0"}, {1, "1"}, {0.0213 * 1000, "21.3"}, {12345, "12300"}, {0.000123, "0.000123"}, {math.NaN(), "-"}} {
		if got := sig3(c.in); got != c.want {
			t.Errorf("sig3(%v) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestTableTruncates(t *testing.T) {
	var rows []row
	for i := range 50 {
		rows = append(rows, row{cols: []string{fmt.Sprintf("pod-%02d", i), "1|1"}, score: float64(i % 7)})
	}
	var b strings.Builder
	writeTable(&b, []string{"pod", "v"}, rows, 400)
	if b.Len() > 400 {
		t.Errorf("table is %d bytes", b.Len())
	}
	mustContain(t, b.String(), "rows shown, those that changed most first")
	// 留下的是变化最大的（score 6）。
	mustContain(t, b.String(), "pod-06")
}
