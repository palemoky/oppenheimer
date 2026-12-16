package podstat

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestFormat(t *testing.T) {
	res := Result{
		TCP: []PodTCP{{Namespace: "ns", Pod: `we"ird\pod` + "\n", OutSegs: 10, RetransSegs: 2, Timeouts: 1}},
		Memory: []ContainerMemory{
			{Namespace: "ns", Pod: "p", Container: "a", Entrypoint: 4096},
			{Namespace: "ns", Pod: "p", Container: "b", Other: 8192},
		},
		Processes: 5, Unmatched: 1, Duration: 25 * time.Millisecond,
	}
	got := string(Format(res, "node1", 3))
	want := []string{
		`podstat_tcp_out_segs_total{namespace="ns",pod="we\"ird\\pod\n",node="node1"} 10`,
		`podstat_tcp_retrans_segs_total{namespace="ns",pod="we\"ird\\pod\n",node="node1"} 2`,
		`podstat_tcp_timeouts_total{namespace="ns",pod="we\"ird\\pod\n",node="node1"} 1`,
		`podstat_container_memory_anon_bytes{namespace="ns",pod="p",node="node1",container="a",origin="entrypoint"} 4096`,
		`podstat_container_memory_anon_bytes{namespace="ns",pod="p",node="node1",container="a",origin="other"} 0`,
		`podstat_container_memory_anon_bytes{namespace="ns",pod="p",node="node1",container="b",origin="entrypoint"} 0`,
		`podstat_container_memory_anon_bytes{namespace="ns",pod="p",node="node1",container="b",origin="other"} 8192`,
		`podstat_scan_processes 5`,
		`podstat_scan_unmatched_processes 1`,
		`podstat_scan_duration_seconds 0.025`,
		`podstat_read_errors_total 3`,
	}
	// 顺序固定：按上面的次序出现。
	rest := got
	for _, w := range want {
		i := strings.Index(rest, w+"\n")
		if i < 0 {
			t.Fatalf("missing or out of order: %s\n--- output ---\n%s", w, got)
		}
		rest = rest[i+len(w):]
	}
	if strings.Count(got, "# TYPE ") != 8 {
		t.Errorf("want 8 TYPE lines:\n%s", got)
	}
	if Format(res, "node1", 3) == nil || string(Format(res, "node1", 3)) != got {
		t.Error("output is not deterministic")
	}
}

// countingPods 记扫描了几次：每次扫描对 Pod A 查一次。block 不为 nil 时查询停在那里，模拟一次慢的扫描。
type countingPods struct {
	fakePods
	scans atomic.Int32
	block chan struct{}
}

func (c *countingPods) Pod(uid string) (Pod, bool) {
	if uid == uidA {
		c.scans.Add(1)
		if c.block != nil {
			<-c.block
		}
	}
	return c.fakePods.Pod(uid)
}

func newTestExporter(t *testing.T, pods Pods) *Exporter {
	t.Helper()
	procs := []fakeProc{{
		pid: 101, ppid: shimPID, cgroup: burstable(uidA, idApp), nspid: []int{101, 1}, rssKB: 1,
		tcp: &tcpCounters{outSegs: 5},
	}}
	return NewExporter(NewScanner(writeProcs(t, procs), pods), "node1", slog.New(slog.DiscardHandler))
}

// 同时来的抓取共用一次扫描；扫描完之后再来的抓取重新扫。
func TestConcurrentScrapesShareOneScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pods := &countingPods{fakePods: testPods(), block: make(chan struct{})}
		e := newTestExporter(t, pods)

		const n = 8
		bodies := make([]string, n)
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() {
				rec := httptest.NewRecorder()
				e.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
				if rec.Code != http.StatusOK {
					t.Errorf("status %d", rec.Code)
				}
				bodies[i] = rec.Body.String()
			})
		}
		synctest.Wait()
		if got := pods.scans.Load(); got != 1 {
			t.Fatalf("%d scans while %d scrapes wait, want 1", got, n)
		}
		close(pods.block)
		wg.Wait()
		for i := range n {
			if bodies[i] != bodies[0] || !strings.Contains(bodies[i], "podstat_tcp_out_segs_total") {
				t.Errorf("scrape %d got a different or empty body:\n%s", i, bodies[i])
			}
		}

		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
		if got := pods.scans.Load(); got != 2 {
			t.Errorf("%d scans after a later scrape, want 2", got)
		}
	})
}

// 第一个请求断开了，等着同一次扫描的别的请求仍然拿到结果。
func TestCanceledScrapeDoesNotCancelScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pods := &countingPods{fakePods: testPods(), block: make(chan struct{})}
		e := newTestExporter(t, pods)

		ctx, cancel := context.WithCancel(t.Context())
		first := make(chan int, 1)
		go func() {
			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/metrics", nil))
			first <- rec.Code
		}()
		synctest.Wait()
		second := make(chan int, 1)
		go func() {
			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
			second <- rec.Code
		}()
		synctest.Wait()
		cancel()
		if code := <-first; code != http.StatusInternalServerError {
			t.Errorf("canceled scrape: status %d, want 500", code)
		}
		close(pods.block)
		if code := <-second; code != http.StatusOK {
			t.Errorf("waiting scrape: status %d, want 200", code)
		}
		if got := pods.scans.Load(); got != 1 {
			t.Errorf("%d scans, want 1", got)
		}
	})
}
