package loki

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

// 排队的测试用 testing/synctest 的假时钟，所以不用 httptest：它走真的回环连接，读 socket 不算“durably blocked”，
// 假时钟推不动。这里换成进程内的假 Transport，请求卡在一个 bubble 里建的 channel 上，效果等于一个会卡住的 Loki。

// blockingTransport 是会卡住的假 Loki：每个请求等 release 里来一个值（或 release 被关掉）才回应，
// ctx 到了就返回 ctx 的错误。记下同时在途的请求数。
type blockingTransport struct {
	release chan struct{}

	mu          sync.Mutex
	inFlight    int
	maxInFlight int
	started     int
}

func newBlockingTransport() *blockingTransport {
	return &blockingTransport{release: make(chan struct{})}
}

func (f *blockingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	f.inFlight++
	f.started++
	f.maxInFlight = max(f.maxInFlight, f.inFlight)
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.inFlight--
		f.mu.Unlock()
	}()
	select {
	case <-f.release:
	case <-req.Context().Done():
		return nil, req.Context().Err()
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(`{"status":"success","data":["app"]}`)),
		Request:    req,
	}, nil
}

// stats 返回 当前在途、最多同时在途、开始过的请求数。
func (f *blockingTransport) stats() (inFlight, maxInFlight, started int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.inFlight, f.maxInFlight, f.started
}

func queueTools(f *blockingTransport, cfg Config) (query, labels tool.Tool) {
	cfg.BaseURL = "http://loki.test"
	cfg.HTTP = &http.Client{Transport: f}
	tools := New(cfg)
	return tools[0], tools[1]
}

func callLabels(ctx context.Context, l tool.Tool) error {
	_, err := l.Call(ctx, jsontext.Value(`{}`))
	return err
}

func TestQueueLimitsInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBlockingTransport()
		q, l := queueTools(f, Config{MaxInFlight: 2, QueueWait: time.Minute, RequestTimeout: time.Minute})
		var wg sync.WaitGroup
		errs := make([]error, 5)
		for i := range 5 {
			wg.Go(func() {
				// 两个工具共用名额：一半走 loki_query 一半走 loki_labels。
				if i%2 == 0 {
					_, errs[i] = q.Call(t.Context(), jsontext.Value(`{"logql":"{app=\"order\"}"}`))
				} else {
					errs[i] = callLabels(t.Context(), l)
				}
			})
		}
		synctest.Wait()
		if in, _, started := f.stats(); in != 2 || started != 2 {
			t.Fatalf("in flight %d, started %d; want 2 and 2 while the rest queue", in, started)
		}
		close(f.release)
		wg.Wait()
		for i, err := range errs {
			// loki_query 拿到的是 labels 的响应，解析会失败，但那是在请求回来之后：这里只看有没有“忙”或超时。
			if err != nil && (strings.Contains(err.Error(), "busy") || strings.Contains(err.Error(), "in time")) {
				t.Errorf("call %d: %v", i, err)
			}
		}
		if _, maxIn, started := f.stats(); maxIn != 2 || started != 5 {
			t.Errorf("max in flight %d, started %d; want 2 and 5", maxIn, started)
		}
	})
}

func TestQueuedRunsAfterEarlierFinishes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBlockingTransport()
		_, l := queueTools(f, Config{MaxInFlight: 1, QueueWait: time.Minute, RequestTimeout: time.Minute})
		var wg sync.WaitGroup
		errs := make([]error, 2)
		wg.Go(func() { errs[0] = callLabels(t.Context(), l) })
		synctest.Wait()
		wg.Go(func() { errs[1] = callLabels(t.Context(), l) })
		synctest.Wait()
		if _, _, started := f.stats(); started != 1 {
			t.Fatalf("started %d before the first finished; want 1", started)
		}
		f.release <- struct{}{} // 放走第一个，第二个才发出去
		synctest.Wait()
		if in, _, started := f.stats(); in != 1 || started != 2 {
			t.Fatalf("in flight %d, started %d after the first finished; want 1 and 2", in, started)
		}
		f.release <- struct{}{}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Errorf("call %d: %v", i, err)
			}
		}
	})
}

func TestQueueWaitExpiresAsBusyNotTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBlockingTransport()
		_, l := queueTools(f, Config{MaxInFlight: 1, QueueWait: 5 * time.Second, RequestTimeout: time.Minute})
		var wg sync.WaitGroup
		wg.Go(func() { _ = callLabels(t.Context(), l) })
		synctest.Wait()

		start := time.Now()
		err := callLabels(t.Context(), l)
		if err == nil || !strings.Contains(err.Error(), "busy") || !strings.Contains(err.Error(), "not run") {
			t.Fatalf("want the busy error, got %v", err)
		}
		if _, ok := errors.AsType[*tool.TimeoutError](err); ok {
			t.Errorf("busy must not be a timeout: %v", err)
		}
		if errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("busy must not wrap DeadlineExceeded: %v", err)
		}
		if got := time.Since(start); got != 5*time.Second {
			t.Errorf("waited %s, want the QueueWait of 5s", got)
		}
		if _, _, started := f.stats(); started != 1 {
			t.Errorf("started %d; the busy query must not reach Loki", started)
		}
		close(f.release)
		wg.Wait()
	})
}

func TestRequestTimeoutAfterQueueing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBlockingTransport()
		_, l := queueTools(f, Config{MaxInFlight: 1, QueueWait: time.Minute, RequestTimeout: 10 * time.Second})
		var wg sync.WaitGroup
		// 第一个占住名额 3 秒后放走；第二个排 3 秒，排到后自己的 10 秒才开始算，一直没回应。
		wg.Go(func() { _ = callLabels(t.Context(), l) })
		synctest.Wait()
		wg.Go(func() {
			time.Sleep(3 * time.Second)
			f.release <- struct{}{}
		})

		start := time.Now()
		err := callLabels(t.Context(), l)
		te, ok := errors.AsType[*tool.TimeoutError](err)
		if !ok {
			t.Fatalf("want *tool.TimeoutError, got %v", err)
		}
		if te.After != 10*time.Second {
			t.Errorf("After = %s, want 10s", te.After)
		}
		if !strings.Contains(err.Error(), "did not answer in time") {
			t.Errorf("want the message for the model: %v", err)
		}
		if got := time.Since(start); got != 13*time.Second {
			t.Errorf("returned after %s, want 3s in the queue plus the 10s RequestTimeout", got)
		}
		wg.Wait()
	})
}

func TestQueueHonorsContextWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBlockingTransport()
		_, l := queueTools(f, Config{MaxInFlight: 1, QueueWait: time.Minute, RequestTimeout: time.Minute})
		var wg sync.WaitGroup
		wg.Go(func() { _ = callLabels(t.Context(), l) })
		synctest.Wait()

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		err := callLabels(ctx, l)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("want the outer ctx error, got %v", err)
		}
		if _, ok := errors.AsType[*tool.TimeoutError](err); ok {
			t.Errorf("the outer deadline is not this tool's own timeout: %v", err)
		}
		close(f.release)
		wg.Wait()
	})
}

func TestNoQueueWhenMaxInFlightZero(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBlockingTransport()
		q, l := queueTools(f, Config{QueueWait: time.Second, RequestTimeout: time.Second})
		for _, tl := range []tool.Tool{q, l} {
			if got := tool.TimeoutOf(tl, 30*time.Second); got != 30*time.Second {
				t.Errorf("%s: TimeoutOf = %s, want the loop default", tl.Def().Name, got)
			}
		}
		var wg sync.WaitGroup
		for range 6 {
			wg.Go(func() { _ = callLabels(t.Context(), l) })
		}
		synctest.Wait()
		if in, _, _ := f.stats(); in != 6 {
			t.Errorf("in flight %d, want all 6", in)
		}
		// 不排队时也不自己设时限：等得比 RequestTimeout 久也不超时。
		time.Sleep(time.Minute)
		if in, _, _ := f.stats(); in != 6 {
			t.Errorf("in flight %d after a minute, want all 6 still waiting", in)
		}
		close(f.release)
		wg.Wait()
	})
}

func TestTimeoutDeclaredWhenQueueing(t *testing.T) {
	q, l := queueTools(newBlockingTransport(), Config{MaxInFlight: 2, QueueWait: 20 * time.Second, RequestTimeout: 15 * time.Second})
	for _, tl := range []tool.Tool{q, l} {
		if got := tool.TimeoutOf(tl, 10*time.Second); got != 35*time.Second {
			t.Errorf("%s: TimeoutOf = %s, want QueueWait + RequestTimeout = 35s", tl.Def().Name, got)
		}
	}
	// RequestTimeout 没给时按 15 秒算。
	_, l = queueTools(newBlockingTransport(), Config{MaxInFlight: 1, QueueWait: 5 * time.Second})
	if got := tool.TimeoutOf(l, 0); got != 20*time.Second {
		t.Errorf("TimeoutOf = %s, want 5s + the default 15s", got)
	}
}
