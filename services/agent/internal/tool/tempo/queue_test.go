package tempo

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

// 排队的测试用 testing/synctest 的假时钟，所以不用 httptest（真的回环连接推不动假时钟），
// 换成进程内的假 Transport，请求卡在 bubble 里建的 channel 上，效果等于一个会卡住的 Tempo。和 loki 包的同名测试是一套。

// blockingTransport 是会卡住的假 Tempo：每个请求等 release 里来一个值（或 release 被关掉）才回应，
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
		Body:       io.NopCloser(strings.NewReader(`{"traces":[],"trace":{}}`)),
		Request:    req,
	}, nil
}

// stats 返回 当前在途、最多同时在途、开始过的请求数。
func (f *blockingTransport) stats() (inFlight, maxInFlight, started int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.inFlight, f.maxInFlight, f.started
}

func queueTools(f *blockingTransport, cfg Config) (search, trace tool.Tool) {
	cfg.BaseURL = "http://tempo.test"
	cfg.HTTP = &http.Client{Transport: f}
	tools := New(cfg)
	return tools[0], tools[1]
}

func callTrace(ctx context.Context, tr tool.Tool) error {
	_, err := tr.Call(ctx, jsontext.Value(`{"trace_id":"`+traceID+`"}`))
	return err
}

func TestQueueLimitsInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBlockingTransport()
		s, tr := queueTools(f, Config{MaxInFlight: 2, QueueWait: time.Minute, RequestTimeout: time.Minute})
		var wg sync.WaitGroup
		errs := make([]error, 5)
		for i := range 5 {
			wg.Go(func() {
				// 两个工具共用名额。
				if i%2 == 0 {
					_, errs[i] = s.Call(t.Context(), jsontext.Value(`{"traceql":"{}"}`))
				} else {
					errs[i] = callTrace(t.Context(), tr)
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
			if err != nil {
				t.Errorf("call %d: %v", i, err)
			}
		}
		if _, maxIn, started := f.stats(); maxIn != 2 || started != 5 {
			t.Errorf("max in flight %d, started %d; want 2 and 5", maxIn, started)
		}
	})
}

func TestQueueWaitExpiresAsBusyNotTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBlockingTransport()
		_, tr := queueTools(f, Config{MaxInFlight: 1, QueueWait: 5 * time.Second, RequestTimeout: time.Minute})
		var wg sync.WaitGroup
		wg.Go(func() { _ = callTrace(t.Context(), tr) })
		synctest.Wait()

		start := time.Now()
		err := callTrace(t.Context(), tr)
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
			t.Errorf("started %d; the busy query must not reach Tempo", started)
		}
		close(f.release)
		wg.Wait()
	})
}

func TestRequestTimeoutAfterQueueing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBlockingTransport()
		_, tr := queueTools(f, Config{MaxInFlight: 1, QueueWait: time.Minute, RequestTimeout: 10 * time.Second})
		var wg sync.WaitGroup
		// 第一个占住名额 3 秒后放走；第二个排 3 秒，排到后自己的 10 秒才开始算，一直没回应。
		wg.Go(func() { _ = callTrace(t.Context(), tr) })
		synctest.Wait()
		wg.Go(func() {
			time.Sleep(3 * time.Second)
			f.release <- struct{}{}
		})

		start := time.Now()
		err := callTrace(t.Context(), tr)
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
		_, tr := queueTools(f, Config{MaxInFlight: 1, QueueWait: time.Minute, RequestTimeout: time.Minute})
		var wg sync.WaitGroup
		wg.Go(func() { _ = callTrace(t.Context(), tr) })
		synctest.Wait()

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		err := callTrace(ctx, tr)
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
		s, tr := queueTools(f, Config{QueueWait: time.Second, RequestTimeout: time.Second})
		for _, tl := range []tool.Tool{s, tr} {
			if got := tool.TimeoutOf(tl, 30*time.Second); got != 30*time.Second {
				t.Errorf("%s: TimeoutOf = %s, want the loop default", tl.Def().Name, got)
			}
		}
		var wg sync.WaitGroup
		for range 6 {
			wg.Go(func() { _ = callTrace(t.Context(), tr) })
		}
		synctest.Wait()
		if in, _, _ := f.stats(); in != 6 {
			t.Errorf("in flight %d, want all 6", in)
		}
		close(f.release)
		wg.Wait()
	})
}

func TestTimeoutDeclaredWhenQueueing(t *testing.T) {
	s, tr := queueTools(newBlockingTransport(), Config{MaxInFlight: 2, QueueWait: 20 * time.Second, RequestTimeout: 15 * time.Second})
	// tempo_search 在 400 时用原查询重发一次，所以按两次“排队 + 请求”算。
	if got := tool.TimeoutOf(s, 10*time.Second); got != 70*time.Second {
		t.Errorf("tempo_search: TimeoutOf = %s, want 2 × (QueueWait + RequestTimeout) = 70s", got)
	}
	if got := tool.TimeoutOf(tr, 10*time.Second); got != 35*time.Second {
		t.Errorf("tempo_trace: TimeoutOf = %s, want QueueWait + RequestTimeout = 35s", got)
	}
	// RequestTimeout 没给时按 15 秒算。
	_, tr = queueTools(newBlockingTransport(), Config{MaxInFlight: 1, QueueWait: 5 * time.Second})
	if got := tool.TimeoutOf(tr, 0); got != 20*time.Second {
		t.Errorf("TimeoutOf = %s, want 5s + the default 15s", got)
	}
}
