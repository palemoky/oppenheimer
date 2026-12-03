package capture

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// fakeRun 是一次假的运行：Start 阻塞到 Stop，或者在 failAfter 之后返回 err。
type fakeRun struct {
	failAfter time.Duration
	err       error
	stopOnce  sync.Once
	stop      chan struct{}
	stopped   atomic.Bool
}

func (f *fakeRun) Start(ctx context.Context) error {
	if f.err == nil {
		select {
		case <-f.stop:
		case <-ctx.Done():
		}
		return nil
	}
	select {
	case <-time.After(f.failAfter):
		return f.err
	case <-f.stop:
		return nil
	case <-ctx.Done():
		return nil
	}
}

func (f *fakeRun) Stop(context.Context) error {
	f.stopped.Store(true)
	f.stopOnce.Do(func() { close(f.stop) })
	return nil
}

func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

// 一条流水线一直失败时，监督者一轮一轮地重启它，Start 不返回（进程不退出，别的流水线不受连累）；
// 两次运行之间的等待从 1 秒起翻倍、封顶 30 秒；Stop 之后 Start 返回 nil。
func TestSupervisorRestartsFailedPipelineWithBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			mu     sync.Mutex
			starts []time.Time
		)
		boom := errors.New("binlog after checkpoint has been purged on the source")
		s := newSupervisor("order-1", discardLogger(), func() (run, error) {
			mu.Lock()
			starts = append(starts, time.Now())
			mu.Unlock()
			return &fakeRun{err: boom, stop: make(chan struct{})}, nil
		})

		returned := make(chan error, 1)
		go func() { returned <- s.Start(t.Context()) }()

		// 1+2+4+8+16+30+30 = 91 秒内应当正好有 8 次运行（第 1 次在 0 秒）。
		time.Sleep(91*time.Second + 500*time.Millisecond)
		synctest.Wait()
		select {
		case err := <-returned:
			t.Fatalf("Start returned while the pipeline kept failing: %v", err)
		default:
		}

		mu.Lock()
		got := make([]time.Duration, 0, len(starts)-1)
		for i := 1; i < len(starts); i++ {
			got = append(got, starts[i].Sub(starts[i-1]))
		}
		mu.Unlock()
		want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
		if len(got) != len(want) {
			t.Fatalf("gaps between runs = %v, want %d gaps", got, len(want))
		}
		for i, w := range want {
			if got[i] != w {
				t.Errorf("gap %d = %v, want %v", i, got[i], w)
			}
		}

		if err := s.Stop(t.Context()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if err := <-returned; err != nil {
			t.Fatalf("Start after Stop = %v, want nil", err)
		}
	})
}

// 一次运行撑过一分钟再失败，退避从头算：偶尔断一次的流水线不该因为很久以前的失败等 30 秒。
func TestSupervisorResetsBackoffAfterHealthyRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			mu     sync.Mutex
			starts []time.Time
		)
		// 前三次立刻失败（之后的等待 1、2、4 秒），第四次跑 2 分钟才失败，第五次应当在 1 秒后开始。
		s := newSupervisor("order-0", discardLogger(), func() (run, error) {
			mu.Lock()
			defer mu.Unlock()
			starts = append(starts, time.Now())
			r := &fakeRun{err: errors.New("source went away"), stop: make(chan struct{})}
			if len(starts) == 4 {
				r.failAfter = 2 * time.Minute
			}
			return r, nil
		})
		returned := make(chan error, 1)
		go func() { returned <- s.Start(t.Context()) }()

		time.Sleep(7*time.Second + 2*time.Minute + time.Second + 500*time.Millisecond)
		synctest.Wait()
		mu.Lock()
		if len(starts) != 5 {
			mu.Unlock()
			t.Fatalf("runs = %d, want 5", len(starts))
		}
		gap := starts[4].Sub(starts[3])
		mu.Unlock()
		if want := 2*time.Minute + time.Second; gap != want {
			t.Errorf("gap after the healthy run = %v, want %v", gap, want)
		}

		if err := s.Stop(t.Context()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if err := <-returned; err != nil {
			t.Fatalf("Start after Stop = %v, want nil", err)
		}
	})
}

// Stop 停的是当前这一次运行（让它做完最后一次位点推进），之后不再新建。
func TestSupervisorStopStopsCurrentRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var created atomic.Int32
		healthy := &fakeRun{stop: make(chan struct{})}
		s := newSupervisor("order-0", discardLogger(), func() (run, error) {
			created.Add(1)
			return healthy, nil
		})
		returned := make(chan error, 1)
		go func() { returned <- s.Start(t.Context()) }()
		synctest.Wait()

		if err := s.Stop(t.Context()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if err := <-returned; err != nil {
			t.Fatalf("Start = %v, want nil", err)
		}
		if !healthy.stopped.Load() {
			t.Error("the current run was not stopped")
		}
		if n := created.Load(); n != 1 {
			t.Errorf("runs created = %d, want 1", n)
		}
	})
}

// 新建一次运行本身失败（不该发生：配置在 NewSupervisor 里校验过）也按失败处理，不让 Start 返回错误。
func TestSupervisorSurvivesFactoryError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		s := newSupervisor("order-0", discardLogger(), func() (run, error) {
			calls.Add(1)
			return nil, errors.New("cannot build")
		})
		returned := make(chan error, 1)
		go func() { returned <- s.Start(t.Context()) }()
		time.Sleep(3*time.Second + 500*time.Millisecond)
		synctest.Wait()
		if n := calls.Load(); n != 3 {
			t.Errorf("factory calls in 3.5s = %d, want 3 (at 0s, 1s, 3s)", n)
		}
		if err := s.Stop(t.Context()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if err := <-returned; err != nil {
			t.Fatalf("Start = %v, want nil", err)
		}
	})
}
