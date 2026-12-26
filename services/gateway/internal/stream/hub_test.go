package stream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// fakeTracker 答它被设好的状态，记着每一次被问的是哪些。
type fakeTracker struct {
	mu     sync.Mutex
	states map[Key]State
	err    error
	// failFrom 大于 0 时，一轮里从第 failFrom 次调用开始失败（1 是第一次）。beginRound 把计数清零。
	failFrom int
	inRound  int
	calls    [][]Key
}

func newFakeTracker() *fakeTracker { return &fakeTracker{states: map[Key]State{}} }

func (f *fakeTracker) Track(_ context.Context, keys []Key) (map[Key]State, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, append([]Key(nil), keys...))
	f.inRound++
	if f.err != nil {
		return nil, f.err
	}
	if f.failFrom > 0 && f.inRound >= f.failFrom {
		return nil, errors.New("upstream down")
	}
	out := make(map[Key]State, len(keys))
	for _, k := range keys {
		if st, ok := f.states[k]; ok {
			out[k] = st
		}
	}
	return out, nil
}

func (f *fakeTracker) set(k Key, payload string, terminal bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.states[k] = State{Payload: []byte(payload), Terminal: terminal}
}

func (f *fakeTracker) remove(k Key) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.states, k)
}

func (f *fakeTracker) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *fakeTracker) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeTracker) beginRound() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inRound = 0
}

func newHub(t *testing.T, tr Tracker, mut ...func(*Config)) *Hub {
	t.Helper()
	cfg := Config{Tracker: tr, Logger: slog.New(slog.DiscardHandler)}
	for _, m := range mut {
		m(&cfg)
	}
	h, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return h
}

func subscribe(t *testing.T, h *Hub, k Key, initial string) *Subscription {
	t.Helper()
	s, err := h.Subscribe(k, []byte(initial))
	if err != nil {
		t.Fatalf("Subscribe(%+v): %v", k, err)
	}
	return s
}

// take 要求 s 上有信号，取走排着的东西。
func take(t *testing.T, s *Subscription) Update {
	t.Helper()
	select {
	case <-s.Ready():
	default:
		t.Fatalf("subscription %+v has nothing ready", s.key)
	}
	return s.Take()
}

// idle 要求 s 上没有信号。
func idle(t *testing.T, s *Subscription) {
	t.Helper()
	select {
	case <-s.Ready():
		t.Fatalf("subscription %+v was signalled, update %+v", s.key, s.Take())
	default:
	}
}

func TestHubSendsOnlyChanges(t *testing.T) {
	tr := newFakeTracker()
	h := newHub(t, tr)
	k := Key{OrderID: 1, UserID: 7}
	tr.set(k, "v1", false)
	s := subscribe(t, h, k, "v1")
	defer s.Close()

	// 和连上时拿到的一样：不发。
	h.round(t.Context())
	idle(t, s)

	tr.set(k, "v2", false)
	h.round(t.Context())
	if u := take(t, s); string(u.State) != "v2" || u.End != "" || u.Degraded != nil || u.Closed {
		t.Fatalf("update = %+v, want state v2 only", u)
	}

	// 再问一轮还是 v2：不发。
	h.round(t.Context())
	idle(t, s)
}

func TestHubKeepsOnlyTheLatestForASlowConnection(t *testing.T) {
	tr := newFakeTracker()
	h := newHub(t, tr)
	k := Key{OrderID: 1, UserID: 7}
	s := subscribe(t, h, k, "v1")
	defer s.Close()

	for i := 2; i <= 5; i++ {
		tr.set(k, fmt.Sprintf("v%d", i), false)
		h.round(t.Context())
	}
	if u := take(t, s); string(u.State) != "v5" {
		t.Fatalf("state = %q, want the latest (v5)", u.State)
	}
	// 四轮只有一个信号、一份状态：中间的三份被覆盖了，没有排队。
	idle(t, s)
	if u := s.Take(); u.State != nil {
		t.Fatalf("second Take returned %q, want nothing", u.State)
	}
}

func TestHubFansOutToEveryConnectionOnTheSameOrder(t *testing.T) {
	tr := newFakeTracker()
	h := newHub(t, tr)
	k := Key{OrderID: 1, UserID: 7}
	a, b := subscribe(t, h, k, "v1"), subscribe(t, h, k, "v1")
	defer a.Close()
	defer b.Close()

	tr.set(k, "v2", false)
	h.round(t.Context())
	if got := tr.calls[0]; len(got) != 1 {
		t.Fatalf("asked %v, want the key once however many connections watch it", got)
	}
	for _, s := range []*Subscription{a, b} {
		if u := take(t, s); string(u.State) != "v2" {
			t.Fatalf("state = %q, want v2", u.State)
		}
	}
}

func TestHubEndsAConnectionWhenTheOrderIsFinal(t *testing.T) {
	tr := newFakeTracker()
	h := newHub(t, tr)
	k := Key{OrderID: 1, UserID: 7}
	s := subscribe(t, h, k, "accepted")
	defer s.Close()

	tr.set(k, "delivered", true)
	h.round(t.Context())
	if u := take(t, s); string(u.State) != "delivered" || u.End != EndDone {
		t.Fatalf("update = %+v, want the final state and end=done", u)
	}
	if n := h.Connections(); n != 0 {
		t.Fatalf("connections = %d, want 0: a finished order must not be asked about again", n)
	}
	before := tr.callCount()
	h.round(t.Context())
	if tr.callCount() != before {
		t.Fatal("hub asked the tracker with nobody watching")
	}
	// 连接自己再 Close 一次：无害，计数不会变成负的。
	s.Close()
	if n := h.Connections(); n != 0 {
		t.Fatalf("connections after second Close = %d, want 0", n)
	}
}

func TestHubEndsAConnectionWhenTheOrderIsGone(t *testing.T) {
	tr := newFakeTracker()
	h := newHub(t, tr)
	gone, stays := Key{OrderID: 1, UserID: 7}, Key{OrderID: 2, UserID: 8}
	tr.set(gone, "v1", false)
	tr.set(stays, "v1", false)
	a, b := subscribe(t, h, gone, "v1"), subscribe(t, h, stays, "v1")
	defer a.Close()
	defer b.Close()

	tr.remove(gone)
	h.round(t.Context())
	if u := take(t, a); u.End != EndGone || u.State != nil {
		t.Fatalf("update = %+v, want end=gone and no state", u)
	}
	idle(t, b)
	if n := h.Connections(); n != 1 {
		t.Fatalf("connections = %d, want 1", n)
	}
}

func TestHubAsksInBatches(t *testing.T) {
	tr := newFakeTracker()
	h := newHub(t, tr, func(c *Config) { c.BatchSize = 200; c.MaxConnections = 1000 })
	const n = 450
	for i := range n {
		k := Key{OrderID: int64(i + 1), UserID: int64(i + 1)}
		tr.set(k, "v1", false)
		defer subscribe(t, h, k, "v1").Close()
	}
	h.round(t.Context())

	if len(tr.calls) != 3 {
		t.Fatalf("calls = %d, want 3 (450 keys in batches of 200)", len(tr.calls))
	}
	seen := map[Key]int{}
	for _, c := range tr.calls {
		if len(c) > 200 {
			t.Fatalf("a batch has %d keys, want at most 200", len(c))
		}
		for _, k := range c {
			seen[k]++
		}
	}
	if len(seen) != n {
		t.Fatalf("asked about %d distinct keys, want %d", len(seen), n)
	}
	for k, c := range seen {
		if c != 1 {
			t.Fatalf("key %+v asked %d times in one round", k, c)
		}
	}
}

func TestHubStopsARoundAtTheFirstFailedBatch(t *testing.T) {
	tr := newFakeTracker()
	h := newHub(t, tr, func(c *Config) { c.BatchSize = 10 })
	for i := range 50 {
		k := Key{OrderID: int64(i + 1), UserID: int64(i + 1)}
		tr.set(k, "v1", false)
		defer subscribe(t, h, k, "v1").Close()
	}
	tr.failFrom = 2
	h.round(t.Context())
	// 5 批里第 2 批失败：后面 3 批不问。上游不通时每一批都要等满时限，一轮不能是“批数 × 时限”。
	if got := tr.callCount(); got != 2 {
		t.Fatalf("calls = %d, want 2", got)
	}
	// 没问成的保持原样：不是“查不到了”。
	if n := h.Connections(); n != 50 {
		t.Fatalf("connections = %d, want 50: a failed batch must not end anyone", n)
	}
}

func TestHubTellsConnectionsWhenTheUpstreamStaysDown(t *testing.T) {
	tr := newFakeTracker()
	h := newHub(t, tr, func(c *Config) { c.FailedRounds = 3 })
	k := Key{OrderID: 1, UserID: 7}
	tr.set(k, "v1", false)
	s := subscribe(t, h, k, "v1")
	defer s.Close()

	tr.fail(errors.New("upstream down"))
	h.round(t.Context())
	h.round(t.Context())
	// 两轮：还不说。一次抖动不该让每个页面都闪一下提示。
	idle(t, s)
	h.round(t.Context())
	if u := take(t, s); u.Degraded == nil || !*u.Degraded || u.End != "" || u.Closed {
		t.Fatalf("update = %+v, want degraded=true and the connection kept", u)
	}
	// 接着不通：不重复说。
	h.round(t.Context())
	idle(t, s)
	if n := h.Connections(); n != 1 {
		t.Fatalf("connections = %d, want 1: the connection stays while the upstream is down", n)
	}

	tr.fail(nil)
	tr.set(k, "v2", false)
	h.round(t.Context())
	u := take(t, s)
	if u.Degraded == nil || *u.Degraded {
		t.Fatalf("update = %+v, want degraded=false after recovery", u)
	}
	if string(u.State) != "v2" {
		t.Fatalf("state = %q, want v2 delivered with the recovery", u.State)
	}
}

func TestHubSkipsDegradedNoticeTheConnectionNeverSaw(t *testing.T) {
	tr := newFakeTracker()
	h := newHub(t, tr, func(c *Config) { c.FailedRounds = 1 })
	k := Key{OrderID: 1, UserID: 7}
	tr.set(k, "v1", false)
	s := subscribe(t, h, k, "v1")
	defer s.Close()

	tr.fail(errors.New("upstream down"))
	h.round(t.Context())
	tr.fail(nil)
	h.round(t.Context())
	// 不通又恢复，连接一直没来取：它不知道不通过，也就不用告诉它恢复了。
	if u := take(t, s); u.Degraded != nil || u.State != nil || u.End != "" {
		t.Fatalf("update = %+v, want nothing to report", u)
	}
}

func TestHubTellsANewConnectionThatTheUpstreamIsDown(t *testing.T) {
	tr := newFakeTracker()
	h := newHub(t, tr, func(c *Config) { c.FailedRounds = 1 })
	first := subscribe(t, h, Key{OrderID: 1, UserID: 7}, "v1")
	defer first.Close()
	tr.fail(errors.New("upstream down"))
	h.round(t.Context())

	late := subscribe(t, h, Key{OrderID: 2, UserID: 8}, "v1")
	defer late.Close()
	if u := take(t, late); u.Degraded == nil || !*u.Degraded {
		t.Fatalf("update = %+v, want degraded=true for a connection opened while the upstream is down", u)
	}
}

func TestHubLimitsConnections(t *testing.T) {
	h := newHub(t, newFakeTracker(), func(c *Config) { c.MaxConnections = 3; c.MaxPerUser = 2 })
	a := subscribe(t, h, Key{OrderID: 1, UserID: 7}, "")
	b := subscribe(t, h, Key{OrderID: 2, UserID: 7}, "")
	if _, err := h.Subscribe(Key{OrderID: 3, UserID: 7}, nil); !errors.Is(err, ErrTooManyForUser) {
		t.Fatalf("third connection of one user: err = %v, want ErrTooManyForUser", err)
	}
	c := subscribe(t, h, Key{OrderID: 4, UserID: 8}, "")
	if _, err := h.Subscribe(Key{OrderID: 5, UserID: 9}, nil); !errors.Is(err, ErrFull) {
		t.Fatalf("fourth connection: err = %v, want ErrFull", err)
	}

	// 走一条，名额就回来；重复 Close 不多还。
	a.Close()
	a.Close()
	if n := h.Connections(); n != 2 {
		t.Fatalf("connections = %d, want 2", n)
	}
	d := subscribe(t, h, Key{OrderID: 3, UserID: 7}, "")
	if _, err := h.Subscribe(Key{OrderID: 6, UserID: 9}, nil); !errors.Is(err, ErrFull) {
		t.Fatalf("err = %v, want ErrFull again", err)
	}
	for _, s := range []*Subscription{b, c, d} {
		s.Close()
	}
	if n := h.Connections(); n != 0 {
		t.Fatalf("connections = %d, want 0", n)
	}
	if len(h.perUser) != 0 || len(h.watches) != 0 {
		t.Fatalf("tables not empty after everyone left: perUser=%v watches=%v", h.perUser, h.watches)
	}
}

func TestHubEndsEveryoneWhenSwitchedOff(t *testing.T) {
	tr := newFakeTracker()
	h := newHub(t, tr)
	var on atomic.Bool
	on.Store(true)
	h.SetEnabled(on.Load)
	a := subscribe(t, h, Key{OrderID: 1, UserID: 7}, "v1")
	b := subscribe(t, h, Key{OrderID: 2, UserID: 8}, "v1")
	defer a.Close()
	defer b.Close()
	tr.set(Key{OrderID: 1, UserID: 7}, "v1", false)
	tr.set(Key{OrderID: 2, UserID: 8}, "v1", false)

	h.round(t.Context())
	idle(t, a)
	calls := tr.callCount()

	on.Store(false)
	h.round(t.Context())
	for _, s := range []*Subscription{a, b} {
		if u := take(t, s); u.End != EndDisabled {
			t.Fatalf("update = %+v, want end=disabled", u)
		}
	}
	if tr.callCount() != calls {
		t.Fatal("hub asked the tracker while switched off")
	}
	if n := h.Connections(); n != 0 {
		t.Fatalf("connections = %d, want 0", n)
	}
}

func TestHubStopClosesConnectionsAndRefusesNewOnes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newFakeTracker()
		h := newHub(t, tr)
		s := subscribe(t, h, Key{OrderID: 1, UserID: 7}, "v1")
		started := make(chan error, 1)
		go func() { started <- h.Start(t.Context()) }()
		synctest.Wait()

		if err := h.Stop(t.Context()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if err := <-started; err != nil {
			t.Fatalf("Start returned %v, want nil after Stop", err)
		}
		// 不发 end：客户端要重连到别的副本，不是“看完了”。
		if u := take(t, s); !u.Closed || u.End != "" {
			t.Fatalf("update = %+v, want closed without an end", u)
		}
		if _, err := h.Subscribe(Key{OrderID: 2, UserID: 8}, nil); !errors.Is(err, ErrStopped) {
			t.Fatalf("Subscribe after Stop: err = %v, want ErrStopped", err)
		}
		s.Close()
		if n := h.Connections(); n != 0 {
			t.Fatalf("connections = %d, want 0", n)
		}
		// 再停一次无害。
		if err := h.Stop(t.Context()); err != nil {
			t.Fatalf("second Stop: %v", err)
		}
	})
}

func TestHubStopBeforeStart(t *testing.T) {
	h := newHub(t, newFakeTracker())
	if err := h.Stop(t.Context()); err != nil {
		t.Fatalf("Stop before Start: %v", err)
	}
}

func TestHubPollsOnItsInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newFakeTracker()
		h := newHub(t, tr, func(c *Config) { c.Interval = 2 * time.Second })
		k := Key{OrderID: 1, UserID: 7}
		tr.set(k, "v1", false)

		go func() { _ = h.Start(t.Context()) }()
		defer func() { _ = h.Stop(context.WithoutCancel(t.Context())) }()

		// 没有人在看：不问。
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if got := tr.callCount(); got != 0 {
			t.Fatalf("calls with nobody watching = %d, want 0", got)
		}

		s := subscribe(t, h, k, "v1")
		defer s.Close()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if got := tr.callCount(); got != 5 {
			t.Fatalf("calls in 10s = %d, want 5 (one every 2s)", got)
		}
		idle(t, s)

		tr.set(k, "v2", false)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if u := take(t, s); string(u.State) != "v2" {
			t.Fatalf("state = %q, want v2 within one interval", u.State)
		}
	})
}

// slowTracker 在 Track 里等到被放行，用来在一轮进行到一半时做别的事。
type slowTracker struct {
	entered chan struct{}
	release chan struct{}
	states  map[Key]State
}

func (s *slowTracker) Track(ctx context.Context, keys []Key) (map[Key]State, error) {
	s.entered <- struct{}{}
	select {
	case <-s.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	out := map[Key]State{}
	for _, k := range keys {
		if st, ok := s.states[k]; ok {
			out[k] = st
		}
	}
	return out, nil
}

func TestHubIgnoresAnswersForConnectionsThatLeftMidRound(t *testing.T) {
	left, stays := Key{OrderID: 1, UserID: 7}, Key{OrderID: 2, UserID: 8}
	tr := &slowTracker{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		states:  map[Key]State{left: {Payload: []byte("v2")}, stays: {Payload: []byte("v2")}},
	}
	h := newHub(t, tr)
	a, b := subscribe(t, h, left, "v1"), subscribe(t, h, stays, "v1")
	defer b.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		h.round(t.Context())
	}()
	<-tr.entered
	// 问到一半时 a 走了，同一单上又来了一条新的连接。
	a.Close()
	c := subscribe(t, h, left, "v2")
	defer c.Close()
	close(tr.release)
	<-done

	idle(t, a)
	if u := take(t, b); string(u.State) != "v2" {
		t.Fatalf("state = %q, want v2", u.State)
	}
	// 新来的那条连上时拿到的已经是 v2：不重复发。
	idle(t, c)
	if n := h.Connections(); n != 2 {
		t.Fatalf("connections = %d, want 2", n)
	}
}

func TestHubGivesEachBatchItsOwnTimeLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &slowTracker{entered: make(chan struct{}, 1), release: make(chan struct{})}
		h := newHub(t, tr, func(c *Config) { c.CallTimeout = 2 * time.Second })
		s := subscribe(t, h, Key{OrderID: 1, UserID: 7}, "v1")
		defer s.Close()

		start := time.Now()
		h.round(t.Context())
		if d := time.Since(start); d != 2*time.Second {
			t.Fatalf("round took %v, want exactly the call timeout (2s)", d)
		}
		if n := h.Connections(); n != 1 {
			t.Fatalf("connections = %d, want 1 after a timed-out batch", n)
		}
	})
}

// 连接来来去去、hub 一轮一轮地问、连接各自取东西，同时进行。用 -race 跑；最后表必须是空的。
func TestHubConcurrentSubscribeTakeAndRounds(t *testing.T) {
	tr := newFakeTracker()
	h := newHub(t, tr, func(c *Config) { c.MaxConnections = 10000; c.MaxPerUser = 10000; c.BatchSize = 7 })
	const (
		orders  = 40
		workers = 16
		loops   = 200
	)
	for i := range orders {
		tr.set(Key{OrderID: int64(i + 1), UserID: int64(i%5 + 1)}, "v0", false)
	}

	stop := make(chan struct{})
	var bg sync.WaitGroup
	bg.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			k := Key{OrderID: int64(i%orders + 1), UserID: int64(i%orders%5 + 1)}
			switch i % 7 {
			case 0:
				tr.remove(k)
			case 1:
				tr.set(k, "final", true)
			default:
				tr.set(k, fmt.Sprintf("v%d", i), false)
			}
			tr.beginRound()
			h.round(t.Context())
		}
	})

	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range loops {
				o := (w*31 + i) % orders
				k := Key{OrderID: int64(o + 1), UserID: int64(o%5 + 1)}
				s, err := h.Subscribe(k, []byte("v0"))
				if err != nil {
					t.Errorf("Subscribe: %v", err)
					return
				}
				for range 3 {
					select {
					case <-s.Ready():
						u := s.Take()
						if u.End != "" && u.End != EndDone && u.End != EndGone {
							t.Errorf("unexpected end %q", u.End)
						}
					default:
					}
				}
				s.Close()
			}
		})
	}
	wg.Wait()
	close(stop)
	bg.Wait()

	if n := h.Connections(); n != 0 {
		t.Fatalf("connections = %d, want 0 after everyone left", n)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.watches) != 0 || len(h.perUser) != 0 {
		t.Fatalf("tables not empty: %d watched keys, %d users", len(h.watches), len(h.perUser))
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("New without a tracker succeeded")
	}
	if _, err := New(Config{Tracker: newFakeTracker(), BatchSize: -1}); err == nil {
		t.Fatal("New with a negative batch size succeeded")
	}
}
