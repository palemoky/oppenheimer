package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/palemoky/oppenheimer/api/eventx"
	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/pkg/testkafka"
	risk "github.com/palemoky/oppenheimer/services/risk"
)

// ---- 假 Sender ----

type fakeSender struct {
	mu      sync.Mutex
	batches [][]kafkax.Record
	// ctxErrs 是每次调用开始时 ctx 的状态，用来确认同步发送不跟着请求取消。
	ctxErrs []error
	err     error
	// block 非 nil 时 Send 一直等到它被关闭或 ctx 结束。entered 每次进入 Send 时收到一个信号。
	block   chan struct{}
	entered chan struct{}
	// delay 大于 0 时 Send 先等这么久（ctx 结束就提前返回）。
	delay time.Duration
}

func (f *fakeSender) Send(ctx context.Context, recs ...kafkax.Record) ([]error, error) {
	f.mu.Lock()
	f.ctxErrs = append(f.ctxErrs, ctx.Err())
	block, entered, fail, delay := f.block, f.entered, f.err, f.delay
	f.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return make([]error, len(recs)), ctx.Err()
		}
	}
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return make([]error, len(recs)), ctx.Err()
		}
	}
	if fail != nil {
		return make([]error, len(recs)), fail
	}
	f.mu.Lock()
	f.batches = append(f.batches, append([]kafkax.Record(nil), recs...))
	f.mu.Unlock()
	return make([]error, len(recs)), nil
}

func (f *fakeSender) total() (batches, records int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, b := range f.batches {
		records += len(b)
	}
	return len(f.batches), records
}

// ---- 捕获日志 ----

type logCapture struct {
	mu   sync.Mutex
	logs []string
}

func (c *logCapture) Enabled(context.Context, slog.Level) bool { return true }
func (c *logCapture) WithAttrs([]slog.Attr) slog.Handler       { return c }
func (c *logCapture) WithGroup(string) slog.Handler            { return c }
func (c *logCapture) Handle(_ context.Context, r slog.Record) error {
	var sb strings.Builder
	sb.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool {
		sb.WriteString(" " + a.Key + "=" + a.Value.String())
		return true
	})
	c.mu.Lock()
	c.logs = append(c.logs, sb.String())
	c.mu.Unlock()
	return nil
}

func (c *logCapture) joined() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return strings.Join(c.logs, "\n")
}

func testRecord(id, user int64) *riskv1.DecisionRecord {
	return &riskv1.DecisionRecord{
		DecisionId:     id,
		Request:        &riskv1.DecideRequest{Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserId: user, DeviceId: "dev"},
		Decision:       riskv1.Decision_DECISION_PASS,
		RuleSetVersion: 3,
		DecideTime:     timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 678_000_000, time.UTC)),
	}
}

func newTestTrail(t *testing.T, s *fakeSender, mutate func(*TrailConfig)) (*Trail, *logCapture) {
	t.Helper()
	logs := &logCapture{}
	cfg := TrailConfig{Sender: s, Topic: "t", Logger: slog.New(logs)}
	if mutate != nil {
		mutate(&cfg)
	}
	tr, err := NewTrail(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return tr, logs
}

func TestTrailNewValidation(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	tests := []struct {
		name string
		cfg  TrailConfig
	}{
		{"no sender", TrailConfig{Topic: "t", Logger: logger}},
		{"no topic", TrailConfig{Sender: &fakeSender{}, Logger: logger}},
		{"no logger", TrailConfig{Sender: &fakeSender{}, Topic: "t"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := NewTrail(tt.cfg); err == nil {
				t.Error("want an error")
			}
		})
	}
}

// 通过的决策攒批：不到一批就等 linger；到一批就立刻发。
func TestTrailBatchesPassRecords(t *testing.T) {
	t.Run("linger", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := &fakeSender{}
			tr, _ := newTestTrail(t, s, func(c *TrailConfig) { c.Linger = 20 * time.Millisecond; c.Batch = 100 })
			ctx, cancel := context.WithCancel(t.Context())
			go func() { _ = tr.Start(ctx) }()

			for i := range 3 {
				tr.Record(ctx, testRecord(int64(i+1), 7), false)
			}
			synctest.Wait()
			if b, _ := s.total(); b != 0 {
				t.Fatalf("sent %d batches before the linger elapsed", b)
			}
			time.Sleep(25 * time.Millisecond)
			synctest.Wait()
			if b, n := s.total(); b != 1 || n != 3 {
				t.Fatalf("after linger: %d batches, %d records; want 1 and 3", b, n)
			}
			// 发出去的是编好码的、key 是用户号。
			rec := s.batches[0][0]
			if rec.Topic != "t" || !bytes.Equal(rec.Key, eventx.UserKey(7)) {
				t.Errorf("record topic %q key %q", rec.Topic, rec.Key)
			}
			if got, err := eventx.UnmarshalRiskDecision(rec.Value); err != nil || got.GetDecisionId() != 1 {
				t.Errorf("value decodes to %v, %v", got, err)
			}
			cancel()
			if err := tr.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
		})
	})
	t.Run("full batch does not wait for linger", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := &fakeSender{}
			tr, _ := newTestTrail(t, s, func(c *TrailConfig) { c.Linger = time.Hour; c.Batch = 4 })
			ctx := t.Context()
			go func() { _ = tr.Start(ctx) }()
			for i := range 8 {
				tr.Record(ctx, testRecord(int64(i+1), 7), false)
			}
			synctest.Wait()
			if b, n := s.total(); b != 2 || n != 8 {
				t.Errorf("%d batches, %d records; want 2 and 8", b, n)
			}
			if err := tr.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
		})
	})
	t.Run("send failure drops the batch and the loop keeps going", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := &fakeSender{err: errors.New("kafka down")}
			tr, logs := newTestTrail(t, s, func(c *TrailConfig) { c.Linger = 10 * time.Millisecond })
			ctx := t.Context()
			go func() { _ = tr.Start(ctx) }()
			tr.Record(ctx, testRecord(1, 7), false)
			time.Sleep(15 * time.Millisecond)
			synctest.Wait()
			s.mu.Lock()
			s.err = nil
			s.mu.Unlock()
			tr.Record(ctx, testRecord(2, 7), false)
			time.Sleep(15 * time.Millisecond)
			synctest.Wait()
			if _, n := s.total(); n != 1 {
				t.Errorf("records sent after recovery = %d, want 1", n)
			}
			if !strings.Contains(logs.joined(), "decision records not sent") {
				t.Errorf("failure was not logged: %q", logs.joined())
			}
			if err := tr.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
		})
	})
}

func TestTrailStopDrainsQueue(t *testing.T) {
	s := &fakeSender{}
	// linger 和 batch 都很大：只有 Stop 的排空会把它们发出去。
	tr, _ := newTestTrail(t, s, func(c *TrailConfig) { c.Linger = time.Hour; c.Batch = 1000 })
	started := make(chan error, 1)
	go func() { started <- tr.Start(t.Context()) }()
	for i := range 25 {
		tr.Record(t.Context(), testRecord(int64(i+1), 7), false)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := tr.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-started; err != nil {
		t.Errorf("Start returned %v", err)
	}
	if _, n := s.total(); n != 25 {
		t.Errorf("sent %d records after Stop, want 25", n)
	}
	// Stop 可以重复调用。
	if err := tr.Stop(ctx); err != nil {
		t.Errorf("second Stop: %v", err)
	}
}

func TestTrailStopTimesOutWhenNotRunning(t *testing.T) {
	tr, _ := newTestTrail(t, &fakeSender{}, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := tr.Stop(ctx); err == nil {
		t.Error("Stop on a trail that never started returned nil")
	}
}

// 队列满了丢掉，Record 不阻塞调用方。
func TestTrailQueueFullDrops(t *testing.T) {
	s := &fakeSender{block: make(chan struct{}), entered: make(chan struct{}, 1)}
	tr, _ := newTestTrail(t, s, func(c *TrailConfig) { c.Queue = 2; c.Batch = 1 })
	started := make(chan error, 1)
	go func() { started <- tr.Start(t.Context()) }()

	tr.Record(t.Context(), testRecord(1, 7), false)
	select {
	case <-s.entered: // 后台循环取走第一条，卡在发送上。
	case <-time.After(5 * time.Second):
		t.Fatal("background loop did not send")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 2; i <= 10; i++ { // 队列容量 2，其余 7 条被丢。
			tr.Record(t.Context(), testRecord(int64(i), 7), false)
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Record blocked on a full queue")
	}

	close(s.block)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := tr.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-started; err != nil {
		t.Errorf("Start returned %v", err)
	}
	// 1 条在途 + 2 条在队列里，其余丢弃。
	if _, n := s.total(); n != 3 {
		t.Errorf("sent %d records, want 3 (1 in flight + 2 queued)", n)
	}
}

func TestTrailBlockedRecordsSendSynchronously(t *testing.T) {
	t.Run("sent before Record returns", func(t *testing.T) {
		s := &fakeSender{}
		tr, logs := newTestTrail(t, s, nil) // 没有 Start：同步路径不靠后台循环
		tr.Record(t.Context(), testRecord(11, 7), true)
		if b, n := s.total(); b != 1 || n != 1 {
			t.Fatalf("%d batches, %d records right after Record", b, n)
		}
		got, err := eventx.UnmarshalRiskDecision(s.batches[0][0].Value)
		if err != nil || got.GetDecisionId() != 11 {
			t.Errorf("decoded %v, %v", got, err)
		}
		if logs.joined() != "" {
			t.Errorf("unexpected logs: %q", logs.joined())
		}
	})
	t.Run("sender error is logged with the record", func(t *testing.T) {
		s := &fakeSender{err: errors.New("kafka down")}
		tr, logs := newTestTrail(t, s, nil)
		tr.Record(t.Context(), testRecord(123456789, 7), true)
		out := logs.joined()
		if !strings.Contains(out, "blocked decision not confirmed") || !strings.Contains(out, "123456789") {
			t.Errorf("log %q does not carry the decision id", out)
		}
	})
	t.Run("slow sender is cut off", func(t *testing.T) {
		const timeout = 30 * time.Millisecond
		s := &fakeSender{block: make(chan struct{})}
		tr, logs := newTestTrail(t, s, func(c *TrailConfig) { c.BlockedSendTimeout = timeout })
		start := time.Now()
		tr.Record(t.Context(), testRecord(987654321, 7), true)
		if took := time.Since(start); took < timeout || took > 2*time.Second {
			t.Errorf("Record took %v, want about %v", took, timeout)
		}
		if !strings.Contains(logs.joined(), strconv.Itoa(987654321)) {
			t.Errorf("log %q does not carry the decision id", logs.joined())
		}
	})
	// 等的时限到了，发送本身不能被取消：franz-go 在一条缓冲中的记录的 ctx 取消时，
	// 把同一个分区里所有缓冲中的记录一起判失败（CI 上 TestTrailOverKafka 丢行就是这个）。
	t.Run("giving up the wait does not cancel the send", func(t *testing.T) {
		s := &fakeSender{block: make(chan struct{})}
		tr, _ := newTestTrail(t, s, func(c *TrailConfig) { c.BlockedSendTimeout = 5 * time.Millisecond })
		tr.Record(t.Context(), testRecord(31, 7), true)
		if _, n := s.total(); n != 0 {
			t.Fatalf("the blocked sender finished %d records", n)
		}
		close(s.block)
		deadline := time.Now().Add(2 * time.Second)
		for {
			if _, n := s.total(); n == 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the send did not complete after Record gave up waiting: its context was cancelled")
			}
			time.Sleep(time.Millisecond)
		}
	})
	// 等的人放手之后，这一条到底算什么由发送的结果定：发成功不是“只在日志里”，发失败才是。
	// 指标在同一个分支里记（sent_late、logged），这里用那个分支独有的日志作证。
	const onlyCopy = "the log is its only copy"
	t.Run("a send confirmed after the wait is not reported as lost", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := &fakeSender{delay: 200 * time.Millisecond}
			tr, logs := newTestTrail(t, s, func(c *TrailConfig) { c.BlockedSendTimeout = 50 * time.Millisecond })
			tr.Record(t.Context(), testRecord(41, 7), true)
			if !strings.Contains(logs.joined(), "blocked decision not confirmed") {
				t.Fatalf("giving up the wait did not log the record: %q", logs.joined())
			}
			time.Sleep(time.Second)
			synctest.Wait()
			if _, n := s.total(); n != 1 {
				t.Fatalf("sent %d records after the wait, want 1", n)
			}
			if strings.Contains(logs.joined(), onlyCopy) {
				t.Errorf("a record that reached Kafka was reported as lost: %q", logs.joined())
			}
		})
	})
	t.Run("a send that fails after the wait is reported with its decision id", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := &fakeSender{delay: 200 * time.Millisecond, err: errors.New("kafka down")}
			tr, logs := newTestTrail(t, s, func(c *TrailConfig) { c.BlockedSendTimeout = 50 * time.Millisecond })
			tr.Record(t.Context(), testRecord(4242, 7), true)
			if strings.Contains(logs.joined(), onlyCopy) {
				t.Fatalf("reported as lost before the send finished: %q", logs.joined())
			}
			time.Sleep(time.Second)
			synctest.Wait()
			if out := logs.joined(); !strings.Contains(out, onlyCopy) || !strings.Contains(out, "decision_id=4242") {
				t.Errorf("the failed send was not reported: %q", out)
			}
		})
	})
	// 发送恰好在时限到的那一刻结束：等的人和发送的协程抢着定去向，每条记录必须正好被一方认领。
	// 发送是失败的，所以两种认领都留下一行日志：等的人拿到错误（带 kafka down），或者协程报“只在日志里”。
	t.Run("a send finishing at the deadline is settled exactly once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const n = 32
			s := &fakeSender{delay: 50 * time.Millisecond, err: errors.New("kafka down")}
			tr, logs := newTestTrail(t, s, func(c *TrailConfig) { c.BlockedSendTimeout = 50 * time.Millisecond })
			var wg sync.WaitGroup
			for i := range n {
				wg.Go(func() { tr.Record(t.Context(), testRecord(int64(500+i), 7), true) })
			}
			wg.Wait()
			time.Sleep(time.Second)
			synctest.Wait()
			logs.mu.Lock()
			defer logs.mu.Unlock()
			var byWaiter, byLate, gaveUp int
			for _, l := range logs.logs {
				switch {
				case strings.Contains(l, onlyCopy):
					byLate++
				case strings.Contains(l, "error=kafka down"):
					byWaiter++
				case strings.Contains(l, "not confirmed in time"):
					gaveUp++
				}
			}
			t.Logf("%d settled by the waiter, %d by the sender", byWaiter, byLate)
			if byWaiter+byLate != n || gaveUp != byLate {
				t.Errorf("%d records: %d settled by the waiter, %d by the sender, %d waits given up", n, byWaiter, byLate, gaveUp)
			}
		})
	})
	t.Run("sends in flight are capped", func(t *testing.T) {
		s := &fakeSender{block: make(chan struct{})}
		defer close(s.block)
		tr, logs := newTestTrail(t, s, func(c *TrailConfig) { c.BlockedSendTimeout = time.Millisecond })
		for i := range maxBlockedInFlight {
			tr.Record(t.Context(), testRecord(int64(1000+i), 7), true)
		}
		s.mu.Lock()
		calls := len(s.ctxErrs)
		s.mu.Unlock()
		start := time.Now()
		tr.Record(t.Context(), testRecord(424242, 7), true)
		if took := time.Since(start); took > 500*time.Microsecond+tr.cfg.BlockedSendTimeout {
			t.Logf("the record over the cap took %v", took)
		}
		s.mu.Lock()
		after := len(s.ctxErrs)
		s.mu.Unlock()
		if after != calls {
			t.Errorf("the record over the cap reached the sender (%d calls, then %d)", calls, after)
		}
		if out := logs.joined(); !strings.Contains(out, "424242") || !strings.Contains(out, "too many trail sends") {
			t.Errorf("the record over the cap was not logged: ...%q", out[max(0, len(out)-300):])
		}
	})
	t.Run("unencodable record is logged", func(t *testing.T) {
		s := &fakeSender{}
		tr, logs := newTestTrail(t, s, nil)
		bad := testRecord(5, 7)
		bad.Request.UserId = 0 // MarshalRiskDecision 不收没有用户号的
		tr.Record(t.Context(), bad, true)
		if b, _ := s.total(); b != 0 {
			t.Error("an unencodable record was sent")
		}
		if logs.joined() == "" {
			t.Error("nothing logged")
		}
	})
	t.Run("cancelled request context does not stop the send", func(t *testing.T) {
		s := &fakeSender{}
		tr, _ := newTestTrail(t, s, nil)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		tr.Record(ctx, testRecord(21, 7), true)
		if _, n := s.total(); n != 1 {
			t.Fatalf("sent %d records", n)
		}
		if err := s.ctxErrs[0]; err != nil {
			t.Errorf("the send context was already done: %v", err)
		}
	})
}

// ---- TrailStore ----

func trailMessages(t *testing.T, recs ...*riskv1.DecisionRecord) []kafkax.Message {
	t.Helper()
	msgs := make([]kafkax.Message, len(recs))
	for i, r := range recs {
		key, value, err := eventx.MarshalRiskDecision(r)
		if err != nil {
			t.Fatal(err)
		}
		msgs[i] = kafkax.Message{Topic: "risk.decisions", Partition: 1, Offset: int64(i), Key: key, Value: value}
	}
	return msgs
}

func countDecisions(t *testing.T, store TrailStore) int {
	t.Helper()
	var n int
	if err := store.DB.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM decision`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestTrailStoreHandleDecisions(t *testing.T) {
	db := testdb.New(t, risk.Migrations, risk.MigrationsDir)
	store := TrailStore{DB: db}

	t.Run("empty batch is a no-op", func(t *testing.T) {
		if err := store.HandleDecisions(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		if n := countDecisions(t, store); n != 0 {
			t.Errorf("rows = %d", n)
		}
	})

	var recs []*riskv1.DecisionRecord
	for i := range 5 {
		r := testRecord(int64(1000+i), int64(70+i))
		r.Decision = riskv1.Decision_DECISION_REJECT
		r.Reason = "BLACKLISTED"
		r.Degraded = i%2 == 0
		r.Hits = []*riskv1.RuleHit{{RuleId: "order.blacklist"}}
		recs = append(recs, r)
	}
	msgs := trailMessages(t, recs...)

	t.Run("insert a batch", func(t *testing.T) {
		if err := store.HandleDecisions(t.Context(), msgs); err != nil {
			t.Fatal(err)
		}
		if n := countDecisions(t, store); n != 5 {
			t.Fatalf("rows = %d, want 5", n)
		}
		for _, want := range recs {
			var (
				user, version      int64
				scene, decision    int32
				reason, decideTime string
				degraded           bool
				blob               []byte
			)
			err := db.QueryRowContext(t.Context(), `SELECT user_id, scene, decision, reason, rule_set_version, degraded,
				DATE_FORMAT(decide_time, '%Y-%m-%d %H:%i:%s.%f'), record FROM decision WHERE decision_id = ?`, want.GetDecisionId()).
				Scan(&user, &scene, &decision, &reason, &version, &degraded, &decideTime, &blob)
			if err != nil {
				t.Fatalf("row %d: %v", want.GetDecisionId(), err)
			}
			if user != want.GetRequest().GetUserId() || scene != int32(riskv1.Scene_SCENE_ORDER_SUBMIT) ||
				decision != int32(riskv1.Decision_DECISION_REJECT) || reason != "BLACKLISTED" ||
				version != 3 || degraded != want.GetDegraded() {
				t.Errorf("row %d columns: user %d scene %d decision %d reason %q version %d degraded %v",
					want.GetDecisionId(), user, scene, decision, reason, version, degraded)
			}
			if decideTime != "2026-01-02 03:04:05.678000" {
				t.Errorf("decide_time = %q", decideTime)
			}
			got, err := eventx.UnmarshalRiskDecision(blob)
			if err != nil || got.GetDecisionId() != want.GetDecisionId() || len(got.GetHits()) != 1 ||
				got.GetHits()[0].GetRuleId() != "order.blacklist" {
				t.Errorf("blob decodes to %v, %v", got, err)
			}
		}
	})

	t.Run("redelivery leaves the same rows", func(t *testing.T) {
		if err := store.HandleDecisions(t.Context(), msgs); err != nil {
			t.Fatal(err)
		}
		if n := countDecisions(t, store); n != 5 {
			t.Errorf("rows = %d, want 5", n)
		}
		// 一半重复、一半新的。
		more := trailMessages(t, recs[0], testRecord(2000, 9))
		if err := store.HandleDecisions(t.Context(), more); err != nil {
			t.Fatal(err)
		}
		if n := countDecisions(t, store); n != 6 {
			t.Errorf("rows = %d, want 6", n)
		}
	})

	t.Run("a bad message fails the batch with an ordinary error", func(t *testing.T) {
		batch := trailMessages(t, testRecord(3000, 9), testRecord(3001, 9))
		batch = append(batch, kafkax.Message{Topic: "risk.decisions", Value: []byte{0xff, 0xff, 0xff}})
		err := store.HandleDecisions(t.Context(), batch)
		if err == nil || kafkax.IsPermanent(err) {
			t.Fatalf("err = %v, permanent %v; want a plain error", err, kafkax.IsPermanent(err))
		}
		if n := countDecisions(t, store); n != 6 {
			t.Errorf("rows = %d: a failed batch must write nothing", n)
		}
	})

	t.Run("a single bad message is permanent", func(t *testing.T) {
		for name, value := range map[string][]byte{
			"garbage":        {0xff, 0xff, 0xff},
			"no decision id": mustMarshal(t, &riskv1.DecisionRecord{Request: &riskv1.DecideRequest{UserId: 1}, DecideTime: timestamppb.Now()}),
			"no user":        mustMarshal(t, &riskv1.DecisionRecord{DecisionId: 5, DecideTime: timestamppb.Now()}),
			"no decide time": mustMarshal(t, &riskv1.DecisionRecord{DecisionId: 5, Request: &riskv1.DecideRequest{UserId: 1}}),
		} {
			err := store.HandleDecisions(t.Context(), []kafkax.Message{{Topic: "risk.decisions", Value: value}})
			if err == nil || !kafkax.IsPermanent(err) {
				t.Errorf("%s: err = %v, permanent %v", name, err, err != nil && kafkax.IsPermanent(err))
			}
		}
	})

	t.Run("database error is not permanent", func(t *testing.T) {
		noTable, _ := testdb.Empty(t) // 没有 decision 表
		err := TrailStore{DB: noTable}.HandleDecisions(t.Context(), trailMessages(t, testRecord(1, 1)))
		if err == nil || kafkax.IsPermanent(err) {
			t.Errorf("err = %v", err)
		}
	})
}

func mustMarshal(t *testing.T, rec *riskv1.DecisionRecord) []byte {
	t.Helper()
	// 用 proto 直接编码：MarshalRiskDecision 不收缺字段的记录，而这里要造的正是缺字段的消息。
	b, err := proto.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// ---- 经过真的 Kafka ----

// Trail 通过真的 Producer 发出去，批消费者用 TrailStore 落库。
func TestTrailOverKafka(t *testing.T) {
	brokers := testkafka.New(t)
	db := testdb.New(t, risk.Migrations, risk.MigrationsDir)
	topic := testkafka.Topic(t, brokers, 3)
	testkafka.TopicNamed(t, brokers, topic+eventx.DLQSuffix, 1)

	kcfg := kafkax.Config{Brokers: brokers, ClientID: "risk-trail-test"}
	producer, err := kafkax.NewProducer(t.Context(), kcfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)

	logger := slog.New(slog.DiscardHandler)
	// 等被拦的那两条只等 1 毫秒，一定等不到（生产者是冷的）：它们仍然要到库里，也不能连累同分区里通过的那几条。
	// 等的时限直接放在发送的 ctx 上时，这个用例稳定地丢行。
	trail, err := NewTrail(TrailConfig{Sender: producer, Topic: topic, Logger: logger, Linger: 10 * time.Millisecond, BlockedSendTimeout: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = trail.Start(t.Context()) }()

	store := TrailStore{DB: db}
	var ccfg kafkax.BatchConsumerConfig
	ccfg.Config = kcfg
	ccfg.Group = "g-" + strings.ToLower(rand.Text())
	ccfg.Topics = []string{topic}
	ccfg.Logger = logger
	ccfg.DLQSuffix = eventx.DLQSuffix
	consumer, err := kafkax.NewBatchConsumer(t.Context(), ccfg, store.HandleDecisions)
	if err != nil {
		t.Fatal(err)
	}
	cctx, cancelConsumer := context.WithCancel(t.Context())
	consumerDone := make(chan error, 1)
	go func() { consumerDone <- consumer.Start(cctx) }()
	t.Cleanup(func() {
		cancelConsumer()
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = consumer.Stop(sctx)
		if err := <-consumerDone; err != nil {
			t.Logf("consumer: %v", err)
		}
	})

	// 8 条通过的（后台发）加 2 条被拦的（同步发）。
	for i := range 10 {
		r := testRecord(int64(500+i), int64(100+i))
		blocked := i >= 8
		if blocked {
			r.Decision = riskv1.Decision_DECISION_REJECT
		}
		trail.Record(t.Context(), r, blocked)
	}

	deadline := time.Now().Add(30 * time.Second)
	for countDecisions(t, store) < 10 {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of 10 rows after 30s: %v", countDecisions(t, store), storedIDs(t, store))
		}
		time.Sleep(100 * time.Millisecond)
	}
	var rejected int
	if err := db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM decision WHERE decision = ?`,
		int32(riskv1.Decision_DECISION_REJECT)).Scan(&rejected); err != nil || rejected != 2 {
		t.Errorf("rejected rows = %d, %v", rejected, err)
	}
}

func storedIDs(t *testing.T, store TrailStore) []int64 {
	t.Helper()
	rows, err := store.DB.QueryContext(t.Context(), `SELECT decision_id FROM decision ORDER BY decision_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return ids
}
