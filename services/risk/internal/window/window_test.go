package window

import (
	"context"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/palemoky/oppenheimer/pkg/testredis"
)

// t0 是测试用的固定起点，对齐到整秒，便于推算桶号。
var t0 = time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)

func mustSpec(t testing.TB, name string, kind Kind, w time.Duration, b int) Spec {
	t.Helper()
	s, err := NewSpec(name, kind, w, b)
	if err != nil {
		t.Fatalf("NewSpec: %v", err)
	}
	return s
}

func apply1(t testing.TB, c *Counters, now time.Time, op Op) int64 {
	t.Helper()
	var out [1]int64
	if err := c.Apply(t.Context(), now, []Op{op}, out[:]); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	return out[0]
}

func TestWindowSpecValidation(t *testing.T) {
	cases := []struct {
		name    string
		spec    string
		kind    Kind
		window  time.Duration
		buckets int
		ok      bool
	}{
		{"ok", "orders.user_1m", KindCount, time.Minute, 6, true},
		{"ok distinct", "device_users", KindDistinct, time.Hour, 12, true},
		{"one bucket", "a", KindCount, time.Second, 1, true},
		{"min width", "a", KindCount, 6 * time.Second, 60, true},
		{"empty name", "", KindCount, time.Minute, 6, false},
		{"upper case", "Orders", KindCount, time.Minute, 6, false},
		{"brace", "a{b}", KindCount, time.Minute, 6, false},
		{"colon", "a:b", KindCount, time.Minute, 6, false},
		{"bad kind", "a", 0, time.Minute, 6, false},
		{"zero window", "a", KindCount, 0, 6, false},
		{"negative window", "a", KindCount, -time.Minute, 6, false},
		{"zero buckets", "a", KindCount, time.Minute, 0, false},
		{"too many buckets", "a", KindCount, time.Hour, 61, false},
		{"not divisible", "a", KindCount, time.Minute, 7, false},
		{"sub-millisecond width", "a", KindCount, time.Second + time.Microsecond, 1, false},
		{"width below 100ms", "a", KindCount, time.Second, 20, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewSpec(tc.spec, tc.kind, tc.window, tc.buckets)
			if (err == nil) != tc.ok {
				t.Fatalf("NewSpec(%q, %v, %v, %d) err = %v, want ok=%v", tc.spec, tc.kind, tc.window, tc.buckets, err, tc.ok)
			}
		})
	}
}

func TestWindowBadOpsDoNotTouchRedis(t *testing.T) {
	// 客户端指向一个不存在的地址：参数错误必须在访问 Redis 之前返回，空的 ops 也不访问 Redis。
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	var calls atomic.Int64
	rdb.AddHook(countingHook{&calls})
	c := New(rdb, "x:")
	cnt := mustSpec(t, "c", KindCount, time.Minute, 6)
	dst := mustSpec(t, "d", KindDistinct, time.Minute, 6)
	out := make([]int64, 2)
	bad := [][]Op{
		{{Spec: cnt, Key: ""}},
		{{Spec: cnt, Key: "u", Incr: -1}},
		{{Spec: cnt, Key: "u", Member: "m"}},
		{{Spec: dst, Key: "u", Incr: 1}},
		{{Spec: Spec{Name: "lit", Kind: KindCount, Window: time.Minute, Buckets: 6}, Key: "u"}},
		{{Spec: cnt, Key: "u"}, {Spec: dst, Key: ""}},
	}
	for i, ops := range bad {
		if err := c.Apply(t.Context(), t0, ops, out); err == nil {
			t.Errorf("case %d: want error", i)
		}
	}
	if err := c.Apply(t.Context(), t0, []Op{{Spec: cnt, Key: "u"}, {Spec: cnt, Key: "v"}}, out[:1]); err == nil {
		t.Error("short out: want error")
	}
	if err := c.Apply(t.Context(), t0, nil, nil); err != nil {
		t.Errorf("empty ops: %v", err)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("redis was touched %d times", n)
	}
}

func TestWindowCountAccumulates(t *testing.T) {
	rdb, prefix := testredis.New(t)
	c := New(rdb, prefix)
	s := mustSpec(t, "orders", KindCount, time.Minute, 6)
	key := prefix + "orders:{u1}"

	if got := apply1(t, c, t0, Op{Spec: s, Key: "u1"}); got != 0 {
		t.Fatalf("read on empty = %d", got)
	}
	if n := rdb.Exists(t.Context(), key).Val(); n != 0 {
		t.Fatalf("read-only op created the key")
	}
	for i := range 5 {
		got := apply1(t, c, t0.Add(time.Duration(i)*time.Second), Op{Spec: s, Key: "u1", Incr: 2})
		if want := int64(2 * (i + 1)); got != want {
			t.Fatalf("after %d increments got %d, want %d", i+1, got, want)
		}
	}
	if got := apply1(t, c, t0.Add(5*time.Second), Op{Spec: s, Key: "u1"}); got != 10 {
		t.Fatalf("read = %d, want 10", got)
	}
	ttl := rdb.PTTL(t.Context(), key).Val()
	// W + 2w = 60s + 20s。
	if ttl <= 70*time.Second || ttl > 80*time.Second {
		t.Fatalf("ttl = %v, want in (70s, 80s]", ttl)
	}
	// 另一个 Key 互不影响。
	if got := apply1(t, c, t0, Op{Spec: s, Key: "u2", Incr: 1}); got != 1 {
		t.Fatalf("other key = %d", got)
	}
}

// TestWindowCountSlides 用保存每个事件时刻的精确模型对照：任何时刻 got 必须在
// “最近 W 的事件数”和“最近 W+w 的事件数”之间，旧字段被清理，hash 的字段数有界。
func TestWindowCountSlides(t *testing.T) {
	rdb, prefix := testredis.New(t)
	c := New(rdb, prefix)
	const w = 10 * time.Second
	const b = 5
	s := mustSpec(t, "slide", KindCount, w, b)
	width := w / b
	key := prefix + "slide:{k}"

	// 起点不对齐到桶边界，让读的时刻落在桶的中间。
	start := t0.Add(337 * time.Millisecond)
	rng := rand.New(rand.NewPCG(1, 2))
	events := make([]time.Time, 400)
	for i := range events {
		events[i] = start.Add(time.Duration(rng.Int64N(int64(5*w/time.Millisecond))) * time.Millisecond)
	}
	// 事件按时间写入。
	slices.SortFunc(events, time.Time.Compare)

	exact := func(now time.Time, span time.Duration) int64 {
		var n int64
		for _, e := range events {
			if !e.After(now) && e.After(now.Add(-span)) {
				n++
			}
		}
		return n
	}

	next := 0
	step := width / 3
	for now := start; now.Before(start.Add(7 * w)); now = now.Add(step) {
		for next < len(events) && !events[next].After(now) {
			apply1(t, c, events[next], Op{Spec: s, Key: "k", Incr: 1})
			next++
		}
		got := apply1(t, c, now, Op{Spec: s, Key: "k"})
		lo, hi := exact(now, w), exact(now, w+width)
		if got < lo || got > hi {
			t.Fatalf("at %v: got %d, want in [%d, %d]", now.Sub(start), got, lo, hi)
		}
		if n := rdb.HLen(t.Context(), key).Val(); n > b+2 {
			t.Fatalf("at %v: hash has %d fields, want <= %d", now.Sub(start), n, b+2)
		}
	}
	if next != len(events) {
		t.Fatalf("only %d of %d events were applied", next, len(events))
	}
	// 最后一个事件之后 W+w 之外，值一定回到 0。
	last := events[len(events)-1]
	if got := apply1(t, c, last.Add(w+width), Op{Spec: s, Key: "k"}); got != 0 {
		t.Fatalf("after the window got %d", got)
	}
}

func TestWindowCountCleansStaleFields(t *testing.T) {
	rdb, prefix := testredis.New(t)
	c := New(rdb, prefix)
	s := mustSpec(t, "clean", KindCount, 6*time.Second, 3)
	key := prefix + "clean:{k}"
	// 每个桶写一次，连续 20 个桶：每次桶切换都应当把出窗的字段删掉。清理时多留一个桶（给钟差留的），
	// 所以最多是 B+2 个字段。
	for i := range 20 {
		apply1(t, c, t0.Add(time.Duration(i)*2*time.Second), Op{Spec: s, Key: "k", Incr: 1})
		if n := rdb.HLen(t.Context(), key).Val(); n > int64(s.Buckets+2) {
			t.Fatalf("bucket %d: %d fields", i, n)
		}
	}
	if got := apply1(t, c, t0.Add(19*2*time.Second), Op{Spec: s, Key: "k"}); got != 4 {
		t.Fatalf("got %d, want 4 (B+1 buckets of one event each)", got)
	}
}

func TestWindowDistinct(t *testing.T) {
	rdb, prefix := testredis.New(t)
	c := New(rdb, prefix)
	const w = time.Minute
	s := mustSpec(t, "dev_users", KindDistinct, w, 6)
	width := w / 6
	op := func(m string) Op { return Op{Spec: s, Key: "d1", Member: m} }

	if got := apply1(t, c, t0, op("")); got != 0 {
		t.Fatalf("empty read = %d", got)
	}
	if keys := rdb.Keys(t.Context(), prefix+"*").Val(); len(keys) != 0 {
		t.Fatalf("read-only op created keys %v", keys)
	}

	// 同一个成员反复加入只算一次。
	for i := range 10 {
		if got := apply1(t, c, t0.Add(time.Duration(i)*time.Second), op("alice")); got != 1 {
			t.Fatalf("repeat %d: got %d", i, got)
		}
	}
	cur := t0.UnixMilli() / width.Milliseconds()
	ttl := rdb.PTTL(t.Context(), prefix+"dev_users:{d1}:"+strconv.FormatInt(cur, 10)).Val()
	if ttl <= 70*time.Second || ttl > 80*time.Second {
		t.Fatalf("ttl = %v, want in (70s, 80s]", ttl)
	}

	// 不同的桶里各加不同的成员，读到的是并集。HLL 是近似值：基数很小时 Redis 的实现实际上是精确的，
	// 但这里不依赖它，按标准误差放宽到 5% + 1。
	const n = 60
	for i := range n {
		now := t0.Add(time.Duration(i) * time.Second) // 跨 6 个桶
		apply1(t, c, now, op("u"+strconv.Itoa(i)))
	}
	got := apply1(t, c, t0.Add(59*time.Second), op(""))
	want := float64(n + 1) // 再加上 alice
	if math.Abs(float64(got)-want) > want*0.05+1 {
		t.Fatalf("union = %d, want about %v", got, want)
	}

	// 窗口滑过之后旧桶不再计入：u0..u59 和 alice 都在 [t0, t0+60s) 里写入，W+w 之后全部出窗。
	if got := apply1(t, c, t0.Add(59*time.Second+w+width), op("")); got != 0 {
		t.Fatalf("after the window got %d", got)
	}
	// 只读一个桶的边界：最后一个事件后 W 之内仍然计入。
	if got := apply1(t, c, t0.Add(59*time.Second+w-time.Millisecond), op("")); got == 0 {
		t.Fatal("events within W must still count")
	}
}

// countingHook 数 pipeline 的执行次数，也就是往返次数。
type countingHook struct{ n *atomic.Int64 }

func (countingHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h countingHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.n.Add(1)
		return next(ctx, cmd)
	}
}

func (h countingHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.n.Add(1)
		return next(ctx, cmds)
	}
}

func mixedOps(t testing.TB, member string) []Op {
	t.Helper()
	c1 := mustSpec(t, "user_orders_1m", KindCount, time.Minute, 6)
	c2 := mustSpec(t, "user_orders_1h", KindCount, time.Hour, 60)
	c3 := mustSpec(t, "ip_claims_10m", KindCount, 10*time.Minute, 10)
	d1 := mustSpec(t, "device_users_1h", KindDistinct, time.Hour, 12)
	d2 := mustSpec(t, "ip_users_10m", KindDistinct, 10*time.Minute, 10)
	return []Op{
		{Spec: c1, Key: "u1", Incr: 1},
		{Spec: c2, Key: "u1", Incr: 1},
		{Spec: c3, Key: "1.2.3.4", Incr: 3},
		{Spec: c1, Key: "u2"},
		{Spec: d1, Key: "dev9", Member: member},
		{Spec: d2, Key: "1.2.3.4", Member: member},
		{Spec: c1, Key: "u1", Incr: 1}, // 同一批里同一个计数器碰两次：按顺序执行
		{Spec: d1, Key: "dev9"},
		{Spec: c3, Key: "5.6.7.8"},
		{Spec: d2, Key: "1.2.3.4", Member: "other"},
	}
}

func TestWindowApplyBatchMatchesSequential(t *testing.T) {
	rdb, prefix := testredis.New(t)
	var trips atomic.Int64
	rdb.AddHook(countingHook{&trips})
	batch := New(rdb, prefix+"b:")
	single := New(rdb, prefix+"s:")

	for round := range 3 {
		now := t0.Add(time.Duration(round) * 7 * time.Second)
		ops := mixedOps(t, "m"+strconv.Itoa(round))
		want := make([]int64, len(ops))
		for i, op := range ops {
			want[i] = apply1(t, single, now, op)
		}
		trips.Store(0)
		got := make([]int64, len(ops))
		if err := batch.Apply(t.Context(), now, ops, got); err != nil {
			t.Fatalf("Apply: %v", err)
		}
		if n := trips.Load(); n != 1 {
			t.Fatalf("round %d: %d round trips, want 1", round, n)
		}
		for i := range ops {
			if got[i] != want[i] {
				t.Errorf("round %d op %d (%s): batch %d, sequential %d", round, i, ops[i].Spec.Name, got[i], want[i])
			}
		}
	}
}

func TestWindowReloadsFlushedScripts(t *testing.T) {
	rdb, prefix := testredis.New(t)
	c := New(rdb, prefix)
	ops := mixedOps(t, "m")
	out := make([]int64, len(ops))
	if err := c.Apply(t.Context(), t0, ops, out); err != nil {
		t.Fatal(err)
	}
	first := out[0]
	if err := rdb.ScriptFlush(t.Context()).Err(); err != nil {
		t.Fatal(err)
	}
	var trips atomic.Int64
	rdb.AddHook(countingHook{&trips})
	if err := c.Apply(t.Context(), t0, ops, out); err != nil {
		t.Fatalf("Apply after SCRIPT FLUSH: %v", err)
	}
	// NOSCRIPT 的命令没有执行，重发后每个计数器只加一次。
	if out[0] != first+2 {
		t.Fatalf("count after reload = %d, want %d", out[0], first+2)
	}
	if n := trips.Load(); n != 2 {
		t.Fatalf("%d round trips after flush, want 2", n)
	}
	trips.Store(0)
	if err := c.Apply(t.Context(), t0, ops, out); err != nil {
		t.Fatal(err)
	}
	if n := trips.Load(); n != 1 {
		t.Fatalf("%d round trips once reloaded, want 1", n)
	}
}

func TestWindowConcurrentIncrements(t *testing.T) {
	rdb, prefix := testredis.New(t)
	c := New(rdb, prefix)
	s := mustSpec(t, "conc", KindCount, time.Minute, 6)
	var wg sync.WaitGroup
	errs := make(chan error, 50)
	for range 50 {
		wg.Go(func() {
			var out [1]int64
			for range 100 {
				if err := c.Apply(t.Context(), t0, []Op{{Spec: s, Key: "k", Incr: 1}}, out[:]); err != nil {
					errs <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := apply1(t, c, t0, Op{Spec: s, Key: "k"}); got != 5000 {
		t.Fatalf("got %d, want 5000", got)
	}
}

func TestWindowErrors(t *testing.T) {
	rdb, prefix := testredis.New(t)
	c := New(rdb, prefix)
	s := mustSpec(t, "err", KindCount, time.Minute, 6)
	ops := []Op{{Spec: s, Key: "k", Incr: 1}}
	out := make([]int64, 1)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.Apply(ctx, t0, ops, out); err == nil {
		t.Fatal("cancelled ctx: want error")
	}

	if err := rdb.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(t.Context(), t0, ops, out); err == nil {
		t.Fatal("closed client: want error")
	}
}

// BenchmarkWindowApply 是风控一次决策碰 8 个计数器的代价（对着本机 Redis，含一次往返）。
func BenchmarkWindowApply(b *testing.B) {
	rdb, prefix := testredis.New(b)
	c := New(rdb, prefix)
	ops := mixedOps(b, "m")[:8]
	out := make([]int64, len(ops))
	ctx := b.Context()
	now := t0
	b.ReportAllocs()
	for b.Loop() {
		now = now.Add(time.Millisecond)
		if err := c.Apply(ctx, now, ops, out); err != nil {
			b.Fatal(err)
		}
	}
}

// TestWindowOpAtWritesOldBucket 是事件喂的计数的用法：处理的时候（now）已经比事件发生的时间晚了几分钟，
// 事件按它发生的时间记进旧桶。读的时候按读的那一刻算窗口：旧桶还在窗口里就数得到，出了窗口就数不到。
func TestWindowOpAtWritesOldBucket(t *testing.T) {
	rdb, prefix := testredis.New(t)
	c := New(rdb, prefix)
	const w = 10 * time.Minute
	d := mustSpec(t, "closed_10m", KindDistinct, w, 10)
	n := mustSpec(t, "count_10m", KindCount, w, 10)
	width := w / 10
	happened := t0
	now := t0.Add(7 * time.Minute) // 消费者落后 7 分钟

	ops := []Op{
		{Spec: d, Key: "u1", Member: "o1", At: happened},
		{Spec: n, Key: "u1", Incr: 1, At: happened},
	}
	out := make([]int64, len(ops))
	if err := c.Apply(t.Context(), now, ops, out); err != nil {
		t.Fatal(err)
	}
	if out[0] != 1 || out[1] != 1 {
		t.Fatalf("write returned %v, want [1 1]", out)
	}

	// 写进的是事件发生时的那个桶，不是 now 的桶。
	bucket := happened.UnixMilli() / width.Milliseconds()
	key := prefix + "closed_10m:{u1}:" + strconv.FormatInt(bucket, 10)
	if rdb.Exists(t.Context(), key).Val() != 1 {
		t.Fatalf("key %s for the event's bucket was not written", key)
	}
	// 过期时间仍然从 now 起算 W + 2w：旧桶在窗口里的时候键一定还在。
	if ttl := rdb.PTTL(t.Context(), key).Val(); ttl <= w+width || ttl > w+2*width {
		t.Fatalf("ttl = %v, want in (%v, %v]", ttl, w+width, w+2*width)
	}

	read := func(at time.Time) [2]int64 {
		t.Helper()
		var out [2]int64
		if err := c.Apply(t.Context(), at, []Op{{Spec: d, Key: "u1"}, {Spec: n, Key: "u1"}}, out[:]); err != nil {
			t.Fatal(err)
		}
		return out
	}
	// 事件之后 W 之内的任何时刻都数得到（包括 now）。
	for _, at := range []time.Time{happened, now, happened.Add(w - time.Millisecond)} {
		if got := read(at); got != [2]int64{1, 1} {
			t.Fatalf("read at %v: %v, want [1 1]", at.Sub(happened), got)
		}
	}
	// W + w 之后出了窗口。
	if got := read(happened.Add(w + width)); got != [2]int64{0, 0} {
		t.Fatalf("read after the window: %v, want [0 0]", got)
	}
}

// TestWindowOpAtMixedBatch：一批里各带各的时间，结果和“每个操作按它的时间单独执行”一样，仍然是一次往返。
func TestWindowOpAtMixedBatch(t *testing.T) {
	rdb, prefix := testredis.New(t)
	var trips atomic.Int64
	rdb.AddHook(countingHook{&trips})
	batch := New(rdb, prefix+"b:")
	single := New(rdb, prefix+"s:")
	now := t0.Add(time.Hour)

	ops := mixedOps(t, "m")
	for i := range ops {
		if i%3 != 0 { // 留几个零值，用 now
			ops[i].At = now.Add(-time.Duration(i) * 37 * time.Second)
		}
	}
	want := make([]int64, len(ops))
	for i, op := range ops {
		at := op.At
		if at.IsZero() {
			at = now
		}
		op.At = time.Time{}
		want[i] = apply1(t, single, at, op)
	}
	trips.Store(0)
	got := make([]int64, len(ops))
	if err := batch.Apply(t.Context(), now, ops, got); err != nil {
		t.Fatal(err)
	}
	if n := trips.Load(); n != 1 {
		t.Fatalf("%d round trips, want 1", n)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("batch %v, sequential %v", got, want)
	}
}

// TestWindowOpAtFuture：At 比 now 晚（钟差）时，过期时间把多出来的那段加上。
func TestWindowOpAtFuture(t *testing.T) {
	rdb, prefix := testredis.New(t)
	c := New(rdb, prefix)
	const w = time.Minute
	s := mustSpec(t, "future", KindCount, w, 6)
	width := w / 6
	ahead := 30 * time.Second
	apply1(t, c, t0, Op{Spec: s, Key: "k", Incr: 1, At: t0.Add(ahead)})
	ttl := rdb.PTTL(t.Context(), prefix+"future:{k}").Val()
	if ttl <= w+width+ahead || ttl > w+2*width+ahead {
		t.Fatalf("ttl = %v, want in (%v, %v]", ttl, w+width+ahead, w+2*width+ahead)
	}
}

func TestWindowOpAtBeforeEpoch(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	c := New(rdb, "p:")
	s := mustSpec(t, "a", KindCount, time.Minute, 6)
	err := c.Apply(t.Context(), t0, []Op{{Spec: s, Key: "k", Incr: 1, At: time.Unix(-1, 0)}}, make([]int64, 1))
	if err == nil {
		t.Fatal("want an error for a time before the epoch")
	}
}
