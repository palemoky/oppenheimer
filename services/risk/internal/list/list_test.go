package list

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/pkg/bloom"
	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/risk"
)

// clock 是测试里可以拨的进程时钟（只影响确认缓存的过期和 SyncAge）。
type clock struct{ ns atomic.Int64 }

func newClock() *clock {
	c := &clock{}
	c.ns.Store(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	return c
}

func (c *clock) Now() time.Time            { return time.Unix(0, c.ns.Load()).UTC() }
func (c *clock) Advance(d time.Duration)   { c.ns.Add(int64(d)) }
func newDB(t testing.TB) *sql.DB           { return testdb.New(t, risk.Migrations, risk.MigrationsDir) }
func key(d Dim, v string) []Key            { return []Key{{Dim: d, Value: v}} }
func entry(d Dim, v string, ty Type) Entry { return Entry{Dim: d, Value: v, Type: ty, Reason: "test"} }

// newTestLists 建一个连着全新库的 Lists，进程时钟换成可以拨的。
func newTestLists(t testing.TB, db *sql.DB, cfg Config) (*Lists, *clock) {
	t.Helper()
	cfg.DB = db
	l, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c := newClock()
	l.now = c.Now
	l.created = c.Now()
	return l, c
}

func mustPut(t testing.TB, db *sql.DB, e Entry) {
	t.Helper()
	if err := Put(t.Context(), db, e); err != nil {
		t.Fatalf("put %v: %v", e, err)
	}
}

func mustLoad(t testing.TB, l *Lists) {
	t.Helper()
	if err := l.Load(t.Context()); err != nil {
		t.Fatalf("load: %v", err)
	}
}

// poll 直接跑一次增量同步，不等后台循环。
func poll(t testing.TB, l *Lists) {
	t.Helper()
	l.syncMu.Lock()
	defer l.syncMu.Unlock()
	if err := l.pollLocked(t.Context()); err != nil {
		t.Fatalf("poll: %v", err)
	}
}

func check(t testing.TB, l *Lists, now time.Time, keys []Key) Result {
	t.Helper()
	res, err := l.Check(t.Context(), now, keys)
	if err != nil {
		t.Fatalf("check %v: %v", keys, err)
	}
	return res
}

// inFilter 报告 (d, v) 在不在当前快照的 ty 过滤器里。
func inFilter(l *Lists, d Dim, v string, ty Type) bool {
	var buf [2 + MaxValueLen]byte
	return l.snap.Load().filter(ty).Test(encodeKey(&buf, d, v))
}

func TestListDimTypeNames(t *testing.T) {
	for d := DimUser; d <= DimAddress; d++ {
		if got, err := ParseDim(d.String()); err != nil || got != d {
			t.Errorf("ParseDim(%q) = %v, %v", d.String(), got, err)
		}
	}
	for ty := Black; ty <= Grey; ty++ {
		if got, err := ParseType(ty.String()); err != nil || got != ty {
			t.Errorf("ParseType(%q) = %v, %v", ty.String(), got, err)
		}
	}
	if _, err := ParseDim("phone"); err == nil {
		t.Error("ParseDim(phone): want error")
	}
	if _, err := ParseType("red"); err == nil {
		t.Error("ParseType(red): want error")
	}
}

func TestListPutValidation(t *testing.T) {
	db := newDB(t)
	long := string(make([]byte, MaxValueLen+1))
	for name, e := range map[string]Entry{
		"empty value": entry(DimUser, "", Black),
		"long value":  {Dim: DimUser, Value: long, Type: Black},
		"bad dim":     entry(0, "x", Black),
		"bad type":    entry(DimUser, "x", 4),
	} {
		if err := Put(t.Context(), db, e); !errors.Is(err, ErrInvalidEntry) {
			t.Errorf("%s: err = %v, want ErrInvalidEntry", name, err)
		}
	}
	// 正好 128 字节可以。
	mustPut(t, db, entry(DimDevice, fmt.Sprintf("%0128d", 7), Black))
	if found, err := Remove(t.Context(), db, DimUser, "nobody"); err != nil || found {
		t.Fatalf("remove missing: found=%v err=%v", found, err)
	}
}

func TestListLoadAndCheck(t *testing.T) {
	db := newDB(t)
	l, _ := newTestLists(t, db, Config{})
	now := time.Now()

	if _, err := l.Check(t.Context(), now, key(DimUser, "u")); !errors.Is(err, ErrNotReady) {
		t.Fatalf("before load: err = %v, want ErrNotReady", err)
	}

	// 每个维度、每种名单各一条。
	for d := DimUser; d <= DimAddress; d++ {
		for ty := Black; ty <= Grey; ty++ {
			mustPut(t, db, entry(d, d.String()+"-"+ty.String(), ty))
		}
	}
	mustLoad(t, l)

	for d := DimUser; d <= DimAddress; d++ {
		for ty := Black; ty <= Grey; ty++ {
			res := check(t, l, now, key(d, d.String()+"-"+ty.String()))
			want := Result{}
			want.mark(ty, d)
			if res != want {
				t.Errorf("%v %v: got %+v, want %+v", d, ty, res, want)
			}
		}
	}
	// 同一个值在别的维度上不算。
	if res := check(t, l, now, key(DimDevice, "user-black")); res.Black {
		t.Errorf("value under another dim counted: %+v", res)
	}
	// 几个键一起：黑名单命中的维度是第一个命中的键。
	res := check(t, l, now, []Key{{DimUser, "nobody"}, {DimIP, "ip-black"}, {DimAddress, "address-black"}, {DimDevice, "device-grey"}})
	if !res.Black || res.BlackDim != DimIP || !res.Grey || res.White || res.Unconfirmed {
		t.Errorf("multi-key: %+v", res)
	}

	// 不在名单上的键：不查库，不分配。
	unknown := []Key{{DimUser, "10001"}, {DimDevice, "dev-x"}, {DimIP, "10.0.0.1"}, {DimAddress, "addr-x"}}
	before := l.queries.Load()
	if res := check(t, l, now, unknown); res != (Result{}) {
		t.Fatalf("unknown keys: %+v", res)
	}
	allocs := testing.AllocsPerRun(1000, func() {
		_, _ = l.Check(context.Background(), now, unknown)
	})
	if allocs != 0 {
		t.Errorf("all-negative Check allocates %v times", allocs)
	}
	if q := l.queries.Load() - before; q != 0 {
		t.Errorf("all-negative Check queried the database %d times", q)
	}
	// 全空的键：零值。
	if res := check(t, l, now, []Key{{DimUser, ""}, {DimIP, ""}}); res != (Result{}) {
		t.Errorf("empty keys: %+v", res)
	}
	if _, err := l.Check(t.Context(), now, key(9, "x")); !errors.Is(err, ErrInvalidKey) {
		t.Errorf("bad dim: err = %v", err)
	}
}

func TestListIncremental(t *testing.T) {
	db := newDB(t)
	l, _ := newTestLists(t, db, Config{})
	now := time.Now()
	mustLoad(t, l)

	// 加：下一次增量之后可见。
	mustPut(t, db, entry(DimUser, "u1", Black))
	if res := check(t, l, now, key(DimUser, "u1")); res.Black {
		t.Fatalf("visible before poll (filter should not have it yet): %+v", res)
	}
	poll(t, l)
	if res := check(t, l, now, key(DimUser, "u1")); !res.Black || res.BlackDim != DimUser {
		t.Fatalf("after poll: %+v", res)
	}

	// 移除：位还在，但下一次增量之后不算（确认缓存被增量失效了，不用等 TTL）。
	if found, err := Remove(t.Context(), db, DimUser, "u1"); err != nil || !found {
		t.Fatalf("remove: found=%v err=%v", found, err)
	}
	poll(t, l)
	if !inFilter(l, DimUser, "u1", Black) {
		t.Fatal("bit should still be set until the next rebuild")
	}
	if res := check(t, l, now, key(DimUser, "u1")); res.Black {
		t.Fatalf("removed entry still listed: %+v", res)
	}

	// 换类型：黑 → 白。
	mustPut(t, db, entry(DimDevice, "d1", Black))
	poll(t, l)
	if res := check(t, l, now, key(DimDevice, "d1")); !res.Black {
		t.Fatalf("d1 black: %+v", res)
	}
	mustPut(t, db, entry(DimDevice, "d1", White))
	poll(t, l)
	if res := check(t, l, now, key(DimDevice, "d1")); res.Black || !res.White {
		t.Fatalf("d1 black→white: %+v", res)
	}
	// 移除之后再加回来。
	mustPut(t, db, entry(DimUser, "u1", Grey))
	poll(t, l)
	if res := check(t, l, now, key(DimUser, "u1")); !res.Grey || res.Black {
		t.Fatalf("u1 re-added as grey: %+v", res)
	}
}

func TestListExpiry(t *testing.T) {
	db := newDB(t)
	l, _ := newTestLists(t, db, Config{})
	now := time.Now()
	mustPut(t, db, Entry{Dim: DimUser, Value: "later", Type: Black, ExpireAt: now.Add(time.Hour)})
	mustPut(t, db, Entry{Dim: DimUser, Value: "gone", Type: Black, ExpireAt: now.Add(-time.Hour)})
	mustLoad(t, l)

	if res := check(t, l, now, key(DimUser, "later")); !res.Black {
		t.Fatalf("not yet expired: %+v", res)
	}
	// 同一份缓存，换一个更晚的“现在”：过期按传进来的时刻算。
	if res := check(t, l, now.Add(2*time.Hour), key(DimUser, "later")); res.Black {
		t.Fatalf("expired relative to now: %+v", res)
	}
	// 加载时已经过期的不进过滤器。
	if inFilter(l, DimUser, "gone", Black) {
		t.Error("expired entry was loaded into the filter")
	}
	if res := check(t, l, now, key(DimUser, "gone")); res.Black {
		t.Fatalf("expired entry listed: %+v", res)
	}
	// 增量加进来一条已经过期的：位会置上，确认按过期处理。
	mustPut(t, db, Entry{Dim: DimIP, Value: "1.1.1.1", Type: Black, ExpireAt: now.Add(-time.Minute)})
	poll(t, l)
	if res := check(t, l, now, key(DimIP, "1.1.1.1")); res.Black {
		t.Fatalf("expired incremental entry listed: %+v", res)
	}
}

// lateCommit 模拟晚提交：事务 A 先写 R 不提交；之后另一条 S 写入并提交、一次增量读到 S 推进游标；再提交 A。
// 返回第二次增量之后 R 是否可见。
func lateCommit(t *testing.T, overlap time.Duration) bool {
	db := newDB(t)
	l, _ := newTestLists(t, db, Config{})
	l.overlap = overlap // 0 在 Config 里表示默认值，这里直接改
	now := time.Now()
	mustLoad(t, l)

	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(t.Context(),
		`INSERT INTO list_entry (dim, value, list_type, status) VALUES (?, 'R', ?, 1)`, DimUser, Black); err != nil {
		t.Fatal(err)
	}
	// 让 S 的 updated_at 严格晚于 R 的（DATETIME(3) 是毫秒）。
	time.Sleep(20 * time.Millisecond)
	mustPut(t, db, entry(DimUser, "S", Black))
	poll(t, l)
	if res := check(t, l, now, key(DimUser, "S")); !res.Black {
		t.Fatalf("S not visible: %+v", res)
	}
	if res := check(t, l, now, key(DimUser, "R")); res.Black {
		t.Fatalf("uncommitted R visible: %+v", res)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	poll(t, l)
	return check(t, l, now, key(DimUser, "R")).Black
}

func TestListOverlapCatchesLateCommit(t *testing.T) {
	if !lateCommit(t, DefaultOverlap) {
		t.Fatal("late-committed row missed with overlap")
	}
}

// 没有重叠时同样的顺序一定漏掉 R：第一次增量后游标是 S 的 updated_at，R 的 updated_at 比它早 20 毫秒，
// 之后的增量只读 updated_at >= 游标的行。这个结果是确定的，不靠运气。
func TestListNoOverlapMissesLateCommit(t *testing.T) {
	if lateCommit(t, 0) {
		t.Fatal("expected the late-committed row to be missed without overlap")
	}
}

func TestListConfirmCache(t *testing.T) {
	db := newDB(t)
	l, clk := newTestLists(t, db, Config{ConfirmTTL: 10 * time.Second})
	now := time.Now()
	mustPut(t, db, entry(DimUser, "bad", Black))
	mustLoad(t, l)

	q0 := l.queries.Load()
	for range 5 {
		if res := check(t, l, now, key(DimUser, "bad")); !res.Black {
			t.Fatalf("bad: %+v", res)
		}
	}
	if q := l.queries.Load() - q0; q != 1 {
		t.Fatalf("listed key: %d queries within TTL, want 1", q)
	}
	clk.Advance(11 * time.Second)
	check(t, l, now, key(DimUser, "bad"))
	if q := l.queries.Load() - q0; q != 2 {
		t.Fatalf("after TTL: %d queries, want 2", q)
	}

	// 误判：键不在库里，但在过滤器里。确认成“不在”，并且缓存住。
	var buf [2 + MaxValueLen]byte
	l.snap.Load().filter(Black).Add(encodeKey(&buf, DimDevice, "ghost"))
	q1 := l.queries.Load()
	for range 3 {
		if res := check(t, l, now, key(DimDevice, "ghost")); res.Black || res.Unconfirmed {
			t.Fatalf("false positive counted: %+v", res)
		}
	}
	if q := l.queries.Load() - q1; q != 1 {
		t.Fatalf("false positive: %d queries, want 1", q)
	}
}

func TestListConfirmCacheBounded(t *testing.T) {
	c := newConfirmCache(3)
	until := time.Now().Add(time.Hour)
	c.mu.Lock()
	for i := range 10 {
		c.putLocked(cacheKey{DimUser, strconv.Itoa(i)}, entryState{typ: Black}, until)
	}
	c.mu.Unlock()
	if n := c.len(); n != 3 {
		t.Fatalf("cache holds %d entries, want 3", n)
	}
}

func TestListUnconfirmedWhenDBDown(t *testing.T) {
	db := newDB(t)
	l, _ := newTestLists(t, db, Config{})
	now := time.Now()
	mustPut(t, db, entry(DimUser, "b", Black))
	mustPut(t, db, entry(DimUser, "w", White))
	mustPut(t, db, entry(DimUser, "g", Grey))
	mustPut(t, db, entry(DimIP, "10.9.8.7", Black))
	mustPut(t, db, entry(DimDevice, "bd", Black))
	mustLoad(t, l)
	_ = db.Close()

	if res := check(t, l, now, key(DimUser, "b")); !res.Black || res.BlackDim != DimUser || !res.Unconfirmed {
		t.Errorf("black positive, db down: %+v", res)
	}
	// IP 是例外：确认不了时黑名单阳性也按不在算（一个 IP 后面可能是很多人）。同一次检查里别的维度照旧。
	if res := check(t, l, now, key(DimIP, "10.9.8.7")); res.Black || !res.Unconfirmed {
		t.Errorf("black ip with the db down: %+v, want not listed and unconfirmed", res)
	}
	if res := check(t, l, now, append(key(DimIP, "10.9.8.7"), key(DimDevice, "bd")...)); !res.Black || res.BlackDim != DimDevice || !res.Unconfirmed {
		t.Errorf("black ip and black device with the db down: %+v, want black by device", res)
	}
	if res := check(t, l, now, key(DimUser, "w")); res.White || !res.Unconfirmed {
		t.Errorf("white positive, db down: %+v", res)
	}
	if res := check(t, l, now, key(DimUser, "g")); res.Grey || !res.Unconfirmed {
		t.Errorf("grey positive, db down: %+v", res)
	}
	// 不在过滤器里的键照常答，不受影响。
	if res := check(t, l, now, key(DimUser, "x")); res != (Result{}) {
		t.Errorf("negative key, db down: %+v", res)
	}
}

func TestListBreakerStopsWaiting(t *testing.T) {
	db := newDB(t)
	const timeout = 50 * time.Millisecond
	l, _ := newTestLists(t, db, Config{ConfirmTimeout: timeout})
	now := time.Now()
	mustPut(t, db, entry(DimUser, "b", Black))
	mustLoad(t, l)

	// 库挂住：查询一直等到时限。
	var calls atomic.Int64
	l.lookup = func(ctx context.Context, _ cacheKey) (entryState, error) {
		calls.Add(1)
		<-ctx.Done()
		return entryState{}, ctx.Err()
	}
	// 熔断器要连续失败够次数、并且持续够久（MinFailureSpan，半个冷却期）才打开：一直失败到它打开为止。
	deadline := time.Now().Add(5 * time.Second)
	rounds := 0
	for l.breaker.State() != breaker.Open {
		if time.Now().After(deadline) {
			t.Fatalf("breaker still %v after %d failed confirms", l.breaker.State(), rounds)
		}
		start := time.Now()
		res := check(t, l, now, key(DimUser, "b"))
		if !res.Black || !res.Unconfirmed {
			t.Fatalf("round %d: %+v", rounds, res)
		}
		if d := time.Since(start); d < timeout {
			t.Fatalf("round %d returned after %v, before the confirm timeout", rounds, d)
		}
		rounds++
	}
	if rounds < breaker.DefaultFailures {
		t.Fatalf("breaker opened after %d failures, want at least %d", rounds, breaker.DefaultFailures)
	}
	opened := calls.Load()
	start := time.Now()
	for range 100 {
		if res := check(t, l, now, key(DimUser, "b")); !res.Black || !res.Unconfirmed {
			t.Fatalf("breaker open: %+v", res)
		}
	}
	if d := time.Since(start); d > timeout {
		t.Fatalf("100 checks with the breaker open took %v; they should not wait", d)
	}
	if n := calls.Load(); n != opened {
		t.Fatalf("lookup called %d more times with the breaker open", n-opened)
	}
}

func TestListRebuild(t *testing.T) {
	db := newDB(t)
	l, _ := newTestLists(t, db, Config{})
	now := time.Now()
	mustPut(t, db, entry(DimUser, "u", Black))
	mustLoad(t, l)
	if _, err := Remove(t.Context(), db, DimUser, "u"); err != nil {
		t.Fatal(err)
	}
	poll(t, l)
	q0 := l.queries.Load()
	if res := check(t, l, now, key(DimUser, "u")); res.Black {
		t.Fatalf("removed: %+v", res)
	}
	if q := l.queries.Load() - q0; q != 1 {
		t.Fatalf("stale bit: %d queries, want 1", q)
	}

	// 重建期间（扫描完、换快照之前）新加一条：这次重建扫不到它，下一次增量补上。
	l.afterScan = func() { mustPut(t, db, entry(DimIP, "9.9.9.9", Black)) }
	mustLoad(t, l)
	l.afterScan = nil
	q1 := l.queries.Load()
	if inFilter(l, DimUser, "u", Black) {
		t.Fatal("removed key still in the rebuilt filter")
	}
	if res := check(t, l, now, key(DimUser, "u")); res.Black {
		t.Fatalf("removed after rebuild: %+v", res)
	}
	if q := l.queries.Load() - q1; q != 0 {
		t.Fatalf("removed key after rebuild: %d queries, want 0", q)
	}
	if inFilter(l, DimIP, "9.9.9.9", Black) {
		t.Fatal("entry added after the scan should not be in this rebuild")
	}
	poll(t, l)
	if res := check(t, l, now, key(DimIP, "9.9.9.9")); !res.Black {
		t.Fatalf("entry added during rebuild lost: %+v", res)
	}
}

func TestListComponentLoads(t *testing.T) {
	db := newDB(t)
	l, clk := newTestLists(t, db, Config{PollInterval: 10 * time.Millisecond})
	mustPut(t, db, entry(DimUser, "u", Black))
	if l.SyncAge() != 0 {
		t.Fatalf("SyncAge before any sync = %v, want 0 on a frozen clock", l.SyncAge())
	}
	clk.Advance(time.Minute)
	if got := l.SyncAge(); got != time.Minute {
		t.Fatalf("SyncAge = %v, want 1m since New", got)
	}
	c := l.Component()
	errc := make(chan error, 1)
	go func() { errc <- c.Start(t.Context()) }()
	deadline := time.Now().Add(5 * time.Second)
	for l.snap.Load() == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if err := c.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if res := check(t, l, time.Now(), key(DimUser, "u")); !res.Black {
		t.Fatalf("component did not load: %+v", res)
	}
	if got := l.SyncAge(); got != 0 {
		t.Fatalf("SyncAge right after a sync = %v", got)
	}
}

func TestListConcurrent(t *testing.T) {
	db := newDB(t)
	// 带 -race、同时在写库和重建时，确认查询可能超过默认的 15 毫秒、把熔断器打开；这里要验证的是并发正确性，时限放宽。
	l, _ := newTestLists(t, db, Config{ConfirmTimeout: 5 * time.Second})
	now := time.Now()
	for i := range 50 {
		mustPut(t, db, entry(DimUser, "u"+strconv.Itoa(i), Type(i%3+1)))
	}
	mustLoad(t, l)

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				keys := []Key{
					{DimUser, "u" + strconv.Itoa((g+i)%60)},
					{DimDevice, "d" + strconv.Itoa(i)},
				}
				if _, err := l.Check(ctx, now, keys); err != nil {
					t.Errorf("check: %v", err)
					return
				}
			}
		})
	}
	// 写名单、增量、重建同时进行。
	wg.Go(func() {
		for i := 0; ctx.Err() == nil; i++ {
			e := entry(DimUser, "u"+strconv.Itoa(i%60), Type(i%3+1))
			if err := Put(ctx, db, e); err != nil && ctx.Err() == nil {
				t.Errorf("put: %v", err)
			}
			if i%7 == 0 {
				_, _ = Remove(ctx, db, DimUser, e.Value)
			}
		}
	})
	wg.Go(func() {
		for i := 0; ctx.Err() == nil; i++ {
			l.syncMu.Lock()
			var err error
			if i%5 == 4 {
				err = l.rebuildLocked(ctx)
			} else {
				err = l.pollLocked(ctx)
			}
			l.syncMu.Unlock()
			if err != nil && ctx.Err() == nil {
				t.Errorf("sync: %v", err)
			}
		}
	})
	wg.Wait()

	// 停下之后再同步一次，结果和库一致。
	poll(t, l)
	for i := range 60 {
		v := "u" + strconv.Itoa(i)
		var ty, status int
		err := db.QueryRowContext(t.Context(), `SELECT list_type, status FROM list_entry WHERE dim = 1 AND value = ?`, v).Scan(&ty, &status)
		want := Result{}
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			t.Fatal(err)
		case status == statusActive:
			want.mark(Type(ty), DimUser)
		}
		if res := check(t, l, now, key(DimUser, v)); res != want {
			t.Errorf("%s: got %+v, want %+v", v, res, want)
		}
	}
}

// BenchmarkListCheckNegative 是绝大多数请求走的路径：4 个键都不在任何名单上。过滤器各装一百万个键，不碰库。
func BenchmarkListCheckNegative(b *testing.B) {
	l, err := newLists(Config{})
	if err != nil {
		b.Fatal(err)
	}
	const n = 1_000_000
	var snap snapshot
	var buf [2 + MaxValueLen]byte
	for ty := Black; ty <= Grey; ty++ {
		f, err := bloom.New(2*n, targetFPR)
		if err != nil {
			b.Fatal(err)
		}
		snap.filters[ty-1] = f
		for i := range n {
			f.Add(encodeKey(&buf, Dim(i%4+1), ty.String()+strconv.Itoa(i)))
		}
	}
	l.snap.Store(&snap)
	keys := []Key{{DimUser, "123456789"}, {DimDevice, "device-abcdef"}, {DimIP, "203.0.113.7"}, {DimAddress, "addr-42"}}
	ctx, now := context.Background(), time.Now()
	if res, err := l.Check(ctx, now, keys); err != nil || res != (Result{}) {
		b.Fatalf("keys should be negative: %+v %v", res, err)
	}
	b.ReportAllocs()
	for b.Loop() {
		_, _ = l.Check(ctx, now, keys)
	}
}
