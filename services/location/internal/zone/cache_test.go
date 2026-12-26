package zone_test

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/location"
	"github.com/palemoky/oppenheimer/services/location/internal/gen"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
	"github.com/palemoky/oppenheimer/services/location/internal/zone"
)

var center = geo.Point{Lat: 31.23, Lng: 121.47}

// squareZone 是以 c 为中心、边长 2×halfM 米的正方形范围。
func squareZone(storeID int64, c geo.Point, halfM float64) store.Zone {
	return store.Zone{StoreID: storeID, Vertices: []geo.Point{
		geo.Offset(c, -halfM, -halfM), geo.Offset(c, halfM, -halfM),
		geo.Offset(c, halfM, halfM), geo.Offset(c, -halfM, halfM),
	}}
}

func newCache(t *testing.T) (*sql.DB, *store.DB, *zone.Cache) {
	t.Helper()
	db := testdb.New(t, location.Migrations, location.MigrationsDir)
	st := store.New(db)
	return db, st, zone.NewCache(st, slog.New(slog.DiscardHandler))
}

func put(t *testing.T, st *store.DB, zones ...store.Zone) int64 {
	t.Helper()
	v, err := st.PutZones(t.Context(), zones)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func refresh(t *testing.T, c *zone.Cache) {
	t.Helper()
	if err := c.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestCheckBeforeAndAfterLoading(t *testing.T) {
	_, st, c := newCache(t)
	if _, _, found := c.Check(1, center); found {
		t.Fatal("empty cache found a zone")
	}
	if s := c.Stats(); s.Zones != 0 || s.Version != 0 || !s.RefreshedAt.IsZero() {
		t.Errorf("stats of an empty cache: %+v", s)
	}

	put(t, st, squareZone(1, center, 1000), squareZone(2, geo.Offset(center, 5000, 0), 1000))
	// 写进数据库还不算，要等下一次刷新。
	if _, _, found := c.Check(1, center); found {
		t.Fatal("zone visible before Refresh")
	}
	refresh(t, c)

	tests := []struct {
		name        string
		storeID     int64
		p           geo.Point
		deliverable bool
		version     int64
		found       bool
	}{
		{"inside store 1", 1, geo.Offset(center, 500, -500), true, 1, true},
		{"outside store 1", 1, geo.Offset(center, 1500, 0), false, 1, true},
		// 同一个点对另一家门店是另一个答案：范围是按门店查的。
		{"store 2 does not deliver to the center of store 1", 2, center, false, 2, true},
		{"inside store 2", 2, geo.Offset(center, 5200, 300), true, 2, true},
		{"unknown store", 3, center, false, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			deliverable, version, found := c.Check(tt.storeID, tt.p)
			if deliverable != tt.deliverable || version != tt.version || found != tt.found {
				t.Errorf("Check = (%v, %d, %v), want (%v, %d, %v)", deliverable, version, found, tt.deliverable, tt.version, tt.found)
			}
		})
	}
	if s := c.Stats(); s.Zones != 2 || s.Version != 2 || s.RefreshedAt.IsZero() || s.Rejected != 0 {
		t.Errorf("stats: %+v", s)
	}
}

func TestRefreshPicksUpChanges(t *testing.T) {
	_, st, c := newCache(t)
	put(t, st, squareZone(1, center, 1000), squareZone(2, center, 1000))
	refresh(t, c)

	far := geo.Offset(center, 1500, 0)
	if ok, _, _ := c.Check(1, far); ok {
		t.Fatal("1.5 km away is inside a 1 km square")
	}
	// 门店 1 把范围扩大到 2 公里。
	v := put(t, st, squareZone(1, center, 2000))
	refresh(t, c)
	if ok, version, _ := c.Check(1, far); !ok || version != v {
		t.Errorf("after widening: deliverable=%v version=%d, want true and %d", ok, version, v)
	}
	// 门店 2 没有改，还是原来的版本。
	if ok, version, _ := c.Check(2, far); ok || version != 2 {
		t.Errorf("store 2 changed: deliverable=%v version=%d", ok, version)
	}
	// 再缩回去：缩小之后范围外的点不能再接单。
	v = put(t, st, squareZone(1, center, 500))
	refresh(t, c)
	if ok, version, _ := c.Check(1, far); ok || version != v {
		t.Errorf("after shrinking: deliverable=%v version=%d, want false and %d", ok, version, v)
	}
	// 没有变更时刷新什么也不做。
	refresh(t, c)
	if s := c.Stats(); s.Zones != 2 || s.Version != v {
		t.Errorf("stats after an idle refresh: %+v", s)
	}
}

func TestInitialLoadSpansSeveralPages(t *testing.T) {
	// 多于一页（5000 行）：全量装载要翻页，而且水位要落在最后一行上。
	_, st, c := newCache(t)
	const n = 12_345
	zones := make([]store.Zone, n)
	for i := range zones {
		zones[i] = squareZone(int64(i+1), geo.Offset(center, float64(i%100)*50, float64(i/100)*50), 800)
	}
	last := put(t, st, zones...)
	refresh(t, c)
	if s := c.Stats(); s.Zones != n || s.Version != last {
		t.Fatalf("loaded %d zones up to version %d, want %d and %d", s.Zones, s.Version, n, last)
	}
	for _, id := range []int64{1, 5000, 5001, 10_000, 10_001, n} {
		i := id - 1
		p := geo.Offset(center, float64(i%100)*50, float64(i/100)*50)
		if ok, _, found := c.Check(id, p); !ok || !found {
			t.Errorf("store %d: deliverable=%v found=%v at its own center", id, ok, found)
		}
	}
}

func TestInvalidPolygonInTheDatabaseIsDropped(t *testing.T) {
	db, st, c := newCache(t)
	put(t, st, squareZone(1, center, 1000), squareZone(2, center, 1000))
	refresh(t, c)

	// 绕过校验直接改表：把门店 1 的范围改成“8”字形，序号照规矩取。
	testdb.MustExec(t, db, "UPDATE zone_version_seq SET version = version + 1 WHERE id = 1")
	testdb.MustExec(t, db, `UPDATE delivery_zones SET vertices = '[[31.0,121.0],[31.1,121.1],[31.1,121.0],[31.0,121.1]]',
		version = (SELECT version FROM zone_version_seq WHERE id = 1) WHERE store_id = 1`)
	v := put(t, st, squareZone(3, center, 1000))
	refresh(t, c)

	// 门店 1 的旧范围不能留着：数据库里已经没有它了。
	if _, _, found := c.Check(1, center); found {
		t.Error("store 1 still has a zone after its row became invalid")
	}
	// 坏的那一行不能挡住后面的变更。
	if ok, version, found := c.Check(3, center); !ok || !found || version != v {
		t.Errorf("store 3 after the bad row: deliverable=%v version=%d found=%v", ok, version, found)
	}
	if s := c.Stats(); s.Rejected != 1 || s.Zones != 2 || s.Version != v {
		t.Errorf("stats: %+v", s)
	}
	// 修好之后又回来了。
	put(t, st, squareZone(1, center, 1000))
	refresh(t, c)
	if ok, _, found := c.Check(1, center); !ok || !found {
		t.Error("store 1 did not come back after its zone was fixed")
	}
}

// flakySource 包着真正的来源，第 failAt 次调用返回错误。
type flakySource struct {
	zone.Source
	calls  atomic.Int64
	failAt int64
}

var errSource = errors.New("database is down")

func (f *flakySource) ZonesAfter(ctx context.Context, after int64, limit int) ([]store.ZoneRow, error) {
	if f.calls.Add(1) == f.failAt {
		return nil, errSource
	}
	return f.Source.ZonesAfter(ctx, after, limit)
}

func TestRefreshResumesAfterAFailureMidway(t *testing.T) {
	db := testdb.New(t, location.Migrations, location.MigrationsDir)
	st := store.New(db)
	const n = 7000
	zones := make([]store.Zone, n)
	for i := range zones {
		zones[i] = squareZone(int64(i+1), center, 800)
	}
	put(t, st, zones...)

	// 第二页失败：第一页的 5000 行留下，水位停在 5000。
	src := &flakySource{Source: st, failAt: 2}
	c := zone.NewCache(src, slog.New(slog.DiscardHandler))
	if err := c.Refresh(t.Context()); !errors.Is(err, errSource) {
		t.Fatalf("Refresh = %v, want the source's error", err)
	}
	s := c.Stats()
	if s.Zones != 5000 || s.Version != 5000 || !s.RefreshedAt.IsZero() {
		t.Fatalf("after a failed refresh: %+v, want the first page kept and no successful refresh recorded", s)
	}
	// 下一次从水位接着拉，不重头来。
	refresh(t, c)
	if s := c.Stats(); s.Zones != n || s.Version != n || s.RefreshedAt.IsZero() {
		t.Fatalf("after resuming: %+v", s)
	}
	if got := src.calls.Load(); got != 3 {
		t.Errorf("source was called %d times, want 3 (page 1, failed page 2, page 2 again)", got)
	}
}

// TestCheckIsConsistentWhileZonesChange 是配送范围判断的并发场景。
//
// 一家门店的范围在两个形状之间来回换：甲只盖住东边的点，乙只盖住西边的点。写入方不停地改并刷新，
// 多个读取方同时查这两个点。读到的（能不能送，版本）必须是一对：这个版本是哪个形状，答案就得是那个形状的答案。
// 读到新版本的号却配着旧形状的答案（或者反过来），就是读写之间没有保护好。
func TestCheckIsConsistentWhileZonesChange(t *testing.T) {
	_, st, c := newCache(t)
	east, west := geo.Offset(center, 3000, 0), geo.Offset(center, -3000, 0)
	shapes := [2]store.Zone{squareZone(1, east, 500), squareZone(1, west, 500)}

	// coversEast[版本] 记这个版本是哪个形状。写入方在刷新之前登记，所以读取方看到一个版本时它一定已经登记了。
	var coversEast sync.Map
	coversEast.Store(put(t, st, shapes[0]), true)
	refresh(t, c)

	stop := make(chan struct{})
	var readers sync.WaitGroup
	var checks atomic.Int64
	for range 4 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				for _, probe := range []struct {
					p      geo.Point
					isEast bool
				}{{east, true}, {west, false}} {
					deliverable, version, found := c.Check(1, probe.p)
					if !found {
						t.Error("zone disappeared during an update")
						return
					}
					shapeIsEast, ok := coversEast.Load(version)
					if !ok {
						t.Errorf("Check returned version %d that was never written", version)
						return
					}
					if want := shapeIsEast.(bool) == probe.isEast; deliverable != want {
						t.Errorf("version %d (east=%v), probe east=%v: deliverable=%v, want %v",
							version, shapeIsEast, probe.isEast, deliverable, want)
						return
					}
					checks.Add(1)
				}
			}
		})
	}

	const rounds = 200
	for i := 1; i <= rounds; i++ {
		v := put(t, st, shapes[i%2])
		coversEast.Store(v, i%2 == 0)
		refresh(t, c)
		if ok, version, _ := c.Check(1, east); version != v || ok != (i%2 == 0) {
			t.Fatalf("round %d: right after Refresh, Check = (%v, version %d), want (%v, %d)", i, ok, version, i%2 == 0, v)
		}
	}
	close(stop)
	readers.Wait()
	if checks.Load() < rounds {
		t.Errorf("readers made only %d checks during %d updates", checks.Load(), rounds)
	}
}

func TestVerticesReturnsACopy(t *testing.T) {
	_, st, c := newCache(t)
	z := squareZone(1, center, 1000)
	put(t, st, z)
	refresh(t, c)
	if got := c.Vertices(2); got != nil {
		t.Errorf("a store without a zone: %v, want nil", got)
	}
	got := c.Vertices(1)
	if !slices.Equal(got, z.Vertices) {
		t.Fatalf("vertices %v, want %v", got, z.Vertices)
	}
	// 调用方改了拿到的切片，缓存里的范围不受影响。
	clear(got)
	if ok, _, found := c.Check(1, center); !ok || !found || !slices.Equal(c.Vertices(1), z.Vertices) {
		t.Errorf("the cached zone changed with the returned slice: deliverable=%v found=%v vertices=%v", ok, found, c.Vertices(1))
	}
}

// 一边换范围一边取顶点（取到的还要改掉）：每次取到的是某一版完整的形状，不会是两版拼起来的。要带 -race 跑。
func TestVerticesWhileZonesRefresh(t *testing.T) {
	_, st, c := newCache(t)
	shapes := [2]store.Zone{squareZone(1, geo.Offset(center, 3000, 0), 500), squareZone(1, geo.Offset(center, -3000, 0), 500)}
	put(t, st, shapes[0])
	refresh(t, c)

	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				got := c.Vertices(1)
				if !slices.Equal(got, shapes[0].Vertices) && !slices.Equal(got, shapes[1].Vertices) {
					t.Errorf("vertices %v are neither of the two shapes", got)
					return
				}
				clear(got)
			}
		})
	}
	for i := range 100 {
		put(t, st, shapes[(i+1)%2])
		refresh(t, c)
	}
	close(stop)
	readers.Wait()
}

func TestConcurrentRefreshes(t *testing.T) {
	// 两个 Refresh 同时跑（定时的那个和手工触发的那个）：不能丢行，水位不能倒退。
	_, st, c := newCache(t)
	const writers, perWriter = 4, 50
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for i := range perWriter {
				if _, err := st.PutZones(t.Context(), []store.Zone{squareZone(int64(w*1000+i+1), center, 800)}); err != nil {
					t.Error(err)
					return
				}
				if err := c.Refresh(t.Context()); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	refresh(t, c)
	if s := c.Stats(); s.Zones != writers*perWriter || s.Version != writers*perWriter {
		t.Errorf("stats: %+v, want %d zones", s, writers*perWriter)
	}
}

func TestLoopRefreshesInTheBackground(t *testing.T) {
	_, st, c := newCache(t)
	loop, err := c.Loop(20 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- loop.Start(t.Context()) }()

	put(t, st, squareZone(1, center, 1000))
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, _, found := c.Check(1, center); found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background refresh did not pick up the zone")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := loop.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("Start returned %v", err)
	}
}

// memSource 把生成器造的配送范围直接当来源，不经过数据库。
type memSource struct{ rows []store.ZoneRow }

func (m *memSource) ZonesAfter(_ context.Context, after int64, limit int) ([]store.ZoneRow, error) {
	// 行是按版本从 1 开始连续排的。
	if after >= int64(len(m.rows)) {
		return nil, nil
	}
	return m.rows[after:min(int(after)+limit, len(m.rows))], nil
}

func generatedSource(t testing.TB, n int) (*memSource, []gen.Store) {
	t.Helper()
	cfg := gen.Default()
	cfg.Stores, cfg.Riders = n, 0
	g, err := gen.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	src := &memSource{}
	var stores []gen.Store
	for s := range g.Stores() {
		src.rows = append(src.rows, store.ZoneRow{StoreID: s.ID, Version: s.ID, Vertices: g.Zone(s).Vertices})
		stores = append(stores, s)
	}
	return src, stores
}

func TestMemoryOfAHundredThousandZones(t *testing.T) {
	// 设计文档 10a 第 5 节估的是“几十 MB，动工时量”。这里量出来，写在日志里；超过 100 MB 说明估错了一个数量级。
	// 先记下基线再造数据：数据源自己那份顶点在装载之后放掉，剩下的增量就是缓存占的。
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	src, _ := generatedSource(t, 100_000)
	c := zone.NewCache(src, slog.New(slog.DiscardHandler))
	start := time.Now()
	refresh(t, c)
	took := time.Since(start)
	src.rows = nil
	runtime.GC()
	runtime.ReadMemStats(&after)
	mb := float64(after.HeapAlloc-before.HeapAlloc) / (1 << 20)
	t.Logf("100000 zones: %.1f MB of heap, loaded in %s", mb, took)
	if mb > 100 {
		t.Errorf("cache takes %.1f MB, the design assumed tens of MB", mb)
	}
	if s := c.Stats(); s.Zones != 100_000 {
		t.Fatalf("loaded %d zones", s.Zones)
	}
	runtime.KeepAlive(c)
}

func BenchmarkCheck(b *testing.B) {
	src, stores := generatedSource(b, 100_000)
	c := zone.NewCache(src, slog.New(slog.DiscardHandler))
	if err := c.Refresh(b.Context()); err != nil {
		b.Fatal(err)
	}
	// 查询点离门店最多 6 公里，在范围里和不在范围里的大约各一半。
	points := make([]geo.Point, len(stores))
	for i, s := range stores {
		points[i] = geo.Offset(s.Pos, float64(i%120-60)*100, float64(i%97-48)*120)
	}
	b.Run("serial", func(b *testing.B) {
		i := 0
		for b.Loop() {
			c.Check(stores[i].ID, points[i])
			if i++; i == len(stores) {
				i = 0
			}
		}
	})
	// 所有的核同时读：读锁上有没有争用。
	b.Run("parallel", func(b *testing.B) {
		var next atomic.Int64
		b.RunParallel(func(pb *testing.PB) {
			i := int(next.Add(7919)) % len(stores)
			for pb.Next() {
				c.Check(stores[i].ID, points[i])
				if i++; i == len(stores) {
					i = 0
				}
			}
		})
	})
}

func TestRegisterMetrics(t *testing.T) {
	_, _, c := newCache(t)
	unregister, err := c.RegisterMetrics()
	if err != nil {
		t.Fatal(err)
	}
	unregister()
}
