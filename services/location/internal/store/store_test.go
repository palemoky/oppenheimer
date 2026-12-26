package store_test

import (
	"database/sql"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/location"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

func newDB(t *testing.T) (*sql.DB, *store.DB) {
	t.Helper()
	db := testdb.New(t, location.Migrations, location.MigrationsDir)
	return db, store.New(db)
}

func square(storeID int64, center geo.Point, halfM float64) store.Zone {
	return store.Zone{StoreID: storeID, Vertices: []geo.Point{
		geo.Offset(center, -halfM, -halfM), geo.Offset(center, halfM, -halfM),
		geo.Offset(center, halfM, halfM), geo.Offset(center, -halfM, halfM),
	}}
}

func TestUpsertStoresDerivesTheThreeIndexColumns(t *testing.T) {
	db, st := newDB(t)
	stores := []store.Store{
		{ID: 1, MerchantID: 10, CityID: 1, Pos: geo.Point{Lat: 31.2304, Lng: 121.4737}},
		{ID: 2, MerchantID: 10, CityID: 2, Pos: geo.Point{Lat: -33.8688, Lng: 151.2093}},
		// 经度的绝对值比 90 大、纬度是负的：两个数写反了的话这一行会被 CHECK 或者 MySQL 拒绝，或者读回来对不上。
		{ID: 3, MerchantID: 11, CityID: 3, Pos: geo.Point{Lat: -54.8, Lng: -179.5}},
	}
	if err := st.UpsertStores(t.Context(), stores); err != nil {
		t.Fatal(err)
	}
	for _, want := range stores {
		var lat, lng, posLat, posLng float64
		var hash string
		var cell uint64
		err := db.QueryRowContext(t.Context(),
			"SELECT lat, lng, geohash, h3_cell, ST_Latitude(pos), ST_Longitude(pos) FROM stores WHERE id = ?", want.ID).
			Scan(&lat, &lng, &hash, &cell, &posLat, &posLng)
		if err != nil {
			t.Fatal(err)
		}
		if lat != want.Pos.Lat || lng != want.Pos.Lng {
			t.Errorf("store %d: lat/lng = %v, %v", want.ID, lat, lng)
		}
		if hash != geo.Encode(want.Pos, store.GeoHashPrecision) {
			t.Errorf("store %d: geohash %q", want.ID, hash)
		}
		wantCell, err := store.H3Cell(want.Pos)
		if err != nil {
			t.Fatal(err)
		}
		if cell != uint64(wantCell) || wantCell.Resolution() != store.H3Resolution {
			t.Errorf("store %d: h3 cell %x, want %x", want.ID, cell, uint64(wantCell))
		}
		// MySQL 内部按弧度存，读回来差最后一两位。
		if math.Abs(posLat-want.Pos.Lat) > 1e-9 || math.Abs(posLng-want.Pos.Lng) > 1e-9 {
			t.Errorf("store %d: pos = (lat %v, lng %v), want %+v: axis order is wrong", want.ID, posLat, posLng, want.Pos)
		}
	}
}

func TestUpsertStoresIsIdempotentAndMovesAStore(t *testing.T) {
	db, st := newDB(t)
	s := store.Store{ID: 1, MerchantID: 10, CityID: 1, Pos: geo.Point{Lat: 31.2304, Lng: 121.4737}}
	for range 2 {
		if err := st.UpsertStores(t.Context(), []store.Store{s}); err != nil {
			t.Fatal(err)
		}
	}
	// 门店搬家：三列都要跟着变，不能只改了坐标。
	s.Pos = geo.Point{Lat: 39.9042, Lng: 116.4074}
	if err := st.UpsertStores(t.Context(), []store.Store{s}); err != nil {
		t.Fatal(err)
	}
	var n int
	var hash string
	var posLat float64
	if err := db.QueryRowContext(t.Context(), "SELECT COUNT(*), MAX(geohash), MAX(ST_Latitude(pos)) FROM stores").Scan(&n, &hash, &posLat); err != nil {
		t.Fatal(err)
	}
	if n != 1 || hash != geo.Encode(s.Pos, store.GeoHashPrecision) || math.Abs(posLat-s.Pos.Lat) > 1e-9 {
		t.Errorf("after moving: %d rows, geohash %q, pos lat %v", n, hash, posLat)
	}
}

func TestUpsertStoresRejectsInvalidPosition(t *testing.T) {
	_, st := newDB(t)
	err := st.UpsertStores(t.Context(), []store.Store{{ID: 1, Pos: geo.Point{Lat: 91, Lng: 0}}})
	if err == nil || !strings.Contains(err.Error(), "invalid position") {
		t.Errorf("err = %v", err)
	}
}

func TestUpsertStoresManyRows(t *testing.T) {
	// 超过一条语句的行数，走到分批。
	_, st := newDB(t)
	stores := make([]store.Store, 2500)
	for i := range stores {
		stores[i] = store.Store{
			ID: int64(i + 1), MerchantID: 1, CityID: 1,
			Pos: geo.Offset(geo.Point{Lat: 31.23, Lng: 121.47}, float64(i), float64(i%50)*10),
		}
	}
	if err := st.UpsertStores(t.Context(), stores); err != nil {
		t.Fatal(err)
	}
	riders := make([]store.Rider, 2500)
	for i := range riders {
		riders[i] = store.Rider{ID: int64(i + 1), CityID: 1}
	}
	if err := st.UpsertRiders(t.Context(), riders); err != nil {
		t.Fatal(err)
	}
	c, err := st.Count(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if c.Stores != 2500 || c.Riders != 2500 || c.Zones != 0 || c.ZoneVersion != 0 {
		t.Errorf("counts = %+v", c)
	}
}

func TestPutZonesAssignsIncreasingVersions(t *testing.T) {
	db, st := newDB(t)
	center := geo.Point{Lat: 31.23, Lng: 121.47}
	v, err := st.PutZones(t.Context(), []store.Zone{square(1, center, 1000), square(2, center, 2000), square(3, center, 3000)})
	if err != nil {
		t.Fatal(err)
	}
	if v != 3 {
		t.Errorf("max version = %d, want 3", v)
	}
	// 改一家门店的范围：它拿到新的序号，别的不变。
	v, err = st.PutZones(t.Context(), []store.Zone{square(2, center, 2500)})
	if err != nil {
		t.Fatal(err)
	}
	if v != 4 {
		t.Errorf("max version after update = %d, want 4", v)
	}
	got := map[int64]int64{}
	rows, err := db.QueryContext(t.Context(), "SELECT store_id, version FROM delivery_zones")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, version int64
		if err := rows.Scan(&id, &version); err != nil {
			t.Fatal(err)
		}
		got[id] = version
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if want := map[int64]int64{1: 1, 2: 4, 3: 3}; !maps.Equal(got, want) {
		t.Errorf("versions = %v, want %v", got, want)
	}
}

func TestPutZonesStoresVerticesAndBoundingBox(t *testing.T) {
	db, st := newDB(t)
	z := store.Zone{StoreID: 7, Vertices: []geo.Point{{Lat: 31.20, Lng: 121.40}, {Lat: 31.21, Lng: 121.48}, {Lat: 31.26, Lng: 121.45}, {Lat: 31.22, Lng: 121.44}}}
	if _, err := st.PutZones(t.Context(), []store.Zone{z}); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	var box geo.Box
	err := db.QueryRowContext(t.Context(), "SELECT vertices, min_lat, max_lat, min_lng, max_lng FROM delivery_zones WHERE store_id = 7").
		Scan(&raw, &box.MinLat, &box.MaxLat, &box.MinLng, &box.MaxLng)
	if err != nil {
		t.Fatal(err)
	}
	vs, err := store.DecodeVertices(raw)
	if err != nil {
		t.Fatal(err)
	}
	// 坐标经过 JSON 来回一趟必须一位不差：float64 用最短的能还原的十进制写出去。
	if len(vs) != len(z.Vertices) {
		t.Fatalf("decoded %d vertices", len(vs))
	}
	for i := range vs {
		if vs[i] != z.Vertices[i] {
			t.Errorf("vertex %d: %+v, want %+v", i, vs[i], z.Vertices[i])
		}
	}
	if want := (geo.Box{MinLat: 31.20, MaxLat: 31.26, MinLng: 121.40, MaxLng: 121.48}); box != want {
		t.Errorf("bounding box = %+v, want %+v", box, want)
	}
}

func TestPutZonesRejectsDegeneratePolygons(t *testing.T) {
	db, st := newDB(t)
	center := geo.Point{Lat: 31.23, Lng: 121.47}
	bad := map[string]store.Zone{
		"two vertices":       {StoreID: 1, Vertices: []geo.Point{center, geo.Offset(center, 100, 0)}},
		"no vertices":        {StoreID: 1},
		"invalid vertex":     {StoreID: 1, Vertices: []geo.Point{center, geo.Offset(center, 100, 0), {Lat: 95, Lng: 0}}},
		"spans antimeridian": {StoreID: 1, Vertices: []geo.Point{{Lat: 0, Lng: 179.9}, {Lat: 0, Lng: -179.9}, {Lat: 0.1, Lng: 180}}},
	}
	for name, z := range bad {
		// 和一个合法的范围放在同一批里：整批回滚，合法的那个也不能留下，序号也不能被占掉。
		if _, err := st.PutZones(t.Context(), []store.Zone{square(2, center, 500), z}); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
	c, err := st.Count(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if c.Zones != 0 || c.ZoneVersion != 0 {
		t.Errorf("after rejected batches: %+v, want nothing written and no version consumed", c)
	}
	_ = db
}

// TestConcurrentPutZonesNeverHideAChangeFromAnIncrementalReader 是配送范围增量拉取的并发场景。
//
// 多个写入方并发地改配送范围，同时一个读取方按“version 大于我上次见到的”一轮一轮地拉。
// 写入全部结束、读取方再拉最后一轮之后，读取方攒下来的（门店 → 版本）必须和表里的一模一样：一次变更都不能少。
//
// 序号如果不是在持有 zone_version_seq 行锁的事务里取的，这个测试会失败：序号小的事务后提交时，
// 读取方的水位已经越过它了，那一次变更永远拉不到。
func TestConcurrentPutZonesNeverHideAChangeFromAnIncrementalReader(t *testing.T) {
	db, st := newDB(t)
	center := geo.Point{Lat: 31.23, Lng: 121.47}
	const (
		writers = 8
		rounds  = 40
	)

	seen := map[int64]int64{}
	var watermark int64
	poll := func() {
		rows, err := db.QueryContext(t.Context(),
			"SELECT store_id, version FROM delivery_zones WHERE version > ? ORDER BY version", watermark)
		if err != nil {
			t.Error(err)
			return
		}
		defer rows.Close()
		for rows.Next() {
			var id, version int64
			if err := rows.Scan(&id, &version); err != nil {
				t.Error(err)
				return
			}
			if version <= watermark {
				t.Errorf("poll returned version %d at watermark %d", version, watermark)
			}
			seen[id] = version
			watermark = version
		}
		if err := rows.Err(); err != nil {
			t.Error(err)
		}
	}

	done := make(chan struct{})
	var readerDone sync.WaitGroup
	readerDone.Go(func() {
		for {
			select {
			case <-done:
				return
			default:
				poll()
			}
		}
	})

	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for r := range rounds {
				// 两件事让这个测试查得出问题（第一版两件都没做，把取号挪到事务外面它照样通过）：
				//   - 每次写的都是没写过的门店。反复改同一批门店的话，被漏掉的那次变更多半会被后面的变更盖住，
				//     读取方最后看到的还是对的。
				//   - 批的大小悬殊：每 4 次里有一次是 300 行的大批，其余只有 1 行。大批的事务要多花几毫秒，
				//     在它取了号还没提交的时候，后取号的小批已经提交了。大小都差不多时提交的先后几乎总是和取号的先后一致。
				size := 1
				if (w+r)%4 == 0 {
					size = 300
				}
				batch := make([]store.Zone, size)
				for k := range batch {
					batch[k] = square(int64(w*1_000_000+r*1_000+k+1), center, float64(500+r))
				}
				if _, err := st.PutZones(t.Context(), batch); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	close(done)
	readerDone.Wait()
	poll() // 写入全部提交之后的最后一轮

	want := map[int64]int64{}
	rows, err := db.QueryContext(t.Context(), "SELECT store_id, version FROM delivery_zones")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	versions := map[int64]bool{}
	for rows.Next() {
		var id, version int64
		if err := rows.Scan(&id, &version); err != nil {
			t.Fatal(err)
		}
		want[id] = version
		if versions[version] {
			t.Errorf("version %d used twice", version)
		}
		versions[version] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(seen, want) {
		// 几千行的两张表打出来没法看，只报漏了多少、举几个例子。
		var missed []int64
		for id, version := range want {
			if seen[id] != version {
				missed = append(missed, version)
			}
		}
		slices.Sort(missed)
		t.Errorf("incremental reader missed %d of %d changes; first missed versions: %v (watermark ended at %d)",
			len(missed), len(want), missed[:min(len(missed), 10)], watermark)
	}
	c, err := st.Count(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if c.ZoneVersion != watermark {
		t.Errorf("sequence is at %d but the reader's watermark is %d", c.ZoneVersion, watermark)
	}
}

func TestStoresInBox(t *testing.T) {
	_, st := newDB(t)
	box := geo.Box{MinLat: 31.2, MaxLat: 31.3, MinLng: 121.4, MaxLng: 121.5}
	stores := []store.Store{
		{ID: 1, MerchantID: 10, CityID: 1, Pos: geo.Point{Lat: 31.25, Lng: 121.45}},
		{ID: 2, MerchantID: 10, CityID: 1, Pos: geo.Point{Lat: 31.2, Lng: 121.4}}, // 正好在角上
		{ID: 3, MerchantID: 10, CityID: 1, Pos: geo.Point{Lat: 31.3, Lng: 121.5}},
		// 只差一点在外面：和里面的门店在同一个 GeoHash 格子里，要靠坐标的条件去掉。
		{ID: 4, MerchantID: 10, CityID: 1, Pos: geo.Point{Lat: 31.19999, Lng: 121.45}},
		{ID: 5, MerchantID: 10, CityID: 1, Pos: geo.Point{Lat: 31.25, Lng: 121.50001}},
		{ID: 6, MerchantID: 10, CityID: 1, Pos: geo.Point{Lat: 39.9, Lng: 116.4}},
		// 在视野里，但是别的城市的。
		{ID: 7, MerchantID: 10, CityID: 2, Pos: geo.Point{Lat: 31.25, Lng: 121.45}},
	}
	if err := st.UpsertStores(t.Context(), stores); err != nil {
		t.Fatal(err)
	}
	world := geo.Box{MinLat: -90, MaxLat: 90, MinLng: -180, MaxLng: 180}
	for _, tc := range []struct {
		name string
		city int32
		box  geo.Box
		want []int64
	}{
		{"viewport", 1, box, []int64{1, 2, 3}},
		{"another city", 2, box, []int64{7}},
		{"whole world", 1, world, []int64{1, 2, 3, 4, 5, 6}},
		{"nothing there", 1, geo.Box{MinLat: -10, MaxLat: -9, MinLng: 10, MaxLng: 11}, nil},
	} {
		got, err := st.StoresInBox(t.Context(), tc.city, tc.box, 100)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		var ids []int64
		for _, s := range got {
			ids = append(ids, s.ID)
			if s != stores[s.ID-1] {
				t.Errorf("%s: got %+v, want %+v", tc.name, s, stores[s.ID-1])
			}
		}
		slices.Sort(ids)
		if !slices.Equal(ids, tc.want) {
			t.Errorf("%s: stores %v, want %v", tc.name, ids, tc.want)
		}
	}
	if got, err := st.StoresInBox(t.Context(), 1, world, 4); err != nil || len(got) != 4 {
		t.Errorf("limit 4: %d stores, %v", len(got), err)
	}
}

// 门店表有十万行，按视野查不能扫全表。小的视野和整个地球（每个前缀都用上）都走 GeoHash 的覆盖索引上的范围。
func TestStoresInBoxUsesTheGeoHashIndex(t *testing.T) {
	db, st := newDB(t)
	stores := make([]store.Store, 2000)
	for i := range stores {
		p := geo.Offset(geo.Point{Lat: 31.23, Lng: 121.47}, float64(i%50)*400-10000, float64(i/50)*500-10000)
		stores[i] = store.Store{ID: int64(i + 1), MerchantID: 1, CityID: 1, Pos: p}
	}
	if err := st.UpsertStores(t.Context(), stores); err != nil {
		t.Fatal(err)
	}
	for _, box := range []geo.Box{
		{MinLat: 31.22, MaxLat: 31.24, MinLng: 121.46, MaxLng: 121.48},
		{MinLat: 30, MaxLat: 33, MinLng: 119, MaxLng: 124},
		{MinLat: -90, MaxLat: 90, MinLng: -180, MaxLng: 180},
	} {
		query, args := store.StoresInBoxQuery(1, box, 501)
		var plan string
		if err := db.QueryRowContext(t.Context(), "EXPLAIN FORMAT=TREE "+query, args...).Scan(&plan); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(plan, "Index range scan on stores using idx_stores_geohash_cover") || strings.Contains(plan, "Table scan") {
			t.Errorf("%+v does not use a range of the geohash index:\n%s", box, plan)
		}
		t.Log(plan)
	}
}
