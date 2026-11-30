package storeindex

import (
	"database/sql"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/location"
	"github.com/palemoky/oppenheimer/services/location/internal/gen"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

// 对拍测试：每种实现对同一批查询的结果，都要和“在内存里对每家门店算一次距离”的结果逐项相同
// （门店号、顺序、距离都一样）。
//
// 加一种实现：在自己的 _test.go 里用 init 往 factories 里追加一项，不用改这个文件。

// factory 说明怎样在一份测试数据上建一种实现。
type factory struct {
	name string
	// build 在已经灌好 stores 的库上创建实现。需要把门店另存一份的（Redis GEO）在这里灌。
	build func(t testing.TB, db *sql.DB, stores []store.Store) Index
	// maxAbsLat 不是 0 时，这种实现不支持纬度的绝对值超过它的门店（Redis GEO 只到 85.05 度），
	// 含有这样的门店的数据集对它跳过。
	maxAbsLat float64
	// every 不是 0 时只跑每 every 个查询里的一个。全表扫描带着竞态检测一次要几十毫秒，全跑要半分钟，
	// 而它没有什么边界可言。
	every int
}

var factories = []factory{
	{name: "scan", every: 8, build: func(_ testing.TB, db *sql.DB, _ []store.Store) Index { return NewScan(db) }},
	{name: "geohash", build: func(_ testing.TB, db *sql.DB, _ []store.Store) Index { return NewGeoHash(db) }},
	{name: "geohash_oneshot", build: func(_ testing.TB, db *sql.DB, _ []store.Store) Index {
		return NewGeoHash(db, WithOneShot())
	}},
	{name: "geohash_oneshot_plain_index", build: func(_ testing.TB, db *sql.DB, _ []store.Store) Index {
		return NewGeoHash(db, WithOneShot(), WithPlainIndex())
	}},
	{name: "geohash_oneshot_9cells", build: func(_ testing.TB, db *sql.DB, _ []store.Store) Index {
		return NewGeoHash(db, WithOneShot(), WithoutPruning())
	}},
	// 由近到远和不裁剪格子组合：每一轮查的格子不一样，两条路都要走到。
	{name: "geohash_9cells", build: func(_ testing.TB, db *sql.DB, _ []store.Store) Index {
		return NewGeoHash(db, WithoutPruning())
	}},
}

// dataset 是一份测试数据和它的查询。
type dataset struct {
	name    string
	stores  []store.Store
	queries []query
}

type query struct {
	what   string
	center geo.Point
	radius float64
	limit  int
}

// destination 返回从 p 沿方位角 bearing（弧度）走 distM 米到达的点（球面上的精确公式，高纬度也对）。
func destination(p geo.Point, bearing, distM float64) geo.Point {
	delta := distM / geo.EarthRadiusM
	lat1, lng1 := p.Lat*math.Pi/180, p.Lng*math.Pi/180
	lat2 := math.Asin(math.Sin(lat1)*math.Cos(delta) + math.Cos(lat1)*math.Sin(delta)*math.Cos(bearing))
	lng2 := lng1 + math.Atan2(math.Sin(bearing)*math.Sin(delta)*math.Cos(lat1), math.Cos(delta)-math.Sin(lat1)*math.Sin(lat2))
	lng := math.Mod(lng2*180/math.Pi+540, 360) - 180
	return geo.Point{Lat: lat2 * 180 / math.Pi, Lng: lng}
}

// cluster 在 center 周围撒 n 家门店，离中心最多 spreadM 米。
func cluster(r *rand.Rand, firstID int64, center geo.Point, n int, spreadM float64) []store.Store {
	out := make([]store.Store, n)
	for i := range out {
		out[i] = store.Store{
			ID: firstID + int64(i), MerchantID: 1 + int64(i%7), CityID: 1,
			Pos: destination(center, r.Float64()*2*math.Pi, spreadM*math.Sqrt(r.Float64())),
		}
	}
	return out
}

// randomQueries 围着随机选的门店生成查询：圆心在门店附近，半径从 30 米到 10 公里按对数均匀取。
func randomQueries(r *rand.Rand, stores []store.Store, n int) []query {
	out := make([]query, n)
	for i := range out {
		radius := 30 * math.Pow(MaxRadiusM/30.0, r.Float64())
		anchor := stores[r.IntN(len(stores))].Pos
		out[i] = query{
			what:   "random",
			center: destination(anchor, r.Float64()*2*math.Pi, radius*1.5*r.Float64()),
			radius: radius,
			limit:  1 + r.IntN(MaxLimit),
		}
	}
	return out
}

// boundaryQueries 生成专门踩边界的查询（设计文档 10a 第 4 节列的那几种）。
func boundaryQueries(r *rand.Rand, stores []store.Store, n int) []query {
	var out []query
	for range n {
		s := stores[r.IntN(len(stores))]
		other := stores[r.IntN(len(stores))]

		// 圆心正好在一家门店上：距离是 0。
		out = append(out, query{"center on a store", s.Pos, 200, MaxLimit})

		// 另一家门店恰好在半径上：半径取的就是到它的距离，同一个函数算出来的同一个数，必须算在内。
		if d := geo.Haversine(s.Pos, other.Pos); d > 0 && d <= MaxRadiusM {
			out = append(out, query{"store exactly on the radius", s.Pos, d, MaxLimit})
			// 半径小一个最小的浮点数：它必须被排除。
			out = append(out, query{"store just outside the radius", s.Pos, math.Nextafter(d, 0), MaxLimit})
		}

		// 圆心紧贴着 GeoHash 格子的边和角，半径取格子的边长上下：选中的长度正好在两档之间跳。
		precision := 4 + r.IntN(4)
		box, err := geo.DecodeBox(geo.Encode(s.Pos, precision))
		if err != nil {
			panic(err)
		}
		height, width := geo.CellSizeM(precision, s.Pos.Lat)
		edge := min(height, width, MaxRadiusM)
		corners := []geo.Point{
			{Lat: box.MinLat, Lng: box.MinLng},
			{Lat: box.MaxLat, Lng: box.MaxLng},
			{Lat: box.MinLat, Lng: (box.MinLng + box.MaxLng) / 2},
			{Lat: (box.MinLat + box.MaxLat) / 2, Lng: box.MaxLng},
		}
		corner := corners[r.IntN(len(corners))]
		if corner.Valid() {
			for _, radius := range []float64{edge, edge * 0.999, min(edge*1.001, MaxRadiusM), edge / 2} {
				out = append(out, query{fmt.Sprintf("on the edge of a %d-char cell", precision), corner, radius, MaxLimit})
			}
		}
	}
	// 圆里一家门店也没有。
	far := destination(stores[0].Pos, 0, 1000)
	out = append(out, query{"tiny radius, probably empty", far, 1, 10})
	// limit 是 1：只要最近的一家。
	out = append(out, query{"limit 1", stores[0].Pos, 5000, 1})
	return out
}

// datasets 生成三份数据。种子是固定的：失败了能复现。
func datasets(t testing.TB) []dataset {
	t.Helper()
	r := rand.New(rand.NewPCG(46, 1)) //nolint:gosec // 测试数据要可重复

	// 1. 一个城市：商圈式的聚集，和基准用的是同一个生成器。
	cfg := gen.Default()
	cfg.Cities = cfg.Cities[:1]
	cfg.Stores, cfg.Riders = 6000, 0
	g, err := gen.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var city []store.Store
	for s := range g.Stores() {
		city = append(city, store.Store{ID: s.ID, MerchantID: s.MerchantID, CityID: s.CityID, Pos: s.Pos})
	}
	// 两家门店在同一个坐标上：距离相同，按门店号排。
	city = append(city, store.Store{ID: 900001, MerchantID: 1, CityID: 1, Pos: city[0].Pos},
		store.Store{ID: 900002, MerchantID: 1, CityID: 1, Pos: city[0].Pos})

	// 2. 经纬度的各种边界：赤道和本初子午线的交点、180 度经线的两侧、南半球、高纬度（格子很窄）。
	var edges []store.Store
	for i, c := range []geo.Point{
		{Lat: 0, Lng: 0},
		{Lat: 0.001, Lng: 179.999},
		{Lat: -0.001, Lng: -179.999},
		{Lat: 12, Lng: 180},
		{Lat: -33.87, Lng: 151.21},
		{Lat: 60.17, Lng: 24.94},
		{Lat: 69.65, Lng: 18.96},
		{Lat: 78.22, Lng: 15.63},
		{Lat: -77.85, Lng: 166.67},
		{Lat: 84.5, Lng: -179.9},
	} {
		edges = append(edges, cluster(r, int64(i+1)*10_000, c, 500, 12_000)...)
	}

	// 3. 极点附近：圆盖住极点，GeoHash 退化成全表扫描；经度绕了一整圈。
	var polar []store.Store
	for i, c := range []geo.Point{{Lat: 89.97, Lng: 10}, {Lat: -89.95, Lng: -120}, {Lat: 88, Lng: 60}, {Lat: 86, Lng: 179.5}} {
		polar = append(polar, cluster(r, int64(i+1)*10_000, c, 400, 9_000)...)
	}

	out := []dataset{{name: "city", stores: city}, {name: "edges", stores: edges}, {name: "polar", stores: polar}}
	for i := range out {
		d := &out[i]
		d.queries = append(randomQueries(r, d.stores, 300), boundaryQueries(r, d.stores, 40)...)
	}
	return out
}

// bruteForce 是对拍的基准：不查库，对内存里的每家门店算一次距离。
func bruteForce(stores []store.Store, q query) []Hit {
	candidates := make([]Candidate, len(stores))
	for i, s := range stores {
		candidates[i] = Candidate{StoreID: s.ID, MerchantID: s.MerchantID, Pos: s.Pos}
	}
	return rank(q.center, q.radius, q.limit, candidates).Hits
}

func maxAbsLat(stores []store.Store) float64 {
	m := 0.0
	for _, s := range stores {
		m = max(m, math.Abs(s.Pos.Lat))
	}
	return m
}

func TestEveryIndexAgreesWithBruteForce(t *testing.T) {
	for _, d := range datasets(t) {
		t.Run(d.name, func(t *testing.T) {
			db := testdb.New(t, location.Migrations, location.MigrationsDir)
			if err := store.New(db).UpsertStores(t.Context(), d.stores); err != nil {
				t.Fatal(err)
			}
			want := make([][]Hit, len(d.queries))
			nonEmpty, truncated := 0, 0
			for i, q := range d.queries {
				want[i] = bruteForce(d.stores, q)
				if len(want[i]) > 0 {
					nonEmpty++
				}
				if len(want[i]) == q.limit {
					truncated++
				}
			}
			// 查询本身要有内容：全是空结果的对拍什么也没查。
			if nonEmpty < len(d.queries)/2 || truncated == 0 || truncated == len(d.queries) {
				t.Fatalf("queries are not a useful mix: %d of %d non-empty, %d hit the limit", nonEmpty, len(d.queries), truncated)
			}

			for _, f := range factories {
				t.Run(f.name, func(t *testing.T) {
					if f.maxAbsLat != 0 && maxAbsLat(d.stores) > f.maxAbsLat {
						t.Skipf("%s does not support latitudes beyond %v", f.name, f.maxAbsLat)
					}
					idx := f.build(t, db, d.stores)
					if idx.Name() != f.name {
						t.Errorf("Name() = %q, registered as %q", idx.Name(), f.name)
					}
					failures := 0
					for i, q := range d.queries {
						if f.every != 0 && i%f.every != 0 {
							continue
						}
						got, err := idx.Nearby(t.Context(), q.center, q.radius, q.limit)
						if err != nil {
							t.Fatalf("query %d (%s) %+v: %v", i, q.what, q, err)
						}
						if got.Candidates < len(got.Hits) {
							t.Errorf("query %d: %d candidates but %d hits", i, got.Candidates, len(got.Hits))
						}
						if !slices.Equal(got.Hits, want[i]) {
							failures++
							if failures <= 3 {
								t.Errorf("query %d (%s): center %+v radius %v limit %d (geohash %s)\n%s",
									i, q.what, q.center, q.radius, q.limit, geo.Encode(q.center, 8), diffHits(got.Hits, want[i]))
							}
						}
					}
					if failures > 3 {
						t.Errorf("%d of %d queries disagree with brute force", failures, len(d.queries))
					}
				})
			}
		})
	}
}

// diffHits 说明两个结果第一处不一样在哪。
func diffHits(got, want []Hit) string {
	for i := range min(len(got), len(want)) {
		if got[i] != want[i] {
			return fmt.Sprintf("first difference at %d: got %+v, want %+v (got %d hits, want %d)", i, got[i], want[i], len(got), len(want))
		}
	}
	if len(got) < len(want) {
		return fmt.Sprintf("got %d hits, want %d; first missing: %+v", len(got), len(want), want[len(got)])
	}
	return fmt.Sprintf("got %d hits, want %d; first extra: %+v", len(got), len(want), got[len(want)])
}

func TestRank(t *testing.T) {
	center := geo.Point{Lat: 31.23, Lng: 121.47}
	at := func(id int64, eastM float64) Candidate {
		return Candidate{StoreID: id, MerchantID: id * 10, Pos: geo.Offset(center, eastM, 0)}
	}
	candidates := []Candidate{at(5, 300), at(3, 100), at(9, 100), at(1, 100), at(7, 2000), at(2, 0)}

	got := rank(center, 1000, 10, candidates)
	if got.Candidates != len(candidates) {
		t.Errorf("Candidates = %d, want %d", got.Candidates, len(candidates))
	}
	var ids []int64
	for _, h := range got.Hits {
		ids = append(ids, h.StoreID)
		if h.MerchantID != h.StoreID*10 {
			t.Errorf("hit %d lost its merchant: %+v", h.StoreID, h)
		}
	}
	// 2 在圆心；1、3、9 距离相同，按门店号；5 更远；7 在圆外。
	if want := []int64{2, 1, 3, 9, 5}; !slices.Equal(ids, want) {
		t.Errorf("order = %v, want %v", ids, want)
	}
	if got.Hits[0].DistanceM != 0 {
		t.Errorf("distance to the store at the center = %v", got.Hits[0].DistanceM)
	}

	if got := rank(center, 1000, 2, candidates); len(got.Hits) != 2 || got.Hits[1].StoreID != 1 {
		t.Errorf("limit 2: %+v", got.Hits)
	}
	if got := rank(center, 1000, 10, nil); len(got.Hits) != 0 || got.Candidates != 0 {
		t.Errorf("no candidates: %+v", got)
	}
	// 恰好在半径上的算在内。
	d := geo.Haversine(center, at(5, 300).Pos)
	if got := rank(center, d, 10, candidates); !slices.ContainsFunc(got.Hits, func(h Hit) bool { return h.StoreID == 5 }) {
		t.Errorf("store exactly on the radius was excluded")
	}
}
