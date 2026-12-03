package storeindex

import (
	"database/sql"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/pkg/testredis"
	"github.com/palemoky/oppenheimer/services/location"
	"github.com/palemoky/oppenheimer/services/location/internal/gen"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

// 基准：几种实现在同一份全量数据（gen.Default，10 万家门店）上、同一批查询点上比。
//
//	cd services/location && OPPENHEIMER_TEST_MYSQL_DSN='root:oppenheimer@tcp(127.0.0.1:3306)/' \
//	  OPPENHEIMER_TEST_REDIS_ADDR=127.0.0.1:6381 \
//	  OPPENHEIMER_TEST_POSTGRES_DSN='postgres://postgres:oppenheimer@127.0.0.1:5433/' go test -run '^$' -bench Nearby -benchtime 200x ./internal/storeindex/
//
// scan 一次几十毫秒，可以单独用 -bench 'Nearby/scan' -benchtime 20x 跑。

// benchData 是灌好了全量数据的库和 Redis，以及查询点。
type benchData struct {
	db      *sql.DB
	redis   *RedisGeo
	postgis *PostGIS
	queries map[string][]geo.Point
}

// benchWheres 是查询点的种类，顺序固定，子基准的名字按它排。
var benchWheres = []string{"hotspot", "suburb"}

// loadBench 灌全量数据（MySQL、Redis、Postgres 各一份），生成查询点。整个基准只调一次。
func loadBench(tb testing.TB) benchData {
	tb.Helper()
	g, err := gen.New(gen.Default())
	if err != nil {
		tb.Fatal(err)
	}
	var stores []store.Store
	for s := range g.Stores() {
		stores = append(stores, store.Store{ID: s.ID, MerchantID: s.MerchantID, CityID: s.CityID, Pos: s.Pos})
	}

	db := testdb.New(tb, location.Migrations, location.MigrationsDir)
	start := time.Now()
	if err := store.New(db).UpsertStores(tb.Context(), stores); err != nil {
		tb.Fatal(err)
	}
	// 刚灌完的统计信息是空的。各实现都 FORCE INDEX，不依赖它；但 innodb_index_stats 里的索引大小要靠它算出来。
	testdb.MustExec(tb, db, "ANALYZE TABLE stores")
	rdb, prefix := testredis.New(tb)
	rg := NewRedisGeo(rdb, prefix)
	if err := rg.Load(tb.Context(), stores); err != nil {
		tb.Fatal(err)
	}
	pg := NewPostGIS(newTestPostgres(tb))
	if err := pg.Load(tb.Context(), stores); err != nil {
		tb.Fatal(err)
	}
	tb.Logf("loaded %d stores in %v", len(stores), time.Since(start))

	// 查询点用固定的种子，各实现用同一批。
	r := rand.New(rand.NewPCG(20261130, 99)) //nolint:gosec // 要可重复
	city := g.Config().Cities[0]
	hottest := g.Hotspots(city.ID)[0].Center
	const perKind = 16
	queries := map[string][]geo.Point{}
	for range perKind {
		// 最热的商圈中心附近几百米内：圆里门店最多，候选集的“多取”最贵。
		d, bearing := 300*math.Sqrt(r.Float64()), r.Float64()*2*math.Pi
		queries["hotspot"] = append(queries["hotspot"], geo.Offset(hottest, d*math.Sin(bearing), d*math.Cos(bearing)))
		// 离市中心 15 到 20 公里：门店稀疏，圆里可能一家也没有。
		d, bearing = 15000+5000*r.Float64(), r.Float64()*2*math.Pi
		queries["suburb"] = append(queries["suburb"], geo.Offset(city.Center, d*math.Sin(bearing), d*math.Cos(bearing)))
	}
	return benchData{db: db, redis: rg, postgis: pg, queries: queries}
}

func BenchmarkNearby(b *testing.B) {
	data := loadBench(b)
	impls := []Index{
		NewScan(data.db),
		NewGeoHash(data.db),
		NewGeoHash(data.db, WithOneShot()),
		NewGeoHash(data.db, WithOneShot(), WithPlainIndex()),
		NewGeoHash(data.db, WithOneShot(), WithoutPruning()),
		NewMySQLSpatial(data.db),
		NewH3(data.db),
		data.redis,
		data.postgis,
		NewPostGIS(data.postgis.pool, WithRangeFirst()),
		NewPostGIS(data.postgis.pool, WithPostGISOneShot()),
		NewPostGIS(data.postgis.pool, WithSpheroid()),
		NewPostGIS(data.postgis.pool, WithPostGISOneShot(), WithSpheroid()),
	}
	const limit = 20
	for _, idx := range impls {
		for _, radius := range []float64{500, 3000, 10000} {
			for _, where := range benchWheres {
				points := data.queries[where]
				b.Run(fmt.Sprintf("%s/r=%.0f/%s", idx.Name(), radius, where), func(b *testing.B) {
					var durations []time.Duration
					candidates, hits, i := 0, 0, 0
					for b.Loop() {
						p := points[i%len(points)]
						i++
						start := time.Now()
						res, err := idx.Nearby(b.Context(), p, radius, limit)
						durations = append(durations, time.Since(start))
						if err != nil {
							b.Fatal(err)
						}
						candidates += res.Candidates
						hits += len(res.Hits)
					}
					slices.Sort(durations)
					n := float64(len(durations))
					b.ReportMetric(quantileMicros(durations, 0.50), "p50-µs")
					b.ReportMetric(quantileMicros(durations, 0.99), "p99-µs")
					b.ReportMetric(float64(candidates)/n, "candidates/op")
					b.ReportMetric(float64(hits)/n, "hits/op")
				})
			}
		}
	}
}

// quantileMicros 返回排好序的耗时的 q 分位数（最近秩法），微秒。
func quantileMicros(sorted []time.Duration, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := min(len(sorted)-1, int(math.Ceil(q*float64(len(sorted))))-1)
	return float64(sorted[max(i, 0)]) / float64(time.Microsecond)
}

// TestIndexSizes 打印全量数据上各索引占的空间。要灌 10 万家门店，只在 LOCATION_BENCH=1 时跑。
//
// MySQL 给两种口径：
//   - mysql.innodb_index_stats 的 size（索引段分配的页数）乘页大小。空间索引不在那张表里：InnoDB 不给 R 树算持久统计信息。
//   - information_schema.INNODB_BUFFER_PAGE 里每个索引的页数（实际用到的页）。刚灌完、缓冲池放得下时，每个索引的全部页都在里面，
//     空间索引只能用这个口径；B 树的两个数放在一起，可以看出两种口径差多少。
func TestIndexSizes(t *testing.T) {
	if os.Getenv("LOCATION_BENCH") != "1" {
		t.Skip("set LOCATION_BENCH=1 to load the full data set and print index sizes")
	}
	data := loadBench(t)
	ctx := t.Context()

	var pageSize int64
	var dbName string
	if err := data.db.QueryRowContext(ctx, "SELECT @@innodb_page_size, DATABASE()").Scan(&pageSize, &dbName); err != nil {
		t.Fatal(err)
	}
	t.Logf("innodb_page_size %d", pageSize)
	rows, err := data.db.QueryContext(ctx, `SELECT b.index_name, COALESCE(s.stat_value, 0), b.pages
		FROM (SELECT INDEX_NAME AS index_name, COUNT(*) AS pages FROM information_schema.INNODB_BUFFER_PAGE
		      WHERE TABLE_NAME = ? GROUP BY INDEX_NAME) b
		LEFT JOIN mysql.innodb_index_stats s
		  ON s.database_name = ? AND s.table_name = 'stores' AND s.stat_name = 'size' AND s.index_name = b.index_name
		ORDER BY b.index_name`, "`"+dbName+"`.`stores`", dbName)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var statPages, bufPages int64
		if err := rows.Scan(&name, &statPages, &bufPages); err != nil {
			t.Fatal(err)
		}
		stat := "      n/a"
		if statPages > 0 {
			stat = fmt.Sprintf("%6.2f MB", float64(statPages*pageSize)/1e6)
		}
		t.Logf("mysql %-26s innodb_index_stats %s   buffer pool %6.2f MB (%d pages)",
			name, stat, float64(bufPages*pageSize)/1e6, bufPages)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	// 全量数据上的执行计划：确认 R 树和 h3_cell 的索引真的被用上（EXPLAIN ANALYZE 给实际的行数和耗时）。
	hotspot := data.queries["hotspot"][0]
	spatial, spatialArgs := spatialQuery(hotspot, 3000)
	h3sql, h3Args, err := h3Query(hotspot, 3000)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []struct {
		name  string
		query string
		args  []any
	}{{"mysql_spatial", spatial, spatialArgs}, {"h3", h3sql, h3Args}} {
		var plan string
		if err := data.db.QueryRowContext(ctx, "EXPLAIN ANALYZE "+q.query, q.args...).Scan(&plan); err != nil {
			t.Fatal(err)
		}
		t.Logf("%s, hotspot, r=3000, %d parameters:\n%s", q.name, len(q.args), plan)
	}

	// Postgres：表（堆）、主键、GiST 各占多少；再看商圈中心 10 公里的执行计划确实走了 GiST。
	var heap, pkey, gist int64
	if err := data.postgis.pool.QueryRow(ctx, `SELECT pg_relation_size('stores'), pg_relation_size('stores_pkey'),
		pg_relation_size('idx_stores_pos')`).Scan(&heap, &pkey, &gist); err != nil {
		t.Fatal(err)
	}
	t.Logf("postgres heap %6.2f MB, primary key %6.2f MB, gist idx_stores_pos %6.2f MB",
		float64(heap)/1e6, float64(pkey)/1e6, float64(gist)/1e6)
	for _, p := range []*PostGIS{data.postgis, NewPostGIS(data.postgis.pool, WithRangeFirst()), NewPostGIS(data.postgis.pool, WithPostGISOneShot())} {
		t.Logf("%s, hotspot, r=10000, limit 20:\n%s", p.Name(), postgisExplain(t, p, "(ANALYZE, BUFFERS)", hotspot, 10000, 20))
	}

	for _, key := range []string{data.redis.geoKey, data.redis.infoKey} {
		n, err := data.redis.rdb.MemoryUsage(ctx, key, 0).Result()
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("redis %-40s %6.2f MB (MEMORY USAGE ... SAMPLES 0)", key, float64(n)/1e6)
	}
}
