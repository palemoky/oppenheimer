package storeindex

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/location"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

func init() {
	factories = append(factories, factory{
		name:  "mysql_spatial",
		build: func(_ testing.TB, db *sql.DB, _ []store.Store) Index { return NewMySQLSpatial(db) },
	})
}

func TestSpatialPolygons(t *testing.T) {
	for _, tc := range []struct {
		name   string
		center geo.Point
		radius float64
		want   int
	}{
		{"ordinary", geo.Point{Lat: 31.23, Lng: 121.47}, 3000, 1},
		{"across the antimeridian is one polygon", geo.Point{Lat: 12, Lng: 179.99}, 5000, 1},
		{"near the pole is split", geo.Point{Lat: 89.9, Lng: 10}, 10000, 2},
		{"covering the pole", geo.Point{Lat: 89.97, Lng: 10}, 9000, 4},
		{"covering the south pole", geo.Point{Lat: -89.95, Lng: -120}, 9000, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := spatialPolygons(tc.center, geo.BoundingBox(tc.center, tc.radius))
			if len(got) != tc.want {
				t.Fatalf("%d polygons, want %d: %v", len(got), tc.want, got)
			}
			for _, p := range got {
				// 顶点上的 -180 一律写成 180（见 wktLng），也不要指数写法。
				if strings.Contains(p, "-180 ") || strings.Contains(p, "-180,") || strings.ContainsAny(p, "eE") {
					t.Errorf("bad WKT %s", p)
				}
			}
		})
	}
}

// TestMySQLSpatialUsesIndex 确认查询真的走了空间索引：用不上 R 树的写法（MBRCovers、MBRCoveredBy）结果一样对，
// 只是变成全表扫描，对拍测试看不出来。MBRIntersects 在小表上不 FORCE INDEX 也会被优化器换成全表扫描。
func TestMySQLSpatialUsesIndex(t *testing.T) {
	db := testdb.New(t, location.Migrations, location.MigrationsDir)
	// 表要有数据：空表上 UNION ALL 的几条 SELECT 即使 FORCE INDEX 也被计划成全表扫描（实测），只有一条 SELECT 时不会。
	centers := []geo.Point{{Lat: 31.23, Lng: 121.47}, {Lat: 89.97, Lng: 10}}
	var stores []store.Store
	for i, c := range centers {
		stores = append(stores, store.Store{ID: int64(i + 1), MerchantID: 1, CityID: 1, Pos: c})
	}
	if err := store.New(db).UpsertStores(t.Context(), stores); err != nil {
		t.Fatal(err)
	}
	for _, center := range centers {
		query, args := spatialQuery(center, 3000)
		var plan string
		if err := db.QueryRowContext(t.Context(), "EXPLAIN FORMAT=TREE "+query, args...).Scan(&plan); err != nil {
			t.Fatal(err)
		}
		if strings.Count(plan, "using idx_stores_pos") != len(args) {
			t.Errorf("%+v: not every part of the query uses the spatial index:\n%s", center, plan)
		}
	}
}
