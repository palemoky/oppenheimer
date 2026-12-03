// Command location-e2e-seed 向 location_db 灌端到端测试（test/e2e/delivery_test.go）用的固定数据。
//
// 数据是 Areas 个互相隔得很远的“片区”，第 k 个片区（k 从 0 开始）：
//
//	门店号 StoreBase+k，商家号 MerchantBase+k，城市 City，
//	门店在 (BaseLat+k*Step, BaseLng)，配送范围是以门店为中心、边长 2*Half 度的正方形，
//	骑手 RiderBase+2k 和 RiderBase+2k+1（同一个城市）。
//
// 片区之间隔 Step 度（约 11 公里），比派单找骑手的最大半径（4 公里）远，所以各片区的用例可以并行，
// 互不抢骑手。这些常数在 test/e2e/delivery_test.go 里有一份一样的，改的时候两边一起改。
// 重复执行是覆盖。表由迁移建好，这里顺带执行迁移。
package main

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/services/location"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
	"github.com/palemoky/oppenheimer/services/location/internal/zone"
)

const (
	areas        = 8
	city         = 1
	storeBase    = 880000
	merchantBase = 770000
	riderBase    = 660000
	baseLat      = 31.0
	baseLng      = 121.0
	step         = 0.1
	half         = 0.01
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:])
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "location-e2e-seed:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("location-e2e-seed", flag.ContinueOnError)
	dsn := fs.String("dsn", cmp.Or(os.Getenv("MYSQL_DSN"), "root:oppenheimer@tcp(127.0.0.1:3306)/e2e_location_db"), "location 库的 DSN")
	if err := fs.Parse(args); err != nil {
		return err
	}
	db, err := mysqlx.Open(ctx, mysqlx.Config{DSN: *dsn, MaxOpenConns: 2})
	if err != nil {
		return fmt.Errorf("open mysql: %w", err)
	}
	defer db.Close()
	if err := mysqlx.Migrate(ctx, db, location.Migrations, location.MigrationsDir); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	st := store.New(db)

	var stores []store.Store
	var zones []store.Zone
	var riders []store.Rider
	for k := range areas {
		pos := geo.Point{Lat: baseLat + float64(k)*step, Lng: baseLng}
		id := int64(storeBase + k)
		stores = append(stores, store.Store{ID: id, MerchantID: int64(merchantBase + k), CityID: city, Pos: pos})
		vs := []geo.Point{
			{Lat: pos.Lat - half, Lng: pos.Lng - half},
			{Lat: pos.Lat - half, Lng: pos.Lng + half},
			{Lat: pos.Lat + half, Lng: pos.Lng + half},
			{Lat: pos.Lat + half, Lng: pos.Lng - half},
		}
		if _, err := zone.NewPolygon(vs); err != nil {
			return fmt.Errorf("zone of store %d: %w", id, err)
		}
		zones = append(zones, store.Zone{StoreID: id, Vertices: vs})
		riders = append(riders,
			store.Rider{ID: int64(riderBase + 2*k), CityID: city},
			store.Rider{ID: int64(riderBase + 2*k + 1), CityID: city})
	}
	if err := st.UpsertStores(ctx, stores); err != nil {
		return err
	}
	if _, err := st.PutZones(ctx, zones); err != nil {
		return err
	}
	return st.UpsertRiders(ctx, riders)
}
