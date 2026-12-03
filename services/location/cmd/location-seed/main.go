// Command location-seed 向 location_db 灌门店、配送范围、骑手的模拟数据（设计文档 10a 第 3 节）。
//
// 同一个 -seed 每次生成同一份数据，重复执行是覆盖，不会越灌越多。表由迁移建好，这里顺带执行迁移，
// 所以不要求 location 服务先启动过。骑手的位置不在这里灌：它在 Redis 里，由上报的压测工具产生。
package main

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"time"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/services/location"
	"github.com/palemoky/oppenheimer/services/location/internal/gen"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
	"github.com/palemoky/oppenheimer/services/location/internal/zone"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:])
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "location-seed:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	cfg := gen.Default()
	fs := flag.NewFlagSet("location-seed", flag.ContinueOnError)
	dsn := fs.String("dsn", cmp.Or(os.Getenv("MYSQL_DSN"), "root:oppenheimer@tcp(127.0.0.1:3306)/location_db"), "location 库的 DSN")
	fs.Uint64Var(&cfg.Seed, "seed", cfg.Seed, "随机种子，同一个种子生成同一份数据")
	fs.IntVar(&cfg.Stores, "stores", cfg.Stores, "门店数（每家门店一个配送范围）")
	fs.IntVar(&cfg.Riders, "riders", cfg.Riders, "骑手数")
	if err := fs.Parse(args); err != nil {
		return err
	}

	g, err := gen.New(cfg)
	if err != nil {
		return err
	}
	db, err := mysqlx.Open(ctx, mysqlx.Config{DSN: *dsn, MaxOpenConns: 4})
	if err != nil {
		return fmt.Errorf("open mysql: %w", err)
	}
	defer db.Close()
	if err := mysqlx.Migrate(ctx, db, location.Migrations, location.MigrationsDir); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	st := store.New(db)

	start := time.Now()
	const chunk = 5000
	stores := slices.Collect(g.Stores())
	for part := range slices.Chunk(stores, chunk) {
		rows := make([]store.Store, len(part))
		zones := make([]store.Zone, len(part))
		for i, s := range part {
			rows[i] = store.Store{ID: s.ID, MerchantID: s.MerchantID, CityID: s.CityID, Pos: s.Pos}
			z := g.Zone(s)
			// 和以后改配送范围的接口走同一道校验：自相交的、退化的多边形不进库。
			if _, err := zone.NewPolygon(z.Vertices); err != nil {
				return fmt.Errorf("generated zone of store %d: %w", s.ID, err)
			}
			zones[i] = store.Zone{StoreID: z.StoreID, Vertices: z.Vertices}
		}
		if err := st.UpsertStores(ctx, rows); err != nil {
			return err
		}
		if _, err := st.PutZones(ctx, zones); err != nil {
			return err
		}
	}
	riders := make([]store.Rider, 0, cfg.Riders)
	for r := range g.Riders() {
		riders = append(riders, store.Rider{ID: r.ID, CityID: r.CityID})
	}
	if err := st.UpsertRiders(ctx, riders); err != nil {
		return err
	}

	counts, err := st.Count(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("seeded in %s (seed %d): generated %d stores, %d riders; tables now hold %d stores, %d zones (version %d), %d riders\n",
		time.Since(start).Round(time.Millisecond), cfg.Seed, len(stores), len(riders),
		counts.Stores, counts.Zones, counts.ZoneVersion, counts.Riders)
	return nil
}
