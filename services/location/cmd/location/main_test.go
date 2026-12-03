package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/grpcx"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/pkg/testredis"
	"github.com/palemoky/oppenheimer/services/location"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/service"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

func TestLoadConfig(t *testing.T) {
	for _, k := range []string{"HTTP_ADDR", "GRPC_ADDR", "MYSQL_DSN", "GEO_REDIS_ADDR", "ZONE_REFRESH_INTERVAL", "DRAIN_DELAY"} {
		t.Setenv(k, "")
	}
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.httpAddr != ":8087" || cfg.grpcAddr != ":9087" || cfg.geoRedisAddr != "127.0.0.1:6381" || cfg.zoneRefreshInterval != 5*time.Second {
		t.Errorf("defaults: %+v", cfg)
	}
	t.Setenv("ZONE_REFRESH_INTERVAL", "250ms")
	if cfg, err := loadConfig(); err != nil || cfg.zoneRefreshInterval != 250*time.Millisecond {
		t.Errorf("ZONE_REFRESH_INTERVAL=250ms: %+v, %v", cfg, err)
	}
	for _, bad := range []string{"0s", "-1s", "soon"} {
		t.Setenv("ZONE_REFRESH_INTERVAL", bad)
		if _, err := loadConfig(); err == nil {
			t.Errorf("ZONE_REFRESH_INTERVAL=%q accepted", bad)
		}
	}
}

// freeAddr 找一个现在空着的本机端口。
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// TestRunServesEveryRPC 把整个服务起起来，经过真的 gRPC 把五个接口各调一遍：查的是入口里的装配
// （迁移、全量装载配送范围、城市列表、位置索引、端口），每一块自己的逻辑在各自的包里测。
func TestRunServesEveryRPC(t *testing.T) {
	_, dbName := testdb.Empty(t)
	dsn := os.Getenv(testdb.DSNEnv) + dbName
	rdbAddr := os.Getenv(testredis.AddrEnv)
	_, prefix := testredis.New(t)

	// 服务启动之前灌好数据：一家门店、它的配送范围、一名骑手（城市的列表是启动时从这两张表里读的）。
	center := geo.Point{Lat: 31.23, Lng: 121.47}
	db, err := mysqlx.Open(t.Context(), mysqlx.Config{DSN: dsn})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := mysqlx.Migrate(t.Context(), db, location.Migrations, location.MigrationsDir); err != nil {
		t.Fatal(err)
	}
	st := store.New(db)
	if err := st.UpsertStores(t.Context(), []store.Store{{ID: 1, MerchantID: 9, CityID: 1, Pos: geo.Offset(center, 200, 0)}}); err != nil {
		t.Fatal(err)
	}
	zone := store.Zone{StoreID: 1, Vertices: []geo.Point{
		geo.Offset(center, -1000, -1000), geo.Offset(center, 1000, -1000), geo.Offset(center, 1000, 1000), geo.Offset(center, -1000, 1000),
	}}
	if _, err := st.PutZones(t.Context(), []store.Zone{zone}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertRiders(t.Context(), []store.Rider{{ID: 5, CityID: 1}}); err != nil {
		t.Fatal(err)
	}

	cfg := config{
		httpAddr: freeAddr(t), grpcAddr: freeAddr(t), mysqlDSN: dsn,
		geoRedisAddr: rdbAddr, redisPrefix: prefix, zoneRefreshInterval: 50 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- run(ctx, slog.New(slog.DiscardHandler), cfg) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("run returned %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Error("run did not return after its context was cancelled")
		}
	})

	// 等就绪探测通过。
	deadline := time.Now().Add(20 * time.Second)
	for {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+cfg.httpAddr+"/readyz", nil)
		res, err := http.DefaultClient.Do(req)
		if err == nil {
			res.Body.Close()
			if res.StatusCode == http.StatusOK {
				break
			}
		}
		select {
		case err := <-done:
			t.Fatalf("run exited before becoming ready: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("service did not become ready")
		}
		time.Sleep(20 * time.Millisecond)
	}

	conn, err := grpcx.Dial(cfg.grpcAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := locationv1.NewLocationServiceClient(conn)
	pb := func(p geo.Point) *locationv1.Point { return &locationv1.Point{Lat: p.Lat, Lng: p.Lng} }

	stores, err := client.NearbyStores(t.Context(), &locationv1.NearbyStoresRequest{Center: pb(center), RadiusM: 1000, Limit: 10})
	if err != nil || len(stores.GetStores()) != 1 || stores.GetStores()[0].GetStoreId() != 1 || stores.GetStores()[0].GetMerchantId() != 9 {
		t.Errorf("NearbyStores: %v, %v", stores.GetStores(), err)
	}

	check, err := client.CheckDelivery(t.Context(), &locationv1.CheckDeliveryRequest{StoreId: 1, Destination: pb(center)})
	if err != nil || !check.GetDeliverable() || check.GetZoneVersion() != 1 {
		t.Errorf("CheckDelivery: %v, %v", check, err)
	}
	// 错误的原因码经过 gRPC 之后还在。
	_, err = client.CheckDelivery(t.Context(), &locationv1.CheckDeliveryRequest{StoreId: 404, Destination: pb(center)})
	if !errx.Is(err, service.ReasonStoreNotFound) {
		t.Errorf("CheckDelivery for an unknown store: %v", err)
	}

	// 服务运行中改了配送范围：一个刷新间隔之后生效。
	zone.Vertices = []geo.Point{
		geo.Offset(center, 5000, 5000), geo.Offset(center, 6000, 5000), geo.Offset(center, 6000, 6000), geo.Offset(center, 5000, 6000),
	}
	if _, err := st.PutZones(t.Context(), []store.Zone{zone}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for {
		check, err := client.CheckDelivery(t.Context(), &locationv1.CheckDeliveryRequest{StoreId: 1, Destination: pb(center)})
		if err != nil {
			t.Fatal(err)
		}
		if !check.GetDeliverable() && check.GetZoneVersion() == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("zone change was not picked up: %v", check)
		}
		time.Sleep(20 * time.Millisecond)
	}

	report, err := client.ReportRiderLocation(t.Context(), &locationv1.ReportRiderLocationRequest{
		RiderId: 5, CityId: 1, Position: pb(geo.Offset(center, 300, 0)), ReportedAtMs: time.Now().UnixMilli(),
	})
	if err != nil || !report.GetAccepted() {
		t.Fatalf("ReportRiderLocation: %v, %v", report, err)
	}
	riders, err := client.NearbyRiders(t.Context(), &locationv1.NearbyRidersRequest{CityId: 1, Center: pb(center), RadiusM: 1000, Limit: 10})
	if err != nil || len(riders.GetRiders()) != 1 || riders.GetRiders()[0].GetRiderId() != 5 {
		t.Errorf("NearbyRiders: %v, %v", riders.GetRiders(), err)
	}
	if _, err := client.SetRiderOffline(t.Context(), &locationv1.SetRiderOfflineRequest{RiderId: 5, CityId: 1}); err != nil {
		t.Errorf("SetRiderOffline: %v", err)
	}
	riders, err = client.NearbyRiders(t.Context(), &locationv1.NearbyRidersRequest{CityId: 1, Center: pb(center), RadiusM: 1000, Limit: 10})
	if err != nil || len(riders.GetRiders()) != 0 {
		t.Errorf("NearbyRiders after going offline: %v, %v", riders.GetRiders(), err)
	}
	// 城市 2 不在库里。
	_, err = client.NearbyRiders(t.Context(), &locationv1.NearbyRidersRequest{CityId: 2, Center: pb(center), RadiusM: 1000, Limit: 10})
	if !errx.Is(err, service.ReasonCityNotFound) {
		t.Errorf("NearbyRiders for an unknown city: %v", err)
	}
}
