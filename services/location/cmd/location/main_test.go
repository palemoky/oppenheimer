package main

import (
	"context"
	"crypto/rand"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/palemoky/oppenheimer/api/eventx"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/grpcx"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/pkg/testkafka"
	"github.com/palemoky/oppenheimer/pkg/testredis"
	"github.com/palemoky/oppenheimer/services/location"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

func TestLoadConfig(t *testing.T) {
	for _, k := range []string{"HTTP_ADDR", "GRPC_ADDR", "MYSQL_DSN", "GEO_REDIS_ADDR", "ZONE_REFRESH_INTERVAL", "DRAIN_DELAY", "KAFKA_BROKERS", "KAFKA_PREFIX", "ORDER_EVENTS_CONCURRENCY"} {
		t.Setenv(k, "")
	}
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.httpAddr != ":8087" || cfg.grpcAddr != ":9087" || cfg.geoRedisAddr != "127.0.0.1:6381" || cfg.zoneRefreshInterval != 5*time.Second ||
		len(cfg.kafkaBrokers) != 1 || cfg.kafkaBrokers[0] != "127.0.0.1:9092" || cfg.orderEventsConcurrency != defaultOrderEventsConcurrency {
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
	t.Setenv("ZONE_REFRESH_INTERVAL", "")
	t.Setenv("ORDER_EVENTS_CONCURRENCY", "1")
	if cfg, err := loadConfig(); err != nil || cfg.orderEventsConcurrency != 1 {
		t.Errorf("ORDER_EVENTS_CONCURRENCY=1: %+v, %v", cfg, err)
	}
	for _, bad := range []string{"0", "-2", "many"} {
		t.Setenv("ORDER_EVENTS_CONCURRENCY", bad)
		if _, err := loadConfig(); err == nil {
			t.Errorf("ORDER_EVENTS_CONCURRENCY=%q accepted", bad)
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

// TestRunServesEveryRPC 把整个服务起起来，经过真的 gRPC 把接口各调一遍，并让一条 paid 事件经过真的 Kafka
// 走完派单：查的是入口里的装配（迁移、全量装载配送范围、城市列表、位置索引、消费者、后台任务、中继、端口），
// 每一块自己的逻辑在各自的包里测。
func TestRunServesEveryRPC(t *testing.T) {
	brokers := testkafka.New(t)
	// 这一次运行自己的一组 topic，测试结束时删掉。服务启动时发现它们已经在了，不会再建。
	kafkaPrefix := "t" + strings.ToLower(rand.Text()) + "."
	for _, name := range []string{eventx.OrderEvents, eventx.TopicDispatchEvents} {
		topic := eventx.Topic(kafkaPrefix, name)
		testkafka.TopicNamed(t, brokers, topic, eventx.Partitions)
		testkafka.TopicNamed(t, brokers, topic+eventx.DLQSuffix, eventx.Partitions)
	}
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
		kafkaBrokers: brokers, kafkaPrefix: kafkaPrefix,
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
	if !errx.Is(err, errx.ReasonStoreNotFound) {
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
	// 派单：一条带配送的 paid 事件经过 Kafka 进来，派给唯一在线的骑手 5；他接单、送达，三个事件经中继发出去。
	producer, err := kafkax.NewProducer(t.Context(), kafkax.Config{Brokers: brokers, ClientID: "location-test"})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	key, value, err := eventx.MarshalOrderEvent(&eventv1.OrderEvent{
		OrderId: 77, UserId: 7, OccurTime: timestamppb.Now(),
		Body: &eventv1.OrderEvent_Paid{Paid: &eventv1.OrderPaid{PaymentId: 1, Delivery: &eventv1.PaidDelivery{StoreId: 1, Lat: center.Lat, Lng: center.Lng}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if errs, err := producer.Send(t.Context(), kafkax.Record{Topic: eventx.Topic(kafkaPrefix, eventx.OrderEvents), Key: key, Value: value}); err != nil || errs[0] != nil {
		t.Fatalf("publish paid event: %v, %v", errs, err)
	}
	dispatches := locationv1.NewDispatchServiceClient(conn)
	var mine *locationv1.Dispatch
	deadline = time.Now().Add(30 * time.Second)
	for mine == nil {
		got, err := dispatches.GetRiderDispatch(t.Context(), &locationv1.GetRiderDispatchRequest{RiderId: 5})
		if err != nil {
			t.Fatalf("GetRiderDispatch: %v", err)
		}
		if mine = got.GetDispatch(); mine == nil {
			if time.Now().After(deadline) {
				t.Fatal("the paid order was not offered to the rider")
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	if mine.GetOrderId() != 77 || mine.GetStatus() != locationv1.DispatchStatus_DISPATCH_STATUS_OFFERED || mine.GetDestination() == nil {
		t.Errorf("rider dispatch = %v", mine)
	}
	// 上报的应答告诉他有单；他不再出现在附近的骑手里。
	report, err = client.ReportRiderLocation(t.Context(), &locationv1.ReportRiderLocationRequest{
		RiderId: 5, CityId: 1, Position: pb(geo.Offset(center, 300, 0)), ReportedAtMs: time.Now().UnixMilli(),
	})
	if err != nil || !report.GetHasDispatch() {
		t.Errorf("report while a dispatch is offered: %v, %v", report, err)
	}
	riders, err = client.NearbyRiders(t.Context(), &locationv1.NearbyRidersRequest{CityId: 1, Center: pb(center), RadiusM: 1000, Limit: 10})
	if err != nil || len(riders.GetRiders()) != 0 {
		t.Errorf("NearbyRiders while the only rider is busy: %v, %v", riders.GetRiders(), err)
	}
	if _, err := dispatches.AcceptDispatch(t.Context(), &locationv1.AcceptDispatchRequest{OrderId: 77, RiderId: 5, Attempt: mine.GetAttempt()}); err != nil {
		t.Fatalf("AcceptDispatch: %v", err)
	}
	// 接单之后下单的人看得到骑手的位置（经过 gRPC 和带开关、熔断器的那一层，ADR-0086）；送达之后看不到，见下面。
	tracked, err := dispatches.GetDispatch(t.Context(), &locationv1.GetDispatchRequest{OrderId: 77, UserId: 7})
	if err != nil {
		t.Fatalf("GetDispatch while the rider delivers: %v", err)
	}
	if loc, want := tracked.GetRiderLocation(), geo.Offset(center, 300, 0); loc == nil ||
		geo.Haversine(want, geo.Point{Lat: loc.GetPosition().GetLat(), Lng: loc.GetPosition().GetLng()}) > 1 || loc.GetReportedAtMs() == 0 {
		t.Errorf("rider location for the user = %v, want about %v", loc, want)
	}
	// 错误的原因码经过 gRPC 之后还在：接了之后不能再拒。
	_, err = dispatches.RejectDispatch(t.Context(), &locationv1.RejectDispatchRequest{OrderId: 77, RiderId: 5, Attempt: mine.GetAttempt()})
	if !errx.Is(err, errx.ReasonDispatchNotOffered) {
		t.Errorf("RejectDispatch after accepting: %v", err)
	}
	if _, err := dispatches.CompleteDispatch(t.Context(), &locationv1.CompleteDispatchRequest{OrderId: 77, RiderId: 5}); err != nil {
		t.Fatalf("CompleteDispatch: %v", err)
	}
	seen, err := dispatches.GetDispatch(t.Context(), &locationv1.GetDispatchRequest{OrderId: 77, UserId: 7})
	if err != nil || seen.GetDispatch().GetStatus() != locationv1.DispatchStatus_DISPATCH_STATUS_DELIVERED || seen.GetRiderLocation() != nil {
		t.Errorf("GetDispatch: %v, %v", seen, err)
	}
	// 中继把 accepted、delivered 两个事件发了出去。
	deadline = time.Now().Add(15 * time.Second)
	for {
		var total, published int
		if err := db.QueryRowContext(t.Context(), "SELECT COUNT(*), COUNT(published_at) FROM outbox").Scan(&total, &published); err != nil {
			t.Fatal(err)
		}
		if total == 2 && published == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("outbox: %d rows, %d published; want 2 and 2", total, published)
		}
		time.Sleep(50 * time.Millisecond)
	}
	// 送达之后他又是空闲的。
	riders, err = client.NearbyRiders(t.Context(), &locationv1.NearbyRidersRequest{CityId: 1, Center: pb(center), RadiusM: 1000, Limit: 10})
	if err != nil || len(riders.GetRiders()) != 1 {
		t.Errorf("NearbyRiders after delivery: %v, %v", riders.GetRiders(), err)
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
	if !errx.Is(err, errx.ReasonCityNotFound) {
		t.Errorf("NearbyRiders for an unknown city: %v", err)
	}
}
