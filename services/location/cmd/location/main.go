// Command location 是 location 服务的入口。
package main

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"

	"github.com/palemoky/oppenheimer/api/eventx"
	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/app"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/grpcx"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/logx"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/pkg/outbox"
	"github.com/palemoky/oppenheimer/pkg/redisx"
	"github.com/palemoky/oppenheimer/services/location"
	"github.com/palemoky/oppenheimer/services/location/internal/dispatch"
	"github.com/palemoky/oppenheimer/services/location/internal/opsmap"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
	"github.com/palemoky/oppenheimer/services/location/internal/service"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
	"github.com/palemoky/oppenheimer/services/location/internal/storeindex"
	"github.com/palemoky/oppenheimer/services/location/internal/zone"
)

const serviceName = "location"

// redisSetupTimeout 是启动时探测 Redis 的时限。到时还连不上也照样启动（redisx.OpenLazy），
// 它只是不让一个卡住的连接拖住启动。
const redisSetupTimeout = 10 * time.Second

// kafkaStartTimeout 是启动时连接 Kafka、确认 topic 的时限。broker 不可达时尽快失败退出，由编排系统重启。
const kafkaStartTimeout = 30 * time.Second

// defaultOrderEventsConcurrency 是 ORDER_EVENTS_CONCURRENCY 的默认值：订单事件（order.events）的消费者在一个分区内
// 同时处理的消息数。
//
// 为什么不是 1：处理一条 paid 事件至少提交两次事务（建派单、派给骑手），集群上一次提交在别的服务也在写的时候要
// 80 到 120 毫秒（三套 MySQL 的提交排在两块共用的盘的 fsync 后面）。分区内串行、4 个分区时每秒只建得出十三四条派单，
// 每秒 40 单时积压一直涨（docs/plan/phase-10-lbs.md 的压测第 3 轮）。并行之后多个事务一起提交，能合进同一次组提交。
//
// 为什么可以并行：消息的 key 是订单号，同一笔订单的事件仍然串行；建派单按订单号幂等；找骑手本来就和别的分区、
// 另一个副本、后台的匹配任务、骑手的接单拒单并发，占用由数据库在事务里裁决（设计文档 10b 的 5.4），
// 分区内并行没有带来新的竞争，只是冲突（dispatch.offer.conflicts）可能变多。
//
// 上限怎么算：最坏情况一个副本拿到全部 4 个分区，在途 4 x 4 = 16 个事务，连接池默认 50（pkg/mysqlx），
// 剩下的留给骑手的接单、拒单、送达和后台任务。改大之前先算这个数。
const defaultOrderEventsConcurrency = 4

type config struct {
	httpAddr string
	grpcAddr string
	mysqlDSN string
	// geoRedisAddr 是骑手位置索引所在的 Redis（compose 里的 redis-geo，设计文档 10a 第 6 节）。
	geoRedisAddr string
	redisPrefix  string

	// 派单（设计文档 10b 第 5 节）消费 order.events、经 outbox 发 dispatch.events。
	kafkaBrokers []string
	kafkaPrefix  string
	// orderEventsConcurrency 是订单事件的消费者每个分区的并发度，见 defaultOrderEventsConcurrency。
	orderEventsConcurrency int

	// zoneRefreshInterval 是配送范围增量刷新的间隔，见 zone.DefaultRefreshInterval。
	zoneRefreshInterval time.Duration

	// opsMapTileURL、opsMapTileAttribution 是运维地图的底图地址和署名（ADR-0085），空着用 OpenStreetMap 官方的。
	opsMapTileURL         string
	opsMapTileAttribution string

	// drainDelay 是收到退出信号后摘流的等待，见 app.Options.DrainDelay。
	drainDelay time.Duration
}

func loadConfig() (config, error) {
	cfg := config{
		// 8086 是 recon 的，所以跳一个。
		httpAddr:     cmp.Or(os.Getenv("HTTP_ADDR"), ":8087"),
		grpcAddr:     cmp.Or(os.Getenv("GRPC_ADDR"), ":9087"),
		mysqlDSN:     cmp.Or(os.Getenv("MYSQL_DSN"), "root:oppenheimer@tcp(127.0.0.1:3306)/location_db"),
		geoRedisAddr: cmp.Or(os.Getenv("GEO_REDIS_ADDR"), "127.0.0.1:6381"),
		redisPrefix:  os.Getenv("REDIS_PREFIX"),
		kafkaBrokers: strings.FieldsFunc(cmp.Or(os.Getenv("KAFKA_BROKERS"), "127.0.0.1:9092"),
			func(r rune) bool { return r == ',' || r == ' ' }),
		kafkaPrefix: os.Getenv("KAFKA_PREFIX"),

		opsMapTileURL:         os.Getenv("OPS_MAP_TILE_URL"),
		opsMapTileAttribution: os.Getenv("OPS_MAP_TILE_ATTRIBUTION"),

		zoneRefreshInterval:    zone.DefaultRefreshInterval,
		orderEventsConcurrency: defaultOrderEventsConcurrency,
	}
	if v := os.Getenv("ORDER_EVENTS_CONCURRENCY"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return config{}, fmt.Errorf("ORDER_EVENTS_CONCURRENCY: must be an integer of at least 1, got %q", v)
		}
		cfg.orderEventsConcurrency = n
	}
	if v := os.Getenv("ZONE_REFRESH_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return config{}, fmt.Errorf("ZONE_REFRESH_INTERVAL: invalid duration %q", v)
		}
		cfg.zoneRefreshInterval = d
	}
	d, err := app.DrainDelayFromEnv()
	if err != nil {
		return config{}, err
	}
	cfg.drainDelay = d
	return cfg, nil
}

func main() {
	logger := logx.New(serviceName, os.Stdout, logx.LevelFromEnv())
	slog.SetDefault(logger)

	cfg, err := loadConfig()
	if err != nil {
		logger.Error("invalid config", "error", err)
		os.Exit(1)
	}
	if err := run(context.Background(), logger, cfg); err != nil {
		logger.Error("service exited with error", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, cfg config) error {
	// 链路和指标最先装配、最后关闭：其他组件停止时产生的 span 也要发出去。
	shutdownTelemetry, err := otelx.Setup(ctx, serviceName, logger)
	if err != nil {
		return err
	}
	defer otelx.Shutdown(ctx, shutdownTelemetry, logger)

	// 自己的主库：门店和配送范围都在里面，连不上就启动失败。
	db, err := mysqlx.Open(ctx, mysqlx.Config{DSN: cfg.mysqlDSN})
	if err != nil {
		return fmt.Errorf("open mysql: %w", err)
	}
	// 在 app.RunWith 返回、所有组件停止之后再关，在途请求还要用连接池。
	defer db.Close()

	if err := mysqlx.Migrate(ctx, db, location.Migrations, location.MigrationsDir); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	// 位置索引的 Redis 此刻连不上也照样启动：NearbyStores、CheckDelivery 不依赖它，
	// 骑手的三个接口在它恢复之前答降级错误（设计文档 10a 第 6 节）。
	rctx, cancel := context.WithTimeout(ctx, redisSetupTimeout)
	rdb, err := redisx.OpenLazy(rctx, redisx.Config{Addr: cfg.geoRedisAddr}, logger)
	cancel()
	if err != nil {
		return fmt.Errorf("open geo redis: %w", err)
	}
	defer rdb.Close()

	// 配送范围先全量装进内存再开始服务：装不进来就启动失败。空着缓存对外服务的话，
	// 每一次 CheckDelivery 都会答“门店没有配送范围”，比不服务更糟。
	st := store.New(db)
	zones := zone.NewCache(st, logger)
	if err := zones.Refresh(ctx); err != nil {
		return fmt.Errorf("load delivery zones: %w", err)
	}
	zoneStats := zones.Stats()
	logger.InfoContext(ctx, "delivery zones loaded", "zones", zoneStats.Zones, "version", zoneStats.Version)
	unregisterZoneMetrics, err := zones.RegisterMetrics()
	if err != nil {
		return fmt.Errorf("register zone metrics: %w", err)
	}
	defer unregisterZoneMetrics()
	zoneLoop, err := zones.Loop(cfg.zoneRefreshInterval)
	if err != nil {
		return fmt.Errorf("new zone refresh loop: %w", err)
	}

	// 骑手的位置索引。城市的列表启动时从库里读一次：10a 里城市是灌进去的固定数据，加城市要重启。
	cities, err := st.CityIDs(ctx)
	if err != nil {
		return fmt.Errorf("load cities: %w", err)
	}
	// 降级开关（设计文档 1d 的 6.9）。现在只有骑手的位置索引一个，在 NewRiders 里登记。
	// 派单没有自己的开关：它找骑手靠位置索引，这个开关关着时派单留在 PENDING，和 Redis 不可用是同一条路。
	switches := degrade.New(serviceName, logger)
	riders := service.NewRiders(service.RidersConfig{
		Index:    rider.New(rdb, rider.Config{Prefix: cfg.redisPrefix}),
		Cities:   cities,
		Switches: switches,
		Logger:   logger,
	})
	// 开关都登记完了。名字写错在这里就拒绝启动：被悄悄忽略的话，人以为关了其实没关。
	if err := switches.Apply(os.Getenv(degrade.Env)); err != nil {
		return err
	}
	sweepLoop, err := riders.SweepLoop(rider.DefaultSweepInterval)
	if err != nil {
		return fmt.Errorf("new rider sweep loop: %w", err)
	}

	// 对外服务的门店索引是 GeoHash 前缀（ADR-0046）。另外几种只在对拍测试和基准里跑。
	svc := service.New(storeindex.NewGeoHash(db), zones, riders, logger)

	// 派单（设计文档 10b 第 5 节，ADR-0064）。和位置服务在一个进程里，但只通过 dispatch.Riders 这一个接口碰位置索引。
	// Kafka 在启动时要连得上（和别的服务一样）；运行中 Kafka 不可用时消费和中继停住等它，对外的接口不受影响。
	startCtx, cancelStart := context.WithTimeout(ctx, kafkaStartTimeout)
	defer cancelStart()
	kafkaCfg := kafkax.Config{Brokers: cfg.kafkaBrokers, ClientID: serviceName}
	orderTopic := eventx.Topic(cfg.kafkaPrefix, eventx.OrderEvents)
	dispatchTopic := eventx.Topic(cfg.kafkaPrefix, eventx.TopicDispatchEvents)
	if err := ensureTopics(startCtx, kafkaCfg, orderTopic, dispatchTopic); err != nil {
		return err
	}
	producer, err := kafkax.NewProducer(startCtx, kafkaCfg)
	if err != nil {
		return fmt.Errorf("create kafka producer: %w", err)
	}
	defer producer.Close()
	// 中继每个实例各跑一个，不抢锁：位置服务手边没有适合放锁的 Redis（redis-geo 不持久化，也不该为这个多一个依赖）。
	// 两个中继同时发同一行只会多发一次，DispatchEvent 的消费者按至少一次投递设计。
	relay, err := outbox.NewRelay(outbox.RelayConfig{Name: serviceName, DB: db, Sender: producer, Logger: logger})
	if err != nil {
		return fmt.Errorf("create outbox relay: %w", err)
	}
	dispatches := dispatch.NewStore(db, dispatchTopic)
	engine := dispatch.NewEngine(dispatch.Config{
		Store:  dispatches,
		Riders: riders,
		Logger: logger,
		Now:    func() time.Time { return time.Now().UTC() },
	})
	unregisterDispatchMetrics, err := engine.RegisterMetrics()
	if err != nil {
		return fmt.Errorf("register dispatch metrics: %w", err)
	}
	defer unregisterDispatchMetrics()
	dispatchLoops, err := engine.Loops(service.ErrDegraded)
	if err != nil {
		return err
	}
	orderEvents, err := kafkax.NewConsumer(startCtx, kafkax.ConsumerConfig{
		Config:    kafkaCfg,
		Group:     eventx.Group(cfg.kafkaPrefix, eventx.GroupLocationOrderEvents),
		Topics:    []string{orderTopic},
		Logger:    logger,
		DLQSuffix: eventx.DLQSuffix,
		// 普通错误不设重试上限（ADR-0021）：handler 返回普通错误只在自己的库不可用时，后面的每条消息都会同样失败，
		// 挪走一条没有用，而且 paid 事件是这笔订单得到派单的唯一途径。死信只收 handler 标成 Permanent 的
		// （解不开、没有订单号、门店不存在）。位置索引不可用不是错误：派单照样建好，留在 PENDING。
		MaxAttempts: math.MaxInt,
		RetryMax:    5 * time.Second,
		// 分区内按订单号并行，见 defaultOrderEventsConcurrency。
		Concurrency: cfg.orderEventsConcurrency,
	}, engine.OrderEventHandler(dispatch.DefaultEventTimeout))
	if err != nil {
		return fmt.Errorf("create order events consumer: %w", err)
	}

	// 先绑定两个端口，任何一个冲突都在开始服务前暴露。
	readiness := &app.Readiness{}
	admin := app.AdminMux(serviceName, readiness)
	switches.Register(admin)
	// 运维看的地图（/ops/map）：骑手、门店、配送范围、在途的派单。只读，和 /degrade 一样只在管理端口上。
	if err := opsmap.Register(admin, opsmap.Config{
		Riders:          riders,
		Stores:          st,
		Zones:           zones,
		Dispatches:      dispatches,
		TileURL:         cfg.opsMapTileURL,
		TileAttribution: cfg.opsMapTileAttribution,
		Logger:          logger,
	}); err != nil {
		return err
	}
	httpServer, err := app.ListenHTTP(ctx, "http", cfg.httpAddr, admin)
	if err != nil {
		return err
	}
	// 调试端口（pprof）：DEBUG_ADDR 没设就不开。
	debugServer, err := app.ListenDebug(ctx, logger)
	if err != nil {
		return err
	}
	grpcServer, err := grpcx.Listen(ctx, logger, "grpc", cfg.grpcAddr, func(s *grpc.Server) {
		locationv1.RegisterLocationServiceServer(s, svc)
		locationv1.RegisterDispatchServiceServer(s, dispatch.NewServer(engine))
	})
	if err != nil {
		return err
	}
	logger.InfoContext(ctx, "listening", "http_addr", httpServer.Addr().String(), "grpc_addr", grpcServer.Addr().String())

	// app.RunWith 按相反顺序停止：先摘流，再停 gRPC（骑手不再能接单、送达），然后停消费者和派单的三个后台任务
	// （不再产生新的状态转换），再停中继（它最后一轮把刚写的 DispatchEvent 发出去），然后是 HTTP 和另外两个后台任务
	// （配送范围的刷新、过期骑手的清理；晚一点停没有坏处），调试端口最后。
	components := []app.Component{sweepLoop, zoneLoop, httpServer, relay}
	for _, l := range dispatchLoops {
		components = append(components, l)
	}
	components = append(components, orderEvents, grpcServer)
	return app.RunWith(ctx, logger, app.Options{Readiness: readiness, DrainDelay: cfg.drainDelay},
		app.WithDebug(debugServer, components...)...)
}

// ensureTopics 确保派单用到的 topic 和各自的死信 topic 存在。
//
// order.events 由发布方（订单服务）和各个消费方各自声明：谁先启动都不会因为 topic 不存在而失败，
// EnsureTopics 对已经存在的 topic 不做任何修改。
func ensureTopics(ctx context.Context, cfg kafkax.Config, topics ...string) error {
	client, err := kafkax.NewClient(ctx, cfg)
	if err != nil {
		return fmt.Errorf("connect kafka: %w", err)
	}
	defer client.Close()
	specs := make([]kafkax.TopicSpec, 0, 2*len(topics))
	for _, topic := range topics {
		specs = append(specs,
			kafkax.TopicSpec{Name: topic, Partitions: eventx.Partitions},
			kafkax.TopicSpec{Name: topic + eventx.DLQSuffix, Partitions: eventx.Partitions})
	}
	if err := kafkax.EnsureTopics(ctx, client, specs...); err != nil {
		return fmt.Errorf("ensure kafka topics: %w", err)
	}
	return nil
}
