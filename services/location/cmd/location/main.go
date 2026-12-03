// Command location 是 location 服务的入口。
package main

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"google.golang.org/grpc"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/app"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/grpcx"
	"github.com/palemoky/oppenheimer/pkg/logx"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/pkg/redisx"
	"github.com/palemoky/oppenheimer/services/location"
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

type config struct {
	httpAddr string
	grpcAddr string
	mysqlDSN string
	// geoRedisAddr 是骑手位置索引所在的 Redis（compose 里的 redis-geo，设计文档 10a 第 6 节）。
	geoRedisAddr string
	redisPrefix  string

	// zoneRefreshInterval 是配送范围增量刷新的间隔，见 zone.DefaultRefreshInterval。
	zoneRefreshInterval time.Duration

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

		zoneRefreshInterval: zone.DefaultRefreshInterval,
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

	// 先绑定两个端口，任何一个冲突都在开始服务前暴露。
	readiness := &app.Readiness{}
	admin := app.AdminMux(serviceName, readiness)
	switches.Register(admin)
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
	})
	if err != nil {
		return err
	}
	logger.InfoContext(ctx, "listening", "http_addr", httpServer.Addr().String(), "grpc_addr", grpcServer.Addr().String())

	// app.RunWith 按相反顺序停止：先摘流，再停 gRPC、HTTP，然后是两个后台任务（配送范围的刷新、过期骑手的清理；
	// 在途的请求还在用它们维护的数据，晚一点停没有坏处），调试端口最后。
	return app.RunWith(ctx, logger, app.Options{Readiness: readiness, DrainDelay: cfg.drainDelay},
		app.WithDebug(debugServer, sweepLoop, zoneLoop, httpServer, grpcServer)...)
}
