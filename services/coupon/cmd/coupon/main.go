// Command coupon 是 coupon（优惠券）服务的入口。
//
// 不带参数时启动服务：gRPC（领券、查券、锁定、核销、释放）和 order.events 的消费者。
// 子命令 template、batch 往库里建券模板和批次（见 admin.go），给本机、测试脚本和运维用。
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"

	"github.com/palemoky/oppenheimer/api/eventx"
	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/app"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/fault"
	"github.com/palemoky/oppenheimer/pkg/grpcx"
	"github.com/palemoky/oppenheimer/pkg/idgen"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/logx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/pkg/outbox"
	"github.com/palemoky/oppenheimer/pkg/redisx"
	"github.com/palemoky/oppenheimer/pkg/sharding"
	"github.com/palemoky/oppenheimer/pkg/stockgate"
	"github.com/palemoky/oppenheimer/pkg/worker"
	"github.com/palemoky/oppenheimer/services/coupon/internal/service"
)

const serviceName = "coupon"

// kafkaSetupTimeout 是启动时连接 Kafka、建 topic 的时限。broker 不可达时尽快失败退出，
// 交给编排系统重启，而不是无限期卡在启动阶段。
const kafkaSetupTimeout = 30 * time.Second

// defaultEventConcurrency 是 ORDER_EVENTS_CONCURRENCY 的默认值：order.events 的消费者在一个分区内同时处理的消息数。
//
// 和 inventory 用同一个数、同一个依据（见那边的同名常量）：消息的 key 是订单号，同一笔订单的事件仍然串行；
// 处理一条事件只碰这笔订单的锁定记录和它锁着的那张券，不同订单之间没有共用的行；核销和释放以订单号幂等。
// 没有用券的订单的事件不查库，直接跳过。
const defaultEventConcurrency = 8

type config struct {
	httpAddr string
	grpcAddr string
	// mysqlDSN 是全局库（模板、批次、配额账）；shardDSNs 是分片库，第 i 个是 coupon_db_i，个数决定布局。
	mysqlDSN  string
	shardDSNs []string
	// grantLimit 是一份配额最多多少张（COUPON_GRANT_MAX，默认 500）。1 相当于没有配额：每张券都改一次全局库的批次行。
	grantLimit   int64
	kafkaBrokers []string
	kafkaPrefix  string
	// workerID 是券号的节点号；idgen.Leased 表示从 coupon 自己的库里租一个。
	workerID int64
	// eventConcurrency 是 order.events 的消费者每个分区的并发度，见 defaultEventConcurrency。
	eventConcurrency int
	// expireInterval 是过期任务两轮之间的间隔（EXPIRE_INTERVAL，默认 1 分钟），见 newExpirer。
	expireInterval time.Duration
	// drainDelay 是收到退出信号后摘流的等待，见 app.Options.DrainDelay。
	drainDelay time.Duration

	// 领券第二版（设计文档 8b（五），ADR-0072）。闸门在 redisAddr 的 Redis 上，键的前缀是 redisPrefix 加 "coupon:"
	// （集群上和 order 的库存闸门共用 redis-gate，靠前缀分开）。Redis 是可选的依赖：连不上时进程照样起来，
	// gated 的批次答“暂时不可用”，direct 的批次和其他接口不受影响。
	redisAddr   string
	redisPrefix string
	// redisPoolSize 是闸门 Redis 的连接池大小（REDIS_POOL_SIZE），不设时用 redisx.DefaultPoolSize。
	// 受理、落库、回收、内存采样、结果不明的受理的核对共用这个池子。2026-12-21 的 C2 那一轮过载时两个副本各 32 条全部在用，
	// 每次调用平均在池子上等 0.2 秒（阶段计划 8“阶段 8 留下的三个问题”）；这个变量是为了在集群上换一个数再量，默认值没有动。
	redisPoolSize int
	// backlog 是受理的背压，按 slot 计数；reaper 是回收任务的配置；landMaxBatch 是落库一个事务最多多少条消息。
	backlog      stockgate.BacklogLimit
	reaper       service.GateReaperConfig
	landMaxBatch int
	// gateMemoryPercent 是闸门内存到上限的百分之多少就停止受理 gated 的领券。
	gateMemoryPercent int
}

// 领券第二版的默认值。
const (
	// defaultClaimMaxQueue 是 CLAIM_MAX_QUEUE 的默认值：一个 slot 上等着落库的领券数上限。
	// 应取“一个 slot 的落库吞吐 × 允许的等待”。落库吞吐还没有在集群上量过，先按每秒 400 张、等 5 秒取；压测之后再定。
	defaultClaimMaxQueue = 2000
	// defaultClaimMaxStale 是 CLAIM_MAX_STALE 的默认值：一个 slot 上允许排队超过 CLAIM_MAX_WAIT 的占用个数
	// （零星的孤儿），也是落库没有动静时放进来探路的个数。
	defaultClaimMaxStale = 16
	// defaultLandMaxBatch 是 CLAIM_LAND_MAX_BATCH 的默认值。一条消息在事务里是四五条语句，
	// 200 条是八九百次往返，本机库上几百毫秒；再大事务拿着配额行和用户计数行的锁的时间也跟着长。
	defaultLandMaxBatch = 200
)

func loadConfig() (config, error) {
	cfg := config{
		httpAddr: cmp.Or(os.Getenv("HTTP_ADDR"), ":8088"),
		grpcAddr: cmp.Or(os.Getenv("GRPC_ADDR"), ":9088"),
		mysqlDSN: cmp.Or(os.Getenv("MYSQL_DSN"), "root:oppenheimer@tcp(127.0.0.1:3306)/coupon_db"),
		shardDSNs: splitList(cmp.Or(os.Getenv("MYSQL_SHARD_DSNS"),
			"root:oppenheimer@tcp(127.0.0.1:3306)/coupon_db_0,root:oppenheimer@tcp(127.0.0.1:3306)/coupon_db_1")),
		grantLimit:       service.DefaultGrantLimit,
		kafkaBrokers:     splitList(cmp.Or(os.Getenv("KAFKA_BROKERS"), "127.0.0.1:9092")),
		kafkaPrefix:      os.Getenv("KAFKA_PREFIX"),
		workerID:         idgen.Leased,
		eventConcurrency: defaultEventConcurrency,
		expireInterval:   time.Minute,
		redisAddr:        cmp.Or(os.Getenv("REDIS_ADDR"), "127.0.0.1:6379"),
		redisPrefix:      os.Getenv("REDIS_PREFIX") + "coupon:",
	}
	// 没设 WORKER_ID 就从 coupon 的库里租一个节点号（ADR-0028），设了就固定用它（本机、测试脚本）。
	// 券号和订单号、支付单号是各自独立的号段，节点号只要在 coupon 的实例之间不重复。
	if v := os.Getenv("WORKER_ID"); v != "" {
		id, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return config{}, fmt.Errorf("parse WORKER_ID: %w", err)
		}
		if id < 0 || id > idgen.MaxWorkerID {
			return config{}, fmt.Errorf("WORKER_ID must be in [0, %d], or unset to lease one", idgen.MaxWorkerID)
		}
		cfg.workerID = id
	}
	if v := os.Getenv("ORDER_EVENTS_CONCURRENCY"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return config{}, fmt.Errorf("ORDER_EVENTS_CONCURRENCY: want a positive integer, got %q", v)
		}
		cfg.eventConcurrency = n
	}
	if v := os.Getenv("COUPON_GRANT_MAX"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 1 {
			return config{}, fmt.Errorf("COUPON_GRANT_MAX: want a positive integer, got %q", v)
		}
		cfg.grantLimit = n
	}
	if v := os.Getenv("EXPIRE_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return config{}, fmt.Errorf("EXPIRE_INTERVAL: want a positive duration, got %q", v)
		}
		cfg.expireInterval = d
	}
	d, err := app.DrainDelayFromEnv()
	if err != nil {
		return config{}, err
	}
	cfg.drainDelay = d
	if err := loadGateConfig(&cfg); err != nil {
		return config{}, err
	}
	return cfg, nil
}

// loadGateConfig 读领券第二版的配置。
func loadGateConfig(cfg *config) (err error) {
	if cfg.reaper.Grace, err = envDuration("CLAIM_REAP_GRACE", service.DefaultGateReapGrace); err != nil {
		return err
	}
	if cfg.reaper.Interval, err = envDuration("CLAIM_REAP_INTERVAL", service.DefaultGateReapInterval); err != nil {
		return err
	}
	if cfg.backlog.MaxQueue, err = envInt("CLAIM_MAX_QUEUE", defaultClaimMaxQueue); err != nil {
		return err
	}
	if cfg.backlog.MaxStale, err = envInt("CLAIM_MAX_STALE", defaultClaimMaxStale); err != nil {
		return err
	}
	// 允许的等待默认是宽限期的一半：排队超过宽限期的占用会被回收，那个用户得到过 200、券却没有了。
	if cfg.backlog.MaxWait, err = envDuration("CLAIM_MAX_WAIT", cfg.reaper.Grace/2); err != nil {
		return err
	}
	if cfg.backlog.MaxWait >= cfg.reaper.Grace {
		return fmt.Errorf("CLAIM_MAX_WAIT (%s) must be shorter than CLAIM_REAP_GRACE (%s)", cfg.backlog.MaxWait, cfg.reaper.Grace)
	}
	// 索引里的条目留多久：见 service.DefaultGateIndexHorizon。不能短于“宽限期加回收任务的一轮”的两倍上下，
	// 否则还在排队的占用会被漏数；宽限期配得特别长时跟着它走。
	cfg.backlog.IndexHorizon = max(service.DefaultGateIndexHorizon, 2*cfg.reaper.Grace+cfg.reaper.Interval)
	// 闸门内存的水位（service 包的 gatememory.go），1 到 99。
	percent, err := envInt("CLAIM_GATE_MEMORY_WATERMARK_PERCENT", service.DefaultGateMemoryWatermarkPercent)
	if err != nil {
		return err
	}
	if percent > 99 {
		return errors.New("CLAIM_GATE_MEMORY_WATERMARK_PERCENT must be between 1 and 99")
	}
	cfg.gateMemoryPercent = int(percent)
	n, err := envInt("CLAIM_LAND_MAX_BATCH", defaultLandMaxBatch)
	if err != nil {
		return err
	}
	if n > 5000 {
		return errors.New("CLAIM_LAND_MAX_BATCH must not exceed 5000")
	}
	cfg.landMaxBatch = int(n)
	pool, err := envInt("REDIS_POOL_SIZE", redisx.DefaultPoolSize)
	if err != nil {
		return err
	}
	if pool > 1024 {
		return errors.New("REDIS_POOL_SIZE must not exceed 1024")
	}
	cfg.redisPoolSize = int(pool)
	return nil
}

// envInt 读一个正整数的环境变量，没设时用 def。
func envInt(key string, def int64) (int64, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s: want a positive integer, got %q", key, v)
	}
	return n, nil
}

// envDuration 读一个正的时长的环境变量，没设时用 def。
func envDuration(key string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s: want a positive duration, got %q", key, v)
	}
	return d, nil
}

// splitList 按逗号切分并去掉空白和空项。
func splitList(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

func main() {
	logger := logx.New(serviceName, os.Stdout, logx.LevelFromEnv())
	slog.SetDefault(logger)

	cfg, err := loadConfig()
	if err != nil {
		logger.Error("invalid config", "error", err)
		os.Exit(1)
	}
	if len(os.Args) > 1 {
		// 建模板、建批次：一次性的命令，结果打到标准输出，日志打到标准错误，不启动服务。
		if err := runAdmin(context.Background(), cfg, os.Args[1:], os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "coupon:", err)
			os.Exit(1)
		}
		return
	}
	if err := run(context.Background(), logger, cfg); err != nil {
		logger.Error("service exited with error", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, cfg config) error {
	// 链路和指标（设计文档 1d 第 8 节）。最先装配、最后关闭：其他组件停止时产生的 span 也要发出去。
	shutdownTelemetry, err := otelx.Setup(ctx, serviceName, logger)
	if err != nil {
		return err
	}
	defer otelx.Shutdown(ctx, shutdownTelemetry, logger)

	dbs, err := openDatabases(ctx, cfg)
	if err != nil {
		return err
	}
	// 在 app.RunWith 返回、所有组件停止之后再关，在途请求还要用连接池。
	defer dbs.Close()

	// 券号的节点号。租约表在 coupon 的全局库里。
	ids, idLease, err := idgen.Open(ctx, cfg.workerID, dbs.global, logger)
	if err != nil {
		return fmt.Errorf("open id generator: %w", err)
	}
	if idLease != nil {
		// 正常退出时由 app.RunWith 停（让出节点号）；这里兜的是装配中途失败的情况。Stop 可以重复调用。
		defer func() {
			sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer cancel()
			_ = idLease.Stop(sctx)
		}()
	}

	// 到期提醒经本地消息表发到 coupon.events（设计文档 8b（三）第 4 节）。
	// 中继不加互斥：coupon 没有 Redis，两个实例同时发只是多发几次，消息带 event-id，下游按它去重。
	// 写消息的只有提醒任务，它自己有库里的互斥锁，同一时刻只有一个实例在写。
	producer, err := newProducer(ctx, cfg)
	if err != nil {
		return err
	}
	defer producer.Close()
	// 每个分片库一张 outbox、一个中继。名字必须不同：event-id 是“中继名:行号”，行号是各库自己的自增列，
	// 两个库都会有 1 号行，名字相同的话两条不同的事件 id 相同，按 event-id 去重的下游会丢掉一条（设计文档 1c 的 2.4）。
	relays := make([]*outbox.Relay, len(dbs.shards))
	for i, db := range dbs.shards {
		relays[i], err = outbox.NewRelay(outbox.RelayConfig{
			Name: serviceName + "-" + strconv.Itoa(i), DB: db, Sender: producer, Logger: logger,
		})
		if err != nil {
			return fmt.Errorf("create outbox relay #%d: %w", i, err)
		}
	}

	// 降级开关（pkg/degrade）。能关的是后台任务和领券第二版的受理；请求路径上别的功能没有“关掉还能答”的做法。
	switches := degrade.New(serviceName, logger)

	// 领券第二版的闸门（设计文档 8b（五））。Redis 此刻连不上也照样起来（redisx.OpenLazy）。
	rctx, cancelRedis := context.WithTimeout(ctx, 5*time.Second)
	rdb, err := redisx.OpenLazy(rctx, redisx.Config{Addr: cfg.redisAddr, PoolSize: cfg.redisPoolSize}, logger)
	cancelRedis()
	if err != nil {
		return fmt.Errorf("open redis: %w", err)
	}
	defer func() { _ = rdb.Close() }()
	gateSwitch := switches.Switch("coupon_gate",
		"领券第二版的受理：关掉之后 gated 的批次答“暂时不可用”，已经放行的照常落库；direct 的批次不受影响")

	svc := service.New(dbs.store, ids, logger,
		service.WithGrantLimit(cfg.grantLimit),
		service.WithReminders(eventx.Topic(cfg.kafkaPrefix, eventx.TopicCouponEvents), func(db int) { relays[db].Kick() }),
		service.WithGate(stockgate.New(rdb, cfg.redisPrefix), producer, service.GateConfig{
			Topic: eventx.Topic(cfg.kafkaPrefix, eventx.TopicCouponClaims), Backlog: cfg.backlog, Off: gateSwitch.Off,
			MemoryWatermarkPercent: cfg.gateMemoryPercent,
		}))

	consumer, err := newOrderEventConsumer(ctx, logger, cfg, svc)
	if err != nil {
		return err
	}
	lander, err := newClaimConsumer(ctx, logger, cfg, svc)
	if err != nil {
		return err
	}
	// 回收任务不加互斥：几个副本同时回收是安全的（每笔占用的归还在 Redis 里原子执行，只有第一次生效）。
	reaper, err := service.NewGateReaper(svc, cfg.reaper)
	if err != nil {
		return err
	}
	// 每个副本各采各的：受理时看的是自己存下的那个数。
	gateMemory, err := service.NewGateMemoryWatcher(svc, 0)
	if err != nil {
		return err
	}

	expirer, err := newExpirer(logger, cfg, svc, switches)
	if err != nil {
		return err
	}
	if err := switches.Apply(os.Getenv(degrade.Env)); err != nil {
		return err
	}

	// 先绑定两个端口，任何一个冲突都在开始服务前暴露。
	// 内部端口：存活和就绪探测、降级开关。不经过 gateway。
	readiness := &app.Readiness{}
	admin := app.AdminMux(serviceName, readiness)
	switches.Register(admin)
	fault.Register(admin)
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
		couponv1.RegisterCouponServiceServer(s, svc)
	})
	if err != nil {
		return err
	}
	logger.InfoContext(ctx, "listening", "http_addr", httpServer.Addr().String(), "grpc_addr", grpcServer.Addr().String())

	// app.RunWith 按相反顺序停止：先摘流（DRAIN_DELAY），然后后台任务（等正在做的那一批）、消费者（在途事件处理完、位点提交），
	// 再 gRPC、HTTP、本地消息表的中继（后台任务停了之后再发一轮，把刚写的提醒带走），
	// 再 gRPC、HTTP，最后是节点号的租约（发号的组件都停了才让出）和调试端口。
	// MySQL 的连接在所有组件都停了之后才关（见上面的 defer）。
	components := make([]app.Component, 0, len(relays)+7)
	for _, r := range relays {
		components = append(components, r)
	}
	// 落库的消费者排在 gRPC 之前（后停）：受理停了之后它还在把已经放行的写进库里。
	components = append(components, lander, httpServer, grpcServer, consumer, expirer, reaper, gateMemory)
	if idLease != nil {
		components = append([]app.Component{idLease}, components...)
	}
	return app.RunWith(ctx, logger, app.Options{Readiness: readiness, DrainDelay: cfg.drainDelay},
		app.WithDebug(debugServer, components...)...)
}

// newExpirer 建后台任务的循环（设计文档 8b（三），ADR-0069）：每个实例都起，每一轮先抢库里的互斥锁，抢不到的那一轮跳过。
// 一轮做两件事，各有一个开关：
//   - 过期：把“过了有效期还标着 AVAILABLE”的券落成 EXPIRED。券能不能用不靠它（读的时候都拿有效期和现在比）。
//   - 到期提醒：到了提醒时间的券按用户合并成一条事件，写进本地消息表。
//
// 两件事关掉、出错停住都不影响任何请求。一件出错不挡另一件。
func newExpirer(logger *slog.Logger, cfg config, svc *service.Service, switches *degrade.Set) (*worker.Loop, error) {
	expire := switches.Switch("coupon_expire", "过期任务：把过了有效期的券落成 EXPIRED。关掉不影响券能不能用")
	remind := switches.Switch("coupon_remind", "到期提醒：关掉之后不发提醒，到了时间的券留着，打开后补发还没到期的")
	return worker.New(worker.Config{
		Name:     "coupon-expirer",
		Interval: cfg.expireInterval,
		Logger:   logger,
	}, func(ctx context.Context) error {
		var errs []error
		if !expire.Off() {
			res, err := svc.ExpireRound(ctx, service.SweepConfig{})
			if res.Expired > 0 || res.More {
				logger.InfoContext(ctx, "coupons expired", "expired", res.Expired, "lag", res.Lag.String(), "more", res.More)
			}
			errs = append(errs, err)
		}
		if !remind.Off() {
			res, err := svc.RemindRound(ctx, service.SweepConfig{})
			if res.Users > 0 || res.More {
				logger.InfoContext(ctx, "expiry reminders written", "users", res.Users, "coupons", res.Coupons, "more", res.More)
			}
			errs = append(errs, err)
		}
		return errors.Join(errs...)
	})
}

// newClaimConsumer 建 coupon.claims 的批消费者（领券第二版的落库，service.HandleClaims）。
//
// coupon.claims 的分区数等于券的 slot 数：受理时按用户的 slot 指定分区，一个分区的一批因此都在同一个 slot、同一个库里，
// 一批一个事务。分区数建好之后不能随便改：改了之后一批会跨 slot（落库仍然正确，只是一批拆成几个事务）。
//
// 重试不设上限的理由同 order.events 的消费者：库或者 Redis 坏了，后面的每一条都会同样失败，挪走没有用，
// 而一条被放弃的消息就是一个得到过 200 却没有券的人。死信只收数据本身不对的。
func newClaimConsumer(ctx context.Context, logger *slog.Logger, cfg config, svc *service.Service) (*kafkax.Consumer, error) {
	ctx, cancel := context.WithTimeout(ctx, kafkaSetupTimeout)
	defer cancel()

	kcfg := kafkax.Config{Brokers: cfg.kafkaBrokers, ClientID: serviceName}
	topic := eventx.Topic(cfg.kafkaPrefix, eventx.TopicCouponClaims)
	admin, err := kafkax.NewClient(ctx, kcfg)
	if err != nil {
		return nil, fmt.Errorf("connect kafka: %w", err)
	}
	defer admin.Close()
	err = kafkax.EnsureTopics(ctx, admin,
		kafkax.TopicSpec{Name: topic, Partitions: sharding.CouponSlots},
		kafkax.TopicSpec{Name: topic + eventx.DLQSuffix, Partitions: eventx.Partitions},
	)
	if err != nil {
		return nil, fmt.Errorf("ensure topics: %w", err)
	}
	consumer, err := kafkax.NewBatchConsumer(ctx, kafkax.BatchConsumerConfig{
		Config:      kcfg,
		Group:       eventx.Group(cfg.kafkaPrefix, eventx.GroupCouponClaims),
		Topics:      []string{topic},
		Logger:      logger,
		DLQSuffix:   eventx.DLQSuffix,
		MaxAttempts: math.MaxInt,
		RetryMax:    5 * time.Second,
		MaxBatch:    cfg.landMaxBatch,
	}, svc.HandleClaims)
	if err != nil {
		return nil, fmt.Errorf("new claim consumer: %w", err)
	}
	return consumer, nil
}

// newProducer 连上 Kafka，确认 coupon.events 在，返回发提醒用的生产者。
func newProducer(ctx context.Context, cfg config) (*kafkax.Producer, error) {
	ctx, cancel := context.WithTimeout(ctx, kafkaSetupTimeout)
	defer cancel()

	kcfg := kafkax.Config{Brokers: cfg.kafkaBrokers, ClientID: serviceName}
	admin, err := kafkax.NewClient(ctx, kcfg)
	if err != nil {
		return nil, fmt.Errorf("connect kafka: %w", err)
	}
	defer admin.Close()
	err = kafkax.EnsureTopics(ctx, admin,
		kafkax.TopicSpec{Name: eventx.Topic(cfg.kafkaPrefix, eventx.TopicCouponEvents), Partitions: eventx.Partitions})
	if err != nil {
		return nil, fmt.Errorf("ensure topics: %w", err)
	}
	producer, err := kafkax.NewProducer(ctx, kcfg)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}
	return producer, nil
}

func newOrderEventConsumer(ctx context.Context, logger *slog.Logger, cfg config, svc *service.Service) (*kafkax.Consumer, error) {
	ctx, cancel := context.WithTimeout(ctx, kafkaSetupTimeout)
	defer cancel()

	kcfg := kafkax.Config{Brokers: cfg.kafkaBrokers, ClientID: serviceName}
	topic := eventx.Topic(cfg.kafkaPrefix, eventx.OrderEvents)

	admin, err := kafkax.NewClient(ctx, kcfg)
	if err != nil {
		return nil, fmt.Errorf("connect kafka: %w", err)
	}
	defer admin.Close()
	err = kafkax.EnsureTopics(ctx, admin,
		kafkax.TopicSpec{Name: topic, Partitions: eventx.Partitions},
		kafkax.TopicSpec{Name: topic + eventx.DLQSuffix, Partitions: eventx.Partitions},
	)
	if err != nil {
		return nil, fmt.Errorf("ensure topics: %w", err)
	}

	consumer, err := kafkax.NewConsumer(ctx, kafkax.ConsumerConfig{
		Config:      kcfg,
		Group:       eventx.Group(cfg.kafkaPrefix, eventx.GroupCouponOrderEvents),
		Topics:      []string{topic},
		Logger:      logger,
		DLQSuffix:   eventx.DLQSuffix,
		Concurrency: cfg.eventConcurrency,
		// 普通错误不设重试上限，分区停在这条消息上等库恢复（ADR-0021）：库坏了，后面的每条带券的事件都会同样失败，
		// 挪走一条没有用，而一条被放弃的释放就是一张再也退不回来的券。核销和释放都幂等，重试多少次都只生效一次。
		// 死信只收 handler 标成 kafkax.Permanent 的：解不开、没有订单号、订单和券的状态矛盾、券的数据本身不对。
		MaxAttempts: math.MaxInt,
		RetryMax:    5 * time.Second,
	}, svc.OrderEventHandler(service.DefaultEventTimeout))
	if err != nil {
		return nil, fmt.Errorf("new order event consumer: %w", err)
	}
	return consumer, nil
}
