// Command coupon 是 coupon（优惠券）服务的入口。
//
// 不带参数时启动服务：gRPC（领券、查券、锁定、核销、释放）和 order.events 的消费者。
// 子命令 template、batch 往库里建券模板和批次（见 admin.go），给本机、测试脚本和运维用。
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
	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/app"
	"github.com/palemoky/oppenheimer/pkg/fault"
	"github.com/palemoky/oppenheimer/pkg/grpcx"
	"github.com/palemoky/oppenheimer/pkg/idgen"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/logx"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	coupon "github.com/palemoky/oppenheimer/services/coupon"
	"github.com/palemoky/oppenheimer/services/coupon/internal/service"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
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
	httpAddr     string
	grpcAddr     string
	mysqlDSN     string
	kafkaBrokers []string
	kafkaPrefix  string
	// workerID 是券号的节点号；idgen.Leased 表示从 coupon 自己的库里租一个。
	workerID int64
	// eventConcurrency 是 order.events 的消费者每个分区的并发度，见 defaultEventConcurrency。
	eventConcurrency int
	// drainDelay 是收到退出信号后摘流的等待，见 app.Options.DrainDelay。
	drainDelay time.Duration
}

func loadConfig() (config, error) {
	cfg := config{
		httpAddr:         cmp.Or(os.Getenv("HTTP_ADDR"), ":8088"),
		grpcAddr:         cmp.Or(os.Getenv("GRPC_ADDR"), ":9088"),
		mysqlDSN:         cmp.Or(os.Getenv("MYSQL_DSN"), "root:oppenheimer@tcp(127.0.0.1:3306)/coupon_db"),
		kafkaBrokers:     splitList(cmp.Or(os.Getenv("KAFKA_BROKERS"), "127.0.0.1:9092")),
		kafkaPrefix:      os.Getenv("KAFKA_PREFIX"),
		workerID:         idgen.Leased,
		eventConcurrency: defaultEventConcurrency,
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
	d, err := app.DrainDelayFromEnv()
	if err != nil {
		return config{}, err
	}
	cfg.drainDelay = d
	return cfg, nil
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

	db, err := mysqlx.Open(ctx, mysqlx.Config{DSN: cfg.mysqlDSN})
	if err != nil {
		return fmt.Errorf("open mysql: %w", err)
	}
	// 在 app.RunWith 返回、所有组件停止之后再关，在途请求还要用连接池。
	defer db.Close()
	if err := mysqlx.Migrate(ctx, db, coupon.Migrations, coupon.MigrationsDir); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	// 券号的节点号。租约表在 coupon 自己的库里。
	ids, idLease, err := idgen.Open(ctx, cfg.workerID, db, logger)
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

	svc := service.New(store.New(db), ids, logger)

	consumer, err := newOrderEventConsumer(ctx, logger, cfg, svc)
	if err != nil {
		return err
	}

	// 先绑定两个端口，任何一个冲突都在开始服务前暴露。
	// 内部端口：存活和就绪探测。不经过 gateway。
	readiness := &app.Readiness{}
	admin := app.AdminMux(serviceName, readiness)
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

	// app.RunWith 按相反顺序停止：先摘流（DRAIN_DELAY），然后消费者（在途事件处理完、位点提交），
	// 再 gRPC、HTTP，最后是节点号的租约（发号的组件都停了才让出）和调试端口。
	// MySQL 的连接在所有组件都停了之后才关（见上面的 defer）。
	components := []app.Component{httpServer, grpcServer, consumer}
	if idLease != nil {
		components = append([]app.Component{idLease}, components...)
	}
	return app.RunWith(ctx, logger, app.Options{Readiness: readiness, DrainDelay: cfg.drainDelay},
		app.WithDebug(debugServer, components...)...)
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
