// Command risk 是 risk（实时风控）服务的入口：gRPC 的 Decide 给出放行、复核或拒绝的决定。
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
	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/app"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/fault"
	"github.com/palemoky/oppenheimer/pkg/grpcx"
	"github.com/palemoky/oppenheimer/pkg/idgen"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/logx"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/pkg/redisx"
	"github.com/palemoky/oppenheimer/pkg/worker"
	risk "github.com/palemoky/oppenheimer/services/risk"
	"github.com/palemoky/oppenheimer/services/risk/internal/engine"
	"github.com/palemoky/oppenheimer/services/risk/internal/feature"
	"github.com/palemoky/oppenheimer/services/risk/internal/list"
	"github.com/palemoky/oppenheimer/services/risk/internal/service"
	"github.com/palemoky/oppenheimer/services/risk/internal/verify"
	"github.com/palemoky/oppenheimer/services/risk/internal/window"
)

const serviceName = "risk"

const (
	// redisSetupTimeout 是启动时探测 Redis 的时限。到时还连不上也照样启动（redisx.OpenLazy）。
	redisSetupTimeout = 5 * time.Second
	// kafkaSetupTimeout 是启动时建 topic、连 Kafka 的时限。
	kafkaSetupTimeout = 30 * time.Second
	// ruleRefreshTimeout 是读一次规则集指针（变了的话再读内容、编译）的时限。
	ruleRefreshTimeout = 3 * time.Second
	// listLoadTimeout 是启动时全量加载名单的时限。
	listLoadTimeout = 30 * time.Second
	// defaultRuleRefreshInterval 是看规则集指针的间隔：发布之后最多这么久每个副本都换上。
	defaultRuleRefreshInterval = time.Second
)

type config struct {
	// httpAddr 是内部端口，默认 :8091。不是顺着 coupon 的 8088 往下排的 8089：那是 gateway 的管理端口
	// （127.0.0.1:8089），本机两个进程会抢；8090 是 kafka-ui。gRPC 仍然是 9089。
	httpAddr string
	grpcAddr string
	mysqlDSN string
	// redisAddr 是风控计数（滑动窗口）所在的 Redis（compose 里的 redis-risk）。可选的依赖：连不上时进程照样起来，
	// 计数类的特征取不到，决策按降级处理。
	redisAddr   string
	redisPrefix string
	// kafkaBrokers 为空时不留痕。
	kafkaBrokers []string
	kafkaPrefix  string
	// workerID 是决策号的节点号；idgen.Leased 表示从 risk 自己的库里租一个。
	workerID int64
	// ruleRefreshInterval 是看规则集指针的间隔（RULE_REFRESH_INTERVAL，默认 1 秒）。
	ruleRefreshInterval time.Duration
	// verifyKeys 是签验证凭证的密钥（RISK_VERIFY_KEYS，逗号分隔的十六进制，每个至少 32 字节；第一个用来签，
	// 全部用来验）。空表示功能没开。密钥不入库、不进日志。
	verifyKeys [][]byte
	// verifyAnswer 是模拟的验证的正确答案（RISK_VERIFY_ANSWER，默认 ok）。
	verifyAnswer string
	// drainDelay 是收到退出信号后摘流的等待，见 app.Options.DrainDelay。
	drainDelay time.Duration
}

func loadConfig() (config, error) {
	cfg := config{
		httpAddr:     cmp.Or(os.Getenv("HTTP_ADDR"), ":8091"),
		grpcAddr:     cmp.Or(os.Getenv("GRPC_ADDR"), ":9089"),
		mysqlDSN:     cmp.Or(os.Getenv("MYSQL_DSN"), "root:oppenheimer@tcp(127.0.0.1:3306)/risk_db"),
		redisAddr:    cmp.Or(os.Getenv("RISK_REDIS_ADDR"), "127.0.0.1:6382"),
		redisPrefix:  os.Getenv("REDIS_PREFIX") + "risk:",
		kafkaBrokers: splitList(cmp.Or(os.Getenv("KAFKA_BROKERS"), "127.0.0.1:9092")),
		kafkaPrefix:  os.Getenv("KAFKA_PREFIX"),
		workerID:     idgen.Leased,
	}
	// 没设 WORKER_ID 就从 risk 的库里租一个节点号（ADR-0028），设了就固定用它（本机、测试脚本）。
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
	cfg.ruleRefreshInterval = defaultRuleRefreshInterval
	if v := os.Getenv("RULE_REFRESH_INTERVAL"); v != "" {
		iv, err := time.ParseDuration(v)
		if err != nil || iv <= 0 {
			return config{}, fmt.Errorf("RULE_REFRESH_INTERVAL %q must be a positive duration", v)
		}
		cfg.ruleRefreshInterval = iv
	}
	keys, err := verify.ParseKeys(os.Getenv("RISK_VERIFY_KEYS"))
	if err != nil {
		// 密钥写错了拒绝启动：带着一个用不了的密钥起来，验证会悄悄地一直失败。
		return config{}, fmt.Errorf("RISK_VERIFY_KEYS: %w", err)
	}
	cfg.verifyKeys = keys
	cfg.verifyAnswer = os.Getenv("RISK_VERIFY_ANSWER")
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
	// 带参数是管理用的子命令（发布规则集、加减名单），不是启动服务。
	if len(os.Args) > 1 {
		if err := runAdmin(context.Background(), cfg, os.Args[1:], os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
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
	defer func() { _ = db.Close() }()
	if err := mysqlx.Migrate(ctx, db, risk.Migrations, risk.MigrationsDir); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	// 决策号的节点号。租约表在 risk 自己的库里。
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

	switches := degrade.New(serviceName, logger)

	// 计数的 Redis 此刻连不上也照样起来（redisx.OpenLazy），不能挡住启动。
	rctx, cancelRedis := context.WithTimeout(ctx, redisSetupTimeout)
	rdb, err := redisx.OpenLazy(rctx, redisx.Config{Addr: cfg.redisAddr}, logger)
	cancelRedis()
	if err != nil {
		return fmt.Errorf("open risk redis: %w", err)
	}
	defer func() { _ = rdb.Close() }()

	// 规则集：启动时读一次，之后每秒看一眼指针（ADR-0075）。读不到不挡住启动：没有规则集时 Decide 答
	// RISK_UNAVAILABLE，调用方按场景的预案走，这比风控起不来（调用方看到的是连不上）更容易分辨。
	rules := engine.NewHolder(engine.Store{DB: db}, logger)
	refresh := func(ctx context.Context) error {
		rctx, cancel := context.WithTimeout(ctx, ruleRefreshTimeout)
		defer cancel()
		_, err := rules.Refresh(rctx)
		return err
	}
	if err := refresh(ctx); err != nil {
		logger.WarnContext(ctx, "no rule set loaded at startup, Decide answers RISK_UNAVAILABLE until one is", "error", err)
	}
	ruleLoop, err := worker.New(worker.Config{Name: "risk-rules", Interval: cfg.ruleRefreshInterval, Logger: logger}, refresh)
	if err != nil {
		return err
	}

	// 名单：启动时全量加载一次，失败了由后台的循环接着试。加载到之前读名单的规则跳过，决策带 degraded。
	lists, err := list.New(list.Config{DB: db, Logger: logger})
	if err != nil {
		return err
	}
	lctx, cancelLoad := context.WithTimeout(ctx, listLoadTimeout)
	if err := lists.Load(lctx); err != nil {
		logger.WarnContext(ctx, "lists not loaded at startup, retrying in the background", "error", err)
	}
	cancelLoad()

	counters := window.New(rdb, cfg.redisPrefix)
	deps := service.Deps{
		Rules:    rules,
		Lists:    lists,
		Counters: counters,
		IDs:      ids,
		Switches: switches,
		Logger:   logger,
	}
	// 验证凭证（设计文档 9b 第 4 节）。没配密钥就是功能关着：Verify 答“没开”，带来的凭证不认。
	if len(cfg.verifyKeys) > 0 {
		signer, err := verify.NewSigner(cfg.verifyKeys, 0)
		if err != nil {
			return err
		}
		deps.Tokens = signer
		deps.Nonces = verify.NewNonces(rdb, cfg.redisPrefix)
		deps.VerifyAnswer = cfg.verifyAnswer
		logger.InfoContext(ctx, "risk verification enabled", "keys", len(cfg.verifyKeys), "token_ttl", signer.TTL().String())
	} else {
		logger.InfoContext(ctx, "risk verification disabled: RISK_VERIFY_KEYS is not set")
	}

	// 留痕（设计文档 9a 第 7 节）：发 risk.decisions，自己消费、按批落库。没配 Kafka 就不留痕（本机单跑的时候）。
	var (
		trail    *service.Trail
		consumer *kafkax.Consumer
		features *kafkax.Consumer
	)
	if len(cfg.kafkaBrokers) > 0 {
		producer, err := newProducer(ctx, cfg)
		if err != nil {
			return err
		}
		defer producer.Close()
		trail, err = service.NewTrail(service.TrailConfig{
			Sender: producer,
			Topic:  eventx.Topic(cfg.kafkaPrefix, eventx.TopicRiskDecisions),
			Logger: logger,
		})
		if err != nil {
			return err
		}
		deps.Trail = trail
		consumer, err = newDecisionConsumer(ctx, logger, cfg, service.TrailStore{DB: db})
		if err != nil {
			return err
		}
		// 事件喂的计数（设计文档 9b 第 2 节）：读订单、支付的事件，写进和决策同一套滑动窗口。
		features, err = newFeatureConsumer(ctx, logger, cfg, counters, rules)
		if err != nil {
			return err
		}
	} else {
		logger.WarnContext(ctx, "KAFKA_BROKERS is not set; decisions are not recorded")
	}

	svc := service.New(deps)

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
		riskv1.RegisterRiskServiceServer(s, svc)
	})
	if err != nil {
		return err
	}
	logger.InfoContext(ctx, "listening", "http_addr", httpServer.Addr().String(), "grpc_addr", grpcServer.Addr().String())

	if err := switches.Apply(os.Getenv(degrade.Env)); err != nil {
		return err
	}

	// app.RunWith 按相反顺序停止：先摘流（DRAIN_DELAY），再 gRPC、HTTP；之后才是留痕的发送（gRPC 停了才不会有新的
	// 留痕进来，这时把队列里剩下的发完）、落库的消费者、两个后台的循环；最后是节点号的租约和调试端口。
	components := []app.Component{ruleLoop, lists.Component()}
	if consumer != nil {
		components = append(components, consumer)
	}
	if features != nil {
		components = append(components, features)
	}
	if trail != nil {
		components = append(components, trail)
	}
	components = append(components, httpServer, grpcServer)
	if idLease != nil {
		components = append([]app.Component{idLease}, components...)
	}
	return app.RunWith(ctx, logger, app.Options{Readiness: readiness, DrainDelay: cfg.drainDelay},
		app.WithDebug(debugServer, components...)...)
}

// newProducer 建好 risk.decisions 和它的死信 topic，返回生产者。
func newProducer(ctx context.Context, cfg config) (*kafkax.Producer, error) {
	ctx, cancel := context.WithTimeout(ctx, kafkaSetupTimeout)
	defer cancel()

	kcfg := kafkax.Config{Brokers: cfg.kafkaBrokers, ClientID: serviceName}
	admin, err := kafkax.NewClient(ctx, kcfg)
	if err != nil {
		return nil, fmt.Errorf("connect kafka: %w", err)
	}
	defer admin.Close()
	topic := eventx.Topic(cfg.kafkaPrefix, eventx.TopicRiskDecisions)
	err = kafkax.EnsureTopics(ctx, admin,
		kafkax.TopicSpec{Name: topic, Partitions: eventx.Partitions},
		kafkax.TopicSpec{Name: topic + eventx.DLQSuffix, Partitions: eventx.Partitions},
	)
	if err != nil {
		return nil, fmt.Errorf("ensure topics: %w", err)
	}
	producer, err := kafkax.NewProducer(ctx, kcfg)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}
	return producer, nil
}

// newFeatureConsumer 建把订单、支付的事件写成计数的消费者。一个组订两个 topic。
// 普通错误（Redis 不可用、规则集还没加载到）一直重试，分区停住；解不开的消息进死信（ADR-0021）。
//
// 两个 topic 是 order、payment 的，这里也建一遍（已经有了就什么都不做）：risk 比它们先启动时不该起不来。
func newFeatureConsumer(ctx context.Context, logger *slog.Logger, cfg config, counters *window.Counters, rules feature.RuleSets) (*kafkax.Consumer, error) {
	ctx, cancel := context.WithTimeout(ctx, kafkaSetupTimeout)
	defer cancel()
	kcfg := kafkax.Config{Brokers: cfg.kafkaBrokers, ClientID: serviceName}
	orderTopic := eventx.Topic(cfg.kafkaPrefix, eventx.OrderEvents)
	paymentTopic := eventx.Topic(cfg.kafkaPrefix, eventx.PaymentEvents)

	admin, err := kafkax.NewClient(ctx, kcfg)
	if err != nil {
		return nil, fmt.Errorf("connect kafka: %w", err)
	}
	defer admin.Close()
	err = kafkax.EnsureTopics(ctx, admin,
		kafkax.TopicSpec{Name: orderTopic, Partitions: eventx.Partitions},
		kafkax.TopicSpec{Name: orderTopic + eventx.DLQSuffix, Partitions: eventx.Partitions},
		kafkax.TopicSpec{Name: paymentTopic, Partitions: eventx.Partitions},
		kafkax.TopicSpec{Name: paymentTopic + eventx.DLQSuffix, Partitions: eventx.Partitions},
	)
	if err != nil {
		return nil, fmt.Errorf("ensure topics: %w", err)
	}
	h, err := feature.New(feature.Config{
		Counters: counters, Rules: rules, OrderTopic: orderTopic, PaymentTopic: paymentTopic,
	})
	if err != nil {
		return nil, err
	}
	consumer, err := kafkax.NewBatchConsumer(ctx, kafkax.BatchConsumerConfig{
		Config:      kcfg,
		Group:       eventx.Group(cfg.kafkaPrefix, eventx.GroupRiskFeatures),
		Topics:      []string{orderTopic, paymentTopic},
		Logger:      logger,
		DLQSuffix:   eventx.DLQSuffix,
		MaxAttempts: math.MaxInt,
		RetryMax:    5 * time.Second,
	}, h.Handle)
	if err != nil {
		return nil, fmt.Errorf("new feature consumer: %w", err)
	}
	return consumer, nil
}

// newDecisionConsumer 建把留痕写进库的消费者。按批：每条消息的处理就是写一行，成本在提交上。
// 普通错误（库不可用）一直重试，分区停住等它回来；解不开的消息进死信（ADR-0021）。
func newDecisionConsumer(ctx context.Context, logger *slog.Logger, cfg config, store service.TrailStore) (*kafkax.Consumer, error) {
	ctx, cancel := context.WithTimeout(ctx, kafkaSetupTimeout)
	defer cancel()
	kcfg := kafkax.Config{Brokers: cfg.kafkaBrokers, ClientID: serviceName}
	consumer, err := kafkax.NewBatchConsumer(ctx, kafkax.BatchConsumerConfig{
		Config:      kcfg,
		Group:       eventx.Group(cfg.kafkaPrefix, eventx.GroupRiskDecisions),
		Topics:      []string{eventx.Topic(cfg.kafkaPrefix, eventx.TopicRiskDecisions)},
		Logger:      logger,
		DLQSuffix:   eventx.DLQSuffix,
		MaxAttempts: math.MaxInt,
		RetryMax:    5 * time.Second,
	}, store.HandleDecisions)
	if err != nil {
		return nil, fmt.Errorf("new decision consumer: %w", err)
	}
	return consumer, nil
}
