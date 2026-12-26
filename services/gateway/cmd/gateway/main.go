// Command gateway 是 gateway 服务的入口：对外 HTTP，对内调用 order、payment、inventory、orderindex 四个服务，
// 配了 LOCATION_ADDR 时还有 location（位置和派单），配了 COUPON_ADDR 时还有 coupon（优惠券）。
package main

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	inventoryv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/inventory/v1"
	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	orderindexv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/orderindex/v1"
	paymentv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/payment/v1"
	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/app"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/grpcx"
	"github.com/palemoky/oppenheimer/pkg/logx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi"
	"github.com/palemoky/oppenheimer/services/gateway/internal/stream"
)

const serviceName = "gateway"

func main() {
	logger := logx.New(serviceName, os.Stdout, logx.LevelFromEnv())
	slog.SetDefault(logger)

	if err := run(context.Background(), logger); err != nil {
		logger.Error("service exited with error", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	// 链路和指标（设计文档 1d 第 8 节）。最先装配、最后关闭：其他组件停止时产生的 span 也要发出去。
	// 没设 OTEL_EXPORTER_OTLP_ENDPOINT 时不导出，只让日志带上 trace id。
	shutdownTelemetry, err := otelx.Setup(ctx, serviceName, logger)
	if err != nil {
		return err
	}
	defer otelx.Shutdown(ctx, shutdownTelemetry, logger)

	addr := cmp.Or(os.Getenv("HTTP_ADDR"), ":8080")
	adminAddr := cmp.Or(os.Getenv("ADMIN_ADDR"), defaultAdminAddr)
	orderAddr := cmp.Or(os.Getenv("ORDER_ADDR"), "127.0.0.1:9081")
	inventoryAddr := cmp.Or(os.Getenv("INVENTORY_ADDR"), "127.0.0.1:9082")
	paymentAddr := cmp.Or(os.Getenv("PAYMENT_ADDR"), "127.0.0.1:9083")
	orderIndexAddr := cmp.Or(os.Getenv("ORDERINDEX_ADDR"), "127.0.0.1:9084")
	// location 是可选的下游，没有默认地址：没配时门店的两个接口答 503 FEATURE_DISABLED（httpapi.Deps.Location）。
	// 这份代码会先于 location 部署，不能因为它不在就起不来。
	locationAddr := os.Getenv("LOCATION_ADDR")
	// coupon 同样是可选的下游（设计文档 8a）：没配时领券和“我的券”答 503 FEATURE_DISABLED，下单不受影响。
	couponAddr := os.Getenv("COUPON_ADDR")
	// risk 同样是可选的下游（设计文档 9a）：没配时下单、领券、支付之前不做风控检查。
	riskAddr := os.Getenv("RISK_ADDR")
	// 预案写错了就不启动：被悄悄忽略的话，人以为领券在风控坏了的时候是拒绝的，其实在放行。
	riskPolicy, err := httpapi.ParseRiskFailPolicy(os.Getenv("RISK_FAIL_POLICY"))
	if err != nil {
		return err
	}
	// 限流的配置先读：写错了就不启动，不必等连下游。
	rlCfg, err := loadRateLimitConfig(os.LookupEnv)
	if err != nil {
		return err
	}
	drainDelay, err := app.DrainDelayFromEnv()
	if err != nil {
		return err
	}

	// Dial 是惰性的，下游暂时不可达不会阻止 gateway 启动。
	// 每条下游连接都加单跳时限（设计文档 1d 5.6），和 Envoy 边车出站路由的 timeout 是同一个数。
	hop := grpcx.WithHopTimeout(httpapi.DownstreamHopTimeout)
	orderConn, err := grpcx.Dial(orderAddr, hop)
	if err != nil {
		return fmt.Errorf("dial order: %w", err)
	}
	defer orderConn.Close()
	inventoryConn, err := grpcx.Dial(inventoryAddr, hop)
	if err != nil {
		return fmt.Errorf("dial inventory: %w", err)
	}
	defer inventoryConn.Close()
	paymentConn, err := grpcx.Dial(paymentAddr, hop)
	if err != nil {
		return fmt.Errorf("dial payment: %w", err)
	}
	defer paymentConn.Close()
	orderIndexConn, err := grpcx.Dial(orderIndexAddr, hop)
	if err != nil {
		return fmt.Errorf("dial orderindex: %w", err)
	}
	defer orderIndexConn.Close()
	// 两个客户端都声明成接口类型、只在配置了的时候赋值：nil 的具体类型塞进接口后接口不是 nil，handler 的判断会失效。
	// 派单（DispatchService）和位置在同一个进程里，共用一条连接。
	var (
		location locationv1.LocationServiceClient
		dispatch locationv1.DispatchServiceClient
	)
	if locationAddr != "" {
		locationConn, err := grpcx.Dial(locationAddr, hop)
		if err != nil {
			return fmt.Errorf("dial location: %w", err)
		}
		defer locationConn.Close()
		location = locationv1.NewLocationServiceClient(locationConn)
		dispatch = locationv1.NewDispatchServiceClient(locationConn)
	} else {
		logger.WarnContext(ctx, "LOCATION_ADDR is not set; store, rider and delivery routes answer 503 FEATURE_DISABLED")
	}

	var coupon couponv1.CouponServiceClient
	if couponAddr != "" {
		couponConn, err := grpcx.Dial(couponAddr, hop)
		if err != nil {
			return fmt.Errorf("dial coupon: %w", err)
		}
		defer couponConn.Close()
		coupon = couponv1.NewCouponServiceClient(couponConn)
	} else {
		logger.WarnContext(ctx, "COUPON_ADDR is not set; coupon routes answer 503 FEATURE_DISABLED")
	}

	var risk riskv1.RiskServiceClient
	if riskAddr != "" {
		// 这一跳的时限和别的下游不一样（httpapi.RiskHopBudget）。
		riskConn, err := grpcx.Dial(riskAddr, grpcx.WithHopTimeout(httpapi.RiskHopTimeout))
		if err != nil {
			return fmt.Errorf("dial risk: %w", err)
		}
		defer riskConn.Close()
		risk = riskv1.NewRiskServiceClient(riskConn)
	} else {
		logger.WarnContext(ctx, "RISK_ADDR is not set; order submit, coupon claim and pay are not checked by risk control")
	}

	// 限流的 Redis 连不上不阻止启动，见 newRateLimitRedis。defer 逆序执行：它在所有组件停止之后关闭。
	rateLimit, rlReporter, closeRateLimit := newRateLimit(ctx, logger, rlCfg)
	defer closeRateLimit()

	// 配送进展的推送（SSE，ADR-0087）：hub 记着这个副本上谁在看哪一单，每 2 秒攒成批问一次 location。
	// 没有 location 就没有 hub，推送的接口答 503 FEATURE_DISABLED。
	var hub *stream.Hub
	if dispatch != nil {
		maxStreams, err := streamMaxConnections(os.Getenv(streamMaxConnectionsEnv))
		if err != nil {
			return err
		}
		hub, err = stream.New(stream.Config{
			Tracker:        httpapi.NewDeliveryTracker(dispatch),
			Logger:         logger,
			MaxConnections: maxStreams,
		})
		if err != nil {
			return fmt.Errorf("build stream hub: %w", err)
		}
		unregister, err := hub.Observe()
		if err != nil {
			return fmt.Errorf("observe stream connections: %w", err)
		}
		defer unregister()
	}

	// 降级开关（设计文档 1d 的 6.9）：非核心接口的开关由 httpapi.New 登记，登记完之后再读 DEGRADE 里的初始值。
	switches := degrade.New(serviceName, logger)
	api := httpapi.New(httpapi.Deps{
		Order:      orderv1.NewOrderServiceClient(orderConn),
		Payment:    paymentv1.NewPaymentServiceClient(paymentConn),
		Inventory:  inventoryv1.NewInventoryServiceClient(inventoryConn),
		OrderIndex: orderindexv1.NewOrderIndexServiceClient(orderIndexConn),
		Location:   location,
		Dispatch:   dispatch,
		Coupon:     coupon,
		Risk:       risk,
	}, httpapi.Config{
		Logger: logger, RateLimit: rateLimit, Degrade: switches, RiskFailPolicy: &riskPolicy,
		Stream: httpapi.StreamConfig{Hub: hub},
	})
	// 名字写错就拒绝启动：被悄悄忽略的话，人以为关了其实没关。
	if err := switches.Apply(os.Getenv(degrade.Env)); err != nil {
		return fmt.Errorf("apply %s: %w", degrade.Env, err)
	}
	// 没配 location 时把由它回答的接口（门店、骑手、配送进展）的开关关上，排在 Apply 之后：环境变量里写了 auto 也不算数。
	// 这样被拒的请求在限流之前就挡掉（checkFeature），/degrade 里也看得到是关着的；
	// 用 Absent 而不是 SetMode：开关同样是关的，但不报成“被人关掉”，DegradeSwitchLeftOff 不会为没部署的功能响。
	// 有人再把开关打开时，handler 里对 Deps.Location、Deps.Dispatch 为 nil 的判断仍然兜底。
	if location == nil {
		for _, name := range httpapi.LocationSwitches() {
			if err := switches.Absent(name, "LOCATION_ADDR is not set"); err != nil {
				return fmt.Errorf("switch off %s: %w", name, err)
			}
		}
	}

	if coupon == nil {
		for _, name := range httpapi.CouponSwitches() {
			if err := switches.Absent(name, "COUPON_ADDR is not set"); err != nil {
				return fmt.Errorf("switch off %s: %w", name, err)
			}
		}
	}

	readiness := &app.Readiness{}
	httpServer, err := app.ListenHTTP(ctx, "http", addr, publicMux(api, readiness))
	if err != nil {
		return err
	}
	adminServer, err := app.ListenHTTP(ctx, "admin", adminAddr, adminMux(readiness, switches))
	if err != nil {
		return err
	}
	// 调试端口（pprof）：DEBUG_ADDR 没设就不开。不挂在对外的 8080 上；也不挂在管理端口上，
	// 和其他服务统一用一个单独的端口，见 app.DebugAddrEnv。
	debugServer, err := app.ListenDebug(ctx, logger)
	if err != nil {
		return err
	}
	logger.InfoContext(ctx, "listening", "addr", httpServer.Addr().String(), "admin_addr", adminServer.Addr().String())

	// 停止顺序与列出的顺序相反：
	//  0. 收到退出信号后先摘流（设计文档 1d 的 6.11）：/readyz 变成 503，继续正常服务 DRAIN_DELAY 这么久，
	//     让负载均衡把流量挪走，然后才开始下面的停止。本机默认 0。
	//  1. 推送的 hub：先把长连接都断开（客户端会重连到别的副本）。它必须先于 HTTP 停：
	//     http.Server.Shutdown 等在途的请求结束，而一条流不被断开就不会结束，会一直等到停止的总时限。
	//     这之后到 HTTP 停下之间新来的订阅答 503。
	//  2. 对外的 HTTP：不再接新请求，等在途的请求做完。
	//  3. 限流的汇总日志：在 HTTP 停下之后才停，把停止前最后一段的拒绝次数也记下来。
	//  4. 内部端口最后停：停止过程中探测和 /degrade 一直可用。调试端口（开了的话）在它之后停。
	// 下游连接和限流的 Redis 由 defer 在 RunWith 返回后关闭，此时已没有组件在用。
	components := []app.Component{adminServer}
	if rlReporter != nil {
		components = append(components, rlReporter)
	}
	components = append(components, httpServer)
	if hub != nil {
		components = append(components, hub)
	}
	return app.RunWith(ctx, logger, app.Options{Readiness: readiness, DrainDelay: drainDelay}, app.WithDebug(debugServer, components...)...)
}

// streamMaxConnectionsEnv 是一个副本上最多多少条推送的连接。没设时用 stream.DefaultMaxConnections。
const streamMaxConnectionsEnv = "STREAM_MAX_CONNECTIONS"

// streamMaxConnections 解析 STREAM_MAX_CONNECTIONS。写错了就不启动：被悄悄忽略的话，人以为调了上限其实没调。
func streamMaxConnections(raw string) (int, error) {
	if raw == "" {
		return stream.DefaultMaxConnections, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", streamMaxConnectionsEnv, raw)
	}
	return n, nil
}
