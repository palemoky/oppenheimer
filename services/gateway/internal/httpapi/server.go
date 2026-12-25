// Package httpapi 实现 gateway 的 HTTP 接口：把请求转成对下游服务的 gRPC 调用。
package httpapi

import (
	"cmp"
	"context"
	"log/slog"
	"net/http"
	"net/netip"
	"slices"
	"time"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel/trace"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	inventoryv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/inventory/v1"
	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	orderindexv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/orderindex/v1"
	paymentv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/payment/v1"
	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/grpcx"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi/oas"
)

const (
	// DefaultCallTimeout 是单个请求内所有下游调用的总时限。
	DefaultCallTimeout = 5 * time.Second
	// DownstreamHopBudget 是 gateway 给任一下游的单跳预算（设计文档 1d 5.6）。总时限 5 秒，给下游 3 秒：
	// 下游超时之后 gateway 还来得及返回明确的错误，而不是和下游在同一刻一起超时。
	// 这个数写在 deploy/envoy/gateway.yaml 每条出站路由的 timeout 上（TestHopTimeoutMatchesEnvoy 核对），由边车执行：
	// 只有边车自己的路由超时到期才计入异常检测，慢下游才会被摘除。
	DownstreamHopBudget = 3 * time.Second
	// DownstreamHopTimeout 是进程里的单跳时限，由 grpcx.WithHopTimeout 加在每条下游连接上。
	// 比预算多 grpcx.SidecarMargin：让边车先超时（理由见那个常量），进程里的只在边车不在或卡住时兜底。
	// 所以正常情况下，下游超时时客户端看到的是边车返回的 503（Unavailable），不是 504。
	DownstreamHopTimeout = DownstreamHopBudget + grpcx.SidecarMargin
	// maxBodyBytes 限制请求体大小，防止客户端用超大 body 占用内存。
	maxBodyBytes = 1 << 20
)

// Deps 是 gateway 依赖的下游客户端。用接口注入，测试时换成假对象。
type Deps struct {
	Order      orderv1.OrderServiceClient
	Payment    paymentv1.PaymentServiceClient
	Inventory  inventoryv1.InventoryServiceClient
	OrderIndex orderindexv1.OrderIndexServiceClient
	// Location 是可选的：为 nil 时（没配 LOCATION_ADDR）门店和骑手位置的接口答 503 FEATURE_DISABLED，其余接口照常。
	// gateway 的这份代码会先于 location 部署，不能因为少一个下游就起不来或者每个请求都去连一个不存在的地址。
	Location locationv1.LocationServiceClient
	// Dispatch 是派单（和 Location 在同一个进程、同一条连接上），同样可选：为 nil 时派单的接口答 503 FEATURE_DISABLED。
	// 字段是接口类型，调用方只在配置了的时候赋值：把一个 nil 的具体类型的指针赋给它，接口就不是 nil 了，判断会失效。
	Dispatch locationv1.DispatchServiceClient
	// Coupon 是券服务，同样可选：为 nil 时（没配 COUPON_ADDR）领券和“我的券”答 503 FEATURE_DISABLED。
	// 下单用券不经过它：券号原样带给 order，由 order 在落库时去锁。
	Coupon couponv1.CouponServiceClient
	// Risk 是风控，同样可选：为 nil 时（没配 RISK_ADDR）下单、领券、支付之前不做风控检查，行为和没有风控时一样。
	Risk riskv1.RiskServiceClient
}

// Config 是 HTTP 层的可调参数，零值取默认。
type Config struct {
	Logger      *slog.Logger
	CallTimeout time.Duration
	// RateLimit 为 nil 时不限流。
	RateLimit *RateLimit
	// Degrade 不为 nil 时，New 把非核心接口的开关（见 degrade.go 的 features 表）登记到它上面；
	// 调用方在 New 之后再 Apply 初始值、把它挂到内部端口上。为 nil 时没有开关，接口一直可用。
	Degrade *degrade.Set
	// RiskFailPolicy 是风控答不出来时每个场景放行还是拒绝。为 nil 时用 DefaultRiskFailPolicy。
	RiskFailPolicy *RiskFailPolicy
	// Stream 是推送（SSE）的配置。Stream.Hub 为 nil 时推送的接口答 503 FEATURE_DISABLED。
	Stream StreamConfig
}

// server 必须实现规范生成的接口。规范新增或修改了接口而这里没跟上时，编译失败。
var _ oas.ServerInterface = (*server)(nil)

type server struct {
	deps   Deps
	logger *slog.Logger
	// callTimeout 在中间件里转成 context 截止时间，handler 不必各自处理。
	callTimeout time.Duration
	// rl 为 nil 时不限流。
	rl *rateLimiter
	// features 是可以被关掉的接口的开关，按路由查；没有开关的接口查到 nil（nil 开关永远是打开的）。
	features map[routeKey]*degrade.Switch
	// riskOff 是风控的开关；没有开关（Config.Degrade 为 nil）时是 nil，nil 开关永远是打开的。
	riskOff *degrade.Switch
	// riskFailOpen 是风控答不出来时的预案，见 RiskFailPolicy。
	riskFailOpen RiskFailPolicy
	// trusted 是受信任的代理（来自 RateLimit.TrustedProxies），traceEntry 用它算 span 上的客户端地址。
	trusted []netip.Prefix
	// tracer 建 HTTP 入口的 span，在 New 时从全局的 TracerProvider 取。
	tracer trace.Tracer
	// stream 是推送的配置，时长已经补上默认值。
	stream StreamConfig
}

// New 构造路由。返回 http.Handler 而不是 *gin.Engine，不让 gin 泄漏到装配层。
func New(deps Deps, cfg Config) http.Handler {
	// release 模式下 gin 不往标准输出打印路由表等调试信息。
	gin.SetMode(gin.ReleaseMode)

	s := &server{
		deps:        deps,
		logger:      cfg.Logger,
		callTimeout: cfg.CallTimeout,
		tracer:      newTracer(),
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}
	if s.callTimeout <= 0 {
		s.callTimeout = DefaultCallTimeout
	}
	if cfg.RateLimit != nil {
		s.trusted = slices.Clone(cfg.RateLimit.TrustedProxies)
	}
	s.stream = cfg.Stream
	s.stream.Heartbeat = cmp.Or(s.stream.Heartbeat, DefaultStreamHeartbeat)
	s.stream.MaxAge = cmp.Or(s.stream.MaxAge, DefaultStreamMaxAge)
	s.stream.WriteTimeout = cmp.Or(s.stream.WriteTimeout, DefaultStreamWriteTimeout)
	s.riskFailOpen = DefaultRiskFailPolicy()
	if cfg.RiskFailPolicy != nil {
		s.riskFailOpen = *cfg.RiskFailPolicy
	}

	r := gin.New()
	r.HandleMethodNotAllowed = true
	r.NoRoute(func(c *gin.Context) {
		writeError(c, http.StatusNotFound, "NOT_FOUND", "route not found")
	})
	r.NoMethod(func(c *gin.Context) {
		writeError(c, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
	})
	// 链路在最外层（见 telemetry.go）：被限流、被开关拒绝、没匹配到路由的请求也有 span 和 X-Trace-Id。
	// 日志在链路之内，带着 span 的 ctx（日志里有 trace_id）；在 recover 之外，才能记录到 recover 之后写出的 500。
	// panic 由 recoverPanic 变成 500 之后才回到 traceEntry，按服务端故障标 Error。
	r.Use(s.traceEntry, s.requestLog, s.recoverPanic)

	// 路由由规范生成的代码注册，路径和方法以 api/openapi/gateway.yaml 为准。
	// 规范里的路径已经带 /api/v1 前缀，所以分组的前缀为空，分组只用来挂中间件。
	// 限流挂在这个分组上，只作用于规范里的接口：没匹配到路由的 404 不经过它，
	// 健康检查挂在外层的 mux 上（cmd/gateway），也不经过它。
	// 顺序：功能开关最先（只读一个原子变量，被关掉的请求不消耗任何配额，理由见 checkFeature）；
	// 按 IP 在识别用户之前（最便宜，挡没有身份的洪水）；按用户和接口在识别用户之后、设置下游时限之前
	// （限流器有自己的时限，不占用下游调用的预算）；热点参数在按用户之后（先按用户限，再看这个值是不是被打爆了）。
	rl, limitIP, limitShared, limitHot := newRateLimiter(cfg.RateLimit)
	s.rl = rl
	var mw []gin.HandlerFunc
	if cfg.Degrade != nil {
		s.features = registerFeatures(cfg.Degrade)
		s.riskOff = registerRiskSwitch(cfg.Degrade)
		mw = append(mw, s.checkFeature)
		// 推送的开关关掉之后，新的连接被 checkFeature 挡住，已经连着的由 hub 在下一轮请走（ADR-0087 第 7 节）。
		if s.stream.Hub != nil {
			for route := range streamRoutes {
				sw := s.features[route]
				s.stream.Hub.SetEnabled(func() bool { return !sw.Off() })
			}
		}
	}
	if limitIP {
		mw = append(mw, s.limitIP)
	}
	mw = append(mw, s.identify)
	if limitShared {
		mw = append(mw, s.limitUserAndRoute)
	}
	if limitHot {
		mw = append(mw, s.limitHot)
	}
	mw = append(mw, s.withDeadline)
	api := r.Group("", mw...)
	oas.RegisterHandlersWithOptions(api, s, oas.GinServerOptions{ErrorHandler: bindError})
	return r
}

// requestLog 记录方法、路径模板、状态码和耗时。
// 用路由模板而不是实际路径，避免 ID 造成日志维度爆炸。
func (s *server) requestLog(c *gin.Context) {
	start := time.Now()
	c.Next()

	route := c.FullPath()
	if route == "" {
		route = "unmatched"
	}
	s.logger.LogAttrs(c.Request.Context(), slog.LevelInfo, "http request",
		slog.String("method", c.Request.Method),
		slog.String("route", route),
		slog.Int("status", c.Writer.Status()),
		slog.Duration("duration", time.Since(start)),
	)
}

func (s *server) recoverPanic(c *gin.Context) {
	defer func() {
		if r := recover(); r != nil {
			s.logger.ErrorContext(c.Request.Context(), "handler panicked", "panic", r)
			if !c.Writer.Written() {
				writeError(c, http.StatusInternalServerError, "INTERNAL", "internal error")
			}
			c.Abort()
		}
	}()
	c.Next()
}

func (s *server) withDeadline(c *gin.Context) {
	// 长连接不设总时限：它会在 5 秒时把流掐断。建立时的那一次下游调用自己带时限，见 StreamDelivery。
	if streamRoutes[routeKey{c.Request.Method, c.FullPath()}] {
		c.Next()
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), s.callTimeout)
	defer cancel()
	c.Request = c.Request.WithContext(ctx)
	c.Next()
}
