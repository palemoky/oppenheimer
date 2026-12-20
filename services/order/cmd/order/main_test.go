package main

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/palemoky/oppenheimer/services/order/internal/service"

	"github.com/palemoky/oppenheimer/pkg/grpcx"
)

// repoRoot 从测试的工作目录（包目录）往上找 go.work 所在的仓库根目录。
func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.work")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.work not found above the test directory")
		}
		dir = parent
	}
}

// envoyRoute 是 Envoy 配置里的一条路由（只取这里要核对的字段）。Path 是精确匹配，Prefix 是前缀匹配。
type envoyRoute struct {
	Match struct {
		Path   string `yaml:"path"`
		Prefix string `yaml:"prefix"`
	} `yaml:"match"`
	Route struct {
		Timeout string `yaml:"timeout"`
	} `yaml:"route"`
}

func (r envoyRoute) timeout(t *testing.T) time.Duration {
	t.Helper()
	d, err := time.ParseDuration(r.Route.Timeout)
	if err != nil {
		t.Fatalf("route %+v timeout %q: %v", r.Match, r.Route.Timeout, err)
	}
	return d
}

// envoyRoutes 读 Envoy 配置里名为 listener 的监听的路由，按文件里的顺序（Envoy 用第一条匹配的）。
func envoyRoutes(t *testing.T, file, listener string) []envoyRoute {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(repoRoot(t), "deploy", "envoy", file))
	if err != nil {
		t.Fatal(err)
	}
	var cfg struct {
		StaticResources struct {
			Listeners []struct {
				Name         string `yaml:"name"`
				FilterChains []struct {
					Filters []struct {
						TypedConfig struct {
							RouteConfig struct {
								VirtualHosts []struct {
									Routes []envoyRoute `yaml:"routes"`
								} `yaml:"virtual_hosts"`
							} `yaml:"route_config"`
						} `yaml:"typed_config"`
					} `yaml:"filters"`
				} `yaml:"filter_chains"`
			} `yaml:"listeners"`
		} `yaml:"static_resources"`
	}
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("parse %s: %v", file, err)
	}
	for _, l := range cfg.StaticResources.Listeners {
		if l.Name != listener {
			continue
		}
		if len(l.FilterChains) == 0 || len(l.FilterChains[0].Filters) == 0 ||
			len(l.FilterChains[0].Filters[0].TypedConfig.RouteConfig.VirtualHosts) == 0 ||
			len(l.FilterChains[0].Filters[0].TypedConfig.RouteConfig.VirtualHosts[0].Routes) == 0 {
			t.Fatalf("%s: listener %s has no route", file, listener)
		}
		return l.FilterChains[0].Filters[0].TypedConfig.RouteConfig.VirtualHosts[0].Routes
	}
	t.Fatalf("%s: no listener named %s", file, listener)
	return nil
}

// order 调 inventory 的两个按跳时限和 Envoy 上 to_inventory 的两条出站路由是同样的数（设计文档 1d 的 5.6，
// ADR-0020 的 2026-11-21 补充）：Reserve 按路径匹配的那条等于 reserveHopBudget，兜底的那条等于 inventoryHopBudget。
func TestInventoryHopTimeoutMatchesEnvoy(t *testing.T) {
	t.Parallel()
	routes := envoyRoutes(t, "order.yaml", "to_inventory")
	if len(routes) != 2 {
		t.Fatalf("envoy to_inventory has %d routes, want 2 (Reserve, then the catch-all)", len(routes))
	}
	// 顺序有意义：第一条匹配的生效，Reserve 的排在兜底之后就永远匹配不到。
	if routes[0].Match.Path != reserveMethod {
		t.Errorf("envoy to_inventory first route matches path %q, want exactly %q", routes[0].Match.Path, reserveMethod)
	} else if got := routes[0].timeout(t); got != reserveHopBudget {
		t.Errorf("envoy to_inventory Reserve route timeout = %s, reserveHopBudget = %s; keep them equal", got, reserveHopBudget)
	}
	if routes[1].Match.Prefix != "/" {
		t.Errorf("envoy to_inventory last route matches %+v, want prefix \"/\"", routes[1].Match)
	} else if got := routes[1].timeout(t); got != inventoryHopBudget {
		t.Errorf("envoy to_inventory catch-all route timeout = %s, inventoryHopBudget = %s; keep them equal", got, inventoryHopBudget)
	}
	checkHopConstants(t)
}

// order 调 payment（超时关单前查支付单，ADR-0049）的按跳时限和 Envoy 上 to_payment 唯一的一条出站路由是同样的数。
func TestPaymentHopTimeoutMatchesEnvoy(t *testing.T) {
	t.Parallel()
	routes := envoyRoutes(t, "order.yaml", "to_payment")
	if len(routes) != 1 {
		t.Fatalf("envoy to_payment has %d routes, want 1", len(routes))
	}
	if routes[0].Match.Prefix != "/" {
		t.Errorf("envoy to_payment route matches %+v, want prefix \"/\"", routes[0].Match)
	} else if got := routes[0].timeout(t); got != paymentHopBudget {
		t.Errorf("envoy to_payment route timeout = %s, paymentHopBudget = %s; keep them equal", got, paymentHopBudget)
	}
	checkHopConstants(t)
}

// order 调 coupon（带券的订单落库时锁券，设计文档 8a 第 5 节）的按跳时限和 Envoy 上 to_coupon 唯一的一条出站路由是同样的数。
func TestCouponHopTimeoutMatchesEnvoy(t *testing.T) {
	t.Parallel()
	routes := envoyRoutes(t, "order.yaml", "to_coupon")
	if len(routes) != 1 {
		t.Fatalf("envoy to_coupon has %d routes, want 1", len(routes))
	}
	if routes[0].Match.Prefix != "/" {
		t.Errorf("envoy to_coupon route matches %+v, want prefix \"/\"", routes[0].Match)
	} else if got := routes[0].timeout(t); got != couponHopBudget {
		t.Errorf("envoy to_coupon route timeout = %s, couponHopBudget = %s; keep them equal", got, couponHopBudget)
	}
	checkHopConstants(t)
}

// 集群上 coupon 的 VirtualService 里，order 这个调用方有自己的一条路由，不重试，timeout 等于 couponHopBudget。
func TestCouponHopTimeoutMatchesMesh(t *testing.T) {
	t.Parallel()
	path := filepath.Join(repoRoot(t), "deploy", "cluster", "mesh", "coupon.yaml")
	routes := meshRoutes(t, path)
	if i, ok := meshEdgeRoute(t, path, routes, "order", ""); ok {
		checkMeshRoute(t, path, routes[i], couponHopBudget)
	}
	checkHopConstants(t)
}

// order 调 location（受理带配送的订单之前校验配送范围，设计文档 10b 第 4 节）的按跳时限和 Envoy 上 to_location
// 唯一的一条出站路由是同样的数。
func TestLocationHopTimeoutMatchesEnvoy(t *testing.T) {
	t.Parallel()
	routes := envoyRoutes(t, "order.yaml", "to_location")
	if len(routes) != 1 {
		t.Fatalf("envoy to_location has %d routes, want 1", len(routes))
	}
	if routes[0].Match.Prefix != "/" {
		t.Errorf("envoy to_location route matches %+v, want prefix \"/\"", routes[0].Match)
	} else if got := routes[0].timeout(t); got != locationHopBudget {
		t.Errorf("envoy to_location route timeout = %s, locationHopBudget = %s; keep them equal", got, locationHopBudget)
	}
	checkHopConstants(t)
}

// 集群上 location 的 VirtualService 里，order 这个调用方有自己的一条路由，不重试，timeout 等于 locationHopBudget
// （0.2 秒，和 gateway 的 3 秒差一个数量级：落到兜底的路由上，慢的 location 会拖住受理）。
func TestLocationHopTimeoutMatchesMesh(t *testing.T) {
	t.Parallel()
	path := filepath.Join(repoRoot(t), "deploy", "cluster", "mesh", "location.yaml")
	routes := meshRoutes(t, path)
	if i, ok := meshEdgeRoute(t, path, routes, "order", ""); ok {
		checkMeshRoute(t, path, routes[i], locationHopBudget)
	}
	checkHopConstants(t)
}

// 集群上 payment 的 VirtualService 里，order 这个调用方有自己的一条路由，不重试，timeout 等于 paymentHopBudget。
func TestPaymentHopTimeoutMatchesMesh(t *testing.T) {
	t.Parallel()
	path := filepath.Join(repoRoot(t), "deploy", "cluster", "mesh", "payment.yaml")
	routes := meshRoutes(t, path)
	if i, ok := meshEdgeRoute(t, path, routes, "order", ""); ok {
		checkMeshRoute(t, path, routes[i], paymentHopBudget)
	}
	checkHopConstants(t)
}

// checkHopConstants 核对进程里的几个数之间的关系。
func checkHopConstants(t *testing.T) {
	t.Helper()
	// 进程里的时限必须比边车的长：边车先超时，慢下游才会被摘除。
	if grpcx.SidecarMargin <= 0 {
		t.Fatalf("grpcx.SidecarMargin = %s, want positive", grpcx.SidecarMargin)
	}
	if inventoryHopTimeout != inventoryHopBudget+grpcx.SidecarMargin {
		t.Errorf("inventoryHopTimeout = %s, want inventoryHopBudget %s plus grpcx.SidecarMargin %s",
			inventoryHopTimeout, inventoryHopBudget, grpcx.SidecarMargin)
	}
	if reserveHopTimeout != reserveHopBudget+grpcx.SidecarMargin {
		t.Errorf("reserveHopTimeout = %s, want reserveHopBudget %s plus grpcx.SidecarMargin %s",
			reserveHopTimeout, reserveHopBudget, grpcx.SidecarMargin)
	}
	if locationHopTimeout != locationHopBudget+grpcx.SidecarMargin {
		t.Errorf("locationHopTimeout = %s, want locationHopBudget %s plus grpcx.SidecarMargin %s",
			locationHopTimeout, locationHopBudget, grpcx.SidecarMargin)
	}
	// 校验配送范围在受理路径上，排在闸门前面：它的预算要明显短于受理的总时限，问不到时还来得及走完 Hold 和发消息。
	if couponHopTimeout != couponHopBudget+grpcx.SidecarMargin {
		t.Errorf("couponHopTimeout = %s, want couponHopBudget %s plus grpcx.SidecarMargin %s",
			couponHopTimeout, couponHopBudget, grpcx.SidecarMargin)
	}
	// 带券的订单落库时先 Reserve 再 Lock，两跳都等满之后还要留出订单库的两次事务（插入、MarkReserved）的时间。
	if left := service.DefaultEventTimeout - reserveHopTimeout - couponHopTimeout; left < 3*time.Second {
		t.Errorf("reserveHopTimeout %s plus couponHopTimeout %s leave %s within service.DefaultEventTimeout %s, want at least 3s",
			reserveHopTimeout, couponHopTimeout, left, service.DefaultEventTimeout)
	}
	if 2*locationHopBudget > service.DefaultSubmitTimeout {
		t.Errorf("locationHopBudget = %s is more than half of service.DefaultSubmitTimeout %s",
			locationHopBudget, service.DefaultSubmitTimeout)
	}
	if paymentHopTimeout != paymentHopBudget+grpcx.SidecarMargin {
		t.Errorf("paymentHopTimeout = %s, want paymentHopBudget %s plus grpcx.SidecarMargin %s",
			paymentHopTimeout, paymentHopBudget, grpcx.SidecarMargin)
	}
	// 延迟关单处理一条消息：查一次支付单，之后最多两次订单库事务（把查到的支付记上、关单的条件更新）。
	// 查询等满之后至少还要剩同样长的时间，理由同下面的 Reserve。
	if 2*paymentHopTimeout > service.DefaultEventTimeout {
		t.Errorf("paymentHopTimeout = %s leaves less than itself within service.DefaultEventTimeout %s",
			paymentHopTimeout, service.DefaultEventTimeout)
	}
	// 落库处理一条消息的时限里除了 Reserve 还有两次订单库事务：Reserve 等满之后至少还要剩同样长的时间，
	// 否则一次慢的 Reserve 之后，本来能成功的 MarkReserved 会被消息的时限打断，白等一轮重试。
	if 2*reserveHopTimeout > service.DefaultEventTimeout {
		t.Errorf("reserveHopTimeout = %s leaves less than itself within service.DefaultEventTimeout %s",
			reserveHopTimeout, service.DefaultEventTimeout)
	}
}

// READ_MAX_CONCURRENCY：默认值、合法值，小于 1 或不小于连接池上限时拒绝启动。
func TestReadMaxConcurrencyConfig(t *testing.T) {
	for _, c := range []struct {
		name, readMax, maxOpen string
		want                   int // 0 表示应当拒绝
	}{
		{"default", "", "", service.DefaultReadMaxConcurrency},
		{"explicit", "10", "", 10},
		{"one below the pool", "24", "25", 24},
		{"smaller pool", "3", "4", 3},
		{"zero", "0", "", 0},
		{"negative", "-1", "", 0},
		{"equal to the pool", "25", "25", 0},
		{"above the pool", "40", "25", 0},
		{"default above a small pool", "", "8", 0},
		{"not a number", "many", "", 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("MYSQL_DSN", "")
			t.Setenv("READ_MAX_CONCURRENCY", c.readMax)
			t.Setenv("MYSQL_MAX_OPEN_CONNS", c.maxOpen)
			cfg, err := loadConfig()
			if c.want == 0 {
				if err == nil {
					t.Fatalf("READ_MAX_CONCURRENCY=%q MYSQL_MAX_OPEN_CONNS=%q accepted (%d), want error",
						c.readMax, c.maxOpen, cfg.readMaxConcurrency)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.readMaxConcurrency != c.want {
				t.Fatalf("readMaxConcurrency = %d, want %d", cfg.readMaxConcurrency, c.want)
			}
		})
	}
}

// ARCHIVE_MAX_CONCURRENCY：默认值、合法值，小于 1 或超过冷库连接池时拒绝启动。
func TestArchiveMaxConcurrencyConfig(t *testing.T) {
	for _, c := range []struct {
		value string
		want  int // 0 表示应当拒绝
	}{
		{"", service.DefaultArchiveMaxConcurrency},
		{"1", 1},
		{strconv.Itoa(archiveMaxOpenConns), archiveMaxOpenConns},
		{"0", 0},
		{strconv.Itoa(archiveMaxOpenConns + 1), 0},
	} {
		t.Run("value="+c.value, func(t *testing.T) {
			t.Setenv("MYSQL_DSN", "")
			t.Setenv("ARCHIVE_MAX_CONCURRENCY", c.value)
			cfg, err := loadConfig()
			if c.want == 0 {
				if err == nil {
					t.Fatalf("ARCHIVE_MAX_CONCURRENCY=%q accepted, want error", c.value)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.archiveMaxConcurrency != c.want {
				t.Fatalf("archiveMaxConcurrency = %d, want %d", cfg.archiveMaxConcurrency, c.want)
			}
		})
	}
}

// ORDER_READ_MAX_LAG：window 模式下必须小于 ORDER_READ_PIN_TTL，否则拒绝启动；其余模式不受这条限制。
func TestReadMaxLagConfig(t *testing.T) {
	for _, c := range []struct {
		name, mode, maxLag, pinTTL string
		want                       time.Duration // 0 表示应当拒绝
	}{
		{"default", "", "", "", service.DefaultReplicaMaxLag},
		{"window default", "window", "", "", service.DefaultReplicaMaxLag},
		{"window below pin", "window", "1500ms", "3s", 1500 * time.Millisecond},
		// 最大延迟加一个探测间隔（1 秒）不能达到 pin 的时长。
		{"window plus probe interval reaches pin", "window", "2s", "3s", 0},
		{"window equal to pin", "window", "3s", "3s", 0},
		{"window above pin", "window", "5s", "3s", 0},
		{"window default lag with a short pin", "window", "", "500ms", 0},
		{"gtid above pin", "gtid", "5s", "3s", 5 * time.Second},
		{"not positive", "", "0s", "", 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("MYSQL_DSN", "")
			t.Setenv("ORDER_READ_MODE", c.mode)
			t.Setenv("MYSQL_REPLICA_DSNS", "root:x@tcp(127.0.0.1:1)/a,root:x@tcp(127.0.0.1:1)/b")
			t.Setenv("ORDER_READ_MAX_LAG", c.maxLag)
			t.Setenv("ORDER_READ_PIN_TTL", c.pinTTL)
			cfg, err := loadConfig()
			if c.want == 0 {
				if err == nil {
					t.Fatalf("ORDER_READ_MAX_LAG=%q ORDER_READ_PIN_TTL=%q accepted in mode %q, want error", c.maxLag, c.pinTTL, c.mode)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.readMaxLag != c.want {
				t.Fatalf("readMaxLag = %s, want %s", cfg.readMaxLag, c.want)
			}
		})
	}
}

// meshRoute 是 Istio VirtualService 里 spec.http 的一条路由（只取这里要核对的字段）。
type meshRoute struct {
	Name  string `yaml:"name"`
	Match []struct {
		SourceLabels map[string]string `yaml:"sourceLabels"`
		URI          struct {
			Exact string `yaml:"exact"`
		} `yaml:"uri"`
	} `yaml:"match"`
	Timeout string `yaml:"timeout"`
	Retries *struct {
		Attempts *int `yaml:"attempts"`
	} `yaml:"retries"`
}

// meshRoutes 读 deploy/cluster/mesh/<callee>.yaml（多文档），返回其中唯一一个 VirtualService 的路由列表。
func meshRoutes(t *testing.T, path string) []meshRoute {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read mesh config: %v", err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	var routes []meshRoute
	found := 0
	for {
		var doc struct {
			Kind string `yaml:"kind"`
			Spec struct {
				HTTP []meshRoute `yaml:"http"`
			} `yaml:"spec"`
		}
		if err := dec.Decode(&doc); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		if doc.Kind == "VirtualService" {
			found++
			routes = doc.Spec.HTTP
		}
	}
	if found != 1 {
		t.Fatalf("%s: found %d VirtualService documents, want exactly 1", path, found)
	}
	return routes
}

// checkMeshRoute 断言一条路由有 timeout（可选地等于 want）并且显式写了 retries.attempts: 0。
func checkMeshRoute(t *testing.T, path string, r meshRoute, want time.Duration) {
	t.Helper()
	d, err := time.ParseDuration(r.Timeout)
	switch {
	case r.Timeout == "":
		t.Errorf("%s: route %q has no timeout; without it a slow downstream is never ejected by the sidecar", path, r.Name)
	case err != nil:
		t.Errorf("%s: route %q timeout %q: %v", path, r.Name, r.Timeout, err)
	case want != 0 && d != want:
		t.Errorf("%s: route %q timeout = %v, hop budget in Go = %v; they must match", path, r.Name, d, want)
	}
	if r.Retries == nil || r.Retries.Attempts == nil {
		t.Errorf("%s: route %q has no retries.attempts; Istio retries unavailable errors twice by default, "+
			"and a synchronous call chain must not retry (a non-idempotent write would run more than once)", path, r.Name)
	} else if *r.Retries.Attempts != 0 {
		t.Errorf("%s: route %q retries.attempts = %d, want 0; a synchronous call chain must not retry "+
			"(a non-idempotent write would run more than once)", path, r.Name, *r.Retries.Attempts)
	}
}

// meshEdgeRoute 找出来源是 caller（sourceLabels 的 app.kubernetes.io/name）并且路径条件是 uri 的那条路由，
// 返回它在列表里的位置（Istio 用第一条匹配的）。uri 为空表示不限路径的那条。
func meshEdgeRoute(t *testing.T, path string, routes []meshRoute, caller, uri string) (int, bool) {
	t.Helper()
	for i, r := range routes {
		for _, m := range r.Match {
			if m.SourceLabels["app.kubernetes.io/name"] == caller && m.URI.Exact == uri {
				return i, true
			}
		}
	}
	t.Errorf("%s: no route matches sourceLabels app.kubernetes.io/name=%s with uri.exact=%q; these calls would fall through "+
		"to another route with a different timeout (or have none at all without a VirtualService)", path, caller, uri)
	return 0, false
}

// 集群上 inventory 的 VirtualService 里，order 这个调用方有两条自己的路由，都不重试：
// Reserve（按路径匹配）的 timeout 等于 reserveHopBudget，其余的等于 inventoryHopBudget；前者排在前面。
func TestInventoryHopTimeoutMatchesMesh(t *testing.T) {
	t.Parallel()
	path := filepath.Join(repoRoot(t), "deploy", "cluster", "mesh", "inventory.yaml")
	routes := meshRoutes(t, path)
	reserve, okReserve := meshEdgeRoute(t, path, routes, "order", reserveMethod)
	rest, okRest := meshEdgeRoute(t, path, routes, "order", "")
	if okReserve {
		checkMeshRoute(t, path, routes[reserve], reserveHopBudget)
	}
	if okRest {
		checkMeshRoute(t, path, routes[rest], inventoryHopBudget)
	}
	if okReserve && okRest && reserve > rest {
		t.Errorf("%s: route %q comes after %q; the first match wins, so Reserve would get the %s budget",
			path, routes[reserve].Name, routes[rest].Name, inventoryHopBudget)
	}
	checkHopConstants(t)
}

// IDEMPOTENCY_TTL：默认值不短于默认的支付时限；比支付时限短时拒绝启动（ADR-0033）。
func TestIdempotencyTTLConfig(t *testing.T) {
	for _, c := range []struct {
		name, ttl, payment string
		want               time.Duration // 0 表示应当拒绝
	}{
		{"default", "", "", service.DefaultIdempotencyTTL},
		{"explicit", "2h", "", 2 * time.Hour},
		{"equal to the payment timeout", "15m", "15m", 15 * time.Minute},
		{"shorter than the default payment timeout", "10m", "", 0},
		{"default shorter than a long payment timeout", "", "2h", 0},
		{"shorter than a short payment timeout", "2s", "3s", 0},
		{"short but not shorter", "5s", "3s", 5 * time.Second},
		{"not a duration", "soon", "", 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("MYSQL_DSN", "")
			t.Setenv("IDEMPOTENCY_TTL", c.ttl)
			t.Setenv("PAYMENT_TIMEOUT", c.payment)
			cfg, err := loadConfig()
			if c.want == 0 {
				if err == nil {
					t.Fatalf("IDEMPOTENCY_TTL=%q PAYMENT_TIMEOUT=%q accepted (%s), want error", c.ttl, c.payment, cfg.idempotencyTTL)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.idempotencyTTL != c.want {
				t.Fatalf("idempotencyTTL = %s, want %s", cfg.idempotencyTTL, c.want)
			}
		})
	}
}
