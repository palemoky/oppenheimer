package service

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/order/internal/store"
)

func listUser(t *testing.T, svc *Service, userID int64) error {
	t.Helper()
	_, err := svc.ListUserOrders(t.Context(), &orderv1.ListUserOrdersRequest{UserId: userID})
	return err
}

// 一个订单库连不上：它上面的查询（单个订单、列表）答降级错误 ORDER_SHARD_UNAVAILABLE，不是 UNAVAILABLE 也不是
// INTERNAL（那两个在调用方的边车上算 order 的 5xx，流量低时会把整个 order 摘掉，ADR-0043）；
// 连续失败够数之后这个库的熔断器打开，另一个库的熔断器不动、查询照常。并发着查也一样，名额不泄漏。
func TestShardReadDownDegradesOnlyThatShard(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	u0, u1 := usersByDB(t, e)
	o0 := e.mustPending(t, u0, "k")
	o1 := e.mustPending(t, u1, "k")

	half, err := store.New([]*sql.DB{e.dbs[0], brokenDB(t)}, e.router)
	if err != nil {
		t.Fatal(err)
	}
	rec := &recordHandler{}
	const failures = 3
	svc := degradeService(t, e, failures, func(d *Deps, _ *Config) {
		d.Store = half
		d.Logger = slog.New(rec)
	})

	for range failures {
		_, err := getOrder(t, svc, o1.GetOrderId(), u1)
		wantErr(t, err, codes.FailedPrecondition, errx.ReasonOrderShardUnavailable)
	}
	if st := svc.shardRead[1].State(); st != breaker.Open {
		t.Fatalf("read breaker of db 1 = %s after %d failures, want open", st, failures)
	}
	if got := rec.at(slog.LevelError); len(got) != 0 {
		t.Errorf("ERROR logs = %q, want none: a shard being down is not an internal error of order", got)
	}

	// 打开之后：不再碰那个库，立刻作答；列表也是同一个回答。
	start := time.Now()
	for range 5 {
		_, err := getOrder(t, svc, o1.GetOrderId(), u1)
		wantErr(t, err, codes.FailedPrecondition, errx.ReasonOrderShardUnavailable)
		wantErr(t, listUser(t, svc, u1), codes.FailedPrecondition, errx.ReasonOrderShardUnavailable)
	}
	if d := time.Since(start); d > hotReadTimeout/2 {
		t.Errorf("queries with the breaker open took %s, want them not to touch the shard", d)
	}

	// 两个库的查询并发着来：库 0 的全部成功，库 1 的全部是降级错误。
	var wg sync.WaitGroup
	var bad atomic.Int64
	for range 16 {
		wg.Go(func() {
			if o, err := getOrder(t, svc, o0.GetOrderId(), u0); err != nil || o.GetStatus() != pendingPayment {
				bad.Add(1)
			}
			if err := listUser(t, svc, u0); err != nil {
				bad.Add(1)
			}
		})
		wg.Go(func() {
			if _, err := getOrder(t, svc, o1.GetOrderId(), u1); errx.Reason(err) != errx.ReasonOrderShardUnavailable {
				bad.Add(1)
			}
			if err := listUser(t, svc, u1); errx.Reason(err) != errx.ReasonOrderShardUnavailable {
				bad.Add(1)
			}
		})
	}
	wg.Wait()
	if n := bad.Load(); n != 0 {
		t.Errorf("%d concurrent queries got the wrong answer (db 0 must succeed, db 1 must be ORDER_SHARD_UNAVAILABLE)", n)
	}
	if st := svc.shardRead[0].State(); st != breaker.Closed {
		t.Errorf("read breaker of db 0 = %s, want closed", st)
	}
	if got := svc.limits.db(0).InFlight() + svc.limits.db(1).InFlight(); got != 0 {
		t.Errorf("read slots in flight = %d after all queries returned, want 0", got)
	}
}

// 一个订单库挂住（连得上、不响应）：
//   - 调用方自己先超时的查询说明不了这个库的状态，不计入熔断器，按调用方的原因作答；
//   - 调用方还在等的查询最多等 hotReadTimeout 就答降级错误（抢在调用方边车的路由超时之前）；
//   - 熔断器打开后立刻作答，另一个库不受影响；
//   - 库恢复、冷却时间过去之后，半开的探测成功，查询恢复。
func TestShardReadHungAnswersWithinItsOwnTimeout(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	u0, u1 := usersByDB(t, e)
	o0 := e.mustPending(t, u0, "k")
	o1 := e.mustPending(t, u1, "k")
	const failures = 2
	svc := degradeService(t, e, failures, nil)

	// 库 1 的连接池只剩一个连接而且被占住：查询拿不到连接，只能等到 ctx 到期。
	e.dbs[1].SetMaxOpenConns(1)
	t.Cleanup(func() { e.dbs[1].SetMaxOpenConns(0) })
	held, err := e.dbs[1].Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()

	for range failures + 2 {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		_, err := svc.GetOrder(ctx, &orderv1.GetOrderRequest{OrderId: o1.GetOrderId(), UserId: u1})
		cancel()
		if errx.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("query with a 50ms caller deadline: %v, want DEADLINE_EXCEEDED", err)
		}
	}
	if st := svc.shardRead[1].State(); st != breaker.Closed {
		t.Fatalf("read breaker of db 1 = %s after callers gave up, want closed: their timeouts say nothing about the shard", st)
	}

	for i := range failures {
		start := time.Now()
		_, err := getOrder(t, svc, o1.GetOrderId(), u1)
		wantErr(t, err, codes.FailedPrecondition, errx.ReasonOrderShardUnavailable)
		if d := time.Since(start); d < hotReadTimeout-50*time.Millisecond || d > hotReadTimeout+time.Second {
			t.Fatalf("query %d took %s, want about hotReadTimeout (%s)", i, d, hotReadTimeout)
		}
	}
	if st := svc.shardRead[1].State(); st != breaker.Open {
		t.Fatalf("read breaker of db 1 = %s, want open", st)
	}
	start := time.Now()
	wantErr(t, listUser(t, svc, u1), codes.FailedPrecondition, errx.ReasonOrderShardUnavailable)
	mustGetStatus(t, svc, o0.GetOrderId(), u0, pendingPayment)
	if d := time.Since(start); d > hotReadTimeout/2 {
		t.Errorf("queries with the breaker open took %s, want them not to wait for the hung shard", d)
	}

	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(testCooldown)
	mustGetStatus(t, svc, o1.GetOrderId(), u1, pendingPayment)
	if st := svc.shardRead[1].State(); st != breaker.Closed {
		t.Errorf("read breaker of db 1 = %s after a successful probe, want closed", st)
	}
	if err := listUser(t, svc, u1); err != nil {
		t.Errorf("list after recovery: %v", err)
	}
}

// hotReadTimeout 必须比调用方的边车给 order 的每一个路由超时都短：主库挂住时 order 要在边车截断之前自己答出
// 降级错误。被截断的请求算 order 的 5xx，而且 order 这一侧的熔断器数不到它（ADR-0043）。
//
// 这里不解析路由的结构。集群上 deploy/cluster/mesh/order.yaml 里全是“到 order”的路由，取文件里所有的 timeout。
// 本机 gateway、payment 的边车里还有到别的服务的路由，只取 `cluster: to_order` 后面紧跟的那一个：
// 原来是全部取（“只会让检查更严”），阶段 9 加了到风控的路由（0.1 秒，比 hotReadTimeout 短是有意的），不能再这么取。
func TestHotReadTimeoutIsShorterThanRoutesToOrder(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	all := regexp.MustCompile(`(?m)^\s*timeout:\s*([0-9.]+(?:ms|s))\s*(?:#.*)?$`)
	// 路由里 cluster 和 timeout 之间只隔着注释行。
	toOrder := regexp.MustCompile(`(?m)^\s*cluster:\s*to_order\s*\n(?:\s*#.*\n)*\s*timeout:\s*([0-9.]+(?:ms|s))\s*(?:#.*)?$`)
	for rel, re := range map[string]*regexp.Regexp{
		"deploy/cluster/mesh/order.yaml": all,
		"deploy/envoy/gateway.yaml":      toOrder,
		"deploy/envoy/payment.yaml":      toOrder,
	} {
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatal(err)
		}
		ms := re.FindAllStringSubmatch(string(data), -1)
		if len(ms) == 0 {
			t.Errorf("%s: no route timeout found; did the format change?", rel)
		}
		for _, m := range ms {
			d, err := time.ParseDuration(m[1])
			if err != nil {
				t.Errorf("%s: timeout %q: %v", rel, m[1], err)
				continue
			}
			if d == 0 {
				continue // 入站路由：0s 是“不设时限”，时限由调用方那一侧的出站路由决定
			}
			if hotReadTimeout >= d {
				t.Errorf("%s: route timeout %s is not longer than hotReadTimeout %s; the sidecar would cut the request first", rel, d, hotReadTimeout)
			}
		}
	}
}
