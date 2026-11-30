package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
)

// 请求路径上访问库的时限。要比调用方边车那条路由的超时短（deploy/cluster/mesh/inventory.yaml）：
// 边车先超时的话，它把自己的 504 算成 inventory 的失败，连续 5 次就摘除 30 秒（ADR-0042），而被它截断的请求
// inventory 自己是数不到的，来不及答降级错误。所以要抢在边车之前作答（和 order 的展示读一样，ADR-0043）。
const (
	// dbTimeout 用在 gateway 的 GetStock 和 order 的 Reserve 上，那两条路由都是 3 秒。
	// 留 1 秒给闸门的调用和网络；Reserve 那条路由当初放宽到 3 秒是为了盘卡一下时不误判，2 秒仍然留着这个余量。
	dbTimeout = 2 * time.Second
	// dbTimeoutFast 用在 order 受理时同步调的 WarmUp 上，那条路由是 1 秒。
	dbTimeoutFast = 700 * time.Millisecond
	// dbBreakerCooldown 是库的熔断器打开之后多久放一个探测。库回来之后最多晚这么久恢复，所以取得短。
	dbBreakerCooldown = time.Second
)

// errDBUnavailable 标记“库现在用不了”：熔断器没有放行，或者这一次访问连不上、等到了 dbCall 自己的时限。
// toStatus 把它答成降级错误 INVENTORY_UNAVAILABLE（ADR-0047）。
var errDBUnavailable = errors.New("inventory database unavailable")

// newDBBreaker 建请求路径上访问库用的熔断器。
func (s *Service) newDBBreaker() *breaker.Breaker {
	return breaker.New(breaker.Config{
		Name: "inventory-db", Cooldown: dbBreakerCooldown,
		OnChange: func(name string, from, to breaker.State) {
			s.logger.Warn("database breaker changed", "breaker", name, "from", from.String(), "to", to.String())
		},
	})
}

// dbCall 是请求路径上对库的一次访问（一次读，或者一个事务连同它的死锁重试）：先过熔断器，再加时限 d。
//
// 出处是 2026-11-30 的两次实验（阶段 4 计划的 T5 前一半）：mysql-main 的 Pod 被强制删掉，12 秒就回来了，
// 业务却失败了约 50 秒。头几秒库的地址拒绝连接，之后连接池里连着旧 Pod 的连接是挂住的：请求等到调用方边车的
// 路由超时，边车把 inventory 的两个副本摘除 30 秒。只把“连不上”的错误答成降级错误不够（那一版上线后量到的还是
// 53 秒），必须自己先超时。熔断器打开之后不碰库、立刻作答，调用方不用每次等满时限。
//
// 返回值：
//   - errDBUnavailable（包着原因）：熔断器没有放行；或者这一次连不上、被库拒绝（mysqlx.Unavailable）、
//     等到了这里设的时限，而调用方还在等。
//   - 其余错误原样返回：调用方自己取消或超时了（说明不了库的状态，不计入熔断器）；库答复的错误
//     （死锁、约束、业务上的拒绝）说明它是通的，算成功。
func (s *Service) dbCall(ctx context.Context, d time.Duration, fn func(context.Context) error) error {
	done, err := s.dbBreaker.Allow()
	if err != nil {
		return fmt.Errorf("%w: %w", errDBUnavailable, err)
	}
	cctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	err = fn(cctx)
	switch {
	case err == nil:
		done(breaker.Success)
		return nil
	case ctx.Err() != nil:
		done(breaker.Ignored)
		return err
	case mysqlx.Unavailable(err), errors.Is(err, context.DeadlineExceeded):
		// 调用方的 ctx 还有效而错误是超时：到的是这里设的时限，库慢或者挂住了。
		done(breaker.Failure)
		return fmt.Errorf("%w: %w", errDBUnavailable, err)
	}
	done(breaker.Success)
	return err
}
