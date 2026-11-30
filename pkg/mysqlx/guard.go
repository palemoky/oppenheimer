package mysqlx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/palemoky/oppenheimer/pkg/breaker"
)

// GuardCooldown 是 Guard 的熔断器打开之后多久放一个探测。库回来之后最多晚这么久恢复，所以取得短。
const GuardCooldown = time.Second

// ErrUnavailable 标记“库现在用不了”：Guard 的熔断器没有放行，或者这一次访问连不上、等到了 Guard.Do 的时限。
// 服务把它答成降级错误（errx.Degraded），不答 INTERNAL，也不答 UNAVAILABLE（ADR-0047）。
var ErrUnavailable = errors.New("mysqlx: database unavailable")

// Guard 包住请求路径上对库的访问：一个熔断器加每次访问的时限。只有一个库的服务（inventory、payment、orderindex）用它。
//
// 出处是 2026-11-30 的三次实验（ADR-0047）：mysql-main 的 Pod 被强制删掉，12 秒就回来了，业务却失败了约 50 秒。
// 头几秒库的地址拒绝连接，之后连接池里连着旧 Pod 的连接是挂住的：请求等到调用方边车的路由超时，边车把自己的 504
// 算成这个服务的失败，连续 5 次摘除 30 秒（ADR-0042），库回来之后请求还到不了服务。只把“连不上”的错误答成
// 降级错误不够，被边车截断的请求服务自己数不到；必须自己先超时，时限要比调用方那条路由的超时短
// （deploy/cluster/mesh/，各服务有测试核对）。熔断器打开之后不碰库、立刻作答，调用方不用每次等满时限。
//
// 后台任务（中继、消费者、对账）不该经过它：它们没有人在等，库不在时自己重试。
type Guard struct {
	b *breaker.Breaker
}

// NewGuard 建一个 Guard。name 是熔断器的名字（日志里用），logger 为 nil 时用 slog.Default()。
func NewGuard(name string, logger *slog.Logger) *Guard {
	if logger == nil {
		logger = slog.Default()
	}
	return &Guard{b: breaker.New(breaker.Config{
		Name: name, Cooldown: GuardCooldown,
		OnChange: func(name string, from, to breaker.State) {
			logger.Warn("database breaker changed", "breaker", name, "from", from.String(), "to", to.String())
		},
	})}
}

// Breaker 返回里面的熔断器（给状态展示和测试用）。
func (g *Guard) Breaker() *breaker.Breaker { return g.b }

// Do 是对库的一次访问（一次读，或者一个事务连同它的重试）：先过熔断器，再加时限 d。
//
// 返回值：
//   - ErrUnavailable（包着原因）：熔断器没有放行；或者这一次连不上、被库拒绝（Unavailable）、
//     等到了这里设的时限，而调用方还在等。
//   - 其余错误原样返回：调用方自己取消或超时了（说明不了库的状态，不计入熔断器）；库答复的错误
//     （死锁、约束、没有这一行）说明它是通的，算成功。
func (g *Guard) Do(ctx context.Context, d time.Duration, fn func(context.Context) error) error {
	done, err := g.b.Allow()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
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
	case Unavailable(err), errors.Is(err, context.DeadlineExceeded):
		// 调用方的 ctx 还有效而错误是超时：到的是这里设的时限，库慢或者挂住了。
		done(breaker.Failure)
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	done(breaker.Success)
	return err
}
