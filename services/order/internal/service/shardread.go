package service

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/order/internal/store"
)

// 本文件是展示读（GetOrder、ListUserOrders）对订单库主库的保护：一个订单库的主库不通时，
// 这个库上的查询按降级作答，不让调用方的边车把整个 order 摘掉（ADR-0043）。
//
// 要解决的事（阶段 4 的 s020，2026-11-27）：两个订单库里一个的主库不通，查它的请求要么等满时限后答
// UNAVAILABLE，要么被调用方的边车截成 504，都算 order 这个端点的 5xx。流量很低时（夜里，只有探针）
// 没有别的成功请求把“连续”打断，5 次就凑够了，order 的两个副本一起被摘除，另一个库上的用户拿到
// no healthy upstream。order 自己是好的，坏的是它的一个依赖：按 errx.Degraded 的规则不该是 5xx。
//
// 光改错误码不够，要三件事一起：
//  1. 时限比调用方的路由超时短（hotReadTimeout）。原来列表的时限是 3 秒，和 gateway 到 order 的路由超时一样长，
//     边车先截断；被截断的请求在 order 这里看到的是调用方取消，说明不了订单库的状态（depOutcome 记 Ignored），
//     熔断器永远数不到。order 必须抢在边车之前自己作答。
//  2. 失败时答降级错误（FAILED_PRECONDITION 加 ORDER_SHARD_UNAVAILABLE），边车归成 4xx，不计入摘除，
//     还会把“连续 5xx”的计数清零。
//  3. 每个订单库一个熔断器。没有它，每个查询都要等满 hotReadTimeout 才失败；打开之后立刻作答，
//     也不再占这个库的连接和展示读的名额。
//
// 只管展示读。做决定的读和写（落库、取消、支付结果）不经过这里：它们失败了要么是消费者重试，
// 要么必须如实告诉调用方“没做成”，不能拿一个降级的回答顶替。落库那一侧另有按库的熔断器（landingHealth）。

// errShardReadUnavailable 是订单所在的订单库不可读时对外的错误。
var errShardReadUnavailable = errx.Degraded(errx.ReasonOrderShardUnavailable,
	"orders stored on this shard are temporarily unavailable, retry later")

func isShardReadUnavailable(err error) bool {
	return errx.Reason(err) == errx.ReasonOrderShardUnavailable
}

// newShardReadBreakers 给每个订单库建一个展示读的熔断器。
//
// MinFailureSpan 用落库健康的那个值：两者看的是同一个库。展示读的并发最多十几个，主库停顿几百毫秒会让
// 在途的几个一起超时，只数次数的话这一下就把这个库的查询关掉一个冷却期。
func (s *Service) newShardReadBreakers(dbs int, cfg Config, cooldown time.Duration) []*breaker.Breaker {
	out := make([]*breaker.Breaker, dbs)
	for i := range out {
		out[i] = breaker.New(breaker.Config{
			Name: "order-db-" + strconv.Itoa(i) + "-read", Failures: cfg.BreakerFailures, Cooldown: cooldown,
			MinFailureSpan: cfg.LandingFailureSpan, Now: s.clock, OnChange: s.breakerChanged,
		})
	}
	return out
}

// shardReadBreaker 返回第 db 个订单库的展示读熔断器；下标不在范围里时返回 nil（不经过熔断器）。
func (s *Service) shardReadBreaker(db int) *breaker.Breaker {
	if db < 0 || db >= len(s.shardRead) {
		return nil
	}
	return s.shardRead[db]
}

// hotRead 是展示读对第 db 个订单库主库的一次读：先过这个库的熔断器，再占它的展示读名额，最多 hotReadTimeout。
//
// 返回值：
//   - errShardReadUnavailable：熔断器没有放行（主库没有被访问），或者这一次读失败了而调用方还在等
//     （连不上、挂住、这一跳超时、主库拒绝连接）。
//   - errReadBusy：名额满了。说明的是查询太多，不是主库坏了，不计入熔断器（Ignored）。
//   - store.ErrNotFound：没有这一行。是业务结果，算成功。
//   - 其余错误原样返回（调用方取消或超时；MySQL 明确答复的错误，例如扩容切换时的表不存在），
//     由调用方交给 internal 映射。
//
// 熔断器在占名额之前问，理由同 coldRead：打开时不该占名额。
func (s *Service) hotRead(ctx context.Context, db int, op string, fn func(context.Context) error) error {
	done := func(breaker.Outcome) {}
	if b := s.shardReadBreaker(db); b != nil {
		var err error
		if done, err = b.Allow(); err != nil {
			return errShardReadUnavailable
		}
	}
	release, err := acquire(s.limits.db(db))
	if err != nil {
		done(breaker.Ignored)
		return err
	}
	defer release()
	err = hop(ctx, hotReadTimeout, fn)
	switch {
	case err == nil, errors.Is(err, store.ErrNotFound):
		done(breaker.Success)
		return err
	case isServerAnswer(err) && !isServerRefusal(err):
		// 主库答复了一个错误：它是通的。错在语句或者表（internal 认得其中的“表不存在”），不是可用性。
		done(breaker.Success)
		return err
	}
	out := depOutcome(ctx, err)
	done(out)
	if out != breaker.Failure {
		return err // 调用方已经取消或超时：说明不了主库的状态，按调用方的原因作答
	}
	// 熔断器打开之后主库不再被访问，这条日志也就不再出现（半开时每个冷却期一条），不会刷屏。
	s.logger.WarnContext(ctx, "order shard read failed, degrading", "op", op, "db", db, "error", err)
	return errShardReadUnavailable
}

// MySQL 的错误号：主库答复了，但答的是“现在不接待”。
const (
	erConCountError       = 1040 // Too many connections
	erServerShutdown      = 1053 // Server shutdown in progress
	erTooManyUserConnects = 1203 // User already has more than 'max_user_connections' active connections：全局变量 max_user_connections 的上限
	// 账号自己的上限（ALTER USER ... WITH MAX_USER_CONNECTIONS n，ADR-0045）答的是 1226，不是 1203：
	// User 'app' has exceeded the 'max_user_connections' resource。2026-11-30 重跑 s023 时才知道：当时只认 1203，
	// 坏库上的读成了 INTERNAL，gateway 的边车把 order 的两个副本摘除了，好库的用户也跟着失败。
	erUserLimitReached = 1226
)

// isServerRefusal 判断 err 是不是主库明确答复的“连接数满了”或者“正在关闭”。
// 这几个虽然是 MySQL 自己答的（isServerAnswer），说的却是它现在不可用，和连不上是一回事。
func isServerRefusal(err error) bool {
	me, ok := errors.AsType[*mysql.MySQLError](err)
	if !ok {
		return false
	}
	switch me.Number {
	case erConCountError, erServerShutdown, erTooManyUserConnects, erUserLimitReached:
		return true
	}
	return false
}
