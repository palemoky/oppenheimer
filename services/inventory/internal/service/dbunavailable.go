package service

import (
	"context"
	"time"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
)

// 请求路径上访问库的时限（mysqlx.Guard，ADR-0047）。要比调用方边车那条路由的超时短
// （deploy/cluster/mesh/inventory.yaml，TestDBTimeoutsAreShorterThanRoutes 核对）。
const (
	// dbTimeout 用在 gateway 的 GetStock 和 order 的 Reserve 上，那两条路由都是 3 秒。
	// 留 1 秒给闸门的调用和网络；Reserve 那条路由当初放宽到 3 秒是为了盘卡一下时不误判，2 秒仍然留着这个余量。
	dbTimeout = 2 * time.Second
	// dbTimeoutFast 用在 order 受理时同步调的 WarmUp 上，那条路由是 1 秒。
	dbTimeoutFast = 700 * time.Millisecond
)

// errDBUnavailable 是 mysqlx.ErrUnavailable：库的熔断器没有放行，或者这一次访问连不上、等到了时限。
// toStatus 把它答成降级错误 INVENTORY_UNAVAILABLE。
var errDBUnavailable = mysqlx.ErrUnavailable

// dbCall 是请求路径上对库的一次访问（一次读，或者一个事务连同它的死锁重试），经过 s.db（见 mysqlx.Guard）。
// 后台任务（应用增量、闸门对账）不经过它。
func (s *Service) dbCall(ctx context.Context, d time.Duration, fn func(context.Context) error) error {
	return s.db.Do(ctx, d, fn)
}
