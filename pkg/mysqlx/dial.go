package mysqlx

import (
	"context"
	"net"
	"time"
)

// 连接对端不应答时多久放手（ADR-0056）。
//
// 进程被杀、Pod 被删时，对面的内核会回 RST 或 FIN，连接立刻报错。机器断电、网线被拔、包被丢时什么都不回：
// 连接是个“黑洞”，只有超时能发现。带时限的 ctx 能截住大多数语句（驱动在 ctx 取消时关连接），截不住的有两类：
// database/sql 的 Commit、Rollback 不带 ctx；消费者的 handler 拿到的 ctx 本来就没有时限。
// 2026-12-02 的节点断电实验里，一条 COMMIT 就这样等了约 150 秒：那是 Go 默认的 TCP keepalive（空闲 15 秒、
// 每 15 秒探一次、9 次），期间这个消费者入不了组，另一个库的落库也跟着停。
//
// 两道，都在传输层，不限制一条语句合法地执行多久：
//   - keepalive：已经发出去的包对面确认过、正在等结果时（COMMIT 等半同步的确认、等行锁），连接是空闲的，
//     空闲 keepAliveIdle 之后每 keepAliveInterval 探一次，keepAliveCount 次没有应答就断。合计约 11 秒。
//   - TCP_USER_TIMEOUT（只有 Linux）：发出去的数据一直没有被确认时（对端没了之后才发的语句），keepalive 不探
//     （它只在空闲时探），内核按重传的退避一直试，默认十几分钟。这个选项让“有数据未确认超过这么久”就断。
//     Linux 上设了它之后，keepalive 判死的时间也以它为准，所以取值和上面的合计对齐。
const (
	keepAliveIdle     = 5 * time.Second
	keepAliveInterval = 2 * time.Second
	keepAliveCount    = 3
	tcpUserTimeout    = keepAliveIdle + keepAliveCount*keepAliveInterval
)

// dialer 返回建连用的 Dialer：timeout 是建连的时限，其余是上面的两道。
func dialer(timeout time.Duration) *net.Dialer {
	return &net.Dialer{
		Timeout: timeout,
		KeepAliveConfig: net.KeepAliveConfig{
			Enable:   true,
			Idle:     keepAliveIdle,
			Interval: keepAliveInterval,
			Count:    keepAliveCount,
		},
		Control: controlUserTimeout,
	}
}

// dialFunc 是交给驱动的建连函数（mysql.Config.DialFunc）。
func dialFunc(timeout time.Duration) func(ctx context.Context, network, addr string) (net.Conn, error) {
	d := dialer(timeout)
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return d.DialContext(ctx, network, addr)
	}
}
