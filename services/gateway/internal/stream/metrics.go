package stream

import (
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/palemoky/oppenheimer/pkg/otelx"
)

// hub 的指标（ADR-0087 第 7 节）。标签都是有限的枚举，组合预先建好。
//
// 当前连接数（gateway.stream.connections）是现读的瞬时值，由装配的地方调 Hub.Observe 登记。

const instrumentationScope = "github.com/palemoky/oppenheimer/services/gateway/internal/stream"

var (
	meter = otelx.Meter(instrumentationScope)

	// pollRounds 是问上游的轮数，标签 outcome（ok、failed）。没有人在看的那些轮也算 ok：
	// 它的用处是看“问不通”占多少，不是看问了多少次。
	pollRounds = otelx.Counter(meter, "gateway.stream.polls", "推送的 hub 问上游的轮数")
	// closedTotal 是 hub 结束掉的连接数，标签 reason。客户端自己走的、到了最长时间的不经过 hub，由 handler 记。
	closedTotal = otelx.Counter(meter, "gateway.stream.closed", "结束的推送连接数")
)

// Observe 登记当前连接数的指标（gateway.stream.connections）。返回的函数在进程退出时调用。
func (h *Hub) Observe() (unregister func(), err error) {
	return otelx.ObserveGauge(meter, "gateway.stream.connections", "这个副本上开着的推送连接数",
		func() int64 { return int64(h.Connections()) })
}

// Closed 给 handler 用：记一条不是 hub 结束的连接（见 CloseReason）。
func Closed(reason CloseReason) metric.AddOption { return closedAttrs[reason] }

// ClosedCounter 返回记连接结束的计数器，和 Closed 配着用。
func ClosedCounter() metric.Int64Counter { return closedTotal }

// CloseReason 是一条连接为什么结束。
type CloseReason uint8

// 连接结束的原因。前四个由 hub 记，后三个由 handler 记。
const (
	// CloseDone：订单到了终态。
	CloseDone CloseReason = iota
	// CloseGone：订单查不到了。
	CloseGone
	// CloseDisabled：推送被开关关掉。
	CloseDisabled
	// CloseShutdown：进程在退出。
	CloseShutdown
	// CloseClient：客户端走了。
	CloseClient
	// CloseMaxAge：连接到了最长时间，让它重连。
	CloseMaxAge
	// CloseSlow：往连接上写不出去（客户端收得太慢或者已经不在了）。
	CloseSlow
	numCloseReasons
)

var closeReasonNames = [numCloseReasons]string{"done", "gone", "disabled", "shutdown", "client", "max_age", "slow"}

var closedAttrs = func() (out [numCloseReasons]metric.AddOption) {
	for r := range numCloseReasons {
		out[r] = metric.WithAttributeSet(attribute.NewSet(attribute.String("reason", closeReasonNames[r])))
	}
	return out
}()

var (
	closedDone     = closedAttrs[CloseDone]
	closedGone     = closedAttrs[CloseGone]
	closedDisabled = closedAttrs[CloseDisabled]
	closedShutdown = closedAttrs[CloseShutdown]

	roundOK     = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "ok")))
	roundFailed = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "failed")))
)
