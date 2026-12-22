package engine

import (
	"errors"
	"fmt"
	"time"

	"github.com/palemoky/oppenheimer/services/risk/internal/window"
)

// Event 是能喂计数的业务事件（设计文档 9b 第 2 节）。它们来自 order.events 和 payment.events，
// 由 internal/feature 的消费者翻译成这里的枚举；规则集里用名字写（CounterSource.Events）。
type Event uint8

// 事件。名字是规则集里的写法，是契约：改名会让已有的规则集编译不过。
const (
	EventOrderPaid        Event = iota // order.paid：订单已支付
	EventOrderCancelled                // order.cancelled：用户取消
	EventOrderClosed                   // order.closed：超时没支付被关掉
	EventOrderFailed                   // order.failed：受理之后落库失败（库存不足、券不可用）
	EventPaymentSucceeded              // payment.succeeded：一次支付成功
	EventPaymentFailed                 // payment.failed：一次支付失败
	numEvents
)

var eventNames = map[string]Event{
	"order.paid":        EventOrderPaid,
	"order.cancelled":   EventOrderCancelled,
	"order.closed":      EventOrderClosed,
	"order.failed":      EventOrderFailed,
	"payment.succeeded": EventPaymentSucceeded,
	"payment.failed":    EventPaymentFailed,
}

// eventMember 是事件喂的计数数的是哪个编号。
type eventMember uint8

const (
	memberOrder eventMember = iota + 1
	memberPayment
)

// compileEventCounter 编译一个事件喂的计数。它比请求喂的计数限制多：
//
//   - Dim 只能是 user：事件里只有用户号，没有设备、地址。
//   - Kind 只能是 distinct，Member 是 "order"（数不同的订单）或 "payment"（数不同的支付单）。
//     事件是至少一次投递的，同一个事件会来两次；往 HyperLogLog 里加同一个编号两次和加一次一样，
//     所以“不同的个数”天生幂等。count 做不到（要另存一份“这个事件处理过了”），所以不让用。
//   - "payment" 只能配 payment.* 的事件：订单的事件里没有支付单号（已支付的有，别的没有）。
func compileEventCounter(cs CounterSource) (*counter, error) {
	if len(cs.Scenes) > 0 {
		return nil, errors.New("a counter is fed by scenes or by events, not both")
	}
	if cs.Kind != "distinct" {
		return nil, fmt.Errorf("kind %q: a counter fed by events must be distinct (events are delivered at least once; counting distinct ids is idempotent, counting occurrences is not)", cs.Kind)
	}
	if cs.Dim != "user" {
		return nil, fmt.Errorf("dim %q: a counter fed by events must be by user (events carry no device, ip or address)", cs.Dim)
	}
	c := &counter{dim: DimUser}
	switch cs.Member {
	case "order":
		c.eventMember = memberOrder
	case "payment":
		c.eventMember = memberPayment
	default:
		return nil, fmt.Errorf("member %q: a counter fed by events counts distinct order or payment ids", cs.Member)
	}
	for _, name := range cs.Events {
		e, ok := eventNames[name]
		if !ok {
			return nil, fmt.Errorf("event %q is not known", name)
		}
		if c.events[e] {
			return nil, fmt.Errorf("event %q listed twice", name)
		}
		if c.eventMember == memberPayment && e != EventPaymentSucceeded && e != EventPaymentFailed {
			return nil, fmt.Errorf("event %q carries no payment id: member payment needs payment.* events", name)
		}
		c.events[e] = true
	}
	w, err := time.ParseDuration(cs.Window)
	if err != nil {
		return nil, fmt.Errorf("window %q: %w", cs.Window, err)
	}
	c.spec, err = window.NewSpec(cs.Name, window.KindDistinct, w, cs.Buckets)
	if err != nil {
		return nil, err
	}
	return c, nil
}

// HasEventCounters 回答这个规则集有没有事件喂的计数。没有的话消费者什么都不用做。
func (s *Set) HasEventCounters() bool {
	for e := range numEvents {
		if len(s.byEvent[e]) > 0 {
			return true
		}
	}
	return false
}

// MaxEventWindow 是事件 e 喂的计数里最长的窗口加一个桶宽。比它还早的事件已经出了所有窗口，不用处理。
// 没有计数用这种事件时返回 0。
func (s *Set) MaxEventWindow(e Event) time.Duration {
	if e >= numEvents {
		return 0
	}
	var longest time.Duration
	for _, c := range s.byEvent[e] {
		longest = max(longest, c.spec.Window+c.spec.Window/time.Duration(c.spec.Buckets))
	}
	return longest
}

// EventOps 把一个事件翻译成要加的计数，接在 dst 后面返回。userKey、orderKey、paymentKey 是十进制的编号；
// paymentKey 为空时（订单的事件）数支付单的计数不动。返回的 Op 是只写的（WriteOnly）：事件只加不读。
func (s *Set) EventOps(e Event, userKey, orderKey, paymentKey string, dst []window.Op) []window.Op {
	if e >= numEvents || userKey == "" {
		return dst
	}
	for _, c := range s.byEvent[e] {
		member := orderKey
		if c.eventMember == memberPayment {
			member = paymentKey
		}
		if member == "" {
			continue
		}
		dst = append(dst, window.Op{Spec: c.spec, Key: userKey, Member: member, WriteOnly: true})
	}
	return dst
}
