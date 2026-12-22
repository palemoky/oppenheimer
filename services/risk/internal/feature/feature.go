// Package feature 把业务事件翻译成风控的滑动窗口计数（设计文档 9b 第 2 节）。
//
// 它是消费组 risk.features 的 handler：读 order.events、payment.events，按规则集里“事件喂的计数”
// （engine.Set.EventOps）往 window.Counters 里写。请求来的时候这些计数只读不加。
//
// # 幂等
//
// 事件是至少一次投递的；Redis 出错时 handler 返回错误，消费者会把同一批原样重试。事件喂的计数只能是
// distinct（编译规则集时就拒绝别的写法），往 HyperLogLog 里加同一个编号两次和一次一样，所以重复投递、
// 整批重写都不会多数。这一点是整个包不另存“处理过了”的前提：engine 那边放开 count 之前，这里要先改。
//
// # 时间
//
// 桶号按事件发生的时间（occur_time）算，不按处理的时间：消费者落后时事件仍然落进它发生的那个桶。
// 比 now 减最长的窗口还早的事件已经出了所有窗口，直接跳过（消费者停了很久再起来时不用一条条写）；
// 比 now 还晚的（发布方的钟快）按 now 算。
package feature

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/palemoky/oppenheimer/api/eventx"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/services/risk/internal/engine"
	"github.com/palemoky/oppenheimer/services/risk/internal/window"
)

const (
	// DefaultOpsPerTrip 是一次 pipeline 里最多放多少个计数操作。
	//
	// 一批消息最多 500 条（kafkax.DefaultMaxBatch），一个事件可能喂好几个计数，全部放进一条 pipeline
	// 会有上千条 EVALSHA。每条去重计数的脚本带 B+1 个键（最多 61 个）、还要对它们做一次 PFCOUNT，
	// 256 条大约是几百 KB 的请求、毫秒级的 Redis CPU。这个 Redis 同时在给风控决策服务（预算是 P99 20 毫秒），
	// 一条 pipeline 太大时 Redis 的事件循环会连着处理它，别的客户端的命令排在后面。256 让一批积压
	// 在几次往返里写完，又不会让一次往返长到挤占决策的延迟。
	DefaultOpsPerTrip = 256
	// writeTimeout 是一次往返的时限。消费者的 ctx 只在强制停止时取消，不设时限的话 Redis 卡住时会一直等。
	writeTimeout = 2 * time.Second
)

// RuleSets 给出现用的规则集。*engine.Holder 满足它。Load 可能返回 nil（还没有加载到规则集）。
type RuleSets interface {
	Load() *engine.Set
}

// Config 是 Handler 的配置。
type Config struct {
	Counters *window.Counters
	Rules    RuleSets
	// OrderTopic、PaymentTopic 是带环境前缀的 topic 名，handler 按消息的 topic 区分两种事件。
	OrderTopic   string
	PaymentTopic string
	// 下面的不填用默认值。
	Now        func() time.Time
	OpsPerTrip int
}

// Handler 是消费组 risk.features 的按批 handler。并发安全：它自己没有可变的状态，
// 每个分区的 worker 各自调用 Handle。
type Handler struct {
	cfg Config
}

// New 创建 Handler。
func New(cfg Config) (*Handler, error) {
	if cfg.Counters == nil || cfg.Rules == nil || cfg.OrderTopic == "" || cfg.PaymentTopic == "" {
		return nil, errors.New("feature: handler needs counters, rule sets and both topics")
	}
	if cfg.OrderTopic == cfg.PaymentTopic {
		return nil, errors.New("feature: order and payment topics must differ")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.OpsPerTrip <= 0 {
		cfg.OpsPerTrip = DefaultOpsPerTrip
	}
	return &Handler{cfg: cfg}, nil
}

// fact 是从一条消息里取出的、和计数有关的东西。label 是指标里的事件名下标；known 为 false 表示不关心的事件类型。
type fact struct {
	event   engine.Event
	label   int
	known   bool
	user    int64
	order   int64
	payment int64 // 只有 payment.* 的事件有
	occur   time.Time
}

// errNoRuleSet 是规则集还没有加载到。
var errNoRuleSet = errors.New("feature: no rule set loaded yet")

// Handle 是 kafkax.BatchHandler。
//
// 返回值：
//   - 解不开的消息、该有的编号或时间没有的消息：整批失败，消费者退回逐条处理；只有一条的批里标成
//     kafkax.Permanent 进死信，不挡住分区（ADR-0021，照 service.TrailStore.HandleDecisions）。
//   - Redis 出错：普通错误，消费者一直重试，分区停住等 Redis 恢复（仓库的约定）。重试时同一批从头再写一遍，
//     已经写进去的那部分再加一次也不会多数（见包的说明），所以不用记写到了哪里。
//   - 规则集还没加载到（nil）：普通错误，分区等着。提交掉的话启动那一段的事件就丢了。
//   - 规则集没有事件喂的计数：什么都不写，返回 nil，位点照常提交。这时连消息都不解：
//     没有计数用它们，解开也没有用处。
func (h *Handler) Handle(ctx context.Context, msgs []kafkax.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	set := h.cfg.Rules.Load()
	if set == nil {
		// 规则集还没加载到（刚启动、库不可用）：不知道这些事件有没有计数要它们，不能提交位点。
		// 返回普通错误，分区等着；加载到之后照常处理。
		return errNoRuleSet
	}
	if !set.HasEventCounters() {
		return nil
	}
	now := h.cfg.Now()

	var (
		ops    []window.Op
		counts [numLabels][numOutcomes]int64
		lags   = make([]time.Duration, 0, len(msgs))
	)
	for _, m := range msgs {
		f, err := h.decode(m)
		if err != nil {
			err = fmt.Errorf("feature: event at %s[%d]@%d: %w", m.Topic, m.Partition, m.Offset, err)
			if len(msgs) == 1 {
				return kafkax.Permanent(err)
			}
			return err
		}
		if !f.known {
			counts[f.label][outcomeIgnored]++
			continue
		}
		maxWindow := set.MaxEventWindow(f.event)
		if maxWindow == 0 {
			// 这个规则集里没有计数用这种事件。
			counts[f.label][outcomeIgnored]++
			continue
		}
		lags = append(lags, max(0, now.Sub(f.occur)))
		at := f.occur
		if at.Before(now.Add(-maxWindow)) {
			counts[f.label][outcomeSkippedLate]++
			continue
		}
		if at.After(now) {
			at = now // 发布方的钟快：按现在算，桶号不会跑到未来
		}
		start := len(ops)
		ops = appendOps(set, f, ops)
		for i := range ops[start:] {
			ops[start+i].At = at
		}
		counts[f.label][outcomeApplied]++
	}

	if err := h.write(ctx, now, ops); err != nil {
		return err
	}
	// 指标在写成功之后才记：Redis 出错时同一批会被重试，先记的话一次故障会让事件数翻好几倍。
	for e := range numLabels {
		for o := range numOutcomes {
			if n := counts[e][o]; n > 0 {
				events.Add(ctx, n, eventOpts[e][o])
			}
		}
	}
	for _, d := range lags {
		lag.Record(ctx, d.Seconds())
	}
	return nil
}

// appendOps 把编号转成十进制的键和成员，交给 EventOps 翻译。订单的事件没有支付单号，传空串：
// 数支付单的计数只认 payment.* 的事件（engine 编译时保证）。
func appendOps(set *engine.Set, f fact, ops []window.Op) []window.Op {
	payment := ""
	if f.payment > 0 {
		payment = strconv.FormatInt(f.payment, 10)
	}
	return set.EventOps(f.event, strconv.FormatInt(f.user, 10), strconv.FormatInt(f.order, 10), payment, ops)
}

// write 把 ops 按 OpsPerTrip 分成几段，每段一次往返。结果不用：这些操作只写不读。
func (h *Handler) write(ctx context.Context, now time.Time, ops []window.Op) error {
	if len(ops) == 0 {
		return nil
	}
	out := make([]int64, min(len(ops), h.cfg.OpsPerTrip))
	for chunk := range slices.Chunk(ops, h.cfg.OpsPerTrip) {
		wctx, cancel := context.WithTimeout(ctx, writeTimeout)
		err := h.cfg.Counters.Apply(wctx, now, chunk, out)
		cancel()
		if err != nil {
			return fmt.Errorf("feature: write %d counter ops: %w", len(chunk), err)
		}
	}
	return nil
}

// decode 解开一条消息。返回的错误都是“数据本身不对”：重试也解不开。
func (h *Handler) decode(m kafkax.Message) (fact, error) {
	switch m.Topic {
	case h.cfg.OrderTopic:
		ev, err := eventx.UnmarshalOrderEvent(m.Value)
		if err != nil {
			return fact{}, err
		}
		f := fact{label: eventOrderOther}
		switch ev.GetBody().(type) {
		case *eventv1.OrderEvent_Paid:
			f.event = engine.EventOrderPaid
		case *eventv1.OrderEvent_Cancelled:
			f.event = engine.EventOrderCancelled
		case *eventv1.OrderEvent_Closed:
			f.event = engine.EventOrderClosed
		case *eventv1.OrderEvent_Failed:
			f.event = engine.EventOrderFailed
		default:
			return f, nil
		}
		f.known, f.label = true, int(f.event)
		f.user, f.order = ev.GetUserId(), ev.GetOrderId()
		if f.user <= 0 || f.order <= 0 {
			return fact{}, errors.New("order event without user_id or order_id")
		}
		f.occur, err = occurTime(ev.GetOccurTime())
		return f, err
	case h.cfg.PaymentTopic:
		ev, err := eventx.UnmarshalPaymentEvent(m.Value)
		if err != nil {
			return fact{}, err
		}
		f := fact{label: eventPaymentOther}
		c := ev.GetCompleted()
		if c == nil {
			// 退款的结果和以后新增的事件：不关心。
			return f, nil
		}
		f.event = engine.EventPaymentFailed
		if c.GetSucceeded() {
			f.event = engine.EventPaymentSucceeded
		}
		f.known, f.label = true, int(f.event)
		f.user, f.order, f.payment = ev.GetUserId(), ev.GetOrderId(), ev.GetPaymentId()
		if f.user <= 0 || f.order <= 0 || f.payment <= 0 {
			return fact{}, errors.New("payment event without user_id, order_id or payment_id")
		}
		f.occur, err = occurTime(ev.GetOccurTime())
		return f, err
	default:
		// 消费者的配置和 handler 的配置对不上。重试不会好，进死信能被看见。
		return fact{}, fmt.Errorf("topic %q is neither %q nor %q", m.Topic, h.cfg.OrderTopic, h.cfg.PaymentTopic)
	}
}

func occurTime(ts *timestamppb.Timestamp) (time.Time, error) {
	if ts == nil {
		return time.Time{}, errors.New("event without occur_time")
	}
	if err := ts.CheckValid(); err != nil {
		return time.Time{}, fmt.Errorf("occur_time: %w", err)
	}
	return ts.AsTime(), nil
}
