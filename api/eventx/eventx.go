// Package eventx 集中定义事件的 topic 名、消息 key 和编解码，供发布方和订阅方共用。
//
// 事件的消息类型在 api/proto/oppenheimer/event/v1/events.proto。
// topic 名、key 的格式和序列化方式同样是契约的一部分，写在一处，避免两边各写各的而对不上。
package eventx

import (
	"errors"
	"fmt"
	"strconv"

	"google.golang.org/protobuf/proto"

	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
)

// topic 的基础名。实际使用时要经过 Topic 加上环境前缀。
const (
	// OrderEvents 由订单服务发布，消息类型是 OrderEvent。
	OrderEvents = "order.events"
	// PaymentEvents 由支付服务发布，消息类型是 PaymentEvent。
	PaymentEvents = "payment.events"
	// OrderSubmit 是已受理、等待落库的下单请求，消息类型是 OrderSubmitted。
	OrderSubmit = "order.submit"
	// OrderCloseDelay 是延迟关单的提醒，消息类型是 OrderCloseDue。
	// 这是一个固定延迟的 topic：里面所有消息的延迟时长都等于支付时限（见 ADR-0009）。
	OrderCloseDelay = "order.close.delay"
	// CDCOrders 是订单表（orders_N）的行变更，由 CDC 服务从 binlog 读出后发布，消息类型是 cdc.v1.RowChange，
	// key 是 order_id。压缩保留（cleanup.policy=compact）：每个订单至少留着最新的一条，
	// 新增的下游从头消费就能得到全量。见 ADR-0014。
	CDCOrders = "cdc.order.orders"
	// CDCCheckpoint 存 CDC 各条流水线的位点，消息类型是 cdc.v1.Checkpoint，key 是流水线名。
	// 压缩保留，只有一个分区：位点只需要每个 key 的最新值。
	CDCCheckpoint = "cdc.checkpoint"
)

// Partitions 是本机创建 topic 时使用的分区数。
const Partitions = 4

// CloseDelayPartitions 是延迟关单 topic（OrderCloseDelay）的分区数，比别的 topic 多。
//
// 定这个数的时候延迟消费者在分区内只能串行，同时处理的消息数就是分区数（之后加了“队首到期之后按 key 并发”，
// 见 kafkax.NewDelayConsumer 和 order 的 CLOSE_CONCURRENCY；分区数没有改回去，topic 的分区只能加不能减）。4 个分区时量到的上限是每秒约 140 条（每条 26 到 30 毫秒，空闲时），
// 过载时 40 到 110 条，低于落库的上限（约 190 单/秒）：2026-11-23 的压测里订单以每秒 190 张进来，
// 到期的消息越排越晚，没付款的订单最晚在下单 40 分钟后才关（时限 15 分钟），见设计文档 3c 第 8 节
// “第 14 项的追查”第 2 条。8 个分区把上限翻一倍，高于落库的上限。
// 没有取更大：每个分区的 worker 关单时占一条订单库的连接，order 的连接池在过载时本来就贴着上限
// （deploy/cluster/services/order.yaml 的 MYSQL_MAX_OPEN_CONNS）。
//
// 已经存在的 topic 不会被 EnsureTopics 改分区数：集群上用 scripts/cluster/middleware.sh kafka-topics 加。
// 加分区是安全的：每张订单只有一条消息，没有按 key 的顺序要求；老分区里没到期的消息照常在原来的分区里
// 到期、处理；新分区没有已提交的位点，消费者从头读（kafkax 的 ConsumeResetOffset 是 AtStart），不会漏。
const CloseDelayPartitions = 8

// DLQSuffix 是死信 topic 的后缀，与 kafkax 的默认值一致。
const DLQSuffix = ".dlq"

// Topic 返回带环境前缀的 topic 名。prefix 来自配置 KAFKA_PREFIX，
// 用来让端到端测试和本机手动运行的环境共用一个 Kafka 而互不干扰。
func Topic(prefix, name string) string { return prefix + name }

// Group 返回带环境前缀的消费者组名。约定基础名为 "<消费方服务>.<topic 去掉点后的简称>"，
// 例如 inventory.order-events。
func Group(prefix, name string) string { return prefix + name }

// 各消费者组的基础名。
const (
	GroupInventoryOrderEvents = "inventory.order-events"
	GroupPaymentOrderEvents   = "payment.order-events"
	GroupOrderPaymentEvents   = "order.payment-events"
	GroupOrderSubmit          = "order.order-submit"
	GroupOrderCloseDelay      = "order.order-close-delay"
	GroupOrderIndexCDCOrders  = "orderindex.cdc-orders"
	// GroupReconCDCOrders 是 recon watch-changes 的消费组：它跟着订单的行变更核对派生数据，
	// 和 orderindex 各读各的，互不影响位点。
	GroupReconCDCOrders = "recon.cdc-orders"
)

// OrderKey 返回以订单号为准的消息 key。
// 两个 topic 的消息都用它：同一订单的事件落在同一分区，按发布顺序到达。
func OrderKey(orderID int64) []byte {
	return strconv.AppendInt(nil, orderID, 10)
}

// ParseOrderKey 是 OrderKey 的逆运算：从消息的 key 里取回订单号。key 不是 OrderKey 的格式时 ok 为 false。
// 发布方按订单号给消息指定分区时用它（payment 的中继手里只有 outbox 行的 topic 和 key，ADR-0044）。
func ParseOrderKey(key []byte) (orderID int64, ok bool) {
	orderID, err := strconv.ParseInt(string(key), 10, 64)
	if err != nil || orderID <= 0 {
		return 0, false
	}
	return orderID, true
}

// MarshalOrderEvent 序列化 OrderEvent，返回消息的 key 和 value。
func MarshalOrderEvent(ev *eventv1.OrderEvent) (key, value []byte, err error) {
	if ev.GetOrderId() <= 0 {
		return nil, nil, errors.New("eventx: order event without order_id")
	}
	value, err = proto.Marshal(ev)
	if err != nil {
		return nil, nil, fmt.Errorf("eventx: marshal order event: %w", err)
	}
	return OrderKey(ev.GetOrderId()), value, nil
}

// UnmarshalOrderEvent 反序列化 OrderEvent。
// 失败说明消息不是这个类型或已损坏，重试没有意义，消费者应当把它送进死信。
func UnmarshalOrderEvent(value []byte) (*eventv1.OrderEvent, error) {
	ev := &eventv1.OrderEvent{}
	if err := proto.Unmarshal(value, ev); err != nil {
		return nil, fmt.Errorf("eventx: unmarshal order event: %w", err)
	}
	return ev, nil
}

// MarshalPaymentEvent 序列化 PaymentEvent，返回消息的 key 和 value。
// key 用订单号而不是支付单号：订单服务按订单处理支付结果，同一订单的消息应当有序。
func MarshalPaymentEvent(ev *eventv1.PaymentEvent) (key, value []byte, err error) {
	if ev.GetOrderId() <= 0 || ev.GetPaymentId() <= 0 {
		return nil, nil, errors.New("eventx: payment event without order_id or payment_id")
	}
	value, err = proto.Marshal(ev)
	if err != nil {
		return nil, nil, fmt.Errorf("eventx: marshal payment event: %w", err)
	}
	return OrderKey(ev.GetOrderId()), value, nil
}

// UnmarshalPaymentEvent 反序列化 PaymentEvent。
func UnmarshalPaymentEvent(value []byte) (*eventv1.PaymentEvent, error) {
	ev := &eventv1.PaymentEvent{}
	if err := proto.Unmarshal(value, ev); err != nil {
		return nil, fmt.Errorf("eventx: unmarshal payment event: %w", err)
	}
	return ev, nil
}

// MarshalOrderSubmitted 序列化 OrderSubmitted，返回消息的 key 和 value。
func MarshalOrderSubmitted(m *eventv1.OrderSubmitted) (key, value []byte, err error) {
	if m.GetOrderId() <= 0 {
		return nil, nil, errors.New("eventx: order submitted without order_id")
	}
	value, err = proto.Marshal(m)
	if err != nil {
		return nil, nil, fmt.Errorf("eventx: marshal order submitted: %w", err)
	}
	return OrderKey(m.GetOrderId()), value, nil
}

// UnmarshalOrderSubmitted 反序列化 OrderSubmitted。
func UnmarshalOrderSubmitted(value []byte) (*eventv1.OrderSubmitted, error) {
	m := &eventv1.OrderSubmitted{}
	if err := proto.Unmarshal(value, m); err != nil {
		return nil, fmt.Errorf("eventx: unmarshal order submitted: %w", err)
	}
	return m, nil
}

// MarshalOrderCloseDue 序列化 OrderCloseDue，返回消息的 key 和 value。
func MarshalOrderCloseDue(m *eventv1.OrderCloseDue) (key, value []byte, err error) {
	if m.GetOrderId() <= 0 {
		return nil, nil, errors.New("eventx: order close due without order_id")
	}
	value, err = proto.Marshal(m)
	if err != nil {
		return nil, nil, fmt.Errorf("eventx: marshal order close due: %w", err)
	}
	return OrderKey(m.GetOrderId()), value, nil
}

// UnmarshalOrderCloseDue 反序列化 OrderCloseDue。
func UnmarshalOrderCloseDue(value []byte) (*eventv1.OrderCloseDue, error) {
	m := &eventv1.OrderCloseDue{}
	if err := proto.Unmarshal(value, m); err != nil {
		return nil, fmt.Errorf("eventx: unmarshal order close due: %w", err)
	}
	return m, nil
}

// TopicDispatchEvents 是派单事件的 topic 的基础名（设计文档 10b 的 5.7）。
const TopicDispatchEvents = "dispatch.events"

// GroupLocationOrderEvents 是 location 里的派单消费 order.events 的消费者组的基础名。
const GroupLocationOrderEvents = "location.order-events"

// GroupCouponOrderEvents 是券服务消费 order.events 的消费者组（设计文档 8a）：paid 核销券，cancelled、closed、failed 释放券。
const GroupCouponOrderEvents = "coupon.order-events"

// MarshalDispatchEvent 序列化 DispatchEvent，返回消息的 key（订单号）和 value。
func MarshalDispatchEvent(ev *eventv1.DispatchEvent) (key, value []byte, err error) {
	if ev.GetOrderId() <= 0 {
		return nil, nil, errors.New("eventx: dispatch event without order_id")
	}
	value, err = proto.Marshal(ev)
	if err != nil {
		return nil, nil, fmt.Errorf("eventx: marshal dispatch event: %w", err)
	}
	return OrderKey(ev.GetOrderId()), value, nil
}

// UnmarshalDispatchEvent 反序列化 DispatchEvent。
func UnmarshalDispatchEvent(value []byte) (*eventv1.DispatchEvent, error) {
	ev := &eventv1.DispatchEvent{}
	if err := proto.Unmarshal(value, ev); err != nil {
		return nil, fmt.Errorf("eventx: unmarshal dispatch event: %w", err)
	}
	return ev, nil
}

// TopicCouponEvents 是券服务发出的事件（到期提醒），key 是用户号。现在没有消费者。
const TopicCouponEvents = "coupon.events"

// UserKey 是按用户分区的消息的 key：用户号的十进制字符串。
func UserKey(userID int64) []byte {
	return strconv.AppendInt(nil, userID, 10)
}

// MarshalCouponEvent 把券的事件编码成消息的 key 和 value。
func MarshalCouponEvent(ev *eventv1.CouponEvent) (key, value []byte, err error) {
	if ev.GetUserId() <= 0 {
		return nil, nil, errors.New("eventx: coupon event without user_id")
	}
	value, err = proto.Marshal(ev)
	if err != nil {
		return nil, nil, fmt.Errorf("eventx: marshal coupon event: %w", err)
	}
	return UserKey(ev.GetUserId()), value, nil
}

// UnmarshalCouponEvent 解码 coupon.events 的消息。
func UnmarshalCouponEvent(value []byte) (*eventv1.CouponEvent, error) {
	ev := &eventv1.CouponEvent{}
	if err := proto.Unmarshal(value, ev); err != nil {
		return nil, fmt.Errorf("eventx: unmarshal coupon event: %w", err)
	}
	return ev, nil
}

// TopicCouponClaims 是闸门放行之后等着落库的领券（设计文档 8b（五），ADR-0072）。分区是用户的 slot，由发的一方指定，
// 所以分区数必须等于券的 slot 数。券服务自己发、自己消费。
const TopicCouponClaims = "coupon.claims"

// GroupCouponClaims 是券服务按批落库的消费者组。
const GroupCouponClaims = "coupon.claims"

// MarshalCouponClaim 把一次放行的领券编码成消息的 key（用户号）和 value。
func MarshalCouponClaim(c *eventv1.CouponClaim) (key, value []byte, err error) {
	if c.GetUserId() <= 0 || c.GetUserCouponId() <= 0 || c.GetBatchId() <= 0 {
		return nil, nil, errors.New("eventx: coupon claim without user_id, user_coupon_id or batch_id")
	}
	value, err = proto.Marshal(c)
	if err != nil {
		return nil, nil, fmt.Errorf("eventx: marshal coupon claim: %w", err)
	}
	return UserKey(c.GetUserId()), value, nil
}

// UnmarshalCouponClaim 解码 coupon.claims 的消息。
func UnmarshalCouponClaim(value []byte) (*eventv1.CouponClaim, error) {
	c := &eventv1.CouponClaim{}
	if err := proto.Unmarshal(value, c); err != nil {
		return nil, fmt.Errorf("eventx: unmarshal coupon claim: %w", err)
	}
	return c, nil
}

// TopicRiskDecisions 是风控每次决策的留痕（设计文档 9a 第 7 节），key 是用户号。风控自己发、自己消费（落库）。
const TopicRiskDecisions = "risk.decisions"

// GroupRiskDecisions 是风控把留痕按批写进库的消费者组。
const GroupRiskDecisions = "risk.decisions"

// GroupRiskFeatures 是风控把订单、支付的事件写成滑动窗口计数的消费者组（设计文档 9b 第 2 节）。
// 它读 order.events 和 payment.events，不发任何东西。
const GroupRiskFeatures = "risk.features"

// MarshalRiskDecision 把一次决策的留痕编码成消息的 key（用户号）和 value。
func MarshalRiskDecision(rec *riskv1.DecisionRecord) (key, value []byte, err error) {
	if rec.GetDecisionId() <= 0 || rec.GetRequest().GetUserId() <= 0 {
		return nil, nil, errors.New("eventx: risk decision without decision_id or user_id")
	}
	value, err = proto.Marshal(rec)
	if err != nil {
		return nil, nil, fmt.Errorf("eventx: marshal risk decision: %w", err)
	}
	return UserKey(rec.GetRequest().GetUserId()), value, nil
}

// UnmarshalRiskDecision 解码 risk.decisions 的消息。
func UnmarshalRiskDecision(value []byte) (*riskv1.DecisionRecord, error) {
	rec := &riskv1.DecisionRecord{}
	if err := proto.Unmarshal(value, rec); err != nil {
		return nil, fmt.Errorf("eventx: unmarshal risk decision: %w", err)
	}
	return rec, nil
}
