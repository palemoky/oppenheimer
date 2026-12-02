package kafkax

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"
)

// Record 是要发送的一条消息。
type Record struct {
	Topic string
	// Key 决定分区：相同 key 的记录总是进同一个分区（murmur2 哈希，与 Java 客户端一致），
	// 从而保持顺序。Key 为 nil 时由客户端挑选分区，不保证与其他记录的相对顺序。
	Key     []byte
	Value   []byte
	Headers map[string]string
	// PinPartition 为 true 时消息发到 Partition 这个分区，不看 Key（ADR-0044：order.submit 按订单所在的库分区）。
	// 消费者仍然按 Key 分 lane、保序。Partition 不在 topic 的分区范围里时退回按 Key 的哈希：
	// 调用方只能把“指定分区”用在隔离、估计这类事上，正确性不能依赖消息一定在那个分区。
	PinPartition bool
	Partition    int32
}

// Sender 是 Producer 的发送能力，方便别的包在测试里替换成假实现。
type Sender interface {
	Send(ctx context.Context, recs ...Record) ([]error, error)
}

// Producer 是同步确认的生产者。并发安全。
type Producer struct {
	client *kgo.Client
	// owned 表示 client 由本 Producer 创建、需要由它关闭。
	// 消费者发死信时复用自己的 client，不能被 Producer 关掉。
	owned bool
}

var _ Sender = (*Producer)(nil)

// NewProducer 基于 Config 创建。acks=all，开启幂等生产者。调用方负责 Close。
//
// 为什么是这两个选项：
//   - acks=all：leader 等所有 ISR 副本写入后才回复成功。只等 leader（acks=1）时，
//     leader 回复后、副本同步前宕机，已确认的消息会丢。
//   - 幂等生产者：网络超时后客户端重发同一批消息，broker 按 producer id 和序号去重，
//     既不会产生重复，也不会因为重发而打乱同一分区内的顺序（最多 5 个在途请求时仍保序）。
//     franz-go 默认开启幂等，这里不调用 DisableIdempotentWrite 即可；它要求 acks=all。
func NewProducer(ctx context.Context, cfg Config) (*Producer, error) {
	client, err := NewClient(ctx, cfg, producerOpts()...)
	if err != nil {
		return nil, err
	}
	return &Producer{client: client, owned: true}, nil
}

// producerOpts 是生产者固定使用的选项，消费者的 client 也会带上（用于发死信）。
// producerMetadataMinAge 是两次元数据查询之间最短隔多久（franz-go 默认 5 秒）。
//
// 分区的 leader 换了之后，生产请求收到“不是 leader”，客户端要刷新元数据才知道新的 leader 是谁，
// 而这次刷新要等到离上一次查询满这个间隔。等的时候发往那个分区的记录都压在缓冲里。默认的 5 秒比下单
// 同步路径上给 order 的 3 秒时限还长：2026-12-02 一次首选 leader 选举时，发布卡了 2.4 到 3.6 秒，
// 超过 3 秒的请求被调用方放弃，同一个分区里排在它们后面的记录跟着一起失败（阶段 4 的 K6b，22 个下单 503）。
// 500 毫秒让一次 leader 变更的代价远小于一跳的时限；代价是 broker 出事时每个客户端最多每秒查两次元数据。
const producerMetadataMinAge = 500 * time.Millisecond

func producerOpts() []kgo.Opt {
	return []kgo.Opt{
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.MetadataMinAge(producerMetadataMinAge),
		kgo.RecordPartitioner(pinPartitioner{inner: kgo.StickyKeyPartitioner(nil)}),
	}
}

// Send 同步发送并等待 broker 确认。
//
// 返回的切片与 recs 一一对应：errs[i] == nil 表示 recs[i] 已持久化。
// 全部成功时第二个返回值为 nil；任何一条失败时第二个返回值是汇总错误（errors.Join）。
// 相同 key 的记录进同一分区，且分区内顺序与 recs 中的顺序一致。
//
// 注意：失败不代表消息一定没写入（例如 ctx 在 broker 写入后、回复前到期），
// 调用方重发时可能产生重复，下游要按至少一次投递来设计。
func (p *Producer) Send(ctx context.Context, recs ...Record) ([]error, error) {
	if len(recs) == 0 {
		return nil, nil
	}
	// 每条消息一个 PRODUCER span，链路上下文写进 header，消费者从那里接上（见 telemetry.go）。
	start := time.Now()
	krs := make([]*kgo.Record, len(recs))
	spans := make([]trace.Span, len(recs))
	for i, r := range recs {
		headers, span := startSend(ctx, r)
		spans[i] = span
		krs[i] = &kgo.Record{Topic: r.Topic, Key: r.Key, Value: r.Value, Headers: toKgoHeaders(headers)}
		if r.PinPartition {
			pin(ctx, krs[i], r.Partition)
		}
	}
	errs, err := p.sendRaw(ctx, krs)
	for i, span := range spans {
		endSend(ctx, span, recs[i].Topic, start, errs[i])
	}
	return errs, err
}

// sendRaw 发送已经构造好的 kgo 记录，结果按输入顺序返回。
func (p *Producer) sendRaw(ctx context.Context, krs []*kgo.Record) ([]error, error) {
	// ProduceSync 按完成顺序而不是输入顺序返回结果，用记录指针找回下标。
	index := make(map[*kgo.Record]int, len(krs))
	for i, r := range krs {
		index[r] = i
	}
	errs := make([]error, len(krs))
	var failed []error
	for _, res := range p.client.ProduceSync(ctx, krs...) {
		if res.Err == nil {
			continue
		}
		i := index[res.Record]
		errs[i] = fmt.Errorf("kafkax: produce record %d to %s: %w", i, res.Record.Topic, res.Err)
		failed = append(failed, errs[i])
	}
	if len(failed) == 0 {
		return errs, nil
	}
	return errs, errors.Join(failed...)
}

// Close 等缓冲中的记录发送完毕后关闭连接。
func (p *Producer) Close() {
	if p.owned {
		p.client.Close()
	}
}

// toKgoHeaders 把 map 转成 header 列表。按 key 排序，使相同输入得到相同的字节，便于排查。
func toKgoHeaders(h map[string]string) []kgo.RecordHeader {
	if len(h) == 0 {
		return nil
	}
	out := make([]kgo.RecordHeader, 0, len(h))
	for _, k := range slices.Sorted(maps.Keys(h)) {
		out = append(out, kgo.RecordHeader{Key: k, Value: []byte(h[k])})
	}
	return out
}
