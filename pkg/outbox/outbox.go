// Package outbox 实现本地消息表：把“要发布的事件”和业务变更写在同一个数据库事务里，
// 再由中继（Relay）把它们发到 Kafka。
//
// 它解决的问题是：服务既要改自己的库，又要通知别人，而这两件事不在一个事务里。
// 先提交再发消息，中间崩溃会丢消息；先发消息再提交，事务回滚就通知了一件没发生的事。
// 把消息本身作为一行数据和业务变更一起提交，“状态变了”和“消息一定会发出去”就由本地事务保证了。
//
// 投递语义是至少一次：发送成功但还没来得及标记就崩溃，重启后会再发一遍。消费者必须幂等。
//
// 设计与取舍见 docs/adr/0008-outbox-and-events.md 和 docs/design/1b-high-concurrency.md。
package outbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/pkg/worker"
)

// Schema 是 outbox 表的建表语句（表名固定为 outbox）。各服务的迁移跑完之后，表结构要和它一致
// （已有的表是分几个迁移文件改成这样的，各服务有测试拿实际的表结构和它比）。
//
// 索引 (published_at, id)：中继按 “published_at IS NULL ORDER BY id” 取待发送的行，
// 清理任务按 “published_at < ? ORDER BY id” 删旧行，两者都走这个索引。
//
// trace_context 是写这一行时的链路上下文（W3C traceparent，55 个字符），NULL 表示当时没有链路。
// 中继是后台循环，它发消息时的 ctx 和写这一行的请求没有关系，上下文只能跟着数据走（ADR-0023）。
const Schema = `CREATE TABLE outbox (
    id            BIGINT          NOT NULL AUTO_INCREMENT,
    topic         VARCHAR(128)    NOT NULL,
    msg_key       VARBINARY(128)  NOT NULL,
    payload       MEDIUMBLOB      NOT NULL,
    created_at    DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    published_at  DATETIME(6)     NULL,
    trace_context VARCHAR(64)     NULL,
    PRIMARY KEY (id),
    KEY idx_outbox_pending (published_at, id)
) ENGINE = InnoDB`

// 中继的指标（设计文档 1d 的 8.8）。发送本身的链路和耗时由 kafkax 的生产者记，这里只记“消息在表里等了多久”：
// 中继停住（锁被别的实例占着不放、Kafka 不可用、某一批一直发不出去）时，这个数会先于积压的行数报出来。
var (
	meter = otelx.Meter("github.com/palemoky/oppenheimer/pkg/outbox")

	// 名字以 .delay 结尾：otelx 给它用到 30 分钟的桶（WaitBuckets），中继停住几分钟也落在桶里。
	relayDelay = otelx.Histogram(meter, "outbox.relay.delay", "Time a message waited in the outbox table, from insert to broker acknowledgement")
)

// topicAttrKey 和 kafkax 的消费者、生产者指标用同一个键，告警里能按 topic 把两段等待接起来。
const topicAttrKey = "messaging.destination.name"

// EventIDHeader 是消息里携带事件唯一标识的 header，值为 "<中继名>:<outbox 行 id>"。
// 同一个事件被重发时这个值不变，消费者可以用它去重或排查问题。
const EventIDHeader = "event-id"

// Message 是一条待发布的消息。
type Message struct {
	Topic string
	// Key 决定消息进哪个分区。同一个 Key 的消息保持顺序，一般用业务主键（如订单号）。
	Key []byte
	// Payload 是消息体，由调用方序列化。
	Payload []byte
}

// Add 在调用方的事务里写入消息。
//
// 参数类型是 *sql.Tx 而不是 *sql.DB：从类型上保证它只能在事务里调用。
// 在事务外写 outbox 就失去了和业务变更的原子性，这个包也就没有意义了。
//
// ctx 里有 span 时，它的链路上下文和消息一起写进表里，中继发布时带在消息的 header 上，
// 消费者的 span 就接在调用 Add 的这个 span 下面。没被采样的也写：采样的决定就在这个值里，
// 不写的话下游会各自重新决定，采样率低时多出一批只有后半段的链路。
func Add(ctx context.Context, tx *sql.Tx, msgs ...Message) error {
	// 没有链路时存 NULL，不存空串。
	var traceContext sql.NullString
	if tp := otelx.Traceparent(ctx); tp != "" {
		traceContext = sql.NullString{String: tp, Valid: true}
	}
	for _, m := range msgs {
		if m.Topic == "" {
			return errors.New("outbox: empty topic")
		}
		// 驱动把 nil 的 []byte 写成 NULL，而这两列是 NOT NULL。没有 key（由客户端挑分区）
		// 和空消息体都是合法的消息，所以统一存成空串；fetch 再把空 key 还原成 nil。
		key, payload := m.Key, m.Payload
		if key == nil {
			key = []byte{}
		}
		if payload == nil {
			payload = []byte{}
		}
		if _, err := tx.ExecContext(ctx,
			"INSERT INTO outbox (topic, msg_key, payload, trace_context) VALUES (?, ?, ?, ?)",
			m.Topic, key, payload, traceContext,
		); err != nil {
			return fmt.Errorf("outbox: insert: %w", err)
		}
	}
	return nil
}

// Pending 返回尚未发布的消息数，用于测试和监控（积压）。
func Pending(ctx context.Context, db *sql.DB) (int, error) {
	var n int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox WHERE published_at IS NULL").Scan(&n); err != nil {
		return 0, fmt.Errorf("outbox: count pending: %w", err)
	}
	return n, nil
}

// RelayConfig 是中继的配置。零值字段取默认值。
type RelayConfig struct {
	// Name 是中继的名字，一般用服务名。它出现在组件名和 event-id 里，必填。
	Name string
	DB   *sql.DB
	// Sender 是消息的去向，生产环境是 *kafkax.Producer。
	Sender kafkax.Sender
	Logger *slog.Logger

	// Interval 是兜底的轮询间隔，默认 100 毫秒。
	// 正常情况下事务提交后会调用 Kick 立即触发，轮询只负责捡起“提交后、Kick 前进程崩溃”留下的消息。
	Interval time.Duration
	// BatchSize 是每次从表里取出并发送的最大行数，默认 200。
	BatchSize int
	// Retention 是已发布消息的保留时长，默认 1 小时。保留一段时间便于排查问题。
	Retention time.Duration
	// CleanupInterval 是清理已发布消息的间隔，默认 1 分钟。
	CleanupInterval time.Duration
	// Guard 可选。传入分布式锁可以让多个实例里只有一个在发送。
	// 这只是为了避免重复劳动：多个中继同时运行也是正确的，只会多发几次。
	Guard worker.Guard
	// Partition 可选：给一条消息指定分区（kafkax.Record.PinPartition）。ok 为 false 的照旧按 key 的哈希分区。
	//
	// 分区在发送时由 topic 和 key 现算，不存进 outbox 表：它必须是这两者的纯函数，同一个 key 每次算出同一个分区，
	// 否则同一个 key 的消息会散到几个分区、失去先后。用途是让消息按消费方的故障域排队
	// （payment 的支付结果按订单所在的库分区，ADR-0044）。它在中继的循环里被调用，不能阻塞。
	Partition func(topic string, key []byte) (partition int32, ok bool)
	// Now 是可注入的时钟，默认 time.Now。
	Now func() time.Time
}

// Relay 把 outbox 表里未发布的消息发出去。它实现 app.Component。
type Relay struct {
	cfg  RelayConfig
	loop *worker.Loop

	// lastCleanup 只在循环的 goroutine 里读写（worker.Loop 保证同一时刻只有一轮在运行）。
	lastCleanup time.Time
}

// NewRelay 校验配置并创建中继。
func NewRelay(cfg RelayConfig) (*Relay, error) {
	switch {
	case cfg.Name == "":
		return nil, errors.New("outbox: relay name is required")
	case cfg.DB == nil:
		return nil, errors.New("outbox: relay db is required")
	case cfg.Sender == nil:
		return nil, errors.New("outbox: relay sender is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 100 * time.Millisecond
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 200
	}
	if cfg.Retention <= 0 {
		cfg.Retention = time.Hour
	}
	if cfg.CleanupInterval <= 0 {
		cfg.CleanupInterval = time.Minute
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}

	r := &Relay{cfg: cfg}
	loop, err := worker.New(worker.Config{
		Name:     cfg.Name + "-outbox-relay",
		Interval: cfg.Interval,
		Logger:   cfg.Logger,
		Guard:    cfg.Guard,
		// 启动后立即跑一轮：上次停机时可能留有未发送的消息。
		RunOnStart: true,
	}, r.round)
	if err != nil {
		return nil, fmt.Errorf("outbox: %w", err)
	}
	r.loop = loop
	return r, nil
}

// Name 实现 app.Component。
func (r *Relay) Name() string { return r.loop.Name() }

// Start 实现 app.Component。
func (r *Relay) Start(ctx context.Context) error { return r.loop.Start(ctx) }

// Stop 实现 app.Component。它等正在进行的一轮发送结束。
func (r *Relay) Stop(ctx context.Context) error { return r.loop.Stop(ctx) }

// Kick 让中继立即开始一轮发送。业务代码在事务**提交之后**调用它。
//
// 提交之前调用没有意义：中继在另一个连接上，看不到未提交的行。
// 忘记调用也不会丢消息，只是要等到下一次轮询。
func (r *Relay) Kick() { r.loop.Kick() }

func (r *Relay) round(ctx context.Context) error {
	if _, err := r.Flush(ctx); err != nil {
		return err
	}
	now := r.cfg.Now()
	if now.Sub(r.lastCleanup) >= r.cfg.CleanupInterval {
		r.lastCleanup = now
		if err := r.cleanup(ctx, now.Add(-r.cfg.Retention)); err != nil {
			return err
		}
	}
	return nil
}

type row struct {
	id      int64
	topic   string
	key     []byte
	payload []byte
	// traceContext 是写入时的 traceparent，没有时为空串。
	traceContext string
	// age 是取出的那一刻这一行已经等了多久，由数据库用自己的时钟算（见 fetch）。
	age time.Duration
}

// Flush 把当前所有未发布的消息发送一遍，返回成功发布的条数。
// 有消息发送失败时返回错误，失败的消息留在表里等下一轮。
//
// 中继的每一轮就是调用它；导出是为了让测试和工具能同步地触发一次发送。
func (r *Relay) Flush(ctx context.Context) (published int, err error) {
	// afterID 只是**这一轮之内**的翻页位置，每一轮都从 0 开始。
	//
	// 不能把它当成跨轮的游标（“上次发到哪了”）保存下来。自增 id 是在 INSERT 时分配的，
	// 不是在提交时：事务 A 拿到 id 5，事务 B 拿到 id 6，B 先提交。这时只能看到 6，
	// 如果把游标推进到 6，等 A 提交之后 5 就永远不会被发出去。
	// 所以“哪些还没发”只能以每一行的 published_at 为准，每一轮重新扫描。
	//
	// 这一轮之内用 afterID 翻页，是为了让发送失败的行不会一直占着队首：
	// 如果每次都从头取一批，而队首恰好有一批发不出去的消息，后面的消息就永远轮不到。
	var afterID int64
	var sendErr error
	// 每个 topic 的标签在这一轮里只建一次。topic 是个位数的枚举，一轮一张小表就够了；
	// 不挂在 Relay 上，是因为 Flush 是导出的，测试和工具可能和循环并发调用它。
	topicOpts := map[string]metric.MeasurementOption{}
	for {
		// 在查询之前取单调时钟：数据库的 CURRENT_TIMESTAMP 是语句开始执行的时刻，比它晚一点点，
		// 从这里算起宁可多算一个往返，也不少算。
		fetchedAt := time.Now()
		rows, err := r.fetch(ctx, afterID)
		if err != nil {
			return published, err
		}
		if len(rows) == 0 {
			break
		}
		afterID = rows[len(rows)-1].id

		recs := make([]kafkax.Record, len(rows))
		for i, rw := range rows {
			headers := map[string]string{EventIDHeader: r.cfg.Name + ":" + strconv.FormatInt(rw.id, 10)}
			if rw.traceContext != "" {
				// 生产者看到 ctx 里没有 span 而 header 里有 traceparent 时，把发送的 span 接在它下面
				// （见 kafkax.Producer.Send）。中继延迟了多久，就是写入的 span 和发送的 span 之间的空隙。
				headers[kafkax.TraceparentHeader] = rw.traceContext
			}
			recs[i] = kafkax.Record{Topic: rw.topic, Key: rw.key, Value: rw.payload, Headers: headers}
			if r.cfg.Partition != nil {
				recs[i].Partition, recs[i].PinPartition = r.cfg.Partition(rw.topic, rw.key)
			}
		}
		errs, err := r.cfg.Sender.Send(ctx, recs...)
		if err != nil {
			// 记下错误，但继续标记这一批里成功的，并处理后面的批次。
			sendErr = errors.Join(sendErr, err)
		}
		// 在 mark 之前记：消息已经被 broker 确认，mark 失败（下一轮重发）也不改变它确实等了这么久。
		r.recordDelay(ctx, rows, errs, time.Since(fetchedAt), topicOpts)

		sent := make([]int64, 0, len(rows))
		failed := 0
		for i, rw := range rows {
			// errs 与 recs 一一对应；Sender 违反约定少返回了，就按失败处理，宁可重发。
			if i < len(errs) && errs[i] == nil {
				sent = append(sent, rw.id)
			} else {
				failed++
			}
		}
		if failed > 0 && err == nil {
			// Sender 只在 errs 里报了失败（或少返回了），汇总错误却是 nil。
			// 不能因此向调用方报告成功：有消息留在表里就必须让这一轮以错误结束。
			sendErr = errors.Join(sendErr, fmt.Errorf("%d of %d records not acknowledged", failed, len(rows)))
		}
		// 消息已经发出去了，标记不应该因为调用方的 ctx 取消而被放弃（那样只会平白多一次重发）。
		// 标记失败不影响正确性：下一轮会重发，消费者是幂等的。
		markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		err = r.mark(markCtx, sent)
		cancel()
		if err != nil {
			return published, errors.Join(sendErr, err)
		}
		published += len(sent)

		if len(rows) < r.cfg.BatchSize {
			break
		}
	}
	if sendErr != nil {
		return published, fmt.Errorf("outbox: send: %w", sendErr)
	}
	return published, nil
}

// recordDelay 给 Send 确认成功的行记等待时长：取出时的年龄加上从取出到 Send 返回在进程里过的时间。
// 失败的行不记：它们还在表里，下一轮发出去时会带着更大的年龄再被记一次。
func (r *Relay) recordDelay(ctx context.Context, rows []row, errs []error, inProcess time.Duration, topicOpts map[string]metric.MeasurementOption) {
	for i, rw := range rows {
		if i >= len(errs) || errs[i] != nil {
			continue
		}
		opt, ok := topicOpts[rw.topic]
		if !ok {
			opt = metric.WithAttributes(attribute.String(topicAttrKey, rw.topic))
			topicOpts[rw.topic] = opt
		}
		// 负数截成 0：created_at 是按写入那个会话的时区记下的，绕过 mysqlx（会话时区不是 UTC）写的行、
		// 主从切换后的时钟差或手工改过的数据，都可能让它比数据库此刻还晚。
		relayDelay.Record(ctx, max(rw.age+inProcess, 0).Seconds(), opt)
	}
}

func (r *Relay) fetch(ctx context.Context, afterID int64) ([]row, error) {
	// 按 id 升序：同一个 key 的消息，先写入的先发送。
	// 同一订单的两次状态变更被订单行的行锁串行，后一个事务在前一个提交之后才会插入 outbox，
	// 所以同一个 key 的消息 id 递增，并且前一条一定先于后一条可见。
	//
	// 最后一列是这一行此刻的年龄，用数据库自己的时钟算，给 outbox.relay.delay 用，不为它另外查一次。
	// 不把 created_at 读回来和 time.Now() 相减：DATETIME(6) 没有时区，按会话时区解释，
	// 而会话时区和进程的时钟不一定一致；在同一条语句里和 CURRENT_TIMESTAMP(6) 相减，两边是同一个时钟、同一个时区。
	rs, err := r.cfg.DB.QueryContext(ctx,
		"SELECT id, topic, msg_key, payload, trace_context, TIMESTAMPDIFF(MICROSECOND, created_at, CURRENT_TIMESTAMP(6)) "+
			"FROM outbox WHERE published_at IS NULL AND id > ? ORDER BY id LIMIT ?",
		afterID, r.cfg.BatchSize,
	)
	if err != nil {
		return nil, fmt.Errorf("outbox: fetch: %w", err)
	}
	defer rs.Close() //nolint:errcheck // 只读查询，关闭失败没有可做的事

	var rows []row
	for rs.Next() {
		var rw row
		var traceContext sql.NullString
		var ageMicros int64
		if err := rs.Scan(&rw.id, &rw.topic, &rw.key, &rw.payload, &traceContext, &ageMicros); err != nil {
			return nil, fmt.Errorf("outbox: scan: %w", err)
		}
		rw.traceContext = traceContext.String
		rw.age = time.Duration(ageMicros) * time.Microsecond
		if len(rw.key) == 0 {
			// 空 key 表示“没有 key”（见 Add）。还原成 nil，让生产者自己挑分区，
			// 而不是把所有无 key 的消息按空串哈希到同一个分区。
			rw.key = nil
		}
		rows = append(rows, rw)
	}
	if err := rs.Err(); err != nil {
		return nil, fmt.Errorf("outbox: fetch: %w", err)
	}
	return rows, nil
}

func (r *Relay) mark(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	args := make([]any, 0, len(ids)+1)
	args = append(args, r.cfg.Now().UTC())
	for _, id := range ids {
		args = append(args, id)
	}
	// published_at IS NULL：另一个中继实例可能已经标记过，不覆盖它的时间。
	// 拼进 SQL 的只有占位符，数量由 ids 的长度决定，值全部走参数。
	query := "UPDATE outbox SET published_at = ? WHERE published_at IS NULL AND id IN (?" + //nolint:gosec // 只拼接占位符
		strings.Repeat(",?", len(ids)-1) + ")"
	if _, err := r.cfg.DB.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("outbox: mark published: %w", err)
	}
	return nil
}

// cleanupBatch 是每次清理删除的最大行数。分批删是为了不长时间持有大量行锁。
const cleanupBatch = 1000

func (r *Relay) cleanup(ctx context.Context, before time.Time) error {
	for {
		res, err := r.cfg.DB.ExecContext(ctx,
			"DELETE FROM outbox WHERE published_at IS NOT NULL AND published_at < ? ORDER BY published_at, id LIMIT ?",
			before.UTC(), cleanupBatch,
		)
		if err != nil {
			return fmt.Errorf("outbox: cleanup: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("outbox: cleanup: %w", err)
		}
		if n < cleanupBatch {
			return nil
		}
	}
}
