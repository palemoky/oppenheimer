package service

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/api/eventx"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/sharding"
	"github.com/palemoky/oppenheimer/pkg/testkafka"
)

// 支付结果和延迟关单也按订单所在的库分区（ADR-0044 的“2026-11-30”一节）。这个文件里是这两个 topic 的测试，
// order.submit 的在 submit_partition_test.go。

// 延迟关单的消息带着“订单的 slot 对分区数取模”的分区发出去，“分区 % 库数”就是订单所在的库；
// 没有配置分区数时不指定。
func TestCloseDelayRecordIsPinnedToTheOrdersDB(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	dbs, slots := e.router.DBs(), e.router.Slots()
	for partitions := dbs; partitions <= slots; partitions += dbs {
		svc := e.serviceWith(t, func(_ *Deps, c *Config) { c.CloseDelayPartitions = int32(partitions) }) //nolint:gosec // 不超过 slot 数
		before := len(e.sender.records(testCloseTopic))
		slotsSeen := map[int]bool{}
		for uid := int64(1); uid <= int64(2*slots); uid++ {
			key := "p" + strconv.Itoa(partitions) + "-" + strconv.FormatInt(uid, 10)
			if _, err := svc.SubmitOrder(t.Context(), submitReq(uid, key, items(skuA, 1))); err != nil {
				t.Fatal(err)
			}
		}
		recs := e.sender.records(testCloseTopic)[before:]
		if len(recs) != 2*slots {
			t.Fatalf("%d partitions: %d close delay records, want %d", partitions, len(recs), 2*slots)
		}
		for _, r := range recs {
			orderID, ok := eventx.ParseOrderKey(r.Key)
			if !ok {
				t.Fatalf("close delay record with key %q", r.Key)
			}
			if !r.PinPartition || r.Partition < 0 || int(r.Partition) >= partitions {
				t.Fatalf("%d partitions: order %d close delay record pinned=%v partition=%d", partitions, orderID, r.PinPartition, r.Partition)
			}
			if db := e.store.DBOfOrder(orderID); int(r.Partition)%dbs != db {
				t.Fatalf("%d partitions: order %d lives in db %d, its close delay record goes to partition %d", partitions, orderID, db, r.Partition)
			}
			if _, ok := r.Headers[kafkax.DueHeader]; !ok {
				t.Fatalf("order %d close delay record lost its due header", orderID)
			}
			slotsSeen[e.router.ForOrder(orderID)] = true
		}
		if len(slotsSeen) != slots {
			t.Fatalf("the test covered %d of %d slots", len(slotsSeen), slots)
		}
	}

	// 没有配置分区数：不指定。
	before := len(e.sender.records(testCloseTopic))
	e.submit(t, 1, "plain", items(skuA, 1))
	if r := e.sender.records(testCloseTopic)[before]; r.PinPartition || r.Partition != 0 {
		t.Fatalf("close delay record without CloseDelayPartitions is pinned: %+v", r)
	}
}

// 延迟关单的分区数和 order.submit 的一样要对得上分片布局，否则构造时就拒绝。
func TestCloseDelayPartitionsMustFitShardLayout(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	dbs, slots := e.router.DBs(), e.router.Slots()
	for _, bad := range []int{1, dbs + 1, slots + dbs, 2 * slots} {
		d := Deps{Store: e.store, Gate: e.gate, Sender: e.sender, Inventory: e.inv, IDs: e.svc.ids, Logger: e.svc.logger, Marks: e.marks}
		if _, err := New(d, Config{CloseDelayPartitions: int32(bad)}); err == nil { //nolint:gosec // 小的常数
			t.Errorf("New accepted %d close delay partitions with %d dbs and %d slots", bad, dbs, slots)
		}
	}
}

// shardIsolation 是下面两个测试共用的架子：两个订单库各有一批待支付的订单，1 号库挂住，
// 一个真的消费者（每个分区 lanes 条 lane，普通错误无限重试）处理两批订单的消息。
type shardIsolation struct {
	e       *env
	brokers []string
	kcfg    kafkax.Config
	// orders[db] 是这个库上待支付的订单。
	orders [2][]*orderv1.Order
	held   *sql.Conn
	seen   sync.Map // 订单号（消息的 key）-> 第一次见到它时所在的分区
}

const (
	isolationLanes   = 2
	isolationStuck   = 40
	isolationHealthy = 120
	isolationWait    = 30 * time.Second
	// isolationHandlerTimeout 是处理一条消息的时限：坏库上的每次尝试等这么久之后失败。
	isolationHandlerTimeout = 300 * time.Millisecond
)

// newShardIsolation 建好环境和两批待支付的订单（那时两个库都是好的）。订单用 svc 受理：它的延迟关单消息发到哪里由调用方定。
func newShardIsolation(t *testing.T, e *env, svc *Service) *shardIsolation {
	t.Helper()
	s := &shardIsolation{e: e, brokers: testkafka.New(t)}
	s.kcfg = kafkax.Config{Brokers: s.brokers, ClientID: "order-test"}
	var users [2][]int64
	for uid := int64(1); uid <= int64(4*e.router.Slots()); uid++ {
		db := e.router.DB(e.router.ForUser(uid))
		users[db] = append(users[db], uid)
	}
	// 1 号库的订单先受理：受理时发出的消息（延迟关单）在每个分区里都排在 0 号库的前面，和故障时的情形一样，
	// 坏库的消息先到队首，好库的排在它们后面。反过来的话好库的消息先处理完，测试分不出两种分区方式。
	for _, db := range []int{1, 0} {
		n := isolationHealthy
		if db == 1 {
			n = isolationStuck
		}
		for i := range n {
			uid := users[db][i%len(users[db])]
			resp, err := svc.SubmitOrder(t.Context(), submitReq(uid, "k"+strconv.Itoa(db)+"-"+strconv.Itoa(i), items(skuA, 1)))
			if err != nil {
				t.Fatalf("submit order %d on db %d: %v", i, db, err)
			}
			id := resp.GetOrder().GetOrderId()
			e.mustLand(t, id)
			stored := e.load(t, id)
			wantStatus(t, stored, orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
			s.orders[db] = append(s.orders[db], toProto(stored))
		}
	}
	return s
}

// breakDB1 让 1 号库挂住：连接池只剩一个连接而且被占着，handler 拿不到连接，等到自己的时限。
func (s *shardIsolation) breakDB1(t *testing.T) {
	t.Helper()
	s.e.dbs[1].SetMaxOpenConns(1)
	held, err := s.e.dbs[1].Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	s.held = held
	t.Cleanup(func() { _ = held.Close() })
}

func (s *shardIsolation) healDB1(t *testing.T) {
	t.Helper()
	if err := s.held.Close(); err != nil {
		t.Fatal(err)
	}
	s.e.dbs[1].SetMaxOpenConns(testPoolSize)
}

// statusOnBrokenDB 用占着的那个连接直接读 1 号库上一张订单的状态。
func (s *shardIsolation) statusOnBrokenDB(t *testing.T, orderID int64) orderv1.OrderStatus {
	t.Helper()
	var status int32
	//nolint:gosec // 表名只来自 sharding.Table
	if err := s.held.QueryRowContext(t.Context(), "SELECT status FROM "+s.e.table("orders", orderID)+" WHERE order_id = ?", orderID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	return orderv1.OrderStatus(status)
}

// record 记下每条消息是从哪个分区来的，同一个 key 出现在两个分区就报错。
func (s *shardIsolation) record(t *testing.T, next kafkax.Handler) kafkax.Handler {
	return func(ctx context.Context, m kafkax.Message) error {
		if p, loaded := s.seen.LoadOrStore(string(m.Key), m.Partition); loaded && p != m.Partition {
			t.Errorf("order %s was delivered from partitions %d and %d", m.Key, p, m.Partition)
		}
		return next(ctx, m)
	}
}

// run 启动消费者，返回停止它的函数（可以重复调用）。
func (s *shardIsolation) run(t *testing.T, consumer *kafkax.Consumer) (stop func()) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- consumer.Start(context.WithoutCancel(t.Context())) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			ctx, cancel := context.WithTimeout(context.Background(), isolationWait)
			defer cancel()
			if err := consumer.Stop(ctx); err != nil {
				t.Errorf("stop consumer: %v", err)
			}
			if err := <-done; err != nil {
				t.Errorf("consumer: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

// waitStatus 等 db 号库（必须是好的）上的订单全部到 want。
func (s *shardIsolation) waitStatus(t *testing.T, db int, want orderv1.OrderStatus, what string) {
	t.Helper()
	deadline := time.Now().Add(isolationWait)
	for {
		reached := 0
		for _, o := range s.orders[db] {
			got, err := s.e.store.GetOrder(t.Context(), o.GetOrderId())
			if err == nil && got.Status == want {
				reached++
			}
		}
		if reached == len(s.orders[db]) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %d of %d orders reached %s after %s", what, reached, len(s.orders[db]), want, isolationWait)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// wantUntouchedOnBrokenDB 核对 1 号库的订单一张都没有离开待支付。
func (s *shardIsolation) wantUntouchedOnBrokenDB(t *testing.T) {
	t.Helper()
	for _, o := range s.orders[1] {
		if got := s.statusOnBrokenDB(t, o.GetOrderId()); got != orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT {
			t.Fatalf("order %d on db 1 is %s while db 1 was supposed to be unreachable", o.GetOrderId(), got)
		}
	}
}

// wantPartitionsFollowDBs 核对每张订单的消息都被消费到了、只在属于它那个库的分区里，而且 partitions 个分区都用上了。
func (s *shardIsolation) wantPartitionsFollowDBs(t *testing.T, partitions int) {
	t.Helper()
	used := map[int32]bool{}
	for _, o := range slices.Concat(s.orders[0], s.orders[1]) {
		p, ok := s.seen.Load(strconv.FormatInt(o.GetOrderId(), 10))
		if !ok {
			t.Fatalf("order %d was handled but its message was never seen by the consumer", o.GetOrderId())
		}
		partition := p.(int32)
		if db := s.e.store.DBOfOrder(o.GetOrderId()); int(partition)%s.e.router.DBs() != db {
			t.Fatalf("order %d lives in db %d but was consumed from partition %d", o.GetOrderId(), db, partition)
		}
		used[partition] = true
	}
	if len(used) != partitions {
		t.Fatalf("orders used %d of %d partitions; the test did not cover every partition", len(used), partitions)
	}
}

// 支付结果对着真的 Kafka、MySQL、Redis 走一遍：两个订单库，1 号库不可用。
//
//   - 两个库的订单都付了款，支付结果按 payment 的中继那样发：分区是 sharding.OrderPartition（payment 那一侧
//     “中继真的这样指定分区”由 pkg/outbox 和 services/payment 的测试钉住）；
//   - 1 号库的支付结果在消费者里原地重试（普通错误不设上限：钱已经收了）；
//   - 这期间 0 号库的订单全部变成已支付。按 key 的哈希分区时做不到：1 号库的 40 条消息散在 4 个分区里，
//     每个分区只有 2 条 lane，全被占住；
//   - 1 号库恢复后它的订单全部变成已支付，每笔支付只记一次。
func TestPaymentEventsPartitionsIsolateBrokenShard(t *testing.T) {
	t.Parallel()
	const partitions = 4
	e := newConcurrentEnv(t)
	s := newShardIsolation(t, e, e.svc)
	topic := testkafka.Topic(t, s.brokers, partitions)
	testkafka.TopicNamed(t, s.brokers, topic+".dlq", 1)

	setup, cancel := context.WithTimeout(t.Context(), isolationWait)
	defer cancel()
	producer, err := kafkax.NewProducer(setup, s.kcfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)

	// 1 号库的支付结果排在前面，和故障时的情形一样：坏库的消息先到，好库的排在它们后面。
	var recs []kafkax.Record
	paymentID := int64(1000)
	for _, db := range []int{1, 0} {
		for _, o := range s.orders[db] {
			paymentID++
			key, value, err := eventx.MarshalPaymentEvent(paymentEvent(o.GetOrderId(), paymentID, o.GetTotal().GetAmount(), true))
			if err != nil {
				t.Fatal(err)
			}
			recs = append(recs, kafkax.Record{
				Topic: topic, Key: key, Value: value,
				PinPartition: true, Partition: sharding.OrderPartition(o.GetOrderId(), partitions),
			})
		}
	}
	s.breakDB1(t)
	if _, err := producer.Send(setup, recs...); err != nil {
		t.Fatal(err)
	}

	consumer, err := kafkax.NewConsumer(setup, kafkax.ConsumerConfig{
		Config:      s.kcfg,
		Group:       "g-" + topic,
		Topics:      []string{topic},
		Logger:      e.svc.logger,
		Concurrency: isolationLanes,
		MaxAttempts: math.MaxInt,
		RetryMax:    isolationHandlerTimeout,
	}, s.record(t, e.svc.PaymentEventsHandler(isolationHandlerTimeout)))
	if err != nil {
		t.Fatal(err)
	}
	stop := s.run(t, consumer)

	s.waitStatus(t, 0, orderv1.OrderStatus_ORDER_STATUS_PAID, "db 0 while db 1 is down")
	s.wantUntouchedOnBrokenDB(t)

	s.healDB1(t)
	s.waitStatus(t, 1, orderv1.OrderStatus_ORDER_STATUS_PAID, "db 1 after it recovered")
	stop()

	s.wantPartitionsFollowDBs(t, partitions)
	if got, want := e.count(t, "payment_results", ""), isolationStuck+isolationHealthy; got != want {
		t.Fatalf("%d payment results recorded, want %d (one per order)", got, want)
	}
}

// closeOnly 把延迟关单的消息发到真的 Kafka，其余的（order.submit）只记在假的发送方里，由测试自己落库。
type closeOnly struct {
	fake       *fakeSender
	real       kafkax.Sender
	closeTopic string
}

func (c closeOnly) Send(ctx context.Context, recs ...kafkax.Record) ([]error, error) {
	errs := make([]error, len(recs))
	for i, r := range recs {
		var one []error
		var err error
		if r.Topic == c.closeTopic {
			one, err = c.real.Send(ctx, r)
		} else {
			one, err = c.fake.Send(ctx, r)
		}
		switch {
		case len(one) == 1:
			errs[i] = one[0]
		case err != nil:
			errs[i] = err
		}
	}
	return errs, errors.Join(errs...)
}

// dueClock 给延迟消费者用：到期按测试的假时钟判断，没到期时每 10 毫秒再看一次。
type dueClock struct{ clock *fakeClock }

func (c dueClock) Now() time.Time                     { return c.clock.Now() }
func (dueClock) After(time.Duration) <-chan time.Time { return time.After(10 * time.Millisecond) }

// 延迟关单对着真的 Kafka、MySQL、Redis 走一遍：两个订单库，1 号库不可用，所有订单都过了支付时限。
//
//   - 关单消息是 order 受理时自己发的（真的生产者、真的分区），这里核对的就是线上那条发送的路；
//   - 1 号库的关单消息在消费者里重试；这期间 0 号库的订单全部按时关掉；
//   - 1 号库恢复后它的订单也全部关掉，每张只写一条 closed 事件。
//
// 和线上不同的一处：线上关单消息重试 10 次就进死信（cmd/order 的 closeDelayMaxAttempts），之后由 sweeper 关；
// 这里不设上限，让“坏库的消息占着 lane”一直成立，按 key 的哈希分区时 0 号库的订单就一张都关不掉，
// 而不是“晚一些才关”，测试才分得出两种分区方式。
func TestCloseDelayPartitionsIsolateBrokenShard(t *testing.T) {
	t.Parallel()
	const partitions = eventx.CloseDelayPartitions
	e := newConcurrentEnv(t)
	brokers := testkafka.New(t)
	topic := testkafka.Topic(t, brokers, partitions)
	testkafka.TopicNamed(t, brokers, topic+".dlq", 1)

	setup, cancel := context.WithTimeout(t.Context(), isolationWait)
	defer cancel()
	kcfg := kafkax.Config{Brokers: brokers, ClientID: "order-test"}
	producer, err := kafkax.NewProducer(setup, kcfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	svc := e.serviceWith(t, func(d *Deps, c *Config) {
		d.Sender = closeOnly{fake: e.sender, real: producer, closeTopic: topic}
		c.CloseDelayTopic = topic
		c.CloseDelayPartitions = partitions
	})
	s := newShardIsolation(t, e, svc)

	// 所有订单都过了支付时限，然后 1 号库挂住。
	e.clock.Advance(DefaultPaymentTimeout + time.Second)
	s.breakDB1(t)

	consumer, err := kafkax.NewDelayConsumer(setup, kafkax.DelayConsumerConfig{
		Config:      kcfg,
		Group:       "g-" + topic,
		Topics:      []string{topic},
		Logger:      e.svc.logger,
		Concurrency: isolationLanes,
		MaxAttempts: math.MaxInt,
		RetryMax:    isolationHandlerTimeout,
		Clock:       dueClock{e.clock},
	}, s.record(t, svc.CloseDueHandler(isolationHandlerTimeout)))
	if err != nil {
		t.Fatal(err)
	}
	stop := s.run(t, consumer)

	s.waitStatus(t, 0, orderv1.OrderStatus_ORDER_STATUS_CLOSED, "db 0 while db 1 is down")
	s.wantUntouchedOnBrokenDB(t)

	s.healDB1(t)
	s.waitStatus(t, 1, orderv1.OrderStatus_ORDER_STATUS_CLOSED, "db 1 after it recovered")
	stop()

	s.wantPartitionsFollowDBs(t, partitions)
	for _, o := range slices.Concat(s.orders[0], s.orders[1]) {
		e.wantEvents(t, o.GetOrderId(), "closed")
	}
}
