package service

import (
	"context"
	"math"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/idgen"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/sharding"
	"github.com/palemoky/oppenheimer/pkg/testkafka"
)

// order.submit 的分区由订单的 slot 决定（ADR-0044）。对每一种合法的分区数和每一个 slot：
// 分区在范围里，而且“分区 % 库数”就是订单所在的库，也就是一个分区里只有一个库的订单。
// 订单号是真的发号器发的（分片基因来自用户号），不是手拼的。
func TestSubmitPartitionBelongsToOneDB(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ids, err := idgen.New(5)
	if err != nil {
		t.Fatal(err)
	}
	dbs, slots := e.router.DBs(), e.router.Slots()
	for partitions := dbs; partitions <= slots; partitions += dbs {
		svc := e.serviceWith(t, func(_ *Deps, c *Config) { c.SubmitPartitions = int32(partitions) }) //nolint:gosec // 不超过 slot 数
		slotsSeen := map[int]bool{}
		partitionsSeen := map[int32]bool{}
		for uid := int64(1); uid <= int64(4*slots); uid++ {
			orderID, err := ids.Next(uid)
			if err != nil {
				t.Fatal(err)
			}
			p, ok := svc.submitPartition(orderID)
			if !ok || p < 0 || int(p) >= partitions {
				t.Fatalf("%d partitions: order %d got partition %d (ok=%v)", partitions, orderID, p, ok)
			}
			if db := e.store.DBOfOrder(orderID); int(p)%dbs != db {
				t.Fatalf("%d partitions: order %d lives in db %d, partition %d belongs to db %d", partitions, orderID, db, p, int(p)%dbs)
			}
			if q := svc.landingQueue(orderID); q != strconv.Itoa(int(p)) {
				t.Fatalf("%d partitions: order %d is queued in %q but published to partition %d", partitions, orderID, q, p)
			}
			slotsSeen[e.router.ForOrder(orderID)] = true
			partitionsSeen[p] = true
		}
		if len(slotsSeen) != slots {
			t.Fatalf("the test covered %d of %d slots", len(slotsSeen), slots)
		}
		// 分区数能整除 slot 数时每个分区都用得上；不能整除时（8 个 slot、6 个分区）有的分区会多担一些，不在这里核对。
		if slots%partitions == 0 && len(partitionsSeen) != partitions {
			t.Fatalf("%d partitions: only %d are used", partitions, len(partitionsSeen))
		}
	}

	// 没有配置分区数：不指定分区，背压不分队列。
	if p, ok := e.svc.submitPartition(1); ok || p != 0 {
		t.Fatalf("submitPartition without SubmitPartitions = %d, %v; want 0, false", p, ok)
	}
	if q := e.svc.landingQueue(1); q != "" {
		t.Fatalf("landingQueue without SubmitPartitions = %q, want empty", q)
	}
}

// 分区数不是库数的整数倍，或者比 slot 还多：一个分区里会混进两个库的订单（或者有分区永远用不上），
// 隔离悄悄没了，所以构造时就拒绝，order 起不来。
func TestSubmitPartitionsMustFitShardLayout(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	dbs, slots := e.router.DBs(), e.router.Slots()
	if dbs < 2 {
		t.Fatalf("the test env has %d dbs, need at least 2", dbs)
	}
	for _, bad := range []int{1, dbs + 1, slots + dbs, 2 * slots} {
		d := Deps{Store: e.store, Gate: e.gate, Sender: e.sender, Inventory: e.inv, IDs: e.svc.ids, Logger: e.svc.logger, Marks: e.marks}
		if _, err := New(d, Config{SubmitPartitions: int32(bad)}); err == nil { //nolint:gosec // 小的常数
			t.Errorf("New accepted %d submit partitions with %d dbs and %d slots", bad, dbs, slots)
		}
	}
	if _, err := sharding.New(sharding.OrderLayout(dbs)); err != nil {
		t.Fatal(err)
	}
}

// 整条路对着真的 Kafka、MySQL、Redis 走一遍（ADR-0044 的验证）：两个订单库，1 号库不可用。
//
//   - 1 号库的订单先受理一批（那时落库的熔断器还没打开），它们的消息在消费者里原地重试、落不了库；
//   - 这期间持续受理 0 号库的订单：全部落库。按 key 的哈希分区时做不到：1 号库的消息散在每个分区里，
//     这里每个分区只有 2 条 lane，40 条卡住的消息足够把 4 个分区的 lane 全占住；
//   - 1 号库恢复后，卡住的订单全部落库，一张不丢；每张订单的消息只在属于它那个库的分区里出现过。
func TestSubmitPartitionsIsolateBrokenShard(t *testing.T) {
	t.Parallel()
	const (
		partitions = 4
		lanes      = 2
		stuck      = 40
		healthy    = 120
		submitters = 4
		landWait   = 30 * time.Second
	)
	e := newConcurrentEnv(t)
	brokers := testkafka.New(t)
	submitTopic := testkafka.Topic(t, brokers, partitions)
	testkafka.TopicNamed(t, brokers, submitTopic+".dlq", 1)
	closeTopic := testkafka.Topic(t, brokers, 1)

	setup, cancel := context.WithTimeout(t.Context(), landWait)
	defer cancel()
	kcfg := kafkax.Config{Brokers: brokers, ClientID: "order-test"}
	producer, err := kafkax.NewProducer(setup, kcfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	svc := e.serviceWith(t, func(d *Deps, c *Config) {
		d.Sender = producer
		c.SubmitTopic, c.CloseDelayTopic = submitTopic, closeTopic
		c.SubmitPartitions = partitions
	})

	// 两个库各取一批用户，覆盖各自的全部 slot。
	var users [2][]int64
	for uid := int64(1); uid <= int64(4*e.router.Slots()); uid++ {
		db := e.router.DB(e.router.ForUser(uid))
		users[db] = append(users[db], uid)
	}
	type placed struct{ orderID, userID int64 }
	submit := func(db, i int) placed {
		uid := users[db][i%len(users[db])]
		resp, err := svc.SubmitOrder(t.Context(), submitReq(uid, "k"+strconv.Itoa(i), items(skuA, 1)))
		if err != nil {
			t.Errorf("submit order %d for user %d on db %d: %v", i, uid, db, err)
			return placed{}
		}
		return placed{resp.GetOrder().GetOrderId(), uid}
	}

	// 1 号库的订单在它还好、消费者还没起来的时候受理：消息全在 Kafka 里等着。
	stuckOrders := make([]placed, stuck)
	for i := range stuck {
		stuckOrders[i] = submit(1, i)
	}
	if t.Failed() {
		t.FailNow()
	}

	// 1 号库挂住：连接池只剩一个连接而且被占着，落库拿不到连接，等到 handler 的时限。
	e.dbs[1].SetMaxOpenConns(1)
	held, err := e.dbs[1].Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()

	var seen sync.Map // 订单号（消息的 key）-> 第一次见到它时所在的分区
	land := svc.SubmitHandler(300 * time.Millisecond)
	consumer, err := kafkax.NewConsumer(setup, kafkax.ConsumerConfig{
		Config:      kcfg,
		Group:       "g-" + submitTopic,
		Topics:      []string{submitTopic},
		Logger:      e.svc.logger,
		Concurrency: lanes,
		MaxAttempts: math.MaxInt,
		RetryMax:    300 * time.Millisecond,
	}, func(ctx context.Context, m kafkax.Message) error {
		if p, loaded := seen.LoadOrStore(string(m.Key), m.Partition); loaded && p != m.Partition {
			t.Errorf("order %s was delivered from partitions %d and %d", m.Key, p, m.Partition)
		}
		return land(ctx, m)
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- consumer.Start(context.WithoutCancel(t.Context())) }()
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		ctx, cancel := context.WithTimeout(context.Background(), landWait)
		defer cancel()
		if err := consumer.Stop(ctx); err != nil {
			t.Errorf("stop consumer: %v", err)
		}
		if err := <-done; err != nil {
			t.Errorf("consumer: %v", err)
		}
	}
	defer stop()

	// 等所有订单都到 PENDING_PAYMENT。时钟是假的：落库健康的熔断器冷却靠它，每一轮往前拨一点。
	waitPending := func(orders []placed, what string) {
		t.Helper()
		deadline := time.Now().Add(landWait)
		for {
			pending := 0
			for _, o := range orders {
				got, err := getOrder(t, svc, o.orderID, o.userID)
				if err == nil && got.GetStatus() == orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT {
					pending++
				}
			}
			if pending == len(orders) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %d of %d orders landed after %s", what, pending, len(orders), landWait)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	// 1 号库坏着的时候，0 号库的订单并发受理、全部落库。
	healthyOrders := make([]placed, healthy)
	var wg sync.WaitGroup
	for s := range submitters {
		wg.Go(func() {
			for i := s; i < healthy; i += submitters {
				healthyOrders[i] = submit(0, i)
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	waitPending(healthyOrders, "db 0 while db 1 is down")

	// 这时 1 号库的订单一张都没有落：用占着的那个连接直接数。
	for _, o := range stuckOrders {
		var n int
		//nolint:gosec // 表名只来自 sharding.Table
		if err := held.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+e.table("orders", o.orderID)+" WHERE order_id = ?", o.orderID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatalf("order %d landed on db 1 while it was supposed to be unreachable", o.orderID)
		}
	}

	// 1 号库恢复：卡住的订单全部落库。
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	e.dbs[1].SetMaxOpenConns(testPoolSize)
	waitPending(stuckOrders, "db 1 after it recovered")
	stop()

	// 每张订单的消息都被消费到了，而且只在属于它那个库的分区里。
	usedPartitions := map[int32]bool{}
	for _, o := range slices.Concat(healthyOrders, stuckOrders) {
		p, ok := seen.Load(strconv.FormatInt(o.orderID, 10))
		if !ok {
			t.Fatalf("order %d landed but its message was never seen by the consumer", o.orderID)
		}
		partition := p.(int32)
		if db := e.store.DBOfOrder(o.orderID); int(partition)%e.router.DBs() != db {
			t.Fatalf("order %d lives in db %d but was consumed from partition %d", o.orderID, db, partition)
		}
		usedPartitions[partition] = true
	}
	if len(usedPartitions) != partitions {
		t.Fatalf("orders used %d of %d partitions; the test did not cover every partition", len(usedPartitions), partitions)
	}
	if got := e.inv.appliedCount("Reserve"); got != stuck+healthy {
		t.Fatalf("inventory applied %d reservations, want %d (one per order)", got, stuck+healthy)
	}
}
