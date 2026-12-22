package feature

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/palemoky/oppenheimer/api/eventx"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/testredis"
	"github.com/palemoky/oppenheimer/services/risk/internal/engine"
	"github.com/palemoky/oppenheimer/services/risk/internal/window"
)

const (
	orderTopic   = "test.order.events"
	paymentTopic = "test.payment.events"
)

// now 是测试里“处理的时刻”，对齐到整小时，便于推算桶号。
var now = time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)

// 两个事件喂的计数：关单和取消数不同的订单（10 分钟，10 个桶）；支付失败数不同的支付单（1 小时，6 个桶）。
var counterSources = []engine.CounterSource{
	{
		Name: "user.closed_10m", Kind: "distinct", Dim: "user", Member: "order",
		Events: []string{"order.closed", "order.cancelled"}, Window: "10m", Buckets: 10,
	},
	{
		Name: "user.payfail_1h", Kind: "distinct", Dim: "user", Member: "payment",
		Events: []string{"payment.failed"}, Window: "1h", Buckets: 6,
	},
}

type fixedRules struct{ set *engine.Set }

func (r fixedRules) Load() *engine.Set { return r.set }

func compile(t testing.TB, cs []engine.CounterSource) *engine.Set {
	t.Helper()
	set, err := engine.Compile(1, engine.SetSource{Counters: cs})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	return set
}

// fixture 是一个对着真 Redis 的 handler，外加读计数用的 Spec（名字、窗口、桶数和规则集里的一样，键就一样）。
type fixture struct {
	h        *Handler
	counters *window.Counters
	closed   window.Spec
	payfail  window.Spec
}

func newFixture(t testing.TB, rdb redis.UniversalClient, prefix string, rules RuleSets, opsPerTrip int) *fixture {
	t.Helper()
	counters := window.New(rdb, prefix)
	h, err := New(Config{
		Counters: counters, Rules: rules, OrderTopic: orderTopic, PaymentTopic: paymentTopic,
		Now: func() time.Time { return now }, OpsPerTrip: opsPerTrip,
	})
	if err != nil {
		t.Fatal(err)
	}
	closed, err := window.NewSpec("user.closed_10m", window.KindDistinct, 10*time.Minute, 10)
	if err != nil {
		t.Fatal(err)
	}
	payfail, err := window.NewSpec("user.payfail_1h", window.KindDistinct, time.Hour, 6)
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{h: h, counters: counters, closed: closed, payfail: payfail}
}

// read 读用户在 at 那一刻的两个计数。
func (f *fixture) read(t testing.TB, user int64, at time.Time) [2]int64 {
	t.Helper()
	key := strconv.FormatInt(user, 10)
	var out [2]int64
	ops := []window.Op{{Spec: f.closed, Key: key}, {Spec: f.payfail, Key: key}}
	if err := f.counters.Apply(t.Context(), at, ops, out[:]); err != nil {
		t.Fatal(err)
	}
	return out
}

func orderMsg(t testing.TB, ev *eventv1.OrderEvent) kafkax.Message {
	t.Helper()
	key, value, err := eventx.MarshalOrderEvent(ev)
	if err != nil {
		t.Fatal(err)
	}
	return kafkax.Message{Topic: orderTopic, Key: key, Value: value}
}

func paymentMsg(t testing.TB, ev *eventv1.PaymentEvent) kafkax.Message {
	t.Helper()
	key, value, err := eventx.MarshalPaymentEvent(ev)
	if err != nil {
		t.Fatal(err)
	}
	return kafkax.Message{Topic: paymentTopic, Key: key, Value: value}
}

func closed(t testing.TB, user, order int64, at time.Time) kafkax.Message {
	return orderMsg(t, &eventv1.OrderEvent{
		OrderId: order, UserId: user, OccurTime: timestamppb.New(at),
		Body: &eventv1.OrderEvent_Closed{Closed: &eventv1.OrderClosed{}},
	})
}

func cancelled(t testing.TB, user, order int64, at time.Time) kafkax.Message {
	return orderMsg(t, &eventv1.OrderEvent{
		OrderId: order, UserId: user, OccurTime: timestamppb.New(at),
		Body: &eventv1.OrderEvent_Cancelled{Cancelled: &eventv1.OrderCancelled{}},
	})
}

func payment(t testing.TB, user, order, pay int64, ok bool, at time.Time) kafkax.Message {
	return paymentMsg(t, &eventv1.PaymentEvent{
		PaymentId: pay, OrderId: order, UserId: user, OccurTime: timestamppb.New(at),
		Body: &eventv1.PaymentEvent_Completed{Completed: &eventv1.PaymentCompleted{Succeeded: ok}},
	})
}

func TestFeatureAppliesEvents(t *testing.T) {
	rdb, prefix := testredis.New(t)
	f := newFixture(t, rdb, prefix, fixedRules{compile(t, counterSources)}, 0)
	ago := now.Add(-time.Minute)
	msgs := []kafkax.Message{
		closed(t, 1, 101, ago),
		cancelled(t, 1, 102, ago),
		cancelled(t, 2, 201, ago),
		// 已支付：规则集里没有计数用它。
		orderMsg(t, &eventv1.OrderEvent{
			OrderId: 103, UserId: 1, OccurTime: timestamppb.New(ago),
			Body: &eventv1.OrderEvent_Paid{Paid: &eventv1.OrderPaid{PaymentId: 9}},
		}),
		// 不关心的订单事件。
		orderMsg(t, &eventv1.OrderEvent{
			OrderId: 104, UserId: 1, OccurTime: timestamppb.New(ago),
			Body: &eventv1.OrderEvent_PaymentResultHandled{PaymentResultHandled: &eventv1.PaymentResultHandled{PaymentId: 1}},
		}),
		// 同一笔订单的两次支付失败是两个支付单：数支付单，不数订单。
		payment(t, 1, 101, 1001, false, ago),
		payment(t, 1, 101, 1002, false, ago),
		// 支付成功：没有计数用它。
		payment(t, 1, 102, 1003, true, ago),
		// 退款的结果：不关心。
		paymentMsg(t, &eventv1.PaymentEvent{
			PaymentId: 1004, OrderId: 102, UserId: 1, OccurTime: timestamppb.New(ago),
			Body: &eventv1.PaymentEvent_RefundCompleted{RefundCompleted: &eventv1.RefundCompleted{RefundId: 1}},
		}),
	}
	if err := f.h.Handle(t.Context(), msgs); err != nil {
		t.Fatal(err)
	}
	if got := f.read(t, 1, now); got != [2]int64{2, 2} {
		t.Fatalf("user 1: %v, want [2 2]", got)
	}
	if got := f.read(t, 2, now); got != [2]int64{1, 0} {
		t.Fatalf("user 2: %v, want [1 0]", got)
	}
}

// TestFeatureEventTimeBuckets：桶号按事件发生的时间算。消费者落后 7 分钟时，事件在它发生之后的 W 之内
// 数得到，出了窗口（W + w 之后）就数不到，不会因为处理得晚而在窗口里多待 7 分钟。
func TestFeatureEventTimeBuckets(t *testing.T) {
	rdb, prefix := testredis.New(t)
	f := newFixture(t, rdb, prefix, fixedRules{compile(t, counterSources)}, 0)
	happened := now.Add(-7 * time.Minute)
	if err := f.h.Handle(t.Context(), []kafkax.Message{closed(t, 1, 101, happened)}); err != nil {
		t.Fatal(err)
	}
	for _, at := range []time.Time{happened, now, happened.Add(10*time.Minute - time.Millisecond)} {
		if got := f.read(t, 1, at)[0]; got != 1 {
			t.Fatalf("read %v after the event: %d, want 1", at.Sub(happened), got)
		}
	}
	if got := f.read(t, 1, happened.Add(11*time.Minute))[0]; got != 0 {
		t.Fatalf("read after the window: %d, want 0", got)
	}
}

// TestFeatureLateAndFuture：比最长的窗口（加一个桶宽）还早的事件跳过；比 now 晚的按 now 算。
func TestFeatureLateAndFuture(t *testing.T) {
	rdb, prefix := testredis.New(t)
	f := newFixture(t, rdb, prefix, fixedRules{compile(t, counterSources)}, 0)
	// order.closed 只喂 10 分钟的计数，最长的窗口加桶宽是 11 分钟。
	late := now.Add(-11*time.Minute - time.Second)
	future := now.Add(5 * time.Minute)
	msgs := []kafkax.Message{closed(t, 1, 101, late), closed(t, 2, 201, future)}
	if err := f.h.Handle(t.Context(), msgs); err != nil {
		t.Fatal(err)
	}
	if keys := rdb.Keys(t.Context(), prefix+"user.closed_10m:{1}:*").Val(); len(keys) != 0 {
		t.Fatalf("late event was written: %v", keys)
	}
	// 未来的事件写进 now 的桶，不是 now+5m 的桶。
	bucket := now.UnixMilli() / time.Minute.Milliseconds()
	key := prefix + "user.closed_10m:{2}:" + strconv.FormatInt(bucket, 10)
	if rdb.Exists(t.Context(), key).Val() != 1 {
		t.Fatalf("future event not in the current bucket %s", key)
	}
	if got := f.read(t, 2, now)[0]; got != 1 {
		t.Fatalf("future event read at now: %d, want 1", got)
	}
}

// TestFeatureRedeliveryIsIdempotent：至少一次投递、Redis 出错后的整批重试，都会让同一批被处理不止一遍。
// 两个 worker 同时处理同一批（再平衡的交接期会这样）、之后再处理一遍，计数和处理一遍一样。
func TestFeatureRedeliveryIsIdempotent(t *testing.T) {
	rdb, prefix := testredis.New(t)
	f := newFixture(t, rdb, prefix, fixedRules{compile(t, counterSources)}, 0)
	ago := now.Add(-2 * time.Minute)
	var msgs []kafkax.Message
	for i := range int64(20) {
		msgs = append(msgs, closed(t, 1, 100+i, ago.Add(time.Duration(i)*time.Second)))
		msgs = append(msgs, payment(t, 1, 100+i, 1000+i, false, ago))
	}
	if err := f.h.Handle(t.Context(), msgs); err != nil {
		t.Fatal(err)
	}
	once := f.read(t, 1, now)

	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for range 4 {
		wg.Go(func() { errs <- f.h.Handle(t.Context(), msgs) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := f.read(t, 1, now); got != once {
		t.Fatalf("after redelivery %v, once %v", got, once)
	}
	if once != [2]int64{20, 20} {
		t.Fatalf("once = %v, want [20 20]", once)
	}
}

// TestFeatureOutOfOrder：两个事件不管哪个先到（不同分区之间没有顺序），结果一样，包括各自落在哪个桶。
func TestFeatureOutOfOrder(t *testing.T) {
	rdb, prefix := testredis.New(t)
	rules := fixedRules{compile(t, counterSources)}
	ab := newFixture(t, rdb, prefix+"ab:", rules, 0)
	ba := newFixture(t, rdb, prefix+"ba:", rules, 0)
	a := closed(t, 1, 101, now.Add(-9*time.Minute)) // 旧桶
	b := cancelled(t, 1, 102, now.Add(-30*time.Second))
	for _, m := range []kafkax.Message{a, b} {
		if err := ab.h.Handle(t.Context(), []kafkax.Message{m}); err != nil {
			t.Fatal(err)
		}
	}
	for _, m := range []kafkax.Message{b, a} {
		if err := ba.h.Handle(t.Context(), []kafkax.Message{m}); err != nil {
			t.Fatal(err)
		}
	}
	// 在不同的时刻读：a 先出窗口，b 后出。
	for _, at := range []time.Time{now, now.Add(90 * time.Second), now.Add(3 * time.Minute), now.Add(11 * time.Minute)} {
		x, y := ab.read(t, 1, at), ba.read(t, 1, at)
		if x != y {
			t.Fatalf("read at now+%v: a then b %v, b then a %v", at.Sub(now), x, y)
		}
	}
	if got := ab.read(t, 1, now)[0]; got != 2 {
		t.Fatalf("at now: %d, want 2", got)
	}
	if got := ab.read(t, 1, now.Add(3*time.Minute))[0]; got != 1 {
		t.Fatalf("at now+3m: %d, want 1 (the older event has left the window)", got)
	}
}

// TestFeatureNothingToDo：规则集没有事件喂的计数时什么都不写、返回 nil，坏消息也不解。
// 规则集还没加载到时返回普通错误（不是永久错误）：分区等着，位点不提交，启动那一段的事件不丢。
func TestFeatureNothingToDo(t *testing.T) {
	rdb, prefix := testredis.New(t)
	noEvents := compile(t, []engine.CounterSource{{
		Name: "user.orders_1m", Kind: "count", Dim: "user",
		Scenes: []string{"order_submit"}, Window: "1m", Buckets: 6,
	}})
	msgs := []kafkax.Message{closed(t, 1, 101, now), {Topic: orderTopic, Value: []byte("garbage")}}
	if err := newFixture(t, rdb, prefix, fixedRules{noEvents}, 0).h.Handle(t.Context(), msgs); err != nil {
		t.Fatalf("no event counters: %v", err)
	}
	for _, batch := range [][]kafkax.Message{msgs, msgs[:1]} {
		err := newFixture(t, rdb, prefix, fixedRules{}, 0).h.Handle(t.Context(), batch)
		if err == nil || kafkax.IsPermanent(err) {
			t.Fatalf("nil set, %d messages: %v, want an ordinary error", len(batch), err)
		}
	}
	// 空的批不算：没有东西要等。
	if err := newFixture(t, rdb, prefix, fixedRules{}, 0).h.Handle(t.Context(), nil); err != nil {
		t.Fatalf("nil set, empty batch: %v", err)
	}
	if keys := rdb.Keys(t.Context(), prefix+"*").Val(); len(keys) != 0 {
		t.Fatalf("wrote %v", keys)
	}
}

// TestFeatureBadMessages：坏消息只有一条时是永久错误（进死信）；混在一批里时是普通错误，
// 让消费者退回逐条处理把它隔离出来。整批里好的那些一条也没写。
func TestFeatureBadMessages(t *testing.T) {
	rdb, prefix := testredis.New(t)
	f := newFixture(t, rdb, prefix, fixedRules{compile(t, counterSources)}, 0)
	bad := map[string]kafkax.Message{
		"garbage":        {Topic: orderTopic, Value: []byte("\xff\xff")},
		"no occur_time":  orderMsg(t, &eventv1.OrderEvent{OrderId: 1, UserId: 1, Body: &eventv1.OrderEvent_Closed{Closed: &eventv1.OrderClosed{}}}),
		"no user":        orderMsg(t, &eventv1.OrderEvent{OrderId: 1, OccurTime: timestamppb.New(now), Body: &eventv1.OrderEvent_Closed{Closed: &eventv1.OrderClosed{}}}),
		"payment no ids": {Topic: paymentTopic, Value: mustMarshalPayment(t, &eventv1.PaymentEvent{OrderId: 1, UserId: 1, OccurTime: timestamppb.New(now), Body: &eventv1.PaymentEvent_Completed{Completed: &eventv1.PaymentCompleted{}}})},
		"unknown topic":  {Topic: "test.other", Value: closed(t, 1, 1, now).Value},
	}
	good := closed(t, 7, 701, now)
	for name, m := range bad {
		t.Run(name, func(t *testing.T) {
			err := f.h.Handle(t.Context(), []kafkax.Message{m})
			if err == nil || !kafkax.IsPermanent(err) {
				t.Fatalf("single bad message: err = %v, want permanent", err)
			}
			err = f.h.Handle(t.Context(), []kafkax.Message{good, m})
			if err == nil || kafkax.IsPermanent(err) {
				t.Fatalf("bad message in a batch: err = %v, want a plain error", err)
			}
		})
	}
	if got := f.read(t, 7, now)[0]; got != 0 {
		t.Fatalf("a failed batch wrote %d", got)
	}
}

// mustMarshalPayment 直接编码，绕过 eventx 的校验（它拒绝没有 payment_id 的事件），造一条发布方不该发出的消息。
func mustMarshalPayment(t testing.TB, ev *eventv1.PaymentEvent) []byte {
	t.Helper()
	out, err := proto.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// pipelineSizes 记下每条 pipeline 里有几条命令。
type pipelineSizes struct {
	mu    sync.Mutex
	sizes []int
}

func (*pipelineSizes) DialHook(next redis.DialHook) redis.DialHook          { return next }
func (*pipelineSizes) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }
func (p *pipelineSizes) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		p.mu.Lock()
		p.sizes = append(p.sizes, len(cmds))
		p.mu.Unlock()
		return next(ctx, cmds)
	}
}

// TestFeatureChunksPipelines：一批的操作按 OpsPerTrip 分段，每段一次往返，没有一条 pipeline 超过上限。
//
// 不直接断言往返次数：别的包的测试会并行地 SCRIPT FLUSH，碰上的那一段会多一次 NOSCRIPT 之后的重发。
func TestFeatureChunksPipelines(t *testing.T) {
	rdb, prefix := testredis.New(t)
	f := newFixture(t, rdb, prefix, fixedRules{compile(t, counterSources)}, 2)
	var msgs []kafkax.Message
	for i := range int64(5) {
		msgs = append(msgs, closed(t, 1, 100+i, now))
	}
	hook := &pipelineSizes{}
	rdb.AddHook(hook)
	if err := f.h.Handle(t.Context(), msgs); err != nil {
		t.Fatal(err)
	}
	hook.mu.Lock()
	sizes := slices.Clone(hook.sizes)
	hook.mu.Unlock()
	if len(sizes) < 3 || slices.Max(sizes) > 2 {
		t.Fatalf("pipeline sizes %v: want at least 3 pipelines of at most 2 commands", sizes)
	}
	if got := f.read(t, 1, now)[0]; got != 5 {
		t.Fatalf("got %d, want 5", got)
	}
}

// TestFeatureRedisDown：Redis 不可用时返回普通错误，消费者会一直重试。
func TestFeatureRedisDown(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 100 * time.Millisecond})
	t.Cleanup(func() { _ = rdb.Close() })
	f := newFixture(t, rdb, "p:", fixedRules{compile(t, counterSources)}, 0)
	err := f.h.Handle(t.Context(), []kafkax.Message{closed(t, 1, 101, now)})
	if err == nil || kafkax.IsPermanent(err) {
		t.Fatalf("err = %v, want a plain error", err)
	}
}

func TestFeatureNewValidates(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	t.Cleanup(func() { _ = rdb.Close() })
	counters := window.New(rdb, "p:")
	rules := fixedRules{}
	for name, cfg := range map[string]Config{
		"no counters": {Rules: rules, OrderTopic: "a", PaymentTopic: "b"},
		"no rules":    {Counters: counters, OrderTopic: "a", PaymentTopic: "b"},
		"no topic":    {Counters: counters, Rules: rules, OrderTopic: "a"},
		"same topics": {Counters: counters, Rules: rules, OrderTopic: "a", PaymentTopic: "a"},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}
