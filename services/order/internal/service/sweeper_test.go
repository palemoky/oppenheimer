package service

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"

	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
)

func TestSweeperClosesExpiredOrders(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	expired := e.mustPending(t, 1, "old")
	e.clock.Advance(time.Minute)
	fresh := e.mustPending(t, 1, "new")

	// 刚好到截止时间还不关。
	e.clock.Advance(DefaultPaymentTimeout - time.Minute)
	e.sweeper.RunOnce(t.Context())
	wantStatus(t, e.load(t, expired.GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
	e.wantEvents(t, expired.GetOrderId())

	e.clock.Advance(time.Second)
	kicks := e.kicks()
	e.sweeper.RunOnce(t.Context())
	wantStatus(t, e.load(t, expired.GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_CLOSED)
	wantStatus(t, e.load(t, fresh.GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
	e.wantEvents(t, expired.GetOrderId(), "closed")
	e.wantEvents(t, fresh.GetOrderId())
	if e.kicks() <= kicks {
		t.Error("relay was not kicked after close")
	}
	// 库存的释放由库存服务消费 closed 事件完成，这里只预占过。
	wantStock(t, e.inv, skuA, 996, 4, 0)

	// 再扫一轮、直接再关一次：条件更新不成立，不再写事件。
	e.sweeper.RunOnce(t.Context())
	e.sweeper.closeOrder(t.Context(), refOf(expired), e.svc.now())
	e.wantEvents(t, expired.GetOrderId(), "closed")

	// 关闭后取消不了；很久之后才到的付款要退款。
	_, err := e.svc.CancelOrder(t.Context(), cancelReq(expired.GetOrderId(), 1))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonOrderNotCancellable)
	e.clock.Advance(24 * time.Hour)
	reply, err := e.pay(t, expired.GetOrderId(), 1, expired.GetTotal().GetAmount(), true)
	wantReply(t, reply, err, refundRequired, errx.ReasonOrderNotPayable)
	e.wantEvents(t, expired.GetOrderId(), "closed", "handled")
}

func TestSweeperBatchSize(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	sw, err := NewSweeper(e.svc, SweeperConfig{BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "b", "c"} {
		e.mustPending(t, 1, key)
	}
	e.clock.Advance(DefaultPaymentTimeout + time.Second)
	sw.RunOnce(t.Context())
	if n := e.count(t, "orders", "status = ?", int32(orderv1.OrderStatus_ORDER_STATUS_CLOSED)); n != 2 {
		t.Fatalf("closed = %d after one round, want 2", n)
	}
	sw.RunOnce(t.Context())
	if n := e.count(t, "orders", "status = ?", int32(orderv1.OrderStatus_ORDER_STATUS_CLOSED)); n != 3 {
		t.Fatalf("closed = %d after two rounds, want 3", n)
	}
	if n := e.outboxRows(t); n != 3 {
		t.Errorf("outbox = %d, want 3", n)
	}
}

// 多个副本同时扫描：每个订单只关一次、只有一条 closed 事件。
func TestSweeperConcurrentReplicas(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	const orders = 10
	for i := range orders {
		e.mustPending(t, 1, fmt.Sprintf("k%d", i))
	}
	e.clock.Advance(DefaultPaymentTimeout + time.Second)
	var wg sync.WaitGroup
	for range 4 {
		sw, err := NewSweeper(e.svc, SweeperConfig{})
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() { sw.RunOnce(t.Context()) })
	}
	wg.Wait()
	if n := e.count(t, "orders", "status = ?", int32(orderv1.OrderStatus_ORDER_STATUS_CLOSED)); n != orders {
		t.Fatalf("closed = %d, want %d", n, orders)
	}
	if n := e.outboxRows(t); n != orders {
		t.Errorf("outbox = %d, want %d", n, orders)
	}
}

func TestSweeperStartStop(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.mustPending(t, 1, "k")
	e.clock.Advance(DefaultPaymentTimeout + time.Second)

	sw, err := NewSweeper(e.svc, SweeperConfig{Interval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- sw.Start(t.Context()) }()

	deadline := time.Now().Add(5 * time.Second)
	for e.load(t, o.GetOrderId()).Status != orderv1.OrderStatus_ORDER_STATUS_CLOSED {
		if time.Now().After(deadline) {
			t.Fatal("sweeper did not close the expired order")
		}
		time.Sleep(5 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := sw.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := <-errc; err != nil {
		t.Fatalf("Start: %v", err)
	}
	// 重复 Stop 无害。
	if err := sw.Stop(ctx); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	e.wantEvents(t, o.GetOrderId(), "closed")
}

// 在第一次触发之前停止：不访问数据库，Start 立即返回。
func TestSweeperStopBeforeFirstTick(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		svc := mustNew(t, Deps{Logger: slog.New(slog.DiscardHandler)}, Config{})
		sw, err := NewSweeper(svc, SweeperConfig{Interval: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		errc := make(chan error, 1)
		go func() { errc <- sw.Start(t.Context()) }()
		synctest.Wait()

		time.Sleep(59 * time.Minute)
		if err := sw.Stop(t.Context()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if err := <-errc; err != nil {
			t.Fatalf("Start: %v", err)
		}
	})
}

func TestSweeperStartReturnsOnContextCancel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		svc := mustNew(t, Deps{Logger: slog.New(slog.DiscardHandler)}, Config{})
		sw, err := NewSweeper(svc, SweeperConfig{Interval: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		errc := make(chan error, 1)
		go func() { errc <- sw.Start(ctx) }()
		synctest.Wait()
		cancel()
		if err := <-errc; err != nil {
			t.Fatalf("Start: %v", err)
		}
	})
}

// 落库停住的时候（这里是库存服务调不通，预占其实已经生效、结果没拿到），消费者手里的那一张卡在 CREATING 上一直在重试。
// 它不是没人管的订单：依赖一恢复，下一次重试就把它落成。清扫任务在落库报过“跟不上”的这段时间里不按创建超时让它失败。
// 改之前：停得比创建超时久，恢复时清扫任务先到一步，这张订单被置为失败（2026-12-23 断库实验里的那一张）。
func TestSweeperWaitsWhileLandingFails(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	o := e.submit(t, 1, "k", items(skuA, 2))
	id := o.GetOrderId()

	// 停 3 分钟：消费者每 10 秒重试一次，每次都失败；清扫任务每一轮都看到这张超时的 CREATING。
	for elapsed := time.Duration(0); elapsed < 3*time.Minute; elapsed += 10 * time.Second {
		e.inv.inject("Reserve", fault{errAfterApply: errTimeout})
		if err := e.land(t, id); err == nil {
			t.Fatalf("%s into the outage landing succeeded, want an error", elapsed)
		}
		e.sweeper.RunOnce(t.Context())
		wantStatus(t, e.load(t, id), orderv1.OrderStatus_ORDER_STATUS_CREATING)
		e.clock.Advance(10 * time.Second)
	}
	if d := counterDelta(t, "order.sweeper.create_timeout.deferred", nil, func() {
		e.sweeper.RunOnce(t.Context())
	}); d != 1 {
		t.Fatalf("create_timeout.deferred grew by %d, want 1", d)
	}

	// 恢复：消费者的下一次重试把它落成，清扫任务再来也不动它。
	e.mustLand(t, id)
	e.sweeper.RunOnce(t.Context())
	wantStatus(t, e.load(t, id), orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
	if n := e.inv.appliedCount("Reserve"); n != 1 {
		t.Errorf("reserve applied %d times, want 1", n)
	}
	wantStock(t, e.inv, skuA, 998, 2, 0)
	e.wantBalanced(t, skuA)

	// 落库不再报了之后，真的没人管的订单照常失败：失败过一次、消息进了死信，没有人再记。
	orphan := e.submit(t, 2, "orphan", items(skuA, 1))
	e.inv.inject("Reserve", fault{errAfterApply: errTimeout})
	if err := e.land(t, orphan.GetOrderId()); err == nil {
		t.Fatal("landing the orphan succeeded, want an error")
	}
	e.clock.Advance(DefaultCreateTimeout - time.Second)
	e.sweeper.RunOnce(t.Context())
	wantStatus(t, e.load(t, orphan.GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_CREATING)
	e.clock.Advance(2 * time.Second)
	e.sweeper.RunOnce(t.Context())
	stored := e.load(t, orphan.GetOrderId())
	wantStatus(t, stored, orderv1.OrderStatus_ORDER_STATUS_FAILED)
	if stored.FailReason != ReasonCreateTimeout {
		t.Errorf("fail_reason = %q, want %q", stored.FailReason, ReasonCreateTimeout)
	}
	e.consumeEvents(t)
	wantStock(t, e.inv, skuA, 998, 2, 0)
	e.wantBalanced(t, skuA)
}

// 读不到“落库跟不上”的记号时（闸门的熔断器打开着）清扫任务照常让超时的 CREATING 失败：
// 兜底任务不能因为闸门不可用就停下来，否则卡住的订单永远不失败、预占的库存永远不释放。
func TestSweeperFailsStaleCreatingWhenGateUnreadable(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	svc := degradeService(t, e, 3, nil)
	sweeper, err := NewSweeper(svc, SweeperConfig{})
	if err != nil {
		t.Fatal(err)
	}
	o, err := submitWith(t, svc, 1, "k")
	if err != nil {
		t.Fatal(err)
	}
	id := o.GetOrderId()
	// 落库失败两次，第二次在创建超时前 11 秒：到期时记号还新，读得到的话清扫任务会等。
	e.inv.inject("Reserve", fault{errAfterApply: errTimeout})
	if err := landWith(t, e, svc, id); err == nil {
		t.Fatal("landing succeeded, want an error")
	}
	e.clock.Advance(DefaultCreateTimeout - 10*time.Second)
	e.inv.inject("Reserve", fault{errAfterApply: errTimeout})
	if err := landWith(t, e, svc, id); err == nil {
		t.Fatal("landing succeeded, want an error")
	}
	e.clock.Advance(11 * time.Second)
	sweeper.RunOnce(t.Context())
	wantStatus(t, e.load(t, id), orderv1.OrderStatus_ORDER_STATUS_CREATING)

	for range 3 {
		svc.gateBreaker.Report(false)
	}
	sweeper.RunOnce(t.Context())
	stored := e.load(t, id)
	wantStatus(t, stored, orderv1.OrderStatus_ORDER_STATUS_FAILED)
	if stored.FailReason != ReasonCreateTimeout {
		t.Errorf("fail_reason = %q, want %q", stored.FailReason, ReasonCreateTimeout)
	}
}
