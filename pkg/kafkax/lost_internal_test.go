package kafkax

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// lostTestConsumer 是只够跑一个 worker 的 Consumer：不连 Kafka，handler 由用例给。
func lostTestConsumer(h Handler) *Consumer {
	return &Consumer{
		cfg:     ConsumerConfig{Group: "g", RetryInitial: time.Millisecond, RetryMax: time.Millisecond},
		handler: h,
		log:     slog.New(slog.DiscardHandler),
		workers: make(map[topicPartition]*worker),
	}
}

// 分区丢了（retire 的 commit 为 false）：在途的 handler 的 ctx 被取消，retire 不等它自己做完。
// 这里的 handler 只在 ctx 取消时返回，模拟卡在一个看 ctx 的调用上；没有取消的话 retire 永远不返回。
func TestRetireLostAbortsInflightHandler(t *testing.T) {
	started := make(chan struct{})
	sawCancel := make(chan error, 1)
	c := lostTestConsumer(func(ctx context.Context, _ Message) error {
		close(started)
		<-ctx.Done()
		sawCancel <- ctx.Err()
		return ctx.Err()
	})
	tp := topicPartition{"t", 0}
	w := c.workerFor(t.Context(), tp)
	w.enqueue([]*kgo.Record{{Topic: "t", Partition: 0, Offset: 7}})
	<-started

	done := make(chan struct{})
	go func() {
		c.retire(t.Context(), []*worker{w}, false)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("retire did not return: the in-flight handler was not aborted")
	}
	if err := <-sawCancel; err == nil {
		t.Error("handler returned without its ctx being cancelled")
	}
	if rec := w.uncommitted(); rec != nil {
		t.Errorf("aborted message was marked done (offset %d); it must be redelivered", rec.Offset)
	}
	c.mu.Lock()
	_, still := c.workers[tp]
	c.mu.Unlock()
	if still {
		t.Error("worker was not removed")
	}
}

// 正常收回分区和停止（halt，不 abort）：在途的 handler 的 ctx 不取消，让它做完。
func TestHaltDoesNotCancelInflightHandler(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	ctxErr := make(chan error, 1)
	c := lostTestConsumer(func(ctx context.Context, _ Message) error {
		close(started)
		<-release
		ctxErr <- ctx.Err()
		return nil
	})
	w := c.workerFor(t.Context(), topicPartition{"t", 0})
	w.enqueue([]*kgo.Record{{Topic: "t", Partition: 0, Offset: 7}})
	<-started

	w.halt()
	select {
	case <-w.exited:
		t.Fatal("worker exited while its handler was still running")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	<-w.exited
	if err := <-ctxErr; err != nil {
		t.Errorf("handler ctx was cancelled by halt: %v", err)
	}
	if rec := w.uncommitted(); rec == nil || rec.Offset != 7 {
		t.Errorf("finished message not marked done: %+v", rec)
	}
}
