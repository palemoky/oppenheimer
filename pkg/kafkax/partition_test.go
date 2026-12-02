package kafkax_test

import (
	"context"
	"strconv"
	"sync"
	"testing"

	"github.com/palemoky/oppenheimer/pkg/kafkax"
)

// PartitionOf 算出来的分区就是 Producer 真的发到的分区。order 受理时靠它在发消息之前知道订单会排进哪个分区，
// 两边不一致的话按分区计数的队列上限就数错了队。key 用订单号的十进制写法，和 eventx 的 key 一样。
func TestPartitionOfMatchesProducer(t *testing.T) {
	t.Parallel()
	const (
		partitions = 8
		total      = 200
	)
	e := newEnv(t, partitions)
	recs := make([]kafkax.Record, total)
	for i := range total {
		// 订单号是很大的整数，相邻的只差在低位上。
		recs[i] = kafkax.Record{Topic: e.topic, Key: []byte(strconv.FormatInt(912486003548160000+int64(i)*7, 10)), Value: []byte("v")}
	}
	mustSend(t, newProducer(t, e.brokers), recs...)

	seen := make(map[int32]bool)
	for _, r := range readAll(t, e.brokers, e.topic, total) {
		if want := kafkax.PartitionOf(r.Key, partitions); r.Partition != want {
			t.Fatalf("key %s landed on partition %d, PartitionOf says %d", r.Key, r.Partition, want)
		}
		seen[r.Partition] = true
	}
	if len(seen) < 2 {
		t.Fatalf("all %d keys landed on %d partition(s); the test did not exercise the hash", total, len(seen))
	}

	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	defer cancel()
	cl, err := kafkax.NewClient(ctx, kafkax.Config{Brokers: e.brokers})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	defer cl.Close()
	if n, err := kafkax.TopicPartitions(ctx, cl, e.topic); err != nil || n != partitions {
		t.Fatalf("TopicPartitions = %d, %v; want %d", n, err, partitions)
	}
	if _, err := kafkax.TopicPartitions(ctx, cl, e.topic+"-missing"); err == nil {
		t.Fatal("TopicPartitions of a missing topic returned no error")
	}
}

// 指定了分区的消息（Record.PinPartition）去指定的分区，不看 key；同一次 Send 里没指定的仍然按 key 的哈希；
// 指定的分区不在范围里时退回按 key 的哈希，不报错。并发着发也一样（分区器按 topic 有状态，要过 -race）。
func TestPinnedPartitionWins(t *testing.T) {
	t.Parallel()
	const (
		partitions = 4
		senders    = 8
		perSender  = 60
	)
	e := newEnv(t, partitions)
	p := newProducer(t, e.brokers)

	// value 记这条消息期望落到的分区。
	want := func(i int, key []byte) (rec kafkax.Record, partition int32) {
		rec = kafkax.Record{Topic: e.topic, Key: key}
		switch i % 3 {
		case 0: // 指定分区，故意和 key 的哈希错开
			partition = (kafkax.PartitionOf(key, partitions) + 1) % partitions
			rec.PinPartition, rec.Partition = true, partition
		case 1: // 不指定
			partition = kafkax.PartitionOf(key, partitions)
		default: // 指定了一个不存在的分区
			partition = kafkax.PartitionOf(key, partitions)
			rec.PinPartition, rec.Partition = true, partitions+int32(i%5)
		}
		rec.Value = []byte(strconv.Itoa(int(partition)))
		return rec, partition
	}
	var wg sync.WaitGroup
	for s := range senders {
		wg.Go(func() {
			recs := make([]kafkax.Record, perSender)
			for i := range perSender {
				recs[i], _ = want(i, []byte(strconv.FormatInt(912486003548160000+int64(s*perSender+i)*7, 10)))
			}
			mustSend(t, p, recs...)
		})
	}
	wg.Wait()

	pinnedElsewhere := 0
	for _, r := range readAll(t, e.brokers, e.topic, senders*perSender) {
		if got := strconv.Itoa(int(r.Partition)); got != string(r.Value) {
			t.Fatalf("key %s landed on partition %s, want %s", r.Key, got, r.Value)
		}
		if r.Partition != kafkax.PartitionOf(r.Key, partitions) {
			pinnedElsewhere++
		}
	}
	if want := senders * perSender / 3; pinnedElsewhere != want {
		t.Fatalf("%d records landed away from their key hash, want %d (the pinned third)", pinnedElsewhere, want)
	}
}
