package kafkax_test

import (
	"context"
	"crypto/rand"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/testkafka"
)

// 防止：EnsureTopics 返回后 topic 还查不到。创建是异步生效的，服务启动时紧接着创建消费者，
// 消费者会检查死信 topic 是否存在；在慢一点的机器上（CI）曾因此启动失败。
// 这里用另一个全新的连接立即查询，并且重复多次，让这个时序问题有机会暴露。
func TestEnsureTopicsVisibleImmediately(t *testing.T) {
	brokers := testkafka.New(t)
	cfg := kafkax.Config{Brokers: brokers, ClientID: "ensure-test"}
	ctx := t.Context()

	creator, err := kafkax.NewClient(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(creator.Close)

	for range 10 {
		name := "test-ensure-" + strings.ToLower(rand.Text())
		specs := []kafkax.TopicSpec{{Name: name, Partitions: 4}, {Name: name + ".dlq", Partitions: 4}}
		if err := kafkax.EnsureTopics(ctx, creator, specs...); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			// t.Context() 在 Cleanup 运行前已经取消，用它删除会直接失败，topic 就留在 broker 上；清理用独立的 ctx。
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			resp, err := kadm.NewClient(creator).DeleteTopics(ctx, name, name+".dlq")
			if err == nil {
				err = resp.Error()
			}
			if err != nil {
				t.Errorf("delete topics %s: %v", name, err)
			}
		})

		other, err := kafkax.NewClient(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		details, err := kadm.NewClient(other).ListTopics(ctx, name, name+".dlq")
		other.Close()
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range specs {
			d, ok := details[spec.Name]
			if !ok || d.Err != nil || len(d.Partitions) != 4 {
				t.Fatalf("topic %s not visible right after EnsureTopics: %+v", spec.Name, d)
			}
		}
		// 已存在时再调用一次：不报错、不改动。
		if err := kafkax.EnsureTopics(ctx, creator, specs...); err != nil {
			t.Fatalf("EnsureTopics on existing topics: %v", err)
		}
	}
}

// DeclareTopics 自己开关连接；DLQPartitions 大于 0 的 topic 连同死信 topic 一起建出来，分区数各用各的。
func TestDeclareTopicsCreatesDLQ(t *testing.T) {
	brokers := testkafka.New(t)
	cfg := kafkax.Config{Brokers: brokers, ClientID: "declare-test"}
	ctx := t.Context()

	withDLQ := "test-declare-" + strings.ToLower(rand.Text())
	plain := "test-declare-" + strings.ToLower(rand.Text())
	// 切片后面留着容量：追加死信 topic 不能写进调用方的切片。
	specs := make([]kafkax.TopicSpec, 0, 8)
	specs = append(specs,
		kafkax.TopicSpec{Name: withDLQ, Partitions: 8, DLQPartitions: 4},
		kafkax.TopicSpec{Name: plain, Partitions: 4})
	if err := kafkax.DeclareTopics(ctx, cfg, specs...); err != nil {
		t.Fatal(err)
	}
	if extra := specs[:3][2]; extra.Name != "" {
		t.Errorf("DeclareTopics wrote %q into the caller's slice", extra.Name)
	}

	client, err := kafkax.NewClient(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, _ = kadm.NewClient(client).DeleteTopics(ctx, withDLQ, withDLQ+".dlq", plain)
		client.Close()
	})
	details, err := kadm.NewClient(client).ListTopics(ctx, withDLQ, withDLQ+".dlq", plain, plain+".dlq")
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]int{withDLQ: 8, withDLQ + ".dlq": 4, plain: 4} {
		if d := details[name]; d.Err != nil || len(d.Partitions) != want {
			t.Errorf("topic %s: %d partitions, err %v; want %d", name, len(d.Partitions), d.Err, want)
		}
	}
	if d, ok := details[plain+".dlq"]; ok && d.Err == nil {
		t.Errorf("topic %s exists, want no dead letter topic without DLQPartitions", plain+".dlq")
	}
}
