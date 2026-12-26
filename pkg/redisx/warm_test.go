package redisx_test

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/palemoky/oppenheimer/pkg/redisx"
	"github.com/palemoky/oppenheimer/pkg/testredis"
)

// Open 返回时池里的每个连接都握过手，不只是建了 TCP。
//
// go-redis 预先建的连接要到第一次被用才发 HELLO。只等 IdleConns 够数的话，8 个连接里握过手的只有
// 开头那次 PING 用的一个，其余的握手落在启动后第一波请求的时限里。
func TestOpenHandshakesEveryPooledConnection(t *testing.T) {
	p := testredis.NewProxy(t, 0)
	client, err := redisx.Open(t.Context(), redisx.Config{Addr: p.Addr(), PoolSize: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if total, replied := p.Conns(); total != 8 || replied != 8 {
		t.Fatalf("after Open: %d connections, %d of them got a reply from Redis; want 8 and 8", total, replied)
	}
	// 握手没有多占连接：池子还是 8 个，都空闲着。
	if st := client.PoolStats(); st.TotalConns != 8 || st.IdleConns != 8 {
		t.Errorf("pool after Open: total %d idle %d, want 8 and 8", st.TotalConns, st.IdleConns)
	}
}

// 回复超时之后 go-redis 默认会把命令原样再发一遍：脚本执行了两次，调用方看到的却是一次成功，
// 拿到的是第二次的返回值。MaxRetries 为 -1 的客户端把超时交给调用方，脚本只执行一次。
//
// 这个用例是给“执行两遍结果不一样的操作要自己做成幂等的”（Config.MaxRetries 的说明、ADR-0088）当依据的，
// 也盯着 go-redis 的行为：升级之后它要是不再重试超时，第一个用例会失败，那几处说明要跟着改。
func TestReplyTimeoutRunsACommandTwice(t *testing.T) {
	direct, prefix := testredis.New(t)
	incr := redis.NewScript(`return redis.call('INCR', KEYS[1])`)

	for _, tc := range []struct {
		name       string
		maxRetries int
		wantRuns   int64
		wantErr    bool
	}{
		{"default", 0, 2, false},
		{"no-retries", -1, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// 读超时 100 毫秒，回复扣 400 毫秒，调用方的时限 3 秒：先到的是读超时，不是调用方的 ctx。
			p := testredis.NewProxy(t, 400*time.Millisecond)
			c, err := redisx.Open(t.Context(), redisx.Config{Addr: p.Addr(), PoolSize: 2, ReadTimeout: 100 * time.Millisecond, MaxRetries: tc.maxRetries})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			// 先装好脚本：EVALSHA 找不到脚本再 EVAL 是另一回事，不要混进来。
			if err := incr.Load(t.Context(), c).Err(); err != nil {
				t.Fatal(err)
			}
			key := prefix + "retry:" + tc.name

			p.HoldNextReply()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			got, err := incr.Run(ctx, c, []string{key}).Int64()
			switch {
			case tc.wantErr && err == nil:
				t.Errorf("caller got value %d and no error, want a timeout", got)
			case !tc.wantErr && (err != nil || got != tc.wantRuns):
				t.Errorf("caller got value %d, err %v; want %d and no error", got, err, tc.wantRuns)
			}
			// 被扣住的那份回复过去之后再数：脚本一共执行了几次。
			time.Sleep(500 * time.Millisecond)
			runs, err := direct.Get(t.Context(), key).Int64()
			if err != nil {
				t.Fatal(err)
			}
			if runs != tc.wantRuns {
				t.Errorf("the script ran %d time(s), want %d", runs, tc.wantRuns)
			}
		})
	}
}
