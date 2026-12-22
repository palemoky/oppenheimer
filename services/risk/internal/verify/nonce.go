package verify

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// Nonces 记下用过的凭证（按随机数），让一个凭证只能放行一次请求。键在 redis-risk 里，活到凭证过期。
type Nonces struct {
	rdb    redis.UniversalClient
	prefix string
}

// NewNonces 创建 Nonces。prefix 是键的环境前缀（和计数的一样）。
func NewNonces(client redis.UniversalClient, prefix string) *Nonces {
	return &Nonces{rdb: client, prefix: prefix}
}

// useScript 占用一个随机数。KEYS[1] 是它的键；ARGV 是这次使用的标记、过期毫秒数。
// 返回 1 表示这次使用占到了（或者占着它的就是这次使用），0 表示被别的请求用过了。
//
// 为什么存“谁用的”而不是只 SET NX：go-redis 在网络出错时会重试。第一次其实执行成功、只是回复丢了，
// 重试的那次 SET NX 会失败，凭证就被自己的重试判成“用过了”，用户白验证一次。
// 存下这次使用的标记（决策号），重试时看到占着的是自己，仍然算占到。
var useScript = redis.NewScript(`
if redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then
  return 1
end
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return 1
end
return 0
`)

// Use 占用随机数 nonce，标记是 by（这次决策的编号），键活到 expireAt。fresh 为假表示它已经被别的请求用过。
// 出错时（Redis 不可用）fresh 没有意义，由调用方决定怎么办（ADR-0078：认凭证，决策标成降级）。
func (n *Nonces) Use(ctx context.Context, nonce, by string, expireAt, now time.Time) (fresh bool, err error) {
	ttl := expireAt.Sub(now)
	if ttl <= 0 {
		// 已经过期的凭证过不了 Check，走不到这里；真走到了就按用过了算。
		return false, nil
	}
	// 多留一秒：键比凭证早一点消失的话，那一点时间里凭证能再用一次。
	px := ttl.Milliseconds() + 1000
	got, err := useScript.Run(ctx, n.rdb, []string{n.prefix + "vt:" + nonce}, by, px).Int()
	if err != nil {
		return false, fmt.Errorf("verify: mark token used: %w", err)
	}
	return got == 1, nil
}
