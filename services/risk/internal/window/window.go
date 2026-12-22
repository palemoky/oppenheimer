// Package window 在 Redis 上实现风控用的滑动窗口计数器。
//
// 两种计数器，都是分桶的滑动窗口：
//   - 计数（KindCount）：窗口里发生了多少次，例如“这个用户最近 1 分钟下了几单”。
//     每个 (计数器名, 维度值) 一个 hash，字段是桶号，值是这个桶里的次数。
//   - 去重计数（KindDistinct）：窗口里出现过多少个不同的成员，例如“这台设备最近 1 小时被几个用户用过”。
//     每个 (计数器名, 维度值, 桶号) 一个 HyperLogLog，读的时候对窗口里的桶做 PFCOUNT 并集。
//
// # 分桶与覆盖规则
//
// 窗口 W 分成 B 个桶，桶宽 w = W/B，桶号 = floor(unix 毫秒 / w 的毫秒数)。读的时候把当前桶和它之前的 B 个桶
// （一共 B+1 个）加起来。当前桶只走过了一部分，只加 B 个桶会漏掉 W 之内、落在最老那个桶前半段的事件，
// 而风控的阈值不能被人掐着桶边界绕过去。多加一个桶之后：
//   - 最近 W 之内的事件一定被算上（不会少算）；
//   - 一个事件最多在 W + w 之后才不再被算（会多算，多算的量不超过多出来的那个桶里的事件）。
//
// 误差只往严的方向偏：阈值可能提前触发，但不会被绕过。桶越多 w 越小，误差越小，读的代价越大。
//
// # 时间
//
// 时间由调用方传入，不用 Redis 的 TIME：桶号要在客户端算好才能把键名（去重计数的每个桶是一个键）
// 显式放进 KEYS，这样脚本在 Redis Cluster 上也合法。代价是时钟偏差：两个实例的时钟差超过一个桶宽时，
// 同一时刻的事件会被记进不同的桶。只要偏差远小于 W，窗口里的总和仍然是对的，只是边界上的那个桶
// 早一点或晚一点滑出窗口。还有一个更小的影响：时钟快的实例在桶切换时会删掉它认为已经出窗的字段，
// 时钟慢的实例此刻还把那个桶算在窗口里，于是少算这一个桶。偏差在 NTP 的量级（毫秒）时可以忽略；
// 偏差接近桶宽时这个误差才看得见。
//
// 一次操作可以带自己的时间（Op.At），桶号按它算，不按 Apply 的 now：事件喂的计数要把事件记进它发生的那个桶，
// 消费者落后几分钟时窗口不能被推后（设计文档 9b 第 2 节）。过期时间仍然从 now 起算（见 build），
// 读的结果是“在 At 那一刻看到的窗口”。
//
// # 一次往返
//
// Apply 把一次请求要碰的所有计数器放进一个 pipeline，一次往返完成（风控决策的预算是端到端 P99 20 毫秒）。
// 每个计数器一次 EVALSHA。Redis 重启、主从切换或 SCRIPT FLUSH 之后脚本缓存是空的，EVALSHA 返回 NOSCRIPT：
// 这时只把返回 NOSCRIPT 的那几条用 EVAL（带脚本原文，顺带把脚本装回缓存）再发一次。返回 NOSCRIPT 的命令
// 没有执行，重发不会重复计数；所以脚本缓存丢失后的第一次调用是两次往返，之后恢复成一次。
//
// # 重复计数
//
// go-redis 在网络错误时会重试命令（pipeline 整个重发）。第一次其实已经执行、只是回复丢了的时候，
// 计数会被加两次。这里接受这一点、不关掉重试：计数器多算一点只会让风控偏严，而且只发生在网络抖动时；
// 关掉重试则会让一次抖动直接变成“这次请求的计数器都不可用”。去重计数天然幂等，不受影响。
package window

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Kind 是计数器的种类。
type Kind uint8

const (
	// KindCount 统计窗口里的事件次数。
	KindCount Kind = iota + 1
	// KindDistinct 统计窗口里不同成员的个数（HyperLogLog，近似值，标准误差约 0.81%）。
	KindDistinct
)

func (k Kind) String() string {
	switch k {
	case KindCount:
		return "count"
	case KindDistinct:
		return "distinct"
	default:
		return "kind(" + strconv.Itoa(int(k)) + ")"
	}
}

const (
	// maxBuckets 限制桶数：读的时候要碰 B+1 个字段或键，去重计数的 PFCOUNT 还要合并 B+1 个 HLL。
	maxBuckets = 60
	// minBucketWidth 是桶宽的下限。桶太窄时字段数和键数都多、桶切换频繁，而风控的窗口都在秒级以上。
	minBucketWidth = 100 * time.Millisecond
)

// Spec 描述一个计数器。只能用 NewSpec 构造：它校验参数并预先算好桶宽和过期时间，
// 直接写字面量得到的 Spec 在 Apply 里会被拒绝。
type Spec struct {
	Name    string
	Kind    Kind
	Window  time.Duration
	Buckets int

	// widthMs 是桶宽（毫秒），为 0 表示没有经过 NewSpec。
	widthMs int64
	// ttlMs 是写入时设的过期时间（毫秒），即 W + 2w，见 NewSpec。
	ttlMs int64
	// buckets 是 Buckets 的十进制字符串，作为脚本参数，避免每次调用都格式化。
	buckets string
}

// NewSpec 校验并返回一个计数器的描述。
//
// 名字只能用 [a-z0-9_.]：它是键名的一部分，不能含有 “{”“}”（会破坏 hash tag）和 “:”（键名的分隔符）。
// 窗口要能被分成 Buckets 个整毫秒宽的桶，桶宽至少 100 毫秒。
func NewSpec(name string, kind Kind, window time.Duration, buckets int) (Spec, error) {
	if !validName(name) {
		return Spec{}, fmt.Errorf("window: spec name %q must be non-empty and match [a-z0-9_.]+", name)
	}
	if kind != KindCount && kind != KindDistinct {
		return Spec{}, fmt.Errorf("window: spec %s: unknown kind %d", name, kind)
	}
	if window <= 0 {
		return Spec{}, fmt.Errorf("window: spec %s: window %v must be positive", name, window)
	}
	if buckets < 1 || buckets > maxBuckets {
		return Spec{}, fmt.Errorf("window: spec %s: buckets %d must be in [1, %d]", name, buckets, maxBuckets)
	}
	width := window / time.Duration(buckets)
	if width*time.Duration(buckets) != window || width%time.Millisecond != 0 {
		return Spec{}, fmt.Errorf("window: spec %s: window %v is not divisible into %d whole-millisecond buckets", name, window, buckets)
	}
	if width < minBucketWidth {
		return Spec{}, fmt.Errorf("window: spec %s: bucket width %v is below %v", name, width, minBucketWidth)
	}
	return Spec{
		Name:    name,
		Kind:    kind,
		Window:  window,
		Buckets: buckets,
		widthMs: width.Milliseconds(),
		// 读的时候最老的桶可能在 W + w 之前开始；再多给一个桶宽的余量，
		// 让键在它的最后一个桶滑出窗口之前不会过期。
		ttlMs:   (window + 2*width).Milliseconds(),
		buckets: strconv.Itoa(buckets),
	}, nil
}

func validName(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		switch c := s[i]; {
		case 'a' <= c && c <= 'z', '0' <= c && c <= '9', c == '_', c == '.':
		default:
			return false
		}
	}
	return true
}

// Op 是对一个计数器的一次操作。Key 是维度值（用户号、IP 等），不能为空。
// 计数：Incr >= 0，为 0 时只读。去重计数：Member 是要加入的成员，为空时只读；Incr 必须为 0。
//
// At 是这次操作的时间，零值表示用 Apply 的 now。桶号按它算，返回值是 At 那一刻的窗口。
// 一批里的操作可以各带各的时间，仍然是一次往返。
type Op struct {
	Spec   Spec
	Key    string
	Incr   int64
	Member string
	At     time.Time
	// WriteOnly 表示调用方不要这个操作的结果（out 里对应的位置是 0）。只对带成员的 distinct 起作用：
	// 跳过合并各个桶的那一步，见 distinctScript。
	WriteOnly bool
}

// countScript 处理一个计数器：KEYS[1] 是它的 hash；ARGV 是 incr、当前桶号、B、过期毫秒数。返回窗口里的总数。
//
// 读用 HMGET 取 B+1 个已知的字段，不用 HGETALL：没清掉的旧字段不应当增加读的代价。
//
// 旧字段只在 HINCRBY 新建了字段（返回值等于 incr，即桶切换后这个键的第一次写）时清理。这里用了 HKEYS，
// 它是 O(字段数)：但它每个键每个桶宽最多执行一次，而 hash 里最多是 B+1 个有效字段加上
// 上次清理之后过时的几个，代价有界且很小。没有写入的键不清理：它会整体过期。
//
// 清理时多留一个桶（删的是比 cur-B-1 还老的）：两个副本的钟有偏差时，钟快的那个先切到新桶，
// 如果它把 cur-B 之前的都删了，钟慢的副本还算在窗口里的最老一个桶就没了，读到的数会偏少。
// 多留一个桶，偏差在一个桶宽以内时“只多数不少数”仍然成立。
//
// incr 为 0 时脚本只读，不会创建键。
//
// 桶号在毫秒级的时间戳上是 1e10 量级，超过 Lua 的 tostring 不丢精度的位数（14 位有效数字）
// 之前还有余量，但仍然显式用 %.0f 格式化，不依赖这个余量。
var countScript = redis.NewScript(`
local key = KEYS[1]
local incr = tonumber(ARGV[1])
local cur = tonumber(ARGV[2])
local n = tonumber(ARGV[3])
if incr > 0 then
  local v = redis.call('HINCRBY', key, string.format('%.0f', cur), incr)
  redis.call('PEXPIRE', key, ARGV[4])
  if v == incr then
    local oldest = cur - n - 1
    for _, f in ipairs(redis.call('HKEYS', key)) do
      local b = tonumber(f)
      if b == nil or b < oldest then
        redis.call('HDEL', key, f)
      end
    end
  end
end
local fields = {}
for i = 0, n do
  fields[i + 1] = string.format('%.0f', cur - i)
end
local vals = redis.call('HMGET', key, unpack(fields))
local sum = 0
for i = 1, #vals do
  if vals[i] then
    sum = sum + tonumber(vals[i])
  end
end
return sum
`)

// distinctScript 处理一个去重计数器：KEYS 是窗口里 B+1 个桶的 HLL，当前桶在第一个；
// ARGV 是成员（空串表示只读）、过期毫秒数、只写的标记（'1' 表示不要结果）。返回并集的基数；只写时返回 0。
//
// 只写是给事件喂的计数用的（internal/feature）：它们只加不读。PFCOUNT 要把 B+1 个 HLL 合并一遍，
// 是这段脚本里最贵的一步（window_test 的基准：每个键 3000 个成员、13 个桶约 92 微秒），而这个 Redis
// 是和决策共用的、单线程的。只写时 KEYS 也只带当前桶一个键。
//
// 只有当前桶会被写，所以只给它设过期时间。PFCOUNT 对不存在的键当作空集，只读时不会创建键。
var distinctScript = redis.NewScript(`
if ARGV[1] ~= '' then
  redis.call('PFADD', KEYS[1], ARGV[1])
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
if ARGV[3] == '1' then
  return 0
end
return redis.call('PFCOUNT', unpack(KEYS))
`)

// Counters 在 Redis 上维护滑动窗口计数器。并发安全。
type Counters struct {
	rdb    redis.UniversalClient
	prefix string
}

// New 返回 Counters。prefix 加在每个键前面，用来隔离环境；它不能含有 “{”，否则会改变键的 hash tag。
//
// 对客户端的要求：开 ContextTimeoutEnabled，否则命令不看 ctx 的截止时间，Redis 卡住时风控决策要等满
// ReadTimeout。自动重试不需要关，见包的说明。
func New(client redis.UniversalClient, prefix string) *Counters {
	return &Counters{rdb: client, prefix: prefix}
}

// call 是一个已经算好参数的脚本调用。
type call struct {
	script *redis.Script
	keys   []string
	args   []any
}

// Apply 把 ops 放进一个 pipeline 执行（一次往返），把每个计数器在窗口里的值写到 out[i]。
// len(out) 必须不小于 len(ops)。任何一个失败都返回错误，这时 out 的内容没有意义：调用方应当把这次请求的
// 所有计数器都当作不可用。ops 为空时什么也不做，也不访问 Redis。
//
// 参数错误（Spec 不是 NewSpec 构造的、Key 为空、Incr 为负等）在访问 Redis 之前返回，这时没有计数被改动。
func (c *Counters) Apply(ctx context.Context, now time.Time, ops []Op, out []int64) error {
	if len(ops) == 0 {
		return nil
	}
	if len(out) < len(ops) {
		return fmt.Errorf("window: out has %d slots for %d ops", len(out), len(ops))
	}
	ms := now.UnixMilli()
	if ms < 0 {
		return fmt.Errorf("window: time %v is before the unix epoch", now)
	}
	calls := make([]call, len(ops))
	for i, op := range ops {
		if err := c.build(&calls[i], op, ms); err != nil {
			return fmt.Errorf("window: op %d: %w", i, err)
		}
	}

	cmds, err := c.exec(ctx, calls, nil, (*redis.Script).EvalSha)
	if err != nil {
		var retry []int
		for i, op := range ops {
			cmd := cmds[i]
			if isNoScript(cmd.Err()) {
				retry = append(retry, i)
			} else if cmd.Err() != nil {
				return fmt.Errorf("window: %s %s: %w", op.Spec.Kind, op.Spec.Name, cmd.Err())
			}
		}
		if len(retry) == 0 {
			// 没有任何一条命令带错误而 Exec 失败（例如 pipeline 本身没发出去）。
			return fmt.Errorf("window: %w", err)
		}
		again, err := c.exec(ctx, calls, retry, (*redis.Script).Eval)
		if err != nil {
			return fmt.Errorf("window: reload scripts: %w", err)
		}
		for j, i := range retry {
			cmds[i] = again[j]
		}
	}
	out = out[:len(ops)]
	for i, op := range ops {
		v, err := cmds[i].Int64()
		if err != nil {
			return fmt.Errorf("window: %s %s: %w", op.Spec.Kind, op.Spec.Name, err)
		}
		out[i] = v
	}
	return nil
}

// exec 用一个 pipeline 执行 calls（idx 不为 nil 时只执行其中这几条），返回的 cmds 与执行的顺序对应。
// 返回 Exec 的错误；单条命令的错误在各自的 cmd 上。
func (c *Counters) exec(ctx context.Context, calls []call, idx []int,
	run func(*redis.Script, context.Context, redis.Scripter, []string, ...any) *redis.Cmd,
) ([]*redis.Cmd, error) {
	pipe := c.rdb.Pipeline()
	n := len(calls)
	if idx != nil {
		n = len(idx)
	}
	cmds := make([]*redis.Cmd, 0, n)
	for i := range n {
		k := i
		if idx != nil {
			k = idx[i]
		}
		cl := &calls[k]
		cmds = append(cmds, run(cl.script, ctx, pipe, cl.keys, cl.args...))
	}
	_, err := pipe.Exec(ctx)
	return cmds, err
}

// build 校验 op 并算好它的脚本、键和参数。nowMs 是 Apply 的 now。
//
// 过期时间从 now 起算，不从 At 起算。At 比 now 早时，从 now 起的 W + 2w 比“At 所在的桶滑出窗口”还晚，
// 键多活一会儿，没有害处；反过来不能缩短：计数的所有桶在一个 hash 里，用旧事件的时间缩短过期时间
// 会让同一个 hash 里新的桶跟着提前消失，而 PEXPIRE 给出 0 或负数会直接删键。
// At 比 now 晚时（调用方的钟和事件的钟有偏差），把多出来的这段加上，保证 At 所在的桶在窗口里时键还活着。
func (c *Counters) build(cl *call, op Op, nowMs int64) error {
	s := op.Spec
	if s.widthMs == 0 {
		return errors.New("spec was not built by NewSpec")
	}
	if op.Key == "" {
		return fmt.Errorf("%s: empty key", s.Name)
	}
	ms := nowMs
	if !op.At.IsZero() {
		ms = op.At.UnixMilli()
		if ms < 0 {
			return fmt.Errorf("%s: time %v is before the unix epoch", s.Name, op.At)
		}
	}
	ttl := s.ttlMs + max(0, ms-nowMs)
	cur := ms / s.widthMs
	// 所有键共用 {Key} 这个 hash tag，一次操作的键在 Cluster 上落在同一个槽里。
	base := c.prefix + s.Name + ":{" + op.Key + "}"
	switch s.Kind {
	case KindCount:
		if op.Incr < 0 {
			return fmt.Errorf("%s: negative incr %d", s.Name, op.Incr)
		}
		if op.Member != "" {
			return fmt.Errorf("%s: member is not allowed on a count", s.Name)
		}
		cl.script = countScript
		cl.keys = []string{base}
		cl.args = []any{op.Incr, cur, s.buckets, ttl}
	case KindDistinct:
		if op.Incr != 0 {
			return fmt.Errorf("%s: incr is not allowed on a distinct count", s.Name)
		}
		keys := make([]string, s.Buckets+1)
		buf := make([]byte, 0, len(base)+21)
		for i := range keys {
			buf = append(buf[:0], base...)
			buf = append(buf, ':')
			buf = strconv.AppendInt(buf, cur-int64(i), 10)
			keys[i] = string(buf)
		}
		cl.script = distinctScript
		cl.keys = keys
		writeOnly := "0"
		if op.WriteOnly && op.Member != "" {
			// 只写：只碰当前桶，不合并。没有成员的“只写”什么都不做，仍然按读处理（返回基数）。
			cl.keys = keys[:1]
			writeOnly = "1"
		}
		cl.args = []any{op.Member, ttl, writeOnly}
	default:
		return fmt.Errorf("%s: unknown kind %d", s.Name, s.Kind)
	}
	return nil
}

func isNoScript(err error) bool {
	return err != nil && redis.HasErrorPrefix(err, "NOSCRIPT")
}
