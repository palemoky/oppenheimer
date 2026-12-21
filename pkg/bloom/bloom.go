// Package bloom 是一个并发安全、只增不删的布隆过滤器，放在风控黑白灰名单的精确查询前面。
//
// # 它保证什么
//
// 布隆过滤器回答“这个键在不在集合里”，只会错在一个方向：
//
//   - 不会漏判：加进去的键一定测出 true。所以 Test 返回 false 时可以直接跳过数据库查询。
//   - 可能误判：没加过的键有概率 p 测出 true。所以 Test 返回 true 时必须再去数据库确认，
//     p 只决定有多少次“白查一趟”，不影响结果是否正确。
//
// 名单上的键是少数，绝大多数请求的用户、设备、IP 都不在名单上，过滤器把这部分请求的数据库查询挡掉。
//
// # 怎么定大小
//
// 预计放 n 个键、目标误判率 p 时，最省空间的位数 m 和哈希个数 k 是：
//
//	m = -n·ln p / (ln 2)²   （每个键约 1.44·log2(1/p) 位：p=1% 时 9.59 位，p=0.1% 时 14.4 位）
//	k = (m/n)·ln 2          （此时恰好一半的位是 1，误判率最低）
//
// 推导：放进 n 个键后某一位仍是 0 的概率约为 e^(-kn/m)，误判要求 k 个位都是 1，
// 所以误判率是 (1 - e^(-kn/m))^k，对 k 求极小值得到上面两式。k 取整后实际误判率和 p 略有出入。
//
// m 向上取到 64 的倍数（一个 uint64 字），而不是 2 的幂：取 2 的幂最坏要多花将近一倍的内存，
// 换来的只是用掩码代替一次乘法，不值得。位下标用“乘后取高位”从 64 位哈希映射到 [0, m)，见 index。
//
// # 为什么一次哈希就够（双重哈希）
//
// 朴素做法是 k 个独立的哈希函数，每个键要算 k 次。Kirsch 和 Mitzenmacher（2006）证明，
// 用两个哈希 h1、h2 组合出 g_i = h1 + i·h2（i = 0..k-1）当作 k 个位置，渐近误判率和 k 个独立哈希一样。
// 这里只算一次 64 位的 hash/maphash，h1 是它本身，h2 是它经过一个双射混合函数（splitmix64 的收尾步骤）
// 后的值，所以每个键只扫一遍。两个键的 h1 相同时 k 个位置全部相同，但这个概率是 2^-64 量级，可以忽略。
//
// h2 强制为奇数：h2 = 0 时 k 个位置退化成同一个，等于 k=1，误判率会高出几个数量级。
// 奇数保证 h2 ≠ 0；而且奇数和 2^64 互素，g_i 在 2^64 的环上 k 个值两两不同。
//
// 哈希用 hash/maphash，每个过滤器一个随机种子：过滤器从不落盘，不需要跨进程稳定的哈希；
// 随机种子还让外部没法构造专门撞同一批位的键。代价是同一组键在两个过滤器里的误判不一样，测试不能逐位复现。
//
// # 为什么不能删除，调用方怎么办
//
// 一个位可能被好几个键共用，把某个键的 k 个位清零会让共用这些位的其他键测出 false，违反“不会漏判”。
// （计数布隆过滤器用计数器代替位来支持删除，内存要乘 4 到 8 倍。）所以本包只增不删，调用方：
//
//   - 定期从数据库全量重建一个新的过滤器，原子地换掉旧的。被移出名单的键在下次重建前仍会测出 true，
//     这只多了一次数据库确认，结果仍然正确。
//   - 增量加入新上名单的键（后台协程 Add），让新键不用等到下次重建。
//   - 正结果一律到数据库确认，所以过滤器里多出来的键只影响性能，不影响正确性。
//
// # 放超了会怎样
//
// 放进去的键超过 n 时不会出错，也不会漏判，只是 1 的比例上升、误判率按 (1 - e^(-kN/m))^k 增长：
// p=1% 的过滤器放到 3n 时误判率约 43%，过滤器基本失去作用，数据库查询量回到没有它时的水平。
// EstimatedFPR 用当前 1 的比例估计实际误判率，调用方据此报警或提前重建一个更大的过滤器。
//
// # 并发
//
// 位数组是 []atomic.Uint64，Add 用原子 Or 置位，Test 用原子 Load 读，不加锁：
// 风控的每个请求都要测几次，一把锁会让所有请求在这里排队。
// 一个键的 Add 返回之后，它的 k 个位都已经置 1，位只会从 0 变 1，所以之后的 Test 永远返回 true；
// 与 Add 同时进行的 Test 可能看到只置了一部分位，返回 true 或 false 都有可能。
package bloom

import (
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"sync/atomic"
)

const (
	// MaxK 是哈希个数的上限。p 再小 k 也只到二十几，超过这个数多半是参数写错了。
	MaxK = 64
	// MaxBits 是位数的上限（2^36 位，8 GiB），挡住 n、p 写错时一次申请巨量内存。
	MaxBits = 1 << 36
)

// ErrInvalidArgument 是参数不合法时返回的错误。
var ErrInvalidArgument = errors.New("bloom: invalid argument")

// Filter 是布隆过滤器。Add 和 Test 可以并发调用。零值不可用，用 New 或 NewWithSize 创建。
type Filter struct {
	words []atomic.Uint64
	// m 是位数，等于 len(words)*64。
	m     uint64
	k     uint64
	seed  maphash.Seed
	added atomic.Uint64
}

// New 返回一个为 n 个键、目标误判率 p 定好大小的过滤器。要求 n > 0、0 < p < 1。
func New(n uint64, p float64) (*Filter, error) {
	if n == 0 {
		return nil, fmt.Errorf("%w: n must be positive", ErrInvalidArgument)
	}
	// 写成 !(0 < p < 1) 顺带挡掉 NaN。
	if !(p > 0 && p < 1) {
		return nil, fmt.Errorf("%w: p = %v, want 0 < p < 1", ErrInvalidArgument, p)
	}
	m, k := OptimalSize(n, p)
	if m > MaxBits {
		return nil, fmt.Errorf("%w: n = %d, p = %v needs %.0f bits, more than %d", ErrInvalidArgument, n, p, m, uint64(MaxBits))
	}
	return NewWithSize(uint64(m), k)
}

// OptimalSize 返回 n 个键、目标误判率 p 时的最优位数（还没取到 64 的倍数；用 float64 以免溢出）和哈希个数。
// 不校验参数，New 在调用前校验。
func OptimalSize(n uint64, p float64) (m float64, k int) {
	m = math.Ceil(-float64(n) * math.Log(p) / (math.Ln2 * math.Ln2))
	k = int(math.Round(m / float64(n) * math.Ln2))
	return m, min(max(k, 1), MaxK)
}

// NewWithSize 返回一个 m 位、k 个哈希的过滤器。m 向上取到 64 的倍数。
func NewWithSize(m uint64, k int) (*Filter, error) {
	if m == 0 || m > MaxBits {
		return nil, fmt.Errorf("%w: bits = %d, want 1..%d", ErrInvalidArgument, m, uint64(MaxBits))
	}
	if k < 1 || k > MaxK {
		return nil, fmt.Errorf("%w: k = %d, want 1..%d", ErrInvalidArgument, k, MaxK)
	}
	nw := (m + 63) / 64
	return &Filter{
		words: make([]atomic.Uint64, nw),
		m:     nw * 64,
		k:     uint64(k),
		seed:  maphash.MakeSeed(),
	}, nil
}

// Add 把 key 加进过滤器。返回后 Test(key) 永远是 true。
func (f *Filter) Add(key []byte) { f.add(maphash.Bytes(f.seed, key)) }

// AddString 同 Add，不做 []byte 转换，不分配内存。
func (f *Filter) AddString(key string) { f.add(maphash.String(f.seed, key)) }

// Test 返回 key 是否可能在过滤器里。false 表示一定不在；true 表示可能在，要到数据库确认。
func (f *Filter) Test(key []byte) bool { return f.test(maphash.Bytes(f.seed, key)) }

// TestString 同 Test，不做 []byte 转换，不分配内存。
func (f *Filter) TestString(key string) bool { return f.test(maphash.String(f.seed, key)) }

func (f *Filter) add(h uint64) {
	h1, h2 := h, secondHash(h)
	for i := range f.k {
		pos := f.index(h1 + i*h2)
		mask := uint64(1) << (pos & 63)
		w := &f.words[pos>>6]
		// 先读一次：重建后的增量 Add 大多是已有的键、位早就是 1，跳过写可以免得这个缓存行
		// 在多个核之间来回失效，拖慢同时在读它的 Test。
		if w.Load()&mask == 0 {
			w.Or(mask)
		}
	}
	f.added.Add(1)
}

func (f *Filter) test(h uint64) bool {
	h1, h2 := h, secondHash(h)
	for i := range f.k {
		pos := f.index(h1 + i*h2)
		// 碰到第一个 0 就返回：不在集合里的键（绝大多数请求）平均只看一两个位。
		if f.words[pos>>6].Load()&(uint64(1)<<(pos&63)) == 0 {
			return false
		}
	}
	return true
}

// index 把 64 位的 g 映射到 [0, m)。
//
// 用“乘后取高位”（Lemire 的 fastrange）：(g·m) >> 64。三种做法的比较：
//   - 取模 g % m：一次除法，比乘法慢几倍；偏差是 m/2^64，可以忽略。
//   - 掩码 g & (m-1)：最快，但要求 m 是 2 的幂，内存最多浪费近一倍；而且只用到 g 的低位。
//   - 乘后取高位：一次乘法，任意 m 都行，偏差和取模一样是 m/2^64 量级。它用的是 g 的高位，
//     g_i = h1 + i·h2 的加法进位正好把低位的变化带到高位，所以不吃亏。
func (f *Filter) index(g uint64) uint64 {
	hi, _ := bits.Mul64(g, f.m)
	return hi
}

// secondHash 从 h1 派生 h2：splitmix64 的收尾混合（双射），再强制为奇数，保证 h2 ≠ 0。
func secondHash(h uint64) uint64 {
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h | 1
}

// Bits 返回位数 m（已取到 64 的倍数）。
func (f *Filter) Bits() uint64 { return f.m }

// K 返回哈希个数。
func (f *Filter) K() int { return int(f.k) } //nolint:gosec // NewWithSize 保证 k 不超过 MaxK

// Added 返回 Add 被调用的次数。重复加同一个键也算，所以它是实际键数的上界。
func (f *Filter) Added() uint64 { return f.added.Load() }

// FillRatio 返回置 1 的位所占的比例。要扫一遍整个位数组（1M 键、0.1% 时约 1.8 MB），
// 适合指标采集时调用，不要放在请求路径上。并发 Add 时结果是近似值。
func (f *Filter) FillRatio() float64 {
	var ones int
	for i := range f.words {
		ones += bits.OnesCount64(f.words[i].Load())
	}
	return float64(ones) / float64(f.m)
}

// EstimatedFPR 用当前 1 的比例估计误判率：一个不在集合里的键要 k 个位都碰上 1，概率约 FillRatio^k。
// 它不依赖 Added（重复加的键不会让位变多），比用 n 套公式更贴近实际。
// 超过定大小时的目标 p 很多（比如 2 倍以上）说明放超了，该报警或换一个更大的过滤器。
func (f *Filter) EstimatedFPR() float64 {
	return math.Pow(f.FillRatio(), float64(f.k))
}
