// Package list 是风控的黑、白、灰名单：回答一次请求的几个键（用户、设备、IP、收货地址）在不在名单上（设计文档 9a 第 4 节）。
//
// # 形状
//
// 真相在 MySQL 的 list_entry 表里。每个进程为每种名单在内存里放一个布隆过滤器，装着这种名单上
// 生效、没过期的 "<维度>:<值>"。三个过滤器放在一个不可变的快照里，用 atomic.Pointer 整个换掉：
//
//   - 过滤器答“一定不在”（绝大多数请求的绝大多数键）：这一步只是几次内存读，不碰库、不分配内存。
//   - 过滤器答“可能在”：先看进程里的短缓存（默认 10 秒，“在名单 X 上”和“不在名单上”都缓存），
//     没有再按唯一键查库确认（默认时限 15 毫秒，前面有熔断器）。同一个键同时有多个请求要确认时只查一次。
//   - 确认不了（库出错、超时、熔断器打开，缓存里也没有）：黑名单过滤器阳性按“在黑名单上”算，
//     白名单和灰名单过滤器阳性按“不在”算，结果带 Unconfirmed。IP 维度的黑名单阳性例外，也按“不在”算（Dim.failClosed）。两头都往严的方向偏：
//     代价是库坏的这段时间里，约千分之一（过滤器的误判率）的正常用户被当成黑名单。
//
// # 同步
//
// 所有游标都是数据库的时间，从不拿数据库的时间戳和进程的时钟比：两台机器的时钟不一样，
// 进程时钟快了会跳过行，慢了只是多读，但没有理由去赌这个。
//
//   - 全量重建（启动时的 Load，之后每 RebuildInterval 一次）：先读 NOW(3) 记作 T0，按主键分页扫描生效的行，
//     建一套新的过滤器，原子地换上去，再把增量游标设成 T0 - Overlap。定期重建是为了丢掉已经移除、
//     已经过期、换了名单类型的键留在过滤器里的位（布隆过滤器不能删除）。
//   - 增量（每 PollInterval 一次）：读 updated_at >= 游标的行，生效的加进对应的过滤器，读到的每个键都从确认缓存里删掉
//     （移除和改类型在下一次增量之后就生效，不用等缓存过期），游标前进到读到的最大 updated_at 减 Overlap。
//     为什么要减 Overlap 见 pollLocked。
//
// 第一次全量重建成功之前 Check 返回 ErrNotReady；之后同步失败继续用上一份快照，SyncAge 和指标给出它旧了多久。
package list

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/palemoky/oppenheimer/pkg/app"
	"github.com/palemoky/oppenheimer/pkg/bloom"
	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/worker"
)

// Dim 是名单的维度。
type Dim uint8

// 四个维度，值和 list_entry.dim 一致。
const (
	DimUser Dim = iota + 1
	DimDevice
	DimIP
	DimAddress
)

var dimNames = [...]string{DimUser: "user", DimDevice: "device", DimIP: "ip", DimAddress: "address"}

func (d Dim) valid() bool { return d >= DimUser && d <= DimAddress }

func (d Dim) String() string {
	if d.valid() {
		return dimNames[d]
	}
	return fmt.Sprintf("dim(%d)", uint8(d))
}

// ParseDim 把 user、device、ip、address 转成 Dim。
func ParseDim(s string) (Dim, error) {
	for d := DimUser; d <= DimAddress; d++ {
		if dimNames[d] == s {
			return d, nil
		}
	}
	return 0, fmt.Errorf("list: unknown dim %q", s)
}

// Type 是名单的类型。
type Type uint8

// 三种名单，值和 list_entry.list_type 一致。
const (
	Black Type = iota + 1
	White
	Grey
)

var typeNames = [...]string{Black: "black", White: "white", Grey: "grey"}

func (t Type) valid() bool { return t >= Black && t <= Grey }

func (t Type) String() string {
	if t.valid() {
		return typeNames[t]
	}
	return fmt.Sprintf("type(%d)", uint8(t))
}

// ParseType 把 black、white、grey 转成 Type。
func ParseType(s string) (Type, error) {
	for t := Black; t <= Grey; t++ {
		if typeNames[t] == s {
			return t, nil
		}
	}
	return 0, fmt.Errorf("list: unknown list type %q", s)
}

// MaxValueLen 是名单值的最大字节数（list_entry.value 是 VARCHAR(128)，这里按字节限制，更严）。
const MaxValueLen = 128

// Key 是一次请求的一个键。Value 为空表示这次请求没有这个维度的键，跳过。
type Key struct {
	Dim   Dim
	Value string
}

// Result 是 Check 的结果。
type Result struct {
	Black, White, Grey bool
	// Unconfirmed 表示至少有一个过滤器阳性没能确认，结果里按“黑算在（IP 维度除外）、白和灰算不在”处理了。
	Unconfirmed bool
	// BlackDim 是第一个命中黑名单的键的维度，没有命中时为 0。
	BlackDim Dim
}

// ErrNotReady 表示还没有成功做过一次全量加载。调用方把名单功能当作不可用。
var ErrNotReady = errors.New("list: not loaded yet")

// ErrInvalidKey 表示 Check 收到了不认识的维度（调用方写错了）。
var ErrInvalidKey = errors.New("list: invalid key")

// 默认值。
const (
	DefaultMinCapacity     = 100_000
	DefaultPollInterval    = time.Second
	DefaultOverlap         = 5 * time.Second
	DefaultRebuildInterval = 5 * time.Minute
	DefaultConfirmTTL      = 10 * time.Second
	DefaultConfirmTimeout  = 15 * time.Millisecond
	DefaultCacheSize       = 100_000

	// targetFPR 是过滤器的目标误判率：千分之一，每个键约 14.4 位，一百万个键约 1.8 MB。
	targetFPR = 0.001
	// pageSize 是同步时一页读多少行。
	pageSize = 5000
	// syncQueryTimeout 是同步时一条查询的时限。后台任务没有人在等，给得宽一些，但不能无限等。
	syncQueryTimeout = 10 * time.Second
	// breakerCooldown 是确认查询的熔断器打开之后多久放一个探测，和 mysqlx.GuardCooldown 一样取短：库回来之后最多晚这么久恢复。
	breakerCooldown = time.Second
)

// Config 是 Lists 的配置。零值字段用默认值。
type Config struct {
	DB     *sql.DB
	Logger *slog.Logger
	// MinCapacity 是每个过滤器按多少个键定大小的下限；实际按 max(MinCapacity, 2 × 这种名单生效的行数)。
	MinCapacity uint64
	// PollInterval 是增量同步的间隔，也是第一次加载失败之后重试的间隔。
	PollInterval time.Duration
	// Overlap 是增量游标往回留的时间，要比“写名单的事务从开始到提交”的最长时间长，见 pollLocked。
	Overlap time.Duration
	// RebuildInterval 是全量重建的间隔。
	RebuildInterval time.Duration
	// ConfirmTTL 是确认结果在进程里缓存多久。
	ConfirmTTL time.Duration
	// ConfirmTimeout 是一次确认查询的时限。它占在决策 20 毫秒的预算里。
	ConfirmTimeout time.Duration
	// CacheSize 是确认缓存最多放多少个键，满了随机淘汰一个（见 confirmCache）。
	CacheSize int
}

// snapshot 是三个过滤器。指针本身不变（整个快照被原子地换掉），过滤器里的位只增不减。
type snapshot struct {
	filters [3]*bloom.Filter // 下标是 Type - 1
}

func (s *snapshot) filter(t Type) *bloom.Filter { return s.filters[t-1] }

// Lists 是名单的进程内副本。并发安全。
type Lists struct {
	db     *sql.DB
	logger *slog.Logger

	minCapacity                       uint64
	pollInterval, overlap, rebuildInt time.Duration
	confirmTTL, confirmTimeout        time.Duration

	snap atomic.Pointer[snapshot]

	// syncMu 让全量重建和增量同步一次只跑一个：重建换快照、把游标拨回 T0 - Overlap，
	// 和增量往快照里加键、推进游标不能交错。
	syncMu sync.Mutex
	// cursor 是增量同步的游标（数据库时间），syncMu 保护。
	cursor time.Time
	// lastSync、lastRebuild 是上一次成功的同步、全量重建的时刻（进程时钟的 UnixNano，只拿来算“多久以前”）。
	lastSync, lastRebuild atomic.Int64
	created               time.Time

	cache   *confirmCache
	breaker *breaker.Breaker
	// lookup 是确认查询，测试换成会挂住的版本；queries 数它被调用了多少次。
	lookup  func(ctx context.Context, k cacheKey) (entryState, error)
	queries atomic.Int64

	// afterScan 是测试钩子：全量重建扫描完、换快照之前调用。
	afterScan func()
	// now 是进程时钟，测试可以换。
	now func() time.Time

	loop *worker.Loop
}

// New 建一个还没有加载的 Lists。调用方接着调用 Load，并把 Component 交给 app 运行。
func New(cfg Config) (*Lists, error) {
	if cfg.DB == nil {
		return nil, errors.New("list: DB is required")
	}
	return newLists(cfg)
}

// newLists 不要求 DB，给不碰库的基准测试用。
func newLists(cfg Config) (*Lists, error) {
	if cfg.MinCapacity == 0 {
		cfg.MinCapacity = DefaultMinCapacity
	}
	logger := cmp.Or(cfg.Logger, slog.Default())
	l := &Lists{
		db:             cfg.DB,
		logger:         logger,
		minCapacity:    cfg.MinCapacity,
		pollInterval:   cmp.Or(cfg.PollInterval, DefaultPollInterval),
		overlap:        cmp.Or(cfg.Overlap, DefaultOverlap),
		rebuildInt:     cmp.Or(cfg.RebuildInterval, DefaultRebuildInterval),
		confirmTTL:     cmp.Or(cfg.ConfirmTTL, DefaultConfirmTTL),
		confirmTimeout: cmp.Or(cfg.ConfirmTimeout, DefaultConfirmTimeout),
		cache:          newConfirmCache(cmp.Or(cfg.CacheSize, DefaultCacheSize)),
		now:            time.Now,
	}
	l.created = l.now()
	l.lookup = l.queryEntry
	l.breaker = breaker.New(breaker.Config{
		Name:     "risk-list-confirm",
		Cooldown: breakerCooldown,
		// 只数次数的话，库停顿一下、当时在途的几个确认一起超时，熔断器就打开一个冷却期：这段时间里
		// 过滤器报阳性的键都确认不了，黑名单的假阳性按命中算，正常用户被拦。要失败持续半秒才算库坏了。
		MinFailureSpan: breakerCooldown / 2,
		OnChange: func(name string, from, to breaker.State) {
			logger.Warn("list confirm breaker changed", "breaker", name, "from", from.String(), "to", to.String())
		},
	})
	loop, err := worker.New(worker.Config{
		Name:       "risk-list-sync",
		Interval:   l.pollInterval,
		Logger:     logger,
		RunOnStart: true,
	}, l.round)
	if err != nil {
		return nil, fmt.Errorf("list: %w", err)
	}
	l.loop = loop
	return l, nil
}

// Load 做一次全量加载。main 在启动时调用它，失败了不挡启动：Component 会每 PollInterval 重试，
// 在那之前 Check 返回 ErrNotReady。
func (l *Lists) Load(ctx context.Context) error {
	l.syncMu.Lock()
	defer l.syncMu.Unlock()
	return l.rebuildLocked(ctx)
}

// Component 返回后台同步的组件：没加载成功时重试全量加载，之后每 PollInterval 增量同步一次，
// 每 RebuildInterval 全量重建一次。两者在同一个循环里，不会同时跑。
func (l *Lists) Component() app.Component { return &component{Loop: l.loop, l: l} }

// SyncAge 返回离上一次成功同步（增量或全量）过了多久。从没成功过时返回离 New 过了多久。
func (l *Lists) SyncAge() time.Duration {
	last := l.lastSync.Load()
	if last == 0 {
		return l.now().Sub(l.created)
	}
	return time.Duration(l.now().UnixNano() - last)
}

// Check 返回 keys 在不在三种名单上。now 是判断 expire_at 用的时刻（决策的时刻）。
//
// 所有键都不在任何过滤器里时（绝大多数请求）不碰库、不分配内存。所有键都为空时返回零值。
func (l *Lists) Check(ctx context.Context, now time.Time, keys []Key) (Result, error) {
	var res Result
	snap := l.snap.Load()
	if snap == nil {
		return res, ErrNotReady
	}
	// 过滤器里的键是 "<维度数字>:<值>"。在栈上拼，不分配。
	var buf [2 + MaxValueLen]byte
	for _, k := range keys {
		if k.Value == "" {
			continue
		}
		if !k.Dim.valid() {
			return Result{}, fmt.Errorf("%w: dim %d", ErrInvalidKey, k.Dim)
		}
		if len(k.Value) > MaxValueLen {
			// 名单里放不下这么长的值，一定不在。
			continue
		}
		b := encodeKey(&buf, k.Dim, k.Value)
		var pos [3]bool
		positive := false
		for t := Black; t <= Grey; t++ {
			if snap.filter(t).Test(b) {
				pos[t-1], positive = true, true
			}
		}
		if !positive {
			continue
		}
		st, ok := l.confirm(ctx, cacheKey{k.Dim, k.Value})
		if !ok {
			// 确认不了：黑名单阳性按在，白、灰按不在。IP 除外，它的黑名单阳性也按不在（见 failClosed）。
			res.Unconfirmed = true
			if pos[Black-1] && k.Dim.failClosed() {
				res.mark(Black, k.Dim)
			}
			continue
		}
		// 确认了就以库里的为准：行现在的类型是哪种就算哪种。过滤器阳性只是“值得去查”的信号，
		// 换过类型的行在旧类型的过滤器里留着位，查出来的是新类型，旧类型自然不算。
		if st.listedAt(now) {
			res.mark(st.typ, k.Dim)
		}
	}
	return res, nil
}

// failClosed 回答这个维度的黑名单阳性在确认不了时算不算命中。只有 IP 不算（主人 2026-12-21 定的，ADR-0076）：
// 一个 IP 后面可能是一整个运营商出口的用户，假阳性碰上库不可用会把他们一起拦；用户、设备、地址一个键只对着一个人。
// 代价是库不可用的那一段 IP 黑名单失效（真在名单上的和假阳性在进程里分不出来）。按 IP 的频控计数在 Redis 里，
// 不靠这个库，仍然在；决策带 degraded，能从留痕里数出这段时间放过了多少。
func (d Dim) failClosed() bool { return d != DimIP }

func (r *Result) mark(t Type, d Dim) {
	switch t {
	case Black:
		if !r.Black {
			r.Black, r.BlackDim = true, d
		}
	case White:
		r.White = true
	case Grey:
		r.Grey = true
	}
}

// encodeKey 把 (dim, value) 拼成过滤器里的键，写在 buf 里。调用方保证 len(value) <= MaxValueLen。
func encodeKey(buf *[2 + MaxValueLen]byte, d Dim, value string) []byte {
	buf[0] = '0' + byte(d)
	buf[1] = ':'
	n := copy(buf[2:], value)
	return buf[:2+n]
}

// component 把同步循环包成 app.Component，顺带在运行期间登记同步延迟的指标。
type component struct {
	*worker.Loop
	l *Lists
}

func (c *component) Start(ctx context.Context) error {
	unregister, err := observeSyncAge(c.l)
	if err != nil {
		return fmt.Errorf("list: register sync age gauge: %w", err)
	}
	defer unregister()
	return c.Loop.Start(ctx)
}

// round 是同步循环的一轮：还没加载成功或者到了重建的时间就全量重建，否则增量同步。
func (l *Lists) round(ctx context.Context) error {
	l.syncMu.Lock()
	defer l.syncMu.Unlock()
	last := l.lastRebuild.Load()
	if l.snap.Load() == nil || last == 0 || l.now().UnixNano()-last >= int64(l.rebuildInt) {
		return l.rebuildLocked(ctx)
	}
	return l.pollLocked(ctx)
}
