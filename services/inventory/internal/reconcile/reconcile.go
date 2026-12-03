// Package reconcile 是库存闸门（Redis）与 MySQL 的对账任务，见设计文档 6.6。
//
// 稳定状态下每个 SKU 满足：
//
//	Redis: avail + held  ==  MySQL: available + reserved
//
// 两边都是“还没卖掉的数量”。受理（Hold）、预占、释放、归还都只在一侧内部挪动数量，
// 两边各自不变；只有支付确认让 MySQL 一侧先减少，随后的结清（Settle）让 Redis 一侧减少同样的数量。
//
// 偏差 d = (avail + held) - (available + reserved)。读 Redis 和读 MySQL 不是同一时刻，
// 夹在两次读之间的确认或结清会让这一轮看到一个瞬时的 d，所以单轮的 d 不能作为修正的依据：
// 同一个 SKU 连续若干轮（默认 3）得到相同的非零 d 才认定为真实偏差，用增量修正 avail。
package reconcile

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/palemoky/oppenheimer/pkg/stockgate"
	"github.com/palemoky/oppenheimer/pkg/worker"
	"github.com/palemoky/oppenheimer/services/inventory/internal/store"
)

// 默认值，对应配置 GATE_RECONCILE_INTERVAL 和 GATE_RECONCILE_ROUNDS。
const (
	DefaultInterval = 5 * time.Second
	DefaultRounds   = 3
)

// gateGrace 是闸门出过错之后不认偏差的时间。闸门读不到、写不进去的那段时间里，别的写入（支付确认之后的结清、
// 释放）也在失败、在各自的消费者里重试：MySQL 一侧已经改了而闸门一侧还没有，这时看到的偏差是在途的操作，不是漏掉的。
// 闸门恢复之后要等这些重试落下来再开始数轮次，否则对账先按偏差修一次、重试落下来之后再反向修一次
// （2026-11-30 闸门内存写满的实验里 4 个 SKU 就是这样来回各修了一次，阶段 4 计划的 T4）。
// 要比消费者重试等待的上限（kafkax 的 RetryMax，默认 5 秒）长出几倍。
// 代价：闸门故障切换丢了预扣时（偏差是真的，方向和在途的结清一样，分不出来），修正也晚这么久，
// 多放的窗口从“切换后约 15 秒”变成约 45 秒。
const gateGrace = 30 * time.Second

// skuTimeout 是对账一个 SKU（读 Redis、读 MySQL、必要时修正）的时限。
// 一个 SKU 卡住不应拖住整轮，更不应拖住停止流程。
const skuTimeout = 2 * time.Second

// Config 是对账任务的配置。
type Config struct {
	// Interval 是两轮之间的间隔，<= 0 时取 DefaultInterval。
	Interval time.Duration
	// Rounds 是认定偏差为真实偏差所需的连续轮数，<= 0 时取 DefaultRounds。
	Rounds int
	// Logger 为 nil 时用 slog.Default()。
	Logger *slog.Logger
}

// Reconciler 执行对账。Round 不能并发调用（worker.Loop 保证同一时刻只有一轮）。
type Reconciler struct {
	gate     *stockgate.Gate
	store    *store.Store
	logger   *slog.Logger
	interval time.Duration
	rounds   int
	now      func() time.Time

	// streaks 记录每个 SKU 最近连续几轮得到的同一个非零偏差。
	streaks map[int64]streak
	// lastEnd 是上一轮结束的时刻，用来发现“中间有轮次没跑”（见 Round）。
	lastEnd time.Time
	// gateTrouble 是最近一次闸门的调用失败的时刻，零值表示没有失败过（见 gateGrace）。
	gateTrouble time.Time
}

type streak struct {
	d int64
	n int
}

// New 返回一个对账器。
func New(gate *stockgate.Gate, st *store.Store, cfg Config) *Reconciler {
	r := &Reconciler{
		gate:     gate,
		store:    st,
		logger:   cfg.Logger,
		interval: cfg.Interval,
		rounds:   cfg.Rounds,
		now:      time.Now,
		streaks:  map[int64]streak{},
	}
	if r.logger == nil {
		r.logger = slog.Default()
	}
	if r.interval <= 0 {
		r.interval = DefaultInterval
	}
	if r.rounds <= 0 {
		r.rounds = DefaultRounds
	}
	return r
}

// NewLoop 把对账器包装成周期任务组件（实现 app.Component）。
//
// 多个实例同时对账会对同一个偏差各修一次（修正是增量，两次就是两倍），
// 所以部署多副本时要配 Guard（分布式锁的 Leader）。锁在持有者卡顿超过 TTL 时可能短暂双主，
// 这时最坏是多修一次；修正有上下限，多修的部分会在之后几轮被反向修回。
func NewLoop(r *Reconciler, guard worker.Guard) (*worker.Loop, error) {
	return worker.New(worker.Config{
		Name:     "gate-reconcile",
		Interval: r.interval,
		Logger:   r.logger,
		Guard:    guard,
	}, r.Round)
}

// Round 执行一轮对账：遍历闸门里已装载的 SKU，逐个比较并在需要时修正。
// 单个 SKU 失败不影响其他 SKU，所有失败合并返回。
func (r *Reconciler) Round(ctx context.Context) error {
	// “连续”指相邻的轮次。如果上一轮结束到现在远超间隔（失去 leader 一段时间后又拿回来、进程长时间停顿），
	// 中间发生过什么不得而知，旧的计数不能和这一轮拼成“连续”。从上一轮结束算起而不是开始：
	// worker.Loop 的间隔就是从结束算的，一轮本身跑得慢（SKU 多）不应被当成跳过了轮次。
	if !r.lastEnd.IsZero() && r.now().Sub(r.lastEnd) > 2*r.interval {
		clear(r.streaks)
	}
	defer func() { r.lastEnd = r.now() }()

	skus, err := r.gate.SKUs(ctx)
	if err != nil {
		r.gateTrouble = r.now()
		return fmt.Errorf("reconcile: %w", err)
	}

	next := make(map[int64]streak, len(r.streaks))
	var errs []error
	for _, sku := range skus {
		if err := r.check(ctx, sku, next); err != nil {
			errs = append(errs, err)
		}
	}
	// 只保留这一轮仍有偏差的 SKU：偏差消失、SKU 不再装载、读取失败的，计数都从头开始。
	// 读取失败也清零，是因为这一轮没有观测，下一轮和上一轮已经不相邻。
	r.streaks = next
	return errors.Join(errs...)
}

// check 对账一个 SKU，把仍需跟踪的偏差写进 next。
func (r *Reconciler) check(ctx context.Context, sku int64, next map[int64]streak) error {
	ctx, cancel := context.WithTimeout(ctx, skuTimeout)
	defer cancel()

	// 先读 Redis 再读 MySQL，两次读挨在一起，尽量缩小中间能插进操作的窗口。
	gs, loaded, err := r.gate.Stock(ctx, sku)
	if err != nil {
		r.gateTrouble = r.now()
		return fmt.Errorf("reconcile sku %d: %w", sku, err)
	}
	if !loaded {
		// 在 SKUs 和这里之间被删掉了（只有人工清理会这样），下一轮自然不会再看到。
		return nil
	}
	ms, found, err := r.store.GetStock(ctx, sku)
	if err != nil {
		return fmt.Errorf("reconcile sku %d: %w", sku, err)
	}
	if !found {
		// 闸门里有而 MySQL 里没有：MySQL 是事实来源，这个 SKU 要么被删了，要么闸门被写错了。
		// 不知道该修成什么，交给人。它的 avail 不会让 MySQL 超卖（Reserve 会报 SKU 不存在）。
		r.logger.ErrorContext(ctx, "sku in stock gate but not in mysql", "sku_id", sku,
			"gate_avail", gs.Avail, "gate_held", gs.Held)
		return nil
	}

	// 闸门里可放行数量的上限。MySQL 的真实可售数（含未应用的增量，见 store.GetStock）在超卖时是负数：
	// 闸门放行的数量超过了 MySQL 里有的（ADR-0018 之后 MySQL 不再当场拒绝）。闸门的数量不能为负，
	// 上限取 0。这正是最需要对账起作用的时候：偏差为正，下面的修正会把闸门收到 0，不再继续卖。
	// 直接把负数传给闸门的话它会报参数错误，对账反而在超卖时失效。
	maxAvail := max(ms.Available, 0)

	if gs.Limit != ms.PurchaseLimit {
		// 限购数量是配置，以 MySQL 为准。订单服务只在 SKU 未装载时才触发装载，
		// 之后在 MySQL 里改了限购，要靠这里同步过去。Load 对已装载的 SKU 只更新限购、不动数量。
		if _, err := r.gate.Load(ctx, sku, maxAvail, ms.PurchaseLimit); err != nil {
			r.gateTrouble = r.now()
			return fmt.Errorf("reconcile sku %d: sync purchase limit: %w", sku, err)
		}
		r.logger.InfoContext(ctx, "purchase limit synced to stock gate",
			"sku_id", sku, "from", gs.Limit, "to", ms.PurchaseLimit)
	}

	d := (gs.Avail + gs.Held) - (ms.Available + ms.Reserved)
	if d == 0 {
		return nil
	}
	if !r.gateTrouble.IsZero() && r.now().Sub(r.gateTrouble) < gateGrace {
		// 闸门刚出过错：这个偏差多半是在途的操作，不计轮数（不写进 next，之前数的也作废）。
		r.logger.DebugContext(ctx, "stock gate deviation ignored, gate was failing recently", "sku_id", sku, "deviation", d)
		return nil
	}
	s := r.streaks[sku]
	if s.d == d {
		s.n++
	} else {
		// 偏差的值变了，说明两边还在变化，之前的观测不能证明这是稳定的偏差，重新计数。
		s = streak{d: d, n: 1}
	}
	if s.n < r.rounds {
		next[sku] = s
		r.logger.DebugContext(ctx, "stock gate deviation observed", "sku_id", sku, "deviation", d, "rounds", s.n)
		return nil
	}

	// 连续 rounds 轮得到同一个 d，认定为真实偏差。修正后不再记入 next：
	// 修正如果没有完全消除偏差（被上限截住），下一轮重新从 1 开始数，而不是每轮都修。
	after, ok, err := r.gate.Adjust(ctx, sku, -d, maxAvail)
	if err != nil {
		// 没修成：闸门不接受写入（内存写满时读得到、写不进），这时别的写入也在失败，偏差不可信。
		// 不保留计数，等闸门恢复、过了 gateGrace 之后重新数。也不计入 drifts：没有确认它是真的。
		r.gateTrouble = r.now()
		return fmt.Errorf("reconcile sku %d: %w", sku, err)
	}
	drifts.Add(ctx, 1)
	if !ok {
		return nil
	}
	attrs := []any{
		"sku_id", sku, "deviation", d, "rounds", s.n,
		"avail_before", gs.Avail, "avail_after", after, "held", gs.Held,
		"mysql_available", ms.Available, "mysql_reserved", ms.Reserved,
	}
	if after == gs.Avail {
		// 被上限（MySQL 的 available）或下限 0 截住，什么都没改。典型场景是 Redis 丢数据后，
		// 在途订单的占用没了而 MySQL 还有预占：偏差真实存在，但不能把 avail 调得比 available 大，
		// 要等这些订单结束。只是持续存在，不是新发生的错误，所以记 warn。
		r.logger.WarnContext(ctx, "stock gate deviation persists, correction capped", attrs...)
		return nil
	}
	repairs.Add(ctx, 1)
	r.logger.ErrorContext(ctx, "stock gate deviation corrected", attrs...)
	return nil
}
