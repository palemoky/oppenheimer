// Package apply 是把库存增量合并进 sku_stock 的后台任务，见设计文档 1d 第 3 节、ADR-0018。
//
// 预占、确认、释放只往 stock_pending 里记增量；这里周期性地取一批、按 SKU 合并、更新 sku_stock。
// 合并和“恰好一次”都在 store.ApplyPending 的一个事务里，本包只管节奏、卡住的 SKU 和日志。
package apply

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/worker"
	"github.com/palemoky/oppenheimer/services/inventory/internal/store"
)

// 默认值，对应配置 STOCK_APPLY_INTERVAL 和 STOCK_APPLY_BATCH。
const (
	// DefaultInterval 是没有积压时两轮之间的间隔，也就是 sku_stock 平时落后的量级。
	// 有积压时一轮里连着做，不等这个间隔。
	DefaultInterval = 20 * time.Millisecond
	// DefaultBatch 是一个事务最多应用的增量行数。一批的行在事务里是锁住的，太大会让事务变长；
	// 太小则合并的倍数低。1000 行的一批在本机约几毫秒（取行的扫描有上界，不等队尾新来的插入，见 store.ApplyPending）。
	DefaultBatch = 1000
	// DefaultStuckRetry 是多久重试一次卡住的 SKU。卡住要靠人修数据，不值得每轮都试。
	DefaultStuckRetry = time.Second
)

// roundTimeout 是一轮的时限。一轮最多做 maxBatchesPerRound 个事务。
const (
	batchTimeout       = 5 * time.Second
	maxBatchesPerRound = 100
	// summaryInterval 是汇总日志的最小间隔。
	summaryInterval = 10 * time.Second
	// backlogEvery 是多久数一次 stock_pending 的行数（给 inventory.stock_pending.backlog 用）。
	// 空闲时一轮只隔 Interval（默认 20 毫秒），有积压时一轮接一轮，每轮都数太频繁。
	backlogEvery = 5 * time.Second
	// backlogTimeout 是数一次的时限。
	backlogTimeout = time.Second
	// backlogStale 是行数多久没更新就不再上报：应用者卡在一批里出不来，或者一直数不出来。
	backlogStale = 4 * backlogEvery
)

// Config 是 Applier 的配置，零值取默认。
type Config struct {
	Interval   time.Duration
	Batch      int
	StuckRetry time.Duration
	Logger     *slog.Logger
	// Now 是时钟，默认 time.Now。
	Now func() time.Time
}

// Applier 执行应用。Round 和 Drain 不能并发调用（worker.Loop 保证同一时刻只有一轮）。
//
// 多个实例各跑一个 Applier 是安全的，不需要 leader 锁：store.ApplyPending 靠增量行上的行锁互斥，
// 后到的等先到的提交，之后读到的是剩下的行。所以它也不依赖 Redis：闸门不可用时计数照常更新。
type Applier struct {
	store      *store.Store
	logger     *slog.Logger
	interval   time.Duration
	batch      int
	stuckRetry time.Duration
	now        func() time.Time

	// stuck 是已知卡住的 SKU 和原因。平时的轮次绕开它们，否则它们留在表头的增量会把每一批占满，
	// 别的 SKU 就再也轮不到了。每隔 stuckRetry 带上它们试一次，数据被修好后自动恢复。
	stuck     map[int64]string
	lastRetry time.Time

	// 汇总日志的累计值。
	sinceSummary summary
	lastSummary  time.Time

	// backlog 是最近一次数到的 stock_pending 行数（refreshBacklog），从没数到过时为 nil。
	// Round 写，导出指标的 goroutine 读。lastBacklog 是上次去数的时刻（不论成败），backlogFailing 表示上次没数出来，
	// 这两个只在 Round 里读写。
	backlog        atomic.Pointer[backlogSample]
	lastBacklog    time.Time
	backlogFailing bool
}

// backlogSample 是某一时刻 stock_pending 的行数。
type backlogSample struct {
	rows int64
	// at 是数到它的时刻（应用者的时钟）。
	at time.Time
}

type summary struct {
	rows, skuUpdates, batches int
	// deferred 是 SKU 被推迟的次数，deadlocks 是和别的应用者死锁后重试的次数。
	deferred, deadlocks int
	maxAge              time.Duration
}

// New 返回 Applier。
func New(st *store.Store, cfg Config) (*Applier, error) {
	a := &Applier{
		store:      st,
		logger:     cfg.Logger,
		interval:   cfg.Interval,
		batch:      cfg.Batch,
		stuckRetry: cfg.StuckRetry,
		now:        cfg.Now,
		stuck:      map[int64]string{},
	}
	if a.logger == nil {
		a.logger = slog.Default()
	}
	if a.interval <= 0 {
		a.interval = DefaultInterval
	}
	if a.batch == 0 {
		a.batch = DefaultBatch
	}
	if a.batch < 0 || a.batch > store.MaxApplyBatch {
		return nil, fmt.Errorf("apply: batch %d, want 1..%d", a.batch, store.MaxApplyBatch)
	}
	if a.stuckRetry <= 0 {
		a.stuckRetry = DefaultStuckRetry
	}
	if a.now == nil {
		a.now = time.Now
	}
	return a, nil
}

// NewLoop 把 Applier 包装成周期任务组件（实现 app.Component）。
func NewLoop(a *Applier) (*worker.Loop, error) {
	return worker.New(worker.Config{
		Name:       "stock-apply",
		Interval:   a.interval,
		Logger:     a.logger,
		RunOnStart: true,
	}, a.Round)
}

// Round 应用到没有积压为止（最多 maxBatchesPerRound 批，留出响应停止的机会）。
//
// 每一批之前顺带看一眼要不要数一次积压的行数（refreshBacklog），它不影响这一轮。
func (a *Applier) Round(ctx context.Context) error {
	for range maxBatchesPerRound {
		a.refreshBacklog(ctx)
		more, err := a.once(ctx)
		if err != nil {
			return err
		}
		if !more {
			break
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	a.maybeLogSummary(ctx)
	return nil
}

// Drain 一直应用到 stock_pending 里除了卡住的 SKU 之外没有别的行。给测试和停止前的收尾用。
func (a *Applier) Drain(ctx context.Context) error {
	for {
		more, err := a.once(ctx)
		if err != nil {
			return err
		}
		if !more {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// Stuck 返回当前已知卡住的 SKU，升序。
func (a *Applier) Stuck() []int64 { return slices.Sorted(maps.Keys(a.stuck)) }

// once 应用一批。more 为 true 表示这一批是满的，后面可能还有。
func (a *Applier) once(ctx context.Context) (more bool, err error) {
	now := a.now()
	// 到了重试卡住的 SKU 的时候，这一批不绕开它们。
	retry := len(a.stuck) > 0 && now.Sub(a.lastRetry) >= a.stuckRetry
	var exclude []int64
	if !retry {
		exclude = a.Stuck()
	} else {
		a.lastRetry = now
	}

	bctx, cancel := context.WithTimeout(ctx, batchTimeout)
	defer cancel()
	start := time.Now()
	res, err := a.store.ApplyPending(bctx, a.batch, exclude, now)
	if mysqlx.IsDeadlock(err) {
		// 两个应用者（多副本）互相死锁，数据库回滚了这一个。什么都没有改，接着再来一批。
		a.sinceSummary.deadlocks++
		return true, nil
	}
	if err != nil {
		return false, err
	}
	full := res.Fetched == a.batch
	// 推迟的 SKU 账是平的，只是这一批取到的增量先后不全（见 store.ApplyPending）。不记日志、不绕开，
	// 它们留在表头，下一批连同漏掉的那几行一起应用。只计数，汇总日志里能看到它发生得多不多。
	a.sinceSummary.deferred += len(res.Deferred)

	a.sinceSummary.rows += res.Applied
	a.sinceSummary.skuUpdates += res.SKUs
	if res.Fetched > 0 {
		a.sinceSummary.batches++
		a.sinceSummary.maxAge = max(a.sinceSummary.maxAge, res.OldestAge)
		batchSize.Record(ctx, int64(res.Applied))
		batchDuration.Record(ctx, time.Since(start).Seconds())
	}

	nowStuck := make(map[int64]string, len(res.Stuck))
	for _, s := range res.Stuck {
		nowStuck[s.SKUID] = s.Reason
		if _, known := a.stuck[s.SKUID]; !known {
			// 这是 MySQL 这一侧发现超卖或恒等式被破坏的地方（设计文档 1d 的 3.4）：把这个 SKU 的全部
			// 未应用增量加上去之后仍然有一个数为负，闸门放行的数量超过了 MySQL 里有的。
			// 订单已经成功，这里只能报出来等人处理。
			oversellDetected.Add(ctx, 1)
			a.logger.ErrorContext(ctx, "stock deltas cannot be applied, sku is stuck until the stock is fixed",
				"sku_id", s.SKUID, "pending_rows", s.Rows, "reason", s.Reason)
		}
	}
	switch {
	case !retry:
		// 这一批绕开了已知卡住的 SKU，只可能新增。
		maps.Copy(a.stuck, nowStuck)
	case full:
		// 重试的这一批没有看完整张表：没出现在结果里的旧 SKU 可能只是没轮到，保守地留着。
		maps.Copy(a.stuck, nowStuck)
	default:
		// 看完了整张表：结果里没有的就是恢复了。
		for sku := range a.stuck {
			if _, still := nowStuck[sku]; !still {
				a.logger.InfoContext(ctx, "stuck sku recovered, its stock deltas are applied", "sku_id", sku)
			}
		}
		a.stuck = nowStuck
	}

	// 有被推迟的 SKU 时马上再来一批：它们的增量还在表头，漏掉的那几行这时已经看得见了。
	// 推迟只在有写入方并发时才会发生，所以不会在静止的表上空转。
	// 满批里如果一行都没应用（全是卡住的 SKU），再来一批也是同样的行，不算“还有”。
	return (full && res.Applied > 0) || len(res.Deferred) > 0, nil
}

// refreshBacklog 最多每 backlogEvery 数一次 stock_pending 的行数，存进 a.backlog。
//
// 放在每一批之前而不是每轮一次：有积压时一轮最多连着做 maxBatchesPerRound 批，可能很久，
// 而那正是最想看积压的时候。数失败不影响应用（不返回错误），值不更新，过 backlogStale 就不再上报；
// 日志只在开始失败时记一条，恢复时记一条，不每次都记。
func (a *Applier) refreshBacklog(ctx context.Context) {
	now := a.now()
	if !a.lastBacklog.IsZero() && now.Sub(a.lastBacklog) < backlogEvery {
		return
	}
	a.lastBacklog = now
	qctx, cancel := context.WithTimeout(ctx, backlogTimeout)
	defer cancel()
	rows, _, err := a.store.PendingBacklog(qctx)
	switch {
	case err == nil:
		if a.backlogFailing {
			a.backlogFailing = false
			a.logger.InfoContext(ctx, "counting stock_pending rows works again")
		}
		a.backlog.Store(&backlogSample{rows: rows, at: now})
	case ctx.Err() != nil:
		// 在停止，不算失败。
	case !a.backlogFailing:
		a.backlogFailing = true
		a.logger.WarnContext(ctx, "count stock_pending rows failed, the backlog metric is not updated", "error", err)
	}
}

// Backlog 返回最近一次数到的 stock_pending 行数。ok 为 false 表示从没数到过，或者已经 backlogStale 没有更新
// （不知道现在是多少）。只读原子变量，可以在导出指标的 goroutine 里调用。
func (a *Applier) Backlog() (rows int64, ok bool) {
	b := a.backlog.Load()
	if b == nil || a.now().Sub(b.at) > backlogStale {
		return 0, false
	}
	return b.rows, true
}

func (a *Applier) maybeLogSummary(ctx context.Context) {
	now := a.now()
	if a.sinceSummary.batches == 0 || now.Sub(a.lastSummary) < summaryInterval {
		return
	}
	s := a.sinceSummary
	a.sinceSummary, a.lastSummary = summary{}, now
	// rows / sku_updates 是合并的倍数：每次更新 sku_stock 的一行顶了多少笔逐单的更新。
	a.logger.InfoContext(ctx, "stock deltas applied",
		"rows", s.rows, "sku_updates", s.skuUpdates, "batches", s.batches,
		"max_age_ms", s.maxAge.Milliseconds(), "stuck_skus", len(a.stuck),
		"deferred", s.deferred, "deadlocks", s.deadlocks)
}
