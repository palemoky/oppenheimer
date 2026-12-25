package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/palemoky/oppenheimer/api/eventx"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/pkg/worker"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
)

// 默认的数（设计文档 10b 第 9 节，主人 2026-12-03 确认的拟值，压测之后再调）。
const (
	// DefaultOfferTimeout 是骑手接单的时限。骑手是从位置上报的应答里得知有单的，上报间隔 5 秒，
	// 所以它要明显长于 5 秒。
	DefaultOfferTimeout = 15 * time.Second
	// DefaultDeadline 是派单的总时限：付款后这么久还没人接就失败。
	DefaultDeadline = 10 * time.Minute
	// 匹配的半径从 DefaultMinRadiusM 起，圈里没有能派的骑手就翻倍，到 DefaultMaxRadiusM 为止。
	DefaultMinRadiusM = 500
	DefaultMaxRadiusM = 4000
	// DefaultCandidates 是一次查附近的骑手取几个。取多了白取，取少了高峰时几个都被别的单占了要再查一轮。
	DefaultCandidates = 8
	// 没找到骑手时下一次隔多久再试：从 DefaultMinBackoff 起翻倍，到 DefaultMaxBackoff 为止，带抖动。
	DefaultMinBackoff = time.Second
	DefaultMaxBackoff = 15 * time.Second
	// DefaultBusyGrace 是对账时不动“多久以内才占上的”。它要长于“MySQL 提交到 Redis 改完”的间隔。
	DefaultBusyGrace = 10 * time.Second

	DefaultMatchInterval     = 500 * time.Millisecond
	DefaultExpireInterval    = time.Second
	DefaultReconcileInterval = 10 * time.Second
	// DefaultEventTimeout 是处理一条 paid 事件的时限。
	DefaultEventTimeout = 5 * time.Second

	// scanBatch 是后台任务一轮最多处理多少条。处理不完的下一轮接着来（间隔很短）。
	scanBatch = 200
	// maxTried 是一次查附近的骑手最多多取多少个来抵掉“这一单已经问过的人”。
	maxTried = 32
)

// Riders 是派单用到的位置索引的操作，由 service.Riders 实现（带着降级开关、熔断器和时限）。
// 这里的每一个都只是提示性质的读写：失败了不影响占用的正确性。
type Riders interface {
	Cities() []int32
	Nearby(ctx context.Context, cityID int32, center geo.Point, radiusM float64, limit int) ([]rider.Hit, error)
	SetBusy(ctx context.Context, cityID int32, riderID int64, atMs int64) error
	ClearBusy(ctx context.Context, cityID int32, riderID int64) error
	ReconcileBusy(ctx context.Context, cityID int32, busy []int64, nowMs, graceCutoffMs int64) (added, removed int, err error)
	// Locate 返回骑手最新的位置，online 为 false 表示他不在线。给用户看自己这一单的骑手在哪用（ADR-0086）。
	Locate(ctx context.Context, cityID int32, riderID int64) (pos geo.Point, reportedAt time.Time, online bool, err error)
	// LocateMany 一次读同一个城市里一批骑手的位置，不在结果里的不在线。给 gateway 的推送用（ADR-0087）。
	LocateMany(ctx context.Context, cityID int32, riderIDs []int64) (map[int64]rider.Located, error)
}

// Config 是 Engine 的参数。零值的时长和半径取默认值。
type Config struct {
	Store  *Store
	Riders Riders
	Logger *slog.Logger
	// Now 是时钟，默认 time.Now。
	Now func() time.Time

	OfferTimeout time.Duration
	Deadline     time.Duration
	MinRadiusM   float64
	MaxRadiusM   float64
	Candidates   int
	MinBackoff   time.Duration
	MaxBackoff   time.Duration
	BusyGrace    time.Duration
}

// Engine 推进派单：建单、匹配、超时改派、失败，以及维护位置索引里“骑手忙不忙”的提示。
//
// 它没有内存里的状态（除了给指标用的计数），所有的决定都落在 Store 的条件更新上。所以每个实例都跑同样的
// 后台任务、不选主：两个实例同时处理同一条派单时，后到的那个的更新影响 0 行，什么也不发生。
type Engine struct {
	st     *Store
	riders Riders
	logger *slog.Logger
	now    func() time.Time
	cfg    Config

	inFlight atomic.Pointer[InFlight]
}

// NewEngine 创建 Engine。
func NewEngine(cfg Config) *Engine {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&cfg.OfferTimeout, DefaultOfferTimeout)
	def(&cfg.Deadline, DefaultDeadline)
	def(&cfg.MinBackoff, DefaultMinBackoff)
	def(&cfg.MaxBackoff, DefaultMaxBackoff)
	def(&cfg.BusyGrace, DefaultBusyGrace)
	if cfg.MinRadiusM <= 0 {
		cfg.MinRadiusM = DefaultMinRadiusM
	}
	if cfg.MaxRadiusM < cfg.MinRadiusM {
		cfg.MaxRadiusM = max(DefaultMaxRadiusM, cfg.MinRadiusM)
	}
	if cfg.Candidates <= 0 {
		cfg.Candidates = DefaultCandidates
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	e := &Engine{st: cfg.Store, riders: cfg.Riders, logger: cfg.Logger, now: cfg.Now, cfg: cfg}
	e.inFlight.Store(&InFlight{})
	return e
}

// OrderEventHandler 返回 order.events 的处理函数：paid 事件带着配送信息时建一条派单，其余的事件不看。
func (e *Engine) OrderEventHandler(timeout time.Duration) kafkax.Handler {
	if timeout <= 0 {
		timeout = DefaultEventTimeout
	}
	return func(ctx context.Context, msg kafkax.Message) error {
		ev, err := eventx.UnmarshalOrderEvent(msg.Value)
		if err != nil {
			// 解不开的消息重试多少次都一样，进死信。
			return kafkax.Permanent(err)
		}
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return e.HandleOrderEvent(ctx, ev)
	}
}

// HandleOrderEvent 处理一条订单事件。按至少一次投递设计：同一条 paid 事件来多少次都只有一条派单。
//
// 返回 kafkax.Permanent 的只有消息本身不对的（没有订单号、门店不存在）：重试也不会好，不标的话会永远挡住分区。
// 数据库不通是普通错误，分区停住等它恢复。
func (e *Engine) HandleOrderEvent(ctx context.Context, ev *eventv1.OrderEvent) error {
	del := ev.GetPaid().GetDelivery()
	if del == nil {
		return nil // 不是 paid，或者订单不带配送
	}
	if ev.GetOrderId() <= 0 || ev.GetUserId() <= 0 || del.GetStoreId() <= 0 {
		return kafkax.Permanent(fmt.Errorf("dispatch: paid event with delivery but invalid ids: order=%d user=%d store=%d",
			ev.GetOrderId(), ev.GetUserId(), del.GetStoreId()))
	}
	otelx.SetOrder(ctx, ev.GetOrderId(), ev.GetUserId())
	otelx.SetStore(ctx, del.GetStoreId())

	now := e.now()
	// 总时限从付款算起，不从事件到达算起：消费积压了十分钟的话，用户已经等了十分钟。
	// 事件没带时间时（不该发生）退回到现在。
	paidAt := now
	if ts := ev.GetOccurTime(); ts.IsValid() && !ts.AsTime().IsZero() && ts.AsTime().Before(now) {
		paidAt = ts.AsTime()
	}
	created, err := e.st.Create(ctx, New{
		OrderID: ev.GetOrderId(), UserID: ev.GetUserId(), StoreID: del.GetStoreId(),
		DestLat: del.GetLat(), DestLng: del.GetLng(), PaidAt: paidAt, Deadline: paidAt.Add(e.cfg.Deadline),
	}, now)
	if errors.Is(err, ErrStoreNotFound) {
		return kafkax.Permanent(err)
	}
	if err != nil {
		return err
	}
	if !created {
		return nil // 重复的投递
	}
	transitions.Add(ctx, 1, trCreated)

	// 当场试一次，大多数单不用等后台任务的下一轮。这一步失败不算这条消息的失败：派单已经建好了，
	// 后台任务会接着匹配；让消息重试只会再走一遍“已经有了”。
	d, err := e.st.Get(ctx, ev.GetOrderId())
	if err == nil {
		err = e.match(ctx, d)
	}
	if err != nil {
		e.logger.WarnContext(ctx, "first match after creating a dispatch failed, the match loop will retry",
			"order_id", ev.GetOrderId(), "error", err)
	}
	return nil
}

// match 为一条 PENDING 的派单找骑手：由近到远试，占上一个就停。d 是调用方刚读到的行。
//
// 贪心：每一单各自找离门店最近的空闲骑手。高峰时很多单看中同一个人，只有一个占上，其余的换下一个候选；
// “每一单各自最近”加起来也不是“总距离最短”。先把它做对并量出冲突率，批量匹配看数据再说（设计文档 10b 的 5.3）。
func (e *Engine) match(ctx context.Context, d *Dispatch) error {
	now := e.now()
	if d.Status != StatusPending {
		return nil
	}
	if !d.DeadlineAt.After(now) {
		failed, err := e.st.Fail(ctx, d.OrderID, d.Attempt, ReasonNoRider, now)
		if err != nil {
			return err
		}
		if failed {
			transitions.Add(ctx, 1, trFailed)
			e.logger.WarnContext(ctx, "dispatch failed: no rider accepted before the deadline",
				"order_id", d.OrderID, "store_id", d.StoreID, "city_id", d.CityID, "attempts", d.Attempt)
		}
		return nil
	}

	// 这一单问过的人不再问：拒了的不想接，超时的多半没在看手机。
	tried, err := e.st.TriedRiders(ctx, d.OrderID)
	if err != nil {
		return err
	}
	limit := e.cfg.Candidates + min(len(tried), maxTried)
	store := geo.Point{Lat: d.StoreLat, Lng: d.StoreLng}
	attempted := 0
	seen := make(map[int64]bool, limit)
	for radius := e.cfg.MinRadiusM; ; radius = min(radius*2, e.cfg.MaxRadiusM) {
		hits, err := e.riders.Nearby(ctx, d.CityID, store, radius, limit)
		if err != nil {
			// 位置索引降级了（设计文档 10b 的 5.5）：这一单留在 PENDING，过一会儿再试，到总时限才失败。
			// 不从 MySQL 里另找一条“没有位置也能派”的路。
			matchRounds.Add(ctx, 1, matchUnavailable)
			return e.deferMatch(ctx, d, now)
		}
		for _, h := range hits {
			if tried[h.RiderID] || seen[h.RiderID] {
				continue
			}
			seen[h.RiderID] = true
			attempted++
			res, err := e.st.Offer(ctx, d.OrderID, d.Attempt, h.RiderID, now.Add(e.cfg.OfferTimeout), now)
			if err != nil {
				return err
			}
			switch res {
			case Offered:
				// MySQL 提交之后再改 Redis。这一步失败或者进程在这里崩溃，后果是别的单还会把他查出来、
				// 然后占不上；对账会补上（设计文档 10b 的 5.4）。
				if err := e.riders.SetBusy(ctx, d.CityID, h.RiderID, now.UnixMilli()); err != nil {
					e.logger.WarnContext(ctx, "mark rider busy failed, reconciliation will fix it", "rider_id", h.RiderID, "error", err)
				}
				transitions.Add(ctx, 1, trOffered)
				matchRounds.Add(ctx, 1, matchOffered)
				matchCandidates.Record(ctx, int64(attempted))
				offerDistance.Record(ctx, int64(h.DistanceM))
				return nil
			case RiderBusy:
				offerConflicts.Add(ctx, 1)
			case Stale:
				// 别的实例先推进了这一单。
				matchRounds.Add(ctx, 1, matchStale)
				return nil
			}
		}
		// 取回来的不足 limit 个，说明这个圈里的都看过了，放大；取满了说明圈里还有没看到的，
		// 但更远的人这一轮先不找了，过一会儿再试时近处多半有人空出来。
		if len(hits) >= limit || radius >= e.cfg.MaxRadiusM {
			break
		}
	}
	matchRounds.Add(ctx, 1, matchNoRider)
	matchCandidates.Record(ctx, int64(attempted))
	return e.deferMatch(ctx, d, now)
}

// deferMatch 把这一单往后推。间隔按这一轮没找到的次数翻倍，带抖动：一个商圈里几十单同时没找到人时，
// 不让它们下一次又同时去查同一批骑手。
func (e *Engine) deferMatch(ctx context.Context, d *Dispatch, now time.Time) error {
	backoff := e.cfg.MinBackoff << min(d.MatchTries, 10)
	if backoff <= 0 || backoff > e.cfg.MaxBackoff {
		backoff = e.cfg.MaxBackoff
	}
	// 一半固定、一半随机。
	backoff = backoff/2 + rand.N(backoff/2+1) //nolint:gosec // 抖动不需要密码学强度的随机数
	// 不推到总时限之后：到了时限要马上置为失败，不再多等一个间隔。
	next := now.Add(backoff)
	if next.After(d.DeadlineAt) {
		next = d.DeadlineAt
	}
	return e.st.Defer(ctx, d.OrderID, d.Attempt, next, now)
}

// MatchOnce 处理一轮该匹配了的 PENDING 派单（包括到了总时限该失败的），返回处理了几条。
func (e *Engine) MatchOnce(ctx context.Context) (int, error) {
	due, err := e.st.DuePending(ctx, e.now(), scanBatch)
	if err != nil {
		return 0, err
	}
	var firstErr error
	for _, d := range due {
		if err := e.match(ctx, d); err != nil {
			// 一条出错不挡住后面的；这一条的 next_match_at 没变，下一轮还会被取到。
			if firstErr == nil {
				firstErr = fmt.Errorf("match order %d: %w", d.OrderID, err)
			}
			if ctx.Err() != nil {
				break
			}
		}
	}
	return len(due), firstErr
}

// ExpireOnce 把过了接单时限的 OFFERED 派单放回 PENDING 并释放骑手，返回改派了几条。
func (e *Engine) ExpireOnce(ctx context.Context) (int, error) {
	now := e.now()
	due, err := e.st.ExpiredOffers(ctx, now, scanBatch)
	if err != nil {
		return 0, err
	}
	n := 0
	var firstErr error
	for _, d := range due {
		riderID, err := e.st.Expire(ctx, d.OrderID, d.Attempt, now)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("expire order %d: %w", d.OrderID, err)
			}
			if ctx.Err() != nil {
				break
			}
			continue
		}
		if riderID == 0 {
			continue // 他刚好接了、拒了，或者别的实例先改派了
		}
		n++
		transitions.Add(ctx, 1, trExpired)
		e.released(ctx, d.CityID, riderID)
	}
	return n, firstErr
}

// released 在 MySQL 里释放了骑手之后改位置索引里的提示。失败只记日志：对账会改回来。
func (e *Engine) released(ctx context.Context, cityID int32, riderID int64) {
	if err := e.riders.ClearBusy(ctx, cityID, riderID); err != nil {
		e.logger.WarnContext(ctx, "mark rider idle failed, reconciliation will fix it", "rider_id", riderID, "error", err)
	}
}

// ReconcileOnce 以 MySQL 为准把每个城市的 rider:busy 改对，并刷新在途数量的指标。
func (e *Engine) ReconcileOnce(ctx context.Context) error {
	c, err := e.st.CountInFlight(ctx)
	if err != nil {
		return err
	}
	e.inFlight.Store(&c)
	var firstErr error
	for _, city := range e.riders.Cities() {
		busy, err := e.st.BusyRiders(ctx, city)
		if err != nil {
			return err
		}
		// 界线取在读 MySQL 之后：读之后才占上的人不在 busy 这个名单里，他们在 Redis 里的分数一定晚于这个界线减宽限期。
		now := e.now()
		added, removed, err := e.riders.ReconcileBusy(ctx, city, busy, now.UnixMilli(), now.Add(-e.cfg.BusyGrace).UnixMilli())
		if added > 0 {
			busyReconciled.Add(ctx, int64(added), reconAdded)
		}
		if removed > 0 {
			busyReconciled.Add(ctx, int64(removed), reconRemoved)
		}
		if added+removed > 0 {
			e.logger.InfoContext(ctx, "reconciled rider busy hints", "city_id", city, "added", added, "removed", removed)
		}
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Loops 返回三个后台任务：匹配、超时改派、对账。每个实例各跑一份。
// degraded 报告一个错误是不是“位置索引降级了”：对账遇到它时不算错误（Redis 坏着的时候不每 10 秒记一条）。
func (e *Engine) Loops(degraded func(error) bool) ([]*worker.Loop, error) {
	specs := []struct {
		name     string
		interval time.Duration
		fn       func(ctx context.Context) error
	}{
		{"dispatch-match", DefaultMatchInterval, func(ctx context.Context) error { _, err := e.MatchOnce(ctx); return err }},
		{"dispatch-expire", DefaultExpireInterval, func(ctx context.Context) error { _, err := e.ExpireOnce(ctx); return err }},
		{"dispatch-reconcile", DefaultReconcileInterval, func(ctx context.Context) error {
			err := e.ReconcileOnce(ctx)
			if err != nil && degraded != nil && degraded(err) {
				return nil
			}
			return err
		}},
	}
	loops := make([]*worker.Loop, 0, len(specs))
	for _, s := range specs {
		l, err := worker.New(worker.Config{Name: s.name, Interval: s.interval, Logger: e.logger, RunOnStart: true}, s.fn)
		if err != nil {
			return nil, fmt.Errorf("new %s loop: %w", s.name, err)
		}
		loops = append(loops, l)
	}
	return loops, nil
}

// RegisterMetrics 登记在途数量的指标。读的是对账任务上一次数出来的结果，不为指标多查库。
func (e *Engine) RegisterMetrics() (unregister func(), err error) {
	var unregs []func()
	for _, g := range []struct {
		status string
		read   func(*InFlight) int64
	}{
		{"pending", func(c *InFlight) int64 { return c.Pending }},
		{"offered", func(c *InFlight) int64 { return c.Offered }},
		{"accepted", func(c *InFlight) int64 { return c.Accepted }},
	} {
		u, err := otelx.ObserveGauge(meter, "dispatch.in_flight", "在途的派单数，按状态分（每 10 秒数一次）",
			func() int64 { return g.read(e.inFlight.Load()) }, attribute.String("status", g.status))
		if err != nil {
			for _, f := range unregs {
				f()
			}
			return nil, err
		}
		unregs = append(unregs, u)
	}
	return func() {
		for _, f := range unregs {
			f()
		}
	}, nil
}
