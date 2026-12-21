package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/palemoky/oppenheimer/pkg/stockgate"
	"github.com/palemoky/oppenheimer/pkg/worker"
)

// GateReaperConfig 是领券闸门的回收任务的配置，零值字段用默认值。
type GateReaperConfig struct {
	// Interval 是两轮之间的间隔，默认 10 秒。
	Interval time.Duration
	// Grace 是占用多久没被认领就回收，默认 1 分钟。正确性不依赖它（回收和认领在 Redis 里互斥），
	// 它只是让“放行 → 发消息 → 落库认领”有时间做完。背压的 MaxWait 要明显比它短。
	Grace time.Duration
	// BatchSize 是每轮最多检查的占用数，默认 1000。
	BatchSize int
	// Guard 可选：多副本时用分布式锁让只有一个副本在回收。只是为了省事，几个副本同时回收也是安全的。
	Guard worker.Guard
}

// 回收任务的默认配置。
const (
	DefaultGateReapInterval  = 10 * time.Second
	DefaultGateReapGrace     = time.Minute
	DefaultGateReapBatchSize = 1000
	// stuckAfter 是已认领的占用多久没有结束就报出来。落库的一批最多做几十秒。
	stuckAfter = 10 * time.Minute
)

// GateReaper 回收孤儿占用（设计文档 8b（五）第 5 节的“偏小”），和 order 的 Reaper 是同一个东西：
// 闸门放行了、消息却没发出去（进程在两步之间崩溃），这笔占用没有人认领，批次永远少一张，这个用户也永远少一次。
//
// 它只还未被认领的占用（ReturnIfUnclaimed）。消息只是排得久的话也会被它还掉，那个用户得到过 200、券却没有了：
// 所以背压要把每条队列的等待压在宽限期以内，还掉的个数记在 coupon.gate.reaped 上。
type GateReaper struct {
	svc    *Service
	cfg    GateReaperConfig
	logger *slog.Logger
	loop   *worker.Loop

	// 只在 RunOnce 里读写（loop 串行调用）。failing：上一轮列占用时闸门不可用；holdUntil 之前不回收。
	failing   bool
	holdUntil time.Time
}

// NewGateReaper 返回使用 svc 的闸门和时钟的回收任务。svc 要带着 WithGate。
func NewGateReaper(svc *Service, cfg GateReaperConfig) (*GateReaper, error) {
	if svc.gate == nil {
		return nil, errors.New("new gate reaper: service has no gate")
	}
	cfg.Interval = cmp.Or(cfg.Interval, DefaultGateReapInterval)
	cfg.Grace = cmp.Or(cfg.Grace, DefaultGateReapGrace)
	cfg.BatchSize = cmp.Or(cfg.BatchSize, DefaultGateReapBatchSize)
	r := &GateReaper{svc: svc, cfg: cfg, logger: svc.logger.With("component", "gate-reaper")}
	loop, err := worker.New(worker.Config{Name: "gate-reaper", Interval: cfg.Interval, Logger: r.logger, Guard: cfg.Guard},
		func(ctx context.Context) error {
			r.RunOnce(ctx)
			return nil
		})
	if err != nil {
		return nil, fmt.Errorf("new gate reaper: %w", err)
	}
	r.loop = loop
	return r, nil
}

// Name 实现 app.Component。
func (r *GateReaper) Name() string { return r.loop.Name() }

// Start 实现 app.Component。
func (r *GateReaper) Start(ctx context.Context) error { return r.loop.Start(ctx) }

// Stop 实现 app.Component：等当前这一轮做完。
func (r *GateReaper) Stop(ctx context.Context) error { return r.loop.Stop(ctx) }

// RunOnce 执行一轮回收，返回还掉的占用数。单笔失败只记日志。
//
// 闸门恢复之后的半个宽限期内不回收（理由同 order 的 Reaper.RunOnce）：闸门不可用期间落库认领不了，
// 排队的占用的“年龄”却一直在涨；一恢复就回收会和刚恢复的落库抢，抢赢了用户得到过 200 的券就没了。
func (r *GateReaper) RunOnce(ctx context.Context) (returned int) {
	now := r.svc.now()
	var ids []int64
	err := r.call(ctx, func(ctx context.Context) (err error) {
		ids, err = r.svc.gate.HoldsOlderThan(ctx, now, r.cfg.Grace, r.cfg.BatchSize)
		return err
	})
	if err != nil {
		if !r.failing {
			r.logger.ErrorContext(ctx, "list holds failed", "error", err)
		}
		r.failing = true
		return 0
	}
	holdOff := r.cfg.Grace / 2
	if r.failing {
		r.failing = false
		r.holdUntil = now.Add(holdOff)
	}
	if now.Before(r.holdUntil) || r.svc.gateRecoveredWithin(holdOff) {
		if len(ids) > 0 {
			r.logger.InfoContext(ctx, "coupon gate just recovered, not reaping unclaimed holds yet", "candidates", len(ids))
		}
		ids = nil
	}
	for _, id := range ids {
		var res stockgate.ReapResult
		err := r.call(ctx, func(ctx context.Context) (err error) {
			res, err = r.svc.gate.ReturnIfUnclaimed(ctx, id)
			return err
		})
		if err != nil {
			r.logger.ErrorContext(ctx, "reap hold failed", "user_coupon_id", id, "error", err)
			continue
		}
		if res == stockgate.ReapReturned {
			returned++
			r.logger.WarnContext(ctx, "unclaimed coupon hold returned", "user_coupon_id", id)
		}
	}
	if returned > 0 {
		holdsReaped.Add(ctx, int64(returned))
	}

	// 已认领却迟迟没有结束的：落库的消息进了死信（数据不对），没有人会去结清它。不自动处理，报出来等人看。
	var stuck []int64
	if err := r.call(ctx, func(ctx context.Context) (err error) {
		stuck, err = r.svc.gate.ClaimedBefore(ctx, now.Add(-stuckAfter), r.cfg.BatchSize)
		return err
	}); err == nil && len(stuck) > 0 {
		r.logger.ErrorContext(ctx, "claimed coupon holds were never settled, need manual check", "count", len(stuck), "first", stuck[0])
	}

	var unclaimed, claimed int64
	if err := r.call(ctx, func(ctx context.Context) (err error) {
		unclaimed, claimed, err = r.svc.gate.Queued(ctx)
		return err
	}); err == nil {
		gateUnclaimed.Record(ctx, unclaimed)
		gateClaimed.Record(ctx, claimed)
	}
	return returned
}

func (r *GateReaper) call(ctx context.Context, fn func(context.Context) error) error {
	return r.svc.gateCallWithin(ctx, landGateTimeout, fn)
}
