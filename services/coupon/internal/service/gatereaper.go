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
	// UnloadEvery 是隔多久看一遍有没有领取已经结束的批次可以从闸门里卸掉，默认 1 分钟。
	UnloadEvery time.Duration
	// UnloadAfter 是批次的领取结束之后再等多久才卸，默认 1 小时（和幂等键多留的时间一样）。
	// 正确性不依赖它：卸的时候闸门自己核对没有占用。它盖住的是各副本时钟的出入和结束前最后一刻放行的那些。
	UnloadAfter time.Duration
	// Guard 可选：多副本时用分布式锁让只有一个副本在回收。只是为了省事，几个副本同时回收也是安全的。
	Guard worker.Guard
}

// 回收任务的默认配置。
const (
	DefaultGateReapInterval  = 10 * time.Second
	DefaultGateReapGrace     = time.Minute
	DefaultGateReapBatchSize = 1000
	DefaultGateUnloadEvery   = time.Minute
	DefaultGateUnloadAfter   = idempotencyGrace
	// DefaultGateIndexHorizon 是背压的索引里一个条目最多留多久（stockgate.BacklogLimit.IndexHorizon）：比这更老的当成残留丢掉。
	// 原来取的是“两倍宽限期加一轮”（130 秒），前提是没人认领的占用活不过宽限期。ADR-0082 之后这个前提不成立：
	// 落库跟不上时占用会一直留着，它们从索引里被丢掉，背压就数不到它们，库一恢复就照常放人
	// （2026-12-23 的实验：还有一万个老占用没落，30 秒里又放进一万多人）。所以取一个比“能容忍的断库时长”长的数。
	// 它原本要防的残留（不认识索引的旧版本认领了占用）在领券上不存在：领券第二版从第一个版本起就带索引。
	DefaultGateIndexHorizon = time.Hour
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

	// 只在 RunOnce 里读写（loop 串行调用）。failing：上一轮列占用时闸门不可用；holdUntil 之前不回收；
	// unloadedAt 是上一次看有没有批次可卸的时刻。
	failing    bool
	holdUntil  time.Time
	unloadedAt time.Time
}

// NewGateReaper 返回使用 svc 的闸门和时钟的回收任务。svc 要带着 WithGate。
func NewGateReaper(svc *Service, cfg GateReaperConfig) (*GateReaper, error) {
	if svc.gate == nil {
		return nil, errors.New("new gate reaper: service has no gate")
	}
	cfg.Interval = cmp.Or(cfg.Interval, DefaultGateReapInterval)
	cfg.Grace = cmp.Or(cfg.Grace, DefaultGateReapGrace)
	cfg.BatchSize = cmp.Or(cfg.BatchSize, DefaultGateReapBatchSize)
	cfg.UnloadEvery = cmp.Or(cfg.UnloadEvery, DefaultGateUnloadEvery)
	cfg.UnloadAfter = cmp.Or(cfg.UnloadAfter, DefaultGateUnloadAfter)
	if cfg.Grace > stockgate.MaxLandingBehindWindow {
		return nil, fmt.Errorf("new gate reaper: grace %s is longer than %s, the reaper could not tell whether the landing is behind",
			cfg.Grace, stockgate.MaxLandingBehindWindow)
	}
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
//
// 落库跟不上的时候也不回收（landingBehind，ADR-0082）：落库最近失败过，或者刚落的消息排了很久，
// 这时“没人认领”说明不了“没人要”。等落库连续一段时间没有再报，才把还没人认领的当成孤儿。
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
			reapDeferred.Add(ctx, 1, deferGateRecovered)
		}
		ids = nil
	}
	if len(ids) > 0 {
		behind, err := r.landingBehind(ctx, now)
		switch {
		case err != nil:
			// 读不到就当它跟不上：多留一轮的代价是孤儿晚 10 秒还，回收错了的代价是一个得到过 200 的人没有券。
			r.logger.WarnContext(ctx, "cannot tell whether the coupon landing is behind, not reaping this round", "candidates", len(ids), "error", err)
			reapDeferred.Add(ctx, 1, deferUnknown)
			ids = nil
		case behind:
			r.logger.WarnContext(ctx, "coupon landing is failing or working through a backlog, not reaping unclaimed holds yet", "candidates", len(ids))
			reapDeferred.Add(ctx, 1, deferLandingBehind)
			ids = nil
		}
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

	if now.Sub(r.unloadedAt) >= r.cfg.UnloadEvery {
		r.unloadedAt = now
		r.UnloadEnded(ctx)
	}
	return returned
}

// UnloadEnded 把领取已经结束（过了 UnloadAfter）的批次从闸门里卸掉，返回卸掉的个数。RunOnce 每隔 UnloadEvery 调一次。
//
// 为什么要卸：闸门里每个批次有一个“每人已领数”的 hash，每个领过的人一项，没有过期时间。
// 不卸的话它一直占着闸门的内存，而闸门和下单共用一个不能淘汰键的 Redis（见 gatememory.go）。
//
// 为什么卸了是安全的：领取结束之后 claimGated 不再对这个批次调 Hold（只答重放，读幂等键和库），
// 所以不会有人把它重新装载成“每人已领数是空的”。还有占用（等着落库，或者已认领没结清）时闸门拒绝卸，下一次再看。
// 库里查不到的批次不动：闸门里的东西不是这个库的，轮不到这里判断。
func (r *GateReaper) UnloadEnded(ctx context.Context) (unloaded int) {
	var ids []int64
	if err := r.call(ctx, func(ctx context.Context) (err error) {
		ids, err = r.svc.gate.SKUs(ctx)
		return err
	}); err != nil {
		r.logger.WarnContext(ctx, "list loaded batches failed, will retry", "error", err)
		return 0
	}
	now := r.svc.now()
	for _, id := range ids {
		b, found, err := r.svc.batch(ctx, id)
		if err != nil {
			r.logger.WarnContext(ctx, "read batch failed, not unloading it this time", "batch_id", id, "error", err)
			continue
		}
		if !found || now.Before(b.ClaimUntil.Add(r.cfg.UnloadAfter)) {
			continue
		}
		var res stockgate.UnloadResult
		if err := r.call(ctx, func(ctx context.Context) (err error) {
			res, err = r.svc.gate.Unload(ctx, id)
			return err
		}); err != nil {
			r.logger.WarnContext(ctx, "unload batch failed, will retry", "batch_id", id, "error", err)
			continue
		}
		switch res {
		case stockgate.Unloaded:
			unloaded++
			r.logger.InfoContext(ctx, "batch unloaded from the coupon gate", "batch_id", id, "claim_until", b.ClaimUntil)
		case stockgate.UnloadBusy:
			r.logger.WarnContext(ctx, "batch still has holds in the coupon gate, not unloading it yet", "batch_id", id)
		case stockgate.UnloadNotLoaded:
			// 两步之间被别的副本卸掉了，或者只剩残留的登记：闸门已经清干净了。
		}
	}
	if unloaded > 0 {
		batchesUnloaded.Add(ctx, int64(unloaded))
	}
	return unloaded
}

// landingBehind 报告落库最近是不是跟不上（Service.noteLandingBehind 在闸门里记的）。
//
// “最近”取宽限期和两个落库事务的时限里长的那个。要比一个停住的落库相邻两次报告的间隔长：它一次尝试最长是
// 一个事务的时限（landTxTimeout，30 秒），加上消费者重试的等待（最多 5 秒），不到 40 秒。比这个短的话，
// 落库明明还停着，回收任务却会在两次报告之间以为它好了。
// 落库恢复之后也要等这么久：积压的消息一条条认领，最后一条“排了很久”的落完之后再过这一段，剩下没人认领的才是孤儿。
func (r *GateReaper) landingBehind(ctx context.Context, now time.Time) (behind bool, err error) {
	window := max(r.cfg.Grace, 2*landTxTimeout)
	err = r.call(ctx, func(ctx context.Context) (err error) {
		behind, err = r.svc.gate.LandingBehindWithin(ctx, now, window)
		return err
	})
	return behind, err
}

func (r *GateReaper) call(ctx context.Context, fn func(context.Context) error) error {
	return r.svc.gateCallWithin(ctx, landGateTimeout, fn)
}
