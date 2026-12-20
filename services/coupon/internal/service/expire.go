package service

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/palemoky/oppenheimer/pkg/retry"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// 过期任务（设计文档 8b（三）第 3 节，ADR-0069）。
//
// 券能不能用不靠它：Lock、Quote、“我的券”都是读的时候拿 valid_until 和现在比。它只做一件事，
// 把“已经过了有效期、还标着 AVAILABLE”的券改成 EXPIRED 并记流水，让库里的状态和事实一致。
// 所以它慢一点、停一阵都不影响任何请求，下面的每个数都往“别打扰在线事务”那一边取。

// SweepConfig 是后台任务（过期、到期提醒）一轮的参数。零值字段取默认值。
type SweepConfig struct {
	// BatchSize 是一批的大小，默认 500：过期任务一个事务里处理的张数，提醒一次扫描看的行数。
	BatchSize int
	// MaxBatches 是一轮最多做几批，默认 200（一轮最多十万张）。同一秒到期的券很多时分几轮做完。
	MaxBatches int
	// Pause 是两批之间停多久，默认 20 毫秒：给主从复制和在线事务留空。
	Pause time.Duration
	// BatchTimeout 是一批（找候选加一个事务）的时限，默认 5 秒。
	BatchTimeout time.Duration
}

func (c SweepConfig) withDefaults() SweepConfig {
	if c.BatchSize <= 0 {
		c.BatchSize = 500
	}
	if c.MaxBatches <= 0 {
		c.MaxBatches = 200
	}
	switch {
	case c.Pause < 0: // 负数表示不停（测试用）
		c.Pause = 0
	case c.Pause == 0:
		c.Pause = 20 * time.Millisecond
	}
	if c.BatchTimeout <= 0 {
		c.BatchTimeout = 5 * time.Second
	}
	return c
}

// ExpireResult 是一轮的结果。
type ExpireResult struct {
	// Expired 是这一轮改成 EXPIRED 的张数。
	Expired int
	// Lag 是这一轮开始时最早该过期而没过期的券已经超期多久；没有这样的券时是 0。
	Lag time.Duration
	// More 为 true 表示做满了 MaxBatches 还有剩的，留给下一轮。
	More bool
	// Skipped 为 true 表示别的实例正在做，这一轮什么都没做。
	Skipped bool
}

// ExpireRound 跑一轮过期任务。同一时刻只有一个实例在做（拿不到互斥锁的那一轮直接返回 Skipped）。
//
// 一批分两步。第一步不加锁，按 (status, valid_until) 的索引找候选。第二步在一个事务里把候选的券号排成从小到大、
// 走主键加锁，在锁下面重新核对“仍然标着 AVAILABLE、已过有效期”，只改还符合的。
// 加锁的次序和 Lock 一样（券号从小到大），过期任务和下单不会死锁；重新核对保证一张券只过期一次、只有一条流水，
// 即使互斥锁丢了、两个实例同时在跑。
func (s *Service) ExpireRound(ctx context.Context, cfg SweepConfig) (ExpireResult, error) {
	res, err := s.expireRound(ctx, cfg.withDefaults())
	switch {
	case err != nil:
		expireRounds.Add(ctx, 1, roundError)
	case res.Skipped:
		expireRounds.Add(ctx, 1, roundSkipped)
		expireLag.Record(ctx, 0)
	default:
		expireRounds.Add(ctx, 1, roundOK)
	}
	return res, err
}

func (s *Service) expireRound(ctx context.Context, cfg SweepConfig) (ExpireResult, error) {
	var res ExpireResult

	release, err := s.store.LockExpirer(ctx)
	if errors.Is(err, store.ErrExpirerRunning) {
		res.Skipped = true
		return res, nil
	}
	if err != nil {
		return res, err
	}
	defer release()

	// 整轮用同一个“现在”：和 Lock 一样是服务自己的时钟。到期的券 Lock 自己也会拒绝，
	// 所以任务和 Lock 谁先提交，这张券的结局都一样。
	now := s.now()
	for i := range cfg.MaxBatches {
		b, err := s.expireBatch(ctx, cfg, now)
		if i == 0 && b.listed {
			res.Lag = b.lag
			expireLag.Record(ctx, int64(b.lag/time.Second))
		}
		if err != nil {
			return res, err
		}
		res.Expired += b.expired
		couponsExpired.Add(ctx, int64(b.expired))
		if b.seen < cfg.BatchSize {
			return res, nil
		}
		if cfg.Pause > 0 {
			select {
			case <-ctx.Done():
				return res, ctx.Err()
			case <-time.After(cfg.Pause):
			}
		}
	}
	res.More = true
	return res, nil
}

// batchResult 是一批的结果。
type batchResult struct {
	// listed 为 true 表示找候选的那条查询成功了（seen、lag 有意义）。
	listed bool
	// seen 是第一步看到的候选数，不足一批说明这一轮做完了；lag 是其中最早的那张已经超期多久。
	seen int
	lag  time.Duration
	// expired 是这一批改成 EXPIRED 的张数。
	expired int
}

// expireBatch 做一批：找候选，再在一个事务里按券号加锁、核对、更新。
func (s *Service) expireBatch(ctx context.Context, cfg SweepConfig, now time.Time) (batchResult, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.BatchTimeout)
	defer cancel()

	cands, err := s.store.ListExpiryCandidates(ctx, now, cfg.BatchSize)
	if err != nil {
		return batchResult{}, err
	}
	res := batchResult{listed: true, seen: len(cands)}
	if len(cands) == 0 {
		return res, nil
	}
	res.lag = now.Sub(cands[0].ValidUntil) // 候选按到期时间从早到晚
	ids := make([]int64, len(cands))
	for i, c := range cands {
		ids[i] = c.ID
	}
	slices.Sort(ids)

	// 不经过请求路径的熔断器（dbCall）：后台任务的失败不该算进去、把在线请求挡在外面。死锁照样重试。
	err = retry.Do(ctx, s.txRetry, func(ctx context.Context, attempt int) error {
		if attempt > 1 {
			s.logger.WarnContext(ctx, "expire batch deadlocked, retrying", "attempt", attempt)
		}
		return s.store.InTx(ctx, func(tx *store.Tx) error {
			still, err := tx.ExpirableForUpdate(ctx, ids, now)
			if err != nil {
				return err
			}
			res.expired = len(still)
			return tx.ExpireCoupons(ctx, still, now)
		})
	})
	if err != nil {
		res.expired = 0
	}
	return res, err
}
