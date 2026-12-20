package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/palemoky/oppenheimer/api/eventx"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/pkg/outbox"
	"github.com/palemoky/oppenheimer/pkg/retry"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// 到期提醒（设计文档 8b（三）第 4 节，ADR-0069）。
//
// 一张券该不该提醒、什么时候提醒，领券时就算好写在 remind_at 上。后台任务扫 “remind_at <= 现在” 的券，
// 按用户合并成一条 CouponEvent，和“标成处理过”（remind_at 置 NULL）在同一个事务里写进本地消息表。
// 所以不会提醒了没标、也不会标了没发；中继是至少一次，下游按消息头 event-id 去重。

// DefaultRemindLead 是提前多久提醒。迁移 00004 回填已有的券时用的也是这个数。
const DefaultRemindLead = 24 * time.Hour

// remindAt 算一张券该提醒的时刻；零值表示不提醒。
//
// 提醒在到期前 lead。从这张券能用的那一刻（领到手和有效期开始里晚的那个）到到期不满两个 lead 的不提醒：
// 领后 1 天有效的券，到手的那一刻就“还有 24 小时到期”了，提醒没有意义。
func remindAt(validFrom, validUntil, claimedAt time.Time, lead time.Duration) time.Time {
	start := validFrom
	if claimedAt.After(start) {
		start = claimedAt
	}
	if validUntil.Sub(start) < 2*lead {
		return time.Time{}
	}
	return validUntil.Add(-lead)
}

// RemindResult 是提醒任务一轮的结果。
type RemindResult struct {
	// Users 是写了提醒的用户数（也就是事件的条数），Coupons 是这些提醒里券的张数。
	Users   int
	Coupons int
	// More 为 true 表示做满了 MaxBatches 还有剩的，留给下一轮。
	More bool
	// Skipped 为 true 表示这一轮什么都没做：别的实例正在做，或者没有打开提醒。
	Skipped bool
}

// RemindRound 跑一轮到期提醒：分片库一个一个做，每个库里 slot 一个一个做。
// 和过期任务用同一把互斥锁（每个库一把），一个库同一时刻只有一个实例在做。
//
// 一批：不加锁地按 (remind_at, user_id) 的索引看一批到了时间的行，取出里面的用户，逐个用户处理（remindUser）。
// 一个用户处理完，他到了时间的券的 remind_at 都清掉了，下一批扫到的是别的行。
func (s *Service) RemindRound(ctx context.Context, cfg SweepConfig) (RemindResult, error) {
	cfg = cfg.withDefaults()
	var res RemindResult
	if s.eventTopic == "" {
		res.Skipped = true
		return res, nil
	}
	now := s.now()
	res.Skipped = true
	var errs []error
	for db := range s.store.DBs() {
		ran, err := s.remindDB(ctx, cfg, db, now, &res)
		if ran {
			res.Skipped = false
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("shard db %d: %w", db, err))
		}
		if ctx.Err() != nil {
			break
		}
	}
	return res, errors.Join(errs...)
}

// remindDB 做一个分片库上的所有 slot。ran 为 false 表示别的实例正拿着这个库的互斥锁。
func (s *Service) remindDB(ctx context.Context, cfg SweepConfig, db int, now time.Time, res *RemindResult) (ran bool, err error) {
	lctx, cancel := context.WithTimeout(ctx, cfg.BatchTimeout)
	release, err := s.store.LockExpirer(lctx, db)
	cancel()
	if errors.Is(err, store.ErrExpirerRunning) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer release()
	// 写进去的消息在提交之后才看得见；这个库做完时催一次它的中继，不用每个用户催一次。
	before := res.Users
	defer func() {
		if res.Users > before && s.kick != nil {
			s.kick(db)
		}
	}()

	for _, slot := range s.store.Router().SlotsOf(db) {
		if err := s.remindSlot(ctx, cfg, slot, now, res); err != nil {
			return true, fmt.Errorf("slot %d: %w", slot, err)
		}
	}
	return true, nil
}

// remindSlot 在一个 slot 上一批一批做，最多 MaxBatches 批。
func (s *Service) remindSlot(ctx context.Context, cfg SweepConfig, slot int, now time.Time, res *RemindResult) error {
	for range cfg.MaxBatches {
		users, seen, err := s.remindUsers(ctx, cfg, slot, now)
		if err != nil {
			return err
		}
		for _, u := range users {
			n, err := s.remindUser(ctx, cfg, u, now)
			if err != nil {
				return err
			}
			if n > 0 {
				res.Users++
				res.Coupons += n
				remindersSent.Add(ctx, 1)
				couponsReminded.Add(ctx, int64(n))
			}
		}
		if seen < cfg.BatchSize {
			return nil
		}
		if cfg.Pause > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(cfg.Pause):
			}
		}
	}
	res.More = true
	return nil
}

func (s *Service) remindUsers(ctx context.Context, cfg SweepConfig, slot int, now time.Time) (users []int64, seen int, err error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.BatchTimeout)
	defer cancel()
	return s.store.ListRemindUsers(ctx, slot, now, cfg.BatchSize)
}

// remindUser 处理一个用户到了提醒时间的券，返回进了提醒的张数（0 表示没有发提醒）。
//
// 和过期任务一样分两步：先不加锁读出候选的券号，再在事务里走主键、按券号从小到大加锁并重新核对。
// 锁住的券全部标成处理过；其中现在还可用、还没到期的进提醒。被订单锁着的、用掉的、已经到期的不提醒，也不再补
// （订单取消、券回到可用时离到期不到一天，这一张就没有提醒了，设计文档 8b（三）第 6 节）。
func (s *Service) remindUser(ctx context.Context, cfg SweepConfig, userID int64, now time.Time) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.BatchTimeout)
	defer cancel()

	ids, err := s.store.ListDueReminders(ctx, userID, now)
	if err != nil || len(ids) == 0 {
		return 0, err
	}
	var reminded int
	// 和 expireBatch 一样不经过请求路径的熔断器。
	err = retry.Do(ctx, s.txRetry, func(ctx context.Context, attempt int) error {
		if attempt > 1 {
			s.logger.WarnContext(ctx, "remind transaction deadlocked, retrying", "attempt", attempt)
		}
		return s.store.InSlotTx(ctx, s.store.SlotOfUser(userID), func(tx *store.Tx) error {
			reminded = 0 // 事务可能因为死锁重来
			due, err := tx.DueRemindersForUpdate(ctx, userID, ids, now)
			if err != nil {
				return err
			}
			if err := tx.ClearReminders(ctx, due); err != nil {
				return err
			}
			var (
				keep     []int64 // due 按券号从小到大，keep 也是
				earliest time.Time
			)
			for _, d := range due {
				if d.Status != store.CouponAvailable || !now.Before(d.ValidUntil) {
					continue
				}
				keep = append(keep, d.ID)
				if earliest.IsZero() || d.ValidUntil.Before(earliest) {
					earliest = d.ValidUntil
				}
			}
			if len(keep) == 0 {
				return nil
			}
			key, value, err := eventx.MarshalCouponEvent(&eventv1.CouponEvent{
				UserId:    userID,
				OccurTime: timestamppb.New(now),
				Body: &eventv1.CouponEvent_ExpiringSoon{ExpiringSoon: &eventv1.CouponsExpiringSoon{
					UserCouponIds:      keep,
					EarliestExpireTime: timestamppb.New(earliest),
				}},
			})
			if err != nil {
				return err
			}
			reminded = len(keep)
			return tx.AddOutbox(ctx, outbox.Message{Topic: s.eventTopic, Key: key, Payload: value})
		})
	})
	if err != nil {
		return 0, err
	}
	return reminded, nil
}
