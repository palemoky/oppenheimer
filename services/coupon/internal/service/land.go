package service

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/palemoky/oppenheimer/api/eventx"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/retry"
	"github.com/palemoky/oppenheimer/pkg/stockgate"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// 本文件是领券第二版的落库（设计文档 8b（五）第 3、4 节，ADR-0072）：消费 coupon.claims，一批消息一个事务。
//
// 第一版的上限来自“每张券提交一次，同一个 slot 的提交要在配额行上排队”。这里一批消息只提交一次、
// 配额行只改一次，所以同一个 slot 每秒能写多少张不再由提交的耗时决定。
//
// 闸门已经决定过放不放，这里为什么还要带条件：闸门在 Redis 里，Redis 会丢数据（主从切换丢最后一段写入，
// 或者整份数据没了）。丢了之后它可能多放人进来，库里的条件更新和唯一键是最后一道：
// 每人限领、同一个幂等键只有一张券、配额。被它们拒掉的人已经得到过 200，这是这种做法的代价，
// 记在 coupon.claim.lost 上。Redis 没丢数据时这里一条都不会拒。

// landTxTimeout 是落库的一个事务（一批，最多 MaxBatch 条消息）的时限。
const landTxTimeout = 30 * time.Second

// landOutcome 是一条消息落库的结果。
type landOutcome int8

const (
	landSkip      landOutcome = iota // 占用不在了，什么都不做
	landDone                         // 这一次写进去了
	landExisting                     // 以前写过（重复投递）
	landNoStock                      // 库说没有配额了
	landUserLimit                    // 库说这个用户到上限了
	landDuplicate                    // 库说这个幂等键已经有另一张券了
)

// landing 是一批里的一条。
type landing struct {
	coupon  store.UserCoupon
	limit   int32
	outcome landOutcome
	// other 是 landDuplicate 时这个幂等键原来的那张券的券号。
	other int64
	// ttl 是幂等键还该保留多久，landDuplicate 时把键指回原来的那张券要用。
	ttl time.Duration
}

// HandleClaims 是 coupon.claims 的批处理函数（kafkax.BatchHandler）。
//
// 一批来自一个分区，正常情况下就是一个 slot（发的时候指定了分区）。不依赖这一点：按用户号重新算 slot 再分组，
// 分区数配错时只是一批拆成几个事务。
//
// 返回错误时这一批会被重试、再退回逐条。每一步都可以重做：认领已认领的占用没有关系；库里已经有的券在事务里认得出来；
// 结清、拒绝对不存在的占用什么都不做。数据本身不对的（解不出来、批次不存在）标成 Permanent 进死信。
func (s *Service) HandleClaims(ctx context.Context, msgs []kafkax.Message) error {
	_, err := s.handleClaims(ctx, msgs)
	return err
}

// landStats 是一次落库的结果，给测试核对用；指标是另外记的。
type landStats struct {
	// landed 是这一次新写进库里的张数；lost 是用户得到过 200、券却没有的条数（coupon.claim.lost）。
	landed, lost int
}

func (s *Service) handleClaims(ctx context.Context, msgs []kafkax.Message) (stats landStats, err error) {
	if s.gate == nil {
		return stats, errors.New("coupon claims consumer is running without a gate")
	}
	bySlot := map[int][]*landing{}
	var slots []int
	for _, m := range msgs {
		ev, err := eventx.UnmarshalCouponClaim(m.Value)
		if err != nil {
			return stats, kafkax.Permanent(err)
		}
		l, err := s.landingOf(ctx, ev)
		if err != nil {
			return stats, err
		}
		slot := s.store.SlotOfUser(ev.GetUserId())
		if _, seen := bySlot[slot]; !seen {
			slots = append(slots, slot)
		}
		bySlot[slot] = append(bySlot[slot], l)
	}
	for _, slot := range slots {
		st, err := s.landSlot(ctx, slot, bySlot[slot])
		stats.landed += st.landed
		stats.lost += st.lost
		if err != nil {
			return stats, err
		}
	}
	return stats, nil
}

// landingOf 由一条消息算出要写的券。算法和受理时作答的是同一个（mint）。
func (s *Service) landingOf(ctx context.Context, ev *eventv1.CouponClaim) (*landing, error) {
	if ev.GetUserId() <= 0 || ev.GetUserCouponId() <= 0 || ev.GetIdempotencyKey() == "" || ev.GetClaimTimeMs() <= 0 {
		return nil, kafkax.Permanent(fmt.Errorf("coupon claim %d has missing fields", ev.GetUserCouponId()))
	}
	b, found, err := s.batch(ctx, ev.GetBatchId())
	if err != nil {
		return nil, err
	}
	if !found || !b.Gated {
		return nil, kafkax.Permanent(fmt.Errorf("coupon claim %d refers to batch %d, which is missing or not gated", ev.GetUserCouponId(), ev.GetBatchId()))
	}
	t, found, err := s.template(ctx, b.TemplateID)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, kafkax.Permanent(fmt.Errorf("coupon batch %d refers to a missing template", b.ID))
	}
	at := time.UnixMilli(ev.GetClaimTimeMs()).UTC()
	return &landing{
		coupon: s.mint(b, t, ev.GetUserId(), ev.GetUserCouponId(), ev.GetIdempotencyKey(), at),
		limit:  b.PerUserLimit,
		ttl:    b.ClaimUntil.Sub(s.now()) + idempotencyGrace,
	}, nil
}

// landSlot 把同一个 slot 的一批写进库里。三步：
//
//  1. 逐条认领占用。认领和回收在 Redis 里互斥：认领到了，回收任务就不会再动它；占用不在的丢掉。
//     占用不在有两种：重复投递而上一次已经做完并结清（券在库里）；被回收了，或者 Redis 把它丢了（券不在库里）。
//     后一种的用户得到过 200，记进 coupon.claim.lost。不替他照样写进去：回收已经把这一张还给了闸门，
//     闸门会把它放给另一个人，两边都写就要靠库来拒掉其中一个，丢的人数一样，还多绕一圈。
//  2. 一个事务写这一批（landTx），配额在事务里数清楚要几张之后再要。
//  3. 提交之后结束占用：写进去的结清（数量不加回，已经发出去了），被库拒掉的按原因拒绝（stockgate.Reject）。
//
// 第 2 步提交之后、第 3 步做完之前崩溃：占用留在“已认领”里，消息会重新投递，事务认出券已经在库里，再结清一次。
func (s *Service) landSlot(ctx context.Context, slot int, ls []*landing) (stats landStats, err error) {
	now := s.now()
	var live, gone []*landing
	for _, l := range ls {
		var held bool
		err := s.gateCallWithin(ctx, landGateTimeout, func(ctx context.Context) (err error) {
			_, held, err = s.gate.Claim(ctx, l.coupon.ID, now)
			return err
		})
		if err != nil {
			return stats, fmt.Errorf("claim hold %d: %w", l.coupon.ID, err)
		}
		if held {
			live = append(live, l)
		} else {
			gone = append(gone, l)
		}
	}
	// 占用不在的那些，看券在不在库里。在认领之后读：占用是在事务提交之后才结清的，所以“占用不在了”而券是别人刚写的，
	// 这里一定读得到。平时没有这样的消息，不读。
	ids := make([]int64, len(gone))
	for i, l := range gone {
		ids[i] = l.coupon.ID
	}
	existing, err := s.store.ExistingCoupons(ctx, slot, ids)
	if err != nil {
		return stats, err
	}
	for _, l := range gone {
		if _, ok := existing[l.coupon.ID]; ok {
			landSkipped.Add(ctx, 1)
			continue
		}
		stats.lost++
		claimsLost.Add(ctx, 1, lostHoldGone)
		s.logger.ErrorContext(ctx, "claim was queued but its hold is gone (reaped, or lost by Redis), the user had been told it succeeded",
			"user_coupon_id", l.coupon.ID, "user_id", l.coupon.UserID, "batch_id", l.coupon.BatchID)
	}
	if len(live) == 0 {
		return stats, nil
	}

	tctx, cancel := context.WithTimeout(ctx, landTxTimeout)
	err = retry.Do(tctx, s.txRetry, func(ctx context.Context, _ int) error {
		return s.store.InSlotTx(ctx, slot, func(tx *store.Tx) error { return landTx(ctx, tx, live, s.grantUpTo) })
	})
	cancel()
	if err != nil {
		return stats, fmt.Errorf("land %d claims in slot %d: %w", len(live), slot, err)
	}
	landBatchSize.Record(ctx, int64(len(live)))

	for _, l := range live {
		if l.outcome == landDone {
			stats.landed++
			landDelay.Record(ctx, now.Sub(l.coupon.ClaimedAt).Seconds())
		}
	}
	// 先记数再结清：结清失败时这一批会重来，重来时这些券已经在库里，不会再记一遍。
	if stats.landed > 0 {
		couponsClaimed.Add(ctx, int64(stats.landed))
	}
	for _, l := range live {
		rejected, err := s.finishHold(ctx, l)
		if rejected {
			stats.lost++
		}
		if err != nil {
			return stats, err
		}
	}
	return stats, nil
}

// grantUpTo 向全局库要配额，让 slot 在这个批次里的累计配额至少是 target，返回现在的累计配额（全局分完了时可能不到 target）。
func (s *Service) grantUpTo(ctx context.Context, batchID int64, slot int, target int64) (int64, error) {
	g, found, err := s.store.GrantUpTo(ctx, batchID, slot, target)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, kafkax.Permanent(fmt.Errorf("coupon batch %d not found while granting quota", batchID))
	}
	if g.Granted > 0 {
		quotaGrants.Add(ctx, 1)
	}
	return g.Quota, nil
}

// landTx 是落库的事务。结果写在每条的 outcome 上；事务可能因为死锁重来，开头把它们清掉。
//
// 分三段：
//
//  1. 先锁这一批涉及的每个批次在这个 slot 上的配额行（按批次号从小到大），再按消息的次序，每一条：
//     锁用户的计数行，按幂等键查重，用户的已领数加一（带条件）。过了这三关的是“要写的”。
//  2. 数出每个批次要写几张，手里的配额不够就向全局库要（grant），要多少给多少，把这个 slot 的配额提上去。
//  3. 按次序写券和流水；全局也分完了、写不下的那几条把刚加的已领数减回去，记成没有配额。最后每个批次改一次已领数。
//
// 语句和第一版的领券是同一组，只是配额行一批只改一次。
//
// 为什么配额要在事务中间去另一个库要，而不是事务之前要好：之前只能估（这一批有几条消息），估多了的那些
// （重复投递的、被每人限领拒掉的）会留在这个 slot 上。闸门放进来的人数正好是总量，一个 slot 多拿一张，
// 尾声时就有另一个 slot 的人要不到（设计文档的 4.2）。事务里过了第 1 段才知道准数。
// 这不是跨库的事务：全局库那一步自己先提交。它提交了、这个事务却没有提交（崩溃、回滚）时，全局记的累计配额比
// 这个 slot 用上的多；消息会重新投递到同一个 slot，要的是同一个累计目标值，全局不会再分一次，这个事务把它提上来用掉。
// 和第一版“两步之间崩溃”的修法一样，靠的都是带累计值。
//
// 配额行先锁：同一个 slot 的落库只有一个消费者在做（一个分区），再平衡时短暂重叠的两个在这里排成一队。
// 第一版把配额行放在最后是因为它每张券一个事务，放在前面等于让整个 slot 的事务首尾相接；
// 两版不会在同一行上碰见，一个批次只有一种领法。
func landTx(ctx context.Context, tx *store.Tx, live []*landing,
	grant func(ctx context.Context, batchID int64, slot int, target int64) (int64, error),
) error {
	quotas := map[int64]store.SlotQuota{}
	for _, l := range live {
		l.outcome, l.other = landSkip, 0
		quotas[l.coupon.BatchID] = store.SlotQuota{}
	}
	batchIDs := slices.Sorted(maps.Keys(quotas))
	for _, id := range batchIDs {
		q, _, err := tx.SlotQuotaForUpdate(ctx, id)
		if err != nil {
			return err
		}
		quotas[id] = q
	}

	// 第 1 段。
	want := map[int64]int64{}
	var writing []*landing
	for _, l := range live {
		c := l.coupon
		if err := tx.LockUserClaim(ctx, c.UserID, c.BatchID); err != nil {
			return err
		}
		old, found, err := tx.UserCouponByClaimKey(ctx, c.UserID, c.ClaimKey)
		if err != nil {
			return err
		}
		if found {
			l.outcome = landExisting
			if old.ID != c.ID {
				l.outcome, l.other = landDuplicate, old.ID
			}
			continue
		}
		ok, err := tx.IncUserClaim(ctx, c.UserID, c.BatchID, l.limit)
		if err != nil {
			return err
		}
		if !ok {
			l.outcome = landUserLimit
			continue
		}
		want[c.BatchID]++
		writing = append(writing, l)
	}

	// 第 2 段。
	left := map[int64]int64{}
	for _, id := range batchIDs {
		q := quotas[id]
		if target := q.Claimed + want[id]; q.Quota < target {
			granted, err := grant(ctx, id, tx.Slot(), target)
			if err != nil {
				return err
			}
			if granted > q.Quota {
				if err := tx.RaiseSlotQuota(ctx, id, granted); err != nil {
					return err
				}
				q.Quota = granted
			}
		}
		left[id] = q.Quota - q.Claimed
	}

	// 第 3 段。
	used := map[int64]int64{}
	for _, l := range writing {
		c := l.coupon
		if used[c.BatchID] >= left[c.BatchID] {
			ok, err := tx.DecUserClaim(ctx, c.UserID, c.BatchID)
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("claim count of user %d in batch %d vanished inside the transaction", c.UserID, c.BatchID)
			}
			l.outcome = landNoStock
			continue
		}
		inserted, err := tx.InsertUserCoupon(ctx, c)
		if err != nil {
			return err
		}
		if !inserted {
			// 幂等键刚查过（拿着这个用户的计数行的锁），撞的只能是券号：同一个券号在库里对着另一个键。数据不对，重试没有用。
			return kafkax.Permanent(fmt.Errorf("coupon %d already exists under another idempotency key", c.ID))
		}
		if err := tx.InsertFlow(ctx, c.ID, c.UserID, store.FlowClaim, 0, c.ClaimedAt); err != nil {
			return err
		}
		used[c.BatchID]++
		l.outcome = landDone
	}
	for _, id := range batchIDs {
		if used[id] == 0 {
			continue
		}
		ok, err := tx.AddSlotClaimed(ctx, id, used[id])
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("claimed of batch %d in slot %d would pass its quota under the row lock", id, tx.Slot())
		}
	}
	return nil
}

// finishHold 在事务提交之后结束一条的占用。
//
// 被库拒掉的不能用 Abort：闸门是因为丢了数据才多放的，把这笔占用扣的数原样加回去，下一个人照样被放行、照样被拒
// （见 stockgate.Reject）。所以库说没有配额的，数量不加回；库说到上限、或者这个键早有一张券的，用户的已领数不减。
// 这样每拒一笔，闸门里的偏差就小一份，丢失的人数不超过偏差本身。
func (s *Service) finishHold(ctx context.Context, l *landing) (rejected bool, err error) {
	c := l.coupon
	var (
		ended bool
		lost  = lostNoStock
		why   = stockgate.RejectNoStock
	)
	err = s.gateCallWithin(ctx, landGateTimeout, func(ctx context.Context) (err error) {
		switch l.outcome {
		case landDone, landExisting:
			_, err = s.gate.Settle(ctx, c.ID)
			return err
		case landUserLimit:
			lost, why = lostUserLimit, stockgate.RejectUserLimit
		case landDuplicate:
			lost, why = lostDuplicate, stockgate.RejectUserLimit
		case landNoStock:
		default:
			return nil
		}
		ended, err = s.gate.Reject(ctx, c.ID, why)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("finish hold %d: %w", c.ID, err)
	}
	if !ended {
		return false, nil // 结清了；或者是重复投递，上一次已经拒绝过、记过数了
	}
	claimsLost.Add(ctx, 1, lost)
	s.logger.ErrorContext(ctx, "claim admitted by the gate was rejected by the database, the user had been told it succeeded",
		"user_coupon_id", c.ID, "user_id", c.UserID, "batch_id", c.BatchID, "outcome", int(l.outcome))
	if l.outcome == landDuplicate && l.ttl > 0 {
		// 把键指回原来的那张券，之后带这个键的重放在闸门里就得到它。指不成也没有关系：键没有了，重放会再走一遍到这里。
		err := s.gateCallWithin(ctx, landGateTimeout, func(ctx context.Context) error {
			return s.gate.PointIdempotency(ctx, c.UserID, c.ClaimKey, l.other, batchHash(c.BatchID), l.ttl)
		})
		if err != nil {
			s.logger.WarnContext(ctx, "idempotency key not pointed back to the original coupon", "user_coupon_id", l.other, "error", err.Error())
		}
	}
	return true, nil
}
