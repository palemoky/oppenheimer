package service

import (
	"cmp"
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
// 提交拿掉之后剩下的是往返的次数。第一次上集群时一批的语句是逐条发的（每张券四五条语句，外加认领、结清各一次
// Redis 往返），提交每秒只有 7 次，一个 slot 每秒却只落 86 到 100 张。所以现在一批是固定的几条多行语句，
// 认领和结清各一条管道：往返的次数不随张数涨。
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
	// first 不是 nil 时，这一条和同一批里排在前面的 first 是同一个用户的同一个幂等键，结果跟着它定（见 landTx）。
	first *landing
}

// HandleClaims 是 coupon.claims 的批处理函数（kafkax.BatchHandler）。
//
// 一批来自一个分区，正常情况下就是一个 slot（发的时候指定了分区）。不依赖这一点：按用户号重新算 slot 再分组，
// 分区数配错时只是一批拆成几个事务。
//
// 返回错误时这一批会被重试、再退回逐条。每一步都可以重做：认领已认领的占用没有关系；库里已经有的券在事务里认得出来；
// 结清、拒绝对不存在的占用什么都不做。数据本身不对的（解不出来、批次不存在）标成 Permanent 进死信。
//
// 这一批没有做成（不是数据本身不对，也不是自己被取消）时，在闸门里记一笔“落库跟不上”，回收任务看到就先不回收
// （noteLandingBehind）。
func (s *Service) HandleClaims(ctx context.Context, msgs []kafkax.Message) error {
	_, err := s.handleClaims(ctx, msgs)
	if err != nil && ctx.Err() == nil && !kafkax.IsPermanent(err) {
		s.noteLandingBehind(ctx)
	}
	return err
}

// behindMarkEvery 是这个进程往闸门里写“落库跟不上”的最小间隔。记号的精度只要远小于回收任务等的那一分钟。
const behindMarkEvery = time.Second

// noteLandingBehind 在闸门里记一笔“落库这会儿跟不上”。两种时候调：一批没有落成（库不通、事务超时），
// 或者手里的消息已经排了超过背压许诺的等待（MaxWait）。
//
// 为什么要记：回收任务认孤儿只看“占用多久没被认领”。落库停住的时候，排在后面的消息的占用同样没人认领，
// 过了宽限期就被还掉，而这些用户已经得到过 200。2026-12-22 断库 3 分钟的实验里这样丢了 10921 个人：
// 落库的消费者一直在重试手里那一批（那一批已经认领，回收任务不会动），后面排着的一万多条全被当成了孤儿。
// 记号写在闸门里而不是进程里：回收任务只在一个副本上跑，落库停住的可能是另一个副本。
//
// 写不进去只记日志：闸门自己不可用时回收任务也回收不了，恢复之后它另有一段不回收的时间（GateReaper.RunOnce）。
func (s *Service) noteLandingBehind(ctx context.Context) {
	if s.gate == nil {
		return // 没有闸门的服务不该在消费 coupon.claims（handleClaims 已经报错了），也没有地方可记
	}
	now := s.now()
	if last := s.behindMarkedAt.Load(); last != 0 {
		if d := now.Sub(time.Unix(0, last)); d >= 0 && d < behindMarkEvery {
			return
		}
	}
	err := s.gateCallWithin(ctx, landGateTimeout, func(ctx context.Context) error { return s.gate.MarkLandingBehind(ctx, now) })
	if err != nil {
		s.logger.WarnContext(ctx, "could not mark the coupon landing as behind, the reaper may return queued holds", "error", err)
		return
	}
	s.behindMarkedAt.Store(now.UnixNano())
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
//  1. 认领占用（一条管道）。认领和回收在 Redis 里互斥：认领到了，回收任务就不会再动它；占用不在的丢掉。
//     占用不在有两种：重复投递而上一次已经做完并结清（券在库里）；被回收了，或者 Redis 把它丢了（券不在库里）。
//     后一种的用户得到过 200，记进 coupon.claim.lost。不替他照样写进去：回收已经把这一张还给了闸门，
//     闸门会把它放给另一个人，两边都写就要靠库来拒掉其中一个，丢的人数一样，还多绕一圈。
//  2. 一个事务写这一批（landTx），配额在事务里数清楚要几张之后再要。
//  3. 提交之后结束占用：写进去的结清（数量不加回，已经发出去了；一条管道），被库拒掉的按原因拒绝（stockgate.Reject，
//     平时没有，逐条做）。
//
// 第 2 步提交之后、第 3 步做完之前崩溃：占用留在“已认领”里，消息会重新投递，事务认出券已经在库里，再结清一次。
func (s *Service) landSlot(ctx context.Context, slot int, ls []*landing) (stats landStats, err error) {
	now := s.now()
	all := make([]int64, len(ls))
	for i, l := range ls {
		all[i] = l.coupon.ID
	}
	var held []bool
	err = s.gateCallWithin(ctx, landGateTimeout, func(ctx context.Context) (err error) {
		held, err = s.gate.ClaimMany(ctx, all, now)
		return err
	})
	if err != nil {
		return stats, fmt.Errorf("claim %d holds in slot %d: %w", len(ls), slot, err)
	}
	// 手里的消息已经排了超过背压许诺的等待：落库在消化积压，排在后面的只会更久。告诉回收任务先别回收。
	// 在认领之后、写库之前记：这一批要是在库上卡住，记号已经在了。
	if wait := s.gateCfg.Backlog.MaxWait; wait > 0 {
		oldest := ls[0].coupon.ClaimedAt
		for _, l := range ls[1:] {
			if l.coupon.ClaimedAt.Before(oldest) {
				oldest = l.coupon.ClaimedAt
			}
		}
		if now.Sub(oldest) >= wait {
			s.noteLandingBehind(ctx)
		}
	}
	var live, gone []*landing
	for i, l := range ls {
		if held[i] {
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
	var settle []int64
	for _, l := range live {
		if l.outcome == landDone || l.outcome == landExisting {
			settle = append(settle, l.coupon.ID)
		}
	}
	err = s.gateCallWithin(ctx, landGateTimeout, func(ctx context.Context) error { return s.gate.SettleMany(ctx, settle) })
	if err != nil {
		return stats, fmt.Errorf("settle %d holds in slot %d: %w", len(settle), slot, err)
	}
	for _, l := range live {
		if l.outcome == landDone || l.outcome == landExisting {
			continue
		}
		rejected, err := s.rejectHold(ctx, l)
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
// 分三段，语句的条数不随这一批的张数涨（一个批次的一批是八条语句）：
//
//  1. 先锁这一批涉及的每个批次在这个 slot 上的配额行（按批次号从小到大），再一条语句锁住这一批所有用户的计数行、
//     一条读出各自的已领数、一条按幂等键查出已经有券的。然后在内存里按消息的次序过三关：
//     这个键已经有券了没有、同一批里前面有没有同一个键、用户到上限了没有。过了的是“要写的”。
//  2. 数出每个批次要写几张，手里的配额不够就向全局库要（grant），要多少给多少，把这个 slot 的配额提上去。
//  3. 按次序把配额分给要写的；全局也分完了、分不到的记成没有配额。然后各一条语句：给用户的已领数加上去、
//     写券、写流水、每个批次改一次已领数。
//
// 判断挪到了内存里，靠的是第 1 段拿着的锁：计数行锁着，别的事务改不了这些用户在这个批次里的已领数；配额行锁着，
// 同一个 slot 的另一个落库事务进不来。更新仍然带条件（AddUserClaims、AddSlotClaimed），条件不成立就整个回滚：
// 和第一版一样，不让“先读后写”成为唯一的保证。
//
// 同一批里同一个用户的同一个幂等键出现两次（first）：受理时重放会把消息再发一遍（replayGated），两条都在这一批里
// 是正常的，券号相同，后一条跟着前一条（前一条写了，它就是“以前写过”）。券号不同只在 Redis 丢了幂等键之后才有，
// 后一条是“这个键已经有另一张券”；前一条自己被拒时它跟着被拒。逐条发语句的那一版在这里是错的：
// 后一条查键时前一条还没插入，两条都去插，第二条撞唯一键，整批被当成数据错误。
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
	limits := map[int64]int32{}
	pairs := make([]store.UserBatch, len(live))
	keys := make([]store.ClaimKeyRef, len(live))
	for i, l := range live {
		l.outcome, l.other, l.first = landSkip, 0, nil
		quotas[l.coupon.BatchID] = store.SlotQuota{}
		limits[l.coupon.BatchID] = l.limit
		pairs[i] = store.UserBatch{UserID: l.coupon.UserID, BatchID: l.coupon.BatchID}
		keys[i] = store.ClaimKeyRef{UserID: l.coupon.UserID, Key: l.coupon.ClaimKey}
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
	counts, err := tx.LockUserClaims(ctx, pairs)
	if err != nil {
		return err
	}
	have, err := tx.CouponsByClaimKeys(ctx, keys)
	if err != nil {
		return err
	}
	var (
		want    = map[int64]int64{}
		firsts  = map[store.ClaimKeyRef]*landing{}
		writing []*landing
		repeats []*landing
	)
	for i, l := range live {
		c := l.coupon
		if id, ok := have[keys[i]]; ok {
			l.outcome = landExisting
			if id != c.ID {
				l.outcome, l.other = landDuplicate, id
			}
			continue
		}
		if f, ok := firsts[keys[i]]; ok {
			l.first = f
			repeats = append(repeats, l)
			continue
		}
		firsts[keys[i]] = l
		if counts[pairs[i]] >= l.limit {
			l.outcome = landUserLimit
			continue
		}
		counts[pairs[i]]++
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
	var (
		used    = map[int64]int64{}
		added   = map[store.UserBatch]int32{}
		coupons []store.UserCoupon
	)
	for _, l := range writing {
		c := l.coupon
		if used[c.BatchID] >= left[c.BatchID] {
			l.outcome = landNoStock
			continue
		}
		used[c.BatchID]++
		added[store.UserBatch{UserID: c.UserID, BatchID: c.BatchID}]++
		coupons = append(coupons, c)
		l.outcome = landDone
	}
	// 已领数按“哪个批次、加几”分组，每组一条语句。一个人在一批里领到两张（每人限领不止 1 张）才会有加 2 的组。
	type step struct {
		batchID int64
		n       int32
	}
	groups := map[step][]int64{}
	for ub, n := range added {
		g := step{batchID: ub.BatchID, n: n}
		groups[g] = append(groups[g], ub.UserID)
	}
	steps := slices.SortedFunc(maps.Keys(groups), func(a, b step) int {
		return cmp.Or(cmp.Compare(a.batchID, b.batchID), cmp.Compare(a.n, b.n))
	})
	for _, g := range steps {
		users := groups[g]
		slices.Sort(users) // 和 LockUserClaims 一样按主键的次序
		if err := tx.AddUserClaims(ctx, g.batchID, users, g.n, limits[g.batchID]); err != nil {
			return err
		}
	}
	inserted, err := tx.InsertUserCoupons(ctx, coupons)
	if err != nil {
		return err
	}
	if !inserted {
		return landCollision(ctx, tx, coupons)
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

	for _, l := range repeats {
		f := l.first
		switch {
		case l.coupon.ID == f.coupon.ID && f.outcome == landDone:
			l.outcome = landExisting
		case l.coupon.ID != f.coupon.ID && f.outcome == landDone:
			l.outcome, l.other = landDuplicate, f.coupon.ID
		default:
			l.outcome, l.other = f.outcome, f.other
		}
	}
	return nil
}

// landCollision 在多行插入撞上唯一键之后说清楚是哪一种，返回的错误决定这一批的去向。
//
// 幂等键在这个事务里刚查过，撞的多半是券号：同一个券号在库里对着另一个键。数据不对，重试没有用，标成 Permanent
// （消费者会退回逐条，只有那一条进死信）。券号都不在库里时撞的是幂等键：查过之后有别的事务用同一个键写了一张
// （计数行的锁只管这一个批次，同一个用户拿同一个键去领另一个批次不归它管）。重来一遍就认得出来。
func landCollision(ctx context.Context, tx *store.Tx, coupons []store.UserCoupon) error {
	ids := make([]int64, len(coupons))
	for i, c := range coupons {
		ids[i] = c.ID
	}
	// 撞唯一键只回滚那一条语句，事务还能接着读。
	existing, err := tx.ExistingCoupons(ctx, ids)
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		return kafkax.Permanent(fmt.Errorf("%d of %d coupons already exist under another idempotency key, first %d",
			len(existing), len(coupons), slices.Min(slices.Collect(maps.Keys(existing)))))
	}
	return errors.New("an idempotency key was taken by another transaction after this one read it, retrying")
}

// rejectHold 在事务提交之后结束一条被库拒掉的占用。
//
// 不能用 Abort：闸门是因为丢了数据才多放的，把这笔占用扣的数原样加回去，下一个人照样被放行、照样被拒
// （见 stockgate.Reject）。所以库说没有配额的，数量不加回；库说到上限、或者这个键早有一张券的，用户的已领数不减。
// 这样每拒一笔，闸门里的偏差就小一份，丢失的人数不超过偏差本身。
func (s *Service) rejectHold(ctx context.Context, l *landing) (rejected bool, err error) {
	c := l.coupon
	lost, why := lostNoStock, stockgate.RejectNoStock
	switch l.outcome {
	case landUserLimit:
		lost, why = lostUserLimit, stockgate.RejectUserLimit
	case landDuplicate:
		lost, why = lostDuplicate, stockgate.RejectUserLimit
	case landNoStock:
	case landSkip, landDone, landExisting:
		return false, nil
	}
	var ended bool
	err = s.gateCallWithin(ctx, landGateTimeout, func(ctx context.Context) (err error) {
		ended, err = s.gate.Reject(ctx, c.ID, why)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("finish hold %d: %w", c.ID, err)
	}
	if !ended {
		return false, nil // 重复投递，或者同一批里的同一张券：上一次已经拒绝过、记过数了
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
