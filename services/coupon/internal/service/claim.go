package service

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/idgen"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

const (
	maxIdempotencyKeyLen = 64
	defaultPageSize      = 20
	maxPageSize          = 100
)

// Claim 实现 CouponServiceServer：领一张券。
//
// 要保证两件事：批次不超发，一个用户不超过限领。两件事都靠带条件的更新，在用户所在 slot 的一个事务里：
//
//  1. 锁住这个用户在这个批次里的计数行（没有就建）。同一个用户的并发请求在这里排队。
//  2. 按幂等键查一遍：这个键已经领过，就返回那一张，什么都不改。
//  3. 用户的已领数加一，条件是还没到上限。
//  4. 插入券，写流水。
//  5. 这个 slot 在这个批次里的已领数加一，条件是没超过这个 slot 分到的配额。
//
// 任何一步的条件不成立，整个事务回滚，前面几步等于没发生。
//
// 批次的库存不在这个库里：全局库的批次行只记“分出去多少”，每个 slot 手里有一份配额（设计文档 8b（四）第 4 节，ADR-0070）。
// 第 5 步发现配额用完时事务回滚，到事务外面向全局库要一份（refill），要到了把整个事务重做，要不到就是领完了。
// 不超发靠四条各自在一个库里成立的关系连起来（设计文档的 4.3），不靠跨库的事务。
//
// 配额那一行是这个 slot 上所有人都要改的热点，放在最后：行锁从更新开始拿到提交，放在最后，它被占着的时间就只有
// 这一条更新加上提交，不包含前面几条语句。所有领券的事务加锁的次序都一样（先用户的行、后配额的行），不会死锁。
func (s *Service) Claim(ctx context.Context, req *couponv1.ClaimRequest) (*couponv1.ClaimResponse, error) {
	userID, batchID, key := req.GetUserId(), req.GetBatchId(), req.GetIdempotencyKey()
	otelx.SetUser(ctx, userID)
	switch {
	case userID <= 0:
		return nil, invalidArgument("user_id must be positive")
	case batchID <= 0:
		return nil, invalidArgument("batch_id must be positive")
	case key == "" || len(key) > maxIdempotencyKeyLen:
		return nil, invalidArgument("idempotency_key must be 1 to %d characters", maxIdempotencyKeyLen)
	}

	c, t, claimed, err := s.claim(ctx, userID, batchID, key)
	if err != nil {
		if reason := errx.Reason(err); reason != "" {
			claimRejections.Add(ctx, 1, rejectionOpt(reason))
		}
		return nil, s.toStatus(ctx, "claim", err, "user_id", userID, "batch_id", batchID)
	}
	if claimed {
		couponsClaimed.Add(ctx, 1)
	}
	return &couponv1.ClaimResponse{Coupon: toProtoCoupon(c, t, s.now())}, nil
}

// claim 返回领到的券和它的模板；claimed 为 false 表示这是幂等重放，券是以前领的。
func (s *Service) claim(ctx context.Context, userID, batchID int64, key string) (c store.UserCoupon, t store.Template, claimed bool, err error) {
	b, found, err := s.batch(ctx, batchID)
	if err != nil {
		return c, t, false, err
	}
	if !found {
		return c, t, false, errx.New(codes.NotFound, errx.ReasonCouponBatchNotFound, "coupon batch %d not found", batchID)
	}
	t, found, err = s.template(ctx, b.TemplateID)
	if err != nil {
		return c, t, false, err
	}
	if !found {
		return c, t, false, errors.New("coupon batch refers to a missing template")
	}

	if b.Gated {
		// 第二版：闸门放行、按批落库（gated.go）。claimed 留给落库的时候记：这里返回的券可能还没有写进库里。
		c, t, err = s.claimGated(ctx, b, t, userID, key)
		return c, t, false, err
	}

	slot := s.store.SlotOfUser(userID)
	sb := slotBatch{batchID: batchID, slot: slot}

	// 在这个 slot 上已经领完的批次不进事务。
	if _, gone := s.soldOut.Load(sb); gone {
		return s.claimSoldOut(ctx, userID, batchID, key, slot)
	}

	now := s.now()
	id, err := s.nextID(ctx, userID)
	if err != nil {
		return c, t, false, err
	}
	fresh := store.UserCoupon{
		ID: id, UserID: userID, BatchID: batchID, TemplateID: t.ID, Status: store.CouponAvailable,
		ClaimKey: key, ClaimedAt: now,
	}
	fresh.ValidFrom, fresh.ValidUntil = validity(t, now)
	fresh.RemindAt = remindAt(fresh.ValidFrom, fresh.ValidUntil, now, s.remindLead)

	var prev *store.UserCoupon
	tx := func(tx *store.Tx) error {
		prev = nil // 事务可能因为死锁重来，也可能在要到配额之后重做
		if err := tx.LockUserClaim(ctx, userID, batchID); err != nil {
			return err
		}
		old, found, err := tx.UserCouponByClaimKey(ctx, userID, key)
		if err != nil {
			return err
		}
		if found {
			prev = &old
			return nil
		}
		// 时间的判断放在重放之后：领取时间过了之后，带着旧键的重试仍然拿得到以前领的那张。
		if now.Before(b.ClaimFrom) || !now.Before(b.ClaimUntil) || !now.Before(fresh.ValidUntil) {
			return errx.New(codes.FailedPrecondition, errx.ReasonCouponBatchNotOpen, "coupon batch %d is not open for claiming", batchID)
		}
		ok, err := tx.IncUserClaim(ctx, userID, batchID, b.PerUserLimit)
		if err != nil {
			return err
		}
		if !ok {
			return errx.New(codes.FailedPrecondition, errx.ReasonCouponClaimLimitReached,
				"user has claimed %d coupons from batch %d, the limit", b.PerUserLimit, batchID)
		}
		inserted, err := tx.InsertUserCoupon(ctx, fresh)
		if err != nil {
			return err
		}
		if !inserted {
			// 幂等键上面刚查过，而且查的时候已经拿着这个用户的计数行的锁；主键是新生成的。两个都不该撞。
			return errors.New("coupon insert hit a duplicate key under lock")
		}
		if err := tx.InsertFlow(ctx, fresh.ID, userID, store.FlowClaim, 0, now); err != nil {
			return err
		}
		ok, err = tx.IncSlotClaimed(ctx, batchID)
		if err != nil {
			return err
		}
		if !ok {
			return errQuotaExhausted
		}
		return nil
	}
	// 快的一条路：这个进程见过这个 slot 手里有配额，直接做事务。平时的领券都走这里，只碰这一个库。
	err = errQuotaExhausted
	if _, ok := s.primed.Load(sb); ok {
		err = s.inTx(ctx, slot, tx)
	}
	// 慢的一条路：配额用完了，或者这个进程还没见过这个 slot 的配额（刚启动）。见 claimSlow。
	if errors.Is(err, errQuotaExhausted) {
		var soldOut bool
		soldOut, err = s.claimSlow(ctx, sb, tx)
		if soldOut {
			return s.claimSoldOut(ctx, userID, batchID, key, slot)
		}
	}
	if err != nil {
		return c, t, false, err
	}
	if prev != nil {
		return s.replay(ctx, *prev, batchID)
	}
	return fresh, t, true, nil
}

// claimSoldOut 是批次在这个 slot 上领完之后的答复。重放先于“领完了”：以前用这个键领到过的人，
// 领完之后重试仍然要拿到那张券。
func (s *Service) claimSoldOut(ctx context.Context, userID, batchID int64, key string, slot int) (store.UserCoupon, store.Template, bool, error) {
	var (
		prev  store.UserCoupon
		found bool
	)
	err := s.shardCall(ctx, slot, func(ctx context.Context) (err error) {
		prev, found, err = s.store.GetUserCouponByClaimKey(ctx, userID, key)
		return err
	})
	if err != nil {
		return store.UserCoupon{}, store.Template{}, false, err
	}
	if !found {
		return store.UserCoupon{}, store.Template{}, false,
			errx.New(codes.FailedPrecondition, errx.ReasonCouponSoldOut, "coupon batch %d is sold out", batchID)
	}
	return s.replay(ctx, prev, batchID)
}

// claimSlow 是领券慢的一条路：先保证这个 slot 手里有配额（没有就向全局库要一份，refill），再做领券的事务。
// 同一个进程里同一个（批次, slot）同时只有一个请求在这条路上，其余的排队。soldOut 为 true 表示在这个 slot 上领完了。
//
// 为什么要一份和领一张要排在同一把锁里面：配额用完的那一刻，这个 slot 上所有在途的请求一起到这里。
// 如果只把“要一份”排队、领券各做各的，尾声时一份只有一张，要到它的请求常常被别人领走，白要一次再来。
// 排着队一个一个“看一眼有没有、没有就要、领”，要到的那一张就是自己的。这把锁不增加等待：
// 这些请求本来就要在这个 slot 的配额行上排队。
//
// 还是可能被抢：走快的那条路的请求、别的副本不看这把锁。所以重做有上限，到了上限答“暂时不可用”，
// 客户端带着同一个幂等键重试。
//
// 为什么不让第一次领券也先做事务、失败了再来要配额：领券事务的第一步是给用户的计数行加锁（没有就插入）。
// 同一个用户的几个请求同时到，第一个插入、其余的等它；它因为没有配额而回滚的话，等着的几个同时拿到共享锁、
// 又都要插入，互相死锁。让“还不知道有没有配额”的请求先来这里，事务就不会在平常的情形下回滚。
func (s *Service) claimSlow(ctx context.Context, sb slotBatch, tx func(*store.Tx) error) (soldOut bool, err error) {
	v, _ := s.refills.LoadOrStore(sb, make(chan struct{}, 1))
	gate := v.(chan struct{})
	select {
	case gate <- struct{}{}:
	case <-ctx.Done():
		return false, ctx.Err()
	}
	defer func() { <-gate }()

	for range maxClaimAttempts {
		left, err := s.refill(ctx, sb)
		if err != nil {
			return false, err
		}
		if left <= 0 {
			// 这个 slot 的配额用完了，全局也分完了。两个数都只增不减，这个结论不会过时。
			s.soldOut.Store(sb, struct{}{})
			return true, nil
		}
		s.primed.Store(sb, struct{}{})
		if err := s.inTx(ctx, sb.slot, tx); !errors.Is(err, errQuotaExhausted) {
			return false, err
		}
	}
	return false, errx.Degraded(errx.ReasonCouponUnavailable, "coupon batch %d: quota was taken %d times in a row", sb.batchID, maxClaimAttempts)
}

// maxClaimAttempts 是 claimSlow 里“要到了配额、事务却发现又用完了”的重做上限。
const maxClaimAttempts = 5

// errQuotaExhausted 表示领券的事务发现这个 slot 的配额用完了。只在 claim 和它的事务之间传，不会返回给调用方。
var errQuotaExhausted = errors.New("slot quota exhausted")

// refill 给一个 slot 要一份配额，返回这个 slot 现在还能领几张；0 表示在这个 slot 上领完了（全局也分完了）。
//
// 两步，在两个库里，不在一个事务里（设计文档 8b（四）的 4.2）：
//
//  1. 全局库：批次的 allocated 和这个 slot 的累计配额各加一份，读出累计配额。
//  2. 分片库：把这个 slot 的配额提到那个累计值（取大的）。
//
// 带过去的是累计值，所以第 2 步重复、乱序都没有关系；两步之间崩溃，这个 slot 只是暂时少一份，
// 下一次到这里时第 1 步照样读出累计值（全局分完了也读），第 2 步补上。
//
// 调用方（claimSlow）保证同一个进程里同一个（批次, slot）同时只有一个在做。先看一眼这个 slot 手里还有没有：
// 有就不去全局库。两个副本各要一份没有害处。
func (s *Service) refill(ctx context.Context, sb slotBatch) (left int64, err error) {
	var q store.SlotQuota
	err = s.shardCall(ctx, sb.slot, func(ctx context.Context) (err error) {
		q, _, err = s.store.GetSlotQuota(ctx, sb.slot, sb.batchID)
		return err
	})
	if err != nil {
		return 0, err
	}
	if q.Quota > q.Claimed {
		return q.Quota - q.Claimed, nil
	}

	var (
		g     store.Grant
		found bool
	)
	err = s.globalCall(ctx, func(ctx context.Context) (err error) {
		g, found, err = s.store.GrantQuota(ctx, sb.batchID, sb.slot, s.grantLimit)
		return err
	})
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, errx.New(codes.NotFound, errx.ReasonCouponBatchNotFound, "coupon batch %d not found", sb.batchID)
	}
	if g.Granted > 0 {
		quotaGrants.Add(ctx, 1)
	}
	if g.Quota == 0 {
		return 0, nil // 这个 slot 从来没有分到过，全局也没有了
	}
	err = s.shardCall(ctx, sb.slot, func(ctx context.Context) (err error) {
		left, err = s.store.RaiseQuota(ctx, sb.slot, sb.batchID, g.Quota)
		return err
	})
	if err != nil {
		return 0, err
	}
	return left, nil
}

// replay 处理幂等重放：同一个键以前领到的券。上次领的是另一个批次时，这个键被用在了不同的请求上。
func (s *Service) replay(ctx context.Context, prev store.UserCoupon, batchID int64) (store.UserCoupon, store.Template, bool, error) {
	if prev.BatchID != batchID {
		return store.UserCoupon{}, store.Template{}, false, errx.New(codes.AlreadyExists, errx.ReasonIdempotencyKeyReused,
			"idempotency key was used to claim from batch %d", prev.BatchID)
	}
	t, found, err := s.template(ctx, prev.TemplateID)
	if err != nil {
		return store.UserCoupon{}, store.Template{}, false, err
	}
	if !found {
		return store.UserCoupon{}, store.Template{}, false, errors.New("coupon refers to a missing template")
	}
	return prev, t, false, nil
}

// validity 算一张在 now 领到的券的有效期 [from, until)。
func validity(t store.Template, now time.Time) (from, until time.Time) {
	if t.ValidDays > 0 {
		return now, now.Add(time.Duration(t.ValidDays) * 24 * time.Hour)
	}
	return t.ValidFrom, t.ValidUntil
}

// ListUserCoupons 实现 CouponServiceServer。
func (s *Service) ListUserCoupons(ctx context.Context, req *couponv1.ListUserCouponsRequest) (*couponv1.ListUserCouponsResponse, error) {
	userID := req.GetUserId()
	otelx.SetUser(ctx, userID)
	size := int(req.GetPageSize())
	if size == 0 {
		size = defaultPageSize
	}
	st := req.GetStatus()
	switch {
	case userID <= 0:
		return nil, invalidArgument("user_id must be positive")
	case size < 1 || size > maxPageSize:
		return nil, invalidArgument("page_size must be between 1 and %d", maxPageSize)
	case req.GetBeforeUserCouponId() < 0:
		return nil, invalidArgument("before_user_coupon_id must not be negative")
	case st < couponv1.UserCouponStatus_USER_COUPON_STATUS_UNSPECIFIED || st > couponv1.UserCouponStatus_USER_COUPON_STATUS_EXPIRED:
		return nil, invalidArgument("unknown status %d", st)
	}

	now := s.now()
	var coupons []store.UserCoupon
	err := s.shardCall(ctx, s.store.SlotOfUser(userID), func(ctx context.Context) (err error) {
		// 多取一张，用来判断还有没有下一页。
		//nolint:gosec // 状态上面校验过，只有 0 到 4
		coupons, err = s.store.ListUserCoupons(ctx, userID, store.CouponStatus(st), req.GetBeforeUserCouponId(), size+1, now)
		return err
	})
	if err != nil {
		return nil, s.toStatus(ctx, "list", err, "user_id", userID)
	}
	resp := &couponv1.ListUserCouponsResponse{}
	if len(coupons) > size {
		coupons = coupons[:size]
		resp.NextBeforeUserCouponId = coupons[size-1].ID
	}
	resp.Coupons = make([]*couponv1.UserCoupon, 0, len(coupons))
	for _, c := range coupons {
		t, found, err := s.template(ctx, c.TemplateID)
		if err != nil {
			return nil, s.toStatus(ctx, "list", err, "user_id", userID)
		}
		if !found {
			return nil, s.toStatus(ctx, "list", errors.New("coupon refers to a missing template"), "user_id", userID, "user_coupon_id", c.ID)
		}
		resp.Coupons = append(resp.Coupons, toProtoCoupon(c, t, now))
	}
	return resp, nil
}

// nextID 发一个券号。发号器暂时不能发号时返回降级错误，不是内部错误：
//
//   - 节点号的租约续不上（租约在全局库里，库不可用约 20 秒之后过期，ADR-0028）；
//   - 本机时钟被往回拨了。
//
// 两种情况下什么都还没发生，这个副本自己会好。答内部错误的话客户端看到 500，调用方的边车还把它算成 coupon 的失败、
// 连续几次就把 coupon 整个摘掉（2026-12-21 断库的实验 R1 里就是这样：库不通 20 秒之后领券从 503 变成 500，
// gateway 和 order 的边车把两个副本都摘了）。order 的受理在 K2 之后是同样的处理（submit.go）。
func (s *Service) nextID(ctx context.Context, userID int64) (int64, error) {
	id, err := s.ids.Next(userID)
	if errors.Is(err, idgen.ErrLeaseExpired) || errors.Is(err, idgen.ErrClockMovedBackwards) {
		s.logger.WarnContext(ctx, "coupon id generator cannot issue ids now, degrading", "user_id", userID, "error", err)
		return 0, errx.Degraded(errx.ReasonCouponUnavailable, "coupon ids cannot be issued now, retry later with the same idempotency key")
	}
	return id, err
}
