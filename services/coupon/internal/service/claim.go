package service

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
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
// 要保证两件事：批次不超发，一个用户不超过限领。两件事都靠带条件的更新，在一个事务里：
//
//  1. 锁住这个用户在这个批次里的计数行（没有就建）。同一个用户的并发请求在这里排队。
//  2. 按幂等键查一遍：这个键已经领过，就返回那一张，什么都不改。
//  3. 用户的已领数加一，条件是还没到上限。
//  4. 插入券，写流水。
//  5. 批次的已领数加一，条件是还没领完。
//
// 任何一步的条件不成立，整个事务回滚，前面几步等于没发生。
//
// 批次那一行是所有人都要改的热点，放在最后：行锁从更新开始拿到提交，放在最后，它被占着的时间就只有
// 这一条更新加上提交，不包含前面几条语句。所有领券的事务加锁的次序都一样（先用户的行、后批次的行），不会死锁。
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

	// 已经领完的批次不进事务。但重放要先于它：以前用这个键领到过的人，领完之后重试仍然要拿到那张券。
	if _, gone := s.soldOut.Load(batchID); gone {
		var prev store.UserCoupon
		err = s.dbCall(ctx, func(ctx context.Context) error {
			prev, found, err = s.store.GetUserCouponByClaimKey(ctx, userID, key)
			return err
		})
		if err != nil {
			return c, t, false, err
		}
		if !found {
			return c, t, false, errx.New(codes.FailedPrecondition, errx.ReasonCouponSoldOut, "coupon batch %d is sold out", batchID)
		}
		return s.replay(ctx, prev, batchID)
	}

	now := s.now()
	id, err := s.ids.Next(userID)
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
	err = s.inTx(ctx, func(tx *store.Tx) error {
		prev = nil // 事务可能因为死锁重来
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
		ok, err = tx.IncBatchClaimed(ctx, batchID)
		if err != nil {
			return err
		}
		if !ok {
			return errx.New(codes.FailedPrecondition, errx.ReasonCouponSoldOut, "coupon batch %d is sold out", batchID)
		}
		return nil
	})
	if errx.Is(err, errx.ReasonCouponSoldOut) {
		s.soldOut.Store(batchID, struct{}{})
	}
	if err != nil {
		return c, t, false, err
	}
	if prev != nil {
		return s.replay(ctx, *prev, batchID)
	}
	return fresh, t, true, nil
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
	err := s.dbCall(ctx, func(ctx context.Context) (err error) {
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
