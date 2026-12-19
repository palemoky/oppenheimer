package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"

	commonv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/common/v1"
	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/coupon/internal/rule"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// maxLockLines 是一次 Lock 最多带的商品行数。订单的行数本来就有上限，这里只是不让一个请求带来任意大的事务。
const maxLockLines = 200

// Lock 实现 CouponServiceServer：为订单锁定一张券，算出优惠和分摊。
//
// 以 order_id 幂等。一个事务里：
//
//  1. 插入这笔订单的锁定记录（coupon_lock），已经有了就对它加排他锁。同一笔订单的并发请求在这里排队。
//  2. 已经有记录：是 RELEASED（包括先到的 Release 留下的标记）就拒绝，防止券被一笔已经结束的订单占住；
//     否则核对这次的请求和上次的是不是同一个，是就原样返回上次算出的结果。
//  3. 新插入的：锁住券，检查它属于这个用户、可用、在有效期里，按规则算优惠，把券从 AVAILABLE 改成 LOCKED，
//     把结果写进锁定记录。任何一项检查不过，事务回滚，第 1 步插的那一行也跟着消失。
//
// 加锁的次序和 Redeem、Release 一样：先订单的锁定记录，后券。
func (s *Service) Lock(ctx context.Context, req *couponv1.LockRequest) (*couponv1.LockResponse, error) {
	orderID, userID, couponID := req.GetOrderId(), req.GetUserId(), req.GetUserCouponId()
	otelx.SetOrder(ctx, orderID, userID)
	switch {
	case orderID <= 0:
		return nil, invalidArgument("order_id must be positive")
	case userID <= 0:
		return nil, invalidArgument("user_id must be positive")
	case couponID <= 0:
		return nil, invalidArgument("user_coupon_id must be positive")
	case req.GetMerchantId() <= 0:
		return nil, invalidArgument("merchant_id must be positive")
	case len(req.GetCurrency()) != 3:
		return nil, invalidArgument("currency must be a 3-letter code")
	case len(req.GetLines()) == 0 || len(req.GetLines()) > maxLockLines:
		return nil, invalidArgument("lines must have 1 to %d entries", maxLockLines)
	}
	order := rule.Order{MerchantID: req.GetMerchantId(), Currency: req.GetCurrency(), Lines: make([]rule.Line, len(req.GetLines()))}
	for i, l := range req.GetLines() {
		order.Lines[i] = rule.Line{SKUID: l.GetSkuId(), Amount: l.GetAmount()}
	}

	l, locked, err := s.lock(ctx, orderID, userID, couponID, order)
	if err != nil {
		if reason := errx.Reason(err); reason != "" {
			lockRejections.Add(ctx, 1, rejectionOpt(reason))
		}
		return nil, s.toStatus(ctx, "lock", err, "order_id", orderID, "user_coupon_id", couponID)
	}
	if locked {
		couponsLocked.Add(ctx, 1)
		discountLocked.Add(ctx, l.Discount)
	}
	resp := &couponv1.LockResponse{
		UserCouponId: l.UserCouponID,
		Discount:     &commonv1.Money{Amount: l.Discount, Currency: l.Currency},
		Lines:        make([]*couponv1.LockedLine, len(l.Lines)),
	}
	for i, ld := range l.Lines {
		resp.Lines[i] = &couponv1.LockedLine{SkuId: ld.SKUID, Discount: ld.Discount}
	}
	return resp, nil
}

// lock 返回这笔订单的锁定记录；locked 为 false 表示这是幂等重放。
func (s *Service) lock(ctx context.Context, orderID, userID, couponID int64, order rule.Order) (out store.Lock, locked bool, err error) {
	hash := lockRequestHash(userID, couponID, order)
	now := s.now()
	// 先在事务外把这张券的模板读进缓存：事务里拿着行锁，不再另开连接去读别的表。
	// 这一次读不加锁，也不据此做任何判断；券的 template_id 领取之后不变。
	if err := s.warmTemplate(ctx, userID, couponID); err != nil {
		return store.Lock{}, false, err
	}
	err = s.inTx(ctx, func(tx *store.Tx) error {
		out, locked = store.Lock{}, false // 事务可能因为死锁重来
		inserted, err := tx.InsertLockOrLock(ctx, store.Lock{
			OrderID: orderID, UserID: userID, UserCouponID: couponID, Status: store.LockLocked, RequestHash: hash,
		})
		if err != nil {
			return err
		}
		if !inserted {
			prev, found, err := tx.LockForUpdate(ctx, orderID)
			if err != nil {
				return err
			}
			if !found {
				return errors.New("coupon lock vanished after duplicate key")
			}
			switch prev.Status {
			case store.LockReleased:
				return errx.New(codes.FailedPrecondition, errx.ReasonCouponLockReleased, "coupon lock of order %d has been released", orderID)
			case store.LockLocked, store.LockRedeemed:
				if prev.UserCouponID != couponID || !bytes.Equal(prev.RequestHash, hash) {
					return errx.New(codes.AlreadyExists, errx.ReasonCouponLockMismatch,
						"order %d has locked a coupon with a different request", orderID)
				}
				out = prev
				return nil
			default:
				return fmt.Errorf("%w: unknown lock status %v of order %d", errCorrupt, prev.Status, orderID)
			}
		}

		c, found, err := tx.UserCouponForUpdate(ctx, userID, couponID)
		if err != nil {
			return err
		}
		if !found {
			// 不存在和不属于这个用户是同一个答案：不告诉调用方别人有没有这张券。
			return errx.New(codes.NotFound, errx.ReasonCouponNotFound, "coupon %d not found", couponID)
		}
		switch c.Status {
		case store.CouponAvailable:
		case store.CouponExpired:
			return errx.New(codes.FailedPrecondition, errx.ReasonCouponExpired, "coupon %d has expired", couponID)
		case store.CouponLocked, store.CouponRedeemed:
			return errx.New(codes.FailedPrecondition, errx.ReasonCouponAlreadyUsed, "coupon %d is in use or already used", couponID)
		default:
			return fmt.Errorf("%w: unknown status %d of coupon %d", errCorrupt, c.Status, couponID)
		}
		if now.Before(c.ValidFrom) || !now.Before(c.ValidUntil) {
			return errx.New(codes.FailedPrecondition, errx.ReasonCouponExpired, "coupon %d is outside its validity period", couponID)
		}
		v, ok := s.templates.Load(c.TemplateID)
		if !ok {
			// warmTemplate 刚读过这张券的模板；走到这里说明模板不存在。
			return fmt.Errorf("%w: coupon %d refers to a missing template %d", errCorrupt, couponID, c.TemplateID)
		}
		res, err := rule.Apply(v.(store.Template).Rule, order)
		switch {
		case errors.Is(err, rule.ErrNotApplicable):
			return errx.New(codes.FailedPrecondition, errx.ReasonCouponNotApplicable, "coupon %d does not apply to this order", couponID)
		case errors.Is(err, rule.ErrInvalidOrder):
			return invalidArgument("invalid order lines")
		case err != nil:
			return err
		}

		ok, err = tx.TransitionCoupon(ctx, couponID, store.CouponAvailable, store.CouponLocked, 0, orderID)
		if err != nil {
			return err
		}
		if !ok {
			// 已持有排他锁且刚读到 AVAILABLE，条件更新不可能落空。
			return errors.New("coupon status changed under lock")
		}
		lines := make([]store.LineDiscount, len(order.Lines))
		for i, l := range order.Lines {
			lines[i] = store.LineDiscount{SKUID: l.SKUID, Discount: res.Lines[i]}
		}
		if err := tx.SetLockResult(ctx, orderID, res.Discount, order.Currency, lines); err != nil {
			return err
		}
		if err := tx.InsertFlow(ctx, couponID, userID, store.FlowLock, orderID, now); err != nil {
			return err
		}
		out = store.Lock{
			OrderID: orderID, UserID: userID, UserCouponID: couponID, Status: store.LockLocked,
			Discount: res.Discount, Currency: order.Currency, Lines: lines, RequestHash: hash,
		}
		locked = true
		return nil
	})
	return out, locked, err
}

// warmTemplate 把一张券的模板读进缓存。券不存在时什么都不做（由事务里的检查去答）。
func (s *Service) warmTemplate(ctx context.Context, userID, couponID int64) error {
	var (
		c     store.UserCoupon
		found bool
	)
	err := s.dbCall(ctx, func(ctx context.Context) (err error) {
		c, found, err = s.store.GetUserCoupon(ctx, userID, couponID)
		return err
	})
	if err != nil || !found {
		return err
	}
	_, _, err = s.template(ctx, c.TemplateID)
	return err
}

// lockRequestHash 是一次 Lock 请求内容的摘要：用户、券、商家、币种、每一行的 SKU 和金额（按请求里的顺序）。
// 同一笔订单再来一次 Lock 时用它判断是不是同一个请求。字段都是定长的整数加一个定长的币种，直接顺序写进去不会有歧义。
func lockRequestHash(userID, couponID int64, o rule.Order) []byte {
	h := sha256.New()
	var buf [8]byte
	put := func(v int64) {
		binary.BigEndian.PutUint64(buf[:], uint64(v)) //nolint:gosec // 只是把位写进摘要
		h.Write(buf[:])
	}
	put(userID)
	put(couponID)
	put(o.MerchantID)
	h.Write([]byte(o.Currency))
	for _, l := range o.Lines {
		put(l.SKUID)
		put(l.Amount)
	}
	return h.Sum(nil)
}

// Redeem 实现 CouponServiceServer：把订单锁定的券核销。
func (s *Service) Redeem(ctx context.Context, req *couponv1.RedeemRequest) (*couponv1.RedeemResponse, error) {
	orderID := req.GetOrderId()
	otelx.SetOrder(ctx, orderID, 0)
	if orderID <= 0 {
		return nil, invalidArgument("order_id must be positive")
	}
	if err := s.redeem(ctx, orderID); err != nil {
		return nil, s.toStatus(ctx, "redeem", err, "order_id", orderID)
	}
	return &couponv1.RedeemResponse{}, nil
}

// redeem 核销订单锁定的券，以 order_id 幂等。gRPC 和事件消费共用。
// 返回带原因码的错误表示业务上不允许；其他错误是故障，可以重试。
func (s *Service) redeem(ctx context.Context, orderID int64) error {
	done := false
	err := s.inTx(ctx, func(tx *store.Tx) error {
		done = false
		l, found, err := tx.LockForUpdate(ctx, orderID)
		if err != nil {
			return err
		}
		if !found {
			return errx.New(codes.NotFound, errx.ReasonCouponLockNotFound, "order %d has not locked a coupon", orderID)
		}
		switch l.Status {
		case store.LockRedeemed:
			return nil
		case store.LockReleased:
			return errx.New(codes.FailedPrecondition, errx.ReasonCouponLockReleased, "coupon lock of order %d has been released", orderID)
		case store.LockLocked:
			if err := s.settle(ctx, tx, l, store.LockRedeemed, store.CouponRedeemed, orderID, store.FlowRedeem); err != nil {
				return err
			}
			done = true
			return nil
		default:
			return fmt.Errorf("%w: unknown lock status %v of order %d", errCorrupt, l.Status, orderID)
		}
	})
	if err == nil && done {
		couponsRedeemed.Add(ctx, 1)
	}
	return err
}

// Release 实现 CouponServiceServer：释放订单锁定的券。
func (s *Service) Release(ctx context.Context, req *couponv1.ReleaseRequest) (*couponv1.ReleaseResponse, error) {
	orderID := req.GetOrderId()
	otelx.SetOrder(ctx, orderID, 0)
	if orderID <= 0 {
		return nil, invalidArgument("order_id must be positive")
	}
	if err := s.release(ctx, orderID); err != nil {
		return nil, s.toStatus(ctx, "release", err, "order_id", orderID)
	}
	return &couponv1.ReleaseResponse{}, nil
}

// release 释放订单锁定的券，以 order_id 幂等；没有锁定记录时留下“已释放”的标记。gRPC 和事件消费共用。
func (s *Service) release(ctx context.Context, orderID int64) error {
	done := false
	err := s.inTx(ctx, func(tx *store.Tx) error {
		done = false
		// 没有锁定记录时插入成功，这一行就是“已释放”的标记（空回滚）：它让仍在路上的 Lock 撞上已有的记录而被拒绝，
		// 券不会被一笔已经结束的订单占住（悬挂）。已有记录时这一步已对它加了排他锁。
		inserted, err := tx.InsertLockOrLock(ctx, store.Lock{OrderID: orderID, Status: store.LockReleased})
		if err != nil || inserted {
			return err
		}
		l, found, err := tx.LockForUpdate(ctx, orderID)
		if err != nil {
			return err
		}
		if !found {
			return errors.New("coupon lock vanished after duplicate key")
		}
		switch l.Status {
		case store.LockReleased:
			return nil
		case store.LockRedeemed:
			return errx.New(codes.FailedPrecondition, errx.ReasonCouponLockRedeemed, "coupon of order %d has been redeemed", orderID)
		case store.LockLocked:
			// 券回到 AVAILABLE，不看有效期：锁着的时候过了期的券，退回来之后在读的时候算过期，由过期任务收走。
			if err := s.settle(ctx, tx, l, store.LockReleased, store.CouponAvailable, 0, store.FlowRelease); err != nil {
				return err
			}
			done = true
			return nil
		default:
			return fmt.Errorf("%w: unknown lock status %v of order %d", errCorrupt, l.Status, orderID)
		}
	})
	if err == nil && done {
		couponsReleased.Add(ctx, 1)
	}
	return err
}

// settle 把 LOCKED 的锁定记录转为 lockTo，同时把券从 LOCKED 转为 couponTo、把它记的订单改成 couponOrder。
// 调用方必须已对锁定记录持有排他锁。
//
// 两个条件更新保证一笔订单的券只会被核销或释放一次；券那一条的条件里带着订单号，
// 所以只有占着这张券的订单能动它。
func (s *Service) settle(ctx context.Context, tx *store.Tx, l store.Lock, lockTo store.LockStatus, couponTo store.CouponStatus, couponOrder int64, action store.FlowAction) error {
	if l.UserCouponID <= 0 {
		return fmt.Errorf("%w: locked record of order %d has no coupon", errCorrupt, l.OrderID)
	}
	ok, err := tx.TransitionLock(ctx, l.OrderID, store.LockLocked, lockTo)
	if err != nil {
		return err
	}
	if !ok {
		// 已持有排他锁且刚读到 LOCKED，条件更新不可能落空。
		return errors.New("coupon lock status changed under lock")
	}
	ok, err = tx.TransitionCoupon(ctx, l.UserCouponID, store.CouponLocked, couponTo, l.OrderID, couponOrder)
	if err != nil {
		return err
	}
	if !ok {
		// 锁定记录说这笔订单锁着这张券，券却不在“被这笔订单锁着”的状态：两张表对不上。
		return fmt.Errorf("%w: order %d holds a lock on coupon %d, but the coupon is not locked by it", errCorrupt, l.OrderID, l.UserCouponID)
	}
	return tx.InsertFlow(ctx, l.UserCouponID, l.UserID, action, l.OrderID, s.now())
}
