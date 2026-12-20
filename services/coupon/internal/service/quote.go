package service

import (
	"context"
	"errors"

	commonv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/common/v1"
	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/coupon/internal/rule"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// Quote 实现 CouponServiceServer：试算一笔还没下的订单用哪些券、减多少（设计文档 8b（一）第 6 节）。
//
// 只读，不加锁，不开事务：读到的是这一刻的券，下单之前它们可能被别的订单占掉。结果只供展示，
// 作数的是落库时的 Lock。两边用同一套判断（unusableReason）和同一个计算（rule.ApplyStack），
// 所以输入一样时数一定一样；不一样只可能是输入变了。
func (s *Service) Quote(ctx context.Context, req *couponv1.QuoteRequest) (*couponv1.QuoteResponse, error) {
	userID := req.GetUserId()
	otelx.SetUser(ctx, userID)
	if userID <= 0 {
		return nil, invalidArgument("user_id must be positive")
	}
	order, err := orderOf(req.GetMerchantId(), req.GetCurrency(), req.GetLines())
	if err != nil {
		return nil, err
	}
	var selected []int64
	if len(req.GetUserCouponIds()) > 0 {
		if selected, err = lockCouponIDs(0, req.GetUserCouponIds()); err != nil {
			return nil, err
		}
	}
	resp, err := s.quote(ctx, userID, order, selected)
	if err != nil {
		if errors.Is(err, rule.ErrInvalidOrder) {
			return nil, invalidArgument("invalid order lines")
		}
		return nil, s.toStatus(ctx, "quote", err, "user_id", userID)
	}
	return resp, nil
}

func (s *Service) quote(ctx context.Context, userID int64, order rule.Order, selected []int64) (*couponv1.QuoteResponse, error) {
	now := s.now()
	var usable []store.UserCoupon
	err := s.shardCall(ctx, s.store.SlotOfUser(userID), func(ctx context.Context) (err error) {
		// 多取一张，用来判断是不是没有看全。
		usable, err = s.store.ListUsableCoupons(ctx, userID, now, rule.MaxCandidates+1)
		return err
	})
	if err != nil {
		return nil, err
	}
	resp := &couponv1.QuoteResponse{}
	if len(usable) > rule.MaxCandidates {
		usable, resp.Truncated = usable[:rule.MaxCandidates], true
	}
	if err := s.warmTemplates(ctx, usable); err != nil {
		return nil, err
	}
	stack, err := s.stackOf(usable)
	if err != nil {
		return nil, err
	}

	// 每一张单独用的结果。
	resp.Coupons = make([]*couponv1.QuotedCoupon, len(usable))
	for i, c := range usable {
		v, _ := s.templates.Load(c.TemplateID) // stackOf 刚确认过它在
		qc := &couponv1.QuotedCoupon{Coupon: toProtoCoupon(c, v.(store.Template), now)}
		res, err := rule.ApplyStack(stack[i:i+1], order)
		switch reason, _ := stackError(err); {
		case err == nil:
			qc.Usable, qc.Discount = true, res.Discount
		case reason != "":
			qc.Reason = reason
		default:
			return nil, err
		}
		resp.Coupons[i] = qc
	}

	best, ok, err := rule.Best(stack, order)
	if err != nil {
		return nil, err
	}
	if ok {
		resp.Best = toQuotedStack(best, order)
	}

	if len(selected) > 0 {
		st, qerr, err := s.quoteSelected(ctx, userID, selected, order)
		if err != nil {
			return nil, err
		}
		resp.Selected, resp.SelectedError = st, qerr
	}
	return resp, nil
}

// quoteSelected 算用户指定的那一组券。这一组不能用时返回 QuoteError，说明原因和是哪一张，判断的次序和 Lock 一样：
// 先按券号从小到大看每一张本身能不能用，再看能不能同用、适不适用于这笔订单。
//
// 指定的券单独读，不从“可用的券”那个列表里找：它可能已经被占、已经过期，或者排在列表看的那 100 张之外。
func (s *Service) quoteSelected(ctx context.Context, userID int64, ids []int64, order rule.Order) (*couponv1.QuotedStack, *couponv1.QuoteError, error) {
	now := s.now()
	coupons := make([]store.UserCoupon, 0, len(ids))
	for _, id := range ids {
		var (
			c     store.UserCoupon
			found bool
		)
		err := s.shardCall(ctx, s.store.SlotOfUser(userID), func(ctx context.Context) (err error) {
			c, found, err = s.store.GetUserCoupon(ctx, userID, id)
			return err
		})
		if err != nil {
			return nil, nil, err
		}
		if !found {
			return nil, &couponv1.QuoteError{Reason: errx.ReasonCouponNotFound, UserCouponId: id}, nil
		}
		reason, err := unusableReason(c, now)
		if err != nil {
			return nil, nil, err
		}
		if reason != "" {
			return nil, &couponv1.QuoteError{Reason: reason, UserCouponId: id}, nil
		}
		coupons = append(coupons, c)
	}
	if err := s.warmTemplates(ctx, coupons); err != nil {
		return nil, nil, err
	}
	stack, err := s.stackOf(coupons)
	if err != nil {
		return nil, nil, err
	}
	res, err := rule.ApplyStack(stack, order)
	if err != nil {
		if reason, id := stackError(err); reason != "" {
			return nil, &couponv1.QuoteError{Reason: reason, UserCouponId: id}, nil
		}
		return nil, nil, err
	}
	return toQuotedStack(res, order), nil, nil
}

// warmTemplates 把这些券的模板读进缓存。有券指向不存在的模板时返回 errCorrupt（由 stackOf 报出来）。
func (s *Service) warmTemplates(ctx context.Context, coupons []store.UserCoupon) error {
	for _, c := range coupons {
		if _, _, err := s.template(ctx, c.TemplateID); err != nil {
			return err
		}
	}
	return nil
}

func toQuotedStack(res rule.StackResult, order rule.Order) *couponv1.QuotedStack {
	out := &couponv1.QuotedStack{
		Discount: &commonv1.Money{Amount: res.Discount, Currency: order.Currency},
		Lines:    toProtoLines(lineDiscounts(order, res.Lines)),
		Coupons:  make([]*couponv1.LockedCoupon, len(res.Coupons)),
	}
	for i, c := range res.Coupons {
		out.Coupons[i] = &couponv1.LockedCoupon{UserCouponId: c.ID, Discount: c.Discount}
	}
	return out
}
