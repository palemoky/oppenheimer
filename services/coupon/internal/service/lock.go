package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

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

// lockCouponIDs 从请求的两个字段里取出要锁的券号，从小到大。两个字段只能给一个；1 到 rule.MaxStack 张，都是正数，不重复。
func lockCouponIDs(one int64, many []int64) ([]int64, error) {
	switch {
	case one != 0 && len(many) > 0:
		return nil, invalidArgument("give either user_coupon_id or user_coupon_ids, not both")
	case one != 0:
		many = []int64{one}
	}
	if len(many) < 1 || len(many) > rule.MaxStack {
		return nil, invalidArgument("1 to %d coupons are required", rule.MaxStack)
	}
	ids := slices.Clone(many)
	slices.Sort(ids)
	for i, id := range ids {
		if id <= 0 {
			return nil, invalidArgument("coupon ids must be positive")
		}
		if i > 0 && ids[i-1] == id {
			return nil, invalidArgument("coupon %d is given twice", id)
		}
	}
	return ids, nil
}

// Lock 实现 CouponServiceServer：为订单锁定一张或两张券，算出优惠和分摊。
//
// 以 order_id 幂等。一个事务里：
//
//  1. 插入这笔订单的锁定记录（coupon_lock），已经有了就对它加排他锁。同一笔订单的并发请求在这里排队。
//  2. 已经有记录：是 RELEASED（包括先到的 Release 留下的标记）就拒绝，防止券被一笔已经结束的订单占住；
//     否则核对这次的请求和上次的是不是同一个，是就原样返回上次算出的结果。
//  3. 新插入的：按券号从小到大锁住每一张券，检查它属于这个用户、可用、在有效期里；按规则逐层算优惠
//     （rule.ApplyStack）；把每一张券从 AVAILABLE 改成 LOCKED，把结果写进锁定记录和它的明细。
//     任何一项检查不过，事务回滚，第 1 步插的那一行和已经拿到的券锁都跟着消失：要么全锁上，要么一张不锁。
//
// 加锁的次序和 Redeem、Release 一样：先订单的锁定记录，后券；券之间按券号从小到大。两笔订单同时要 {A, B} 和 {B, A}
// 时都先去拿券号小的那一张，后到的在它上面等，等到之后看到它已经不是 AVAILABLE。次序不固定的话各拿一张等另一张就是死锁。
func (s *Service) Lock(ctx context.Context, req *couponv1.LockRequest) (*couponv1.LockResponse, error) {
	orderID, userID := req.GetOrderId(), req.GetUserId()
	otelx.SetOrder(ctx, orderID, userID)
	switch {
	case orderID <= 0:
		return nil, invalidArgument("order_id must be positive")
	case userID <= 0:
		return nil, invalidArgument("user_id must be positive")
	case s.store.SlotOfOrder(orderID) != s.store.SlotOfUser(userID):
		// 订单号带下单用户的基因。对不上的订单，它的锁定记录（按订单号）和用户的券（按用户）不在一个 slot 里。
		return nil, invalidArgument("order_id does not belong to user_id")
	}
	couponIDs, err := lockCouponIDs(req.GetUserCouponId(), req.GetUserCouponIds())
	if err != nil {
		return nil, err
	}
	order, err := orderOf(req.GetMerchantId(), req.GetCurrency(), req.GetLines())
	if err != nil {
		return nil, err
	}

	l, locked, err := s.lock(ctx, orderID, userID, couponIDs, order)
	if err != nil {
		if reason := errx.Reason(err); reason != "" {
			lockRejections.Add(ctx, 1, rejectionOpt(reason))
		}
		return nil, s.toStatus(ctx, "lock", err, "order_id", orderID, "user_coupon_ids", couponIDs)
	}
	if locked {
		couponsLocked.Add(ctx, int64(len(l.Coupons)))
		discountLocked.Add(ctx, l.Discount)
	}
	resp := &couponv1.LockResponse{
		UserCouponId: l.UserCouponID,
		Discount:     &commonv1.Money{Amount: l.Discount, Currency: l.Currency},
		Lines:        toProtoLines(l.Lines),
		Coupons:      make([]*couponv1.LockedCoupon, len(l.Coupons)),
	}
	for i, it := range l.Coupons {
		resp.Coupons[i] = &couponv1.LockedCoupon{UserCouponId: it.UserCouponID, Discount: it.Discount}
	}
	return resp, nil
}

// orderOf 检查并转换 Lock 和 Quote 请求里订单的那一部分。
func orderOf(merchantID int64, currency string, lines []*couponv1.LockLine) (rule.Order, error) {
	switch {
	case merchantID <= 0:
		return rule.Order{}, invalidArgument("merchant_id must be positive")
	case len(currency) != 3:
		return rule.Order{}, invalidArgument("currency must be a 3-letter code")
	case len(lines) == 0 || len(lines) > maxLockLines:
		return rule.Order{}, invalidArgument("lines must have 1 to %d entries", maxLockLines)
	}
	order := rule.Order{MerchantID: merchantID, Currency: currency, Lines: make([]rule.Line, len(lines))}
	for i, l := range lines {
		order.Lines[i] = rule.Line{SKUID: l.GetSkuId(), Amount: l.GetAmount()}
	}
	return order, nil
}

func toProtoLines(lines []store.LineDiscount) []*couponv1.LockedLine {
	out := make([]*couponv1.LockedLine, len(lines))
	for i, ld := range lines {
		out[i] = &couponv1.LockedLine{SkuId: ld.SKUID, Discount: ld.Discount}
	}
	return out
}

// lockedState 是 Lock 的结果：锁定记录，加上这笔订单锁的每一张券（按计算的先后）。
type lockedState struct {
	store.Lock
	Coupons []store.LockItem
}

// unusableReason 判断一张券在 now 能不能被锁。能用时 reason 为空；状态不认识时返回 errCorrupt。
// Lock 和 Quote 共用，两边对“这张券现在能不能用”的答案一定一样。
func unusableReason(c store.UserCoupon, now time.Time) (reason string, err error) {
	switch c.Status {
	case store.CouponAvailable:
	case store.CouponExpired:
		return errx.ReasonCouponExpired, nil
	case store.CouponLocked, store.CouponRedeemed:
		return errx.ReasonCouponAlreadyUsed, nil
	default:
		return "", fmt.Errorf("%w: unknown status %d of coupon %d", errCorrupt, c.Status, c.ID)
	}
	if now.Before(c.ValidFrom) || !now.Before(c.ValidUntil) {
		return errx.ReasonCouponExpired, nil
	}
	return "", nil
}

// unusable 把 unusableReason 的原因码变成 Lock 返回的错误。
func unusable(reason string, couponID int64) error {
	code := codes.FailedPrecondition
	if reason == errx.ReasonCouponNotFound {
		code = codes.NotFound
	}
	return errx.New(code, reason, "coupon %d cannot be used: %s", couponID, reason)
}

// stackError 把 rule.ApplyStack 的错误翻译成原因码和是哪一张券（不针对某一张时是 0）。
// reason 为空表示这不是“券用不上”，err 要原样往上交（订单本身不对，或者数据不对）。
func stackError(err error) (reason string, couponID int64) {
	var na *rule.NotApplicableError
	switch {
	case errors.As(err, &na):
		return errx.ReasonCouponNotApplicable, na.ID
	case errors.Is(err, rule.ErrNotStackable):
		return errx.ReasonCouponNotStackable, 0
	}
	return "", 0
}

// stackOf 把锁住（或读到）的券配上各自模板里的规则，变成 rule 要的样子。模板要已经在缓存里。
func (s *Service) stackOf(coupons []store.UserCoupon) ([]rule.Coupon, error) {
	out := make([]rule.Coupon, len(coupons))
	for i, c := range coupons {
		v, ok := s.templates.Load(c.TemplateID)
		if !ok {
			return nil, fmt.Errorf("%w: coupon %d refers to a missing template %d", errCorrupt, c.ID, c.TemplateID)
		}
		t := v.(store.Template)
		if !t.Layer.Valid() {
			return nil, fmt.Errorf("%w: template %d has unknown layer %d", errCorrupt, t.ID, t.Layer)
		}
		out[i] = rule.Coupon{ID: c.ID, Rule: t.Rule, Layer: t.Layer, Exclusive: t.Exclusive, ValidUntil: c.ValidUntil}
	}
	return out, nil
}

func lineDiscounts(order rule.Order, discounts []int64) []store.LineDiscount {
	out := make([]store.LineDiscount, len(order.Lines))
	for i, l := range order.Lines {
		out[i] = store.LineDiscount{SKUID: l.SKUID, Discount: discounts[i]}
	}
	return out
}

// lock 返回这笔订单的锁定结果；locked 为 false 表示这是幂等重放。couponIDs 从小到大、不重复。
func (s *Service) lock(ctx context.Context, orderID, userID int64, couponIDs []int64, order rule.Order) (out lockedState, locked bool, err error) {
	hash := lockRequestHash(userID, couponIDs, order)
	// 先在事务外把这些券的模板读进缓存：事务里拿着行锁，不再另开连接去读别的表。
	// 这一次读不加锁，也不据此做任何判断；券的 template_id 领取之后不变。
	for _, id := range couponIDs {
		if err := s.warmTemplate(ctx, userID, id); err != nil {
			return lockedState{}, false, err
		}
	}
	type result struct {
		state  lockedState
		locked bool
	}
	r, err := s.inTxValue(ctx, s.store.SlotOfOrder(orderID), func(tx *store.Tx) (result, error) {
		prev, inserted, err := tx.InsertLockOrLock(ctx, store.Lock{
			OrderID: orderID, UserID: userID, UserCouponID: couponIDs[0], Status: store.LockLocked, RequestHash: hash,
		})
		if err != nil {
			return result{}, err
		}
		if !inserted {
			state, err := s.replayLock(ctx, tx, prev, hash)
			return result{state: state}, err
		}
		state, err := s.lockCoupons(ctx, tx, orderID, userID, couponIDs, order, hash)
		return result{state: state, locked: true}, err
	})
	return r.state, r.locked, err
}

// replayLock 给出对一笔已经有锁定记录的订单再来一次 Lock 的答复：同一个请求照原样重放，其余的拒绝。
// 调用方已对 prev 持有排他锁。
func (s *Service) replayLock(ctx context.Context, tx *store.Tx, prev store.Lock, hash []byte) (lockedState, error) {
	switch prev.Status {
	case store.LockReleased:
		return lockedState{}, errx.New(codes.FailedPrecondition, errx.ReasonCouponLockReleased,
			"coupon lock of order %d has been released", prev.OrderID)
	case store.LockLocked, store.LockRedeemed, store.LockReturned:
		// RETURNED（整单退完、券已退回）也照常重放：这笔订单当初锁定的结果没有变。
		// 摘要里有用户、全部券号和订单内容，比它就够了。
		if !bytes.Equal(prev.RequestHash, hash) {
			return lockedState{}, errx.New(codes.AlreadyExists, errx.ReasonCouponLockMismatch,
				"order %d has locked coupons with a different request", prev.OrderID)
		}
		items, err := s.itemsOf(ctx, tx, prev)
		return lockedState{Lock: prev, Coupons: items}, err
	default:
		return lockedState{}, fmt.Errorf("%w: unknown lock status %v of order %d", errCorrupt, prev.Status, prev.OrderID)
	}
}

// lockCoupons 把 couponIDs 这些券锁给订单，算出优惠并记下来。调用方刚插入了这笔订单的锁定记录。
func (s *Service) lockCoupons(ctx context.Context, tx *store.Tx, orderID, userID int64, couponIDs []int64, order rule.Order, hash []byte) (lockedState, error) {
	var none lockedState
	now := s.now()
	// 按券号从小到大加锁、检查。有一张不能用就整个回滚，报的是券号最小的那张不能用的。
	coupons := make([]store.UserCoupon, 0, len(couponIDs))
	for _, id := range couponIDs {
		c, found, err := tx.UserCouponForUpdate(ctx, userID, id)
		if err != nil {
			return none, err
		}
		if !found {
			// 不存在和不属于这个用户是同一个答案：不告诉调用方别人有没有这张券。
			return none, unusable(errx.ReasonCouponNotFound, id)
		}
		reason, err := unusableReason(c, now)
		if err != nil {
			return none, err
		}
		if reason != "" {
			return none, unusable(reason, id)
		}
		coupons = append(coupons, c)
	}
	stack, err := s.stackOf(coupons)
	if err != nil {
		return none, err
	}
	res, err := rule.ApplyStack(stack, order)
	if err != nil {
		reason, id := stackError(err)
		switch {
		case reason == errx.ReasonCouponNotStackable:
			return none, errx.New(codes.FailedPrecondition, reason, "coupons %v cannot be used together", couponIDs)
		case reason != "":
			return none, unusable(reason, id)
		case errors.Is(err, rule.ErrInvalidOrder):
			return none, invalidArgument("invalid order lines")
		}
		return none, err
	}

	for _, id := range couponIDs {
		ok, err := tx.TransitionCoupon(ctx, id, store.CouponAvailable, store.CouponLocked, 0, orderID)
		if err != nil {
			return none, err
		}
		if !ok {
			// 已持有排他锁且刚读到 AVAILABLE，条件更新不可能落空。
			return none, errors.New("coupon status changed under lock")
		}
		if err := tx.InsertFlow(ctx, id, userID, store.FlowLock, orderID, now); err != nil {
			return none, err
		}
	}
	lines := lineDiscounts(order, res.Lines)
	if err := tx.SetLockResult(ctx, orderID, res.Discount, order.Currency, lines); err != nil {
		return none, err
	}
	items := make([]store.LockItem, len(res.Coupons))
	for i, cr := range res.Coupons {
		items[i] = store.LockItem{UserCouponID: cr.ID, Discount: cr.Discount, Lines: lineDiscounts(order, cr.Lines)}
		if err := tx.InsertLockItem(ctx, orderID, i, items[i]); err != nil {
			return none, err
		}
	}
	return lockedState{
		OrderID: orderID, UserID: userID, UserCouponID: couponIDs[0], Status: store.LockLocked,
		Discount: res.Discount, Currency: order.Currency, Lines: lines, RequestHash: hash,
		Coupons: items,
	}, nil
}

// itemsOf 返回一笔订单锁的每一张券。调用方已对锁定记录持有排他锁。
//
// 没有明细而锁定记录上有券：这一行是不写明细的旧版本（8a）写的，在迁移回填之后、旧的实例退出之前。
// 那时一笔订单只有一张券，明细就是锁定记录自己。
func (s *Service) itemsOf(ctx context.Context, tx *store.Tx, l store.Lock) ([]store.LockItem, error) {
	items, err := tx.LockItems(ctx, l.OrderID)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 && l.UserCouponID > 0 {
		items = []store.LockItem{{UserCouponID: l.UserCouponID, Discount: l.Discount, Lines: l.Lines}}
	}
	return items, nil
}

// warmTemplate 把一张券的模板读进缓存。券不存在时什么都不做（由事务里的检查去答）。
func (s *Service) warmTemplate(ctx context.Context, userID, couponID int64) error {
	var (
		c     store.UserCoupon
		found bool
	)
	err := s.shardCall(ctx, s.store.SlotOfUser(userID), func(ctx context.Context) (err error) {
		c, found, err = s.store.GetUserCoupon(ctx, userID, couponID)
		return err
	})
	if err != nil || !found {
		return err
	}
	_, _, err = s.template(ctx, c.TemplateID)
	return err
}

// lockRequestHash 是一次 Lock 请求内容的摘要：用户、券（从小到大）、商家、币种、每一行的 SKU 和金额（按请求里的顺序）。
// 同一笔订单再来一次 Lock 时用它判断是不是同一个请求。
//
// 字段都是定长的整数加一个定长的币种，顺序写进去。只有一张券时写出来的字节和 8a 的一样，升级前锁的订单重放时仍然对得上。
// 券的张数不同的两个请求不会写出同样的字节：长度是 27 加 8 乘张数加 16 乘行数，一张和两张的长度除以 16 的余数不同。
func lockRequestHash(userID int64, couponIDs []int64, o rule.Order) []byte {
	h := sha256.New()
	var buf [8]byte
	put := func(v int64) {
		binary.BigEndian.PutUint64(buf[:], uint64(v)) //nolint:gosec // 只是把位写进摘要
		h.Write(buf[:])
	}
	put(userID)
	for _, id := range couponIDs {
		put(id)
	}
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
	// done 是这一次核销了几张券。
	done, err := s.inTxValue(ctx, s.store.SlotOfOrder(orderID), func(tx *store.Tx) (int, error) {
		l, found, err := tx.LockForUpdate(ctx, orderID)
		if err != nil {
			return 0, err
		}
		if !found {
			return 0, errx.New(codes.NotFound, errx.ReasonCouponLockNotFound, "order %d has not locked a coupon", orderID)
		}
		switch l.Status {
		case store.LockRedeemed, store.LockReturned:
			// RETURNED 是核销之后整单退完：迟到的重复的 paid 和已核销一样，什么都不做。
			return 0, nil
		case store.LockReleased:
			return 0, errx.New(codes.FailedPrecondition, errx.ReasonCouponLockReleased, "coupon lock of order %d has been released", orderID)
		case store.LockLocked:
			return s.settle(ctx, tx, l, store.LockRedeemed, store.CouponRedeemed, orderID, store.FlowRedeem)
		default:
			return 0, fmt.Errorf("%w: unknown lock status %v of order %d", errCorrupt, l.Status, orderID)
		}
	})
	if err == nil && done > 0 {
		couponsRedeemed.Add(ctx, int64(done))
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
	// done 是这一次释放了几张券。
	done, err := s.inTxValue(ctx, s.store.SlotOfOrder(orderID), func(tx *store.Tx) (int, error) {
		// 没有锁定记录时插入成功，这一行就是“已释放”的标记（空回滚）：它让仍在路上的 Lock 撞上已有的记录而被拒绝，
		// 券不会被一笔已经结束的订单占住（悬挂）。已有记录时这一步已对它加了排他锁。
		l, inserted, err := tx.InsertLockOrLock(ctx, store.Lock{OrderID: orderID, Status: store.LockReleased})
		if err != nil || inserted {
			return 0, err
		}
		switch l.Status {
		case store.LockReleased:
			return 0, nil
		case store.LockRedeemed, store.LockReturned:
			return 0, errx.New(codes.FailedPrecondition, errx.ReasonCouponLockRedeemed, "coupon of order %d has been redeemed", orderID)
		case store.LockLocked:
			// 券回到 AVAILABLE，不看有效期：锁着的时候过了期的券，退回来之后在读的时候算过期，由过期任务收走。
			return s.settle(ctx, tx, l, store.LockReleased, store.CouponAvailable, 0, store.FlowRelease)
		default:
			return 0, fmt.Errorf("%w: unknown lock status %v of order %d", errCorrupt, l.Status, orderID)
		}
	})
	if err == nil && done > 0 {
		couponsReleased.Add(ctx, int64(done))
	}
	return err
}

// settle 把 LOCKED 的锁定记录转为 lockTo，同时把这笔订单锁的每一张券从 LOCKED 转为 couponTo、把它记的订单改成 couponOrder。
// 返回动了几张券。调用方必须已对锁定记录持有排他锁。
//
// 条件更新保证一笔订单的券只会被核销或释放一次；券那一条的条件里带着订单号，所以只有占着这张券的订单能动它。
// 几张券按券号从小到大改，和 Lock 加锁的次序一样。有一张对不上就返回错误，整个事务回滚：不会核销一张、留下一张。
func (s *Service) settle(ctx context.Context, tx *store.Tx, l store.Lock, lockTo store.LockStatus, couponTo store.CouponStatus, couponOrder int64, action store.FlowAction) (int, error) {
	if l.UserCouponID <= 0 {
		return 0, fmt.Errorf("%w: locked record of order %d has no coupon", errCorrupt, l.OrderID)
	}
	items, err := s.itemsOf(ctx, tx, l)
	if err != nil {
		return 0, err
	}
	ids := make([]int64, len(items))
	for i, it := range items {
		ids[i] = it.UserCouponID
	}
	slices.Sort(ids)
	ok, err := tx.TransitionLock(ctx, l.OrderID, store.LockLocked, lockTo)
	if err != nil {
		return 0, err
	}
	if !ok {
		// 已持有排他锁且刚读到 LOCKED，条件更新不可能落空。
		return 0, errors.New("coupon lock status changed under lock")
	}
	now := s.now()
	for _, id := range ids {
		ok, err = tx.TransitionCoupon(ctx, id, store.CouponLocked, couponTo, l.OrderID, couponOrder)
		if err != nil {
			return 0, err
		}
		if !ok {
			// 锁定记录说这笔订单锁着这张券，券却不在“被这笔订单锁着”的状态：两张表对不上。
			return 0, fmt.Errorf("%w: order %d holds a lock on coupon %d, but the coupon is not locked by it", errCorrupt, l.OrderID, id)
		}
		if err := tx.InsertFlow(ctx, id, l.UserID, action, l.OrderID, now); err != nil {
			return 0, err
		}
	}
	return len(ids), nil
}
