package service

import (
	"context"
	"errors"
	"fmt"
	"slices"

	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/prorate"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// 本文件处理 refunded：一笔带券的订单退了一部分或全部（设计文档 8b（二）第 6 节，ADR-0068）。
//
// 做两件事，都在这笔订单的锁定记录的排他锁下面，按 refund_id 幂等：
//
//  1. 记下每张券在退掉的每一行上退回多少补贴。规则和订单服务退现金是同一条（prorate.Due）：
//     这张券在这一行上减的钱 × 这一行累计退成功的件数 ÷ 这一行的件数，向下取整，减去已经记下的。
//     输入各取各的：件数来自事件，这张券在这一行上减了多少来自 coupon_lock_item。
//  2. 整笔订单的每一行都退完时，把券退回给用户：没过期的从 REDEEMED 回到 AVAILABLE。部分退款不退券。

// errRefundImpossible 标记“这笔订单不该有退款”：它的券已经释放了（订单被取消、关单或失败），或者根本没有锁定记录。
// 退款只发生在已支付的订单上，而带券的订单能支付，它的券一定锁定成功过、没有释放；出现说明两边至少有一边错了，进死信。
//
// 券还锁着（LOCKED）不在此列：那是 paid 还没到。两条事件在同一个分区里，正常 paid 在前，但 outbox 重发可以让它们换位。
// 有退款就说明订单已经支付，所以这里先把核销补上再记退款；迟到的 paid 看到已核销，什么都不做。
// 不能把它当成不可能的组合送进死信：paid 随后就到，而这笔退款的记录就永远丢了。
var errRefundImpossible = errors.New("refund of an order that holds no coupons")

// refundLine 是校验过的事件里的一行。
type refundLine struct {
	skuID, lineQuantity, refundedQuantity int64
}

func refundLines(ev *eventv1.OrderEvent) ([]refundLine, error) {
	body := ev.GetRefunded()
	if ev.GetOrderId() <= 0 || body.GetRefundId() <= 0 || len(body.GetLines()) == 0 {
		return nil, fmt.Errorf("refunded event of order %d: refund %d with %d lines", ev.GetOrderId(), body.GetRefundId(), len(body.GetLines()))
	}
	lines := make([]refundLine, 0, len(body.GetLines()))
	for _, l := range body.GetLines() {
		if l.GetSkuId() <= 0 || l.GetQuantity() <= 0 || l.GetLineQuantity() <= 0 ||
			l.GetRefundedQuantity() < l.GetQuantity() || l.GetRefundedQuantity() > l.GetLineQuantity() {
			return nil, fmt.Errorf("refund %d of order %d: line %v is inconsistent", body.GetRefundId(), ev.GetOrderId(), l)
		}
		if slices.ContainsFunc(lines, func(x refundLine) bool { return x.skuID == l.GetSkuId() }) {
			return nil, fmt.Errorf("refund %d of order %d: sku %d appears twice", body.GetRefundId(), ev.GetOrderId(), l.GetSkuId())
		}
		lines = append(lines, refundLine{l.GetSkuId(), int64(l.GetLineQuantity()), int64(l.GetRefundedQuantity())})
	}
	return lines, nil
}

// handleRefunded 处理一条 refunded。调用方已经确认事件带着券号。
func (s *Service) handleRefunded(ctx context.Context, ev *eventv1.OrderEvent) error {
	orderID, refundID := ev.GetOrderId(), ev.GetRefunded().GetRefundId()
	lines, err := refundLines(ev)
	if err != nil {
		return kafkax.Permanent(err)
	}
	// 这一次事务做了什么：记下了这笔退款没有，补核销了几张券，退回了几张券。
	type outcome struct {
		recorded           bool
		redeemed, returned int
	}
	out, err := s.inTxValue(ctx, s.store.SlotOfOrder(orderID), func(tx *store.Tx) (out outcome, err error) {
		l, found, err := tx.LockForUpdate(ctx, orderID)
		if err != nil {
			return out, err
		}
		switch {
		case !found:
			return out, fmt.Errorf("%w: order %d has no coupon lock", errRefundImpossible, orderID)
		case l.Status == store.LockLocked:
			// paid 还没到，见 errRefundImpossible 的注释。
			if out.redeemed, err = s.settle(ctx, tx, l, store.LockRedeemed, store.CouponRedeemed, orderID, store.FlowRedeem); err != nil {
				return out, err
			}
			l.Status = store.LockRedeemed
		case l.Status != store.LockRedeemed && l.Status != store.LockReturned:
			return out, fmt.Errorf("%w: order %d, coupon lock is %s", errRefundImpossible, orderID, l.Status)
		}
		done, err := tx.RefundRecorded(ctx, refundID)
		if err != nil || done {
			return out, err
		}
		items, err := s.itemsOf(ctx, tx, l)
		if err != nil {
			return out, err
		}
		if len(items) == 0 {
			return out, fmt.Errorf("%w: redeemed record of order %d has no coupon", errCorrupt, orderID)
		}
		sums, err := tx.RefundedShares(ctx, orderID)
		if err != nil {
			return out, err
		}
		now := s.now()
		for _, it := range items {
			for _, line := range lines {
				// 这张券在这一行上没有减钱（不在适用范围里）时 discount 是 0，退回的也是 0；照样记一行。
				var discount int64
				for _, ld := range it.Lines {
					if ld.SKUID == line.skuID {
						discount = ld.Discount
					}
				}
				key := store.ShareKey{UserCouponID: it.UserCouponID, SKUID: line.skuID}
				amount, err := prorate.Due(discount, line.lineQuantity, line.refundedQuantity, sums[key])
				if err != nil {
					// 记下的比这张券在这一行上减的还多，或者分摊是负数：库里的数坏了。
					return out, fmt.Errorf("%w: refund %d, coupon %d on sku %d of order %d: %w", errCorrupt, refundID, it.UserCouponID, line.skuID, orderID, err)
				}
				share := store.RefundShare{RefundID: refundID, UserCouponID: it.UserCouponID, SKUID: line.skuID, Amount: amount}
				if err := tx.InsertRefundShare(ctx, orderID, share, now); err != nil {
					return out, err
				}
			}
		}
		out.recorded = true
		// 整单退完的事件如果迟到（排在它后面的退款先处理了），这里的状态已经是 RETURNED，不再退一次。
		if ev.GetRefunded().GetOrderFullyRefunded() && l.Status == store.LockRedeemed {
			out.returned, err = s.returnCoupons(ctx, tx, l, items)
		}
		return out, err
	})
	switch {
	case err == nil:
	case errors.Is(err, errRefundImpossible):
		s.logger.ErrorContext(ctx, "order event conflicts with coupon state",
			"op", "refund", "order_id", orderID, "refund_id", refundID, "error", err.Error())
		return kafkax.Permanent(err)
	case errors.Is(err, errCorrupt):
		s.logger.ErrorContext(ctx, "coupon data is corrupt", "op", "refund", "order_id", orderID, "refund_id", refundID, "error", err.Error())
		return kafkax.Permanent(err)
	default:
		return fmt.Errorf("record refund %d of order %d: %w", refundID, orderID, err)
	}
	if out.redeemed > 0 {
		couponsRedeemed.Add(ctx, int64(out.redeemed))
		s.logger.WarnContext(ctx, "refund arrived before paid, coupons redeemed here", "order_id", orderID, "refund_id", refundID)
	}
	if out.recorded {
		refundsRecorded.Add(ctx, 1)
	}
	if out.returned > 0 {
		couponsReturned.Add(ctx, int64(out.returned))
	}
	return nil
}

// returnCoupons 把整单退完的订单的券退回：锁定记录从 REDEEMED 改成 RETURNED，没过期的券从 REDEEMED 回到 AVAILABLE。
// 返回退回了几张。调用方必须已对锁定记录持有排他锁。
//
// 过期的券留在 REDEEMED：退回一张用不了的券没有意义，状态也不必再变一次。锁定记录照样改成 RETURNED，
// 它说的是“这笔订单退完了、该退的券已经处理过”，对账据此不再要求券在这笔订单名下。
//
// 券的条件更新带着“被这笔订单核销”，所以退回只发生一次；按券号从小到大改，和锁定、核销的次序一样。
func (s *Service) returnCoupons(ctx context.Context, tx *store.Tx, l store.Lock, items []store.LockItem) (int, error) {
	ok, err := tx.TransitionLock(ctx, l.OrderID, store.LockRedeemed, store.LockReturned)
	if err != nil {
		return 0, err
	}
	if !ok {
		// 已持有排他锁且刚读到 REDEEMED，条件更新不可能落空。
		return 0, errors.New("coupon lock status changed under lock")
	}
	ids := make([]int64, len(items))
	for i, it := range items {
		ids[i] = it.UserCouponID
	}
	slices.Sort(ids)
	now := s.now()
	returned := 0
	for _, id := range ids {
		c, found, err := tx.UserCouponForUpdate(ctx, l.UserID, id)
		if err != nil {
			return 0, err
		}
		if !found || c.Status != store.CouponRedeemed || c.OrderID != l.OrderID {
			return 0, fmt.Errorf("%w: order %d redeemed coupon %d, but the coupon is not redeemed by it", errCorrupt, l.OrderID, id)
		}
		if !now.Before(c.ValidUntil) {
			continue
		}
		ok, err := tx.TransitionCoupon(ctx, id, store.CouponRedeemed, store.CouponAvailable, l.OrderID, 0)
		if err != nil {
			return 0, err
		}
		if !ok {
			return 0, fmt.Errorf("%w: coupon %d changed under lock", errCorrupt, id)
		}
		if err := tx.InsertFlow(ctx, id, l.UserID, store.FlowReturn, l.OrderID, now); err != nil {
			return 0, err
		}
		returned++
	}
	return returned, nil
}
