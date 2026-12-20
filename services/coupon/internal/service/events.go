package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/palemoky/oppenheimer/api/eventx"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/otelx"
)

// DefaultEventTimeout 是处理一条订单事件的时限，和 inventory 的一样（理由见那边的同名常量）：
// 要远小于消费者组的再平衡超时，又足够应付数据库抖动。超时按普通错误返回，由消费者原地重试。
const DefaultEventTimeout = 10 * time.Second

// HandleOrderEvent 处理一条 order.events 的事件，是券服务对订单终态的响应：
// paid 核销，cancelled、closed、failed 释放；refunded 记下券的补贴退回，整单退完时退券。
//
// 只处理带 user_coupon_id 的事件；没有用券的订单直接跳过，不查库。
//
// 消息按至少一次投递，且不假设严格有序：核销和释放都以 order_id 幂等；failed 先于迟到的 Lock 到达时，
// 释放留下的标记会挡住那次 Lock。
//
// 返回 nil 表示事件已处理（或无需处理）；返回 kafkax.Permanent 表示订单与券出现了不可能的组合，
// 或者数据本身不对，重试没有意义，进死信待人工处理；其他错误（数据库故障、超时等）由消费者重试。
func (s *Service) HandleOrderEvent(ctx context.Context, ev *eventv1.OrderEvent) error {
	var (
		op string
		fn func(context.Context, int64) error
	)
	switch ev.GetBody().(type) {
	case *eventv1.OrderEvent_Paid:
		op, fn = "redeem", s.redeem
	case *eventv1.OrderEvent_Cancelled, *eventv1.OrderEvent_Closed, *eventv1.OrderEvent_Failed:
		op, fn = "release", s.release
	case *eventv1.OrderEvent_Refunded:
		// 退款有自己的处理（refund.go）：它不是订单状态的转换，按 refund_id 幂等。没有用券的订单同样跳过。
		if ev.GetUserCouponId() <= 0 {
			return nil
		}
		otelx.SetOrder(ctx, ev.GetOrderId(), ev.GetUserId())
		return s.handleRefunded(ctx, ev)
	default:
		// payment_result_handled、refund_requested 和以后新增的事件与券无关，直接确认跳过。
		return nil
	}
	if ev.GetUserCouponId() == 0 {
		return nil
	}

	orderID := ev.GetOrderId()
	otelx.SetOrder(ctx, orderID, ev.GetUserId())
	if orderID <= 0 || ev.GetUserCouponId() < 0 {
		return kafkax.Permanent(fmt.Errorf("order event %s with order_id %d, user_coupon_id %d", op, orderID, ev.GetUserCouponId()))
	}

	err := fn(ctx, orderID)
	if err == nil {
		return nil
	}
	if impossible(op, err) {
		// 订单已经进入终态，券却处在相反的状态，两边至少有一边出了 bug。
		// 不自作主张修复（例如把已经退给用户的券再核销一次），送进死信由人判断。
		s.logger.ErrorContext(ctx, "order event conflicts with coupon state",
			"op", op, "order_id", orderID, "reason", errx.Reason(err), "error", err.Error())
		return kafkax.Permanent(fmt.Errorf("%s coupon of order %d: %w", op, orderID, err))
	}
	if errors.Is(err, errCorrupt) {
		s.logger.ErrorContext(ctx, "coupon data is corrupt", "op", op, "order_id", orderID, "error", err.Error())
		return kafkax.Permanent(fmt.Errorf("%s coupon of order %d: %w", op, orderID, err))
	}
	return fmt.Errorf("%s coupon of order %d: %w", op, orderID, err)
}

// impossible 判断 op 的错误是否说明订单与券出现了不可能的组合。
func impossible(op string, err error) bool {
	switch op {
	case "redeem":
		// 带券的订单已支付：它的券必然在下单时锁定成功过（落库时同步 Lock，成功了订单才会到待支付），
		// 不应已被释放，也不应没有锁定记录。
		return errx.Is(err, errx.ReasonCouponLockReleased) || errx.Is(err, errx.ReasonCouponLockNotFound)
	case "release":
		// 订单被取消、关闭或创建失败：都不是已支付，券不应已经核销。
		return errx.Is(err, errx.ReasonCouponLockRedeemed)
	default:
		return false
	}
}

// OrderEventHandler 把 HandleOrderEvent 适配成 Kafka 消费者的 handler：解码消息、加上处理时限。
// timeout <= 0 时用 DefaultEventTimeout。
func (s *Service) OrderEventHandler(timeout time.Duration) kafkax.Handler {
	if timeout <= 0 {
		timeout = DefaultEventTimeout
	}
	return func(ctx context.Context, msg kafkax.Message) error {
		ev, err := eventx.UnmarshalOrderEvent(msg.Value)
		if err != nil {
			// 无法解码的消息重试多少次都一样，直接进死信。
			return kafkax.Permanent(err)
		}
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		err = s.HandleOrderEvent(ctx, ev)
		if err != nil && !kafkax.IsPermanent(err) && errors.Is(err, context.DeadlineExceeded) {
			s.logger.WarnContext(ctx, "order event timed out, will retry",
				"order_id", ev.GetOrderId(), "timeout", timeout.String())
		}
		return err
	}
}
