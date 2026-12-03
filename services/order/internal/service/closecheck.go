package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	paymentv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/payment/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/order/internal/store"
)

// 本文件是“超时关单前先查支付单”（ADR-0049）。
//
// 起因是 2026-12-01 的主库故障切换演练（阶段 4 的 T5）：订单库的复制是异步的，主库没了之后提升从库，
// “订单置为已支付”的事务丢了 3 个，而那几条支付结果的消费位点已经提交、不会重投。订单在新主库上
// 还是待支付，到期被超时关单：用户付了钱、库存扣了、订单却是已关闭。订单库自己看不出来，
// 丢的正是那条记录；知道这笔钱收了的只有支付服务。
//
// 所以关单之前问支付服务一次。只在“这个订单有一笔成功的支付”时改变结局：
//
//	支付服务的答复                 做什么
//	没有支付单 / 待出结果 / 失败 / 已退款   照常关单
//	支付成功                       先按这张支付单走一遍 HandlePaymentEvent，再做关单的条件更新
//	查不到答复（超时、不可用、别的错误）   不关，返回错误，由调用方稍后重试
//
// “支付成功”时不另写一套逻辑：合成一条和支付服务发的一样的 PaymentEvent 交给 HandlePaymentEvent。
// 它以 payment_results 去重、以订单行上的状态为前置条件，所以这里和真正的那条消息谁先谁后、
// 来几次都只有一次生效。之后关单的条件更新照做：订单已经被置为已支付时它影响 0 行；这笔支付早就处理过
// 而订单仍是待支付（比如金额不符、已经要求退款）时，订单照常关闭，不会因为“有一笔成功的支付”永远关不掉。
//
// 查不到答复时不关：晚关的代价是库存多占一会儿，错关的代价是收了钱的订单被关掉。
//
// 这改变了“支付和关单同时发生”时的结局：支付成功的消息还在路上、订单先到期，以前是关单、之后退款，
// 现在是关单前查到支付成功、订单变成已支付。待出结果的支付不等：它可能一直没有结果，
// 之后出了成功的结果，走的还是原来“订单不可支付，退款”的那条路。

// 用户主动取消走的是同一个检查（settlePaymentBeforeCancel）：取消的前置条件也是“待支付”，丢了“已支付”的订单
// 一样会被取消掉。区别在于取消在用户请求的路径上：
//   - 只有订单确实是这个用户的、而且是待支付时才问（先读一次订单行），别的情况取消本来就不会成功，不值得多一跳。
//   - 问这一次最多等 cancelPaymentCheckTimeout（1 秒），比 gateway 到 order 这一跳的预算（3 秒）短得多：
//     等不到时 order 自己答降级错误 PAYMENT_UNAVAILABLE（gateway 映射成 503，用户稍后重试），
//     不让请求被 gateway 的边车截断、算成 order 的失败。
//   - 所以支付服务不可用时，待支付的订单暂时取消不了。和关单一样：宁可晚取消，不取消收了钱的订单。

// cancelPaymentCheckTimeout 是取消订单前查支付单最多等多久，见上。
const cancelPaymentCheckTimeout = time.Second

// errPaymentLookup 标记“没问到支付服务”（和“问到了、但把结果记到订单上时出错”区分开）。
var errPaymentLookup = errors.New("payment lookup failed")

// PaymentLookup 是关单、取消前查支付单用到的支付服务的那一个方法。
type PaymentLookup interface {
	GetPayment(ctx context.Context, in *paymentv1.GetPaymentRequest, opts ...grpc.CallOption) (*paymentv1.GetPaymentResponse, error)
}

var closeChecksCounter = otelx.Counter(meter, "order.close.payment_checks",
	"Payment lookups made before closing or cancelling an order, by what the payment service answered")

var (
	closeCheckNone      = metric.WithAttributes(attribute.String("outcome", "no_payment"))
	closeCheckUnpaid    = metric.WithAttributes(attribute.String("outcome", "not_succeeded"))
	closeCheckSucceeded = metric.WithAttributes(attribute.String("outcome", "succeeded"))
	closeCheckError     = metric.WithAttributes(attribute.String("outcome", "error"))
)

// settlePaymentBeforeCancel 在取消的条件更新之前调用，见文件开头。返回 nil 表示可以接着做取消的条件更新。
func (s *Service) settlePaymentBeforeCancel(ctx context.Context, ref store.OrderRef) error {
	if s.payments == nil {
		return nil
	}
	o, err := s.store.GetOrder(ctx, ref.OrderID)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("load order %d before cancelling it: %w", ref.OrderID, err)
	}
	if o.UserID != ref.UserID || o.Status != orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT {
		return nil
	}
	cctx, cancel := context.WithTimeout(ctx, cancelPaymentCheckTimeout)
	defer cancel()
	return s.settlePaymentBeforeClose(cctx, ref)
}

// settlePaymentBeforeClose 在关单的条件更新之前调用。返回 nil 表示可以接着做关单的条件更新
// （订单这时可能已经被这里置为已支付，条件更新自己会发现）；返回错误表示这一次不能关。
// 没问到支付服务时返回的错误带 errPaymentLookup。
func (s *Service) settlePaymentBeforeClose(ctx context.Context, ref store.OrderRef) error {
	if s.payments == nil {
		return nil
	}
	resp, err := s.payments.GetPayment(ctx, &paymentv1.GetPaymentRequest{OrderId: ref.OrderID, UserId: ref.UserID})
	if errx.Is(err, errx.ReasonPaymentNotFound) {
		closeChecksCounter.Add(ctx, 1, closeCheckNone)
		return nil
	}
	if err != nil {
		closeChecksCounter.Add(ctx, 1, closeCheckError)
		return fmt.Errorf("%w: order %d: %w", errPaymentLookup, ref.OrderID, err)
	}
	p := resp.GetPayment()
	if p.GetStatus() != paymentv1.PaymentStatus_PAYMENT_STATUS_SUCCEEDED {
		closeChecksCounter.Add(ctx, 1, closeCheckUnpaid)
		return nil
	}
	if p.GetPaymentId() <= 0 || p.GetOrderId() != ref.OrderID {
		// 答非所问。不能据此关单，也不能据此置为已支付。
		closeChecksCounter.Add(ctx, 1, closeCheckError)
		return fmt.Errorf("%w: payment service answered payment %d of order %d for order %d",
			errPaymentLookup, p.GetPaymentId(), p.GetOrderId(), ref.OrderID)
	}
	closeChecksCounter.Add(ctx, 1, closeCheckSucceeded)
	// 走到这里说明这笔支付成功了而订单还在待支付、已经到期：结果的消息还在路上，或者丢了。
	s.logger.WarnContext(ctx, "order about to be closed or cancelled has a succeeded payment, applying it first",
		"order_id", ref.OrderID, "payment_id", p.GetPaymentId())
	ev := &eventv1.PaymentEvent{
		PaymentId: p.GetPaymentId(),
		OrderId:   ref.OrderID,
		UserId:    ref.UserID,
		// 不是支付出结果的时间（查到的支付单上没有），所以“支付结果到订单已支付”的耗时这一次记成 0。
		OccurTime: timestamppb.New(s.clock()),
		Body: &eventv1.PaymentEvent_Completed{Completed: &eventv1.PaymentCompleted{
			Succeeded: true,
			Amount:    p.GetAmount(),
		}},
	}
	if err := s.HandlePaymentEvent(ctx, ev); err != nil {
		return fmt.Errorf("apply succeeded payment %d of order %d: %w", p.GetPaymentId(), ref.OrderID, err)
	}
	return nil
}
