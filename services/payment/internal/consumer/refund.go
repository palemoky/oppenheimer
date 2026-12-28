package consumer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/palemoky/oppenheimer/api/eventx"
	commonv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/common/v1"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	paymentv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/payment/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/pkg/outbox"
	"github.com/palemoky/oppenheimer/services/payment/internal/store"
)

// 本文件处理 refund_requested：订单服务受理了一笔已支付订单的退款，要这里退钱
// （设计文档 8b（二）第 5 节，ADR-0068）。和文件 consumer.go 里“订单没有接受这笔支付、整张退掉”是两回事。

// Kicker 在事务提交后被调用，让 outbox 中继立即发送。*outbox.Relay 满足此接口。
type Kicker interface {
	Kick()
}

// Option 是 New 的可选项。
type Option func(*Handler)

// WithOutbox 指定退款答复（payment.events 的 refund_completed）发到哪个环境前缀的 topic，
// 以及提交之后踢哪个中继。不给时 topic 没有前缀、不踢中继（中继自己轮询也会发出去，只是晚一点）。
func WithOutbox(topicPrefix string, kicker Kicker) Option {
	return func(h *Handler) {
		h.topicPrefix = topicPrefix
		h.kicker = kicker
	}
}

var (
	orderRefunds = otelx.Counter(meter, "payment.order_refunds",
		"已支付订单的退款被处理的次数（只记第一次处理），按结果分")

	orderRefundSucceeded = metric.WithAttributes(attribute.String("result", "succeeded"))
	orderRefundFailed    = metric.WithAttributes(attribute.String("result", "failed"))
)

// refundRequested 处理一条 refund_requested。
//
// 一个事务里：锁支付单的行，看这笔退款处理过没有（refunds 的主键是 refund_id），没有就做那一条带上限的条件更新、
// 记下结果、把答复写进 outbox。重复投递时看到已有的记录，什么都不做：答复在第一次的事务里已经写了。
//
// 支付单不能退（不存在、不属于这笔订单、不是成功的支付、加上这一笔会超过收的钱）不是这里的错误：记一笔失败的退款并答复，
// 订单服务据此把退款单置为失败、把件数放回。不答复的话那张退款单会一直停在处理中。
// 只有消息本身不完整才进死信。
func (h *Handler) refundRequested(ctx context.Context, ev *eventv1.OrderEvent) error {
	req := ev.GetRefundRequested()
	otelx.SetOrder(ctx, ev.GetOrderId(), ev.GetUserId())
	amount := req.GetAmount()
	if ev.GetOrderId() <= 0 || req.GetRefundId() <= 0 || req.GetPaymentId() <= 0 ||
		amount == nil || amount.GetAmount() < 0 || amount.GetCurrency() == "" {
		return kafkax.Permanent(fmt.Errorf("incomplete refund_requested (order %d, refund %d, payment %d)",
			ev.GetOrderId(), req.GetRefundId(), req.GetPaymentId()))
	}
	now := h.now().UTC().Truncate(time.Microsecond)
	refund := store.Refund{
		RefundID: req.GetRefundId(), PaymentID: req.GetPaymentId(), OrderID: ev.GetOrderId(), UserID: ev.GetUserId(),
		Amount: amount.GetAmount(), Currency: amount.GetCurrency(), CreatedAt: now,
	}

	// 结果是记下来的这笔退款（成功或失败）；nil 表示它已经处理过，这一次什么都没写。
	settled, err := h.store.InTxValue(ctx, func(tx *sql.Tx) (*store.Refund, error) {
		refund := refund // 结果只写在这份拷贝上，外面那个一直是请求

		pay, err := h.store.LockByID(ctx, tx, refund.PaymentID)
		missing := errors.Is(err, store.ErrNotFound)
		if err != nil && !missing {
			return nil, err
		}
		// 在支付单的行锁里看：同一张支付单的退款在上面排了队，读到的就是全部已提交的。
		// 支付单不存在时没有行锁可排，两次并发处理会在下面插入时撞上主键，见函数末尾。
		switch _, err := h.store.GetRefund(ctx, tx, refund.RefundID); {
		case err == nil:
			return nil, nil
		case !errors.Is(err, store.ErrRefundNotFound):
			return nil, err
		}

		switch {
		case missing, pay.OrderID != refund.OrderID, pay.Currency != refund.Currency,
			pay.Status != paymentv1.PaymentStatus_PAYMENT_STATUS_SUCCEEDED:
			refund.FailReason = errx.ReasonPaymentNotRefundable
		case pay.RefundedAmount > pay.Amount-refund.Amount:
			refund.FailReason = errx.ReasonRefundExceedsPayment
		case refund.Amount == 0:
			// 0 分的退款（按件数分摊时零头归最后一件，前面几件可以是 0）没有钱要动，上面的条件已经在行锁里核对过。
			// 不走下面那条语句：加 0 不改变任何列，MySQL 报“影响 0 行”，和条件不满足分不开。
			refund.Succeeded = true
		default:
			ok, err := h.store.AddRefund(ctx, tx, pay.PaymentID, refund.OrderID, refund.Amount, refund.Currency, now)
			if err != nil {
				return nil, err
			}
			if !ok {
				// 上面的判断和这条语句的条件是同一组，行又锁着，不应发生。
				return nil, fmt.Errorf("refund %d: conditional update of payment %d affected no rows", refund.RefundID, pay.PaymentID)
			}
			refund.Succeeded = true
		}
		if err := h.store.InsertRefund(ctx, tx, refund); err != nil {
			return nil, err
		}
		msg, err := h.refundCompleted(refund, now)
		if err != nil {
			return nil, err
		}
		return &refund, outbox.Add(ctx, tx, msg)
	})
	if errors.Is(err, store.ErrDuplicateRefund) {
		// 没有行锁可排的那种并发（支付单不存在）：另一次处理已经记下结果并答复了，这一次的事务已回滚。
		return nil
	}
	if err != nil {
		return fmt.Errorf("refund %d of payment %d: %w", refund.RefundID, refund.PaymentID, err)
	}
	if settled == nil {
		return nil
	}
	if h.kicker != nil {
		h.kicker.Kick()
	}
	log := h.logger.With("refund_id", refund.RefundID, "payment_id", refund.PaymentID, "order_id", refund.OrderID,
		"amount", refund.Amount, "currency", refund.Currency)
	if settled.Succeeded {
		orderRefunds.Add(ctx, 1, orderRefundSucceeded)
		log.InfoContext(ctx, "order refund paid out")
		return nil
	}
	// 订单服务核对过件数和金额才发的请求，这里却不能退：两边对这笔钱的认识不一样，要有人看。
	orderRefunds.Add(ctx, 1, orderRefundFailed)
	otelx.SetReason(ctx, settled.FailReason)
	log.ErrorContext(ctx, "order refund refused", "reason", settled.FailReason)
	return nil
}

// refundCompleted 构造对一笔退款的答复。
func (h *Handler) refundCompleted(r store.Refund, now time.Time) (outbox.Message, error) {
	key, value, err := eventx.MarshalPaymentEvent(&eventv1.PaymentEvent{
		PaymentId: r.PaymentID,
		OrderId:   r.OrderID,
		UserId:    r.UserID,
		OccurTime: timestamppb.New(now),
		Body: &eventv1.PaymentEvent_RefundCompleted{RefundCompleted: &eventv1.RefundCompleted{
			RefundId:  r.RefundID,
			Succeeded: r.Succeeded,
			Amount:    &commonv1.Money{Amount: r.Amount, Currency: r.Currency},
			Reason:    r.FailReason,
		}},
	})
	if err != nil {
		return outbox.Message{}, err
	}
	return outbox.Message{Topic: eventx.Topic(h.topicPrefix, eventx.PaymentEvents), Key: key, Payload: value}, nil
}
