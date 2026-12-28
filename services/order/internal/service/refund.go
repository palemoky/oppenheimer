package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/common/v1"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/pkg/prorate"
	"github.com/palemoky/oppenheimer/services/order/internal/archive"
	"github.com/palemoky/oppenheimer/services/order/internal/store"
)

// 本文件是退款（设计文档 8b（二），ADR-0068）。
//
// 退款是订单下面独立的实体：订单行和明细行在 PAID 之后不改，订单的状态机不动。一张退款单的一生：
//
//	RequestRefund          锁订单行，核对件数，算每行退多少钱，记 PROCESSING 的退款单，发 refund_requested
//	（支付服务退钱，答 payment.events 的 refund_completed）
//	handleRefundCompleted  锁订单行，退款单置为 SUCCEEDED 并发 refunded，或者置为 FAILED
//
// 两处都先锁订单行：它是这笔订单所有退款的互斥锁，“这一行已经退了几件”在锁里从明细加出来。

// RefundWindow 是退款时限：支付之后这么久以内可以申请退款。
//
// 必须明显小于 archive.MinHotAge（30 天）：可以退款的订单因此一定在热库，受理退款不用碰冷库；
// 归档任务也看不到还可能产生退款单的订单。TestRefundWindowFitsInHotAge 核对。
const RefundWindow = 7 * 24 * time.Hour

var refundsCounter = otelx.Counter(meter, "order.refunds", "Refunds by what happened to them")

// order.refunds 的 result。
var (
	refundRequested = metric.WithAttributes(attribute.String("result", "requested"))
	refundSucceeded = metric.WithAttributes(attribute.String("result", "succeeded"))
	refundFailed    = metric.WithAttributes(attribute.String("result", "failed"))
)

// refundRefusal 是受理退款的事务里得出的业务结论（不可退、超量、幂等键复用）：事务回滚，把 err 原样答给调用方。
// 用一个专门的类型，是为了和数据库错误分开：后者要记日志、答 Internal。
type refundRefusal struct{ err error }

func (r *refundRefusal) Error() string { return r.err.Error() }

func refuse(code codes.Code, reason, format string, args ...any) error {
	return &refundRefusal{err: errx.New(code, reason, format, args...)}
}

// errRefundOrderMissing 表示受理退款时热库里没有这个订单行。它可能不存在、还没落库，也可能已经归档，
// 由 RequestRefund 在事务之外用和 GetOrder 相同的查询分清。
var errRefundOrderMissing = errors.New("order row not in the hot database")

// validateRefund 校验请求，返回按 sku_id 排序的要退的行。
func validateRefund(req *orderv1.RequestRefundRequest) ([]store.RefundItem, error) {
	if req.GetOrderId() <= 0 || req.GetUserId() <= 0 {
		return nil, invalidArgument("order_id and user_id must be positive")
	}
	if n := len(req.GetIdempotencyKey()); n < 1 || n > maxIdempotencyKeyLen {
		return nil, invalidArgument("idempotency_key must be 1 to %d characters", maxIdempotencyKeyLen)
	}
	if len(req.GetItems()) == 0 {
		return nil, invalidArgument("items must not be empty")
	}
	// 借用下单的排序和判重：只看 SKU 和件数。
	items := make([]store.Item, 0, len(req.GetItems()))
	for _, it := range req.GetItems() {
		if it.GetSkuId() <= 0 {
			return nil, invalidArgument("sku_id must be positive")
		}
		if it.GetQuantity() <= 0 {
			return nil, invalidArgument("quantity of sku %d must be positive", it.GetSkuId())
		}
		items = append(items, store.Item{SKUID: it.GetSkuId(), Quantity: it.GetQuantity()})
	}
	sortItems(items)
	out := make([]store.RefundItem, len(items))
	for i, it := range items {
		if i > 0 && it.SKUID == items[i-1].SKUID {
			return nil, invalidArgument("duplicate sku_id %d", it.SKUID)
		}
		out[i] = store.RefundItem{SKUID: it.SKUID, Quantity: it.Quantity}
	}
	return out, nil
}

// refundRequestHash 对订单号和排好序的 (sku_id, quantity) 做 SHA-256。订单号算在里面：
// 同一个幂等键拿去退另一笔订单是另一个请求。开头的 'R' 让它不会和下单的请求哈希撞上。
func refundRequestHash(orderID int64, sorted []store.RefundItem) []byte {
	h := sha256.New()
	var head [1 + 8]byte
	head[0] = 'R'
	binary.BigEndian.PutUint64(head[1:], uint64(orderID)) //nolint:gosec // 已校验为正数
	h.Write(head[:])
	items := make([]store.Item, len(sorted))
	for i, it := range sorted {
		items[i] = store.Item{SKUID: it.SKUID, Quantity: it.Quantity}
	}
	hashItems(h, items)
	return h.Sum(nil)
}

// linePaid 返回订单的一行上用户实际付的钱：单价乘件数，减去这一行分摊到的优惠。
// 这两个数是落库时核对过写进去的（checkLocked），对不上说明库里的数据坏了。
func linePaid(it store.Item) (int64, error) {
	gross, ok := mulAmount(it.UnitPrice, int64(it.Quantity))
	if !ok || it.Discount < 0 || it.Discount > gross {
		return 0, fmt.Errorf("order line of sku %d is inconsistent: unit_price=%d quantity=%d discount=%d",
			it.SKUID, it.UnitPrice, it.Quantity, it.Discount)
	}
	return gross - it.Discount, nil
}

// priceRefund 在锁住订单行的事务里核对件数，并算出每一行这一次退多少钱，写进 want 的 Amount，返回合计。
//
// 金额按“累计应退减已退”（prorate.Due）：这一行付的钱 × 算上这一次累计退的件数 ÷ 这一行的件数，向下取整，
// 减去这一行已经记下的。usage 里的件数和金额包括还在处理的退款单：它们的件数已经占用，钱也已经算定。
func priceRefund(o *store.Order, usage map[int64]store.RefundUsage, want []store.RefundItem) (int64, error) {
	lines := make(map[int64]store.Item, len(o.Items))
	for _, it := range o.Items {
		lines[it.SKUID] = it
	}
	var total int64
	for i := range want {
		line, ok := lines[want[i].SKUID]
		if !ok {
			return 0, refuse(codes.InvalidArgument, errx.ReasonInvalidArgument,
				"order %d has no sku %d", o.OrderID, want[i].SKUID)
		}
		used := usage[line.SKUID]
		quantity := int64(want[i].Quantity)
		if left := int64(line.Quantity) - used.Quantity; quantity > left {
			return 0, refuse(codes.FailedPrecondition, errx.ReasonRefundQuantityExceeded,
				"sku %d of order %d: %d left to refund, %d requested", line.SKUID, o.OrderID, max(left, 0), quantity)
		}
		paid, err := linePaid(line)
		if err != nil {
			return 0, err
		}
		amount, err := prorate.Due(paid, int64(line.Quantity), used.Quantity+quantity, used.Amount)
		if err != nil {
			return 0, fmt.Errorf("refund of sku %d of order %d: %w", line.SKUID, o.OrderID, err)
		}
		want[i].Amount = amount
		var fits bool
		if total, fits = addAmount(total, amount); !fits {
			return 0, fmt.Errorf("refund amount of order %d overflows", o.OrderID)
		}
	}
	return total, nil
}

// RequestRefund 实现 OrderServiceServer。
func (s *Service) RequestRefund(ctx context.Context, req *orderv1.RequestRefundRequest) (*orderv1.RequestRefundResponse, error) {
	items, err := validateRefund(req)
	if err != nil {
		return nil, err
	}
	orderID, userID := req.GetOrderId(), req.GetUserId()
	otelx.SetOrder(ctx, orderID, userID)
	hash := refundRequestHash(orderID, items)
	// 退款单号带用户基因。订单属于这个用户时它和订单在同一个 slot；不属于时下面在读到订单行之后就拒绝了，用不到它。
	refundID, err := s.ids.Next(userID)
	if err != nil {
		return nil, s.internal(ctx, "generate refund id", err, "order_id", orderID)
	}

	now := s.now()
	// 幂等键的唯一键冲突也重试：同一个幂等键的两个请求针对两笔不同的订单时，各锁各的订单行、互不排队，
	// 后插入的那个撞上唯一键；重做时它读得到先提交的那一张，按“幂等键复用”作答。
	// 结果是退款单：新建的那一张，或者同一个幂等键以前建的那一张（退款单号不是这次生成的）。
	refund, err := s.inTxValue(ctx, paymentTxRetry, orderID, func(tx *store.Tx) (*store.Refund, error) {
		o, err := tx.LockOrder(ctx, orderID)
		if errors.Is(err, store.ErrNotFound) {
			return nil, errRefundOrderMissing
		}
		if err != nil {
			return nil, err
		}
		if o.UserID != userID {
			// 和 GetOrder 一样：不属于这个用户的订单等同于不存在。
			return nil, &refundRefusal{err: orderNotFound(orderID)}
		}
		if o.Items, err = tx.Items(ctx, orderID); err != nil {
			return nil, err
		}

		// 先看幂等键：重放要在订单状态和时限的检查之前认出来，否则时限过了之后重试会拿不到原来那一张。
		prev, err := tx.GetRefundByIdempotencyKey(ctx, userID, req.GetIdempotencyKey())
		switch {
		case err == nil:
			if !bytes.Equal(prev.RequestHash, hash) {
				return nil, refuse(codes.AlreadyExists, errx.ReasonIdempotencyKeyReused,
					"idempotency key was used for a different refund request")
			}
			return prev, nil
		case !errors.Is(err, store.ErrNotFound):
			return nil, err
		}

		if o.Status != orderv1.OrderStatus_ORDER_STATUS_PAID {
			return nil, refuse(codes.FailedPrecondition, errx.ReasonOrderNotRefundable, "order %d is %s", orderID, o.Status)
		}
		if !now.Before(o.PaidAt.Add(RefundWindow)) {
			return nil, refuse(codes.FailedPrecondition, errx.ReasonRefundWindowClosed,
				"order %d was paid more than %s ago", orderID, RefundWindow)
		}
		usage, err := tx.RefundUsage(ctx, orderID)
		if err != nil {
			return nil, err
		}
		// fn 可能重做：每次从请求重新拷一份，不在上一次的结果上累加。
		want := append([]store.RefundItem(nil), items...)
		total, err := priceRefund(o, usage, want)
		if err != nil {
			return nil, err
		}
		r := &store.Refund{
			RefundID: refundID, OrderID: orderID, UserID: userID, PaymentID: o.PaymentID,
			Status: orderv1.RefundStatus_REFUND_STATUS_PROCESSING, Amount: total, Currency: o.Currency,
			IdempotencyKey: req.GetIdempotencyKey(), RequestHash: hash, CreatedAt: now, Items: want,
		}
		if err := tx.InsertRefund(ctx, r, now); err != nil {
			return nil, err
		}
		// 这条事件是给支付服务的，不带券号：券服务只处理带券号的事件，退钱之前它没有事可做。
		ev := newEvent(store.OrderRef{OrderID: orderID, UserID: userID}, now)
		ev.Body = &eventv1.OrderEvent_RefundRequested{RefundRequested: &eventv1.RefundRequested{
			RefundId:  refundID,
			PaymentId: o.PaymentID,
			Amount:    &commonv1.Money{Amount: total, Currency: o.Currency},
		}}
		return r, s.addEvents(ctx, tx, ev)
	})
	var refusal *refundRefusal
	switch {
	case errors.As(err, &refusal):
		return nil, refusal.err
	case errors.Is(err, errRefundOrderMissing):
		return nil, s.refundWithoutHotRow(ctx, orderID, userID)
	case err != nil:
		return nil, s.internal(ctx, "request refund", err, "order_id", orderID)
	}
	if refund.RefundID == refundID { // 这次新建的，不是重放
		s.afterCommit(ctx, orderID)
		refundsCounter.Add(ctx, 1, refundRequested)
	}
	return &orderv1.RequestRefundResponse{Refund: refundToProto(refund)}, nil
}

// refundWithoutHotRow 给出热库里没有订单行时的答复。用和 GetOrder 相同的查询（lookup），两个接口对同一笔订单的说法一致：
// 不存在或不属于这个用户是 NOT_FOUND；还没落库（CREATING）是“不可退”；已经归档的已支付订单一定过了时限。
func (s *Service) refundWithoutHotRow(ctx context.Context, orderID, userID int64) error {
	o, err := s.lookup(ctx, orderID, userID)
	if err != nil {
		return err
	}
	if o.GetStatus() == orderv1.OrderStatus_ORDER_STATUS_PAID && archive.MaybeCold(orderID, s.now()) {
		return errx.New(codes.FailedPrecondition, errx.ReasonRefundWindowClosed,
			"order %d was paid more than %s ago", orderID, RefundWindow)
	}
	return errx.New(codes.FailedPrecondition, errx.ReasonOrderNotRefundable, "order %d is %s", orderID, o.GetStatus())
}

// ListRefunds 实现 OrderServiceServer。
func (s *Service) ListRefunds(ctx context.Context, req *orderv1.ListRefundsRequest) (*orderv1.ListRefundsResponse, error) {
	if req.GetOrderId() <= 0 || req.GetUserId() <= 0 {
		return nil, invalidArgument("order_id and user_id must be positive")
	}
	otelx.SetOrder(ctx, req.GetOrderId(), req.GetUserId())
	// 先按 GetOrder 的规则确认订单存在并且属于这个用户（走查询缓存）；不属于的等同于不存在。
	if _, err := s.lookup(ctx, req.GetOrderId(), req.GetUserId()); err != nil {
		return nil, err
	}
	refunds, err := s.store.ListRefunds(ctx, req.GetOrderId())
	if err != nil {
		return nil, s.internal(ctx, "list refunds", err, "order_id", req.GetOrderId())
	}
	resp := &orderv1.ListRefundsResponse{Refunds: make([]*orderv1.Refund, len(refunds))}
	for i := range refunds {
		resp.Refunds[i] = refundToProto(&refunds[i])
	}
	return resp, nil
}

func refundToProto(r *store.Refund) *orderv1.Refund {
	p := &orderv1.Refund{
		RefundId:   r.RefundID,
		OrderId:    r.OrderID,
		UserId:     r.UserID,
		Status:     r.Status,
		Amount:     &commonv1.Money{Amount: r.Amount, Currency: r.Currency},
		Items:      make([]*orderv1.RefundItem, len(r.Items)),
		CreateTime: timestamppb.New(r.CreatedAt),
	}
	for i, it := range r.Items {
		p.Items[i] = &orderv1.RefundItem{
			SkuId: it.SKUID, Quantity: it.Quantity,
			Amount: &commonv1.Money{Amount: it.Amount, Currency: r.Currency},
		}
	}
	if r.Status == orderv1.RefundStatus_REFUND_STATUS_FAILED {
		p.FailReason = r.FailReason
	}
	if !r.CompletedAt.IsZero() {
		p.CompleteTime = timestamppb.New(r.CompletedAt)
	}
	return p
}

// handleRefundCompleted 处理支付服务对一笔退款的答复（payment.events 的 refund_completed）。
//
// 和支付结果一样按至少一次投递来写：退款单的条件更新带 status = PROCESSING，重复的答复影响 0 行、什么都不写。
// 成功时同一个事务里发 refunded：券服务据此记每张券退回的补贴，整笔订单退完时退券。事件里每一行带着
// “已经退成功的累计件数”，它是在订单行的锁里数出来的，所以几张退款单的 refunded 事件里这个数和它们提交的先后一致。
//
// 对不上的答复（没有这张退款单、订单号或金额不符）是数据或代码错了，重试不会变好，标成 ErrInvalidEvent 进死信。
func (s *Service) handleRefundCompleted(ctx context.Context, ev *eventv1.PaymentEvent) error {
	done := ev.GetRefundCompleted()
	if ev.GetOrderId() <= 0 || done.GetRefundId() <= 0 {
		return fmt.Errorf("%w: refund completion without order_id or refund_id", ErrInvalidEvent)
	}
	otelx.SetOrder(ctx, ev.GetOrderId(), ev.GetUserId())
	now := s.now()
	// 结果是这次事务结掉的退款单；nil 表示它已经处理过，什么都没写。
	settled, err := s.inTxValue(ctx, txRetry, ev.GetOrderId(), func(tx *store.Tx) (*store.Refund, error) {
		o, err := tx.LockOrder(ctx, ev.GetOrderId())
		if errors.Is(err, store.ErrNotFound) {
			// 有在处理的退款单的订单不会被归档，订单行一定在热库。
			return nil, fmt.Errorf("%w: refund %d completed for order %d, which is not in the hot database",
				ErrInvalidEvent, done.GetRefundId(), ev.GetOrderId())
		}
		if err != nil {
			return nil, err
		}
		r, err := tx.GetRefund(ctx, done.GetRefundId())
		if errors.Is(err, store.ErrNotFound) {
			// 退款单在 refund_requested 发出之前就提交了，答复不可能比它先到。
			return nil, fmt.Errorf("%w: refund %d of order %d was never recorded", ErrInvalidEvent, done.GetRefundId(), ev.GetOrderId())
		}
		if err != nil {
			return nil, err
		}
		if r.OrderID != o.OrderID {
			return nil, fmt.Errorf("%w: refund %d belongs to order %d, event says order %d",
				ErrInvalidEvent, r.RefundID, r.OrderID, ev.GetOrderId())
		}
		if r.Status != orderv1.RefundStatus_REFUND_STATUS_PROCESSING {
			return nil, nil // 已经处理过
		}
		if !done.GetSucceeded() {
			ok, err := tx.CompleteRefund(ctx, r.RefundID, orderv1.RefundStatus_REFUND_STATUS_FAILED, done.GetReason(), now)
			if err != nil || !ok {
				return nil, err
			}
			return r, nil
		}
		if got := done.GetAmount(); got.GetAmount() != r.Amount || got.GetCurrency() != r.Currency {
			return nil, fmt.Errorf("%w: refund %d is %d %s, payment refunded %d %s",
				ErrInvalidEvent, r.RefundID, r.Amount, r.Currency, got.GetAmount(), got.GetCurrency())
		}
		ok, err := tx.CompleteRefund(ctx, r.RefundID, orderv1.RefundStatus_REFUND_STATUS_SUCCEEDED, "", now)
		if err != nil {
			return nil, err
		}
		if !ok {
			// 订单行已被本事务锁住、状态刚读过，不应发生。
			return nil, fmt.Errorf("complete refund %d affected no rows", r.RefundID)
		}
		if o.Items, err = tx.Items(ctx, o.OrderID); err != nil {
			return nil, err
		}
		// 在刚才的更新之后读：这一张已经算在 Succeeded 里。
		usage, err := tx.RefundUsage(ctx, o.OrderID)
		if err != nil {
			return nil, err
		}
		body, err := refundedBody(o, r, usage)
		if err != nil {
			return nil, err
		}
		refunded := newEvent(store.OrderRef{OrderID: o.OrderID, UserID: o.UserID}, now)
		setEventCoupons(refunded, couponIDsOf(o))
		refunded.Body = &eventv1.OrderEvent_Refunded{Refunded: body}
		return r, s.addEvents(ctx, tx, refunded)
	})
	if err != nil {
		return fmt.Errorf("handle completion of refund %d of order %d: %w", done.GetRefundId(), ev.GetOrderId(), err)
	}
	if settled == nil {
		return nil
	}
	s.afterCommit(ctx, ev.GetOrderId())
	if done.GetSucceeded() {
		refundsCounter.Add(ctx, 1, refundSucceeded)
		return nil
	}
	// 订单在锁里核对过件数、金额按公式不会超，支付服务拒绝说明两边对这笔钱的认识不一样。件数已经放回，用户可以再申请。
	refundsCounter.Add(ctx, 1, refundFailed)
	otelx.SetReason(ctx, done.GetReason())
	s.logger.ErrorContext(ctx, "payment refused a refund",
		"order_id", ev.GetOrderId(), "refund_id", done.GetRefundId(), "payment_id", ev.GetPaymentId(),
		"amount", settled.Amount, "reason", done.GetReason())
	return nil
}

// refundedBody 构造 refunded 事件的内容：这一张退款单涉及的每一行，和整笔订单是不是已经退完。
// usage 必须是这一张置为成功之后读的。
func refundedBody(o *store.Order, r *store.Refund, usage map[int64]store.RefundUsage) (*eventv1.OrderRefunded, error) {
	lines := make(map[int64]store.Item, len(o.Items))
	full := len(o.Items) > 0
	for _, it := range o.Items {
		lines[it.SKUID] = it
		if usage[it.SKUID].Succeeded != int64(it.Quantity) {
			full = false
		}
	}
	body := &eventv1.OrderRefunded{RefundId: r.RefundID, OrderFullyRefunded: full, Lines: make([]*eventv1.RefundedLine, len(r.Items))}
	for i, it := range r.Items {
		line, ok := lines[it.SKUID]
		succeeded := usage[it.SKUID].Succeeded
		if !ok || succeeded < int64(it.Quantity) || succeeded > int64(line.Quantity) {
			return nil, fmt.Errorf("refund %d of order %d: sku %d has %d refunded of %d, this refund is %d",
				r.RefundID, o.OrderID, it.SKUID, succeeded, line.Quantity, it.Quantity)
		}
		body.Lines[i] = &eventv1.RefundedLine{
			SkuId: it.SKUID, Quantity: it.Quantity, LineQuantity: line.Quantity,
			RefundedQuantity: int32(succeeded), //nolint:gosec // 上面核对过不超过这一行的件数
		}
	}
	return body, nil
}
