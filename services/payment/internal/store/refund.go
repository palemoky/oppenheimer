package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	paymentv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/payment/v1"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
)

// 已支付订单的退款（设计文档 8b（二）第 5 节，ADR-0068）。

// ErrRefundNotFound 表示这笔退款没有处理过。
var ErrRefundNotFound = errors.New("refund not found")

// ErrDuplicateRefund 表示同一个 refund_id 已经有记录。
var ErrDuplicateRefund = errors.New("refund already recorded")

// refunds.status 的取值。
const (
	refundSucceeded = 1
	refundFailed    = 2
)

// Refund 是 refunds 表的一行：订单服务要求的一笔退款和它的结果。
type Refund struct {
	RefundID  int64
	PaymentID int64
	OrderID   int64
	UserID    int64
	// Succeeded 为 false 时钱没有退，FailReason 是原因码。
	Succeeded  bool
	Amount     int64
	Currency   string
	FailReason string
	CreatedAt  time.Time
}

// LockByID 在事务里读支付单并加行锁，不存在时返回 ErrNotFound。
// 处理退款的事务先拿它：同一张支付单的退款在这里排队，后面读到的 refunded_amount 在提交之前不会变。
func (s *Store) LockByID(ctx context.Context, tx *sql.Tx, paymentID int64) (Payment, error) {
	p, err := scanPayment(tx.QueryRowContext(ctx, "SELECT "+columns+" FROM payments WHERE payment_id = ? FOR UPDATE", paymentID))
	if errors.Is(err, sql.ErrNoRows) {
		return Payment{}, ErrNotFound
	}
	if err != nil {
		return Payment{}, fmt.Errorf("lock payment %d: %w", paymentID, err)
	}
	return p, nil
}

// GetRefund 在事务里读一笔退款的记录，没有处理过时返回 ErrRefundNotFound。
func (s *Store) GetRefund(ctx context.Context, tx *sql.Tx, refundID int64) (Refund, error) {
	var (
		r      Refund
		status int32
		reason sql.NullString
	)
	err := tx.QueryRowContext(ctx,
		"SELECT refund_id, payment_id, order_id, user_id, status, amount, currency, fail_reason, created_at FROM refunds WHERE refund_id = ?",
		refundID).Scan(&r.RefundID, &r.PaymentID, &r.OrderID, &r.UserID, &status, &r.Amount, &r.Currency, &reason, &r.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Refund{}, ErrRefundNotFound
	}
	if err != nil {
		return Refund{}, fmt.Errorf("get refund %d: %w", refundID, err)
	}
	r.Succeeded = status == refundSucceeded
	r.FailReason = reason.String
	r.CreatedAt = r.CreatedAt.UTC()
	return r, nil
}

// InsertRefund 在事务里记下一笔退款的结果。refund_id 已经有记录时返回 ErrDuplicateRefund。
func (s *Store) InsertRefund(ctx context.Context, tx *sql.Tx, r Refund) error {
	status := refundFailed
	var reason any
	if r.Succeeded {
		status = refundSucceeded
	} else {
		reason = r.FailReason
	}
	_, err := tx.ExecContext(ctx,
		`INSERT INTO refunds (refund_id, payment_id, order_id, user_id, status, amount, currency, fail_reason, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		r.RefundID, r.PaymentID, r.OrderID, r.UserID, status, r.Amount, r.Currency, reason, r.CreatedAt)
	if mysqlx.IsDuplicateKey(err) {
		return ErrDuplicateRefund
	}
	if err != nil {
		return fmt.Errorf("insert refund %d: %w", r.RefundID, err)
	}
	return nil
}

// AddRefund 在事务里把 amount 加到支付单的 refunded_amount 上，条件是：支付单属于这笔订单、币种相同、
// 状态是 SUCCEEDED，并且加上之后不超过收的钱。条件不满足时返回 false，什么都不改。
//
// “退的钱不超过收的钱”就由这一条语句保证，不依赖调用方先读后算：订单服务在自己的库里核对过件数和金额，
// 这里是钱所在的库里的第二道闸（ADR-0068）。
//
// amount 必须大于 0：加 0 不改变任何列，MySQL 报影响 0 行，返回值会和“条件不满足”混在一起。
//
// 不要求 notified = 1：订单服务只会为它接受了的支付发退款，但“接受”的答复和退款请求走的是同一个 topic，
// outbox 重发可能让退款请求先到；那时支付单是 SUCCEEDED、还没标记，退款照常做，答复到了再标记。
func (s *Store) AddRefund(ctx context.Context, tx *sql.Tx, paymentID, orderID, amount int64, currency string, now time.Time) (bool, error) {
	if amount <= 0 {
		return false, fmt.Errorf("add refund to payment %d: amount %d is not positive", paymentID, amount)
	}
	return exec(ctx, tx, "add refund",
		`UPDATE payments SET refunded_amount = refunded_amount + ?, updated_at = ?
		 WHERE payment_id = ? AND order_id = ? AND currency = ? AND status = ? AND refunded_amount <= amount - ?`,
		amount, now, paymentID, orderID, currency, int32(paymentv1.PaymentStatus_PAYMENT_STATUS_SUCCEEDED), amount)
}
