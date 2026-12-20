package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
)

// 退款（设计文档 8b（二）第 3 节，ADR-0068）。
//
// 一笔订单的退款单和订单在同一个 slot。读写退款的事务第一步都是锁订单行（Tx.LockOrder）：
// 订单行锁就是这笔订单所有退款的互斥锁，所以“这一行已经退了几件”可以放心地从明细里加出来再判断。

// Refund 是 refunds 表的一行及其明细。
type Refund struct {
	RefundID  int64
	OrderID   int64
	UserID    int64
	PaymentID int64
	Status    orderv1.RefundStatus
	// Amount 是这一张退给用户的钱，等于 Items 的金额之和。
	Amount         int64
	Currency       string
	IdempotencyKey string
	RequestHash    []byte
	FailReason     string    // 空表示没有
	CompletedAt    time.Time // 零值表示还没有结果
	CreatedAt      time.Time
	Items          []RefundItem
}

// RefundItem 是 refund_items 表的一行。
type RefundItem struct {
	SKUID    int64
	Quantity int32
	Amount   int64
}

// RefundUsage 是订单的一行（一个 SKU）上退款的占用。
type RefundUsage struct {
	// Quantity、Amount 是 PROCESSING 和 SUCCEEDED 的退款单在这一行上的件数和金额之和：
	// 新的退款能退的件数、按累计该退的钱都要扣掉它们。
	Quantity int64
	Amount   int64
	// Succeeded 是其中已经退成功的件数。
	Succeeded int64
}

const refundColumns = `refund_id, order_id, user_id, payment_id, status, amount, currency, idempotency_key, request_hash,
	fail_reason, completed_at, created_at`

func scanRefund(row interface{ Scan(dest ...any) error }) (*Refund, error) {
	var (
		r           Refund
		status      int32
		failReason  sql.NullString
		completedAt sql.NullTime
	)
	err := row.Scan(&r.RefundID, &r.OrderID, &r.UserID, &r.PaymentID, &status, &r.Amount, &r.Currency, &r.IdempotencyKey, &r.RequestHash,
		&failReason, &completedAt, &r.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("scan refund: %w", err)
	}
	r.Status = orderv1.RefundStatus(status)
	r.FailReason = failReason.String
	r.CompletedAt = completedAt.Time
	return &r, nil
}

func listRefundItems(ctx context.Context, q queryer, tb tables, refundID int64) ([]RefundItem, error) {
	return queryRows(ctx, q,
		"SELECT sku_id, quantity, amount FROM "+tb.refundItems+" WHERE refund_id = ? ORDER BY sku_id", []any{refundID},
		func(rows *sql.Rows) (RefundItem, error) {
			var it RefundItem
			err := rows.Scan(&it.SKUID, &it.Quantity, &it.Amount)
			return it, err
		})
}

func getRefund(ctx context.Context, q queryer, tb tables, where string, args ...any) (*Refund, error) {
	r, err := scanRefund(q.QueryRowContext(ctx, "SELECT "+refundColumns+" FROM "+tb.refunds+" "+where, args...))
	if err != nil {
		return nil, err
	}
	if r.Items, err = listRefundItems(ctx, q, tb, r.RefundID); err != nil {
		return nil, fmt.Errorf("list items of refund %d: %w", r.RefundID, err)
	}
	return r, nil
}

// ListRefunds 读一笔订单的全部退款单，从新到旧（退款单号按时间递增）。读主库：退款单的状态要是最新的，
// 一笔订单的退款单只有几张。没有退款时返回空。
func (s *Store) ListRefunds(ctx context.Context, orderID int64) ([]Refund, error) {
	slot := s.router.ForOrder(orderID)
	tb, db := s.tables[slot], s.dbOf(slot)
	ptrs, err := queryRows(ctx, db,
		"SELECT "+refundColumns+" FROM "+tb.refunds+" WHERE order_id = ? ORDER BY refund_id DESC", []any{orderID},
		func(rows *sql.Rows) (*Refund, error) { return scanRefund(rows) })
	if err != nil {
		return nil, fmt.Errorf("list refunds of order %d: %w", orderID, err)
	}
	out := make([]Refund, len(ptrs))
	for i, r := range ptrs {
		if r.Items, err = listRefundItems(ctx, db, tb, r.RefundID); err != nil {
			return nil, fmt.Errorf("list items of refund %d: %w", r.RefundID, err)
		}
		out[i] = *r
	}
	return out, nil
}

// GetRefund 在事务里读一张退款单。调用方应当已经锁住它的订单行。
func (t *Tx) GetRefund(ctx context.Context, refundID int64) (*Refund, error) {
	return getRefund(ctx, t.tx, t.tables, "WHERE refund_id = ?", refundID)
}

// GetRefundByIdempotencyKey 在事务里按幂等键读退款单。只查得到本 slot 的：同一个用户的退款单都在他自己的 slot 上。
func (t *Tx) GetRefundByIdempotencyKey(ctx context.Context, userID int64, key string) (*Refund, error) {
	return getRefund(ctx, t.tx, t.tables, "WHERE user_id = ? AND idempotency_key = ?", userID, key)
}

// RefundUsage 在事务里读订单每一行上退款的占用，键是 SKU；没有退过的行不在结果里。
// 调用方必须已经锁住订单行（LockOrder），否则读到的数在判断和写入之间可能变。
func (t *Tx) RefundUsage(ctx context.Context, orderID int64) (map[int64]RefundUsage, error) {
	if err := t.own(orderID); err != nil {
		return nil, err
	}
	// 走 idx_refund_items_order，再按主键连退款单。FAILED 的退款单不算：它的件数已经放回。
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	rows, err := t.tx.QueryContext(ctx, `SELECT i.sku_id, r.status, SUM(i.quantity), SUM(i.amount)
		FROM `+t.tables.refundItems+` i JOIN `+t.tables.refunds+` r ON r.refund_id = i.refund_id
		WHERE i.order_id = ? AND r.status IN (?, ?)
		GROUP BY i.sku_id, r.status`,
		orderID, int32(orderv1.RefundStatus_REFUND_STATUS_PROCESSING), int32(orderv1.RefundStatus_REFUND_STATUS_SUCCEEDED))
	if err != nil {
		return nil, fmt.Errorf("refund usage of order %d: %w", orderID, err)
	}
	defer rows.Close()
	out := make(map[int64]RefundUsage)
	for rows.Next() {
		var (
			skuID, quantity, amount int64
			status                  int32
		)
		if err := rows.Scan(&skuID, &status, &quantity, &amount); err != nil {
			return nil, fmt.Errorf("scan refund usage: %w", err)
		}
		u := out[skuID]
		u.Quantity += quantity
		u.Amount += amount
		if orderv1.RefundStatus(status) == orderv1.RefundStatus_REFUND_STATUS_SUCCEEDED {
			u.Succeeded += quantity
		}
		out[skuID] = u
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate refund usage: %w", err)
	}
	return out, nil
}

// InsertRefund 插入一张 PROCESSING 的退款单和它的明细。(user_id, idempotency_key) 或 refund_id 冲突时返回 ErrDuplicate。
// 退款单必须和它的订单在本事务的 slot 上。金额之间的关系（Amount 等于各行之和）由调用方保证，这里原样写入。
func (t *Tx) InsertRefund(ctx context.Context, r *Refund, now time.Time) error {
	if err := t.own(r.OrderID); err != nil {
		return err
	}
	if err := t.own(r.RefundID); err != nil {
		return err
	}
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	_, err := t.tx.ExecContext(ctx, `INSERT INTO `+t.tables.refunds+`
		(refund_id, order_id, user_id, payment_id, status, amount, currency, idempotency_key, request_hash, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		r.RefundID, r.OrderID, r.UserID, r.PaymentID, int32(orderv1.RefundStatus_REFUND_STATUS_PROCESSING),
		r.Amount, r.Currency, r.IdempotencyKey, r.RequestHash, now, now)
	if mysqlx.IsDuplicateKey(err) {
		return fmt.Errorf("insert refund: %w: %w", ErrDuplicate, err)
	}
	if err != nil {
		return fmt.Errorf("insert refund: %w", err)
	}
	for _, it := range r.Items {
		if _, err := t.tx.ExecContext(ctx, "INSERT INTO "+t.tables.refundItems+ //nolint:gosec // 表名只来自 sharding.Table
			" (refund_id, order_id, sku_id, quantity, amount, created_at) VALUES (?, ?, ?, ?, ?, ?)",
			r.RefundID, r.OrderID, it.SKUID, it.Quantity, it.Amount, now); err != nil {
			return fmt.Errorf("insert refund item: %w", err)
		}
	}
	return nil
}

// CompleteRefund 把 PROCESSING 的退款单改为 status（SUCCEEDED 或 FAILED）。已经有结果的退款单返回 false，什么都不改。
func (t *Tx) CompleteRefund(ctx context.Context, refundID int64, status orderv1.RefundStatus, failReason string, now time.Time) (bool, error) {
	if status != orderv1.RefundStatus_REFUND_STATUS_SUCCEEDED && status != orderv1.RefundStatus_REFUND_STATUS_FAILED {
		return false, fmt.Errorf("complete refund %d: %s is not a final status", refundID, status)
	}
	var reason any
	if failReason != "" {
		reason = failReason
	}
	return t.exec(ctx, `UPDATE `+t.tables.refunds+` SET status = ?, fail_reason = ?, completed_at = ?, updated_at = ?
		WHERE refund_id = ? AND status = ?`,
		int32(status), reason, now, now, refundID, int32(orderv1.RefundStatus_REFUND_STATUS_PROCESSING))
}
