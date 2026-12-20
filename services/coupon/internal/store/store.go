// Package store 是 coupon 服务的 SQL 访问层。
//
// 每个方法对应一条或一组语句，只负责把结果翻译成 Go 值，不做业务判断；
// 状态机、加锁顺序和错误码都由 service 层决定。
package store

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/outbox"
	"github.com/palemoky/oppenheimer/services/coupon/internal/rule"
)

// CouponStatus 是 user_coupon.status 的取值，和 coupon.v1.UserCouponStatus 的数值一致。
type CouponStatus int8

// 取值与迁移文件中的注释一致，写入数据库后不能再改。
const (
	CouponAvailable CouponStatus = 1
	CouponLocked    CouponStatus = 2
	CouponRedeemed  CouponStatus = 3
	CouponExpired   CouponStatus = 4
)

// LockStatus 是 coupon_lock.status 的取值。
type LockStatus int8

// 取值与迁移文件中的注释一致，写入数据库后不能再改。
const (
	LockLocked   LockStatus = 1
	LockRedeemed LockStatus = 2
	LockReleased LockStatus = 3
	// LockReturned：这笔订单整单退完，券已经退回（ADR-0068）。只能从 LockRedeemed 来。
	LockReturned LockStatus = 4
)

func (s LockStatus) String() string {
	switch s {
	case LockLocked:
		return "LOCKED"
	case LockRedeemed:
		return "REDEEMED"
	case LockReleased:
		return "RELEASED"
	case LockReturned:
		return "RETURNED"
	default:
		return fmt.Sprintf("LockStatus(%d)", int8(s))
	}
}

// FlowAction 是 coupon_flow.action 的取值。
type FlowAction int8

// 取值与迁移文件中的注释一致，写入数据库后不能再改。
const (
	FlowClaim   FlowAction = 1
	FlowLock    FlowAction = 2
	FlowRedeem  FlowAction = 3
	FlowRelease FlowAction = 4
	FlowExpire  FlowAction = 5
	// FlowReturn：整单退款，券退回给用户。
	FlowReturn FlowAction = 6
)

// Template 是 coupon_template 的一行。
type Template struct {
	ID    int64
	Title string
	Rule  rule.Rule
	// Layer 和 Exclusive 是叠加的规则（ADR-0067）：每层最多一张，Exclusive 的只能单独用。
	Layer     rule.Layer
	Exclusive bool
	// 有效期两种写法只用一种：ValidDays 大于 0 时是“领取后这么多天”，否则是固定的 [ValidFrom, ValidUntil)。
	ValidFrom  time.Time
	ValidUntil time.Time
	ValidDays  int32
}

// Batch 是 coupon_batch 的一行。
type Batch struct {
	ID           int64
	TemplateID   int64
	Total        int64
	Claimed      int64
	PerUserLimit int32
	ClaimFrom    time.Time
	ClaimUntil   time.Time
}

// UserCoupon 是 user_coupon 的一行。
type UserCoupon struct {
	ID         int64
	UserID     int64
	BatchID    int64
	TemplateID int64
	Status     CouponStatus
	// OrderID 是锁定或核销它的订单，没有时是 0。
	OrderID    int64
	ValidFrom  time.Time
	ValidUntil time.Time
	ClaimKey   string
	ClaimedAt  time.Time
	// RemindAt 是该提醒“快到期了”的时刻，零值表示不提醒。只在插入时用，读出来的券不带它。
	RemindAt time.Time
}

// LineDiscount 是一行商品分摊到的优惠。
type LineDiscount struct {
	SKUID    int64 `json:"sku_id"`
	Discount int64 `json:"discount"`
}

// LockItem 是 coupon_lock_item 的一行：一笔订单锁的一张券。
type LockItem struct {
	UserCouponID int64
	// Discount 是这张券的优惠，Lines 是它在每一行上的分摊。
	Discount int64
	Lines    []LineDiscount
}

// Lock 是 coupon_lock 的一行。
type Lock struct {
	OrderID int64
	UserID  int64
	// UserCouponID 为 0 表示这一行是先到的 Release 留下的标记，没有券。锁了两张券时是券号小的那一张；
	// 这笔订单的全部券在 coupon_lock_item 里。
	UserCouponID int64
	Status       LockStatus
	Discount     int64
	Currency     string
	Lines        []LineDiscount
	// RequestHash 是锁定请求内容的摘要，标记行没有。
	RequestHash []byte
}

// Store 持有连接池，提供事务入口和事务外的查询。
type Store struct {
	db *sql.DB
}

// New 返回使用 db 的 Store。
func New(db *sql.DB) *Store {
	return &Store{db: db}
}

// InTx 在一个事务里执行 fn。
func (s *Store) InTx(ctx context.Context, fn func(*Tx) error) error {
	return mysqlx.InTx(ctx, s.db, func(tx *sql.Tx) error {
		return fn(&Tx{tx: tx})
	})
}

// querier 是 *sql.DB 和 *sql.Tx 都有的查询方法，让同一段读取代码在事务内外都能用。
type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// CreateTemplate 插入一个模板，返回它的 ID。规则是否自洽由调用方先用 rule.Rule.Validate 检查。
func (s *Store) CreateTemplate(ctx context.Context, t Template) (int64, error) {
	var skus any // NULL
	if len(t.Rule.SKUIDs) > 0 {
		b, err := json.Marshal(t.Rule.SKUIDs)
		if err != nil {
			return 0, fmt.Errorf("encode sku ids: %w", err)
		}
		skus = string(b)
	}
	var from, until any // NULL
	if t.ValidDays == 0 {
		from, until = t.ValidFrom, t.ValidUntil
	}
	res, err := s.db.ExecContext(ctx, `
		INSERT INTO coupon_template
		       (title, kind, currency, threshold, face_value, pay_rate_bps, max_discount, scope, merchant_id, sku_ids,
		        valid_from, valid_until, valid_days, layer, exclusive)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		t.Title, t.Rule.Kind, t.Rule.Currency, t.Rule.Threshold, t.Rule.FaceValue, t.Rule.PayRateBps, t.Rule.MaxDiscount,
		t.Rule.Scope, t.Rule.MerchantID, skus, from, until, t.ValidDays, t.Layer, t.Exclusive)
	if err != nil {
		return 0, fmt.Errorf("insert coupon template: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("last insert id: %w", err)
	}
	return id, nil
}

// GetTemplate 读一个模板。不存在时 found 为 false。
func (s *Store) GetTemplate(ctx context.Context, id int64) (t Template, found bool, err error) {
	var (
		skus        sql.Null[string]
		from, until sql.Null[time.Time]
	)
	err = s.db.QueryRowContext(ctx, `
		SELECT template_id, title, kind, currency, threshold, face_value, pay_rate_bps, max_discount, scope, merchant_id,
		       sku_ids, valid_from, valid_until, valid_days, layer, exclusive
		  FROM coupon_template WHERE template_id = ?`, id,
	).Scan(&t.ID, &t.Title, &t.Rule.Kind, &t.Rule.Currency, &t.Rule.Threshold, &t.Rule.FaceValue, &t.Rule.PayRateBps,
		&t.Rule.MaxDiscount, &t.Rule.Scope, &t.Rule.MerchantID, &skus, &from, &until, &t.ValidDays, &t.Layer, &t.Exclusive)
	if errors.Is(err, sql.ErrNoRows) {
		return Template{}, false, nil
	}
	if err != nil {
		return Template{}, false, fmt.Errorf("select coupon template %d: %w", id, err)
	}
	if skus.Valid {
		if err := json.Unmarshal([]byte(skus.V), &t.Rule.SKUIDs); err != nil {
			return Template{}, false, fmt.Errorf("decode sku ids of template %d: %w", id, err)
		}
	}
	t.ValidFrom, t.ValidUntil = from.V, until.V
	return t, true, nil
}

// CreateBatch 插入一个批次，返回它的 ID。
func (s *Store) CreateBatch(ctx context.Context, b Batch) (int64, error) {
	res, err := s.db.ExecContext(ctx, `
		INSERT INTO coupon_batch (template_id, total, per_user_limit, claim_from, claim_until) VALUES (?, ?, ?, ?, ?)`,
		b.TemplateID, b.Total, b.PerUserLimit, b.ClaimFrom, b.ClaimUntil)
	if err != nil {
		return 0, fmt.Errorf("insert coupon batch: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("last insert id: %w", err)
	}
	return id, nil
}

// GetBatch 读一个批次。不存在时 found 为 false。
func (s *Store) GetBatch(ctx context.Context, id int64) (b Batch, found bool, err error) {
	err = s.db.QueryRowContext(ctx, `
		SELECT batch_id, template_id, total, claimed, per_user_limit, claim_from, claim_until
		  FROM coupon_batch WHERE batch_id = ?`, id,
	).Scan(&b.ID, &b.TemplateID, &b.Total, &b.Claimed, &b.PerUserLimit, &b.ClaimFrom, &b.ClaimUntil)
	if errors.Is(err, sql.ErrNoRows) {
		return Batch{}, false, nil
	}
	if err != nil {
		return Batch{}, false, fmt.Errorf("select coupon batch %d: %w", id, err)
	}
	return b, true, nil
}

// CountBatchCoupons 数一个批次在 user_coupon 里的行数。给测试和对账核对 coupon_batch.claimed 用。
func (s *Store) CountBatchCoupons(ctx context.Context, batchID int64) (int64, error) {
	var n int64
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM user_coupon WHERE batch_id = ?`, batchID).Scan(&n); err != nil {
		return 0, fmt.Errorf("count coupons of batch %d: %w", batchID, err)
	}
	return n, nil
}

const userCouponColumns = `user_coupon_id, user_id, batch_id, template_id, status, order_id, valid_from, valid_until, claim_key, created_at`

func scanUserCoupon(row interface{ Scan(...any) error }) (UserCoupon, error) {
	var c UserCoupon
	err := row.Scan(&c.ID, &c.UserID, &c.BatchID, &c.TemplateID, &c.Status, &c.OrderID, &c.ValidFrom, &c.ValidUntil,
		&c.ClaimKey, &c.ClaimedAt)
	return c, err
}

// GetUserCouponByClaimKey 按领取时的幂等键读一张券。不存在时 found 为 false。
func (s *Store) GetUserCouponByClaimKey(ctx context.Context, userID int64, key string) (UserCoupon, bool, error) {
	return userCouponByClaimKey(ctx, s.db, userID, key)
}

func userCouponByClaimKey(ctx context.Context, q querier, userID int64, key string) (UserCoupon, bool, error) {
	c, err := scanUserCoupon(q.QueryRowContext(ctx,
		`SELECT `+userCouponColumns+` FROM user_coupon WHERE user_id = ? AND claim_key = ?`, userID, key))
	if errors.Is(err, sql.ErrNoRows) {
		return UserCoupon{}, false, nil
	}
	if err != nil {
		return UserCoupon{}, false, fmt.Errorf("select coupon of user %d by claim key: %w", userID, err)
	}
	return c, true, nil
}

// GetUserCoupon 读一个用户的一张券。不存在，或者不属于这个用户时 found 为 false。
func (s *Store) GetUserCoupon(ctx context.Context, userID, userCouponID int64) (UserCoupon, bool, error) {
	c, err := scanUserCoupon(s.db.QueryRowContext(ctx,
		`SELECT `+userCouponColumns+` FROM user_coupon WHERE user_coupon_id = ? AND user_id = ?`, userCouponID, userID))
	if errors.Is(err, sql.ErrNoRows) {
		return UserCoupon{}, false, nil
	}
	if err != nil {
		return UserCoupon{}, false, fmt.Errorf("select coupon %d: %w", userCouponID, err)
	}
	return c, true, nil
}

// ListUserCoupons 按 user_coupon_id 从大到小（也就是领取时间从新到旧）列出一个用户的券，最多 limit 张。
// status 为 0 表示不筛选；before 大于 0 时只要 user_coupon_id 小于它的。
//
// 筛选按“现在对用户来说的状态”：还标着 AVAILABLE、但在 now 已经过了有效期的券算 EXPIRED
// （批量改状态的任务跑之前就是这样），所以筛可用的不会带上它们，筛过期的会带上。
func (s *Store) ListUserCoupons(ctx context.Context, userID int64, status CouponStatus, before int64, limit int, now time.Time) ([]UserCoupon, error) {
	query := `SELECT ` + userCouponColumns + ` FROM user_coupon WHERE user_id = ?`
	args := []any{userID}
	if before > 0 {
		query += ` AND user_coupon_id < ?`
		args = append(args, before)
	}
	switch status {
	case 0:
	case CouponAvailable:
		query += ` AND status = ? AND valid_until > ?`
		args = append(args, CouponAvailable, now)
	case CouponExpired:
		query += ` AND (status = ? OR (status = ? AND valid_until <= ?))`
		args = append(args, CouponExpired, CouponAvailable, now)
	default:
		query += ` AND status = ?`
		args = append(args, status)
	}
	query += ` ORDER BY user_coupon_id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list coupons of user %d: %w", userID, err)
	}
	defer rows.Close()
	out := make([]UserCoupon, 0, limit)
	for rows.Next() {
		c, err := scanUserCoupon(rows)
		if err != nil {
			return nil, fmt.Errorf("scan coupon of user %d: %w", userID, err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list coupons of user %d: %w", userID, err)
	}
	return out, nil
}

// ListUsableCoupons 列出一个用户在 now 能用的券（AVAILABLE，在有效期里），按到期时间从近到远，最多 limit 张。
// 给试算用：券多的时候先看快到期的。
//
// 走 (user_id, user_coupon_id) 的索引读出这个用户的全部券再过滤、排序：用过的券多的用户会多读一些行。
// 要不要加 (user_id, status, valid_until) 的索引放到分片那一项一起定（设计文档 8b（一）第 6 节）。
func (s *Store) ListUsableCoupons(ctx context.Context, userID int64, now time.Time, limit int) ([]UserCoupon, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+userCouponColumns+`
		  FROM user_coupon
		 WHERE user_id = ? AND status = ? AND valid_from <= ? AND valid_until > ?
		 ORDER BY valid_until, user_coupon_id LIMIT ?`, userID, CouponAvailable, now, now, limit)
	if err != nil {
		return nil, fmt.Errorf("list usable coupons of user %d: %w", userID, err)
	}
	defer rows.Close()
	var out []UserCoupon
	for rows.Next() {
		c, err := scanUserCoupon(rows)
		if err != nil {
			return nil, fmt.Errorf("scan coupon of user %d: %w", userID, err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list usable coupons of user %d: %w", userID, err)
	}
	return out, nil
}

// GetLockItems 读一笔订单锁的券（不加锁），按计算的先后。
func (s *Store) GetLockItems(ctx context.Context, orderID int64) ([]LockItem, error) {
	return lockItemsOf(ctx, s.db, orderID)
}

// rowsQuerier 是 *sql.DB 和 *sql.Tx 都有的多行查询方法。
type rowsQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func lockItemsOf(ctx context.Context, q rowsQuerier, orderID int64) ([]LockItem, error) {
	rows, err := q.QueryContext(ctx,
		`SELECT user_coupon_id, discount, line_discounts FROM coupon_lock_item WHERE order_id = ? ORDER BY seq`, orderID)
	if err != nil {
		return nil, fmt.Errorf("select coupon lock items of order %d: %w", orderID, err)
	}
	defer rows.Close()
	var out []LockItem
	for rows.Next() {
		var (
			it    LockItem
			lines sql.Null[string]
		)
		if err := rows.Scan(&it.UserCouponID, &it.Discount, &lines); err != nil {
			return nil, fmt.Errorf("scan coupon lock item of order %d: %w", orderID, err)
		}
		if lines.Valid {
			if err := json.Unmarshal([]byte(lines.V), &it.Lines); err != nil {
				return nil, fmt.Errorf("decode line discounts of coupon %d in order %d: %w", it.UserCouponID, orderID, err)
			}
		}
		out = append(out, it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("select coupon lock items of order %d: %w", orderID, err)
	}
	return out, nil
}

// GetLock 读一笔订单的锁定记录（不加锁）。不存在时 found 为 false。
func (s *Store) GetLock(ctx context.Context, orderID int64) (Lock, bool, error) {
	return lockOf(ctx, s.db, orderID, "")
}

func lockOf(ctx context.Context, q querier, orderID int64, lockClause string) (Lock, bool, error) {
	var (
		l     Lock
		lines sql.Null[string]
	)
	// lockClause 只来自本包里的固定字面量，不含外部输入。
	err := q.QueryRowContext(ctx, `
		SELECT order_id, user_id, user_coupon_id, status, discount, currency, line_discounts, request_hash
		  FROM coupon_lock WHERE order_id = ? `+lockClause, orderID, //nolint:gosec // 见上
	).Scan(&l.OrderID, &l.UserID, &l.UserCouponID, &l.Status, &l.Discount, &l.Currency, &lines, &l.RequestHash)
	if errors.Is(err, sql.ErrNoRows) {
		return Lock{}, false, nil
	}
	if err != nil {
		return Lock{}, false, fmt.Errorf("select coupon lock of order %d: %w", orderID, err)
	}
	if lines.Valid {
		if err := json.Unmarshal([]byte(lines.V), &l.Lines); err != nil {
			return Lock{}, false, fmt.Errorf("decode line discounts of order %d: %w", orderID, err)
		}
	}
	return l, true, nil
}

// Tx 是事务内的操作集合。
type Tx struct {
	tx *sql.Tx
}

// LockUserClaim 保证这个用户在这个批次里有一行计数，并对它加排他锁。
//
// 同一个用户对同一个批次的并发领取在这里排队：后面的要等前面的事务结束，才能读到它领没领到。
// 用 ON DUPLICATE KEY UPDATE 而不是 INSERT IGNORE：后者撞上唯一键时只加共享锁，
// 两个并发事务都拿着共享锁再去更新这一行就会死锁。
func (t *Tx) LockUserClaim(ctx context.Context, userID, batchID int64) error {
	_, err := t.tx.ExecContext(ctx, `
		INSERT INTO user_batch_claim (user_id, batch_id, claimed) VALUES (?, ?, 0)
		ON DUPLICATE KEY UPDATE claimed = claimed`, userID, batchID)
	if err != nil {
		return fmt.Errorf("lock claim count of user %d in batch %d: %w", userID, batchID, err)
	}
	return nil
}

// UserCouponByClaimKey 在事务里按幂等键读一张券。
func (t *Tx) UserCouponByClaimKey(ctx context.Context, userID int64, key string) (UserCoupon, bool, error) {
	return userCouponByClaimKey(ctx, t.tx, userID, key)
}

// IncUserClaim 把这个用户在这个批次里的已领数加一，前提是还没到 limit。到了上限时 ok 为 false。
// 调用前要先 LockUserClaim（保证行存在）。
func (t *Tx) IncUserClaim(ctx context.Context, userID, batchID int64, limit int32) (ok bool, err error) {
	return t.updateOne(ctx, fmt.Sprintf("increase claim count of user %d in batch %d", userID, batchID), `
		UPDATE user_batch_claim SET claimed = claimed + 1 WHERE user_id = ? AND batch_id = ? AND claimed < ?`,
		userID, batchID, limit)
}

// IncBatchClaimed 把批次的已领数加一，前提是还没领完。领完了时 ok 为 false。
//
// 防超发就靠这一条的条件：两个事务不可能都看到同一个“还剩一张”，后到的那个在行锁上等，
// 等到之后条件已经不成立，影响 0 行。
func (t *Tx) IncBatchClaimed(ctx context.Context, batchID int64) (ok bool, err error) {
	return t.updateOne(ctx, fmt.Sprintf("increase claimed of batch %d", batchID),
		`UPDATE coupon_batch SET claimed = claimed + 1 WHERE batch_id = ? AND claimed < total`, batchID)
}

// InsertUserCoupon 插入一张券。撞上领取的幂等键（同一用户、同一个键已经领过）时 inserted 为 false。
func (t *Tx) InsertUserCoupon(ctx context.Context, c UserCoupon) (inserted bool, err error) {
	_, err = t.tx.ExecContext(ctx, `
		INSERT INTO user_coupon (user_coupon_id, user_id, batch_id, template_id, status, valid_from, valid_until, claim_key, created_at, remind_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		c.ID, c.UserID, c.BatchID, c.TemplateID, c.Status, c.ValidFrom, c.ValidUntil, c.ClaimKey, c.ClaimedAt,
		sql.Null[time.Time]{V: c.RemindAt, Valid: !c.RemindAt.IsZero()})
	if mysqlx.IsDuplicateKey(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("insert coupon %d: %w", c.ID, err)
	}
	return true, nil
}

// InsertFlow 追加一条流水。
func (t *Tx) InsertFlow(ctx context.Context, userCouponID, userID int64, action FlowAction, orderID int64, at time.Time) error {
	_, err := t.tx.ExecContext(ctx,
		`INSERT INTO coupon_flow (user_coupon_id, user_id, action, order_id, created_at) VALUES (?, ?, ?, ?, ?)`,
		userCouponID, userID, action, orderID, at)
	if err != nil {
		return fmt.Errorf("insert flow of coupon %d: %w", userCouponID, err)
	}
	return nil
}

// InsertLockOrLock 插入订单的锁定记录；记录已存在时不修改它，但对它加排他锁。订单已有记录时 inserted 为 false。
//
// Lock、Redeem、Release 都先拿这一行的锁，再去动 user_coupon：加锁的次序固定，三者之间不会死锁。
// 用 ON DUPLICATE KEY UPDATE 的理由同 LockUserClaim。
func (t *Tx) InsertLockOrLock(ctx context.Context, l Lock) (inserted bool, err error) {
	var hash any // NULL
	if len(l.RequestHash) > 0 {
		hash = l.RequestHash
	}
	res, err := t.tx.ExecContext(ctx, `
		INSERT INTO coupon_lock (order_id, user_id, user_coupon_id, status, request_hash) VALUES (?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE status = status`, l.OrderID, l.UserID, l.UserCouponID, l.Status, hash)
	if err != nil {
		return false, fmt.Errorf("insert coupon lock of order %d: %w", l.OrderID, err)
	}
	// 受影响行数：新插入为 1；已存在且未修改为 0（mysqlx 固定了按实际修改的行数计）。
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("rows affected: %w", err)
	}
	return n == 1, nil
}

// LockForUpdate 以排他锁读一笔订单的锁定记录。不存在时 found 为 false。
func (t *Tx) LockForUpdate(ctx context.Context, orderID int64) (Lock, bool, error) {
	return lockOf(ctx, t.tx, orderID, "FOR UPDATE")
}

// SetLockResult 把算出的优惠写进刚插入的锁定记录。
func (t *Tx) SetLockResult(ctx context.Context, orderID, discount int64, currency string, lines []LineDiscount) error {
	b, err := json.Marshal(lines)
	if err != nil {
		return fmt.Errorf("encode line discounts: %w", err)
	}
	ok, err := t.updateOne(ctx, fmt.Sprintf("set result of coupon lock %d", orderID), `
		UPDATE coupon_lock SET discount = ?, currency = ?, line_discounts = ? WHERE order_id = ? AND status = ?`,
		discount, currency, string(b), orderID, LockLocked)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("coupon lock of order %d is not in LOCKED", orderID)
	}
	return nil
}

// LockItems 在事务里读一笔订单锁的券，按计算的先后。调用方已经持有这笔订单的锁定记录的排他锁，
// 明细只在那把锁下面写，所以这里不用再加锁。
func (t *Tx) LockItems(ctx context.Context, orderID int64) ([]LockItem, error) {
	return lockItemsOf(ctx, t.tx, orderID)
}

// InsertLockItem 记下一笔订单锁的一张券。seq 是计算的先后，从 0 起。
func (t *Tx) InsertLockItem(ctx context.Context, orderID int64, seq int, it LockItem) error {
	b, err := json.Marshal(it.Lines)
	if err != nil {
		return fmt.Errorf("encode line discounts: %w", err)
	}
	_, err = t.tx.ExecContext(ctx, `
		INSERT INTO coupon_lock_item (order_id, user_coupon_id, seq, discount, line_discounts) VALUES (?, ?, ?, ?, ?)`,
		orderID, it.UserCouponID, seq, it.Discount, string(b))
	if err != nil {
		return fmt.Errorf("insert coupon lock item %d of order %d: %w", it.UserCouponID, orderID, err)
	}
	return nil
}

// TransitionLock 把锁定记录从 from 改到 to。记录不在 from 时 ok 为 false。
func (t *Tx) TransitionLock(ctx context.Context, orderID int64, from, to LockStatus) (ok bool, err error) {
	return t.updateOne(ctx, fmt.Sprintf("move coupon lock %d from %s to %s", orderID, from, to),
		`UPDATE coupon_lock SET status = ? WHERE order_id = ? AND status = ?`, to, orderID, from)
}

// UserCouponForUpdate 以排他锁读一个用户的一张券。不存在，或者不属于这个用户时 found 为 false。
func (t *Tx) UserCouponForUpdate(ctx context.Context, userID, userCouponID int64) (UserCoupon, bool, error) {
	c, err := scanUserCoupon(t.tx.QueryRowContext(ctx,
		`SELECT `+userCouponColumns+` FROM user_coupon WHERE user_coupon_id = ? AND user_id = ? FOR UPDATE`, userCouponID, userID))
	if errors.Is(err, sql.ErrNoRows) {
		return UserCoupon{}, false, nil
	}
	if err != nil {
		return UserCoupon{}, false, fmt.Errorf("select coupon %d for update: %w", userCouponID, err)
	}
	return c, true, nil
}

// TransitionCoupon 把一张券从 from 改到 to，并把它记的订单从 fromOrder 改成 toOrder。
// 券不在 from、或者记的不是 fromOrder 时 ok 为 false。
//
// 条件里带订单号：释放和核销只能由占着这张券的那笔订单做，别的订单的迟到的事件改不了它。
func (t *Tx) TransitionCoupon(ctx context.Context, userCouponID int64, from, to CouponStatus, fromOrder, toOrder int64) (ok bool, err error) {
	return t.updateOne(ctx, fmt.Sprintf("move coupon %d from %d to %d", userCouponID, from, to), `
		UPDATE user_coupon SET status = ?, order_id = ?, version = version + 1
		 WHERE user_coupon_id = ? AND status = ? AND order_id = ?`, to, toOrder, userCouponID, from, fromOrder)
}

// updateOne 执行一条预期影响零行或一行的更新，返回有没有影响到。
func (t *Tx) updateOne(ctx context.Context, what, query string, args ...any) (bool, error) {
	res, err := t.tx.ExecContext(ctx, query, args...)
	if err != nil {
		return false, fmt.Errorf("%s: %w", what, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("%s: rows affected: %w", what, err)
	}
	return n == 1, nil
}

// ---------- 退款（设计文档 8b（二）第 6 节，ADR-0068） ----------

// RefundShare 是 coupon_refund 的一行：一笔退款里一张券在一行商品上退回的补贴。
type RefundShare struct {
	RefundID     int64
	UserCouponID int64
	SKUID        int64
	Amount       int64
}

// ShareKey 是“一张券在订单的一行上”。
type ShareKey struct {
	UserCouponID int64
	SKUID        int64
}

// ListRefundShares 读一笔订单记下的全部补贴退回（不加锁），给测试和排查用。
func (s *Store) ListRefundShares(ctx context.Context, orderID int64) ([]RefundShare, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT refund_id, user_coupon_id, sku_id, amount FROM coupon_refund WHERE order_id = ? ORDER BY refund_id, user_coupon_id, sku_id`, orderID)
	if err != nil {
		return nil, fmt.Errorf("select coupon refunds of order %d: %w", orderID, err)
	}
	defer rows.Close()
	var out []RefundShare
	for rows.Next() {
		var r RefundShare
		if err := rows.Scan(&r.RefundID, &r.UserCouponID, &r.SKUID, &r.Amount); err != nil {
			return nil, fmt.Errorf("scan coupon refund of order %d: %w", orderID, err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("select coupon refunds of order %d: %w", orderID, err)
	}
	return out, nil
}

// RefundRecorded 报告这笔退款是不是已经记过。调用方已经持有这笔订单的锁定记录的排他锁：
// coupon_refund 只在那把锁下面写，所以读到“没有”之后到提交之前不会冒出来。
func (t *Tx) RefundRecorded(ctx context.Context, refundID int64) (bool, error) {
	var one int
	err := t.tx.QueryRowContext(ctx, `SELECT 1 FROM coupon_refund WHERE refund_id = ? LIMIT 1`, refundID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("select coupon refund %d: %w", refundID, err)
	}
	return true, nil
}

// RefundedShares 返回这笔订单每张券在每一行上已经记下的补贴退回之和。调用方已经持有锁定记录的排他锁。
func (t *Tx) RefundedShares(ctx context.Context, orderID int64) (map[ShareKey]int64, error) {
	rows, err := t.tx.QueryContext(ctx,
		`SELECT user_coupon_id, sku_id, SUM(amount) FROM coupon_refund WHERE order_id = ? GROUP BY user_coupon_id, sku_id`, orderID)
	if err != nil {
		return nil, fmt.Errorf("sum coupon refunds of order %d: %w", orderID, err)
	}
	defer rows.Close()
	out := make(map[ShareKey]int64)
	for rows.Next() {
		var (
			k   ShareKey
			sum int64
		)
		if err := rows.Scan(&k.UserCouponID, &k.SKUID, &sum); err != nil {
			return nil, fmt.Errorf("scan coupon refund sum of order %d: %w", orderID, err)
		}
		out[k] = sum
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sum coupon refunds of order %d: %w", orderID, err)
	}
	return out, nil
}

// InsertRefundShare 记下一笔退款里一张券在一行上退回的补贴。
func (t *Tx) InsertRefundShare(ctx context.Context, orderID int64, r RefundShare, at time.Time) error {
	_, err := t.tx.ExecContext(ctx,
		`INSERT INTO coupon_refund (refund_id, user_coupon_id, sku_id, order_id, amount, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
		r.RefundID, r.UserCouponID, r.SKUID, orderID, r.Amount, at)
	if err != nil {
		return fmt.Errorf("insert coupon refund %d of coupon %d on sku %d: %w", r.RefundID, r.UserCouponID, r.SKUID, err)
	}
	return nil
}

// ---------- 过期（设计文档 8b（三），ADR-0069） ----------

// ExpiryCandidate 是一张“还标着 AVAILABLE、已经过了有效期”的券。
type ExpiryCandidate struct {
	ID         int64
	UserID     int64
	ValidUntil time.Time
}

// ErrExpirerRunning 表示已经有一个实例拿着过期任务的互斥锁。
var ErrExpirerRunning = errors.New("store: another expirer is running")

// LockExpirer 取后台任务（过期、到期提醒）的互斥锁，拿不到时立即返回 ErrExpirerRunning，不等待。用完调用 release。
//
// 用的是 MySQL 的 GET_LOCK（和订单的归档任务同一个做法）：锁属于会话，这里占住一条连接直到 release；
// 进程崩溃时连接断开，锁自动释放。锁名带库名，同一个实例上的几套环境互不影响。
// 这把锁只是省得两个实例做同样的事，过期的正确性不靠它：每一批都在行锁下面重新核对条件。
func (s *Store) LockExpirer(ctx context.Context) (release func(), err error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("expirer lock: %w", err)
	}
	var got sql.Null[int64]
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(CONCAT('coupon-expirer:', DATABASE()), 0)").Scan(&got); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("expirer lock: %w", err)
	}
	if got.V != 1 {
		_ = conn.Close()
		return nil, ErrExpirerRunning
	}
	return func() {
		// ctx 可能已经取消（进程在退出）；用独立的短时限释放。失败也无妨，连接关闭时锁随之释放。
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(rctx, "DO RELEASE_LOCK(CONCAT('coupon-expirer:', DATABASE()))")
		_ = conn.Close()
	}, nil
}

// ListExpiryCandidates 不加锁地找出在 now 已经过了有效期、还标着 AVAILABLE 的券，按到期时间从早到晚，最多 limit 张。
//
// 读到的只是候选：到真正去改的时候它可能已经被别的实例处理了。改之前要在行锁下面重新核对（Tx.ExpirableForUpdate）。
// 固定走 (status, valid_until) 的索引：条件正好是它的前缀范围，读的行数就是候选的张数。
func (s *Store) ListExpiryCandidates(ctx context.Context, now time.Time, limit int) ([]ExpiryCandidate, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT user_coupon_id, user_id, valid_until FROM user_coupon FORCE INDEX (idx_user_coupon_expiry)
		 WHERE status = ? AND valid_until <= ?
		 ORDER BY valid_until, user_coupon_id LIMIT ?`, CouponAvailable, now, limit)
	if err != nil {
		return nil, fmt.Errorf("list expiry candidates: %w", err)
	}
	defer rows.Close()
	var out []ExpiryCandidate
	for rows.Next() {
		var c ExpiryCandidate
		if err := rows.Scan(&c.ID, &c.UserID, &c.ValidUntil); err != nil {
			return nil, fmt.Errorf("scan expiry candidate: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list expiry candidates: %w", err)
	}
	return out, nil
}

// ExpirableForUpdate 对 ids 里的券加排他锁，返回其中在 now 仍然“标着 AVAILABLE、已过有效期”的，按券号从小到大。
//
// 走主键、按券号从小到大加锁：和 Lock 锁几张券的次序一样（ADR-0067），过期任务和下单之间不会各拿一张等另一张。
// ids 里不再符合条件的券也会被锁到事务结束（可重复读下扫到的行都留着锁），事务很短，无妨。
func (t *Tx) ExpirableForUpdate(ctx context.Context, ids []int64, now time.Time) ([]ExpiryCandidate, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	args := make([]any, 0, len(ids)+2)
	for _, id := range ids {
		args = append(args, id)
	}
	args = append(args, CouponAvailable, now)
	// 拼进语句的只有问号，个数是券的张数；值都走参数。
	//nolint:gosec // 拼进去的只有问号
	query := `
		SELECT user_coupon_id, user_id, valid_until FROM user_coupon
		 WHERE user_coupon_id IN (` + placeholders(len(ids)) + `) AND status = ? AND valid_until <= ?
		 ORDER BY user_coupon_id FOR UPDATE`
	rows, err := t.tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("select expirable coupons for update: %w", err)
	}
	defer rows.Close()
	var out []ExpiryCandidate
	for rows.Next() {
		var c ExpiryCandidate
		if err := rows.Scan(&c.ID, &c.UserID, &c.ValidUntil); err != nil {
			return nil, fmt.Errorf("scan expirable coupon: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("select expirable coupons for update: %w", err)
	}
	return out, nil
}

// ExpireCoupons 把 coupons 从 AVAILABLE 改成 EXPIRED，并给每张追加一条“过期”的流水。
// 顺手清掉 remind_at：过期的券不用再提醒，免得提醒的扫描再碰它一次。
// 调用方已经用 ExpirableForUpdate 锁住了它们；改到的行数和张数不一样时返回错误，事务应当回滚。
func (t *Tx) ExpireCoupons(ctx context.Context, coupons []ExpiryCandidate, at time.Time) error {
	if len(coupons) == 0 {
		return nil
	}
	args := make([]any, 0, len(coupons)+2)
	args = append(args, CouponExpired)
	for _, c := range coupons {
		args = append(args, c.ID)
	}
	args = append(args, CouponAvailable)
	// 拼进语句的只有问号（下面的流水也是），值都走参数。
	//nolint:gosec // 拼进去的只有问号
	update := `
		UPDATE user_coupon SET status = ?, remind_at = NULL, version = version + 1
		 WHERE user_coupon_id IN (` + placeholders(len(coupons)) + `) AND status = ?`
	res, err := t.tx.ExecContext(ctx, update, args...)
	if err != nil {
		return fmt.Errorf("expire coupons: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("expire coupons: rows affected: %w", err)
	}
	if n != int64(len(coupons)) {
		return fmt.Errorf("expire coupons: %d rows changed, want %d", n, len(coupons))
	}

	flow := make([]any, 0, len(coupons)*4)
	for _, c := range coupons {
		flow = append(flow, c.ID, c.UserID, FlowExpire, at)
	}
	//nolint:gosec // 拼进去的只有问号
	insert := `INSERT INTO coupon_flow (user_coupon_id, user_id, action, created_at) VALUES ` +
		strings.TrimSuffix(strings.Repeat("(?, ?, ?, ?),", len(coupons)), ",")
	if _, err := t.tx.ExecContext(ctx, insert, flow...); err != nil {
		return fmt.Errorf("insert expire flows: %w", err)
	}
	return nil
}

// placeholders 返回 n 个用逗号隔开的问号。
func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

// ---------- 到期提醒（设计文档 8b（三）第 4 节，ADR-0069） ----------

// DueReminder 是一张到了提醒时间的券。
type DueReminder struct {
	ID         int64
	Status     CouponStatus
	ValidUntil time.Time
}

// ListRemindUsers 不加锁地找出在 now 有券该提醒的用户，按最早的提醒时间从早到晚，去掉重复。
// 最多看 limit 行；seen 是看到的行数（不足 limit 说明没有更多了）。只读 (remind_at, user_id) 的索引。
func (s *Store) ListRemindUsers(ctx context.Context, now time.Time, limit int) (users []int64, seen int, err error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT user_id FROM user_coupon FORCE INDEX (idx_user_coupon_remind)
		 WHERE remind_at <= ? ORDER BY remind_at LIMIT ?`, now, limit)
	if err != nil {
		return nil, 0, fmt.Errorf("list users to remind: %w", err)
	}
	defer rows.Close()
	dup := make(map[int64]struct{})
	for rows.Next() {
		var u int64
		if err := rows.Scan(&u); err != nil {
			return nil, 0, fmt.Errorf("scan user to remind: %w", err)
		}
		seen++
		if _, ok := dup[u]; !ok {
			dup[u] = struct{}{}
			users = append(users, u)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("list users to remind: %w", err)
	}
	return users, seen, nil
}

// ListDueReminders 不加锁地读一个用户在 now 到了提醒时间的券的券号，从小到大。
// 读到的只是候选，处理之前要在行锁下面重新核对（Tx.DueRemindersForUpdate）。
func (s *Store) ListDueReminders(ctx context.Context, userID int64, now time.Time) ([]int64, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT user_coupon_id FROM user_coupon
		 WHERE user_id = ? AND remind_at <= ? ORDER BY user_coupon_id`, userID, now)
	if err != nil {
		return nil, fmt.Errorf("list due reminders of user %d: %w", userID, err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan due reminder of user %d: %w", userID, err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list due reminders of user %d: %w", userID, err)
	}
	return out, nil
}

// DueRemindersForUpdate 对 ids 里的券加排他锁，返回其中在 now 仍然到了提醒时间、还没处理的，按券号从小到大。
// 和 ExpirableForUpdate 一样走主键、按券号加锁。
func (t *Tx) DueRemindersForUpdate(ctx context.Context, userID int64, ids []int64, now time.Time) ([]DueReminder, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	args := make([]any, 0, len(ids)+2)
	for _, id := range ids {
		args = append(args, id)
	}
	args = append(args, userID, now)
	//nolint:gosec // 拼进去的只有问号
	query := `
		SELECT user_coupon_id, status, valid_until FROM user_coupon
		 WHERE user_coupon_id IN (` + placeholders(len(ids)) + `) AND user_id = ? AND remind_at <= ?
		 ORDER BY user_coupon_id FOR UPDATE`
	rows, err := t.tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("select due reminders of user %d for update: %w", userID, err)
	}
	defer rows.Close()
	var out []DueReminder
	for rows.Next() {
		var d DueReminder
		if err := rows.Scan(&d.ID, &d.Status, &d.ValidUntil); err != nil {
			return nil, fmt.Errorf("scan due reminder of user %d: %w", userID, err)
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("select due reminders of user %d for update: %w", userID, err)
	}
	return out, nil
}

// ClearReminders 把这些券标成“提醒这件事处理过了”（remind_at 置 NULL）。调用方已经用 DueRemindersForUpdate 锁住了它们；
// 改到的行数和张数不一样时返回错误，事务应当回滚。不动 version：券的状态没有变。
func (t *Tx) ClearReminders(ctx context.Context, due []DueReminder) error {
	if len(due) == 0 {
		return nil
	}
	args := make([]any, len(due))
	for i, d := range due {
		args[i] = d.ID
	}
	//nolint:gosec // 拼进去的只有问号
	update := `UPDATE user_coupon SET remind_at = NULL WHERE user_coupon_id IN (` + placeholders(len(due)) + `) AND remind_at IS NOT NULL`
	res, err := t.tx.ExecContext(ctx, update, args...)
	if err != nil {
		return fmt.Errorf("clear reminders: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("clear reminders: rows affected: %w", err)
	}
	if n != int64(len(due)) {
		return fmt.Errorf("clear reminders: %d rows changed, want %d", n, len(due))
	}
	return nil
}

// AddOutbox 在这个事务里写一条待发布的消息（pkg/outbox）。
func (t *Tx) AddOutbox(ctx context.Context, msg outbox.Message) error {
	return outbox.Add(ctx, t.tx, msg)
}
