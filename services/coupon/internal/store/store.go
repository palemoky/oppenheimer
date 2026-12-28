// Package store 是 coupon 服务的 SQL 访问层。
//
// 库分两种（设计文档 8b（四），ADR-0070）：全局库放模板、批次和各 slot 的配额账；分片库按用户分片，
// 每个 slot 一组表（用户的券、领取计数、本 slot 的配额、锁定记录、退款分摊、流水）。
// 券号、订单号都带用户的基因，所以按用户、按券号、按订单号算出的是同一个 slot。
// 事务绑定在一个 slot 上（InSlotTx）：一个事务只用一个分片库的一条连接，写不出跨库的事务。
//
// 每个方法对应一条或一组语句，只负责把结果翻译成 Go 值，不做业务判断；
// 状态机、加锁顺序和错误码都由 service 层决定。
package store

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/outbox"
	"github.com/palemoky/oppenheimer/pkg/sharding"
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
	ID         int64
	TemplateID int64
	Total      int64
	// Allocated 是已经分给各 slot 的总数。缓存里的不可信，只有 GrantQuota 在行锁下面读的才是准的。
	Allocated    int64
	PerUserLimit int32
	ClaimFrom    time.Time
	ClaimUntil   time.Time
	// Gated 为真时这个批次走领券第二版（闸门放行、按批落库，设计文档 8b（五），ADR-0072）。建好之后不变。
	Gated bool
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

// tables 是一个 slot 的一组表名。
type tables struct {
	userCoupon string
	userClaim  string
	quota      string
	lock       string
	lockItem   string
	refund     string
	flow       string
}

// Store 持有全局库和各分片库的连接池，提供事务入口和事务外的查询。
type Store struct {
	global *sql.DB
	shards []*sql.DB
	router *sharding.Router
	tables []tables // 下标是 slot
}

// New 返回 Store。global 是全局库；shards[i] 是 i 号分片库，个数决定布局（sharding.CouponLayout）。
// 调用方在开始读写之前要用 shardmeta.Ensure 核对各分片库的身份。
func New(global *sql.DB, shards []*sql.DB) (*Store, error) {
	router, err := sharding.New(sharding.CouponLayout(len(shards)))
	if err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	s := &Store{global: global, shards: shards, router: router, tables: make([]tables, router.Slots())}
	for slot := range s.tables {
		s.tables[slot] = tables{
			userCoupon: sharding.Table("user_coupon", slot),
			userClaim:  sharding.Table("user_batch_claim", slot),
			quota:      sharding.Table("batch_quota", slot),
			lock:       sharding.Table("coupon_lock", slot),
			lockItem:   sharding.Table("coupon_lock_item", slot),
			refund:     sharding.Table("coupon_refund", slot),
			flow:       sharding.Table("coupon_flow", slot),
		}
	}
	return s, nil
}

// Router 返回分片布局。
func (s *Store) Router() *sharding.Router { return s.router }

// Slots 返回 slot 总数。
func (s *Store) Slots() int { return s.router.Slots() }

// DBs 返回分片库的个数。
func (s *Store) DBs() int { return len(s.shards) }

// SlotOfUser 返回一个用户的数据所在的 slot。
func (s *Store) SlotOfUser(userID int64) int { return s.router.ForUser(userID) }

// SlotOfOrder 返回一笔订单对券的占用所在的 slot：订单号带用户的基因，和这个用户的券在同一个 slot。
func (s *Store) SlotOfOrder(orderID int64) int { return s.router.ForOrder(orderID) }

// DBOf 返回 slot 所在的分片库的序号。
func (s *Store) DBOf(slot int) int { return s.router.DB(slot) }

// shard 返回 slot 所在的库和它的表名。
func (s *Store) shard(slot int) (*sql.DB, *tables) {
	return s.shards[s.router.DB(slot)], &s.tables[slot]
}

func (s *Store) byUser(userID int64) (*sql.DB, *tables) { return s.shard(s.router.ForUser(userID)) }

func (s *Store) byOrder(orderID int64) (*sql.DB, *tables) { return s.shard(s.router.ForOrder(orderID)) }

// InSlotTx 在 slot 所在的库的一个事务里执行 fn。事务只能读写这个 slot 的表。
func (s *Store) InSlotTx(ctx context.Context, slot int, fn func(*Tx) error) error {
	db, tb := s.shard(slot)
	return mysqlx.InTx(ctx, db, func(tx *sql.Tx) error {
		return fn(&Tx{tx: tx, slot: slot, tb: tb, router: s.router})
	})
}

// querier 是 *sql.DB 和 *sql.Tx 都有的查询方法，让同一段读取代码在事务内外都能用。
type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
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
	res, err := s.global.ExecContext(ctx, `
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
	err = s.global.QueryRowContext(ctx, `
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
	res, err := s.global.ExecContext(ctx, `
		INSERT INTO coupon_batch (template_id, total, per_user_limit, claim_from, claim_until, claim_mode) VALUES (?, ?, ?, ?, ?, ?)`,
		b.TemplateID, b.Total, b.PerUserLimit, b.ClaimFrom, b.ClaimUntil, b.Gated)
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
	err = s.global.QueryRowContext(ctx, `
		SELECT batch_id, template_id, total, allocated, per_user_limit, claim_from, claim_until, claim_mode
		  FROM coupon_batch WHERE batch_id = ?`, id,
	).Scan(&b.ID, &b.TemplateID, &b.Total, &b.Allocated, &b.PerUserLimit, &b.ClaimFrom, &b.ClaimUntil, &b.Gated)
	if errors.Is(err, sql.ErrNoRows) {
		return Batch{}, false, nil
	}
	if err != nil {
		return Batch{}, false, fmt.Errorf("select coupon batch %d: %w", id, err)
	}
	return b, true, nil
}

// CountBatchCoupons 数一个批次在所有 slot 里的券的张数。给测试核对用，是明确豁免的全分片扫描。
func (s *Store) CountBatchCoupons(ctx context.Context, batchID int64) (int64, error) {
	var total int64
	for slot := range s.tables {
		n, err := s.CountSlotCoupons(ctx, slot, batchID)
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}

// CountSlotCoupons 数一个批次在一个 slot 里的券的张数。
func (s *Store) CountSlotCoupons(ctx context.Context, slot int, batchID int64) (int64, error) {
	db, tb := s.shard(slot)
	var n int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+tb.userCoupon+` WHERE batch_id = ?`, batchID).Scan(&n); err != nil {
		return 0, fmt.Errorf("count coupons of batch %d in slot %d: %w", batchID, slot, err)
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
	db, tb := s.byUser(userID)
	return userCouponByClaimKey(ctx, db, tb, userID, key)
}

func userCouponByClaimKey(ctx context.Context, q querier, tb *tables, userID int64, key string) (UserCoupon, bool, error) {
	c, err := scanUserCoupon(q.QueryRowContext(ctx,
		`SELECT `+userCouponColumns+` FROM `+tb.userCoupon+` WHERE user_id = ? AND claim_key = ?`, userID, key))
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
	db, tb := s.byUser(userID)
	c, err := scanUserCoupon(db.QueryRowContext(ctx,
		`SELECT `+userCouponColumns+` FROM `+tb.userCoupon+` WHERE user_coupon_id = ? AND user_id = ?`, userCouponID, userID))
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
	db, tb := s.byUser(userID)
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	query := `SELECT ` + userCouponColumns + ` FROM ` + tb.userCoupon + ` WHERE user_id = ?`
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
	rows, err := db.QueryContext(ctx, query, args...)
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
	db, tb := s.byUser(userID)
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	rows, err := db.QueryContext(ctx, `SELECT `+userCouponColumns+`
		  FROM `+tb.userCoupon+`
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
	db, tb := s.byOrder(orderID)
	return lockItemsOf(ctx, db, tb, orderID)
}

// rowsQuerier 是 *sql.DB 和 *sql.Tx 都有的多行查询方法。
type rowsQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func lockItemsOf(ctx context.Context, q rowsQuerier, tb *tables, orderID int64) ([]LockItem, error) {
	rows, err := q.QueryContext(ctx,
		`SELECT user_coupon_id, discount, line_discounts FROM `+tb.lockItem+` WHERE order_id = ? ORDER BY seq`, orderID)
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
	db, tb := s.byOrder(orderID)
	return lockOf(ctx, db, tb, orderID, "")
}

func lockOf(ctx context.Context, q querier, tb *tables, orderID int64, lockClause string) (Lock, bool, error) {
	var (
		l     Lock
		lines sql.Null[string]
	)
	// lockClause 只来自本包里的固定字面量，不含外部输入。
	err := q.QueryRowContext(ctx, `
		SELECT order_id, user_id, user_coupon_id, status, discount, currency, line_discounts, request_hash
		  FROM `+tb.lock+` WHERE order_id = ? `+lockClause, orderID, //nolint:gosec // 见上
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

// Tx 是事务内的操作集合，绑定在一个 slot 上：它的方法只读写这个 slot 的表。
// 传进来的用户、订单不属于这个 slot 时，写入的方法返回错误（写进去之后按用户、按订单号会找到两个不同的地方），
// 读的方法自然读不到。这是“不允许跨分片事务”在代码里的体现。
type Tx struct {
	tx     *sql.Tx
	slot   int
	tb     *tables
	router *sharding.Router
}

// Slot 返回事务所在的 slot。
func (t *Tx) Slot() int { return t.slot }

func (t *Tx) checkUser(userID int64) error {
	if got := t.router.ForUser(userID); got != t.slot {
		return fmt.Errorf("store: user %d belongs to slot %d, transaction is on slot %d", userID, got, t.slot)
	}
	return nil
}

// checkID 核对一个带基因的号（券号、订单号）属于这个 slot。
func (t *Tx) checkID(what string, id int64) error {
	if got := t.router.ForOrder(id); got != t.slot {
		return fmt.Errorf("store: %s %d belongs to slot %d, transaction is on slot %d", what, id, got, t.slot)
	}
	return nil
}

// LockUserClaim 保证这个用户在这个批次里有一行计数，并对它加排他锁。
//
// 同一个用户对同一个批次的并发领取在这里排队：后面的要等前面的事务结束，才能读到它领没领到。
// 用 ON DUPLICATE KEY UPDATE 而不是 INSERT IGNORE：后者撞上唯一键时只加共享锁，
// 两个并发事务都拿着共享锁再去更新这一行就会死锁。
func (t *Tx) LockUserClaim(ctx context.Context, userID, batchID int64) error {
	if err := t.checkUser(userID); err != nil {
		return err
	}
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	_, err := t.tx.ExecContext(ctx, `
		INSERT INTO `+t.tb.userClaim+` (user_id, batch_id, claimed) VALUES (?, ?, 0)
		ON DUPLICATE KEY UPDATE claimed = claimed`, userID, batchID)
	if err != nil {
		return fmt.Errorf("lock claim count of user %d in batch %d: %w", userID, batchID, err)
	}
	return nil
}

// UserCouponByClaimKey 在事务里按幂等键读一张券。
func (t *Tx) UserCouponByClaimKey(ctx context.Context, userID int64, key string) (UserCoupon, bool, error) {
	return userCouponByClaimKey(ctx, t.tx, t.tb, userID, key)
}

// IncUserClaim 把这个用户在这个批次里的已领数加一，前提是还没到 limit。到了上限时 ok 为 false。
// 调用前要先 LockUserClaim（保证行存在）。
func (t *Tx) IncUserClaim(ctx context.Context, userID, batchID int64, limit int32) (ok bool, err error) {
	return t.updateOne(ctx, fmt.Sprintf("increase claim count of user %d in batch %d", userID, batchID), `
		UPDATE `+t.tb.userClaim+` SET claimed = claimed + 1 WHERE user_id = ? AND batch_id = ? AND claimed < ?`,
		userID, batchID, limit)
}

// IncSlotClaimed 把这个 slot 在这个批次里的已领数加一，前提是没超过分到的配额。
// 配额用完了，或者这个 slot 还没分到过配额（没有这一行）时 ok 为 false。
//
// 防超发靠这一条的条件和另外三条关系连起来（设计文档 8b（四）的 4.3）：两个事务不可能都看到同一个“还剩一张”，
// 后到的那个在行锁上等，等到之后条件已经不成立，影响 0 行。
func (t *Tx) IncSlotClaimed(ctx context.Context, batchID int64) (ok bool, err error) {
	return t.updateOne(ctx, fmt.Sprintf("increase claimed of batch %d in slot %d", batchID, t.slot),
		`UPDATE `+t.tb.quota+` SET claimed = claimed + 1 WHERE batch_id = ? AND claimed < quota`, batchID)
}

// SlotQuotaForUpdate 锁住这个 slot 在这个批次里的配额行，读出配额和已领数。还没分到过（没有这一行）时 found 为 false。
//
// 只给按批落库用（LandClaims 的调用方，设计文档 8b（五）第 3 节）：它在事务开头就拿这把锁，拿到提交，
// 同一个 slot 上别的落库事务（再平衡时短暂重叠的另一个消费者）在这里排队。领券第一版不能这样做：那边每张券一个事务，
// 先拿这把锁等于让同一个 slot 的事务从头排到尾（它把这一行放在最后，见 Claim 的说明）。
// 两条路不会在同一行上碰见：一个批次只有一种领法。
func (t *Tx) SlotQuotaForUpdate(ctx context.Context, batchID int64) (q SlotQuota, found bool, err error) {
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	err = t.tx.QueryRowContext(ctx, `SELECT quota, claimed FROM `+t.tb.quota+` WHERE batch_id = ? FOR UPDATE`, batchID).
		Scan(&q.Quota, &q.Claimed)
	if errors.Is(err, sql.ErrNoRows) {
		return SlotQuota{}, false, nil
	}
	if err != nil {
		return SlotQuota{}, false, fmt.Errorf("lock quota of batch %d in slot %d: %w", batchID, t.slot, err)
	}
	return q, true, nil
}

// RaiseSlotQuota 在事务里把这个 slot 在这个批次里的配额提到 quota（全局库里记的累计值），已经不小于它时不变。
// 和 Store.RaiseQuota 是同一条语句，只是在落库的事务里做：配额和用掉它的那些券一起提交。
func (t *Tx) RaiseSlotQuota(ctx context.Context, batchID, quota int64) error {
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	if _, err := t.tx.ExecContext(ctx, `
		INSERT INTO `+t.tb.quota+` (batch_id, quota) VALUES (?, ?)
		ON DUPLICATE KEY UPDATE quota = GREATEST(quota, ?)`, batchID, quota, quota); err != nil {
		return fmt.Errorf("raise quota of batch %d in slot %d: %w", batchID, t.slot, err)
	}
	return nil
}

// AddSlotClaimed 把这个 slot 在这个批次里的已领数加 n，前提是加完不超过配额。超过时 ok 为 false，什么都不改。
// n 不是正数时返回错误。
func (t *Tx) AddSlotClaimed(ctx context.Context, batchID, n int64) (ok bool, err error) {
	if n <= 0 {
		return false, fmt.Errorf("add claimed of batch %d in slot %d: n is %d", batchID, t.slot, n)
	}
	return t.updateOne(ctx, fmt.Sprintf("add %d to claimed of batch %d in slot %d", n, batchID, t.slot),
		`UPDATE `+t.tb.quota+` SET claimed = claimed + ? WHERE batch_id = ? AND claimed + ? <= quota`, n, batchID, n)
}

// InsertUserCoupon 插入一张券。撞上领取的幂等键（同一用户、同一个键已经领过）时 inserted 为 false。
// 券号的基因和用户对不上时返回错误：这样的券写进去之后，按用户和按券号会找到两个不同的 slot。
func (t *Tx) InsertUserCoupon(ctx context.Context, c UserCoupon) (inserted bool, err error) {
	if err := t.checkUser(c.UserID); err != nil {
		return false, err
	}
	if err := t.checkID("coupon", c.ID); err != nil {
		return false, err
	}
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	_, err = t.tx.ExecContext(ctx, `
		INSERT INTO `+t.tb.userCoupon+` (user_coupon_id, user_id, batch_id, template_id, status, valid_from, valid_until, claim_key, created_at, remind_at)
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

// ---------- 按批落库用的多行语句（设计文档 8b（五）第 4 节） ----------
//
// 领券第二版第一次上集群时，落库的事务里语句是一条一条发的（每张券四五条），提交只有每秒 7 次，
// 一个 slot 每秒却只落 86 到 100 张：时间都在往返上。下面几个方法让一批的语句条数不随张数涨。

// landChunk 是一条多行语句最多带几行。一批默认最多 200 条消息，平时就是一条语句；
// 上限只是为了让占位符的个数（MySQL 一条语句最多 65535 个）和语句的长度有界。
const landChunk = 500

// UserBatch 指一个用户在一个批次里的计数行。
type UserBatch struct {
	UserID, BatchID int64
}

// ClaimKeyRef 指一个用户的一个领取幂等键。
type ClaimKeyRef struct {
	UserID int64
	Key    string
}

// LockUserClaims 保证 pairs 里每一对都有计数行，对它们加排他锁，返回各自的已领数。pairs 可以有重复。
//
// 和 LockUserClaim 是同一条语句的多行写法（为什么是 ON DUPLICATE KEY UPDATE 见那里），之后一条查询把数读出来。
// 按主键从小到大加锁：次序固定，两个落库事务之间不会各拿一行等另一行。
func (t *Tx) LockUserClaims(ctx context.Context, pairs []UserBatch) (map[UserBatch]int32, error) {
	pairs = slices.Clone(pairs)
	slices.SortFunc(pairs, func(a, b UserBatch) int {
		return cmp.Or(cmp.Compare(a.UserID, b.UserID), cmp.Compare(a.BatchID, b.BatchID))
	})
	pairs = slices.Compact(pairs)
	out := make(map[UserBatch]int32, len(pairs))
	for chunk := range slices.Chunk(pairs, landChunk) {
		args := make([]any, 0, 2*len(chunk))
		for _, p := range chunk {
			if err := t.checkUser(p.UserID); err != nil {
				return nil, err
			}
			args = append(args, p.UserID, p.BatchID)
		}
		//nolint:gosec // 表名只来自 sharding.Table，拼进去的只有问号
		if _, err := t.tx.ExecContext(ctx, `
			INSERT INTO `+t.tb.userClaim+` (user_id, batch_id, claimed) VALUES `+rowPlaceholders(len(chunk), "(?, ?, 0)")+`
			ON DUPLICATE KEY UPDATE claimed = claimed`, args...); err != nil {
			return nil, fmt.Errorf("lock %d claim counts in slot %d: %w", len(chunk), t.slot, err)
		}
		//nolint:gosec // 同上
		err := queryEach(ctx, t.tx, func(rows *sql.Rows) error {
			var (
				p UserBatch
				n int32
			)
			if err := rows.Scan(&p.UserID, &p.BatchID, &n); err != nil {
				return err
			}
			out[p] = n
			return nil
		}, `
			SELECT user_id, batch_id, claimed FROM `+t.tb.userClaim+`
			 WHERE (user_id, batch_id) IN (`+rowPlaceholders(len(chunk), "(?, ?)")+`)`, args...)
		if err != nil {
			return nil, fmt.Errorf("read %d claim counts in slot %d: %w", len(chunk), t.slot, err)
		}
	}
	if len(out) != len(pairs) {
		return nil, fmt.Errorf("locked %d claim counts in slot %d, read back %d", len(pairs), t.slot, len(out))
	}
	return out, nil
}

// CouponsByClaimKeys 返回 keys 里已经有券的那些幂等键各自的券号。keys 可以有重复。
// 走唯一键 (user_id, claim_key)，比较是逐字节的（列的排序规则是二进制的）。
func (t *Tx) CouponsByClaimKeys(ctx context.Context, keys []ClaimKeyRef) (map[ClaimKeyRef]int64, error) {
	out := map[ClaimKeyRef]int64{}
	for chunk := range slices.Chunk(keys, landChunk) {
		args := make([]any, 0, 2*len(chunk))
		for _, k := range chunk {
			args = append(args, k.UserID, k.Key)
		}
		//nolint:gosec // 表名只来自 sharding.Table，拼进去的只有问号
		err := queryEach(ctx, t.tx, func(rows *sql.Rows) error {
			var (
				k  ClaimKeyRef
				id int64
			)
			if err := rows.Scan(&k.UserID, &k.Key, &id); err != nil {
				return err
			}
			out[k] = id
			return nil
		}, `
			SELECT user_id, claim_key, user_coupon_id FROM `+t.tb.userCoupon+`
			 WHERE (user_id, claim_key) IN (`+rowPlaceholders(len(chunk), "(?, ?)")+`)`, args...)
		if err != nil {
			return nil, fmt.Errorf("select coupons by %d claim keys in slot %d: %w", len(chunk), t.slot, err)
		}
	}
	return out, nil
}

// AddUserClaims 把 userIDs 里每个用户在这个批次里的已领数加 n，前提是加完不超过 limit。
// 改到的行数和人数不一样（有人会超过上限，或者计数行不在）时返回错误，事务应当回滚。
//
// 调用方已经用 LockUserClaims 锁住这些行、读过数、自己算过谁能加：条件平时一定成立。
// 仍然带着它，和别处一样不让“先读后写”成为唯一的保证。userIDs 不能有重复。
func (t *Tx) AddUserClaims(ctx context.Context, batchID int64, userIDs []int64, n, limit int32) error {
	if n <= 0 {
		return fmt.Errorf("add claim counts in batch %d: n is %d", batchID, n)
	}
	for chunk := range slices.Chunk(userIDs, landChunk) {
		args := make([]any, 0, len(chunk)+4)
		args = append(args, n, batchID)
		for _, id := range chunk {
			args = append(args, id)
		}
		args = append(args, n, limit)
		//nolint:gosec // 表名只来自 sharding.Table，拼进去的只有问号
		res, err := t.tx.ExecContext(ctx, `
			UPDATE `+t.tb.userClaim+` SET claimed = claimed + ?
			 WHERE batch_id = ? AND user_id IN (`+placeholders(len(chunk))+`) AND claimed + ? <= ?`, args...)
		if err != nil {
			return fmt.Errorf("add claim counts of %d users in batch %d: %w", len(chunk), batchID, err)
		}
		got, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("add claim counts in batch %d: rows affected: %w", batchID, err)
		}
		if got != int64(len(chunk)) {
			return fmt.Errorf("add claim counts in batch %d: %d rows changed, want %d", batchID, got, len(chunk))
		}
	}
	return nil
}

// InsertUserCoupons 一条语句插入一串券，并给每张追加一条“领取”的流水。
// 撞上唯一键（券号，或者同一用户的幂等键）时 inserted 为 false，一张都没有写进去（一条语句要么全写要么全不写；
// 分成几条时前面几条留在事务里，调用方应当让事务回滚）。
func (t *Tx) InsertUserCoupons(ctx context.Context, coupons []UserCoupon) (inserted bool, err error) {
	for chunk := range slices.Chunk(coupons, landChunk) {
		args := make([]any, 0, 10*len(chunk))
		flows := make([]any, 0, 4*len(chunk))
		for _, c := range chunk {
			if err := t.checkUser(c.UserID); err != nil {
				return false, err
			}
			if err := t.checkID("coupon", c.ID); err != nil {
				return false, err
			}
			args = append(args, c.ID, c.UserID, c.BatchID, c.TemplateID, c.Status, c.ValidFrom, c.ValidUntil, c.ClaimKey, c.ClaimedAt,
				sql.Null[time.Time]{V: c.RemindAt, Valid: !c.RemindAt.IsZero()})
			flows = append(flows, c.ID, c.UserID, FlowClaim, c.ClaimedAt)
		}
		//nolint:gosec // 表名只来自 sharding.Table，拼进去的只有问号
		_, err := t.tx.ExecContext(ctx, `
			INSERT INTO `+t.tb.userCoupon+` (user_coupon_id, user_id, batch_id, template_id, status, valid_from, valid_until, claim_key, created_at, remind_at)
			VALUES `+rowPlaceholders(len(chunk), "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"), args...)
		if mysqlx.IsDuplicateKey(err) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("insert %d coupons in slot %d: %w", len(chunk), t.slot, err)
		}
		//nolint:gosec // 同上
		if _, err := t.tx.ExecContext(ctx, `
			INSERT INTO `+t.tb.flow+` (user_coupon_id, user_id, action, order_id, created_at)
			VALUES `+rowPlaceholders(len(chunk), "(?, ?, ?, 0, ?)"), flows...); err != nil {
			return false, fmt.Errorf("insert claim flows of %d coupons in slot %d: %w", len(chunk), t.slot, err)
		}
	}
	return true, nil
}

// ExistingCoupons 在事务里返回 ids 中已经在券表里的那些券号。
func (t *Tx) ExistingCoupons(ctx context.Context, ids []int64) (map[int64]struct{}, error) {
	return existingCoupons(ctx, t.tx, t.tb, t.slot, ids)
}

// rowPlaceholders 返回 n 个用逗号隔开的 row（多行 VALUES 或者行构造的 IN 用）。
func rowPlaceholders(n int, row string) string {
	return strings.TrimSuffix(strings.Repeat(row+",", n), ",")
}

// InsertFlow 追加一条流水。
func (t *Tx) InsertFlow(ctx context.Context, userCouponID, userID int64, action FlowAction, orderID int64, at time.Time) error {
	_, err := t.tx.ExecContext(ctx,
		//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
		`INSERT INTO `+t.tb.flow+` (user_coupon_id, user_id, action, order_id, created_at) VALUES (?, ?, ?, ?, ?)`,
		userCouponID, userID, action, orderID, at)
	if err != nil {
		return fmt.Errorf("insert flow of coupon %d: %w", userCouponID, err)
	}
	return nil
}

// InsertLockOrLock 插入订单的锁定记录。订单已有记录时不修改它，对它加排他锁并把它读出来：
// inserted 为 false，prev 是已有的那一条。
//
// Lock、Redeem、Release 都先拿这一行的锁，再去动 user_coupon：加锁的次序固定，三者之间不会死锁。
// 用 ON DUPLICATE KEY UPDATE 的理由同 LockUserClaim。
func (t *Tx) InsertLockOrLock(ctx context.Context, l Lock) (prev Lock, inserted bool, err error) {
	if err := t.checkID("order", l.OrderID); err != nil {
		return Lock{}, false, err
	}
	var hash any // NULL
	if len(l.RequestHash) > 0 {
		hash = l.RequestHash
	}
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	res, err := t.tx.ExecContext(ctx, `
		INSERT INTO `+t.tb.lock+` (order_id, user_id, user_coupon_id, status, request_hash) VALUES (?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE status = status`, l.OrderID, l.UserID, l.UserCouponID, l.Status, hash)
	if err != nil {
		return Lock{}, false, fmt.Errorf("insert coupon lock of order %d: %w", l.OrderID, err)
	}
	// 受影响行数：新插入为 1；已存在且未修改为 0（mysqlx 固定了按实际修改的行数计）。
	n, err := res.RowsAffected()
	if err != nil {
		return Lock{}, false, fmt.Errorf("rows affected: %w", err)
	}
	if n == 1 {
		return Lock{}, true, nil
	}
	prev, found, err := t.LockForUpdate(ctx, l.OrderID)
	if err != nil {
		return Lock{}, false, err
	}
	if !found {
		// 刚撞上它的唯一键，并且已经拿着它的锁。
		return Lock{}, false, errors.New("coupon lock vanished after duplicate key")
	}
	return prev, false, nil
}

// LockForUpdate 以排他锁读一笔订单的锁定记录。不存在时 found 为 false。
func (t *Tx) LockForUpdate(ctx context.Context, orderID int64) (Lock, bool, error) {
	return lockOf(ctx, t.tx, t.tb, orderID, "FOR UPDATE")
}

// SetLockResult 把算出的优惠写进刚插入的锁定记录。
func (t *Tx) SetLockResult(ctx context.Context, orderID, discount int64, currency string, lines []LineDiscount) error {
	b, err := json.Marshal(lines)
	if err != nil {
		return fmt.Errorf("encode line discounts: %w", err)
	}
	ok, err := t.updateOne(ctx, fmt.Sprintf("set result of coupon lock %d", orderID), `
		UPDATE `+t.tb.lock+` SET discount = ?, currency = ?, line_discounts = ? WHERE order_id = ? AND status = ?`,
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
	return lockItemsOf(ctx, t.tx, t.tb, orderID)
}

// InsertLockItem 记下一笔订单锁的一张券。seq 是计算的先后，从 0 起。
func (t *Tx) InsertLockItem(ctx context.Context, orderID int64, seq int, it LockItem) error {
	b, err := json.Marshal(it.Lines)
	if err != nil {
		return fmt.Errorf("encode line discounts: %w", err)
	}
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	_, err = t.tx.ExecContext(ctx, `
		INSERT INTO `+t.tb.lockItem+` (order_id, user_coupon_id, seq, discount, line_discounts) VALUES (?, ?, ?, ?, ?)`,
		orderID, it.UserCouponID, seq, it.Discount, string(b))
	if err != nil {
		return fmt.Errorf("insert coupon lock item %d of order %d: %w", it.UserCouponID, orderID, err)
	}
	return nil
}

// TransitionLock 把锁定记录从 from 改到 to。记录不在 from 时 ok 为 false。
func (t *Tx) TransitionLock(ctx context.Context, orderID int64, from, to LockStatus) (ok bool, err error) {
	return t.updateOne(ctx, fmt.Sprintf("move coupon lock %d from %s to %s", orderID, from, to),
		`UPDATE `+t.tb.lock+` SET status = ? WHERE order_id = ? AND status = ?`, to, orderID, from)
}

// UserCouponForUpdate 以排他锁读一个用户的一张券。不存在，或者不属于这个用户时 found 为 false。
func (t *Tx) UserCouponForUpdate(ctx context.Context, userID, userCouponID int64) (UserCoupon, bool, error) {
	c, err := scanUserCoupon(t.tx.QueryRowContext(ctx,
		`SELECT `+userCouponColumns+` FROM `+t.tb.userCoupon+` WHERE user_coupon_id = ? AND user_id = ? FOR UPDATE`, userCouponID, userID))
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
		UPDATE `+t.tb.userCoupon+` SET status = ?, order_id = ?, version = version + 1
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
	db, tb := s.byOrder(orderID)
	rows, err := db.QueryContext(ctx,
		//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
		`SELECT refund_id, user_coupon_id, sku_id, amount FROM `+tb.refund+` WHERE order_id = ? ORDER BY refund_id, user_coupon_id, sku_id`, orderID)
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
	err := t.tx.QueryRowContext(ctx, `SELECT 1 FROM `+t.tb.refund+` WHERE refund_id = ? LIMIT 1`, refundID).Scan(&one)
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
		//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
		`SELECT user_coupon_id, sku_id, SUM(amount) FROM `+t.tb.refund+` WHERE order_id = ? GROUP BY user_coupon_id, sku_id`, orderID)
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
		//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
		`INSERT INTO `+t.tb.refund+` (refund_id, user_coupon_id, sku_id, order_id, amount, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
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
// 每个分片库各有一把：两个实例可以各做一个库。
// 这把锁只是省得两个实例做同样的事，过期的正确性不靠它：每一批都在行锁下面重新核对条件。
func (s *Store) LockExpirer(ctx context.Context, db int) (release func(), err error) {
	conn, err := s.shards[db].Conn(ctx)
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

// ListExpiryCandidates 不加锁地在一个 slot 里找出在 now 已经过了有效期、还标着 AVAILABLE 的券，按到期时间从早到晚，最多 limit 张。
//
// 读到的只是候选：到真正去改的时候它可能已经被别的实例处理了。改之前要在行锁下面重新核对（Tx.ExpirableForUpdate）。
// 固定走 (status, valid_until) 的索引：条件正好是它的前缀范围，读的行数就是候选的张数。
func (s *Store) ListExpiryCandidates(ctx context.Context, slot int, now time.Time, limit int) ([]ExpiryCandidate, error) {
	db, tb := s.shard(slot)
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	rows, err := db.QueryContext(ctx, `
		SELECT user_coupon_id, user_id, valid_until FROM `+tb.userCoupon+` FORCE INDEX (idx_user_coupon_expiry)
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
		SELECT user_coupon_id, user_id, valid_until FROM ` + t.tb.userCoupon + `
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
		UPDATE ` + t.tb.userCoupon + ` SET status = ?, remind_at = NULL, version = version + 1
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
	insert := `INSERT INTO ` + t.tb.flow + ` (user_coupon_id, user_id, action, created_at) VALUES ` +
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

// ListRemindUsers 不加锁地在一个 slot 里找出在 now 有券该提醒的用户，按最早的提醒时间从早到晚，去掉重复。
// 最多看 limit 行；seen 是看到的行数（不足 limit 说明没有更多了）。只读 (remind_at, user_id) 的索引。
func (s *Store) ListRemindUsers(ctx context.Context, slot int, now time.Time, limit int) (users []int64, seen int, err error) {
	db, tb := s.shard(slot)
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	rows, err := db.QueryContext(ctx, `
		SELECT user_id FROM `+tb.userCoupon+` FORCE INDEX (idx_user_coupon_remind)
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
	db, tb := s.byUser(userID)
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	rows, err := db.QueryContext(ctx, `
		SELECT user_coupon_id FROM `+tb.userCoupon+`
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
		SELECT user_coupon_id, status, valid_until FROM ` + t.tb.userCoupon + `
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
	update := `UPDATE ` + t.tb.userCoupon + ` SET remind_at = NULL WHERE user_coupon_id IN (` + placeholders(len(due)) + `) AND remind_at IS NOT NULL`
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

// ---------- 配额（设计文档 8b（四）第 4 节，ADR-0070） ----------

// Grant 是 GrantQuota 的结果。
type Grant struct {
	// Granted 是这一次新分给这个 slot 的张数，全局已经分完时是 0。
	Granted int64
	// Quota 是这个 slot 现在的累计配额（全局库里记的）。要把它带到分片库去（RaiseQuota）。
	Quota int64
	// Remaining 是分完这一份之后全局还没分出去的张数。
	Remaining int64
}

// GrantSize 算一份配额给多少：剩余的 1/(2 × slot 数)，不超过 limit，不少于 1，也不超过剩余；剩余是 0 时给 0。
//
// 越到后面越小：小批次（或者大批次的尾声）一张一张给，没有哪个 slot 占着配额不用。
// limit 为 1 时每张券都要一份，相当于没有配额（压测时的对照）。
func GrantSize(remaining int64, slots int, limit int64) int64 {
	if remaining <= 0 {
		return 0
	}
	n := max(remaining/int64(2*slots), 1)
	return min(n, max(limit, 1), remaining)
}

// GrantQuota 从批次里给 slot 分一份配额（最多 limit 张），在全局库的一个事务里：
// 锁住批次行，allocated 加上这一份，这个 slot 的累计配额加上这一份。批次不存在时 found 为 false。
//
// 全局已经分完时什么都不改，但仍然返回这个 slot 的累计配额：上一次分配在“全局提交之后、带到分片库之前”崩溃的话，
// 调用方照样拿着它去 RaiseQuota，把少的那一份补上。
func (s *Store) GrantQuota(ctx context.Context, batchID int64, slot int, limit int64) (g Grant, found bool, err error) {
	return s.grant(ctx, batchID, slot, func(remaining, _ int64) int64 { return GrantSize(remaining, s.router.Slots(), limit) })
}

// GrantUpTo 让 slot 在这个批次里的累计配额至少是 target：不够的从批次里分，全局剩下的不够时有多少给多少
// （这时返回的 Quota 小于 target）；已经够了什么都不分。其余同 GrantQuota。
//
// 给闸门放行的批次落库用（设计文档 8b（五）的 4.2）：闸门放进来的正好是总量那么多人，他们落在哪个 slot 是随机的，
// 按份给的话尾声时一个 slot 手里剩着没人领的配额，另一个 slot 已经被告知领到的人却要不到。所以要多少给多少。
// 带的是目标的累计值而不是“再要 n 张”：同一批重做（事务回滚、消息重新投递）时目标是同一个数，不会再分一次。
func (s *Store) GrantUpTo(ctx context.Context, batchID int64, slot int, target int64) (g Grant, found bool, err error) {
	return s.grant(ctx, batchID, slot, func(remaining, quota int64) int64 { return max(min(target-quota, remaining), 0) })
}

// grant 是 GrantQuota、GrantUpTo 共用的那个事务；size 由全局还没分出去的张数和这个 slot 已有的累计配额算出这一次分多少。
func (s *Store) grant(ctx context.Context, batchID int64, slot int, size func(remaining, quota int64) int64) (g Grant, found bool, err error) {
	if slot < 0 || slot >= s.router.Slots() {
		return Grant{}, false, fmt.Errorf("grant quota: slot %d out of range", slot)
	}
	err = mysqlx.InTx(ctx, s.global, func(tx *sql.Tx) error {
		g, found = Grant{}, false // 事务可能重来
		var total, allocated int64
		err := tx.QueryRowContext(ctx, `SELECT total, allocated FROM coupon_batch WHERE batch_id = ? FOR UPDATE`, batchID).
			Scan(&total, &allocated)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("lock coupon batch %d: %w", batchID, err)
		}
		found = true
		var quota int64
		err = tx.QueryRowContext(ctx, `SELECT quota FROM coupon_batch_slot WHERE batch_id = ? AND slot = ?`, batchID, slot).Scan(&quota)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("select quota of coupon batch %d in slot %d: %w", batchID, slot, err)
		}
		n := size(total-allocated, quota)
		if n > 0 {
			// 条件再写一遍：上面是在行锁下面读的，这里不会不成立；写上是为了哪天有人改了上面的读法时它还挡得住。
			res, err := tx.ExecContext(ctx,
				`UPDATE coupon_batch SET allocated = allocated + ? WHERE batch_id = ? AND allocated + ? <= total`, n, batchID, n)
			if err != nil {
				return fmt.Errorf("allocate %d of coupon batch %d: %w", n, batchID, err)
			}
			changed, err := res.RowsAffected()
			if err != nil {
				return fmt.Errorf("allocate of coupon batch %d: rows affected: %w", batchID, err)
			}
			if changed != 1 {
				return fmt.Errorf("allocate %d of coupon batch %d: batch changed under its row lock", n, batchID)
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO coupon_batch_slot (batch_id, slot, quota) VALUES (?, ?, ?)
				ON DUPLICATE KEY UPDATE quota = quota + ?`, batchID, slot, n, n); err != nil {
				return fmt.Errorf("grant %d of coupon batch %d to slot %d: %w", n, batchID, slot, err)
			}
		}
		g = Grant{Granted: n, Quota: quota + n, Remaining: total - allocated - n}
		return nil
	})
	if err != nil {
		return Grant{}, false, err
	}
	return g, found, nil
}

// RaiseQuota 把 slot 在这个批次里的配额提到 quota（全局库里记的累计值），已经不小于它时不变。
// 返回这个 slot 现在还能领几张（quota 减 claimed）。
//
// 带的是累计值、取大的：做几次都是同一个结果，旧的值晚到也改不小它。所以它不需要和 GrantQuota 在一个事务里，
// 两步之间崩溃只是这个 slot 暂时少一份配额，下一次 GrantQuota 之后补上。
func (s *Store) RaiseQuota(ctx context.Context, slot int, batchID, quota int64) (left int64, err error) {
	db, tb := s.shard(slot)
	//nolint:gosec // 表名只来自 sharding.Table，不含外部输入
	if _, err := db.ExecContext(ctx, `
		INSERT INTO `+tb.quota+` (batch_id, quota) VALUES (?, ?)
		ON DUPLICATE KEY UPDATE quota = GREATEST(quota, ?)`, batchID, quota, quota); err != nil {
		return 0, fmt.Errorf("raise quota of batch %d in slot %d: %w", batchID, slot, err)
	}
	q, found, err := s.GetSlotQuota(ctx, slot, batchID)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, fmt.Errorf("raise quota of batch %d in slot %d: row is missing after upsert", batchID, slot)
	}
	return q.Quota - q.Claimed, nil
}

// SlotQuota 是 batch_quota_N 的一行。
type SlotQuota struct {
	Quota   int64
	Claimed int64
}

// GetSlotQuota 读一个 slot 在一个批次里的配额和已领数（不加锁）。还没分到过时 found 为 false。
func (s *Store) GetSlotQuota(ctx context.Context, slot int, batchID int64) (q SlotQuota, found bool, err error) {
	db, tb := s.shard(slot)
	err = db.QueryRowContext(ctx, `SELECT quota, claimed FROM `+tb.quota+` WHERE batch_id = ?`, batchID).Scan(&q.Quota, &q.Claimed)
	if errors.Is(err, sql.ErrNoRows) {
		return SlotQuota{}, false, nil
	}
	if err != nil {
		return SlotQuota{}, false, fmt.Errorf("select quota of batch %d in slot %d: %w", batchID, slot, err)
	}
	return q, true, nil
}

// ClaimedOfBatch 把一个批次在所有 slot 里的已领数加起来（各 slot 的 batch_quota 行，不数券）。
// 是明确豁免的全分片读取：只在闸门装载一个批次时用一次（设计文档 8b（五）第 5 节）。各 slot 不是同一时刻读的，
// 读的过程中落库的券可能算进去也可能没算进去。
func (s *Store) ClaimedOfBatch(ctx context.Context, batchID int64) (int64, error) {
	var total int64
	for slot := range s.router.Slots() {
		q, _, err := s.GetSlotQuota(ctx, slot, batchID)
		if err != nil {
			return 0, err
		}
		total += q.Claimed
	}
	return total, nil
}

// ExistingCoupons 返回 ids 里已经在这个 slot 的券表里的那些券号。ids 都要属于这个 slot（调用方保证）。
//
// 按批落库在要配额之前用它数出“这一批里真正要新写的有几张”（设计文档 8b（五）的 4.2）：
// 重复投递的一批里大多数券已经在库里了，按消息的条数去要配额会多要，多出来的留在这个 slot 上没人领。
func (s *Store) ExistingCoupons(ctx context.Context, slot int, ids []int64) (map[int64]struct{}, error) {
	db, tb := s.shard(slot)
	return existingCoupons(ctx, db, tb, slot, ids)
}

func existingCoupons(ctx context.Context, q querier, tb *tables, slot int, ids []int64) (map[int64]struct{}, error) {
	out := make(map[int64]struct{}, len(ids))
	for chunk := range slices.Chunk(ids, landChunk) {
		args := make([]any, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}
		//nolint:gosec // 表名只来自 sharding.Table，占位符的个数来自 len(chunk)
		err := queryEach(ctx, q, func(rows *sql.Rows) error {
			var id int64
			if err := rows.Scan(&id); err != nil {
				return err
			}
			out[id] = struct{}{}
			return nil
		}, `SELECT user_coupon_id FROM `+tb.userCoupon+` WHERE user_coupon_id IN (`+placeholders(len(chunk))+`)`, args...)
		if err != nil {
			return nil, fmt.Errorf("select existing coupons in slot %d: %w", slot, err)
		}
	}
	return out, nil
}

// queryEach 执行一条查询，对每一行调用 scan。
func queryEach(ctx context.Context, q querier, scan func(*sql.Rows) error, query string, args ...any) error {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return fmt.Errorf("scan: %w", err)
		}
	}
	return rows.Err()
}

// GlobalSlotQuota 读全局库里记的一个 slot 在一个批次里的累计配额，没有分过时是 0。给测试和对账用。
func (s *Store) GlobalSlotQuota(ctx context.Context, batchID int64, slot int) (int64, error) {
	var quota int64
	err := s.global.QueryRowContext(ctx, `SELECT quota FROM coupon_batch_slot WHERE batch_id = ? AND slot = ?`, batchID, slot).Scan(&quota)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("select quota of coupon batch %d in slot %d: %w", batchID, slot, err)
	}
	return quota, nil
}
