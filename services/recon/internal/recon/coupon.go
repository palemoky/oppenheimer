package recon

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// CouponClient 是修复时调用券服务的两个动作。两个都按订单号幂等（设计文档 8a 第 5 节）。
type CouponClient interface {
	Redeem(ctx context.Context, orderID int64) error
	Release(ctx context.Context, orderID int64) error
}

// CouponRepairer 修复订单对券的差异（设计文档 8a 第 7 节）：只修复查后确认的差异，逐个订单，
// 读主库上订单此刻的状态，按它重放一次核销或释放。
//
// 它不直接写券的库，走券服务的接口：状态的前置条件、流水、指标都在那一边，对账不该绕过去。
// 能修的只有“事件没有送到”这一类：
//
//   - 订单已支付：重放核销。券还锁着就变成已核销；已经核销了是空操作。
//   - 订单已取消、已关单、下单失败：重放释放。券还锁着就退回；已经释放了是空操作；券服务里没有这笔订单的
//     记录时留下“已释放”的标记，和迟到的事件做的事一样。
//
// 其余的不修，写进 Notes 留给人看：
//
//   - 订单库里没有这笔订单。券服务说它占着券，订单库说没有这回事；可能是对账连错了库，释放掉是不可逆的。
//   - 订单还在待支付或者创建中：没有可以重放的事件。待支付而券服务里没有锁定，是订单没有锁住券就落了库，
//     重放不出来。
//   - 券服务拒绝：订单已支付而锁定已被释放（钱按减过的数付了，券又回到了用户手里），或者订单已取消而券
//     已经核销。这两种都不是重放能修的。
//   - 金额、券号对不上。
type CouponRepairer struct {
	// primaryOf 把订单库的从库映射到它的主库：修复前的重读要读主库，从库可能落后。
	primaryOf map[*DB]*DB
	client    CouponClient
}

// NewCouponRepairer 返回修复订单对券的差异用的 CouponRepairer。
func NewCouponRepairer(topo Topology, client CouponClient) *CouponRepairer {
	r := &CouponRepairer{primaryOf: map[*DB]*DB{}, client: client}
	for i, rep := range topo.OrderReplicas {
		if i < len(topo.OrderPrimaries) {
			r.primaryOf[rep] = topo.OrderPrimaries[i]
		}
	}
	return r
}

func (r *CouponRepairer) repair(ctx context.Context, c Comparison, left, right *sideSource, fs []Finding) (*RepairReport, error) {
	keys := findingKeys(fs)
	rep := &RepairReport{Orders: len(keys)}
	skip := func(k int64, format string, args ...any) {
		rep.Skipped++
		rep.Notes = append(rep.Notes, fmt.Sprintf("order %d skipped: ", k)+fmt.Sprintf(format, args...))
	}
	for _, k := range keys {
		status, found, err := r.orderStatus(ctx, c, k)
		if err != nil {
			return nil, err
		}
		// 已支付、已取消、已关单、下单失败都是终态：读到之后订单不会再变，所以读和调用之间不需要锁。
		switch {
		case !found:
			skip(k, "not in the order databases; the coupon is left as it is")
		case status == orderPaid:
			if err := r.client.Redeem(ctx, k); err != nil {
				if ctx.Err() != nil {
					return nil, fmt.Errorf("recon: redeem coupon of order %d: %w", k, err)
				}
				skip(k, "order is paid, redeem refused: %v", err)
				continue
			}
			rep.Redeemed++
		case status == orderCancelled || status == orderClosed || status == orderFailed:
			if err := r.client.Release(ctx, k); err != nil {
				if ctx.Err() != nil {
					return nil, fmt.Errorf("recon: release coupon of order %d: %w", k, err)
				}
				skip(k, "order has ended (status %d), release refused: %v", status, err)
				continue
			}
			rep.Released++
		default:
			skip(k, "order status is %d: nothing to replay", status)
		}
	}
	after, err := readAndClassify(ctx, left, right, func(s *sideSource, ctx context.Context) ([]row, error) {
		return s.readKeys(ctx, keys)
	})
	if err != nil {
		return nil, fmt.Errorf("recon: reread after repair: %w", err)
	}
	rep.RemainingFindings = after
	rep.Remaining = len(after)
	rep.Fixed = len(keys) - len(findingKeys(after))
	return rep, nil
}

// orderStatus 在左侧各表里按订单号读订单的状态（读主库，不带这一侧的过滤条件：要的正是被过滤掉的那些状态）。
// 热库在前、冷库在后，理由同 Repairer.readOrder；两边都有时取版本高的。
func (r *CouponRepairer) orderStatus(ctx context.Context, c Comparison, orderID int64) (status int64, found bool, err error) {
	best := int64(-1)
	for _, t := range c.Left.Tables {
		db := t.DB
		if p, ok := r.primaryOf[db]; ok {
			db = p
		}
		var st, version int64
		q := "SELECT status, version FROM " + t.From + " WHERE order_id = ?" //nolint:gosec // 表名来自 pairs.go，值走占位符
		switch err := db.Conn.QueryRowContext(ctx, q, orderID).Scan(&st, &version); {
		case err == sql.ErrNoRows: //nolint:errorlint // database/sql 原样返回这个值
			continue
		case err != nil:
			return 0, false, fmt.Errorf("recon: read order %d from %s: %w", orderID, t.Label, err)
		}
		if version > best {
			best, status, found = version, st, true
		}
	}
	return status, found, nil
}

// CouponCountFinding 是一处对不上的计数。
type CouponCountFinding struct {
	// Kind：batch_claimed（批次的已领数不等于券的张数）、batch_oversold（已领数超过总量）、
	// batch_missing（有券而没有这个批次）、user_claimed（一个用户在一个批次里的已领数不等于他的券的张数）、
	// user_over_limit（超过每人限领）、user_missing（有券而没有这个用户的计数行）。
	Kind    string `json:"kind"`
	BatchID int64  `json:"batch_id"`
	UserID  int64  `json:"user_id,omitzero"`
	// Recorded 是计数列里记的，Actual 是数出来的券的张数，Limit 是总量或者每人限领。
	Recorded int64 `json:"recorded"`
	Actual   int64 `json:"actual"`
	Limit    int64 `json:"limit"`
}

// CouponCounts 是券的计数核对的结果（设计文档 8a 第 7 节的第 3 项，抓的是超发）。
type CouponCounts struct {
	Database string               `json:"database"`
	Findings []CouponCountFinding `json:"findings"`
	// Truncated 表示某一类的差异多于上限，只列出了前面的。
	Truncated bool `json:"truncated,omitzero"`
}

// 每条语句找一类差异。{L} 是每类最多列出的条数加一（多出来的那一条只用来判断有没有截断）。
//
// 四条语句在同一个只读的可重复读事务里执行，看到的是同一个快照：领券在一个事务里同时改批次的已领数、
// 用户的已领数和插入券，所以快照里这三处要么都有、要么都没有，正在进行的领取不会被报成差异。
//
// 每条都是对 user_coupon 的整表聚合，代价和券的总数成正比。8a 的数据量下可以接受；券多了之后要换成
// 按批次分段，或者只核对最近有领取的批次（阶段 8b 压测时看）。
var couponCountQueries = []struct {
	kinds [2]string // 第一个是“记的和数的不一样”，第二个是“超过上限”
	sql   string
}{
	{[2]string{"batch_claimed", "batch_oversold"}, `
SELECT b.batch_id, 0, b.claimed, COALESCE(c.n, 0), b.total
FROM coupon_batch b
LEFT JOIN (SELECT batch_id, COUNT(*) AS n FROM user_coupon GROUP BY batch_id) c ON c.batch_id = b.batch_id
WHERE b.claimed <> COALESCE(c.n, 0) OR b.claimed > b.total OR COALESCE(c.n, 0) > b.total
ORDER BY b.batch_id LIMIT ?`},
	{[2]string{"batch_missing", "batch_missing"}, `
SELECT c.batch_id, 0, 0, COUNT(*), 0
FROM user_coupon c LEFT JOIN coupon_batch b ON b.batch_id = c.batch_id
WHERE b.batch_id IS NULL
GROUP BY c.batch_id ORDER BY c.batch_id LIMIT ?`},
	{[2]string{"user_claimed", "user_over_limit"}, `
SELECT u.batch_id, u.user_id, u.claimed, COALESCE(c.n, 0), b.per_user_limit
FROM user_batch_claim u
JOIN coupon_batch b ON b.batch_id = u.batch_id
LEFT JOIN (SELECT user_id, batch_id, COUNT(*) AS n FROM user_coupon GROUP BY user_id, batch_id) c
       ON c.user_id = u.user_id AND c.batch_id = u.batch_id
WHERE u.claimed <> COALESCE(c.n, 0) OR u.claimed > b.per_user_limit OR COALESCE(c.n, 0) > b.per_user_limit
ORDER BY u.batch_id, u.user_id LIMIT ?`},
	{[2]string{"user_missing", "user_missing"}, `
SELECT c.batch_id, c.user_id, 0, COUNT(*), 0
FROM user_coupon c LEFT JOIN user_batch_claim u ON u.user_id = c.user_id AND u.batch_id = c.batch_id
WHERE u.user_id IS NULL
GROUP BY c.batch_id, c.user_id ORDER BY c.batch_id, c.user_id LIMIT ?`},
}

// DefaultMaxCountFindings 是计数核对每一类差异最多列出的条数。
const DefaultMaxCountFindings = 50

// CheckCouponCounts 核对券的计数：批次的已领数等于这个批次的券的张数、不超过总量；
// 每个用户在每个批次里的已领数等于他的券的张数、不超过每人限领。maxPerKind 不大于 0 时取默认值。
func CheckCouponCounts(ctx context.Context, db *DB, maxPerKind int) (*CouponCounts, error) {
	if maxPerKind <= 0 {
		maxPerKind = DefaultMaxCountFindings
	}
	tx, err := db.Conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("recon: coupon counts: begin on %s: %w", db.Name, err)
	}
	defer tx.Rollback() //nolint:errcheck // 只读事务，结束时回滚
	out := &CouponCounts{Database: db.Name, Findings: []CouponCountFinding{}}
	for _, q := range couponCountQueries {
		err := func() error {
			rows, err := tx.QueryContext(ctx, q.sql, maxPerKind+1)
			if err != nil {
				return err
			}
			defer rows.Close() //nolint:errcheck // 只读；错误由 rows.Err 报告
			n := 0
			for rows.Next() {
				var f CouponCountFinding
				if err := rows.Scan(&f.BatchID, &f.UserID, &f.Recorded, &f.Actual, &f.Limit); err != nil {
					return err
				}
				if n++; n > maxPerKind {
					out.Truncated = true
					break
				}
				// 一行可以同时是两类：先报“记的和数的不一样”，再报“超过上限”。
				if f.Kind = q.kinds[0]; q.kinds[0] == q.kinds[1] || f.Recorded != f.Actual {
					out.Findings = append(out.Findings, f)
				}
				if q.kinds[0] != q.kinds[1] && max(f.Recorded, f.Actual) > f.Limit {
					f.Kind = q.kinds[1]
					out.Findings = append(out.Findings, f)
				}
			}
			return rows.Err()
		}()
		if err != nil {
			return nil, fmt.Errorf("recon: coupon counts (%s) on %s: %w", q.kinds[0], db.Name, err)
		}
	}
	return out, nil
}

func (c *CouponCounts) writeText(b *strings.Builder) {
	fmt.Fprintf(b, "== coupon counts  database=%s  differences=%d", c.Database, len(c.Findings))
	if c.Truncated {
		b.WriteString(" (truncated)")
	}
	b.WriteString("\n")
	for _, f := range c.Findings {
		fmt.Fprintf(b, "  %s batch=%d", f.Kind, f.BatchID)
		if f.UserID != 0 {
			fmt.Fprintf(b, " user=%d", f.UserID)
		}
		fmt.Fprintf(b, " recorded=%d actual=%d limit=%d\n", f.Recorded, f.Actual, f.Limit)
	}
}
