package recon

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/pkg/sharding"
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

// CouponCountFinding 是一处对不上的计数。各类的含义和三个数各是什么，见下面 kind 常量的注释。
type CouponCountFinding struct {
	Kind    string `json:"kind"`
	BatchID int64  `json:"batch_id"`
	// Slot 是券的 slot；按整个批次核对的几类（batch_allocated、batch_overallocated、batch_oversold）是 -1。
	Slot   int   `json:"slot"`
	UserID int64 `json:"user_id,omitzero"`
	// Recorded 是计数列里记的，Actual 是对照的那个数（多数是数出来的券的张数），Limit 是上限
	// （-1：上限未知，只在 user_claimed 上出现，见 CheckCouponCounts）。
	Recorded int64 `json:"recorded"`
	Actual   int64 `json:"actual"`
	Limit    int64 `json:"limit"`
}

// 计数核对的差异种类（设计文档 8b（四）的 4.3、第 6 节）。
const (
	// 全局库，一个批次：allocated（Recorded）不等于各 slot 的 coupon_batch_slot.quota 之和（Actual）；
	// 或者两者之一超过 total（Limit）。
	kindBatchAllocated     = "batch_allocated"
	kindBatchOverallocated = "batch_overallocated"
	// 一个（批次, slot）：分片库的 batch_quota_N.quota（Recorded）对全局库的 coupon_batch_slot.quota（Actual，没有行时是 0）。
	// behind：分片的小，分配配额的两步之间崩溃留下的，少发不超发，只报告（修复是把分配的第二步再做一遍）。
	// ahead：分片的大，不该出现：分片的数只会被设成全局已经提交过的值。
	kindSlotQuotaBehind = "slot_quota_behind"
	kindSlotQuotaAhead  = "slot_quota_ahead"
	// 一个（批次, slot），分片库里：batch_quota_N.claimed（Recorded）不等于这个 slot 里这个批次的券的张数（Actual）；
	// 或者两者之一超过 quota（Limit）。有券而没有配额行是 slot_quota_missing（Recorded 是 0）。
	kindSlotClaimed      = "slot_claimed"
	kindSlotOversold     = "slot_oversold"
	kindSlotQuotaMissing = "slot_quota_missing"
	// 一个用户在一个批次里：user_batch_claim_N.claimed（Recorded）不等于他的券的张数（Actual）；或者两者之一超过
	// 每人限领（Limit）。有券而没有计数行是 user_missing（Recorded 是 0）。
	kindUserClaimed   = "user_claimed"
	kindUserOverLimit = "user_over_limit"
	kindUserMissing   = "user_missing"
	// 分片库里的券、配额行，或者全局库的 coupon_batch_slot 行，指向全局库里不存在的批次。
	// Recorded 是配额行的 claimed，Actual 是券的张数（全局库里的孤儿行两个都是 0）。
	kindBatchMissing = "batch_missing"
	// 一个批次在所有 slot 里的券的总张数（Actual）超过 total（Limit）：超发。Recorded 是各 slot 的 claimed 之和。
	// 由上面几条可以推出不会发生，这里直接再核一遍。
	kindBatchOversold = "batch_oversold"
)

// CouponCounts 是券的计数核对的结果（设计文档 8a 第 7 节的第 3 项，8b（四）第 6 节，抓的是超发）。
type CouponCounts struct {
	// Database 是全局库，Shards 是分片库（按序号）。
	Database string               `json:"database"`
	Shards   []string             `json:"shards"`
	Findings []CouponCountFinding `json:"findings"`
	// Truncated 表示某一类的差异多于上限，只列出了前面的。
	Truncated bool `json:"truncated,omitzero"`
}

// DefaultMaxCountFindings 是计数核对每一类差异最多列出的条数。
const DefaultMaxCountFindings = 50

// DefaultQuotaRecheck 是 slot_quota_behind 的确认间隔：隔这么久重读分片库，还落后才报。
const DefaultQuotaRecheck = 2 * time.Second

// CouponCountOptions 是计数核对的参数。零值取默认。
type CouponCountOptions struct {
	// MaxPerKind 是每一类差异最多列出的条数，不大于 0 时取 DefaultMaxCountFindings。
	MaxPerKind int
	// QuotaRecheck 不大于 0 时取 DefaultQuotaRecheck。
	QuotaRecheck time.Duration

	// beforeQuotaRecheck 是测试钩子：在重读分片库的配额之前执行。
	beforeQuotaRecheck func(ctx context.Context)
}

type slotBatch struct {
	batch int64
	slot  int
}

type slotQuota struct{ quota, claimed int64 }

type couponBatch struct{ total, allocated int64 }

// countCollector 收集差异，每一类最多 max 条。
type countCollector struct {
	max int
	n   map[string]int
	out *CouponCounts
}

func (c *countCollector) add(f CouponCountFinding) {
	if c.n[f.Kind] >= c.max {
		c.out.Truncated = true
		return
	}
	c.n[f.Kind]++
	c.out.Findings = append(c.out.Findings, f)
}

// addPair 报“记的和数的不一样”和“超过上限”两类，一行可以同时是两类。limit 小于 0 表示上限未知，不比。
func (c *countCollector) addPair(f CouponCountFinding, diff, over string) {
	if f.Recorded != f.Actual {
		f.Kind = diff
		c.add(f)
	}
	if f.Limit >= 0 && max(f.Recorded, f.Actual) > f.Limit {
		f.Kind = over
		c.add(f)
	}
}

// CheckCouponCounts 核对券的计数（设计文档 8b（四）的 4.3）。不变式四条，每一条都只涉及一个库：
//
//	(a) 全局库：每个批次各 slot 的配额之和等于 allocated，不超过 total。
//	(b) 每个（批次, slot）：分片库里的配额不大于全局库里的，正常时相等。
//	(c) 每个（批次, slot），分片库里：claimed 等于券的张数，不超过配额。
//	(d) 每个用户在每个批次里：已领数等于他的券的张数，不超过每人限领。
//
// 另外报指向不存在的批次的券和配额行，并直接核一遍“所有 slot 的券的总张数不超过 total”。
//
// 读的次序：
//
//   - 每个分片库一个只读的可重复读事务，本库的各个 slot 共用：领券的事务只碰一个 slot，在同一个快照里
//     配额行的 claimed、用户的计数行和券要么都有、要么都没有，正在进行的领取不会被报成 (c)(d) 的差异。
//   - 先读分片库、后读全局库（全局库也是一个只读的可重复读事务，(a) 在里面核对）。两个库读不到同一个快照，
//     但全局的配额只增不减，分片的配额只会被设成全局已经提交过的值，所以后读全局保证不会误报 ahead；
//     后读全局也保证分片里看到的批次在全局里已经有了，不会误报 batch_missing。反过来，正在进行的一次分配会让
//     “分片的小于全局的”短暂成立，所以 behind 隔 QuotaRecheck 重读分片库确认一次再报。
//   - 每人限领在全局库里，分片库里没有，也不跨库连接：开始时单独读一遍各批次的限领，作为参数带进分片库的语句。
//     这一遍之后才建的批次，这一次只核对已领数对张数，不核对限领。
//
// 每条语句都是对一个 slot 的整表聚合，代价和券的总数成正比。8a 的数据量下可以接受；券多了之后要换成
// 按批次分段，或者只核对最近有领取的批次（阶段 8b 压测时看）。
func CheckCouponCounts(ctx context.Context, topo Topology, o CouponCountOptions) (*CouponCounts, error) {
	global := topo.Coupon
	if global == nil {
		return nil, errors.New("recon: coupon counts need the coupon database")
	}
	router, err := couponRouter(topo)
	if err != nil {
		return nil, fmt.Errorf("recon: coupon counts: %w", err)
	}
	if o.MaxPerKind <= 0 {
		o.MaxPerKind = DefaultMaxCountFindings
	}
	if o.QuotaRecheck <= 0 {
		o.QuotaRecheck = DefaultQuotaRecheck
	}
	out := &CouponCounts{Database: global.Name, Findings: []CouponCountFinding{}}
	for _, d := range topo.CouponShards {
		out.Shards = append(out.Shards, d.Name)
	}
	col := &countCollector{max: o.MaxPerKind, n: map[string]int{}, out: out}

	limits, err := readPerUserLimits(ctx, global)
	if err != nil {
		return nil, err
	}
	shardQuota := map[slotBatch]slotQuota{}
	coupons := map[slotBatch]int64{}
	for i, db := range topo.CouponShards {
		if err := readCouponShard(ctx, db, router.SlotsOf(i), limits, o.MaxPerKind, col, shardQuota, coupons); err != nil {
			return nil, err
		}
	}
	batches, globalQuota, err := readCouponGlobal(ctx, global)
	if err != nil {
		return nil, err
	}

	// (a)
	sums := map[int64]int64{}
	for k, q := range globalQuota {
		sums[k.batch] += q
	}
	for _, id := range slices.Sorted(maps.Keys(batches)) {
		b := batches[id]
		col.addPair(CouponCountFinding{BatchID: id, Slot: -1, Recorded: b.allocated, Actual: sums[id], Limit: b.total},
			kindBatchAllocated, kindBatchOverallocated)
	}

	// (b)(c)(e)，逐个（批次, slot）。
	keys := map[slotBatch]struct{}{}
	for k := range shardQuota {
		keys[k] = struct{}{}
	}
	for k := range coupons {
		keys[k] = struct{}{}
	}
	for k := range globalQuota {
		keys[k] = struct{}{}
	}
	var behind []CouponCountFinding
	claimedSum, couponSum := map[int64]int64{}, map[int64]int64{}
	for _, k := range slices.SortedFunc(maps.Keys(keys), cmpSlotBatch) {
		sq, hasQuota := shardQuota[k]
		n := coupons[k]
		claimedSum[k.batch] += sq.claimed
		couponSum[k.batch] += n
		if _, ok := batches[k.batch]; !ok {
			col.add(CouponCountFinding{Kind: kindBatchMissing, BatchID: k.batch, Slot: k.slot, Recorded: sq.claimed, Actual: n})
		} else {
			f := CouponCountFinding{BatchID: k.batch, Slot: k.slot, Recorded: sq.quota, Actual: globalQuota[k]}
			switch {
			case f.Recorded > f.Actual:
				f.Kind = kindSlotQuotaAhead
				col.add(f)
			case f.Recorded < f.Actual:
				f.Kind = kindSlotQuotaBehind
				behind = append(behind, f)
			}
		}
		switch {
		case hasQuota:
			col.addPair(CouponCountFinding{BatchID: k.batch, Slot: k.slot, Recorded: sq.claimed, Actual: n, Limit: sq.quota},
				kindSlotClaimed, kindSlotOversold)
		case n > 0:
			col.add(CouponCountFinding{Kind: kindSlotQuotaMissing, BatchID: k.batch, Slot: k.slot, Actual: n})
		}
	}
	for _, id := range slices.Sorted(maps.Keys(batches)) {
		if b := batches[id]; couponSum[id] > b.total {
			col.add(CouponCountFinding{Kind: kindBatchOversold, BatchID: id, Slot: -1, Recorded: claimedSum[id], Actual: couponSum[id], Limit: b.total})
		}
	}

	if len(behind) > 0 {
		if err := recheckBehind(ctx, topo, router, o, behind, col); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func cmpSlotBatch(a, b slotBatch) int {
	if c := cmp.Compare(a.batch, b.batch); c != 0 {
		return c
	}
	return cmp.Compare(a.slot, b.slot)
}

// readPerUserLimits 读各批次的每人限领，编成 JSON 数组 [[batch_id, per_user_limit], ...]，作为参数带进分片库的语句。
func readPerUserLimits(ctx context.Context, global *DB) (string, error) {
	limits := [][2]int64{}
	err := queryEach(ctx, global.Conn, "SELECT batch_id, per_user_limit FROM coupon_batch", nil, func(rows *sql.Rows) error {
		var l [2]int64
		if err := rows.Scan(&l[0], &l[1]); err != nil {
			return err
		}
		limits = append(limits, l)
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("recon: coupon counts: read per-user limits on %s: %w", global.Name, err)
	}
	b, err := json.Marshal(limits)
	if err != nil {
		return "", fmt.Errorf("recon: coupon counts: encode per-user limits: %w", err)
	}
	return string(b), nil
}

// queryer 是 *sql.DB 和 *sql.Tx 共有的查询方法。
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// queryEach 执行 q，对每一行调用 fn。
func queryEach(ctx context.Context, db queryer, q string, args []any, fn func(*sql.Rows) error) error {
	rows, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer rows.Close() //nolint:errcheck // 只读；错误由 rows.Err 报告
	for rows.Next() {
		if err := fn(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

// readCouponShard 在分片库 db 的一个只读的可重复读事务里，读它的各个 slot 的配额行和每个批次的券的张数，
// 并核对每个用户的计数（(d)）。用户的差异直接收进 col；limits 是 readPerUserLimits 的结果。
func readCouponShard(ctx context.Context, db *DB, slots []int, limits string, maxPerKind int, col *countCollector,
	quota map[slotBatch]slotQuota, coupons map[slotBatch]int64,
) error {
	tx, err := db.Conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return fmt.Errorf("recon: coupon counts: begin on %s: %w", db.Name, err)
	}
	defer tx.Rollback() //nolint:errcheck // 只读事务，结束时回滚
	for _, s := range slots {
		qt, uc, ubc := sharding.Table("batch_quota", s), sharding.Table("user_coupon", s), sharding.Table("user_batch_claim", s)
		steps := []struct {
			what string
			q    string
			args []any
			fn   func(*sql.Rows) error
		}{
			{"quota", "SELECT batch_id, quota, claimed FROM " + qt, nil, func(rows *sql.Rows) error {
				var (
					id int64
					v  slotQuota
				)
				if err := rows.Scan(&id, &v.quota, &v.claimed); err != nil {
					return err
				}
				quota[slotBatch{id, s}] = v
				return nil
			}},
			{"coupons", "SELECT batch_id, COUNT(*) FROM " + uc + " GROUP BY batch_id", nil, func(rows *sql.Rows) error { //nolint:gosec // 表名只来自 sharding.Table
				var id, n int64
				if err := rows.Scan(&id, &n); err != nil {
					return err
				}
				coupons[slotBatch{id, s}] = n
				return nil
			}},
			// 限领未知（这个批次在读限领之后才建，或者根本不存在）时 lim 是 NULL，只核对已领数对张数。
			{"users", fmt.Sprintf(`
SELECT u.batch_id, u.user_id, u.claimed, COALESCE(c.n, 0), b.lim
FROM %s u
LEFT JOIN JSON_TABLE(?, '$[*]' COLUMNS (batch_id BIGINT PATH '$[0]', lim BIGINT PATH '$[1]')) b ON b.batch_id = u.batch_id
LEFT JOIN (SELECT user_id, batch_id, COUNT(*) AS n FROM %s GROUP BY user_id, batch_id) c
       ON c.user_id = u.user_id AND c.batch_id = u.batch_id
WHERE u.claimed <> COALESCE(c.n, 0) OR GREATEST(u.claimed, COALESCE(c.n, 0)) > b.lim
ORDER BY u.batch_id, u.user_id LIMIT ?`, ubc, uc), []any{limits, maxPerKind + 1}, func(rows *sql.Rows) error {
				f := CouponCountFinding{Slot: s}
				var lim sql.NullInt64
				if err := rows.Scan(&f.BatchID, &f.UserID, &f.Recorded, &f.Actual, &lim); err != nil {
					return err
				}
				f.Limit = -1
				if lim.Valid {
					f.Limit = lim.Int64
				}
				col.addPair(f, kindUserClaimed, kindUserOverLimit)
				return nil
			}},
			{"users missing", fmt.Sprintf(`
SELECT c.batch_id, c.user_id, COUNT(*)
FROM %s c LEFT JOIN %s u ON u.user_id = c.user_id AND u.batch_id = c.batch_id
WHERE u.user_id IS NULL
GROUP BY c.batch_id, c.user_id ORDER BY c.batch_id, c.user_id LIMIT ?`, uc, ubc), []any{maxPerKind + 1}, func(rows *sql.Rows) error {
				f := CouponCountFinding{Kind: kindUserMissing, Slot: s}
				if err := rows.Scan(&f.BatchID, &f.UserID, &f.Actual); err != nil {
					return err
				}
				col.add(f)
				return nil
			}},
		}
		for _, st := range steps {
			if err := queryEach(ctx, tx, st.q, st.args, st.fn); err != nil {
				return fmt.Errorf("recon: coupon counts (%s, slot %d) on %s: %w", st.what, s, db.Name, err)
			}
		}
	}
	return nil
}

// readCouponGlobal 在全局库的一个只读的可重复读事务里读批次和各 slot 的配额：(a) 要求两者是同一个快照。
func readCouponGlobal(ctx context.Context, db *DB) (map[int64]couponBatch, map[slotBatch]int64, error) {
	tx, err := db.Conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, nil, fmt.Errorf("recon: coupon counts: begin on %s: %w", db.Name, err)
	}
	defer tx.Rollback() //nolint:errcheck // 只读事务，结束时回滚
	batches := map[int64]couponBatch{}
	if err := queryEach(ctx, tx, "SELECT batch_id, total, allocated FROM coupon_batch", nil, func(rows *sql.Rows) error {
		var (
			id int64
			b  couponBatch
		)
		if err := rows.Scan(&id, &b.total, &b.allocated); err != nil {
			return err
		}
		batches[id] = b
		return nil
	}); err != nil {
		return nil, nil, fmt.Errorf("recon: coupon counts (batches) on %s: %w", db.Name, err)
	}
	quota := map[slotBatch]int64{}
	if err := queryEach(ctx, tx, "SELECT batch_id, slot, quota FROM coupon_batch_slot", nil, func(rows *sql.Rows) error {
		var (
			k slotBatch
			q int64
		)
		if err := rows.Scan(&k.batch, &k.slot, &q); err != nil {
			return err
		}
		quota[k] = q
		return nil
	}); err != nil {
		return nil, nil, fmt.Errorf("recon: coupon counts (batch slots) on %s: %w", db.Name, err)
	}
	return batches, quota, nil
}

// recheckBehind 隔 o.QuotaRecheck 重读落后的那些 slot 的配额，还小于当时读到的全局配额的才报。
// 全局的数是已经提交的，分片的数只会追上它，所以追上了（或者超过了：期间又分了一份）就是在途的分配。
func recheckBehind(ctx context.Context, topo Topology, router *sharding.Router, o CouponCountOptions,
	behind []CouponCountFinding, col *countCollector,
) error {
	t := time.NewTimer(o.QuotaRecheck)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return fmt.Errorf("recon: coupon counts: wait to recheck slot quotas: %w", ctx.Err())
	case <-t.C:
	}
	if o.beforeQuotaRecheck != nil {
		o.beforeQuotaRecheck(ctx)
	}
	for _, f := range behind {
		db := topo.CouponShards[router.DB(f.Slot)]
		var q int64
		err := db.Conn.QueryRowContext(ctx, "SELECT quota FROM "+sharding.Table("batch_quota", f.Slot)+" WHERE batch_id = ?", f.BatchID).Scan(&q) //nolint:gosec // 表名只来自 sharding.Table
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return fmt.Errorf("recon: coupon counts: recheck quota of batch %d slot %d on %s: %w", f.BatchID, f.Slot, db.Name, err)
		}
		if q < f.Actual {
			f.Recorded = q
			col.add(f)
		}
	}
	return nil
}

func (c *CouponCounts) writeText(b *strings.Builder) {
	fmt.Fprintf(b, "== coupon counts  database=%s  shards=%s  differences=%d", c.Database, strings.Join(c.Shards, ","), len(c.Findings))
	if c.Truncated {
		b.WriteString(" (truncated)")
	}
	b.WriteString("\n")
	for _, f := range c.Findings {
		fmt.Fprintf(b, "  %s batch=%d", f.Kind, f.BatchID)
		if f.Slot >= 0 {
			fmt.Fprintf(b, " slot=%d", f.Slot)
		}
		if f.UserID != 0 {
			fmt.Fprintf(b, " user=%d", f.UserID)
		}
		fmt.Fprintf(b, " recorded=%d actual=%d limit=%d\n", f.Recorded, f.Actual, f.Limit)
	}
}
