package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"hash"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/sharding"
)

// migrate-shards：把分片之前留在全局库里的用户券数据搬到分片库（设计文档 8b（四）第 7 节，ADR-0070）。
//
// 这是停写的搬迁，不是在线的：运行之前 coupon 的所有副本要停掉。它自己不检查有没有别的进程在写，
// 靠的是最后一步的围栏：旧表改名之后，任何还按旧结构读写的进程只会得到“表不存在”，不会写到没人读的地方。
//
// 步骤：
//
//  1. 核对前提：旧表都在；分片库的表都是空的（-truncate 时先清空）；旧的 outbox 里没有没发出去的消息。
//  2. 每个分片库开一个事务，把旧表的行按 slot 插进去（带用户的表按 user_id，按订单的表按订单号的基因）。
//     每个（批次, slot）的配额行写成 quota = claimed = 这个 slot 里的张数。
//  3. 在同一个事务里读回来，和写进去的逐行比摘要、比行数。不一致就回滚，分片库还是空的。
//  4. 提交分片库的事务；全局库一个事务里把每个批次的 allocated 设成已领的张数、写各 slot 的累计配额。
//     没领的库存留在全局，新版本照常一份一份分出去。
//  5. 一条 RENAME TABLE 把旧表改成 moved_*。
//
// 第 4 步里几个库的提交不是原子的。中途失败时旧表原封不动，修好原因之后带 -truncate 重跑即可。
// 数据量：一个事务搬完一个库，适合几万行以内。更大的量要分批、可续跑，这里没有做（现在只有十几行）。

// legacyTable 描述一张要搬的旧表。
type legacyTable struct {
	name    string
	columns []string
	// orderBy 是主键，读旧表和读回分片表都按它排序，摘要才能逐行对上。
	orderBy string
	// routeBy 是用来算 slot 的列；byUser 为 true 时它是用户号，否则是带基因的号（订单号）。
	routeBy string
	byUser  bool
	// binary 是内容是二进制的列，原样带过去；其余读出来是字节串的列都当文本（JSON 列不接受二进制的参数）。
	binary map[string]bool
}

var legacyTables = []legacyTable{
	{
		name:    "user_batch_claim",
		columns: []string{"user_id", "batch_id", "claimed", "created_at", "updated_at"},
		orderBy: "user_id, batch_id", routeBy: "user_id", byUser: true,
	},
	{
		name: "user_coupon",
		columns: []string{
			"user_coupon_id", "user_id", "batch_id", "template_id", "status", "order_id", "valid_from", "valid_until",
			"claim_key", "version", "created_at", "updated_at", "remind_at",
		},
		orderBy: "user_coupon_id", routeBy: "user_id", byUser: true,
	},
	{
		name: "coupon_lock",
		columns: []string{
			"order_id", "user_id", "user_coupon_id", "status", "discount", "currency", "line_discounts", "request_hash",
			"created_at", "updated_at",
		},
		orderBy: "order_id", routeBy: "order_id", binary: map[string]bool{"request_hash": true},
	},
	{
		name:    "coupon_lock_item",
		columns: []string{"order_id", "user_coupon_id", "seq", "discount", "line_discounts", "created_at"},
		orderBy: "order_id, user_coupon_id", routeBy: "order_id",
	},
	{
		name:    "coupon_refund",
		columns: []string{"refund_id", "user_coupon_id", "sku_id", "order_id", "amount", "created_at"},
		orderBy: "refund_id, user_coupon_id, sku_id", routeBy: "order_id",
	},
	{
		name:    "coupon_flow",
		columns: []string{"flow_id", "user_coupon_id", "user_id", "action", "order_id", "created_at"},
		orderBy: "flow_id", routeBy: "user_id", byUser: true,
	},
}

// fenceTables 是最后改名的旧表：上面六张，加上全局库里不再用的 outbox（新版本的 outbox 在分片库里）。
func fenceTables() []string {
	names := make([]string, 0, len(legacyTables)+1)
	for _, t := range legacyTables {
		names = append(names, t.name)
	}
	return append(names, "outbox")
}

const movedPrefix = "moved_"

// migrateResult 是 migrate-shards 打印的结果。
type migrateResult struct {
	// AlreadyMigrated 为 true 表示旧表已经改过名，这一次什么都没做。
	AlreadyMigrated bool `json:"already_migrated,omitempty"`
	// Rows 是每张表搬了多少行。
	Rows map[string]int `json:"rows,omitempty"`
	// Batches 是每个批次的张数（也就是写进 allocated 的数）。
	Batches map[string]int64 `json:"batches,omitempty"`
	// ClaimedMismatch 列出旧的 coupon_batch.claimed 和实际张数不一样的批次：搬迁照做，这是对账该管的事。
	ClaimedMismatch []string `json:"claimed_mismatch,omitempty"`
}

func parseMigrateShards(args []string) (truncate bool, err error) {
	fs := flag.NewFlagSet("coupon migrate-shards", flag.ContinueOnError)
	fs.BoolVar(&truncate, "truncate", false, "empty the shard tables first (after a failed run); the legacy tables are never touched")
	if err := fs.Parse(args); err != nil {
		return false, err
	}
	if fs.NArg() > 0 {
		return false, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	return truncate, nil
}

// slotKey 是“一张表在一个 slot 上”。
type slotKey struct {
	table string
	slot  int
}

func migrateShards(ctx context.Context, dbs *databases, truncate bool) (migrateResult, error) {
	router := dbs.store.Router()
	res := migrateResult{Rows: map[string]int{}, Batches: map[string]int64{}}

	// 1. 前提。
	state, err := legacyState(ctx, dbs.global)
	if err != nil {
		return res, err
	}
	switch state {
	case legacyMoved:
		return migrateResult{AlreadyMigrated: true}, nil
	case legacyMixed:
		return res, errors.New("some legacy tables are renamed and some are not: fix by hand, the rename is a single statement and should not stop halfway")
	case legacyPresent:
	}
	var pending int
	if err := dbs.global.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox WHERE published_at IS NULL`).Scan(&pending); err != nil {
		return res, fmt.Errorf("count pending outbox rows: %w", err)
	}
	if pending > 0 {
		return res, fmt.Errorf("%d outbox rows are not published yet: start the old version, let its relay drain them, stop it, and run again", pending)
	}

	// 2、3. 每个分片库一个事务：清空（可选）、核对是空的、插入、读回来比。
	txs := make([]*sql.Tx, len(dbs.shards))
	defer func() {
		for _, tx := range txs {
			if tx != nil {
				_ = tx.Rollback()
			}
		}
	}()
	for i, db := range dbs.shards {
		if txs[i], err = db.BeginTx(ctx, nil); err != nil {
			return res, fmt.Errorf("begin on shard #%d: %w", i, err)
		}
	}
	if err := prepareShards(ctx, txs, router, truncate); err != nil {
		return res, err
	}

	written := map[slotKey]*digest{}
	perBatch := map[int64]map[int]int64{} // 批次 -> slot -> 张数
	for _, t := range legacyTables {
		n, err := copyTable(ctx, dbs.global, txs, router, t, written, perBatch)
		if err != nil {
			return res, fmt.Errorf("copy %s: %w", t.name, err)
		}
		res.Rows[t.name] = n
	}
	for batchID, slots := range perBatch {
		for slot, n := range slots {
			//nolint:gosec // 表名只来自 sharding.Table
			_, err := txs[router.DB(slot)].ExecContext(ctx,
				`INSERT INTO `+sharding.Table("batch_quota", slot)+` (batch_id, quota, claimed) VALUES (?, ?, ?)`, batchID, n, n)
			if err != nil {
				return res, fmt.Errorf("write quota of batch %d in slot %d: %w", batchID, slot, err)
			}
		}
	}
	for _, t := range legacyTables {
		for slot := range router.Slots() {
			got, err := readDigest(ctx, txs[router.DB(slot)], t, slot)
			if err != nil {
				return res, err
			}
			want := written[slotKey{t.name, slot}]
			if want == nil {
				want = newDigest()
			}
			if got.rows != want.rows || got.sum() != want.sum() {
				return res, fmt.Errorf("verify %s in slot %d: wrote %d rows (%s), read back %d rows (%s)",
					t.name, slot, want.rows, want.sum(), got.rows, got.sum())
			}
		}
	}

	// 4. 提交。先分片库，后全局库：全局库的 allocated 写上了而分片库没有数据的话，重跑会多算；反过来只是重跑一遍。
	for i, tx := range txs {
		if err := tx.Commit(); err != nil {
			return res, fmt.Errorf("commit on shard #%d (run again with -truncate): %w", i, err)
		}
		txs[i] = nil
	}
	mismatch, err := writeGlobalQuota(ctx, dbs.global, perBatch, res.Batches)
	if err != nil {
		return res, fmt.Errorf("%w (run again with -truncate)", err)
	}
	res.ClaimedMismatch = mismatch

	// 5. 围栏。
	if err := renameLegacy(ctx, dbs.global); err != nil {
		return res, fmt.Errorf("%w (the data is copied; run again with -truncate to redo the copy and the rename)", err)
	}
	return res, nil
}

type legacy int

const (
	legacyPresent legacy = iota // 旧表都在，没有改过名
	legacyMoved                 // 都改成了 moved_*
	legacyMixed                 // 一部分改了
)

func legacyState(ctx context.Context, db *sql.DB) (legacy, error) {
	present, moved := 0, 0
	for _, name := range fenceTables() {
		for _, candidate := range []string{name, movedPrefix + name} {
			var n int
			err := db.QueryRowContext(ctx,
				`SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?`, candidate).Scan(&n)
			if err != nil {
				return 0, fmt.Errorf("look up table %s: %w", candidate, err)
			}
			if n == 0 {
				continue
			}
			if candidate == name {
				present++
			} else {
				moved++
			}
		}
	}
	total := len(fenceTables())
	switch {
	case present == total && moved == 0:
		return legacyPresent, nil
	case moved == total && present == 0:
		return legacyMoved, nil
	default:
		return legacyMixed, nil
	}
}

// prepareShards 核对每个 slot 的表都是空的；truncate 为 true 时先清空。
// 用 DELETE 而不是 TRUNCATE：TRUNCATE 是 DDL，会隐式提交，这里要它留在事务里。
func prepareShards(ctx context.Context, txs []*sql.Tx, router *sharding.Router, truncate bool) error {
	bases := []string{"batch_quota"}
	for _, t := range legacyTables {
		bases = append(bases, t.name)
	}
	for slot := range router.Slots() {
		tx := txs[router.DB(slot)]
		for _, base := range bases {
			table := sharding.Table(base, slot)
			if truncate {
				if _, err := tx.ExecContext(ctx, `DELETE FROM `+table); err != nil { //nolint:gosec // 表名只来自 sharding.Table
					return fmt.Errorf("empty %s: %w", table, err)
				}
			}
			var n int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+table).Scan(&n); err != nil { //nolint:gosec // 同上
				return fmt.Errorf("count %s: %w", table, err)
			}
			if n > 0 {
				return fmt.Errorf("%s already has %d rows: the new version has been writing, or an earlier run stopped halfway (then run again with -truncate)", table, n)
			}
		}
	}
	return nil
}

// copyTable 把一张旧表的行按 slot 插进各分片库的事务，返回行数。written 里累计每个（表, slot）写进去的行的摘要。
// 搬 user_coupon 时顺手数出每个批次在每个 slot 里的张数（perBatch）。
func copyTable(ctx context.Context, global *sql.DB, txs []*sql.Tx, router *sharding.Router, t legacyTable,
	written map[slotKey]*digest, perBatch map[int64]map[int]int64,
) (int, error) {
	cols := strings.Join(t.columns, ", ")
	//nolint:gosec // 表名、列名都是上面的常量
	rows, err := global.QueryContext(ctx, `SELECT `+cols+` FROM `+t.name+` ORDER BY `+t.orderBy)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	routeIdx, batchIdx, idIdx := -1, -1, -1
	for i, c := range t.columns {
		switch c {
		case t.routeBy:
			routeIdx = i
		case "batch_id":
			batchIdx = i
		case "user_coupon_id":
			idIdx = i
		}
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?, ", len(t.columns)), ", ")
	n := 0
	for rows.Next() {
		vals, err := scanRow(rows, t)
		if err != nil {
			return 0, err
		}
		key, err := toInt64(vals[routeIdx])
		if err != nil {
			return 0, fmt.Errorf("column %s: %w", t.routeBy, err)
		}
		slot := router.ForOrder(key)
		if t.byUser {
			slot = router.ForUser(key)
		}
		if t.name == "user_coupon" {
			id, err := toInt64(vals[idIdx])
			if err != nil {
				return 0, fmt.Errorf("column user_coupon_id: %w", err)
			}
			// 券号的基因和用户对不上的券，搬过去之后按券号找不到。8a 起券号就是按用户生成的，不该有；有就停下来。
			if router.ForOrder(id) != slot {
				return 0, fmt.Errorf("coupon %d of user %d: the id maps to slot %d, the user to slot %d", id, key, router.ForOrder(id), slot)
			}
			batchID, err := toInt64(vals[batchIdx])
			if err != nil {
				return 0, fmt.Errorf("column batch_id: %w", err)
			}
			if perBatch[batchID] == nil {
				perBatch[batchID] = map[int]int64{}
			}
			perBatch[batchID][slot]++
		}
		//nolint:gosec // 表名只来自 sharding.Table，列名是上面的常量
		if _, err := txs[router.DB(slot)].ExecContext(ctx,
			`INSERT INTO `+sharding.Table(t.name, slot)+` (`+cols+`) VALUES (`+placeholders+`)`, vals...); err != nil {
			return 0, fmt.Errorf("insert into slot %d: %w", slot, err)
		}
		k := slotKey{t.name, slot}
		if written[k] == nil {
			written[k] = newDigest()
		}
		written[k].add(vals)
		n++
	}
	return n, rows.Err()
}

// readDigest 把一个 slot 上的一张表按主键读回来，算摘要。
func readDigest(ctx context.Context, tx *sql.Tx, t legacyTable, slot int) (*digest, error) {
	//nolint:gosec // 表名只来自 sharding.Table，列名是上面的常量
	rows, err := tx.QueryContext(ctx, `SELECT `+strings.Join(t.columns, ", ")+` FROM `+sharding.Table(t.name, slot)+` ORDER BY `+t.orderBy)
	if err != nil {
		return nil, fmt.Errorf("read back %s in slot %d: %w", t.name, slot, err)
	}
	defer rows.Close()
	d := newDigest()
	for rows.Next() {
		vals, err := scanRow(rows, t)
		if err != nil {
			return nil, fmt.Errorf("read back %s in slot %d: %w", t.name, slot, err)
		}
		d.add(vals)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read back %s in slot %d: %w", t.name, slot, err)
	}
	return d, nil
}

// scanRow 读一行。读出来是字节串的列，除了二进制的列，都转成字符串：
// 驱动把 []byte 参数当二进制发出去，JSON 列不收；整数列在文本协议下读出来也是字节串，当字符串插回去 MySQL 会转。
func scanRow(rows *sql.Rows, t legacyTable) ([]any, error) {
	vals := make([]any, len(t.columns))
	ptrs := make([]any, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	for i, v := range vals {
		b, ok := v.([]byte)
		if !ok {
			continue
		}
		if t.binary[t.columns[i]] {
			vals[i] = append([]byte(nil), b...)
		} else {
			vals[i] = string(b)
		}
	}
	return vals, nil
}

func toInt64(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case string:
		return strconv.ParseInt(x, 10, 64)
	default:
		return 0, fmt.Errorf("want an integer, got %T", v)
	}
}

// digest 是若干行的摘要：行数加上逐行、逐列内容的 SHA-256。行的次序算在里面，所以两边要按同一个次序读。
type digest struct {
	h    hash.Hash
	rows int
}

func newDigest() *digest { return &digest{h: sha256.New()} }

func (d *digest) add(vals []any) {
	for _, v := range vals {
		switch x := v.(type) {
		case nil:
			fmt.Fprint(d.h, "\x00N")
		case time.Time:
			fmt.Fprintf(d.h, "\x00T%d", x.UnixMicro())
		case []byte:
			fmt.Fprintf(d.h, "\x00B%x", x)
		default:
			fmt.Fprintf(d.h, "\x00V%v", x)
		}
	}
	fmt.Fprint(d.h, "\n")
	d.rows++
}

func (d *digest) sum() string { return hex.EncodeToString(d.h.Sum(nil))[:16] }

// writeGlobalQuota 在全局库的一个事务里把配额账写成和搬过去的数据一致：每个批次的 allocated 等于它的张数，
// coupon_batch_slot 里每个 slot 的累计配额等于这个 slot 里的张数。没有券的批次 allocated 是 0。
// 返回旧的 claimed 和张数对不上的批次。
func writeGlobalQuota(ctx context.Context, global *sql.DB, perBatch map[int64]map[int]int64, totals map[string]int64) ([]string, error) {
	var mismatch []string
	err := mysqlx.InTx(ctx, global, func(tx *sql.Tx) error {
		mismatch = nil
		clear(totals)
		// 重跑时上一次写的要清掉：这时新版本还没有运行过，表里只可能是上一次搬迁留下的。
		if _, err := tx.ExecContext(ctx, `DELETE FROM coupon_batch_slot`); err != nil {
			return fmt.Errorf("reset coupon_batch_slot: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE coupon_batch SET allocated = 0`); err != nil {
			return fmt.Errorf("reset allocated: %w", err)
		}
		batchIDs := make([]int64, 0, len(perBatch))
		for id := range perBatch {
			batchIDs = append(batchIDs, id)
		}
		slices.Sort(batchIDs)
		for _, batchID := range batchIDs {
			var sum int64
			for slot, n := range perBatch[batchID] {
				sum += n
				if _, err := tx.ExecContext(ctx,
					`INSERT INTO coupon_batch_slot (batch_id, slot, quota) VALUES (?, ?, ?)`, batchID, slot, n); err != nil {
					return fmt.Errorf("write quota of batch %d slot %d: %w", batchID, slot, err)
				}
			}
			var claimed, total int64
			err := tx.QueryRowContext(ctx, `SELECT claimed, total FROM coupon_batch WHERE batch_id = ? FOR UPDATE`, batchID).Scan(&claimed, &total)
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("coupons refer to batch %d, which does not exist", batchID)
			}
			if err != nil {
				return fmt.Errorf("lock batch %d: %w", batchID, err)
			}
			if sum > total {
				return fmt.Errorf("batch %d has %d coupons, more than its total %d: oversold before the migration, fix that first", batchID, sum, total)
			}
			if claimed != sum {
				mismatch = append(mismatch, fmt.Sprintf("batch %d: claimed=%d coupons=%d", batchID, claimed, sum))
			}
			if _, err := tx.ExecContext(ctx, `UPDATE coupon_batch SET allocated = ? WHERE batch_id = ?`, sum, batchID); err != nil {
				return fmt.Errorf("set allocated of batch %d: %w", batchID, err)
			}
			totals[strconv.FormatInt(batchID, 10)] = sum
		}
		return nil
	})
	return mismatch, err
}

// renameLegacy 用一条语句把旧表都改成 moved_*。一条 RENAME TABLE 对所有表是原子的，只改元数据。
// 它要等这些表上正在进行的事务结束；有长事务时不无限等（lock_wait_timeout），超时就报错，重跑即可。
func renameLegacy(ctx context.Context, global *sql.DB) error {
	conn, err := global.Conn(ctx)
	if err != nil {
		return fmt.Errorf("rename legacy tables: %w", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `SET SESSION lock_wait_timeout = 5`); err != nil {
		return fmt.Errorf("rename legacy tables: %w", err)
	}
	parts := make([]string, 0, len(fenceTables()))
	for _, name := range fenceTables() {
		parts = append(parts, name+" TO "+movedPrefix+name)
	}
	if _, err := conn.ExecContext(ctx, `RENAME TABLE `+strings.Join(parts, ", ")); err != nil { //nolint:gosec // 表名是上面的常量
		return fmt.Errorf("rename legacy tables: %w", err)
	}
	return nil
}
