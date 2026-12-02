package store

import (
	"context"
	"database/sql"
	"sync"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/inventory"
)

// 应用者的三条加锁语句在空表上也走指定的索引。
//
// stock_pending 是队列表，平时接近空，统计信息里的行数是 0；这时优化器不加提示会对它们选全表扫描
// （2026-12-02 在集群上看到的：`DELETE ... WHERE id IN (...)` 的 type 是 ALL）。全表扫描配上加锁读会被
// 不相干的在途插入挡住，见 ApplyPending 的说明。这个用例盯的是“提示还在、还管用”。
func TestApplyStatementsUseTheirIndexesOnAnEmptyTable(t *testing.T) {
	t.Parallel()
	db := testdb.New(t, inventory.Migrations, inventory.MigrationsDir)

	ids := make([]any, 1000)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	for _, c := range []struct {
		name, query string
		args        []any
		accessTypes []string
		key         string
	}{
		{"lock a batch", lockPendingQuery(0), []any{int64(1000), 1000}, []string{"range"}, "PRIMARY"},
		{"lock a batch, some skus excluded", lockPendingQuery(2), []any{int64(1000), int64(7), int64(8), 1000}, []string{"range"}, "PRIMARY"},
		{"delete a batch", deletePendingQuery(len(ids)), ids, []string{"range"}, "PRIMARY"},
		{"lock one sku", lockPendingOfSKUQuery, []any{int64(7), int64(1000)}, []string{"range", "ref"}, "idx_stock_pending_sku"},
	} {
		t.Run(c.name, func(t *testing.T) {
			accessType, key := explain(t, db, c.query, c.args...)
			ok := false
			for _, want := range c.accessTypes {
				ok = ok || accessType == want
			}
			if !ok || key != c.key {
				t.Errorf("plan is type %q on key %q, want %v on %q", accessType, key, c.accessTypes, c.key)
			}
		})
	}
}

// explain 返回一条单表语句的访问方式（type 列）和用到的索引（key 列）。
func explain(t *testing.T, db *sql.DB, query string, args ...any) (accessType, key string) {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), "EXPLAIN FORMAT=TRADITIONAL "+query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		t.Fatalf("EXPLAIN returned no rows: %v", rows.Err())
	}
	vals := make([]sql.NullString, len(cols))
	dest := make([]any, len(cols))
	for i := range vals {
		dest[i] = &vals[i]
	}
	if err := rows.Scan(dest...); err != nil {
		t.Fatal(err)
	}
	for i, c := range cols {
		switch c {
		case "type":
			accessType = vals[i].String
		case "key":
			key = vals[i].String
		}
	}
	return accessType, key
}

// 重读一个 SKU 的全部增量时，这个 SKU 还在不停地写入也要很快返回：只锁到上界为止。
// 没有上界时这条不带 LIMIT 的加锁扫描追着队尾跑，写入停下来之前不会结束。
func TestLockPendingOfSKUStopsAtTheBound(t *testing.T) {
	const (
		sku     = 7
		writers = 8
		hold    = 15 * time.Millisecond
	)
	db := testdb.New(t, inventory.Migrations, inventory.MigrationsDir)
	testdb.MustExec(t, db, `INSERT INTO sku_stock (sku_id, name, unit_price, available) VALUES (?, 'x', 100, 1000000)`, sku)
	s := New(db)
	// 写入方要比被测的那一次扫描活得久，由本用例自己停，不跟着 t.Context()。
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	var wg sync.WaitGroup
	defer wg.Wait()
	defer stop()

	// 先有 50 行已经提交的。
	for i := range 50 {
		if err := s.InTx(ctx, func(tx *Tx) error { return tx.PendReserve(ctx, int64(i+1), sku, 1) }); err != nil {
			t.Fatal(err)
		}
	}
	var upTo int64
	if err := db.QueryRowContext(ctx, `SELECT MAX(id) FROM stock_pending`).Scan(&upTo); err != nil {
		t.Fatal(err)
	}
	// 之后队尾一直有没提交的插入。
	for w := range writers {
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				_ = s.InTx(ctx, func(tx *Tx) error {
					if err := tx.PendReserve(ctx, int64(1000+w*100000+i), sku, 1); err != nil {
						return err
					}
					time.Sleep(hold)
					return nil
				})
			}
		})
	}
	time.Sleep(10 * hold)

	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	d, err := lockPendingOfSKU(qctx, tx, sku, upTo)
	if err != nil {
		t.Fatalf("lockPendingOfSKU with writers at the tail: %v (want it to stop at the bound, not wait for the writers)", err)
	}
	if len(d.ids) != 50 || d.reserved != 50 || d.available != -50 {
		t.Errorf("locked %d rows, reserved %+d, available %+d; want the 50 rows up to the bound", len(d.ids), d.reserved, d.available)
	}
}
