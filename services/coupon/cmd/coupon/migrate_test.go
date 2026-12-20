package main

import (
	"bytes"
	"database/sql"
	"encoding/json/v2"
	"strings"
	"testing"

	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// legacyFixture 在全局库里造一份分片之前的数据：一个批次（总量 5，已领 3），三个用户各一张券；
// 用户 7 的券被一笔已支付的订单用掉，并且退过一次款；用户 8 的券被一笔订单锁着；用户 9 的券闲着。
// 另有一条先到的 Release 留下的标记（没有用户、没有券）。券号、订单号的基因都和用户一样。
type legacyFixture struct {
	coupons [3]int64 // 用户 7、8、9 的券
	orders  [3]int64 // 用户 7 的已支付订单、用户 8 的锁着的订单、用户 9 的只有标记的订单
}

func seedLegacy(t *testing.T, global *sql.DB) legacyFixture {
	t.Helper()
	f := legacyFixture{
		coupons: [3]int64{100<<8 | 7, 101<<8 | 8, 102<<8 | 9},
		orders:  [3]int64{200<<8 | 7, 201<<8 | 8, 202<<8 | 9},
	}
	exec := func(query string, args ...any) {
		t.Helper()
		testdb.MustExec(t, global, query, args...)
	}
	exec(`INSERT INTO coupon_template (template_id, title, kind, face_value, scope, valid_from, valid_until)
	      VALUES (1, 't', 3, 2000, 1, NOW(6) - INTERVAL 1 DAY, NOW(6) + INTERVAL 30 DAY)`)
	exec(`INSERT INTO coupon_batch (batch_id, template_id, total, claimed, per_user_limit, claim_from, claim_until)
	      VALUES (1, 1, 5, 3, 1, NOW(6) - INTERVAL 1 DAY, NOW(6) + INTERVAL 1 DAY)`)
	for i, user := range []int64{7, 8, 9} {
		exec(`INSERT INTO user_batch_claim (user_id, batch_id, claimed) VALUES (?, 1, 1)`, user)
		status, order := 1, int64(0)
		switch i {
		case 0:
			status, order = 3, f.orders[0]
		case 1:
			status, order = 2, f.orders[1]
		}
		exec(`INSERT INTO user_coupon (user_coupon_id, user_id, batch_id, template_id, status, order_id, valid_from, valid_until, claim_key, version, remind_at)
		      VALUES (?, ?, 1, 1, ?, ?, NOW(6) - INTERVAL 1 DAY, NOW(6) + INTERVAL 30 DAY, ?, ?, NOW(6) + INTERVAL 29 DAY)`,
			f.coupons[i], user, status, order, "key-"+string(rune('a'+i)), i)
		exec(`INSERT INTO coupon_flow (user_coupon_id, user_id, action) VALUES (?, ?, 1)`, f.coupons[i], user)
	}
	lines := `[{"sku_id":1,"discount":1500},{"sku_id":2,"discount":500}]`
	hash := bytes.Repeat([]byte{0xab, 0x00, 0xff}, 11)[:32] // 带 0 字节和非 UTF-8 的字节：二进制的列要原样过去
	exec(`INSERT INTO coupon_lock (order_id, user_id, user_coupon_id, status, discount, currency, line_discounts, request_hash)
	      VALUES (?, 7, ?, 2, 2000, 'CNY', ?, ?)`, f.orders[0], f.coupons[0], lines, hash)
	exec(`INSERT INTO coupon_lock_item (order_id, user_coupon_id, seq, discount, line_discounts) VALUES (?, ?, 0, 2000, ?)`,
		f.orders[0], f.coupons[0], lines)
	exec(`INSERT INTO coupon_refund (refund_id, user_coupon_id, sku_id, order_id, amount) VALUES (71, ?, 1, ?, 750)`, f.coupons[0], f.orders[0])
	exec(`INSERT INTO coupon_flow (user_coupon_id, user_id, action, order_id) VALUES (?, 7, 2, ?), (?, 7, 3, ?)`,
		f.coupons[0], f.orders[0], f.coupons[0], f.orders[0])
	exec(`INSERT INTO coupon_lock (order_id, user_id, user_coupon_id, status, discount, currency, line_discounts, request_hash)
	      VALUES (?, 8, ?, 1, 2000, 'CNY', ?, ?)`, f.orders[1], f.coupons[1], lines, hash)
	exec(`INSERT INTO coupon_lock_item (order_id, user_coupon_id, seq, discount, line_discounts) VALUES (?, ?, 0, 2000, ?)`,
		f.orders[1], f.coupons[1], lines)
	exec(`INSERT INTO coupon_lock (order_id, status) VALUES (?, 3)`, f.orders[2])
	return f
}

// migrated 跑一次 migrate-shards，返回它打印的结果。
func runMigrate(t *testing.T, cfg config, args ...string) (migrateResult, error) {
	t.Helper()
	var out bytes.Buffer
	if err := runAdmin(t.Context(), cfg, append([]string{"migrate-shards"}, args...), &out); err != nil {
		return migrateResult{}, err
	}
	var res migrateResult
	if err := json.Unmarshal(out.Bytes(), &res); err != nil {
		t.Fatalf("output is not JSON: %q", out.String())
	}
	return res, nil
}

// prepare 建三个空库、跑迁移（这是搬迁之前“新版本的迁移先跑”那一步），再造旧数据。
func prepareLegacy(t *testing.T) (config, *sql.DB, []*sql.DB, *store.Store, legacyFixture) {
	t.Helper()
	cfg, global, shards := emptyDatabases(t)
	dbs, err := openDatabases(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	dbs.Close()
	st, err := store.New(global, shards)
	if err != nil {
		t.Fatal(err)
	}
	return cfg, global, shards, st, seedLegacy(t, global)
}

// 搬一次：每一行都到了按用户算出的 slot，内容原样；配额账和搬过去的数据一致，没领的库存留在全局；
// 旧表改了名；再跑一次什么都不做。
func TestMigrateShards(t *testing.T) {
	cfg, global, _, st, f := prepareLegacy(t)
	ctx := t.Context()

	res, err := runMigrate(t, cfg)
	if err != nil {
		t.Fatal(err)
	}
	wantRows := map[string]int{
		"user_batch_claim": 3, "user_coupon": 3, "coupon_lock": 3, "coupon_lock_item": 2, "coupon_refund": 1, "coupon_flow": 5,
	}
	for table, want := range wantRows {
		if res.Rows[table] != want {
			t.Errorf("moved %d rows of %s, want %d", res.Rows[table], table, want)
		}
	}
	if res.Batches["1"] != 3 || len(res.ClaimedMismatch) != 0 || res.AlreadyMigrated {
		t.Errorf("result = %+v", res)
	}

	// 券：状态、订单号原样。
	for i, user := range []int64{7, 8, 9} {
		c, found, err := st.GetUserCoupon(ctx, user, f.coupons[i])
		if err != nil || !found {
			t.Fatalf("coupon of user %d: found %v, err %v", user, found, err)
		}
		wantStatus := []store.CouponStatus{store.CouponRedeemed, store.CouponLocked, store.CouponAvailable}[i]
		wantOrder := []int64{f.orders[0], f.orders[1], 0}[i]
		if c.Status != wantStatus || c.OrderID != wantOrder || c.ClaimKey != "key-"+string(rune('a'+i)) {
			t.Errorf("coupon of user %d: %+v", user, c)
		}
	}
	// 锁定记录：JSON 的列和二进制的列都原样。
	l, found, err := st.GetLock(ctx, f.orders[0])
	if err != nil || !found || l.Status != store.LockRedeemed || l.Discount != 2000 || len(l.Lines) != 2 || l.Lines[0].Discount != 1500 {
		t.Errorf("lock of the paid order: %+v, found %v, err %v", l, found, err)
	}
	if want := bytes.Repeat([]byte{0xab, 0x00, 0xff}, 11)[:32]; !bytes.Equal(l.RequestHash, want) {
		t.Errorf("request hash = %x, want %x", l.RequestHash, want)
	}
	if items, err := st.GetLockItems(ctx, f.orders[1]); err != nil || len(items) != 1 || items[0].UserCouponID != f.coupons[1] {
		t.Errorf("lock items of the locked order: %+v, err %v", items, err)
	}
	if marker, found, err := st.GetLock(ctx, f.orders[2]); err != nil || !found || marker.Status != store.LockReleased || marker.UserCouponID != 0 {
		t.Errorf("release marker: %+v, found %v, err %v", marker, found, err)
	}
	if shares, err := st.ListRefundShares(ctx, f.orders[0]); err != nil || len(shares) != 1 || shares[0].Amount != 750 {
		t.Errorf("refund shares: %+v, err %v", shares, err)
	}

	// 配额账：三个 slot 各一张，quota 等于 claimed；全局 allocated 是 3，总量 5 里的另外 2 张还没分出去。
	b, _, err := st.GetBatch(ctx, 1)
	if err != nil || b.Allocated != 3 {
		t.Errorf("batch: %+v, err %v; want allocated 3", b, err)
	}
	for slot := range st.Slots() {
		want := int64(0)
		if slot == 7 || slot == 0 || slot == 1 { // 用户 7、8、9
			want = 1
		}
		q, _, err := st.GetSlotQuota(ctx, slot, 1)
		if err != nil {
			t.Fatal(err)
		}
		global, err := st.GlobalSlotQuota(ctx, 1, slot)
		if err != nil {
			t.Fatal(err)
		}
		if q.Quota != want || q.Claimed != want || global != want {
			t.Errorf("slot %d: quota %d claimed %d in the shard, %d in the global db; want %d", slot, q.Quota, q.Claimed, global, want)
		}
	}

	// 围栏：旧表都改了名，按旧名字读写只会报“表不存在”。
	for _, name := range fenceTables() {
		if _, err := global.ExecContext(ctx, `SELECT 1 FROM `+name+` LIMIT 1`); err == nil || !strings.Contains(err.Error(), "1146") {
			t.Errorf("legacy table %s is still readable (err %v)", name, err)
		}
		var n int
		if err := global.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+movedPrefix+name).Scan(&n); err != nil {
			t.Errorf("%s%s: %v", movedPrefix, name, err)
		}
	}

	// 再跑一次：认出已经搬过，什么都不做。
	again, err := runMigrate(t, cfg)
	if err != nil || !again.AlreadyMigrated {
		t.Errorf("second run: %+v, err %v", again, err)
	}
	if n, err := st.CountBatchCoupons(ctx, 1); err != nil || n != 3 {
		t.Errorf("after the second run the batch has %d coupons, err %v", n, err)
	}
}

// 分片库里已经有数据时拒绝，旧表不动；带 -truncate 重跑成功，结果和干净地跑一次一样。
func TestMigrateShardsRefusesNonEmptyTargets(t *testing.T) {
	cfg, global, shards, st, f := prepareLegacy(t)
	ctx := t.Context()
	// 上一次停在半路留下的一行（slot 7 在 1 号库）。
	testdb.MustExec(t, shards[1], `INSERT INTO coupon_flow_7 (user_coupon_id, user_id, action) VALUES (1, 7, 1)`)

	if _, err := runMigrate(t, cfg); err == nil || !strings.Contains(err.Error(), "-truncate") {
		t.Fatalf("err = %v, want a refusal that mentions -truncate", err)
	}
	var n int
	if err := global.QueryRowContext(ctx, `SELECT COUNT(*) FROM user_coupon`).Scan(&n); err != nil || n != 3 {
		t.Fatalf("legacy user_coupon after the refusal: %d rows, err %v", n, err)
	}
	if _, found, err := st.GetUserCoupon(ctx, 7, f.coupons[0]); err != nil || found {
		t.Fatalf("a coupon was copied by the refused run: found %v, err %v", found, err)
	}

	res, err := runMigrate(t, cfg, "-truncate")
	if err != nil || res.Rows["user_coupon"] != 3 || res.Rows["coupon_flow"] != 5 {
		t.Fatalf("with -truncate: %+v, err %v", res, err)
	}
	if err := shards[1].QueryRowContext(ctx, `SELECT COUNT(*) FROM coupon_flow_7`).Scan(&n); err != nil || n != 3 {
		t.Errorf("coupon_flow_7 has %d rows, err %v; want user 7's three", n, err)
	}
}

// 旧的 outbox 里还有没发出去的消息时拒绝：改名之后没有人再发它们。
func TestMigrateShardsRefusesPendingOutbox(t *testing.T) {
	cfg, global, _, _, _ := prepareLegacy(t)
	testdb.MustExec(t, global, `INSERT INTO outbox (topic, msg_key, payload) VALUES ('t', 'k', 'v')`)
	if _, err := runMigrate(t, cfg); err == nil || !strings.Contains(err.Error(), "outbox") {
		t.Fatalf("err = %v, want a refusal about the outbox", err)
	}
}

// 旧的 claimed 和实际张数对不上时照搬，并在结果里报出来；allocated 按实际张数。
func TestMigrateShardsReportsClaimedMismatch(t *testing.T) {
	cfg, global, _, st, _ := prepareLegacy(t)
	testdb.MustExec(t, global, `UPDATE coupon_batch SET claimed = 4 WHERE batch_id = 1`)
	res, err := runMigrate(t, cfg)
	if err != nil || len(res.ClaimedMismatch) != 1 {
		t.Fatalf("%+v, err %v; want one mismatch reported", res, err)
	}
	if b, _, err := st.GetBatch(t.Context(), 1); err != nil || b.Allocated != 3 {
		t.Errorf("batch: %+v, err %v; want allocated 3", b, err)
	}
}
