package store_test

import (
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/idgen"
	"github.com/palemoky/oppenheimer/pkg/sharding"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/order"
	"github.com/palemoky/oppenheimer/services/order/internal/store"
)

type fixture struct {
	dbs    []*sql.DB
	router *sharding.Router
	store  *store.Store
	ids    *idgen.Generator
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	router, err := sharding.New(sharding.OrderLayout(2))
	if err != nil {
		t.Fatal(err)
	}
	dbs := make([]*sql.DB, router.DBs())
	for i := range dbs {
		dbs[i] = testdb.NewTemplate(t, order.Migrations, order.MigrationsDir, order.MigrationData{Slots: router.SlotsOf(i)})
	}
	st, err := store.New(dbs, router)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := idgen.New(0)
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{dbs: dbs, router: router, store: st, ids: ids}
}

func (f *fixture) newOrder(t *testing.T, userID int64, key string) *store.Order {
	t.Helper()
	id, err := f.ids.Next(userID)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	return &store.Order{
		OrderID:        id,
		UserID:         userID,
		Status:         orderv1.OrderStatus_ORDER_STATUS_CREATING,
		Currency:       "CNY",
		IdempotencyKey: key,
		RequestHash:    make([]byte, 32),
		ExpireAt:       now.Add(15 * time.Minute),
		CreatedAt:      now,
		UpdatedAt:      now,
		Items:          []store.Item{{SKUID: 1, Quantity: 1}},
	}
}

// rows 返回 slot 上 base 表里 order_id 为 orderID 的行数。
func (f *fixture) rows(t *testing.T, base string, slot int, orderID int64) int {
	t.Helper()
	var n int
	q := "SELECT COUNT(*) FROM " + sharding.Table(base, slot) + " WHERE order_id = ?"
	if err := f.dbs[f.router.DB(slot)].QueryRowContext(t.Context(), q, orderID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestNewValidatesDatabases(t *testing.T) {
	t.Parallel()
	router, err := sharding.New(sharding.OrderLayout(2))
	if err != nil {
		t.Fatal(err)
	}
	db := &sql.DB{}
	for name, dbs := range map[string][]*sql.DB{
		"too few":  {db},
		"too many": {db, db, db},
		"nil db":   {db, nil},
	} {
		if _, err := store.New(dbs, router); err == nil {
			t.Errorf("%s: New succeeded, want error", name)
		}
	}
	if _, err := store.New([]*sql.DB{db, db}, nil); err == nil {
		t.Error("nil router: New succeeded, want error")
	}
}

// 订单写进按用户算出的那个 slot 的表，其他 slot 的表里没有；按订单号和按幂等键都能读到。
func TestInsertOrderGoesToUserSlotOnly(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	for user := int64(1); user <= 16; user++ {
		o := f.newOrder(t, user, "k")
		if err := f.store.InsertOrder(t.Context(), o); err != nil {
			t.Fatalf("insert order of user %d: %v", user, err)
		}
		want := f.router.ForUser(user)
		for slot := range f.router.Slots() {
			wantRows := 0
			if slot == want {
				wantRows = 1
			}
			for _, base := range []string{"orders", "order_items"} {
				if n := f.rows(t, base, slot, o.OrderID); n != wantRows {
					t.Errorf("user %d: %s rows = %d, want %d", user, sharding.Table(base, slot), n, wantRows)
				}
			}
		}
		got, err := f.store.GetOrder(t.Context(), o.OrderID)
		if err != nil || got.UserID != user {
			t.Fatalf("GetOrder(%d) = %+v, %v", o.OrderID, got, err)
		}
		byKey, err := f.store.GetOrderByIdempotencyKey(t.Context(), user, "k")
		if err != nil || byKey.OrderID != o.OrderID {
			t.Fatalf("GetOrderByIdempotencyKey(%d) = %+v, %v", user, byKey, err)
		}
	}
}

// 订单号的基因和 user_id 不在同一个 slot：插入失败，什么都不写。
func TestInsertOrderRejectsGeneMismatch(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	o := f.newOrder(t, 1, "k")
	o.UserID = 2
	if err := f.store.InsertOrder(t.Context(), o); !errors.Is(err, store.ErrWrongShard) {
		t.Fatalf("InsertOrder = %v, want ErrWrongShard", err)
	}
	for slot := range f.router.Slots() {
		if n := f.rows(t, "orders", slot, o.OrderID); n != 0 {
			t.Errorf("%s has %d rows of the rejected order", sharding.Table("orders", slot), n)
		}
	}
}

// 事务绑定在一个 slot 上，操作别的 slot 的订单报错。两个订单分别在同库的不同 slot、不同库。
func TestTxRejectsOrderOfAnotherSlot(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	a := f.newOrder(t, 1, "a")     // slot 1，库 1
	same := f.newOrder(t, 3, "b")  // slot 3，库 1
	other := f.newOrder(t, 2, "c") // slot 2，库 0
	for _, o := range []*store.Order{a, same, other} {
		if err := f.store.InsertOrder(t.Context(), o); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC()
	for _, foreign := range []*store.Order{same, other} {
		ops := map[string]func(tx *store.Tx) error{
			"LockOrder": func(tx *store.Tx) error { _, err := tx.LockOrder(t.Context(), foreign.OrderID); return err },
			"MarkPaid":  func(tx *store.Tx) error { _, err := tx.MarkPaid(t.Context(), foreign.OrderID, 1, now); return err },
			"MarkCreateFailed": func(tx *store.Tx) error {
				_, err := tx.MarkCreateFailed(t.Context(), foreign.OrderID, "x", now)
				return err
			},
			"Cancel": func(tx *store.Tx) error {
				_, err := tx.Cancel(t.Context(), foreign.OrderID, foreign.UserID, now)
				return err
			},
			"CloseExpired": func(tx *store.Tx) error { _, err := tx.CloseExpired(t.Context(), foreign.OrderID, now); return err },
			"InsertPaymentResult": func(tx *store.Tx) error {
				return tx.InsertPaymentResult(t.Context(), &store.PaymentResult{PaymentID: 1, OrderID: foreign.OrderID}, now)
			},
		}
		for name, op := range ops {
			err := f.store.InTx(t.Context(), a.OrderID, func(tx *store.Tx) error {
				if tx.Slot() != f.router.ForOrder(a.OrderID) {
					t.Errorf("tx slot = %d, want %d", tx.Slot(), f.router.ForOrder(a.OrderID))
				}
				return op(tx)
			})
			if !errors.Is(err, store.ErrWrongShard) {
				t.Errorf("%s on order in slot %d from tx on slot %d: err = %v, want ErrWrongShard",
					name, f.router.ForOrder(foreign.OrderID), f.router.ForOrder(a.OrderID), err)
			}
		}
		// 被拒绝的操作什么都没改。
		got, err := f.store.GetOrder(t.Context(), foreign.OrderID)
		if err != nil || got.Status != orderv1.OrderStatus_ORDER_STATUS_CREATING {
			t.Errorf("foreign order after rejected ops = %+v, %v", got, err)
		}
	}

	// 对照：本 slot 的订单照常操作。
	err := f.store.InTx(t.Context(), a.OrderID, func(tx *store.Tx) error {
		ok, err := tx.MarkCreateFailed(t.Context(), a.OrderID, "x", now)
		if err == nil && !ok {
			err = errors.New("mark failed affected no rows")
		}
		return err
	})
	if err != nil {
		t.Fatalf("own-slot op: %v", err)
	}
}

// 后台扫描按 slot 进行，每个 slot 只返回自己的订单；越界的 slot 报错。
func TestListBySlot(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	for user := int64(1); user <= 16; user++ {
		if err := f.store.InsertOrder(t.Context(), f.newOrder(t, user, "k")); err != nil {
			t.Fatal(err)
		}
	}
	later := time.Date(2026, 6, 2, 0, 0, 0, 0, time.UTC)
	for slot := range f.router.Slots() {
		refs, err := f.store.ListStaleCreating(t.Context(), slot, later, 100, store.Primary)
		if err != nil {
			t.Fatal(err)
		}
		if len(refs) != 2 {
			t.Errorf("slot %d: %d stale orders, want 2", slot, len(refs))
		}
		for _, r := range refs {
			if f.router.ForOrder(r.OrderID) != slot || f.router.ForUser(r.UserID) != slot {
				t.Errorf("slot %d returned order %d of user %d", slot, r.OrderID, r.UserID)
			}
		}
		if _, err := f.store.ListExpired(t.Context(), slot, later, 100, store.Primary); err != nil {
			t.Fatal(err)
		}
	}
	for _, slot := range []int{-1, f.router.Slots()} {
		if _, err := f.store.ListExpired(t.Context(), slot, later, 1, store.Primary); !errors.Is(err, store.ErrWrongShard) {
			t.Errorf("ListExpired(slot %d) = %v, want ErrWrongShard", slot, err)
		}
		if _, err := f.store.ListStaleCreating(t.Context(), slot, later, 1, store.Primary); !errors.Is(err, store.ErrWrongShard) {
			t.Errorf("ListStaleCreating(slot %d) = %v, want ErrWrongShard", slot, err)
		}
	}
}

// 更新 orders 的每条语句都要给 version 加一：CDC 的下游只接受版本更高的行映像，
// 漏掉的那次变更会被当成重复的旧映像丢掉（ADR-0014）。这里走一遍全部五种状态变更。
func TestEveryOrderUpdateBumpsVersion(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	now := time.Date(2026, 6, 1, 12, 0, 1, 0, time.UTC)
	version := func(t *testing.T, id int64) int64 {
		t.Helper()
		o, err := f.store.GetOrder(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		return o.Version
	}
	// insert 落一个 CREATING 的订单；pending 再把它推到 PENDING_PAYMENT。
	insert := func(t *testing.T, key string) *store.Order {
		t.Helper()
		o := f.newOrder(t, 1, key)
		if err := f.store.InsertOrder(t.Context(), o); err != nil {
			t.Fatal(err)
		}
		if v := version(t, o.OrderID); v != 0 {
			t.Fatalf("version after insert = %d, want 0", v)
		}
		return o
	}
	pending := func(t *testing.T, key string) *store.Order {
		t.Helper()
		o := insert(t, key)
		if ok, err := f.store.MarkReserved(t.Context(), o.OrderID, store.Reserved{MerchantID: 7, Total: 100, Currency: "CNY", Items: o.Items}, now); err != nil || !ok {
			t.Fatalf("MarkReserved = %v, %v", ok, err)
		}
		if v := version(t, o.OrderID); v != 1 {
			t.Fatalf("version after MarkReserved = %d, want 1", v)
		}
		return o
	}
	inTx := func(t *testing.T, o *store.Order, want int64, fn func(tx *store.Tx) (bool, error)) {
		t.Helper()
		err := f.store.InTx(t.Context(), o.OrderID, func(tx *store.Tx) error {
			ok, err := fn(tx)
			if err == nil && !ok {
				err = errors.New("update did not apply")
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if v := version(t, o.OrderID); v != want {
			t.Errorf("version = %d, want %d", v, want)
		}
	}

	t.Run("MarkReserved records the merchant", func(t *testing.T) {
		o := pending(t, "reserved")
		got, err := f.store.GetOrder(t.Context(), o.OrderID)
		if err != nil || got.MerchantID != 7 {
			t.Errorf("merchant_id = %d, %v; want 7", got.MerchantID, err)
		}
	})
	// 带券的订单：券号落库时写入，优惠和各行的分摊在 MarkReserved 时写入，读出来原样；事务里读得到券号。
	t.Run("coupon and discount round trip", func(t *testing.T) {
		o := f.newOrder(t, 1, "coupon")
		o.UserCouponID = 7001
		o.Items = []store.Item{{SKUID: 1, Quantity: 2}, {SKUID: 2, Quantity: 1}}
		if err := f.store.InsertOrder(t.Context(), o); err != nil {
			t.Fatal(err)
		}
		got, err := f.store.GetOrder(t.Context(), o.OrderID)
		if err != nil || got.UserCouponID != 7001 || got.DiscountAmount != 0 {
			t.Fatalf("after insert coupon=%d discount=%d err=%v; want 7001, 0", got.UserCouponID, got.DiscountAmount, err)
		}
		priced := []store.Item{{SKUID: 1, Quantity: 2, UnitPrice: 100, Discount: 45}, {SKUID: 2, Quantity: 1, UnitPrice: 250, Discount: 55}}
		if ok, err := f.store.MarkReserved(t.Context(), o.OrderID,
			store.Reserved{MerchantID: 7, Total: 350, Discount: 100, Currency: "CNY", Items: priced}, now); err != nil || !ok {
			t.Fatalf("MarkReserved = %v, %v", ok, err)
		}
		got, err = f.store.GetOrder(t.Context(), o.OrderID)
		if err != nil {
			t.Fatal(err)
		}
		if got.TotalAmount != 350 || got.DiscountAmount != 100 || got.UserCouponID != 7001 || !slices.Equal(got.Items, priced) {
			t.Fatalf("after MarkReserved: total=%d discount=%d coupon=%d items=%+v", got.TotalAmount, got.DiscountAmount, got.UserCouponID, got.Items)
		}
		if err := f.store.InTx(t.Context(), o.OrderID, func(tx *store.Tx) error {
			ids, err := tx.CouponIDs(t.Context(), o.OrderID)
			if err != nil || !slices.Equal(ids, []int64{7001}) {
				return fmt.Errorf("Tx.CouponIDs = %v, %w; want [7001]", ids, err)
			}
			locked, err := tx.LockOrder(t.Context(), o.OrderID)
			if err != nil || locked.UserCouponID != 7001 || locked.DiscountAmount != 100 {
				return fmt.Errorf("LockOrder coupon=%d discount=%d err=%w", locked.UserCouponID, locked.DiscountAmount, err)
			}
			if _, err := tx.CouponIDs(t.Context(), o.OrderID+64); !errors.Is(err, store.ErrNotFound) {
				return fmt.Errorf("Tx.CouponIDs of a missing order: %w, want ErrNotFound", err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	// 两张券：落库时只有券号，MarkReserved 之后是计算的先后和各自的优惠；事务里读到的券号从小到大。
	// 上面那个用例不写 coupons 列（旧版本写的行就是那样），读出来是 user_coupon_id 那一张、优惠是合计。
	t.Run("two coupons round trip", func(t *testing.T) {
		o := f.newOrder(t, 1, "two coupons")
		o.UserCouponID = 7001
		o.Coupons = []store.OrderCoupon{{ID: 7001}, {ID: 7002}}
		o.Items = []store.Item{{SKUID: 1, Quantity: 2}}
		if err := f.store.InsertOrder(t.Context(), o); err != nil {
			t.Fatal(err)
		}
		got, err := f.store.GetOrder(t.Context(), o.OrderID)
		if err != nil || got.UserCouponID != 7001 || !slices.Equal(got.Coupons, o.Coupons) {
			t.Fatalf("after insert coupon=%d coupons=%+v err=%v", got.UserCouponID, got.Coupons, err)
		}
		locked := []store.OrderCoupon{{ID: 7002, Discount: 30}, {ID: 7001, Discount: 70}}
		priced := []store.Item{{SKUID: 1, Quantity: 2, UnitPrice: 100, Discount: 100}}
		if ok, err := f.store.MarkReserved(t.Context(), o.OrderID,
			store.Reserved{MerchantID: 7, Total: 100, Discount: 100, Currency: "CNY", Coupons: locked, Items: priced}, now); err != nil || !ok {
			t.Fatalf("MarkReserved = %v, %v", ok, err)
		}
		got, err = f.store.GetOrder(t.Context(), o.OrderID)
		if err != nil || got.DiscountAmount != 100 || !slices.Equal(got.Coupons, locked) {
			t.Fatalf("after MarkReserved discount=%d coupons=%+v err=%v", got.DiscountAmount, got.Coupons, err)
		}
		if err := f.store.InTx(t.Context(), o.OrderID, func(tx *store.Tx) error {
			ids, err := tx.CouponIDs(t.Context(), o.OrderID)
			if err != nil || !slices.Equal(ids, []int64{7001, 7002}) {
				return fmt.Errorf("Tx.CouponIDs = %v, %w; want [7001 7002]", ids, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("order without a coupon has no coupons", func(t *testing.T) {
		o := pending(t, "no coupons")
		got, err := f.store.GetOrder(t.Context(), o.OrderID)
		if err != nil || len(got.Coupons) != 0 {
			t.Fatalf("coupons=%+v err=%v; want none", got.Coupons, err)
		}
		if err := f.store.InTx(t.Context(), o.OrderID, func(tx *store.Tx) error {
			ids, err := tx.CouponIDs(t.Context(), o.OrderID)
			if err != nil || len(ids) != 0 {
				return fmt.Errorf("Tx.CouponIDs = %v, %w; want none", ids, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("order without a coupon reads zero", func(t *testing.T) {
		o := pending(t, "plain")
		got, err := f.store.GetOrder(t.Context(), o.OrderID)
		if err != nil || got.UserCouponID != 0 || got.DiscountAmount != 0 || got.Items[0].Discount != 0 {
			t.Fatalf("coupon=%d discount=%d item=%+v err=%v; want zeros", got.UserCouponID, got.DiscountAmount, got.Items, err)
		}
	})
	t.Run("MarkCreateFailed", func(t *testing.T) {
		o := insert(t, "failed")
		inTx(t, o, 1, func(tx *store.Tx) (bool, error) { return tx.MarkCreateFailed(t.Context(), o.OrderID, "X", now) })
	})
	t.Run("MarkPaid", func(t *testing.T) {
		o := pending(t, "paid")
		inTx(t, o, 2, func(tx *store.Tx) (bool, error) { return tx.MarkPaid(t.Context(), o.OrderID, 99, now) })
	})
	t.Run("Cancel", func(t *testing.T) {
		o := pending(t, "cancelled")
		inTx(t, o, 2, func(tx *store.Tx) (bool, error) { return tx.Cancel(t.Context(), o.OrderID, o.UserID, now) })
	})
	t.Run("CloseExpired", func(t *testing.T) {
		o := pending(t, "closed")
		inTx(t, o, 2, func(tx *store.Tx) (bool, error) {
			return tx.CloseExpired(t.Context(), o.OrderID, o.ExpireAt.Add(time.Second))
		})
	})
	// 条件不满足的更新不改行，版本也不动。
	t.Run("rejected update leaves the version alone", func(t *testing.T) {
		o := pending(t, "noop")
		if ok, err := f.store.MarkReserved(t.Context(), o.OrderID, store.Reserved{MerchantID: 8, Total: 1, Currency: "CNY", Items: o.Items}, now); err != nil || ok {
			t.Fatalf("second MarkReserved = %v, %v; want false, nil", ok, err)
		}
		if v := version(t, o.OrderID); v != 1 {
			t.Errorf("version = %d, want 1", v)
		}
	})
}
