package recon

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/pkg/idgen"
	"github.com/palemoky/oppenheimer/pkg/sharding"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/coupon"
)

const (
	lockLocked, lockRedeemed, lockReleased = 1, 2, 3
	lockReturned                           = 4
	ucAvailable, ucLocked, ucRedeemed      = 1, 2, 3

	couponTestBatch = 1
	couponTestLimit = 3
)

// couponFix 是一套真实结构的券库（全局库加 2 个分片库，设计文档 8b（四）第 3 节），加上“让一笔订单占着一张券”这个动作。
// 这里不能直接用券服务的代码（在另一个模块的 internal 里），写的是它留下的那几行。
//
// 用户号、订单号、券号的低 6 位是同一个基因，所以它们落在同一个 slot：券号由 couponID 按用户的基因造。
type couponFix struct {
	f      *fixture
	global *sql.DB
	shards []*sql.DB
	r      *sharding.Router
	next   int64
}

func newCouponFix(t *testing.T, f *fixture) *couponFix {
	t.Helper()
	r, err := sharding.New(sharding.CouponLayout(2))
	if err != nil {
		t.Fatal(err)
	}
	c := &couponFix{f: f, r: r, global: testdb.New(t, coupon.Migrations, coupon.MigrationsDir)}
	f.topo.Coupon = &DB{Name: "coupon", Conn: c.global}
	f.topo.CouponShards = nil
	for i := range 2 {
		db := testdb.NewTemplate(t, coupon.ShardMigrations, coupon.ShardMigrationsDir, coupon.ShardMigrationData{Slots: r.SlotsOf(i)})
		c.shards = append(c.shards, db)
		f.topo.CouponShards = append(f.topo.CouponShards, &DB{Name: fmt.Sprintf("coupon_%d", i), Conn: db})
	}
	return c
}

// slotTables 匹配分片库里按 slot 拆的表名（不匹配 user_coupon_id 这样以表名开头的列名）。
var slotTables = regexp.MustCompile(`\b(coupon_lock_item|coupon_lock|user_coupon|user_batch_claim|batch_quota|coupon_refund|coupon_flow)\b`)

// slotSQL 把 q 里的表名换成 slot 上的表名。
func slotSQL(q string, slot int) string {
	return slotTables.ReplaceAllStringFunc(q, func(base string) string { return sharding.Table(base, slot) })
}

// shardOf 返回 slot 所在的分片库。
func (c *couponFix) shardOf(slot int) *sql.DB { return c.shards[c.r.DB(slot)] }

// execOn 在 id（用户号、订单号或券号，三者的基因相同）所在的 slot 上执行 q，q 里的表名写不带 slot 号的。
func (c *couponFix) execOn(ctx context.Context, id int64, q string, args ...any) error {
	slot := c.r.ForOrder(id)
	_, err := c.shardOf(slot).ExecContext(ctx, slotSQL(q, slot), args...)
	return err
}

// at 和 execOn 一样，出错时测试失败。
func (c *couponFix) at(id int64, q string, args ...any) {
	c.f.t.Helper()
	if err := c.execOn(c.f.t.Context(), id, q, args...); err != nil {
		c.f.t.Fatalf("%s: %v", q, err)
	}
}

// on 和 at 一样，按 q 的最后一个参数（订单号或券号）定位 slot。
func (c *couponFix) on(q string, args ...any) {
	c.f.t.Helper()
	c.at(args[len(args)-1].(int64), q, args...)
}

// onSlot 在 slot 上执行 q。
func (c *couponFix) onSlot(slot int, q string, args ...any) {
	c.f.t.Helper()
	c.f.exec(c.shardOf(slot), slotSQL(q, slot), args...)
}

// couponID 造一张属于 user 的券号：低 6 位是用户的基因。
func couponID(n, user int64) int64 { return n<<6 | idgen.GeneOf(user) }

// held 是 seed 造出来的、占着券的订单。
type held struct {
	pending, paid, cold []*testOrder
	coupon              map[int64]int64 // 订单号 → 券号
}

func (h *held) all() []*testOrder {
	return append(append(append([]*testOrder{}, h.pending...), h.paid...), h.cold...)
}

// clear 清空券库，建一个模板和一个批次（总量 1000，每人 3 张，全部分给 8 个 slot，每个 125）。fixture 的 reset 不认识券库。
func (c *couponFix) clear() {
	c.f.t.Helper()
	for _, tb := range []string{"coupon_batch_slot", "coupon_batch", "coupon_template"} {
		c.f.exec(c.global, "DELETE FROM "+tb)
	}
	for slot := range c.r.Slots() {
		for _, tb := range []string{"coupon_flow", "coupon_refund", "coupon_lock_item", "coupon_lock", "user_coupon", "user_batch_claim", "batch_quota"} {
			c.onSlot(slot, "DELETE FROM "+tb)
		}
	}
	c.f.exec(c.global, "INSERT INTO coupon_template (template_id, title, kind, face_value, scope, valid_days) VALUES (1, 't', 3, 100, 1, 30)")
	c.addBatch(couponTestBatch, 1000, couponTestLimit, 125)
	c.next = 0
}

// addBatch 建一个批次，每个 slot 分到 perSlot 份配额：全局库的 allocated、coupon_batch_slot 和分片库的 batch_quota 三处一致。
func (c *couponFix) addBatch(batch, total, limit, perSlot int64) {
	c.f.t.Helper()
	slots := int64(c.r.Slots())
	c.f.exec(c.global, `INSERT INTO coupon_batch (batch_id, template_id, total, allocated, per_user_limit, claim_from, claim_until)
		VALUES (?, 1, ?, ?, ?, '2020-01-01', '2040-01-01')`, batch, total, perSlot*slots, limit)
	for slot := range c.r.Slots() {
		c.f.exec(c.global, "INSERT INTO coupon_batch_slot (batch_id, slot, quota) VALUES (?, ?, ?)", batch, slot, perSlot)
		c.onSlot(slot, "INSERT INTO batch_quota (batch_id, quota) VALUES (?, ?)", batch, perSlot)
	}
}

// claim 给用户在默认的批次里领一张券，返回券号。
func (c *couponFix) claim(user int64) int64 { return c.claimIn(couponTestBatch, user) }

// claimIn 给用户在 batch 里领一张券（本 slot 的三处计数一起动：券、用户的已领数、配额行的已领数），返回券号。
func (c *couponFix) claimIn(batch, user int64) int64 {
	c.f.t.Helper()
	c.next++
	id := couponID(900000+c.next, user)
	c.insertCoupon(id, user, batch, "k"+strconv.FormatInt(id, 10))
	c.at(user, `INSERT INTO user_batch_claim (user_id, batch_id, claimed) VALUES (?, ?, 1)
		ON DUPLICATE KEY UPDATE claimed = claimed + 1`, user, batch)
	c.at(user, "UPDATE batch_quota SET claimed = claimed + 1 WHERE batch_id = ?", batch)
	return id
}

// insertCoupon 只插一张券，不动任何计数。
func (c *couponFix) insertCoupon(id, user, batch int64, key string) {
	c.f.t.Helper()
	c.at(id, `INSERT INTO user_coupon (user_coupon_id, user_id, batch_id, template_id, status, valid_from, valid_until, claim_key)
		VALUES (?, ?, ?, 1, ?, '2020-01-01', '2040-01-01', ?)`, id, user, batch, ucAvailable, key)
}

// setOrder 改订单行，热库和冷库都认。
func (c *couponFix) setOrder(o *testOrder, set string, args ...any) {
	c.f.t.Helper()
	db, table := c.f.primaryOf(o), ordersTable(c.f.slotOf(o))
	if o.cold {
		db, table = c.f.archive, "orders_archive"
	}
	c.f.exec(db, "UPDATE "+table+" SET "+set+" WHERE order_id = ?", append(args, o.id)...)
}

// hold 让订单 o 占着一张新领的券：订单行写上券号和优惠，券服务里留下锁定记录，券记着这笔订单。
// 订单已支付时两边都是“已核销”，否则是“锁着”。
func (c *couponFix) hold(o *testOrder, discount int64) int64 {
	c.f.t.Helper()
	id := c.claim(o.user)
	c.setOrder(o, "user_coupon_id = ?, discount_amount = ?", id, discount)
	lock, uc := lockLocked, ucLocked
	if o.paid() {
		lock, uc = lockRedeemed, ucRedeemed
	}
	c.addLock(o.id, o.user, id, lock, discount)
	c.on("UPDATE user_coupon SET status = ?, order_id = ? WHERE user_coupon_id = ?", uc, o.id, id)
	return id
}

// hold2 让订单 o 占着两张新领的券（设计文档 8b（一））：订单行的 coupons 列按计算的先后记着两张（券号大的那张在前），
// user_coupon_id 是券号小的那张，优惠是合计；券服务里一条锁定记录、两条明细，两张券都记着这笔订单。
// 返回两张券的券号，从小到大。
func (c *couponFix) hold2(o *testOrder, d1, d2 int64) (lo, hi int64) {
	c.f.t.Helper()
	lo, hi = c.claim(o.user), c.claim(o.user)
	c.setOrder(o, "user_coupon_id = ?, discount_amount = ?, coupons = ?", lo, d1+d2,
		fmt.Sprintf(`[{"id":%d,"discount":%d},{"id":%d,"discount":%d}]`, hi, d2, lo, d1))
	lock, uc := lockLocked, ucLocked
	if o.paid() {
		lock, uc = lockRedeemed, ucRedeemed
	}
	c.addLock(o.id, o.user, lo, lock, d1+d2)
	c.at(o.id, "INSERT INTO coupon_lock_item (order_id, user_coupon_id, seq, discount, line_discounts) VALUES (?, ?, 0, ?, '[]'), (?, ?, 1, ?, '[]')",
		o.id, hi, d2, o.id, lo, d1)
	c.on("UPDATE user_coupon SET status = ?, order_id = ? WHERE user_coupon_id IN (?, ?)", uc, o.id, lo, hi)
	return lo, hi
}

// seed2 在 seed 之外再让两笔订单各占两张券：热库里一笔待支付的、冷库里一笔已支付的。
func (c *couponFix) seed2() (pending, cold *testOrder) {
	c.f.t.Helper()
	c.seed()
	pending = c.f.pick(5, where("dense", false, statusPending))
	cold = c.f.pick(5, where("sparse", true, statusPaid))
	c.hold2(pending, 30, 70)
	c.hold2(cold, 20, 45)
	return pending, cold
}

func (c *couponFix) addLock(orderID, user, couponID int64, status int, discount int64) {
	c.f.t.Helper()
	c.at(orderID, "INSERT INTO coupon_lock (order_id, user_id, user_coupon_id, status, discount, currency) VALUES (?, ?, ?, ?, ?, 'CNY')",
		orderID, user, couponID, status, discount)
}

// seed 清空券库，让三类订单各有几笔占着券：热库里待支付的、热库里已支付的、冷库里已支付的。
func (c *couponFix) seed() *held {
	c.f.t.Helper()
	c.clear()
	h := &held{coupon: map[int64]int64{}}
	for i := range 4 {
		h.pending = append(h.pending, c.f.pick(i, where("dense", false, statusPending)))
		h.paid = append(h.paid, c.f.pick(i, where("dense", false, statusPaid)))
		h.cold = append(h.cold, c.f.pick(i, where("sparse", true, statusPaid)))
	}
	h.paid = append(h.paid, c.f.pick(0, where("sparse", false, statusPaid)))
	for i, o := range h.all() {
		h.coupon[o.id] = c.hold(o, 100+int64(i))
	}
	return h
}

func (c *couponFix) lockStatus(orderID int64) int {
	c.f.t.Helper()
	var st int
	slot := c.r.ForOrder(orderID)
	switch err := c.shardOf(slot).QueryRowContext(c.f.t.Context(), slotSQL("SELECT status FROM coupon_lock WHERE order_id = ?", slot), orderID).Scan(&st); {
	case errors.Is(err, sql.ErrNoRows):
		return 0
	case err != nil:
		c.f.t.Fatal(err)
	}
	return st
}

func (c *couponFix) couponState(couponID int64) (status int, orderID int64) {
	c.f.t.Helper()
	slot := c.r.ForOrder(couponID)
	if err := c.shardOf(slot).QueryRowContext(c.f.t.Context(), slotSQL("SELECT status, order_id FROM user_coupon WHERE user_coupon_id = ?", slot), couponID).
		Scan(&status, &orderID); err != nil {
		c.f.t.Fatal(err)
	}
	return status, orderID
}

func TestCoupon(t *testing.T) {
	t.Parallel()
	f := newFixture(t, false)
	c := newCouponFix(t, f)
	one := func(cmp, id string, cl Class) map[string]want { return map[string]want{cmp: {id: cl}} }
	runMutations(t, f, PairCoupon, []mutation{
		{name: "every order holding a coupon has its lock", do: func(*fixture) map[string]want {
			h := c.seed()
			// 占着券的订单落在两个分片库的不同 slot 上：两侧各表的摘要相加之后仍然对得上。
			dbs, slots := map[int]bool{}, map[int]bool{}
			for _, o := range h.all() {
				slots[c.r.ForOrder(o.id)] = true
				dbs[c.r.DB(c.r.ForOrder(o.id))] = true
			}
			if len(dbs) != 2 || len(slots) < 4 {
				f.t.Fatalf("seeded coupons span %d databases and %d slots, want 2 and at least 4", len(dbs), len(slots))
			}
			return nil
		}},
		// paid 事件没有送到券服务：订单付了款，券还锁着。两张券表是一起没动的，所以第二个比对看不出来。
		{name: "paid order, coupon not redeemed", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[1]
			c.on("UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockLocked, o.id)
			c.on("UPDATE user_coupon SET status = ? WHERE order_id = ?", ucLocked, o.id)
			return one(PairCoupon, orderKey(o), Mismatch)
		}},
		{name: "archived paid order, coupon not redeemed", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.cold[2]
			c.on("UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockLocked, o.id)
			c.on("UPDATE user_coupon SET status = ? WHERE order_id = ?", ucLocked, o.id)
			return one(PairCoupon, orderKey(o), Mismatch)
		}},
		// 验收标准里的两种之一：订单取消了，券没退。
		{name: "cancelled order, coupon not returned", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.pending[0]
			c.setOrder(o, "status = ?", statusCancelled)
			return one(PairCoupon, orderKey(o), OnlyRight)
		}},
		{name: "closed and failed orders still holding coupons", do: func(*fixture) map[string]want {
			h := c.seed()
			c.setOrder(h.pending[1], "status = ?", statusClosed)
			c.setOrder(h.pending[2], "status = ?", statusFailed)
			return map[string]want{PairCoupon: {orderKey(h.pending[1]): OnlyRight, orderKey(h.pending[2]): OnlyRight}}
		}},
		// 验收标准里的另一种：券用了，订单没成（订单库里根本没有这笔订单）。
		{name: "coupon held by an order that does not exist", do: func(*fixture) map[string]want {
			c.seed()
			id := f.newOrderID(sparseStart.Add(300*time.Hour), 1700)
			cid := c.claim(1700)
			c.addLock(id, 1700, cid, lockLocked, 50)
			c.on("UPDATE user_coupon SET status = ?, order_id = ? WHERE user_coupon_id = ?", ucLocked, id, cid)
			return one(PairCoupon, strconv.FormatInt(id, 10), OnlyRight)
		}},
		// 订单带着券落了库，券服务里没有锁定：订单按减过的数收钱，券还能再用一次。
		{name: "order holds a coupon that was never locked", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.pending[3]
			c.on("DELETE FROM coupon_lock WHERE order_id = ?", o.id)
			c.on("UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
			return one(PairCoupon, orderKey(o), OnlyLeft)
		}},
		{name: "paid order whose lock was released", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[0]
			c.on("UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReleased, o.id)
			c.on("UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
			return one(PairCoupon, orderKey(o), OnlyLeft)
		}},
		{name: "discount differs", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[2]
			c.on("UPDATE coupon_lock SET discount = discount + 1 WHERE order_id = ?", o.id)
			return one(PairCoupon, orderKey(o), Mismatch)
		}},
		{name: "archived order's discount differs", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.cold[0]
			c.setOrder(o, "discount_amount = discount_amount + 1")
			return one(PairCoupon, orderKey(o), Mismatch)
		}},
		{name: "order records another coupon", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.pending[1]
			c.setOrder(o, "user_coupon_id = user_coupon_id + 1")
			return one(PairCoupon, orderKey(o), Mismatch)
		}},
		{name: "lock belongs to another user", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[3]
			c.on("UPDATE coupon_lock SET user_id = user_id + 1 WHERE order_id = ?", o.id)
			return map[string]want{PairCoupon: {orderKey(o): Mismatch}, ComparisonCouponHeld: {orderKey(o): Mismatch}}
		}},
		// 券服务自己的两张表不一致：锁定记录说释放了，券还记着这笔订单。两个比对各报一边。
		{name: "lock released, coupon still locked", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.pending[2]
			c.on("UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReleased, o.id)
			return map[string]want{PairCoupon: {orderKey(o): OnlyLeft}, ComparisonCouponHeld: {orderKey(o): OnlyRight}}
		}},
		{name: "lock held, coupon available", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[4]
			c.on("UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
			return one(ComparisonCouponHeld, orderKey(o), OnlyLeft)
		}},
		{name: "lock says locked, coupon says redeemed", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.pending[0]
			c.on("UPDATE user_coupon SET status = ? WHERE order_id = ?", ucRedeemed, o.id)
			return one(ComparisonCouponHeld, orderKey(o), Mismatch)
		}},
		{name: "lock and coupon name different coupons", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.cold[1]
			other := c.claim(o.user)
			c.on("UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
			c.on("UPDATE user_coupon SET status = ?, order_id = ? WHERE user_coupon_id = ?", ucRedeemed, o.id, other)
			return one(ComparisonCouponHeld, orderKey(o), Mismatch)
		}},
		// 以下是整单退完的订单（设计文档 8b（二）第 6 节）：订单仍然是已支付，锁定记录是 RETURNED。
		// 券退回了（回到可用、不再记着这笔订单）：两个比对都没有差异。
		{name: "fully refunded order, coupons returned", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[2]
			c.on("UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReturned, o.id)
			c.on("UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
			return nil
		}},
		// 退完时券已经过期：券留在已核销、仍然记着这笔订单。也没有差异。
		{name: "fully refunded order, expired coupon stays redeemed", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[0]
			c.on("UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReturned, o.id)
			return nil
		}},
		// 退回的券又被同一个用户的另一笔订单用了：那笔订单照常比。券属于用户，所以两笔订单、券都在同一个 slot。
		{name: "returned coupon held by another order", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[1]
			other := &testOrder{user: o.user, status: statusPending, version: 1, created: denseStart.Add(5 * time.Second), region: "dense"}
			other.id = f.newOrderID(other.created, other.user)
			var b inserter
			slot := f.slotOf(other)
			f.writeHot(&b, f.primaries[f.orderR.DB(slot)], slot, other) // 不进 f.orders：下一次 reset 就没了
			b.flush(f.t)
			id := h.coupon[o.id]
			c.on("UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReturned, o.id)
			c.setOrder(other, "user_coupon_id = ?, discount_amount = ?", id, 55)
			c.addLock(other.id, other.user, id, lockLocked, 55)
			c.on("UPDATE user_coupon SET status = ?, order_id = ? WHERE user_coupon_id = ?", ucLocked, other.id, id)
			return nil
		}},
		// 退完之后两边对“用了哪张券、减了多少”的认识仍然要一样。
		{name: "fully refunded order, discount differs", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[3]
			c.on("UPDATE coupon_lock SET status = ?, discount = discount + 1 WHERE order_id = ?", lockReturned, o.id)
			c.on("UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
			return one(PairCoupon, orderKey(o), Mismatch)
		}},
		// 没有付过款的订单，锁定记录却是“已退回”：订单侧是“占着”，券侧算“已核销”。
		{name: "pending order with a returned lock", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.pending[1]
			c.on("UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReturned, o.id)
			c.on("UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
			return one(PairCoupon, orderKey(o), Mismatch)
		}},
		// 以下是一笔订单用两张券的（设计文档 8b（一）第 8 节）。seed 造的那些是没有明细的旧数据，两种并存。
		{name: "orders holding two coupons agree with their locks", do: func(*fixture) map[string]want {
			c.seed2()
			return nil
		}},
		// 总优惠一样，两张券各自减的不一样：订单上记的和券服务算的不是同一个结果。
		{name: "two coupons, per-coupon discounts differ", do: func(*fixture) map[string]want {
			o, _ := c.seed2()
			c.on("UPDATE coupon_lock_item SET discount = discount + 1 WHERE order_id = ? AND seq = 0", o.id)
			c.on("UPDATE coupon_lock_item SET discount = discount - 1 WHERE order_id = ? AND seq = 1", o.id)
			return one(PairCoupon, orderKey(o), Mismatch)
		}},
		{name: "archived order records another second coupon", do: func(*fixture) map[string]want {
			_, o := c.seed2()
			c.setOrder(o, "coupons = JSON_SET(coupons, '$[0].id', 4242)")
			return one(PairCoupon, orderKey(o), Mismatch)
		}},
		// 订单用了两张，券服务只锁了一张：订单对券、券服务自己的两张表都对不上。
		{name: "two coupons, one was never locked", do: func(*fixture) map[string]want {
			o, _ := c.seed2()
			c.on("DELETE FROM coupon_lock_item WHERE order_id = ? AND seq = 0", o.id)
			return map[string]want{PairCoupon: {orderKey(o): Mismatch}, ComparisonCouponHeld: {orderKey(o): Mismatch}}
		}},
		// 核销到一半（正常不会发生，核销在一个事务里）：一张核销了，一张还锁着。
		{name: "two coupons, one redeemed and one still locked", do: func(*fixture) map[string]want {
			_, o := c.seed2()
			c.on("UPDATE user_coupon SET status = ? WHERE order_id = ? ORDER BY user_coupon_id LIMIT 1", ucLocked, o.id)
			return one(ComparisonCouponHeld, orderKey(o), Mismatch)
		}},
		{name: "two coupons, one went back to available", do: func(*fixture) map[string]want {
			o, _ := c.seed2()
			c.on("UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ? ORDER BY user_coupon_id DESC LIMIT 1", ucAvailable, o.id)
			return one(ComparisonCouponHeld, orderKey(o), Mismatch)
		}},
		// 不在这一对里的：没有用券的订单；带着券号但已经结束的订单（券不可用而失败的、取消后券已退回的），
		// 它们在券服务里要么没有记录，要么是“已释放”；造数工具造的订单。
		{name: "ended orders with released locks and seeded orders are out of scope", do: func(*fixture) map[string]want {
			c.seed()
			failed := f.pick(0, where("dense", false, statusFailed))
			c.setOrder(failed, "user_coupon_id = 4242")
			cancelled := f.pick(0, where("dense", false, statusCancelled))
			cid := c.claim(cancelled.user)
			c.setOrder(cancelled, "user_coupon_id = ?", cid)
			c.addLock(cancelled.id, cancelled.user, cid, lockReleased, 10)
			// 释放先到留下的标记：没有券号。
			c.addLock(f.newOrderID(sparseStart.Add(500*time.Hour), 1800), 0, 0, lockReleased, 0)
			seeded := f.pick(0, func(o *testOrder) bool { return o.region == "seeded" })
			c.setOrder(seeded, "user_coupon_id = 4243, discount_amount = 5")
			return nil
		}},
	})
}

func TestCouponNeedsCouponDatabase(t *testing.T) {
	t.Parallel()
	orders := []*DB{{Name: "o0"}, {Name: "o1"}}
	shards := func(n int) []*DB {
		var out []*DB
		for i := range n {
			out = append(out, &DB{Name: fmt.Sprintf("coupon_%d", i)})
		}
		return out
	}
	global, pay := &DB{Name: "coupon"}, &DB{Name: "payment"}
	for _, tc := range []struct {
		name string
		pair string
		topo Topology
		ok   bool
	}{
		{"coupon without the coupon databases", PairCoupon, Topology{OrderPrimaries: orders}, false},
		{"coupon without the shards", PairCoupon, Topology{OrderPrimaries: orders, Coupon: global}, false},
		{"coupon with shards only", PairCoupon, Topology{OrderPrimaries: orders, CouponShards: shards(2)}, false},
		{"coupon with three shards", PairCoupon, Topology{OrderPrimaries: orders, Coupon: global, CouponShards: shards(3)}, false},
		{"coupon with sixteen shards", PairCoupon, Topology{OrderPrimaries: orders, Coupon: global, CouponShards: shards(16)}, false},
		{"coupon", PairCoupon, Topology{OrderPrimaries: orders, Coupon: global, CouponShards: shards(2)}, true},
		// 给了全局库就要给分片库：不能悄悄少一个比对。
		{"refund with the coupon database but no shards", PairRefund, Topology{OrderPrimaries: orders, Payment: pay, Coupon: global}, false},
		{"refund with three shards", PairRefund, Topology{OrderPrimaries: orders, Payment: pay, CouponShards: shards(3)}, false},
		{"refund with the shards", PairRefund, Topology{OrderPrimaries: orders, Payment: pay, CouponShards: shards(4)}, true},
	} {
		p, err := Build(tc.pair, tc.topo)
		if (err == nil) != tc.ok {
			t.Errorf("%s: err = %v", tc.name, err)
			continue
		}
		if tc.ok && tc.pair == PairRefund && (len(p.Comparisons) != 3 || p.Comparisons[2].Name != ComparisonRefundCoupon) {
			t.Errorf("%s: comparisons %v", tc.name, p.Comparisons)
		}
	}
	if _, err := CheckCouponCounts(t.Context(), Topology{Coupon: global}, CouponCountOptions{}); err == nil {
		t.Error("coupon counts checked without the shards")
	}
	if _, err := CheckCouponCounts(t.Context(), Topology{Coupon: global, CouponShards: shards(3)}, CouponCountOptions{}); err == nil {
		t.Error("coupon counts checked with three shards")
	}
}

// fakeCouponService 照券服务的 redeem、release 写（services/coupon/internal/service/lock.go）：按订单号幂等，
// 状态只能 LOCKED → REDEEMED 或 LOCKED → RELEASED，没有记录时释放留下标记。
type fakeCouponService struct {
	c     *couponFix
	calls []string
}

func (s *fakeCouponService) Redeem(ctx context.Context, orderID int64) error {
	s.calls = append(s.calls, fmt.Sprintf("redeem %d", orderID))
	switch s.c.lockStatus(orderID) { //nolint:contextcheck // 测试里的辅助函数用 t.Context()
	case 0:
		return errors.New("COUPON_LOCK_NOT_FOUND")
	case lockReleased:
		return errors.New("COUPON_LOCK_RELEASED")
	case lockLocked:
		if err := s.c.execOn(ctx, orderID, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockRedeemed, orderID); err != nil {
			return err
		}
		return s.c.execOn(ctx, orderID, "UPDATE user_coupon SET status = ? WHERE order_id = ? AND status = ?", ucRedeemed, orderID, ucLocked)
	}
	return nil
}

func (s *fakeCouponService) Release(ctx context.Context, orderID int64) error {
	s.calls = append(s.calls, fmt.Sprintf("release %d", orderID))
	switch s.c.lockStatus(orderID) { //nolint:contextcheck // 同上
	case 0:
		return s.c.execOn(ctx, orderID, "INSERT INTO coupon_lock (order_id, status) VALUES (?, ?)", orderID, lockReleased)
	case lockRedeemed:
		return errors.New("COUPON_LOCK_REDEEMED")
	case lockLocked:
		if err := s.c.execOn(ctx, orderID, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReleased, orderID); err != nil {
			return err
		}
		return s.c.execOn(ctx, orderID, "UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ? AND status = ?", ucAvailable, orderID, ucLocked)
	}
	return nil
}

func repairCoupons(t *testing.T, f *fixture, svc *fakeCouponService, o Options) *ComparisonReport {
	t.Helper()
	o.CouponRepairer = NewCouponRepairer(f.topo, svc)
	o.Recheck = time.Millisecond
	rep, err := Compare(t.Context(), f.pair(PairCoupon).Comparisons[0], o)
	if err != nil {
		t.Fatal(err)
	}
	return rep
}

func TestCouponRepair(t *testing.T) {
	t.Parallel()
	f := newFixture(t, false)
	c := newCouponFix(t, f)
	cmp := f.pair(PairCoupon).Comparisons[0]
	unlock := func(o *testOrder) { // 把一笔已支付订单的券改回“锁着”：核销的事件没有送到
		c.on("UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockLocked, o.id)
		c.on("UPDATE user_coupon SET status = ? WHERE order_id = ?", ucLocked, o.id)
	}

	t.Run("replays redeem and release, leaves the rest", func(t *testing.T) {
		f.t = t
		f.reset()
		h := c.seed()
		svc := &fakeCouponService{c: c}

		// 能修的四种。
		paid, coldPaid := h.paid[0], h.cold[0]
		unlock(paid)
		unlock(coldPaid)
		cancelled, closed, failed := h.pending[0], h.pending[1], h.pending[2]
		c.setOrder(cancelled, "status = ?", statusCancelled)
		c.setOrder(closed, "status = ?", statusClosed)
		c.setOrder(failed, "status = ?", statusFailed)

		// 不修的四种。
		ghost := f.newOrderID(sparseStart.Add(300*time.Hour), 1700) // 订单库里没有这笔订单
		ghostCoupon := c.claim(1700)
		c.addLock(ghost, 1700, ghostCoupon, lockLocked, 50)
		c.on("UPDATE user_coupon SET status = ?, order_id = ? WHERE user_coupon_id = ?", ucLocked, ghost, ghostCoupon)
		unlocked := h.pending[3] // 待支付，券服务里没有锁定
		c.on("DELETE FROM coupon_lock WHERE order_id = ?", unlocked.id)
		c.on("UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, unlocked.id)
		refused := h.paid[1] // 已支付，锁定已经被释放
		c.on("UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReleased, refused.id)
		c.on("UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, refused.id)
		amount := h.paid[2] // 已支付、已核销，优惠金额对不上
		c.on("UPDATE coupon_lock SET discount = discount + 1 WHERE order_id = ?", amount.id)

		rep := repairCoupons(t, f, svc, Options{MaxRows: 3})
		ghostKey := strconv.FormatInt(ghost, 10)
		wantFound := want{
			orderKey(paid): Mismatch, orderKey(coldPaid): Mismatch,
			orderKey(cancelled): OnlyRight, orderKey(closed): OnlyRight, orderKey(failed): OnlyRight,
			ghostKey: OnlyRight, orderKey(unlocked): OnlyLeft, orderKey(refused): OnlyLeft, orderKey(amount): Mismatch,
		}
		if g := got(rep); !maps.Equal(g, wantFound) {
			t.Fatalf("found %v, want %v", g, wantFound)
		}
		rp := rep.Repair
		if rp == nil {
			t.Fatal("no repair report")
		}
		// 核销重放了三次（两笔修好了，金额对不上的那一笔是空操作），释放三次；三笔没有动。
		if rp.Orders != 9 || rp.Redeemed != 3 || rp.Released != 3 || rp.Skipped != 3 || rp.Fixed != 5 || rp.Remaining != 4 || rep.Outstanding() != 4 {
			t.Fatalf("repair %+v, outstanding %d", rp, rep.Outstanding())
		}
		notes := strings.Join(rp.Notes, "\n")
		for _, w := range []string{
			ghostKey + " skipped: not in the order databases",
			orderKey(unlocked) + " skipped: order status is 2",
			orderKey(refused) + " skipped: order is paid, redeem refused: COUPON_LOCK_RELEASED",
		} {
			if !strings.Contains(notes, w) {
				t.Errorf("notes do not mention %q:\n%s", w, notes)
			}
		}

		for _, o := range []*testOrder{paid, coldPaid} {
			if st, by := c.couponState(h.coupon[o.id]); c.lockStatus(o.id) != lockRedeemed || st != ucRedeemed || by != o.id {
				t.Errorf("paid order %d: lock %d, coupon status %d order %d; want redeemed", o.id, c.lockStatus(o.id), st, by)
			}
		}
		for _, o := range []*testOrder{cancelled, closed, failed} {
			if st, by := c.couponState(h.coupon[o.id]); c.lockStatus(o.id) != lockReleased || st != ucAvailable || by != 0 {
				t.Errorf("ended order %d: lock %d, coupon status %d order %d; want released", o.id, c.lockStatus(o.id), st, by)
			}
		}
		// 订单库里没有的那笔：券原样锁着，没有调过券服务。
		if st, by := c.couponState(ghostCoupon); c.lockStatus(ghost) != lockLocked || st != ucLocked || by != ghost {
			t.Errorf("ghost order: lock %d, coupon status %d order %d; want untouched", c.lockStatus(ghost), st, by)
		}
		for _, call := range svc.calls {
			if strings.HasSuffix(call, " "+ghostKey) || strings.HasSuffix(call, " "+orderKey(unlocked)) {
				t.Errorf("coupon service called for an order that must be left alone: %s", call)
			}
		}
		compareAll(t, cmp, 0, want{
			ghostKey: OnlyRight, orderKey(unlocked): OnlyLeft, orderKey(refused): OnlyLeft, orderKey(amount): Mismatch,
		})
		// 修复没有弄坏券服务自己的两张表。
		compareAll(t, f.pair(PairCoupon).Comparisons[1], 0, want{})
	})

	// 修复按订单此刻的状态决定，不按发现差异时的：待支付、券服务里没有锁定的订单本来不修，
	// 它在修复之前被取消了，就重放释放，留下标记。
	t.Run("order ends before repair", func(t *testing.T) {
		f.t = t
		f.reset()
		h := c.seed()
		svc := &fakeCouponService{c: c}
		o := h.pending[1]
		c.on("DELETE FROM coupon_lock WHERE order_id = ?", o.id)
		c.on("UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
		rep := repairCoupons(t, f, svc, Options{BeforeRepair: func(context.Context) {
			c.setOrder(o, "status = ?", statusCancelled) //nolint:contextcheck // 测试里的辅助函数用 t.Context()
		}})
		if g := got(rep); !maps.Equal(g, want{orderKey(o): OnlyLeft}) {
			t.Fatalf("found %v", g)
		}
		if rp := rep.Repair; rp.Released != 1 || rp.Fixed != 1 || rp.Remaining != 0 || rp.Skipped != 0 {
			t.Fatalf("repair %+v", rp)
		}
		if c.lockStatus(o.id) != lockReleased {
			t.Errorf("lock status %d, want the released marker", c.lockStatus(o.id))
		}
		compareAll(t, cmp, 0, want{})
	})

	t.Run("nothing to repair", func(t *testing.T) {
		f.t = t
		f.reset()
		c.seed()
		svc := &fakeCouponService{c: c}
		if rep := repairCoupons(t, f, svc, Options{}); rep.Repair != nil || len(svc.calls) != 0 {
			t.Errorf("repair %+v, calls %v", rep.Repair, svc.calls)
		}
	})

	// 第二个比对不可修：给了 CouponRepairer 也不调用它。
	t.Run("held comparison is not repaired", func(t *testing.T) {
		f.t = t
		f.reset()
		h := c.seed()
		svc := &fakeCouponService{c: c}
		c.on("UPDATE user_coupon SET status = ? WHERE order_id = ?", ucRedeemed, h.pending[0].id)
		rep, err := Compare(t.Context(), f.pair(PairCoupon).Comparisons[1],
			Options{CouponRepairer: NewCouponRepairer(f.topo, svc), Recheck: time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Repair != nil || len(svc.calls) != 0 || rep.Outstanding() != 1 {
			t.Errorf("repair %+v, calls %v, outstanding %d", rep.Repair, svc.calls, rep.Outstanding())
		}
	})
}

func TestCouponCounts(t *testing.T) {
	t.Parallel()
	f := newFixture(t, false)
	c := newCouponFix(t, f)
	type key struct {
		kind  string
		batch int64
		slot  int
		user  int64
	}
	run := func(t *testing.T, o CouponCountOptions) *CouponCounts {
		t.Helper()
		if o.QuotaRecheck == 0 {
			o.QuotaRecheck = time.Millisecond
		}
		got, err := CheckCouponCounts(t.Context(), f.topo, o)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	check := func(t *testing.T, o CouponCountOptions, want map[key][3]int64) *CouponCounts {
		t.Helper()
		got := run(t, o)
		g := map[key][3]int64{}
		for _, fd := range got.Findings {
			g[key{fd.Kind, fd.BatchID, fd.Slot, fd.UserID}] = [3]int64{fd.Recorded, fd.Actual, fd.Limit}
		}
		if !maps.Equal(g, want) || len(got.Findings) != len(want) {
			t.Errorf("findings %+v, want %v", got.Findings, want)
		}
		return got
	}
	// 用户 1 领 3 张（到上限）、用户 2 领 1 张、用户 3 领 2 张、用户 4 领 1 张：slot 1、2、3、4，两个分片库各两个。
	seed := func(t *testing.T) {
		f.t = t
		c.clear()
		for user, n := range map[int64]int{1: 3, 2: 1, 3: 2, 4: 1} {
			for range n {
				c.claim(user)
			}
		}
	}
	const b = couponTestBatch

	t.Run("consistent", func(t *testing.T) {
		seed(t)
		got := check(t, CouponCountOptions{}, nil)
		if got.Truncated || got.Database != "coupon" || !slices.Equal(got.Shards, []string{"coupon_0", "coupon_1"}) {
			t.Errorf("%+v", got)
		}
	})
	t.Run("empty database", func(t *testing.T) {
		f.t = t
		c.clear()
		check(t, CouponCountOptions{}, nil)
	})
	// (c) 一个 slot 的已领数和它的券的张数对不上。
	t.Run("slot counter ahead of the coupons", func(t *testing.T) {
		seed(t)
		c.at(1, "UPDATE batch_quota SET claimed = claimed + 1 WHERE batch_id = ?", b)
		check(t, CouponCountOptions{}, map[key][3]int64{{"slot_claimed", b, 1, 0}: {4, 3, 125}})
	})
	t.Run("a coupon lost", func(t *testing.T) {
		seed(t)
		c.at(3, "DELETE FROM user_coupon WHERE user_id = 3 LIMIT 1")
		check(t, CouponCountOptions{}, map[key][3]int64{
			{"slot_claimed", b, 3, 0}: {2, 1, 125}, {"user_claimed", b, 3, 3}: {2, 1, couponTestLimit},
		})
	})
	// 超发：一个批次总量 8、每个 slot 1 份，8 个用户在 8 个 slot（两个库）里各领一张，正好领完；再多出一张券
	// （没有动计数）。这个 slot 超过了配额，所有 slot 加起来超过了总量。
	t.Run("more coupons than the slot quota and the batch total", func(t *testing.T) {
		seed(t)
		const b2 = 2
		c.addBatch(b2, 8, 5, 1)
		for user := range int64(8) {
			c.claimIn(b2, user+1)
		}
		check(t, CouponCountOptions{}, nil)
		c.insertCoupon(couponID(990001, 2), 2, b2, "extra")
		check(t, CouponCountOptions{}, map[key][3]int64{
			{"slot_claimed", b2, 2, 0}: {1, 2, 1}, {"slot_oversold", b2, 2, 0}: {1, 2, 1},
			{"user_claimed", b2, 2, 2}:    {1, 2, 5},
			{"batch_oversold", b2, -1, 0}: {8, 9, 8},
		})
	})
	// (d) 每人限领被突破：三处计数互相对得上，只是超过了上限。
	t.Run("user over the per-user limit", func(t *testing.T) {
		seed(t)
		c.claim(1)
		check(t, CouponCountOptions{}, map[key][3]int64{{"user_over_limit", b, 1, 1}: {4, 4, couponTestLimit}})
	})
	// (c)(d)(e) 一张券没有批次、没有配额行、没有用户的计数行。
	t.Run("coupons without a batch, a quota row or a user counter", func(t *testing.T) {
		seed(t)
		c.insertCoupon(couponID(990002, 9), 9, 77, "orphan")
		check(t, CouponCountOptions{}, map[key][3]int64{
			{"batch_missing", 77, 1, 0}: {0, 1, 0}, {"slot_quota_missing", 77, 1, 0}: {0, 1, 0}, {"user_missing", 77, 1, 9}: {0, 1, 0},
		})
	})
	// (e) 分片库的配额行、全局库的 slot 配额行指向不存在的批次。
	t.Run("quota rows of batches that do not exist", func(t *testing.T) {
		seed(t)
		c.onSlot(5, "INSERT INTO batch_quota (batch_id, quota) VALUES (88, 3)")
		f.exec(c.global, "INSERT INTO coupon_batch_slot (batch_id, slot, quota) VALUES (89, 6, 4)")
		check(t, CouponCountOptions{}, map[key][3]int64{{"batch_missing", 88, 5, 0}: {}, {"batch_missing", 89, 6, 0}: {}})
	})
	// (a)(b) 全局库里 slot 0 的配额少了一份：和 allocated 对不上，分片库里的配额比全局的大。
	t.Run("slot quotas short of allocated, shard ahead", func(t *testing.T) {
		seed(t)
		f.exec(c.global, "UPDATE coupon_batch_slot SET quota = quota - 1 WHERE batch_id = ? AND slot = 0", b)
		check(t, CouponCountOptions{}, map[key][3]int64{
			{"batch_allocated", b, -1, 0}: {1000, 999, 1000}, {"slot_quota_ahead", b, 0, 0}: {125, 124, 0},
		})
	})
	// (a)(b) 全局库里 slot 6 多了一份：各 slot 之和超过了 allocated 和总量，分片库里的配额落后。
	t.Run("slot quotas over the total, shard behind", func(t *testing.T) {
		seed(t)
		f.exec(c.global, "UPDATE coupon_batch_slot SET quota = quota + 1 WHERE batch_id = ? AND slot = 6", b)
		check(t, CouponCountOptions{}, map[key][3]int64{
			{"batch_allocated", b, -1, 0}: {1000, 1001, 1000}, {"batch_overallocated", b, -1, 0}: {1000, 1001, 1000},
			{"slot_quota_behind", b, 6, 0}: {125, 126, 0},
		})
	})
	// (b) 分配配额的第一步（全局库）提交了，第二步（分片库）还没做：重读时还没追上就报，追上了就是在途的分配。
	behind := func(t *testing.T) {
		seed(t)
		c.addBatch(2, 100, 5, 2)
		f.exec(c.global, "UPDATE coupon_batch SET allocated = allocated + 5 WHERE batch_id = 2")
		f.exec(c.global, "UPDATE coupon_batch_slot SET quota = quota + 5 WHERE batch_id = 2 AND slot = 3")
	}
	t.Run("allocation interrupted between the two steps", func(t *testing.T) {
		behind(t)
		check(t, CouponCountOptions{}, map[key][3]int64{{"slot_quota_behind", 2, 3, 0}: {2, 7, 0}})
	})
	t.Run("allocation in flight catches up before the recheck", func(t *testing.T) {
		behind(t)
		called := false
		check(t, CouponCountOptions{beforeQuotaRecheck: func(context.Context) {
			called = true
			c.onSlot(3, "UPDATE batch_quota SET quota = 7 WHERE batch_id = 2") //nolint:contextcheck // 测试里的辅助函数用 t.Context()
		}}, nil)
		if !called {
			t.Error("the quota was not rechecked")
		}
	})
	// 分片库里还没有这个 slot 的配额行（第二步一次都没做成）。
	t.Run("allocation interrupted before the slot had a quota row", func(t *testing.T) {
		behind(t)
		c.onSlot(3, "DELETE FROM batch_quota WHERE batch_id = 2")
		check(t, CouponCountOptions{}, map[key][3]int64{{"slot_quota_behind", 2, 3, 0}: {0, 7, 0}})
	})
	t.Run("truncated", func(t *testing.T) {
		seed(t)
		for slot := range c.r.Slots() {
			c.onSlot(slot, "UPDATE user_batch_claim SET claimed = claimed + 1")
		}
		got := run(t, CouponCountOptions{MaxPerKind: 2})
		// 四个用户的计数都不对（分在两个库里），只列两个；用户 1 超限的那一条照常。
		n := 0
		for _, fd := range got.Findings {
			if fd.Kind == "user_claimed" {
				n++
			}
		}
		if !got.Truncated || n != 2 || len(got.Findings) != 3 {
			t.Errorf("truncated %v, %d user findings: %+v", got.Truncated, n, got.Findings)
		}
		var sb strings.Builder
		got.writeText(&sb)
		if txt := sb.String(); !strings.Contains(txt, "(truncated)") || !strings.Contains(txt, "user_claimed batch=1 slot=") ||
			!strings.Contains(txt, "shards=coupon_0,coupon_1") {
			t.Errorf("text:\n%s", txt)
		}
		rep := &Report{CouponCounts: got}
		if rep.Outstanding() != len(got.Findings) {
			t.Errorf("outstanding %d, want %d", rep.Outstanding(), len(got.Findings))
		}
	})
}
