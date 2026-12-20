package recon

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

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

// couponFix 是一个真实结构的券库，加上“让一笔订单占着一张券”这个动作。
// 这里不能直接用券服务的代码（在另一个模块的 internal 里），写的是它留下的那几行。
type couponFix struct {
	f    *fixture
	db   *sql.DB
	next int64
}

func newCouponFix(t *testing.T, f *fixture) *couponFix {
	t.Helper()
	c := &couponFix{f: f, db: testdb.New(t, coupon.Migrations, coupon.MigrationsDir)}
	f.topo.Coupon = &DB{Name: "coupon", Conn: c.db}
	return c
}

// held 是 seed 造出来的、占着券的订单。
type held struct {
	pending, paid, cold []*testOrder
	coupon              map[int64]int64 // 订单号 → 券号
}

func (h *held) all() []*testOrder {
	return append(append(append([]*testOrder{}, h.pending...), h.paid...), h.cold...)
}

// clear 清空券库，建一个模板和一个批次（总量 1000，每人 3 张）。fixture 的 reset 不认识券库。
func (c *couponFix) clear() {
	c.f.t.Helper()
	for _, tb := range []string{"coupon_flow", "coupon_lock_item", "coupon_lock", "user_coupon", "user_batch_claim", "coupon_batch", "coupon_template"} {
		c.f.exec(c.db, "DELETE FROM "+tb)
	}
	c.f.exec(c.db, "INSERT INTO coupon_template (template_id, title, kind, face_value, scope, valid_days) VALUES (1, 't', 3, 100, 1, 30)")
	c.f.exec(c.db, `INSERT INTO coupon_batch (batch_id, template_id, total, claimed, per_user_limit, claim_from, claim_until)
		VALUES (?, 1, 1000, 0, ?, '2020-01-01', '2040-01-01')`, couponTestBatch, couponTestLimit)
	c.next = 0
}

// claim 给用户领一张券（三处计数一起动），返回券号。
func (c *couponFix) claim(user int64) int64 {
	c.f.t.Helper()
	c.next++
	id := 900000 + c.next
	c.f.exec(c.db, `INSERT INTO user_coupon (user_coupon_id, user_id, batch_id, template_id, status, valid_from, valid_until, claim_key)
		VALUES (?, ?, ?, 1, ?, '2020-01-01', '2040-01-01', ?)`, id, user, couponTestBatch, ucAvailable, "k"+strconv.FormatInt(id, 10))
	c.f.exec(c.db, "UPDATE coupon_batch SET claimed = claimed + 1 WHERE batch_id = ?", couponTestBatch)
	c.f.exec(c.db, `INSERT INTO user_batch_claim (user_id, batch_id, claimed) VALUES (?, ?, 1)
		ON DUPLICATE KEY UPDATE claimed = claimed + 1`, user, couponTestBatch)
	return id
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
	c.f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = ? WHERE user_coupon_id = ?", uc, o.id, id)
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
	c.f.exec(c.db, "INSERT INTO coupon_lock_item (order_id, user_coupon_id, seq, discount, line_discounts) VALUES (?, ?, 0, ?, '[]'), (?, ?, 1, ?, '[]')",
		o.id, hi, d2, o.id, lo, d1)
	c.f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = ? WHERE user_coupon_id IN (?, ?)", uc, o.id, lo, hi)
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
	c.f.exec(c.db, "INSERT INTO coupon_lock (order_id, user_id, user_coupon_id, status, discount, currency) VALUES (?, ?, ?, ?, ?, 'CNY')",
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
	switch err := c.db.QueryRowContext(c.f.t.Context(), "SELECT status FROM coupon_lock WHERE order_id = ?", orderID).Scan(&st); {
	case errors.Is(err, sql.ErrNoRows):
		return 0
	case err != nil:
		c.f.t.Fatal(err)
	}
	return st
}

func (c *couponFix) couponState(couponID int64) (status int, orderID int64) {
	c.f.t.Helper()
	if err := c.db.QueryRowContext(c.f.t.Context(), "SELECT status, order_id FROM user_coupon WHERE user_coupon_id = ?", couponID).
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
			c.seed()
			return nil
		}},
		// paid 事件没有送到券服务：订单付了款，券还锁着。两张券表是一起没动的，所以第二个比对看不出来。
		{name: "paid order, coupon not redeemed", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[1]
			f.exec(c.db, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockLocked, o.id)
			f.exec(c.db, "UPDATE user_coupon SET status = ? WHERE order_id = ?", ucLocked, o.id)
			return one(PairCoupon, orderKey(o), Mismatch)
		}},
		{name: "archived paid order, coupon not redeemed", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.cold[2]
			f.exec(c.db, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockLocked, o.id)
			f.exec(c.db, "UPDATE user_coupon SET status = ? WHERE order_id = ?", ucLocked, o.id)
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
			f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = ? WHERE user_coupon_id = ?", ucLocked, id, cid)
			return one(PairCoupon, strconv.FormatInt(id, 10), OnlyRight)
		}},
		// 订单带着券落了库，券服务里没有锁定：订单按减过的数收钱，券还能再用一次。
		{name: "order holds a coupon that was never locked", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.pending[3]
			f.exec(c.db, "DELETE FROM coupon_lock WHERE order_id = ?", o.id)
			f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
			return one(PairCoupon, orderKey(o), OnlyLeft)
		}},
		{name: "paid order whose lock was released", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[0]
			f.exec(c.db, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReleased, o.id)
			f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
			return one(PairCoupon, orderKey(o), OnlyLeft)
		}},
		{name: "discount differs", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[2]
			f.exec(c.db, "UPDATE coupon_lock SET discount = discount + 1 WHERE order_id = ?", o.id)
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
			f.exec(c.db, "UPDATE coupon_lock SET user_id = user_id + 1 WHERE order_id = ?", o.id)
			return map[string]want{PairCoupon: {orderKey(o): Mismatch}, ComparisonCouponHeld: {orderKey(o): Mismatch}}
		}},
		// 券服务自己的两张表不一致：锁定记录说释放了，券还记着这笔订单。两个比对各报一边。
		{name: "lock released, coupon still locked", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.pending[2]
			f.exec(c.db, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReleased, o.id)
			return map[string]want{PairCoupon: {orderKey(o): OnlyLeft}, ComparisonCouponHeld: {orderKey(o): OnlyRight}}
		}},
		{name: "lock held, coupon available", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[4]
			f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
			return one(ComparisonCouponHeld, orderKey(o), OnlyLeft)
		}},
		{name: "lock says locked, coupon says redeemed", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.pending[0]
			f.exec(c.db, "UPDATE user_coupon SET status = ? WHERE order_id = ?", ucRedeemed, o.id)
			return one(ComparisonCouponHeld, orderKey(o), Mismatch)
		}},
		{name: "lock and coupon name different coupons", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.cold[1]
			other := c.claim(o.user)
			f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
			f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = ? WHERE user_coupon_id = ?", ucRedeemed, o.id, other)
			return one(ComparisonCouponHeld, orderKey(o), Mismatch)
		}},
		// 以下是整单退完的订单（设计文档 8b（二）第 6 节）：订单仍然是已支付，锁定记录是 RETURNED。
		// 券退回了（回到可用、不再记着这笔订单）：两个比对都没有差异。
		{name: "fully refunded order, coupons returned", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[2]
			f.exec(c.db, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReturned, o.id)
			f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
			return nil
		}},
		// 退完时券已经过期：券留在已核销、仍然记着这笔订单。也没有差异。
		{name: "fully refunded order, expired coupon stays redeemed", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[0]
			f.exec(c.db, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReturned, o.id)
			return nil
		}},
		// 退回的券又被另一笔订单用了：那笔订单照常比。
		{name: "returned coupon held by another order", do: func(*fixture) map[string]want {
			h := c.seed()
			o, other := h.paid[1], f.pick(7, where("dense", false, statusPending))
			id := h.coupon[o.id]
			f.exec(c.db, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReturned, o.id)
			c.setOrder(other, "user_coupon_id = ?, discount_amount = ?", id, 55)
			c.addLock(other.id, other.user, id, lockLocked, 55)
			f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = ?, user_id = ? WHERE user_coupon_id = ?", ucLocked, other.id, other.user, id)
			return nil
		}},
		// 退完之后两边对“用了哪张券、减了多少”的认识仍然要一样。
		{name: "fully refunded order, discount differs", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.paid[3]
			f.exec(c.db, "UPDATE coupon_lock SET status = ?, discount = discount + 1 WHERE order_id = ?", lockReturned, o.id)
			f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
			return one(PairCoupon, orderKey(o), Mismatch)
		}},
		// 没有付过款的订单，锁定记录却是“已退回”：订单侧是“占着”，券侧算“已核销”。
		{name: "pending order with a returned lock", do: func(*fixture) map[string]want {
			h := c.seed()
			o := h.pending[1]
			f.exec(c.db, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReturned, o.id)
			f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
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
			f.exec(c.db, "UPDATE coupon_lock_item SET discount = discount + 1 WHERE order_id = ? AND seq = 0", o.id)
			f.exec(c.db, "UPDATE coupon_lock_item SET discount = discount - 1 WHERE order_id = ? AND seq = 1", o.id)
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
			f.exec(c.db, "DELETE FROM coupon_lock_item WHERE order_id = ? AND seq = 0", o.id)
			return map[string]want{PairCoupon: {orderKey(o): Mismatch}, ComparisonCouponHeld: {orderKey(o): Mismatch}}
		}},
		// 核销到一半（正常不会发生，核销在一个事务里）：一张核销了，一张还锁着。
		{name: "two coupons, one redeemed and one still locked", do: func(*fixture) map[string]want {
			_, o := c.seed2()
			f.exec(c.db, "UPDATE user_coupon SET status = ? WHERE order_id = ? ORDER BY user_coupon_id LIMIT 1", ucLocked, o.id)
			return one(ComparisonCouponHeld, orderKey(o), Mismatch)
		}},
		{name: "two coupons, one went back to available", do: func(*fixture) map[string]want {
			o, _ := c.seed2()
			f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ? ORDER BY user_coupon_id DESC LIMIT 1", ucAvailable, o.id)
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
	if _, err := Build(PairCoupon, Topology{OrderPrimaries: []*DB{{Name: "o0"}, {Name: "o1"}}}); err == nil {
		t.Error("pair coupon built without the coupon database")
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
		if _, err := s.c.db.ExecContext(ctx, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockRedeemed, orderID); err != nil {
			return err
		}
		_, err := s.c.db.ExecContext(ctx, "UPDATE user_coupon SET status = ? WHERE order_id = ? AND status = ?", ucRedeemed, orderID, ucLocked)
		return err
	}
	return nil
}

func (s *fakeCouponService) Release(ctx context.Context, orderID int64) error {
	s.calls = append(s.calls, fmt.Sprintf("release %d", orderID))
	switch s.c.lockStatus(orderID) { //nolint:contextcheck // 同上
	case 0:
		_, err := s.c.db.ExecContext(ctx, "INSERT INTO coupon_lock (order_id, status) VALUES (?, ?)", orderID, lockReleased)
		return err
	case lockRedeemed:
		return errors.New("COUPON_LOCK_REDEEMED")
	case lockLocked:
		if _, err := s.c.db.ExecContext(ctx, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReleased, orderID); err != nil {
			return err
		}
		_, err := s.c.db.ExecContext(ctx, "UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ? AND status = ?", ucAvailable, orderID, ucLocked)
		return err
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
		f.exec(c.db, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockLocked, o.id)
		f.exec(c.db, "UPDATE user_coupon SET status = ? WHERE order_id = ?", ucLocked, o.id)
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
		f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = ? WHERE user_coupon_id = ?", ucLocked, ghost, ghostCoupon)
		unlocked := h.pending[3] // 待支付，券服务里没有锁定
		f.exec(c.db, "DELETE FROM coupon_lock WHERE order_id = ?", unlocked.id)
		f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, unlocked.id)
		refused := h.paid[1] // 已支付，锁定已经被释放
		f.exec(c.db, "UPDATE coupon_lock SET status = ? WHERE order_id = ?", lockReleased, refused.id)
		f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, refused.id)
		amount := h.paid[2] // 已支付、已核销，优惠金额对不上
		f.exec(c.db, "UPDATE coupon_lock SET discount = discount + 1 WHERE order_id = ?", amount.id)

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
		f.exec(c.db, "DELETE FROM coupon_lock WHERE order_id = ?", o.id)
		f.exec(c.db, "UPDATE user_coupon SET status = ?, order_id = 0 WHERE order_id = ?", ucAvailable, o.id)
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
		f.exec(c.db, "UPDATE user_coupon SET status = ? WHERE order_id = ?", ucRedeemed, h.pending[0].id)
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
		kind        string
		batch, user int64
	}
	check := func(t *testing.T, limit int, want map[key][3]int64) *CouponCounts {
		t.Helper()
		got, err := CheckCouponCounts(t.Context(), f.topo.Coupon, limit)
		if err != nil {
			t.Fatal(err)
		}
		g := map[key][3]int64{}
		for _, fd := range got.Findings {
			g[key{fd.Kind, fd.BatchID, fd.UserID}] = [3]int64{fd.Recorded, fd.Actual, fd.Limit}
		}
		if !maps.Equal(g, want) || len(got.Findings) != len(want) {
			t.Errorf("findings %+v, want %v", got.Findings, want)
		}
		return got
	}
	// 用户 1 领 3 张（到上限）、用户 2 领 1 张、用户 3 领 2 张。
	seed := func(t *testing.T) {
		f.t = t
		c.clear()
		for user, n := range map[int64]int{1: 3, 2: 1, 3: 2} {
			for range n {
				c.claim(user)
			}
		}
	}
	const b = couponTestBatch

	t.Run("consistent", func(t *testing.T) {
		seed(t)
		if got := check(t, 0, nil); got.Truncated || got.Database != "coupon" {
			t.Errorf("%+v", got)
		}
	})
	t.Run("empty database", func(t *testing.T) {
		f.t = t
		c.clear()
		check(t, 0, nil)
	})
	t.Run("batch counter ahead of the coupons", func(t *testing.T) {
		seed(t)
		f.exec(c.db, "UPDATE coupon_batch SET claimed = claimed + 1 WHERE batch_id = ?", b)
		check(t, 0, map[key][3]int64{{"batch_claimed", b, 0}: {7, 6, 1000}})
	})
	// 超发：券的张数超过了总量。计数列有 CHECK 挡着不会超，所以表现为“数出来的比总量多”。
	t.Run("more coupons than the batch total", func(t *testing.T) {
		seed(t)
		f.exec(c.db, "UPDATE coupon_batch SET total = 6 WHERE batch_id = ?", b)
		f.exec(c.db, `INSERT INTO user_coupon (user_coupon_id, user_id, batch_id, template_id, status, valid_from, valid_until, claim_key)
			VALUES (990001, 2, ?, 1, 1, '2020-01-01', '2040-01-01', 'extra')`, b)
		check(t, 0, map[key][3]int64{
			{"batch_claimed", b, 0}: {6, 7, 6}, {"batch_oversold", b, 0}: {6, 7, 6},
			{"user_claimed", b, 2}: {1, 2, couponTestLimit},
		})
	})
	t.Run("a coupon lost", func(t *testing.T) {
		seed(t)
		f.exec(c.db, "DELETE FROM user_coupon WHERE user_id = 3 LIMIT 1")
		check(t, 0, map[key][3]int64{
			{"batch_claimed", b, 0}: {6, 5, 1000}, {"user_claimed", b, 3}: {2, 1, couponTestLimit},
		})
	})
	// 每人限领被突破：三处计数互相对得上，只是超过了上限。
	t.Run("user over the per-user limit", func(t *testing.T) {
		seed(t)
		c.claim(1)
		check(t, 0, map[key][3]int64{{"user_over_limit", b, 1}: {4, 4, couponTestLimit}})
	})
	t.Run("coupons without a batch or a user counter", func(t *testing.T) {
		seed(t)
		f.exec(c.db, `INSERT INTO user_coupon (user_coupon_id, user_id, batch_id, template_id, status, valid_from, valid_until, claim_key)
			VALUES (990002, 9, 77, 1, 1, '2020-01-01', '2040-01-01', 'orphan')`)
		check(t, 0, map[key][3]int64{{"batch_missing", 77, 0}: {0, 1, 0}, {"user_missing", 77, 9}: {0, 1, 0}})
	})
	t.Run("truncated", func(t *testing.T) {
		seed(t)
		f.exec(c.db, "UPDATE user_batch_claim SET claimed = claimed + 1")
		got, err := CheckCouponCounts(t.Context(), f.topo.Coupon, 2)
		if err != nil {
			t.Fatal(err)
		}
		// 三个用户的计数都不对，只列两个；批次的那一条照常。
		n := 0
		for _, fd := range got.Findings {
			if fd.Kind == "user_claimed" {
				n++
			}
		}
		if !got.Truncated || n != 2 {
			t.Errorf("truncated %v, %d user findings: %+v", got.Truncated, n, got.Findings)
		}
		var sb strings.Builder
		got.writeText(&sb)
		if !strings.Contains(sb.String(), "(truncated)") || !strings.Contains(sb.String(), "user_claimed batch=1 user=") {
			t.Errorf("text:\n%s", sb.String())
		}
		rep := &Report{CouponCounts: got}
		if rep.Outstanding() != len(got.Findings) {
			t.Errorf("outstanding %d, want %d", rep.Outstanding(), len(got.Findings))
		}
	})
}
