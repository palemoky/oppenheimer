package recon

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/palemoky/oppenheimer/pkg/merkle"
	"github.com/palemoky/oppenheimer/pkg/sharding"
)

// 本文件是各对的定义。每个投影写的是一条不变式：两侧按它投影之后应当是同一个集合。
// 不变式写错，对账就会漏报或误报，所以改这里之前先读设计文档 7.7。

// Pair 的名字。
const (
	PairReplica = "replica"
	PairIndex   = "index"
	PairPayment = "payment"
	PairStock   = "stock"
	PairArchive = "archive"
	// PairDispatch 核对已支付的配送订单和派单（设计文档 10b 的 5.8）。不在默认的几对里，要显式给出。
	PairDispatch = "dispatch"
	// PairCoupon 核对带券的订单和券服务里的占用（设计文档 8a 第 7 节）。不在默认的几对里，要显式给出。
	PairCoupon = "coupon"
	// ComparisonCouponHeld 是 PairCoupon 的第二个比对：券服务自己的两张表（锁定记录和用户券）。
	ComparisonCouponHeld = "coupon/held"
	// PairRefund 核对退款：订单服务的退款单、支付服务退的钱、券服务记的补贴退回（设计文档 8b（二）第 8 节）。
	// 不在默认的几对里，要显式给出。
	PairRefund = "refund"
	// ComparisonRefundPaid 是 PairRefund 的第二个比对：支付单上的已退金额和它成功的退款之和（支付库内）。
	ComparisonRefundPaid = "refund/paid"
	// ComparisonRefundCoupon 是 PairRefund 的第三个比对：带券订单的成功的退款单在券服务里都记了补贴退回。给了券的分片库才有。
	ComparisonRefundCoupon = "refund/coupon"
)

// PairNames 是全部的 Pair，按建议的执行顺序。
var PairNames = []string{PairReplica, PairIndex, PairPayment, PairStock, PairArchive, PairDispatch, PairCoupon, PairRefund}

// 状态码，与各服务表里的注释一致（proto 的枚举值）。
const (
	orderPendingPayment = 2
	orderPaid           = 3
	orderCancelled      = 4
	orderClosed         = 5
	orderFailed         = 6

	couponLockLocked   = 1
	couponLockRedeemed = 2
	// 整单退完、券已退回（ADR-0068）。只能从 REDEEMED 来。
	couponLockReturned = 4

	orderRefundSucceeded = 2
	orderRefundFailed    = 3

	paymentRefundSucceeded = 1

	userCouponLocked   = 2
	userCouponRedeemed = 3

	paymentSucceeded = 2

	reservationReserved  = 1
	reservationConfirmed = 2
)

// seededUserBase 是造数工具的用户号起点（seed.UserBase）。造出来的订单只在订单库和商家索引里，
// 在 payment、inventory 里没有对应的行，所以 payment、stock 两对要排除它们。
const seededUserBase int64 = 1 << 40

var notSeeded = "user_id < " + strconv.FormatInt(seededUserBase, 10)

func and(conds ...string) string {
	out := ""
	for _, c := range conds {
		if c == "" {
			continue
		}
		if out != "" {
			out += " AND "
		}
		out += c
	}
	return out
}

func intCol(name string) merkle.Column { return merkle.Column{Name: name, Expr: name} }
func nullInt(name string) merkle.Column {
	return merkle.Column{Name: name, Expr: name, Nullable: true}
}

func bytesCol(name string) merkle.Column {
	return merkle.Column{Name: name, Expr: name, Kind: merkle.Bytes}
}

// 订单库三张表的“除时间外的全部列”，用于主从和归档：两侧是同一份数据的原样拷贝。
// 冷库的表多一个 archived_at（时间，不比），payment_results_archive 的主键多了 order_id，列是一样的。
type tableSpec struct {
	base     string // 热库的表名前缀，带 slot 号
	cold     string // 冷库的表名
	id, cols []merkle.Column
}

var orderTables = []tableSpec{
	{
		base: "orders", cold: "orders_archive",
		id: []merkle.Column{intCol("order_id")},
		cols: []merkle.Column{
			intCol("user_id"), nullInt("merchant_id"), intCol("version"), intCol("status"), intCol("total_amount"),
			bytesCol("currency"), bytesCol("idempotency_key"), bytesCol("request_hash"), nullInt("payment_id"),
			{Name: "fail_reason", Expr: "fail_reason", Kind: merkle.Bytes, Nullable: true},
			intCol("user_coupon_id"), intCol("discount_amount"),
			// JSON 列：两侧是同一份数据的原样拷贝，MySQL 读出来的文本是规范化过的，按文本比。
			{Name: "coupons", Expr: "CAST(coupons AS CHAR)", Kind: merkle.Bytes, Nullable: true},
		},
	},
	{
		base: "order_items", cold: "order_items_archive",
		id:   []merkle.Column{intCol("order_id"), intCol("sku_id")},
		cols: []merkle.Column{intCol("quantity"), intCol("unit_price"), intCol("discount_amount")},
	},
	{
		// 热表的主键是 payment_id，按订单号的范围走 idx_payment_results_order。
		base: "payment_results", cold: "payment_results_archive",
		id:   []merkle.Column{intCol("order_id"), intCol("payment_id")},
		cols: []merkle.Column{intCol("succeeded"), intCol("amount"), intCol("disposition")},
	},
}

type builder struct {
	topo   Topology
	router *sharding.Router
}

// hot 对订单库的每个 slot 调用一次 mk，返回各 slot 的表。dbs 是按库序号排列的连接。
func (b *builder) hot(dbs []*DB, mk func(slot int) (from, where string)) []Table {
	var out []Table
	for i, db := range dbs {
		for _, slot := range b.router.SlotsOf(i) {
			from, where := mk(slot)
			out = append(out, Table{DB: db, Label: db.Name + "." + from, From: from, Where: where, RangeIndexed: true})
		}
	}
	return out
}

// readers 返回读订单库用的连接：有从库用从库。
func (b *builder) readers() []*DB {
	if len(b.topo.OrderReplicas) > 0 {
		return b.topo.OrderReplicas
	}
	return b.topo.OrderPrimaries
}

// hotAndCold 返回“热库各 slot 加冷库”的表。没有冷库时只有热库。
func (b *builder) hotAndCold(mkHot func(slot int) (from, where string), coldFrom, coldWhere string) []Table {
	return b.hotAndColdOn(b.readers(), mkHot, coldFrom, coldWhere)
}

func (b *builder) hotAndColdOn(dbs []*DB, mkHot func(slot int) (from, where string), coldFrom, coldWhere string) []Table {
	out := b.hot(dbs, mkHot)
	if a := b.topo.Archive; a != nil {
		out = append(out, Table{DB: a, Label: a.Name + "." + coldFrom, From: coldFrom, Where: coldWhere, RangeIndexed: true})
	}
	return out
}

// Build 按名字构造 Pair。topo 里缺它需要的库时返回错误。
func Build(name string, topo Topology) (Pair, error) {
	if len(topo.OrderPrimaries) == 0 {
		return Pair{}, errors.New("recon: no order databases")
	}
	if n := len(topo.OrderReplicas); n != 0 && n != len(topo.OrderPrimaries) {
		return Pair{}, fmt.Errorf("recon: %d order replicas for %d primaries", n, len(topo.OrderPrimaries))
	}
	router, err := sharding.New(sharding.OrderLayout(len(topo.OrderPrimaries)))
	if err != nil {
		return Pair{}, fmt.Errorf("recon: order shard router: %w", err)
	}
	b := &builder{topo: topo, router: router}
	switch name {
	case PairReplica:
		return b.replica()
	case PairIndex:
		return b.index()
	case PairPayment:
		return b.payment()
	case PairStock:
		return b.stock()
	case PairArchive:
		return b.archive()
	case PairDispatch:
		return b.dispatch()
	case PairCoupon:
		return b.coupon()
	case PairRefund:
		return b.refund()
	}
	return Pair{}, fmt.Errorf("recon: unknown pair %q", name)
}

// replica：从库是主库的原样拷贝。三张表各比一次，所有库的 slot 加在一起。
func (b *builder) replica() (Pair, error) {
	if len(b.topo.OrderReplicas) == 0 {
		return Pair{}, errors.New("recon: pair replica needs the order replicas")
	}
	p := Pair{Name: PairReplica}
	for _, t := range orderTables {
		mk := func(slot int) (string, string) { return sharding.Table(t.base, slot), "" }
		p.Comparisons = append(p.Comparisons, Comparison{
			Name:  PairReplica + "/" + t.base,
			Left:  Side{Name: "primary", Tables: b.hot(b.topo.OrderPrimaries, mk), Key: "order_id", ID: t.id, Cols: t.cols},
			Right: &Side{Name: "replica", Tables: b.hot(b.topo.OrderReplicas, mk), Key: "order_id", ID: t.id, Cols: t.cols},
		})
	}
	return p, nil
}

// archive：归档是搬家，“热库加冷库”在归档前后是同一个集合。右侧是归档前存下来的树。
//
// 热库读主库：和文件比没有逐行比，也就没有复查，从库落后造成的在途差异没有地方过滤。
// 同样的原因，存快照和比对都要在归档任务没有在跑的时候做：热库和冷库不是同一时刻扫的，
// 两次扫描之间被搬走的订单会被数两次或一次都没数到。
func (b *builder) archive() (Pair, error) {
	if b.topo.Archive == nil {
		return Pair{}, errors.New("recon: pair archive needs the archive database")
	}
	p := Pair{Name: PairArchive}
	for _, t := range orderTables {
		mk := func(slot int) (string, string) { return sharding.Table(t.base, slot), "" }
		p.Comparisons = append(p.Comparisons, Comparison{
			Name: PairArchive + "/" + t.base,
			Left: Side{Name: "hot + cold", Tables: b.hotAndColdOn(b.topo.OrderPrimaries, mk, t.cold, ""), Key: "order_id", ID: t.id, Cols: t.cols},
		})
	}
	return p, nil
}

// index：每个有商家的订单（热库或冷库）在商家索引里恰好有一行，五个列相同；索引里没有别的行。
// 索引行的 src_version 是它同步到的订单行版本，追平之后等于订单行的 version。
func (b *builder) index() (Pair, error) {
	if len(b.topo.MerchantIndex) != sharding.MerchantIndexDBs {
		return Pair{}, fmt.Errorf("recon: pair index needs %d merchant index databases, got %d", sharding.MerchantIndexDBs, len(b.topo.MerchantIndex))
	}
	ir, err := sharding.New(sharding.MerchantIndexLayout())
	if err != nil {
		return Pair{}, fmt.Errorf("recon: merchant index shard router: %w", err)
	}
	id := []merkle.Column{intCol("order_id")}
	const hasMerchant = "merchant_id IS NOT NULL"
	left := Side{
		Name:   "orders",
		Tables: b.hotAndCold(func(slot int) (string, string) { return sharding.Table("orders", slot), hasMerchant }, "orders_archive", hasMerchant),
		Key:    "order_id", ID: id,
		Cols: []merkle.Column{intCol("merchant_id"), intCol("user_id"), intCol("status"), intCol("total_amount"), intCol("version")},
	}
	right := Side{
		Name: "merchant index", Key: "order_id", ID: id,
		Cols: []merkle.Column{intCol("merchant_id"), intCol("user_id"), intCol("status"), intCol("total_amount"), {Name: "version", Expr: "src_version"}},
	}
	for i, db := range b.topo.MerchantIndex {
		for _, slot := range ir.SlotsOf(i) {
			from := sharding.Table("merchant_orders", slot)
			// 主键是 (merchant_id, order_id)，没有以订单号开头的索引。
			right.Tables = append(right.Tables, Table{DB: db, Label: db.Name + "." + from, From: from})
		}
	}
	return Pair{Name: PairIndex, Comparisons: []Comparison{{Name: PairIndex, Left: left, Right: &right, Repairable: true}}}, nil
}

// payment：付清的订单和成功的支付单一一对应，支付单号、金额、币种相同（load verify 的第 7、8 项）。
//
// 订单 PAID 而支付单不是 SUCCEEDED（或没有）表现为“只在左”；支付单 SUCCEEDED 而订单不是 PAID
// 表现为“只在右”（正常的中间状态是订单已关单、支付单等着被退款，过了水位线还在就是没退）。
func (b *builder) payment() (Pair, error) {
	if b.topo.Payment == nil {
		return Pair{}, errors.New("recon: pair payment needs the payment database")
	}
	id := []merkle.Column{intCol("order_id")}
	where := and("status = "+strconv.Itoa(orderPaid), notSeeded)
	left := Side{
		Name:   "paid orders",
		Tables: b.hotAndCold(func(slot int) (string, string) { return sharding.Table("orders", slot), where }, "orders_archive", where),
		Key:    "order_id", ID: id,
		// PAID 的订单 payment_id 不应为 NULL；照实投影，为 NULL 时表现为两边不同。
		Cols: []merkle.Column{nullInt("payment_id"), {Name: "amount", Expr: "total_amount"}, bytesCol("currency")},
	}
	right := Side{
		Name: "succeeded payments", Key: "order_id", ID: id,
		Tables: []Table{{
			DB: b.topo.Payment, Label: b.topo.Payment.Name + ".payments", From: "payments",
			Where: and("status = "+strconv.Itoa(paymentSucceeded), notSeeded), RangeIndexed: true, // uk_payments_order
		}},
		Cols: []merkle.Column{intCol("payment_id"), intCol("amount"), bytesCol("currency")},
	}
	return Pair{Name: PairPayment, Comparisons: []Comparison{{Name: PairPayment, Left: left, Right: &right}}}, nil
}

// stock：占着库存的订单明细和没有释放的预占明细一一对应，数量、单价、“占着还是已售”相同
// （load verify 的第 4 到 6 项，细到每个订单的每个 SKU）。
//
// 两侧都把“已释放”投影成“没有这一行”：订单侧只取 PENDING_PAYMENT 和 PAID，预占侧只取 RESERVED 和
// CONFIRMED。这样预占之前就失败的订单（没有预占记录）和先释放后失败的订单（预占记录是 RELEASED）是一回事。
// 订单已取消而预占没释放表现为“只在右”，订单付清而预占被释放表现为“只在左”。
func (b *builder) stock() (Pair, error) {
	if b.topo.Inventory == nil {
		return Pair{}, errors.New("recon: pair stock needs the inventory database")
	}
	id := []merkle.Column{{Name: "order_id", Expr: "i.order_id"}, {Name: "sku_id", Expr: "i.sku_id"}}
	cols := func(state string) []merkle.Column {
		return []merkle.Column{
			{Name: "quantity", Expr: "i.quantity"},
			{Name: "unit_price", Expr: "i.unit_price"},
			// 1 占着（未支付），2 已售。
			{Name: "state", Expr: state},
		}
	}
	join := func(items, orders string) string {
		return items + " i JOIN " + orders + " o ON o.order_id = i.order_id"
	}
	where := and(fmt.Sprintf("o.status IN (%d, %d)", orderPendingPayment, orderPaid), "o."+notSeeded)
	left := Side{
		Name: "order items holding stock",
		Tables: b.hotAndCold(func(slot int) (string, string) {
			return join(sharding.Table("order_items", slot), sharding.Table("orders", slot)), where
		}, join("order_items_archive", "orders_archive"), where),
		Key: "i.order_id", ID: id,
		Cols: cols(fmt.Sprintf("CASE o.status WHEN %d THEN 2 ELSE 1 END", orderPaid)),
	}
	right := Side{
		Name: "reservations not released", Key: "i.order_id", ID: id,
		Tables: []Table{{
			DB: b.topo.Inventory, Label: b.topo.Inventory.Name + ".reservation_item",
			From:         "reservation_item i JOIN reservation o ON o.order_id = i.order_id",
			Where:        fmt.Sprintf("o.status IN (%d, %d)", reservationReserved, reservationConfirmed),
			RangeIndexed: true,
		}},
		Cols: cols(fmt.Sprintf("CASE o.status WHEN %d THEN 2 ELSE 1 END", reservationConfirmed)),
	}
	return Pair{Name: PairStock, Comparisons: []Comparison{{Name: PairStock, Left: left, Right: &right}}}, nil
}

// dispatch：已支付的配送订单和派单一一对应，用户和门店相同（设计文档 10b 的 5.8，ADR-0064 的“后果”）。
//
// 这两份数据在两个库里，靠 order.events 的 paid 事件传递，没有事务保证。订单已支付而没有派单表现为“只在左”：
// paid 事件丢了、进了死信，或者 location 的消费停住了。有派单而订单不是已支付表现为“只在右”，不该出现
// （订单的已支付是终态）。派单走到哪一步（待派、已派、送达、失败）不比：订单库里没有对应的东西。
//
// 两点和别的对不一样：
//
//   - 左侧只有热库。order_delivery 是工作表，归档时跟着订单删掉、不进冷库（设计文档 10b 第 11 节），所以已归档的
//     配送订单在左侧没有行，它们的派单会表现为“只在右”。**这一对要带 -since 或 -from 跑，窗口短于归档的年龄**；
//     全量跑只在没有归档过的环境里有意义。
//   - 不比收货坐标。它是用户的住址，而报告里会打出差异行的列值；坐标对不上的后果也只是骑手送错地方，
//     不是这一对要守的“每一单都有人管”。
//
// 派单是付款之后异步建的：付款晚于水位线的订单（下单早、付款晚）第一次读可能还没有派单，靠复查（-recheck）滤掉。
func (b *builder) dispatch() (Pair, error) {
	if b.topo.Location == nil {
		return Pair{}, errors.New("recon: pair dispatch needs the location database")
	}
	id := []merkle.Column{{Name: "order_id", Expr: "d.order_id"}}
	where := and("o.status = "+strconv.Itoa(orderPaid), "o."+notSeeded)
	left := Side{
		Name: "paid orders with delivery",
		Tables: b.hot(b.readers(), func(slot int) (string, string) {
			return sharding.Table("order_delivery", slot) + " d JOIN " + sharding.Table("orders", slot) + " o ON o.order_id = d.order_id", where
		}),
		Key: "d.order_id", ID: id,
		Cols: []merkle.Column{{Name: "user_id", Expr: "o.user_id"}, {Name: "store_id", Expr: "d.store_id"}},
	}
	right := Side{
		Name: "dispatches", Key: "d.order_id", ID: id,
		Tables: []Table{{
			DB: b.topo.Location, Label: b.topo.Location.Name + ".dispatches", From: "dispatches d",
			Where: "d." + notSeeded, RangeIndexed: true, // 主键
		}},
		Cols: []merkle.Column{{Name: "user_id", Expr: "d.user_id"}, {Name: "store_id", Expr: "d.store_id"}},
	}
	return Pair{Name: PairDispatch, Comparisons: []Comparison{{Name: PairDispatch, Left: left, Right: &right}}}, nil
}

// coupon：占着券的订单和券服务里没有释放的锁定记录一一对应，用户、用的每一张券和它各自减的金额、总优惠、币种、
// “占着还是已核销”相同（设计文档 8a 第 7 节的前两对，8b（一）第 8 节）。
//
// 订单和券在两个库里，靠 order.events 传递，没有事务保证。写法和 stock 一样，两侧都把“已释放”投影成
// “没有这一行”：订单侧只取带券的 PENDING_PAYMENT 和 PAID，券侧只取 LOCKED 和 REDEEMED。所以设计里的两对
// 是这一个比对的两个方向：
//
//   - 只在左：订单占着券，券服务里没有（或者已经释放了）。
//   - 只在右：券被一笔订单占着，而那笔订单不存在、没有成，或者已经取消、关单、失败了。这是“订单取消了券没退”。
//   - 两边不同，state 一边是 2 一边是 1：订单付了款而券还没核销（或者反过来）。
//
// 一笔订单可以用两张券，键仍然是订单号（一笔订单一行），券在 coupons 这一列里：“券号:优惠”按券号从小到大连起来。
// 订单侧从 orders 的 coupons 列（JSON）展开，券侧从 coupon_lock_item 聚合。两侧都有“没有明细”的行：
// 加这一列之前、以及升级途中旧版本写的，那时一笔订单只有一张券，就用行上的券号和总优惠。
// 订单侧只有一张券时也用总优惠，不看 JSON 里记的（理由见 order 的 store.orderCoupons）。
//
// 核销和释放是异步的：刚付款、刚取消的订单会短暂地对不上，靠复查（-recheck）滤掉。券锁住之后、订单写成
// 待支付之前的那一小段（订单还是 CREATING）也是，它只发生在水位线之后的订单上。
//
// 这一个比对的差异可以修（Repairable）：按订单此刻的状态重放一次核销或释放，见 CouponRepairer。
//
// 第二个比对（coupon/held）是券服务自己的不变式：没有释放的锁定记录锁着的券，正是记着这笔订单的 LOCKED、REDEEMED
// 的用户券，一张不多一张不少，状态一致。这几张表在一个事务里改，正常不会不一致；比它是因为用户看到的是用户券那一行，
// 第一个比对看的是锁定记录。键也是订单号：右侧把用户券按订单号聚合成一行，同一笔订单的几张券状态不一样
// （一张核销了一张还锁着）或者不是同一个用户的时 state 是 0，和左侧一定不同。
// 用户券上没有以订单号开头的索引，所以右侧不是 RangeIndexed：每一层要展开的节点合成一条全表扫描的语句。
//
// 退款（设计文档 8b（二）第 6 节）给这两个比对各加了一条：
//
//   - 整单退完的订单仍然是 PAID（退款不改订单状态），它的锁定记录是 RETURNED。第一个比对的券侧把 RETURNED
//     和 REDEEMED 一样算作“已核销”：订单和券服务对“这笔订单用了哪几张券、各减了多少”的认识仍然要一样。
//   - RETURNED 的锁定记录不再要求券在这笔订单名下：没过期的券已经回到 AVAILABLE（可能又被别的订单用了），
//     过期的留在 REDEEMED、仍然记着这笔订单。所以第二个比对两侧都不含它：左侧不取 RETURNED 的锁定记录，
//     右侧不取“所属订单的锁定记录是 RETURNED”的用户券。
//
// 用户券分片之后（设计文档 8b（四）第 6 节），券那一侧是各分片库里每个 slot 的一组表（coupon_lock_N、
// coupon_lock_item_N、user_coupon_N），和订单侧一样各表的摘要相加。订单号、券号带用户的基因，同一笔订单的这几张表
// 在同一个 slot、同一个库里，所以上面的连接和子查询都只在一个 slot 里，不跨库。全局库在这两个比对里不读，
// 只有计数核对（CheckCouponCounts）读它。
func (b *builder) coupon() (Pair, error) {
	if b.topo.Coupon == nil {
		return Pair{}, errors.New("recon: pair coupon needs the coupon database")
	}
	cr, err := couponRouter(b.topo)
	if err != nil {
		return Pair{}, fmt.Errorf("recon: pair coupon: %w", err)
	}
	id := []merkle.Column{intCol("order_id")}
	// 1 占着（未支付），2 已核销。
	state := func(expr string) merkle.Column { return merkle.Column{Name: "state", Expr: expr} }
	coupons := func(expr string) merkle.Column { return merkle.Column{Name: "coupons", Expr: expr, Kind: merkle.Bytes} }
	held := fmt.Sprintf("l.status IN (%d, %d)", couponLockLocked, couponLockRedeemed)
	heldOrReturned := fmt.Sprintf("l.status IN (%d, %d, %d)", couponLockLocked, couponLockRedeemed, couponLockReturned)

	where := and("user_coupon_id > 0", fmt.Sprintf("status IN (%d, %d)", orderPendingPayment, orderPaid), notSeeded)
	orders := Side{
		Name:   "orders holding a coupon",
		Tables: b.hotAndCold(func(slot int) (string, string) { return sharding.Table("orders", slot), where }, "orders_archive", where),
		Key:    "order_id", ID: id,
		Cols: []merkle.Column{
			intCol("user_id"),
			coupons(`CASE WHEN coupons IS NULL OR JSON_LENGTH(coupons) = 1 THEN CONCAT(user_coupon_id, ':', discount_amount)
				ELSE (SELECT GROUP_CONCAT(CONCAT(j.id, ':', j.discount) ORDER BY j.id SEPARATOR ',')
				        FROM JSON_TABLE(coupons, '$[*]' COLUMNS (id BIGINT PATH '$.id', discount BIGINT PATH '$.discount')) j) END`),
			{Name: "discount", Expr: "discount_amount"},
			bytesCol("currency"),
			state(fmt.Sprintf("CASE status WHEN %d THEN 2 ELSE 1 END", orderPaid)),
		},
	}
	// 锁定记录每个 slot 一张表，同一笔订单的明细在同一个 slot 的明细表里。一侧的列对各表是同一个表达式，
	// 不能写引用表名的相关子查询，所以每张表的 FROM 用 LATERAL 连上本 slot 的明细聚合（每行一次，和相关子查询一样），
	// 列只引用别名：l 是锁定记录，li.agg 是明细聚合出来的串（没有明细时是 NULL）。锁定记录按主键取范围（RangeIndexed）。
	lockTables := func(agg, where string) []Table {
		return b.couponTables(cr, "coupon_lock", true, func(slot int) (string, string) {
			return fmt.Sprintf(`%s l LEFT JOIN LATERAL (SELECT %s AS agg FROM %s i WHERE i.order_id = l.order_id) li ON TRUE`,
				sharding.Table("coupon_lock", slot), agg, sharding.Table("coupon_lock_item", slot)), where
		})
	}
	locks := Side{
		Name: "coupon locks not released", Key: "l.order_id", ID: []merkle.Column{{Name: "order_id", Expr: "l.order_id"}},
		Tables: lockTables(`GROUP_CONCAT(CONCAT(i.user_coupon_id, ':', i.discount) ORDER BY i.user_coupon_id SEPARATOR ',')`,
			and(heldOrReturned, "l."+notSeeded)),
		Cols: []merkle.Column{
			{Name: "user_id", Expr: "l.user_id"},
			coupons(`COALESCE(li.agg, CONCAT(l.user_coupon_id, ':', l.discount))`),
			{Name: "discount", Expr: "l.discount"},
			{Name: "currency", Expr: "l.currency", Kind: merkle.Bytes},
			state(fmt.Sprintf("CASE l.status WHEN %d THEN 1 ELSE 2 END", couponLockLocked)),
		},
	}

	// 用的券号，从小到大用逗号连起来。
	ids := func(expr string) merkle.Column {
		return merkle.Column{Name: "coupon_ids", Expr: expr, Kind: merkle.Bytes}
	}
	lockSide := Side{
		Name: "coupon locks not released", Key: "l.order_id", ID: []merkle.Column{{Name: "order_id", Expr: "l.order_id"}},
		Tables: lockTables(`GROUP_CONCAT(i.user_coupon_id ORDER BY i.user_coupon_id SEPARATOR ',')`, held),
		Cols: []merkle.Column{
			{Name: "user_id", Expr: "l.user_id"},
			ids(`COALESCE(li.agg, CONCAT(l.user_coupon_id))`),
			state(fmt.Sprintf("CASE l.status WHEN %d THEN 2 ELSE 1 END", couponLockRedeemed)),
		},
	}
	// 一个 slot 的用户券按订单号聚合，“所属订单的锁定记录是 RETURNED”在同一个 slot 的锁定记录表里查。
	userCoupons := Side{
		Name: "coupons locked or redeemed", Key: "order_id", ID: id,
		Tables: b.couponTables(cr, "user_coupon", false, func(slot int) (string, string) {
			return fmt.Sprintf(`(SELECT u.order_id, MIN(u.user_id) AS user_id,
				       GROUP_CONCAT(u.user_coupon_id ORDER BY u.user_coupon_id SEPARATOR ',') AS coupon_ids,
				       CASE WHEN MIN(u.status) <> MAX(u.status) OR MIN(u.user_id) <> MAX(u.user_id) THEN 0
				            WHEN MIN(u.status) = %d THEN 2 ELSE 1 END AS state
				  FROM %s u
				 WHERE u.status IN (%d, %d)
				   AND NOT EXISTS (SELECT 1 FROM %s l WHERE l.order_id = u.order_id AND l.status = %d)
				 GROUP BY u.order_id) held_coupons`,
				userCouponRedeemed, sharding.Table("user_coupon", slot), userCouponLocked, userCouponRedeemed,
				sharding.Table("coupon_lock", slot), couponLockReturned), ""
		}),
		Cols: []merkle.Column{intCol("user_id"), ids("coupon_ids"), state("state")},
	}
	return Pair{Name: PairCoupon, Comparisons: []Comparison{
		{Name: PairCoupon, Left: orders, Right: &locks, Repairable: true},
		{Name: ComparisonCouponHeld, Left: lockSide, Right: &userCoupons},
	}}, nil
}

// couponTables 对券的分片库的每个 slot 调用一次 mk，返回各 slot 的表（和 hot 对订单库做的一样）。base 是报告里用的表名前缀。
// 同一笔订单的锁定记录、明细、用户券、退款分摊都在同一个 slot 的表里，所以 mk 里的连接、子查询不跨库。
func (b *builder) couponTables(r *sharding.Router, base string, rangeIndexed bool, mk func(slot int) (from, where string)) []Table {
	var out []Table
	for i, db := range b.topo.CouponShards {
		for _, slot := range r.SlotsOf(i) {
			from, where := mk(slot)
			out = append(out, Table{DB: db, Label: db.Name + "." + sharding.Table(base, slot), From: from, Where: where, RangeIndexed: rangeIndexed})
		}
	}
	return out
}

// refund：退款在三个服务里各记了一笔，靠事件传递，没有事务保证（设计文档 8b（二）第 8 节，ADR-0068）。
//
// 第一个比对（refund）：订单服务里出了结果的退款单和支付服务记的退款一一对应，键是（订单号，退款单号），
// 比用户、支付单号、金额、币种和“成功还是失败”。
//
//   - 只在右：支付服务处理了（钱可能已经退了），订单服务的退款单还在处理中（或者没有）。正常只是一小会儿：
//     refund_completed 还在路上，靠复查（-recheck）滤掉；一直在就是那条事件丢了或者进了死信。
//   - 只在左：订单服务说退完了，支付服务没有记录。不该出现。
//   - 两边不同：金额或者结果对不上。
//
// 处理中的退款单两侧都没有行（订单侧不取 PROCESSING，支付侧还没处理），所以“请求丢了、退款单一直停在处理中”
// 这一种这里看不到；它由订单服务的指标和告警去发现，不是两个库对不对得上的问题。
// 左侧只有热库：有退款单的订单不归档（order 的 store.ListArchivable）。
//
// 第二个比对（refund/paid）是支付库自己的不变式：支付单上的已退金额等于它成功的退款之和，并且不超过收的钱。
// 这两处在一个事务里改，正常不会不一致；比它是因为用户看到的是支付单上那个数，第一个比对看的是退款记录。
// 0 分的退款不动已退金额，两侧都把“一共退了 0”投影成没有这一行。
//
// 第三个比对（refund/coupon，给了券的分片库才有，读的是各 slot 的 coupon_refund_N）：带券的订单里成功的退款单，在券服务里都记了补贴退回，
// 涉及的行数相同。“只在左”是 refunded 事件丢了或者进了死信。券服务每张券退回多少不在这里比：
// 订单库里没有每张券在每一行上减了多少，那是券服务自己的数（它的测试守着“退完时一分不差”）。
func (b *builder) refund() (Pair, error) {
	p := b.topo.Payment
	if p == nil {
		return Pair{}, errors.New("recon: pair refund needs the payment database")
	}
	id := []merkle.Column{intCol("order_id"), intCol("refund_id")}
	// 1 成功，2 失败。
	state := func(expr string) merkle.Column { return merkle.Column{Name: "state", Expr: expr} }
	done := fmt.Sprintf("status IN (%d, %d)", orderRefundSucceeded, orderRefundFailed)
	orderSide := Side{
		Name:   "refunds with a result",
		Tables: b.hot(b.readers(), func(slot int) (string, string) { return sharding.Table("refunds", slot), done }),
		Key:    "order_id", ID: id,
		Cols: []merkle.Column{
			intCol("user_id"), intCol("payment_id"), intCol("amount"), bytesCol("currency"),
			state(fmt.Sprintf("CASE status WHEN %d THEN 1 ELSE 2 END", orderRefundSucceeded)),
		},
	}
	paySide := Side{
		Name: "refunds handled by payment", Key: "order_id", ID: id,
		Tables: []Table{{DB: p, Label: p.Name + ".refunds", From: "refunds", RangeIndexed: true}}, // idx_refunds_order
		Cols: []merkle.Column{
			intCol("user_id"), intCol("payment_id"), intCol("amount"), bytesCol("currency"),
			state(fmt.Sprintf("CASE status WHEN %d THEN 1 ELSE 2 END", paymentRefundSucceeded)),
		},
	}

	payID := []merkle.Column{intCol("order_id"), intCol("payment_id")}
	payments := Side{
		Name: "payments with refunds", Key: "order_id", ID: payID,
		Tables: []Table{{DB: p, Label: p.Name + ".payments", From: "payments", Where: "refunded_amount <> 0", RangeIndexed: true}}, // uk_payments_order
		// over 是“退的比收的多”，右侧恒为 0：出现就是两边不同。
		Cols: []merkle.Column{intCol("refunded_amount"), {Name: "over", Expr: "refunded_amount > amount"}},
	}
	sums := Side{
		Name: "succeeded refunds per payment", Key: "order_id", ID: payID,
		Tables: []Table{{
			DB: p, Label: p.Name + ".refunds",
			From: fmt.Sprintf(`(SELECT order_id, payment_id, SUM(amount) AS refunded_amount
				  FROM refunds WHERE status = %d GROUP BY order_id, payment_id HAVING SUM(amount) <> 0) refund_sums`, paymentRefundSucceeded),
		}},
		Cols: []merkle.Column{intCol("refunded_amount"), {Name: "over", Expr: "0"}},
	}
	pair := Pair{Name: PairRefund, Comparisons: []Comparison{
		{Name: PairRefund, Left: orderSide, Right: &paySide},
		{Name: ComparisonRefundPaid, Left: payments, Right: &sums},
	}}

	if b.topo.Coupon != nil || len(b.topo.CouponShards) > 0 {
		// 这一个比对只读分片库；给了全局库而没给分片库时报错，不悄悄少一个比对。
		cr, err := couponRouter(b.topo)
		if err != nil {
			return Pair{}, fmt.Errorf("recon: pair refund: %w", err)
		}
		cid := []merkle.Column{{Name: "order_id", Expr: "r.order_id"}, {Name: "refund_id", Expr: "r.refund_id"}}
		lines := func(expr string) merkle.Column { return merkle.Column{Name: "lines", Expr: expr} }
		// 行数要数明细表，每个 slot 的表名不同，所以写成按退款单聚合好的派生表。订单号上的范围条件由 MySQL 下推到
		// 派生表里（条件在分组列上），退款单的表也小。
		withCoupons := Side{
			Name: "succeeded refunds of orders with coupons",
			Tables: b.hot(b.readers(), func(slot int) (string, string) {
				return fmt.Sprintf(`(SELECT x.order_id, x.refund_id, COUNT(*) AS line_count
					  FROM %s x JOIN %s o ON o.order_id = x.order_id JOIN %s i ON i.refund_id = x.refund_id
					 WHERE x.status = %d AND o.user_coupon_id > 0 GROUP BY x.order_id, x.refund_id) r`,
					sharding.Table("refunds", slot), sharding.Table("orders", slot), sharding.Table("refund_items", slot), orderRefundSucceeded), ""
			}),
			Key: "r.order_id", ID: cid,
			Cols: []merkle.Column{lines("r.line_count")},
		}
		recorded := Side{
			Name: "refunds recorded by coupon", Key: "r.order_id", ID: cid,
			Tables: b.couponTables(cr, "coupon_refund", false, func(slot int) (string, string) {
				return fmt.Sprintf(`(SELECT order_id, refund_id, COUNT(DISTINCT sku_id) AS line_count FROM %s GROUP BY order_id, refund_id) r`,
					sharding.Table("coupon_refund", slot)), ""
			}),
			Cols: []merkle.Column{lines("r.line_count")},
		}
		pair.Comparisons = append(pair.Comparisons, Comparison{Name: ComparisonRefundCoupon, Left: withCoupons, Right: &recorded})
	}
	return pair, nil
}
