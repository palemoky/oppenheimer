// Package sharding 计算订单数据的分片位置，不访问数据库。
//
// 数据分成 Slots 个逻辑分片（slot），分布在 DBs 个物理库上：
//
//	slot = 分片键 & (Slots-1)
//	db   = slot % DBs
//
// 成倍扩容（DBs 翻倍）时，slot s 从 s % DBs 号库搬到 s % (2*DBs) 号库：每个旧库恰好搬走一半 slot，
// 且只搬给一个新库（旧库号加 DBs），留下的 slot 库号不变。
//
// 订单号由 idgen 生成，最低 6 位是用户号的低 6 位（分片基因），所以按订单号和按用户号
// 算出的 slot 相同。表名带全局 slot 号（orders_3），一个 slot 的表可以整体搬到另一个库，
// 不用改名。布局的取舍见 ADR-0012。
package sharding

import (
	"fmt"
	"math/bits"

	"github.com/palemoky/oppenheimer/pkg/idgen"
)

// MaxSlots 是 slot 数的上限，等于分片基因能表示的取值个数。
const MaxSlots = 1 << 6

// Config 描述分片布局。两个数都必须是 2 的幂，且 DBs 不超过 Slots。
type Config struct {
	Slots int
	DBs   int
}

// OrderSlots 是订单数据的 slot 数（ADR-0012）。order 服务、对账工具和测试都引用这里，
// 不各写一份：两处不一致时，按另一种布局去读的一方会悄悄漏掉分片。
//
// 写成常量而不是配置：改它要拆表，是一次数据迁移，不是一次重启。
// 用常量而不是包级变量，是为了不让任何地方在运行时改掉它。
const OrderSlots = 8

// OrderLayout 返回订单数据在 dbs 个库上的分片布局。
//
// 库数不是常量（ADR-0015）：它等于部署配置里订单库 DSN 的个数，成倍扩容时从 2 变 4。
// 配置和数据对不上的风险由每个库里的 shard_meta 表挡住：order 启动时核对本库的序号和总库数，
// 不符就拒绝启动，见 services/order/internal/store.EnsureShardMeta。
func OrderLayout(dbs int) Config { return Config{Slots: OrderSlots, DBs: dbs} }

// CouponSlots 是用户券数据的 slot 数（ADR-0070）。和 OrderSlots 一样写成常量：改它要拆表。
// 它和订单的 slot 数相同只是都选了 8，两边互不依赖。
const CouponSlots = 8

// CouponLayout 返回用户券数据在 dbs 个分片库上的布局。库数等于部署配置里分片库 DSN 的个数，
// 由每个库的 shard_meta 核对（pkg/sharding/shardmeta）。券号、订单号都带用户的基因，
// 所以按用户（ForUser）和按券号、订单号（ForOrder）算出的是同一个 slot。
func CouponLayout(dbs int) Config { return Config{Slots: CouponSlots, DBs: dbs} }

// 商家维度订单索引的分片布局（ADR-0014）：4 个 slot 分在 2 个库上，按 merchant_id 分片。
// 它和订单的布局互相独立：同一个订单在订单库里按 user_id 落 slot，在索引库里按 merchant_id 落 slot。
const (
	MerchantIndexSlots = 4
	MerchantIndexDBs   = 2
)

// MerchantIndexLayout 返回商家维度订单索引的分片布局。
func MerchantIndexLayout() Config { return Config{Slots: MerchantIndexSlots, DBs: MerchantIndexDBs} }

// Router 按分片键计算 slot 和库号。零值不可用，用 New 构造。并发安全（只读）。
type Router struct {
	slots int
	dbs   int
}

// New 校验 cfg 并返回 Router。
func New(cfg Config) (*Router, error) {
	switch {
	case !isPow2(cfg.Slots) || cfg.Slots > MaxSlots:
		return nil, fmt.Errorf("sharding: slots %d must be a power of two in [1, %d]", cfg.Slots, MaxSlots)
	case !isPow2(cfg.DBs) || cfg.DBs > cfg.Slots:
		return nil, fmt.Errorf("sharding: dbs %d must be a power of two in [1, slots=%d]", cfg.DBs, cfg.Slots)
	}
	return &Router{slots: cfg.Slots, dbs: cfg.DBs}, nil
}

func isPow2(n int) bool { return n > 0 && bits.OnesCount(uint(n)) == 1 }

// Slots 返回 slot 总数。
func (r *Router) Slots() int { return r.slots }

// DBs 返回物理库数。
func (r *Router) DBs() int { return r.dbs }

// ForUser 返回用户的数据所在的 slot。
func (r *Router) ForUser(userID int64) int { return int(idgen.GeneOf(userID)) & (r.slots - 1) }

// ForMerchant 返回 merchantID 所在的 slot，用于按商家分片的布局。
func (r *Router) ForMerchant(merchantID int64) int {
	return int(idgen.GeneOf(merchantID)) & (r.slots - 1)
}

// ForOrder 返回订单所在的 slot，依据订单号里的分片基因。
// 对 idgen 以 user_id 为分片键生成的订单号，ForOrder(orderID) == ForUser(userID)。
func (r *Router) ForOrder(orderID int64) int { return int(idgen.Gene(orderID)) & (r.slots - 1) }

// DB 返回 slot 所在的库号。slot 越界时 panic：它只能来自 ForUser、ForOrder 或 SlotsOf。
func (r *Router) DB(slot int) int {
	if slot < 0 || slot >= r.slots {
		panic(fmt.Sprintf("sharding: slot %d out of range [0, %d)", slot, r.slots))
	}
	return slot % r.dbs
}

// SlotsOf 返回库 db 上的全部 slot，升序。
func (r *Router) SlotsOf(db int) []int {
	if db < 0 || db >= r.dbs {
		panic(fmt.Sprintf("sharding: db %d out of range [0, %d)", db, r.dbs))
	}
	out := make([]int, 0, r.slots/r.dbs)
	for s := db; s < r.slots; s += r.dbs {
		out = append(out, s)
	}
	return out
}

// Table 返回 slot 上的物理表名，例如 Table("orders", 3) == "orders_3"。
func Table(base string, slot int) string { return fmt.Sprintf("%s_%d", base, slot) }

// OrderPartition 返回“按订单所在的库分区”的 topic 上，这张订单的消息该去哪个分区：订单的 slot 对分区数取模
// （ADR-0044）。partitions <= 0 时返回 0。
//
// 库号是 slot 对库数取模，所以分区数是库数的整数倍时“分区 % 库数 == 库号”：一个分区里只有一个库的订单，
// 一个库不可用时停住的只是它自己的分区。这个条件由知道库数的一方核对（Router.CheckPartitions）；
// 算分区的一方不需要知道有几个库，所以 order 以外的服务（payment 发支付结果）只凭订单号就能算，
// 成倍扩容（ADR-0015）时也不用跟着改。
//
// 它只决定消息排在哪条队里，不决定订单在哪个库：调用方只能把它用在隔离上，正确性不能依赖消息一定在那个分区。
func OrderPartition(orderID int64, partitions int32) int32 {
	if partitions <= 0 {
		return 0
	}
	slot := int32(idgen.Gene(orderID)) & (OrderSlots - 1) //nolint:gosec // 基因小于 MaxSlots
	return slot % partitions
}

// CheckPartitions 核对一个按订单所在的库分区的 topic（OrderPartition）的分区数：必须是库数的整数倍，且不超过 slot 数。
// 不是整数倍时一个分区里会混进两个库的订单，隔离悄悄没了；比 slot 还多时多出来的分区永远没有消息。
func (r *Router) CheckPartitions(partitions int) error {
	if partitions <= 0 || partitions%r.dbs != 0 || partitions > r.slots {
		return fmt.Errorf("sharding: %d partitions cannot keep each db on its own partitions: "+
			"want a multiple of the %d dbs and at most the %d slots (ADR-0044)", partitions, r.dbs, r.slots)
	}
	return nil
}
