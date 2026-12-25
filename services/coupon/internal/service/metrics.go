package service

import (
	"strconv"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/pkg/sharding"
	"github.com/palemoky/oppenheimer/pkg/stockgate"
)

// 券的业务指标。不按用户、批次、券号打标签：它们放在日志和 span 上。
var (
	meter = otelx.Meter("github.com/palemoky/oppenheimer/services/coupon/internal/service")

	couponsClaimed = otelx.Counter(meter, "coupon.claimed",
		"领到的券的张数（新领到的；幂等重放不计）")
	claimRejections = otelx.Counter(meter, "coupon.claim.rejections",
		"领券被业务拒绝的次数，按原因码分")
	couponsLocked = otelx.Counter(meter, "coupon.locked",
		"被订单锁定的券的张数（新的锁定；幂等重放不计）")
	lockRejections = otelx.Counter(meter, "coupon.lock.rejections",
		"锁券被业务拒绝的次数，按原因码分")
	couponsRedeemed = otelx.Counter(meter, "coupon.redeemed",
		"核销的券的张数（LOCKED 转为 REDEEMED；幂等重放不计）")
	couponsReleased = otelx.Counter(meter, "coupon.released",
		"释放的券的张数（LOCKED 转回 AVAILABLE；幂等重放和空回滚不计）")
	couponsReturned = otelx.Counter(meter, "coupon.returned",
		"整单退款后退回给用户的券的张数（REDEEMED 转回 AVAILABLE；过期没退的和幂等重放不计）")
	refundsRecorded = otelx.Counter(meter, "coupon.refunds",
		"记下补贴退回的退款笔数（幂等重放不计）")
	couponsExpired = otelx.Counter(meter, "coupon.expired",
		"过期任务改成 EXPIRED 的券的张数")
	expireRounds = otelx.Counter(meter, "coupon.expire.rounds",
		"过期任务跑过的轮数，按结果分：ok、skipped（别的实例在做）、error")
	// 这个数来自过期任务自己找候选的那条查询，不另外查库。没轮到的实例（skipped）记 0，
	// 所以几个实例里取最大的就是正在做的那个实例看到的值。查询失败的那一轮不记，它停在上一次的值上：
	// 任务坏了要看 coupon.expire.rounds 的 error。
	expireLag = otelx.Gauge(meter, "coupon.expire.lag",
		"过期任务每一轮开始时，最早该过期而还没过期的券已经超期多少秒；没有这样的券时是 0")
	// 一轮的结果（上面那个）看不出“两个库里只有一个在做”：另一个库的互斥锁被卡住的连接占着时每一轮仍然是 ok。
	// 所以每个库做完一遍单独记一次。标签 db 是分片库的序号，个数是部署时定的（现在 2 个，最多 8 个）。
	expireDBRuns = otelx.Counter(meter, "coupon.expire.db.runs",
		"过期任务在一个分片库上做完一遍的次数（拿到这个库的互斥锁、每个 slot 都没有出错），按库的序号分")
	quotaGrants = otelx.Counter(meter, "coupon.quota.grants",
		"从全局库的批次里给一个 slot 分出一份配额的次数（全局那一行被改的次数）")
	remindersSent = otelx.Counter(meter, "coupon.reminders",
		"写进本地消息表的到期提醒的条数（一个用户一条）")
	couponsReminded = otelx.Counter(meter, "coupon.reminded",
		"进了到期提醒的券的张数")
	discountLocked = otelx.Counter(meter, "coupon.discount.locked",
		"新锁定的券减掉的金额之和，单位是最小货币单位（分）")

	// 领券第二版（设计文档 8b（五），ADR-0072）。coupon.claimed 在两版里都是“写进库里的张数”：
	// 第二版在落库时记，受理时记的是 coupon.claim.admitted。两个数的差是还在路上的，加上丢掉的。
	claimsAdmitted = otelx.Counter(meter, "coupon.claim.admitted",
		"闸门放行、消息已经发出去的领券次数（已经答了 200；幂等重放不计）")
	unknownAdmissions = otelx.Counter(meter, "coupon.claim.unknown_admissions",
		"受理时闸门调用出错、事后去核对的次数，按结果分：sent 占用在、补发了消息；absent 没有占用；claimed 已经在落库；failed 核对或补发失败；dropped 在等的太多，没有排")
	claimsBacklogged = otelx.Counter(meter, "coupon.claim.backlogged",
		"领券被闸门的背压拒绝的次数，按拒绝的那一条规则分：queue、stale、stalled")
	claimsGateFull = otelx.Counter(meter, "coupon.claim.gate_full",
		"领券因为闸门的内存到了水位被拒绝的次数（gated 的批次；什么都没有发生，客户端稍后重试）")
	batchesUnloaded = otelx.Counter(meter, "coupon.gate.unloaded",
		"领取结束之后从闸门里卸掉的批次数")
	claimsLost = otelx.Counter(meter, "coupon.claim.lost",
		"闸门放行、最后没有券的领券次数（用户已经得到过 200），按原因分：库拒绝的 no_stock、user_limit、duplicate_key，和落库时占用已经不在的 hold_gone（被回收了，或者 Redis 丢了）。平时应当是 0；同一条消息重复投递时 hold_gone 可能多记")
	landSkipped = otelx.Counter(meter, "coupon.land.skipped",
		"落库时占用已经不在、券已经在库里的消息条数：重复投递，上一次已经做完")
	landBatchSize = otelx.SizeHistogram(meter, "coupon.land.batch.size",
		"按批落库时一个事务里的消息条数", 1, 2, 5, 10, 20, 50, 100, 200, 500)
	landDelay = otelx.Histogram(meter, "coupon.land.delay",
		"从闸门放行到券写进库里的时间")
	holdsReaped = otelx.Counter(meter, "coupon.gate.reaped",
		"回收任务还掉的未认领的占用数：受理了但消息没发出去，或者消息排队超过了宽限期")
	reapDeferred = otelx.Counter(meter, "coupon.gate.reap.deferred",
		"回收任务有到了宽限期的占用、这一轮却没有回收的次数，按原因分：gate_recovered 闸门刚恢复；landing_behind 落库最近失败过或者在消化积压；unknown 读不到落库的状态")
	gateUnclaimed = otelx.Gauge(meter, "coupon.gate.unclaimed_holds",
		"闸门里等着落库的占用数（回收任务每轮读一次）")
	gateClaimed = otelx.Gauge(meter, "coupon.gate.claimed_holds",
		"闸门里已经认领、还没有结清的占用数（回收任务每轮读一次）；平时接近 0，一直涨说明落库之后的结清在失败")
)

// 背压的三条规则和丢失的三种原因，标签预先建好。
var (
	backlogOpts = map[stockgate.BacklogRule]metric.AddOption{
		stockgate.BacklogQueue:   metric.WithAttributes(attribute.String("rule", string(stockgate.BacklogQueue))),
		stockgate.BacklogStale:   metric.WithAttributes(attribute.String("rule", string(stockgate.BacklogStale))),
		stockgate.BacklogStalled: metric.WithAttributes(attribute.String("rule", string(stockgate.BacklogStalled))),
	}
	lostNoStock   = metric.WithAttributes(attribute.String("reason", "no_stock"))
	lostUserLimit = metric.WithAttributes(attribute.String("reason", "user_limit"))
	lostDuplicate = metric.WithAttributes(attribute.String("reason", "duplicate_key"))
	lostHoldGone  = metric.WithAttributes(attribute.String("reason", "hold_gone"))

	deferGateRecovered = metric.WithAttributes(attribute.String("reason", "gate_recovered"))
	deferLandingBehind = metric.WithAttributes(attribute.String("reason", "landing_behind"))
	deferUnknown       = metric.WithAttributes(attribute.String("reason", "unknown"))

	unknownSent    = metric.WithAttributes(attribute.String("outcome", "sent"))
	unknownAbsent  = metric.WithAttributes(attribute.String("outcome", "absent"))
	unknownClaimed = metric.WithAttributes(attribute.String("outcome", "claimed"))
	unknownFailed  = metric.WithAttributes(attribute.String("outcome", "failed"))
	unknownDropped = metric.WithAttributes(attribute.String("outcome", "dropped"))
)

// rejectReasons 是领券和锁券会返回的业务拒绝原因码。标签预先建好，热路径上不分配；
// 不在表里的原因码（以后新增而这里没跟上）记成 other，不让任意字符串进标签。
var rejectReasons = func() map[string]metric.AddOption {
	m := map[string]metric.AddOption{}
	for _, r := range []string{
		errx.ReasonCouponBatchNotFound,
		errx.ReasonCouponBatchNotOpen,
		errx.ReasonCouponSoldOut,
		errx.ReasonCouponClaimLimitReached,
		errx.ReasonIdempotencyKeyReused,
		errx.ReasonBacklogged,
		errx.ReasonCouponNotFound,
		errx.ReasonCouponAlreadyUsed,
		errx.ReasonCouponExpired,
		errx.ReasonCouponNotApplicable,
		errx.ReasonCouponNotStackable,
		errx.ReasonCouponLockReleased,
		errx.ReasonCouponLockMismatch,
		// “服务用不了”也单列：断库后节点号租约过期、闸门满、消息发不出去都答它。原来落在 other 里，
		// 2026-12-23 断库 3 分钟、每秒 1200 次领券全被拒，没有一条告警能在断库期间看到（告警 CouponClaimUnavailable）。
		errx.ReasonCouponUnavailable,
		"other",
	} {
		m[r] = metric.WithAttributes(attribute.String("reason", r))
	}
	return m
}()

func rejectionOpt(reason string) metric.AddOption {
	if opt, ok := rejectReasons[reason]; ok {
		return opt
	}
	return rejectReasons["other"]
}

// 分片库序号的标签，预先建好。库数不超过 slot 数（sharding.CouponSlots）。
var dbOpts = func() []metric.AddOption {
	opts := make([]metric.AddOption, sharding.CouponSlots)
	for i := range opts {
		opts[i] = metric.WithAttributes(attribute.String("db", strconv.Itoa(i)))
	}
	return opts
}()

// 过期任务一轮的结果，标签预先建好。
var (
	roundOK      = metric.WithAttributes(attribute.String("result", "ok"))
	roundSkipped = metric.WithAttributes(attribute.String("result", "skipped"))
	roundError   = metric.WithAttributes(attribute.String("result", "error"))
)
