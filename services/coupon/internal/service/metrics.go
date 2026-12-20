package service

import (
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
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
	discountLocked = otelx.Counter(meter, "coupon.discount.locked",
		"新锁定的券减掉的金额之和，单位是最小货币单位（分）")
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
		errx.ReasonCouponNotFound,
		errx.ReasonCouponAlreadyUsed,
		errx.ReasonCouponExpired,
		errx.ReasonCouponNotApplicable,
		errx.ReasonCouponNotStackable,
		errx.ReasonCouponLockReleased,
		errx.ReasonCouponLockMismatch,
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
