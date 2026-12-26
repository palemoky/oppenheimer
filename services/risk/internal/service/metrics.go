package service

import (
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/otelx"
)

// 风控的业务指标。标签都是有限的枚举：场景、结果、规则号（规则集里的规则，上限 500 条）、原因。
// 用户、设备、地址一律不进标签，它们在留痕里。
var (
	meter = otelx.Meter("github.com/palemoky/oppenheimer/services/risk/internal/service")

	decisions = otelx.Counter(meter, "risk.decisions",
		"决策的次数，按场景、结果（pass、verify、reject、unavailable）、是否降级分")
	decideDuration = otelx.Histogram(meter, "risk.decide.duration",
		"一次决策在风控进程里用的时间（秒），从收到请求到得出结果，不含留痕")
	ruleHits = otelx.Counter(meter, "risk.rule.hits",
		"规则命中的次数，按规则号和是否生效（enforce、shadow）分")
	ruleErrors = otelx.Counter(meter, "risk.rule.errors",
		"规则求值时出运行时错误（除以 0、溢出）的次数。这些规则按没命中算")
	counterFetches = otelx.Counter(meter, "risk.counter.fetches",
		"取计数的那一次 Redis 往返的结果：ok、error、breaker_open、off")
	trailRecords = otelx.Counter(meter, "risk.trail.records",
		"留痕的去向：sent、dropped_full（队列满，只会是通过的决策）、send_error、sent_late（被拦的决策没在时限里等到确认、之后发成功了，日志里也有一份）、logged（被拦的决策没发出去，只在日志里）")
	trailStored = otelx.Counter(meter, "risk.trail.stored",
		"写进库的留痕条数（重复投递的不重复计）")
)

var (
	unavailableAttrs = metric.WithAttributeSet(attribute.NewSet(
		attribute.String("scene", "unknown"), attribute.String("decision", "unavailable"), attribute.Bool("degraded", true)))

	fetchOK          = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "ok")))
	fetchError       = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "error")))
	fetchBreakerOpen = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "breaker_open")))
	fetchOff         = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "off")))

	trailSent        = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "sent")))
	trailDroppedFull = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "dropped_full")))
	trailSendError   = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "send_error")))
	trailLogged      = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "logged")))
	trailSentLate    = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "sent_late")))
)

// decisionOpts 是热路径上的标签组合，预先建好：场景 × 结果 × 是否降级。
var decisionOpts = func() (out [4][4][2]metric.MeasurementOption) {
	scenes := [4]string{"unknown", "order_submit", "coupon_claim", "pay"}
	results := [4]string{"unknown", "pass", "verify", "reject"}
	for s := range scenes {
		for d := range results {
			for g, degraded := range [2]bool{false, true} {
				out[s][d][g] = metric.WithAttributeSet(attribute.NewSet(
					attribute.String("scene", scenes[s]), attribute.String("decision", results[d]), attribute.Bool("degraded", degraded)))
			}
		}
	}
	return out
}()

func decisionAttrs(scene riskv1.Scene, d riskv1.Decision, degraded bool) metric.MeasurementOption {
	s, r, g := int(scene), int(d), 0
	if s < 0 || s > 3 {
		s = 0
	}
	if r < 0 || r > 3 {
		r = 0
	}
	if degraded {
		g = 1
	}
	return decisionOpts[s][r][g]
}

// ruleHitAttrs 每次命中建一个标签集。命中是少数（绝大多数请求一条都不中），不值得为它按规则集预建。
func ruleHitAttrs(ruleID string, mode riskv1.RuleMode) metric.MeasurementOption {
	m := "enforce"
	if mode == riskv1.RuleMode_RULE_MODE_SHADOW {
		m = "shadow"
	}
	return metric.WithAttributes(attribute.String("rule", ruleID), attribute.String("mode", m))
}

var (
	verifyAttempts = otelx.Counter(meter, "risk.verify.attempts",
		"验证的次数，按结果：issued 发了凭证；wrong 答案不对；disabled 没配密钥；error 签发出错")
	tokenUses = otelx.Counter(meter, "risk.verify.tokens",
		"决策时凭证的使用，按结果：accepted 认了并用掉；accepted_unchecked 认了但没能核对一次性（Redis 不可用）；"+
			"replayed 用过了；expired 过期；mismatch 不是这个用户或场景的；bad_signature 签名不对；malformed 格式不对；disabled 没配密钥")

	attemptIssued   = outcomeAttr("issued")
	attemptWrong    = outcomeAttr("wrong")
	attemptDisabled = outcomeAttr("disabled")
	attemptError    = outcomeAttr("error")

	tokenAccepted          = outcomeAttr("accepted")
	tokenAcceptedUnchecked = outcomeAttr("accepted_unchecked")
	tokenReplayed          = outcomeAttr("replayed")
	tokenExpired           = outcomeAttr("expired")
	tokenMismatch          = outcomeAttr("mismatch")
	tokenBadSignature      = outcomeAttr("bad_signature")
	tokenMalformed         = outcomeAttr("malformed")
	tokenDisabled          = outcomeAttr("disabled")
)

func outcomeAttr(v string) metric.MeasurementOption {
	return metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", v)))
}
