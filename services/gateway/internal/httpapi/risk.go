package httpapi

import (
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/grpcx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi/oas"
)

const (
	// RiskHopBudget 是 gateway 调风控这一跳的预算（deploy/envoy/gateway.yaml 的 to_risk 出站路由、
	// 集群上 mesh 里 gateway 到 risk 的路由的 timeout，有测试核对）。
	//
	// 别的下游是 3 秒（DownstreamHopBudget），风控是 100 毫秒，理由和 order 调 location 的那一跳一样：
	// 它在受理路径上、有用户在等，按“正常有多快”定而不是按“区分慢和坏”定。风控的决策不碰数据库，
	// 正常是几毫秒，100 毫秒已经是出了问题。用 3 秒的话，风控一慢，每个下单请求都要多等 3 秒才走到预案。
	RiskHopBudget = 100 * time.Millisecond
	// RiskHopTimeout 是进程里的单跳时限，比预算多 grpcx.SidecarMargin：让边车先超时，它才能数到连续 5 次
	// 把风控摘掉；摘掉之后是立刻失败、立刻走预案，不再每个请求等 100 毫秒。
	RiskHopTimeout = RiskHopBudget + grpcx.SidecarMargin

	// SwitchRisk 是风控的开关。关掉后三个接入点都不调风控、全部放行（不是按预案：关掉是人做的决定）。
	SwitchRisk = "risk"

	codeRiskRejected       = "RISK_REJECTED"
	codeRiskVerifyRequired = "RISK_VERIFY_REQUIRED"
	codeRiskUnavailable    = errx.ReasonRiskUnavailable
	// codeRiskVerifyFailed 是验证的答案不对（风控的 service.ReasonVerifyFailed）。
	codeRiskVerifyFailed = "RISK_VERIFY_FAILED"

	deviceIDHeader = "X-Device-Id"
	maxDeviceIDLen = 128
	// maxRiskTokenLen 和风控认的凭证长度上限一致（services/risk/internal/verify.MaxTokenLen）。
	maxRiskTokenLen = 128
	// maxVerifyAnswerLen 是验证答案的长度上限，和 OpenAPI 里写的一致。
	maxVerifyAnswerLen = 256
)

// RiskFailPolicy 是风控答不出来（超时、被摘除、它自己答降级）时每个场景怎么办：放行还是拒绝。
// 下标是 riskv1.Scene，true 是放行。
//
// 为什么按场景分（设计文档 9a 第 8 节、ADR-0074）：看的是“错放一次”和“错拦一次”哪个代价大。
// 下单和支付错拦是丢收入，后面还有限流、库存闸门、限购；领券错放是把钱送给了薅券的人，追不回来，
// 而且一律放行等于告诉攻击者先把风控打挂。
type RiskFailPolicy [4]bool

// DefaultRiskFailPolicy 是下单放行、领券拒绝、支付放行。
func DefaultRiskFailPolicy() RiskFailPolicy {
	var p RiskFailPolicy
	p[riskv1.Scene_SCENE_ORDER_SUBMIT] = true
	p[riskv1.Scene_SCENE_COUPON_CLAIM] = false
	p[riskv1.Scene_SCENE_PAY] = true
	return p
}

var riskSceneNames = map[string]riskv1.Scene{
	"order_submit": riskv1.Scene_SCENE_ORDER_SUBMIT,
	"coupon_claim": riskv1.Scene_SCENE_COUPON_CLAIM,
	"pay":          riskv1.Scene_SCENE_PAY,
}

// ParseRiskFailPolicy 解析 RISK_FAIL_POLICY：逗号分隔的 "场景:open|closed"，比如
// "order_submit:open,coupon_claim:closed,pay:open"。没写到的场景用默认值；空串就是默认值。
// 写错了返回错误（拒绝启动）：预案被悄悄忽略的话，人以为领券是拒绝的，其实在放行。
func ParseRiskFailPolicy(s string) (RiskFailPolicy, error) {
	p := DefaultRiskFailPolicy()
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, mode, ok := strings.Cut(part, ":")
		scene, known := riskSceneNames[strings.TrimSpace(name)]
		if !ok || !known {
			return p, fmt.Errorf("risk fail policy %q: want scene:open|closed with scene one of order_submit, coupon_claim, pay", part)
		}
		switch strings.TrimSpace(mode) {
		case "open":
			p[scene] = true
		case "closed":
			p[scene] = false
		default:
			return p, fmt.Errorf("risk fail policy %q: mode must be open or closed", part)
		}
	}
	return p, nil
}

var riskChecks = otelx.Counter(meter, "gateway.risk.checks",
	"风控检查的次数，按场景和结果分：pass、verify、reject、fail_open（风控答不出来、按预案放行）、fail_closed（按预案拒绝）、off（开关关着）")

// riskCheckOpts 是热路径上的标签组合，预先建好：场景 × 结果。
var riskCheckOpts = func() (out [4]map[string]metric.MeasurementOption) {
	scenes := [4]string{"unknown", "order_submit", "coupon_claim", "pay"}
	for i, scene := range scenes {
		out[i] = make(map[string]metric.MeasurementOption, 6)
		for _, outcome := range []string{"pass", "verify", "reject", "fail_open", "fail_closed", "off"} {
			out[i][outcome] = metric.WithAttributeSet(attribute.NewSet(
				attribute.String("scene", scene), attribute.String("outcome", outcome)))
		}
	}
	return out
}()

func countRiskCheck(c *gin.Context, scene riskv1.Scene, outcome string) {
	i := int(scene)
	if i < 0 || i >= len(riskCheckOpts) {
		i = 0
	}
	riskChecks.Add(c.Request.Context(), 1, riskCheckOpts[i][outcome])
}

// registerRiskSwitch 登记风控的开关。它不挂在某个路由上，所以不在 features 表里。
func registerRiskSwitch(set *degrade.Set) *degrade.Switch {
	return set.Switch(SwitchRisk,
		"risk checks before order submit, coupon claim and pay are skipped; every request passes")
}

// deviceID 取客户端自报的设备号。太长的当成没带：它只是风控的一个输入，不值得为它拒绝请求。
func deviceID(h *oas.DeviceId) string {
	if h == nil || len(*h) > maxDeviceIDLen {
		return ""
	}
	return *h
}

// riskToken 取客户端带来的验证凭证（设计文档 9b 第 4 节）。太长的当成没带：真的凭证不到 100 个字符，
// 认不认由风控决定，这里只是不把任意长的东西转过去。
func riskToken(h *oas.RiskToken) string {
	if h == nil || len(*h) > maxRiskTokenLen {
		return ""
	}
	return *h
}

// VerifyRisk 实现 POST /api/v1/risk/verify：把验证的答案转给风控，答对了得到凭证。
//
// 它不看风控的开关和场景的预案：开关关着时没有人会被要求验证，调它也无妨；风控答不出来时就是 503，
// 没有“按预案放行”的说法（放行要靠凭证，凭证只有风控签得出来）。
func (s *server) VerifyRisk(c *gin.Context) {
	if s.deps.Risk == nil {
		writeDegraded(c, errx.ReasonFeatureDisabled, "this feature is not available yet, retry later")
		return
	}
	var req oas.RiskVerifyRequest
	if !decodeBody(c, &req, false) {
		return
	}
	var scene riskv1.Scene
	switch req.Scene {
	case oas.RiskVerifyRequestSceneOrderSubmit:
		scene = riskv1.Scene_SCENE_ORDER_SUBMIT
	case oas.RiskVerifyRequestSceneCouponClaim:
		scene = riskv1.Scene_SCENE_COUPON_CLAIM
	case oas.RiskVerifyRequestScenePay:
		scene = riskv1.Scene_SCENE_PAY
	default:
		badRequest(c, "scene must be order_submit, coupon_claim or pay")
		return
	}
	if req.Answer == "" || len(req.Answer) > maxVerifyAnswerLen {
		badRequest(c, "answer is required and must be at most "+strconv.Itoa(maxVerifyAnswerLen)+" characters")
		return
	}
	var decisionID int64
	if req.DecisionId != nil && *req.DecisionId != "" {
		id, err := strconv.ParseInt(*req.DecisionId, 10, 64)
		if err != nil || id <= 0 {
			badRequest(c, "decision_id must be the decision_id of a 403 response")
			return
		}
		decisionID = id
	}
	resp, err := s.deps.Risk.Verify(c.Request.Context(), &riskv1.VerifyRequest{
		Scene: scene, UserId: userID(c), DecisionId: decisionID, Answer: req.Answer,
	})
	if err != nil {
		// 答案不对是这个接口自己的正常结果，单独映射成 403。不在通用的映射里加 PERMISSION_DENIED：
		// 别的下游答这个码时 gateway 不认识它的含义，仍然按内部错误处理、不把消息给客户端。
		if errx.Is(err, codeRiskVerifyFailed) {
			otelx.SetReason(c.Request.Context(), codeRiskVerifyFailed)
			writeError(c, http.StatusForbidden, codeRiskVerifyFailed, "verification failed")
			return
		}
		s.writeGRPCError(c, err)
		return
	}
	if resp.GetToken() == "" || resp.GetExpireTime() == nil {
		s.writeEmptyResponse(c, "Verify")
		return
	}
	// 凭证是口令：不让中间的缓存留着它。
	c.Header("Cache-Control", "no-store")
	writeJSON(c, http.StatusOK, oas.RiskVerifyResponse{Token: resp.GetToken(), ExpireTime: resp.GetExpireTime().AsTime()})
}

// addressKey 把收货坐标变成风控按“收货地址”计数用的键：量化到万分之一度（约 11 米）。
// 同一栋楼里的不同坐标落在同一个键上，刷单的人换着门牌号写同一个地方时数得到一起。
func addressKey(lat, lng float64) string {
	if math.IsNaN(lat) || math.IsNaN(lng) || math.IsInf(lat, 0) || math.IsInf(lng, 0) {
		return ""
	}
	buf := make([]byte, 0, 24)
	buf = strconv.AppendFloat(buf, math.Round(lat*1e4)/1e4, 'f', 4, 64)
	buf = append(buf, ',')
	buf = strconv.AppendFloat(buf, math.Round(lng*1e4)/1e4, 'f', 4, 64)
	return string(buf)
}

// riskCheck 在转给下游之前问一次风控。返回 false 表示响应已经写了，handler 直接返回。
//
// req 里场景和各个场景自己的字段由 handler 填，用户号、设备号、客户端地址在这里填。
// 没配 RISK_ADDR（deps.Risk 为 nil）时什么都不做：这份代码先于风控部署，不能改变现有的行为。
func (s *server) riskCheck(c *gin.Context, req *riskv1.DecideRequest, device *oas.DeviceId, token *oas.RiskToken) bool {
	if s.deps.Risk == nil {
		return true
	}
	scene := req.GetScene()
	if s.riskOff.Off() {
		countRiskCheck(c, scene, "off")
		return true
	}
	ctx := c.Request.Context()
	req.UserId = userID(c)
	req.DeviceId = deviceID(device)
	req.VerifyToken = riskToken(token)
	// 和按地址限流用的是同一个地址、同一种写法（IPv6 取 /64）。
	req.ClientIp = clientKey(c.Request, s.trusted)

	resp, err := s.deps.Risk.Decide(ctx, req)
	if err != nil {
		if clientClosed(c) {
			s.writeGRPCError(c, err)
			return false
		}
		// 风控答不出来：超时、被边车摘除、它自己答降级（没有规则集）、或者任何别的错误，一律按预案。
		// 不区分是哪一种：对这个请求来说结论一样，是哪一种看指标和风控自己的日志。
		if s.riskFailOpen[scene] {
			countRiskCheck(c, scene, "fail_open")
			s.logger.LogAttrs(ctx, slog.LevelDebug, "risk unavailable, request passes by policy",
				slog.String("scene", scene.String()), slog.Any("error", err))
			return true
		}
		countRiskCheck(c, scene, "fail_closed")
		s.logger.LogAttrs(ctx, slog.LevelDebug, "risk unavailable, request refused by policy",
			slog.String("scene", scene.String()), slog.Any("error", err))
		writeDegraded(c, codeRiskUnavailable, "risk check is temporarily unavailable, retry later")
		return false
	}

	var code, message, outcome string
	switch resp.GetDecision() {
	case riskv1.Decision_DECISION_REJECT:
		code, message, outcome = codeRiskRejected, "request refused by risk control", "reject"
	case riskv1.Decision_DECISION_VERIFY:
		code, message, outcome = codeRiskVerifyRequired, "verification required before this request can proceed", "verify"
	default:
		countRiskCheck(c, scene, "pass")
		return true
	}
	countRiskCheck(c, scene, outcome)
	// 被拦是正常的结果，不是故障：span 不标 Error，只记原因码。规则的原因码留在风控的留痕里，
	// 不给客户端：告诉对方撞的是哪条规则，等于教他怎么绕。
	otelx.SetReason(ctx, code)
	id := strconv.FormatInt(resp.GetDecisionId(), 10)
	writeJSON(c, http.StatusForbidden, oas.Error{Error: oas.ErrorDetail{Code: code, Message: message, DecisionId: &id}})
	return false
}
