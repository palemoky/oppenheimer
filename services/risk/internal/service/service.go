// Package service 是 risk 的业务实现：Decide 的决策流程由它编排（设计文档 9a 第 3 节）。
//
// 这个包只做编排，三样真正干活的东西各在自己的包里：名单（internal/list）、计数（internal/window）、
// 规则集的编译和求值（internal/engine）。决策的正常路径上只有进程内存和一次 Redis 往返。
package service

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/idgen"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/risk/internal/engine"
	"github.com/palemoky/oppenheimer/services/risk/internal/expr"
	"github.com/palemoky/oppenheimer/services/risk/internal/list"
	"github.com/palemoky/oppenheimer/services/risk/internal/verify"
	"github.com/palemoky/oppenheimer/services/risk/internal/window"
)

const (
	// ReasonUnavailable 是风控自己答不出来（没有规则集）时的降级原因码。调用方按场景的预案处理。
	ReasonUnavailable = errx.ReasonRiskUnavailable
	// ReasonInvalidArgument 是请求不合法。
	ReasonInvalidArgument = "INVALID_ARGUMENT"

	// WhitelistRuleID 是白名单命中时留痕里的“规则号”。它不是规则集里的规则。
	WhitelistRuleID = "whitelist"

	// SwitchCounters 是计数（redis-risk）的开关。
	SwitchCounters = "risk_counters"

	// DefaultCounterTimeout 是一次决策等计数的上限。正常是几百微秒；等到 20 毫秒说明 Redis 出了问题，
	// 这时不再等、按“计数取不到”求值（读计数的规则跳过），比让整次决策超时、调用方走场景的预案要好：
	// 名单和不读计数的规则还能起作用。
	DefaultCounterTimeout = 20 * time.Millisecond

	// 请求里几个字符串的长度上限。它们会成为 Redis 的键和名单的值，不能任由调用方给多长是多长。
	maxDeviceIDLen = 128
	maxClientIPLen = 64
	maxAddressLen  = 64
)

// Lists 是名单。*list.Lists 实现它。
type Lists interface {
	Check(ctx context.Context, now time.Time, keys []list.Key) (list.Result, error)
}

// Counters 是滑动窗口计数。*window.Counters 实现它。
type Counters interface {
	Apply(ctx context.Context, now time.Time, ops []window.Op, out []int64) error
}

// Rules 给出现用的规则集。*engine.Holder 实现它。
type Rules interface {
	Load() *engine.Set
}

// Recorder 是留痕。*Trail 实现它。blocked 为真表示这次决策拦了人（需验证或拒绝）。
type Recorder interface {
	Record(ctx context.Context, rec *riskv1.DecisionRecord, blocked bool)
}

// Nonces 记下用过的验证凭证。*verify.Nonces 实现它。
type Nonces interface {
	Use(ctx context.Context, nonce, by string, expireAt, now time.Time) (fresh bool, err error)
}

// Deps 是 Service 的依赖。
type Deps struct {
	Rules    Rules
	Lists    Lists
	Counters Counters
	// Trail 可以是 nil：不留痕（测试、Kafka 没配）。
	Trail    Recorder
	IDs      *idgen.Generator
	Switches *degrade.Set
	Logger   *slog.Logger
	// CounterTimeout 默认 DefaultCounterTimeout。
	CounterTimeout time.Duration
	// Tokens 签发和核对验证凭证（设计文档 9b 第 4 节）。nil 表示功能没开：Verify 答“功能关着”，带来的凭证不认。
	Tokens *verify.Signer
	// Nonces 保证凭证只用一次。nil 时（没有 Redis）不核对一次性，用了凭证的决策带 degraded。
	Nonces Nonces
	// VerifyAnswer 是模拟的验证的正确答案，默认 DefaultVerifyAnswer。
	VerifyAnswer string
	// Now 是时钟，默认 time.Now。
	Now func() time.Time
}

// Service 实现 riskv1.RiskServiceServer。
type Service struct {
	riskv1.UnimplementedRiskServiceServer
	deps Deps
	// counterBreaker 包着计数的那一次 Redis 往返。Redis 挂住时，没有它每次决策都要等满 CounterTimeout；
	// 它打开之后直接按“计数取不到”求值。
	counterBreaker *breaker.Breaker
	countersOff    *degrade.Switch
	// scratch 里是 *engine.Scratch。工作区属于某一个规则集，换了规则集之后池里旧的那些用不了，
	// 取出来时发现不是现在这一套的就丢掉、新要一个。
	scratch sync.Pool
}

// New 创建 Service。
func New(d Deps) *Service {
	if d.CounterTimeout <= 0 {
		d.CounterTimeout = DefaultCounterTimeout
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.VerifyAnswer == "" {
		d.VerifyAnswer = DefaultVerifyAnswer
	}
	s := &Service{deps: d}
	s.counterBreaker = breaker.New(breaker.Config{
		Name: SwitchCounters,
		OnChange: func(name string, from, to breaker.State) {
			d.Logger.Warn("risk counters breaker changed state", "breaker", name, "from", from.String(), "to", to.String())
		},
	})
	if d.Switches != nil {
		s.countersOff = d.Switches.Switch(SwitchCounters,
			"频控的计数（redis-risk）。关掉后读计数的规则都跳过，名单和不读计数的规则照常，决策带 degraded。")
		s.countersOff.Watch(func() degrade.Status {
			state := s.counterBreaker.State()
			return degrade.Status{Degraded: state != breaker.Closed, Detail: "breaker " + state.String()}
		})
	}
	return s
}

// Decide 实现 RiskService.Decide。
func (s *Service) Decide(ctx context.Context, req *riskv1.DecideRequest) (*riskv1.DecideResponse, error) {
	start := s.deps.Now()
	if err := validate(req); err != nil {
		return nil, err
	}
	otelx.SetUser(ctx, req.GetUserId())

	set := s.deps.Rules.Load()
	if set == nil {
		decisions.Add(ctx, 1, unavailableAttrs)
		return nil, errx.Degraded(ReasonUnavailable, "no rule set loaded yet")
	}

	in := engine.Input{
		Scene:        req.GetScene(),
		UserID:       req.GetUserId(),
		DeviceID:     req.GetDeviceId(),
		ClientIP:     req.GetClientIp(),
		AddressKey:   req.GetAddressKey(),
		ItemQuantity: req.GetItemQuantity(),
		CouponCount:  int64(req.GetCouponCount()),
		BatchID:      req.GetBatchId(),
	}

	// 名单。查不了（还没加载到）时不拦着决策：读名单的规则跳过，答复带 degraded。
	in.UserKey = strconv.FormatInt(in.UserID, 10)
	keys := [4]list.Key{
		{Dim: list.DimUser, Value: in.UserKey},
		{Dim: list.DimDevice, Value: in.DeviceID},
		{Dim: list.DimIP, Value: in.ClientIP},
		{Dim: list.DimAddress, Value: in.AddressKey},
	}
	lr, err := s.deps.Lists.Check(ctx, start, keys[:])
	if err != nil {
		if !errors.Is(err, list.ErrNotReady) {
			s.deps.Logger.WarnContext(ctx, "list check failed", "error", err)
		}
	} else {
		in.ListsKnown, in.Black, in.Grey = true, lr.Black, lr.Grey
	}

	sc := s.getScratch(set)
	defer s.scratch.Put(sc)

	var res engine.Result
	if in.ListsKnown && lr.White {
		// 白名单：直接通过，不计数、不求值。留痕里记一条“命中”，查的时候看得出是白名单放的。
		set.Prepare(sc, &in)
		sc.Ops = sc.Ops[:0]
		res = engine.Result{
			Decision: riskv1.Decision_DECISION_PASS,
			Hits: []engine.Hit{{
				RuleID: WhitelistRuleID, Action: riskv1.Decision_DECISION_PASS, Mode: riskv1.RuleMode_RULE_MODE_ENFORCE,
			}},
		}
	} else {
		set.Prepare(sc, &in)
		countersOK := s.applyCounters(ctx, start, sc)
		res = set.Decide(sc, &in, countersOK)
	}
	degraded := res.Degraded || !in.ListsKnown || lr.Unconfirmed

	id, err := s.deps.IDs.Next(in.UserID)
	if err != nil {
		// 发不出号（时钟回拨）不影响结果：决策照答，只是这一次没有留痕。
		s.deps.Logger.ErrorContext(ctx, "generate decision id failed", "error", err)
	}

	// 验证凭证只在结果是“要求验证”时才看：结果是通过时用不着它（不消耗），是拒绝时它没有用（也不消耗）。
	waived := false
	if res.Decision == riskv1.Decision_DECISION_VERIFY && req.GetVerifyToken() != "" {
		var unchecked bool
		waived, unchecked = s.redeemToken(ctx, req, id, start)
		if waived {
			res.Decision, res.Reason = riskv1.Decision_DECISION_PASS, ""
			degraded = degraded || unchecked
		}
	}

	resp := &riskv1.DecideResponse{
		Decision:       res.Decision,
		Reason:         res.Reason,
		DecisionId:     id,
		RuleSetVersion: set.Version(),
		Degraded:       degraded,
		Hits:           make([]*riskv1.RuleHit, len(res.Hits)),
		VerifyWaived:   waived,
	}
	for i, h := range res.Hits {
		resp.Hits[i] = &riskv1.RuleHit{RuleId: h.RuleID, Action: h.Action, Mode: h.Mode, Reason: h.Reason}
		ruleHits.Add(ctx, 1, ruleHitAttrs(h.RuleID, h.Mode))
	}
	if len(res.Errored) > 0 {
		ruleErrors.Add(ctx, int64(len(res.Errored)))
		s.deps.Logger.WarnContext(ctx, "rules failed at evaluation", "rules", res.Errored, "rule_set_version", set.Version())
	}
	// 拒绝和需验证是正常的结果，不是这次调用的失败：span 不标 Error，只记原因码。
	if res.Reason != "" {
		otelx.SetReason(ctx, res.Reason)
	}

	elapsed := s.deps.Now().Sub(start)
	decisions.Add(ctx, 1, decisionAttrs(in.Scene, res.Decision, degraded))
	decideDuration.Record(ctx, elapsed.Seconds())

	if s.deps.Trail != nil && id > 0 {
		recorded := req
		if req.GetVerifyToken() != "" {
			// 凭证是口令，不进留痕（Kafka、库、日志）。请求是调用方的，改它的副本。
			recorded, _ = proto.Clone(req).(*riskv1.DecideRequest)
			recorded.VerifyToken = ""
		}
		rec := &riskv1.DecisionRecord{
			DecisionId:     id,
			Request:        recorded,
			VerifyWaived:   waived,
			Decision:       res.Decision,
			Reason:         res.Reason,
			RuleSetVersion: set.Version(),
			Degraded:       degraded,
			Hits:           resp.GetHits(),
			Features:       snapshot(sc.Values()),
			SkippedRuleIds: append([]string(nil), res.Skipped...),
			DecideTime:     timestamppb.New(start),
			ElapsedMicros:  elapsed.Microseconds(),
		}
		s.deps.Trail.Record(ctx, rec, res.Decision != riskv1.Decision_DECISION_PASS)
	}
	return resp, nil
}

func validate(req *riskv1.DecideRequest) error {
	switch req.GetScene() {
	case riskv1.Scene_SCENE_ORDER_SUBMIT, riskv1.Scene_SCENE_COUPON_CLAIM, riskv1.Scene_SCENE_PAY:
	default:
		return errx.New(codes.InvalidArgument, ReasonInvalidArgument, "scene is required")
	}
	if req.GetUserId() <= 0 {
		return errx.New(codes.InvalidArgument, ReasonInvalidArgument, "user_id must be positive")
	}
	if len(req.GetDeviceId()) > maxDeviceIDLen || len(req.GetClientIp()) > maxClientIPLen || len(req.GetAddressKey()) > maxAddressLen {
		return errx.New(codes.InvalidArgument, ReasonInvalidArgument, "device_id, client_ip or address_key is too long")
	}
	if req.GetItemQuantity() < 0 || req.GetCouponCount() < 0 || req.GetBatchId() < 0 || req.GetOrderId() < 0 {
		return errx.New(codes.InvalidArgument, ReasonInvalidArgument, "numeric fields must not be negative")
	}
	return nil
}

func (s *Service) getScratch(set *engine.Set) *engine.Scratch {
	if sc, _ := s.scratch.Get().(*engine.Scratch); set.Owns(sc) {
		return sc
	}
	return set.NewScratch()
}

// applyCounters 做那一次 Redis 往返，返回计数可不可用。
func (s *Service) applyCounters(ctx context.Context, now time.Time, sc *engine.Scratch) bool {
	if len(sc.Ops) == 0 {
		return true
	}
	if s.countersOff != nil && s.countersOff.Off() {
		counterFetches.Add(ctx, 1, fetchOff)
		return false
	}
	done, err := s.counterBreaker.Allow()
	if err != nil {
		counterFetches.Add(ctx, 1, fetchBreakerOpen)
		return false
	}
	cctx, cancel := context.WithTimeout(ctx, s.deps.CounterTimeout)
	err = s.deps.Counters.Apply(cctx, now, sc.Ops, sc.Out)
	cancel()
	switch {
	case err == nil:
		done(breaker.Success)
		counterFetches.Add(ctx, 1, fetchOK)
		return true
	case ctx.Err() != nil:
		// 调用方自己放手了（它的时限到了或者取消了），说明不了 Redis 的状态。
		done(breaker.Ignored)
	default:
		done(breaker.Failure)
	}
	counterFetches.Add(ctx, 1, fetchError)
	s.deps.Logger.WarnContext(ctx, "counters unavailable, rules that read them are skipped", "error", err)
	return false
}

// snapshot 把这次求值看到的特征取出来放进留痕。没填的（取不到的）不在里面。
func snapshot(v *expr.Values) []*riskv1.Feature {
	schema := v.Schema()
	out := make([]*riskv1.Feature, 0, schema.Len())
	for slot := range schema.Len() {
		if !v.Has(slot) {
			continue
		}
		f := schema.Field(slot)
		feat := &riskv1.Feature{Name: f.Name}
		switch f.Type {
		case expr.TypeInt:
			x, _ := v.GetInt(slot)
			feat.Value = &riskv1.Feature_IntValue{IntValue: x}
		case expr.TypeString:
			x, _ := v.GetString(slot)
			feat.Value = &riskv1.Feature_StringValue{StringValue: x}
		case expr.TypeBool:
			x, _ := v.GetBool(slot)
			feat.Value = &riskv1.Feature_BoolValue{BoolValue: x}
		}
		out = append(out, feat)
	}
	return out
}
