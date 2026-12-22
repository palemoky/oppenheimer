package service

import (
	"context"
	"crypto/subtle"
	"errors"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/risk/internal/verify"
)

const (
	// DefaultVerifyAnswer 是模拟的验证的正确答案。真的验证（验证码、短信）是另一个系统的事，
	// 这里练的是验证之后怎么回到主流程。
	DefaultVerifyAnswer = "ok"
	// ReasonVerifyFailed 是答案不对。
	ReasonVerifyFailed = "RISK_VERIFY_FAILED"
	// maxAnswerLen 是答案的长度上限。
	maxAnswerLen = 256
)

// Verify 实现 RiskService.Verify：核对答案，发凭证。
func (s *Service) Verify(ctx context.Context, req *riskv1.VerifyRequest) (*riskv1.VerifyResponse, error) {
	switch req.GetScene() {
	case riskv1.Scene_SCENE_ORDER_SUBMIT, riskv1.Scene_SCENE_COUPON_CLAIM, riskv1.Scene_SCENE_PAY:
	default:
		return nil, errx.New(codes.InvalidArgument, ReasonInvalidArgument, "scene is required")
	}
	if req.GetUserId() <= 0 {
		return nil, errx.New(codes.InvalidArgument, ReasonInvalidArgument, "user_id must be positive")
	}
	if req.GetAnswer() == "" || len(req.GetAnswer()) > maxAnswerLen || req.GetDecisionId() < 0 {
		return nil, errx.New(codes.InvalidArgument, ReasonInvalidArgument, "answer is required")
	}
	otelx.SetUser(ctx, req.GetUserId())
	if s.deps.Tokens == nil {
		verifyAttempts.Add(ctx, 1, attemptDisabled)
		// 没配密钥是“功能关着”，不是风控坏了：答降级错误，调用方的边车不把它算成失败。
		return nil, errx.Degraded(errx.ReasonFeatureDisabled, "risk verification is not enabled")
	}
	// 比较的用时不随答案对了几个字符变（长度不同会立刻返回，长度本身不是秘密）。
	if subtle.ConstantTimeCompare([]byte(req.GetAnswer()), []byte(s.deps.VerifyAnswer)) != 1 {
		verifyAttempts.Add(ctx, 1, attemptWrong)
		otelx.SetReason(ctx, ReasonVerifyFailed)
		return nil, errx.New(codes.PermissionDenied, ReasonVerifyFailed, "verification failed")
	}
	token, expireAt, err := s.deps.Tokens.Issue(req.GetUserId(), req.GetScene(), s.deps.Now())
	if err != nil {
		verifyAttempts.Add(ctx, 1, attemptError)
		s.deps.Logger.ErrorContext(ctx, "issue verify token failed", "error", err)
		return nil, errx.New(codes.Internal, "INTERNAL", "cannot issue a token")
	}
	verifyAttempts.Add(ctx, 1, attemptIssued)
	return &riskv1.VerifyResponse{Token: token, ExpireTime: timestamppb.New(expireAt)}, nil
}

// redeemToken 核对请求带来的凭证并把它用掉。accepted 为真表示凭证有效，这一次的“要求验证”可以免掉；
// unchecked 为真表示没能核对一次性（Redis 不可用），决策要带 degraded。
//
// 只有签名、用户、场景、时限都对的凭证才去碰 Redis：伪造的凭证打不到 Redis 上。
func (s *Service) redeemToken(ctx context.Context, req *riskv1.DecideRequest, decisionID int64, now time.Time) (accepted, unchecked bool) {
	if s.deps.Tokens == nil {
		tokenUses.Add(ctx, 1, tokenDisabled)
		return false, false
	}
	claims, err := s.deps.Tokens.Check(req.GetVerifyToken(), req.GetUserId(), req.GetScene(), now)
	if err != nil {
		switch {
		case errors.Is(err, verify.ErrExpired):
			tokenUses.Add(ctx, 1, tokenExpired)
		case errors.Is(err, verify.ErrMismatch):
			tokenUses.Add(ctx, 1, tokenMismatch)
		case errors.Is(err, verify.ErrSignature):
			tokenUses.Add(ctx, 1, tokenBadSignature)
		default:
			tokenUses.Add(ctx, 1, tokenMalformed)
		}
		return false, false
	}
	// 一次性。Redis 不可用（没配、开关关着、熔断器开着、出错、超时）时认这个凭证（ADR-0078）：
	// 反过来的话 Redis 一坏，不读计数也会命中的“要求验证”就成了死胡同。重放的口子已经被时限、用户、场景收窄。
	if s.deps.Nonces == nil || (s.countersOff != nil && s.countersOff.Off()) {
		tokenUses.Add(ctx, 1, tokenAcceptedUnchecked)
		return true, true
	}
	done, err := s.counterBreaker.Allow()
	if err != nil {
		tokenUses.Add(ctx, 1, tokenAcceptedUnchecked)
		return true, true
	}
	// 占用的标记是决策号：go-redis 重试时认得出占着它的是自己（见 verify.Nonces）。发不出决策号时用时间顶替。
	by := strconv.FormatInt(decisionID, 10)
	if decisionID == 0 {
		by = "t" + strconv.FormatInt(now.UnixNano(), 10)
	}
	cctx, cancel := context.WithTimeout(ctx, s.deps.CounterTimeout)
	fresh, err := s.deps.Nonces.Use(cctx, claims.Nonce, by, claims.ExpireAt, now)
	cancel()
	switch {
	case err == nil:
		done(breaker.Success)
	case ctx.Err() != nil:
		// 调用方自己放手了，说明不了 Redis 的状态。这次决策的结果也没有人看了。
		done(breaker.Ignored)
		tokenUses.Add(ctx, 1, tokenAcceptedUnchecked)
		return true, true
	default:
		done(breaker.Failure)
		s.deps.Logger.WarnContext(ctx, "cannot check whether the verify token was used, accepting it", "error", err)
		tokenUses.Add(ctx, 1, tokenAcceptedUnchecked)
		return true, true
	}
	if !fresh {
		tokenUses.Add(ctx, 1, tokenReplayed)
		return false, false
	}
	tokenUses.Add(ctx, 1, tokenAccepted)
	return true, false
}
