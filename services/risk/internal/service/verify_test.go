package service

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/risk/internal/list"
	"github.com/palemoky/oppenheimer/services/risk/internal/verify"
)

// verifyNow 是这组用例里固定的“现在”。过期的用例靠签发时用更早的时间，不 sleep。
var verifyNow = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

// 灰名单要求验证、黑名单拒绝。两条规则都不读计数，所以不依赖 Redis 计数。
const rulesVerify = `{
  "counters": [],
  "rules": [
    {"id": "order.black", "scene": "order_submit", "expr": "list.black", "action": "reject", "reason": "BLACKLISTED", "mode": "enforce"},
    {"id": "order.grey", "scene": "order_submit", "expr": "list.grey", "action": "verify", "reason": "GREYLISTED", "mode": "enforce"},
    {"id": "coupon.grey", "scene": "coupon_claim", "expr": "list.grey", "action": "verify", "reason": "GREYLISTED", "mode": "enforce"}
  ]
}`

func verifyKey(b byte) [][]byte { return [][]byte{[]byte(strings.Repeat(string(b), verify.MinKeyLen))} }

func newSigner(t testing.TB, b byte) *verify.Signer {
	t.Helper()
	s, err := verify.NewSigner(verifyKey(b), 0)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// fakeNonces 真的“只让第一个占到”：和 Redis 的脚本语义一致（同一个标记重试仍算占到）。
type fakeNonces struct {
	mu      sync.Mutex
	used    map[string]string
	err     error
	calls   atomic.Int64
	lastBy  string
	lastExp time.Time
}

func (f *fakeNonces) Use(_ context.Context, nonce, by string, expireAt, _ time.Time) (bool, error) {
	f.calls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastBy, f.lastExp = by, expireAt
	if f.err != nil {
		return false, f.err
	}
	if f.used == nil {
		f.used = map[string]string{}
	}
	if owner, ok := f.used[nonce]; ok {
		return owner == by, nil
	}
	f.used[nonce] = by
	return true, nil
}

type verifyFixture struct {
	*fixture
	signer *verify.Signer
	nonces *fakeNonces
}

func newVerifyFixture(t testing.TB, mutate func(*Deps)) *verifyFixture {
	t.Helper()
	vf := &verifyFixture{signer: newSigner(t, 'a'), nonces: &fakeNonces{}}
	vf.fixture = newFixture(t, func(d *Deps) {
		d.Now = func() time.Time { return verifyNow }
		d.Tokens = vf.signer
		d.Nonces = vf.nonces
		if mutate != nil {
			mutate(d)
		}
	})
	vf.rules.cur.Store(compileSet(t, 1, rulesVerify))
	return vf
}

func (vf *verifyFixture) token(t testing.TB, user int64, scene riskv1.Scene) string {
	t.Helper()
	tok, _, err := vf.signer.Issue(user, scene, verifyNow)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func greyReq(token string) *riskv1.DecideRequest {
	r := orderReq()
	r.VerifyToken = token
	return r
}

func TestServiceVerifyValidation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*riskv1.VerifyRequest)
	}{
		{"unspecified scene", func(r *riskv1.VerifyRequest) { r.Scene = riskv1.Scene_SCENE_UNSPECIFIED }},
		{"unknown scene", func(r *riskv1.VerifyRequest) { r.Scene = riskv1.Scene(99) }},
		{"zero user", func(r *riskv1.VerifyRequest) { r.UserId = 0 }},
		{"negative user", func(r *riskv1.VerifyRequest) { r.UserId = -1 }},
		{"empty answer", func(r *riskv1.VerifyRequest) { r.Answer = "" }},
		{"answer too long", func(r *riskv1.VerifyRequest) { r.Answer = strings.Repeat("a", maxAnswerLen+1) }},
		{"negative decision id", func(r *riskv1.VerifyRequest) { r.DecisionId = -1 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vf := newVerifyFixture(t, nil)
			req := &riskv1.VerifyRequest{Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserId: 42, Answer: DefaultVerifyAnswer}
			tt.mutate(req)
			resp, err := vf.svc.Verify(t.Context(), req)
			if err == nil || resp != nil {
				t.Fatalf("Verify = %v, %v; want an error", resp, err)
			}
			if errx.Code(err) != codes.InvalidArgument || errx.Reason(err) != ReasonInvalidArgument {
				t.Errorf("code %v reason %q", errx.Code(err), errx.Reason(err))
			}
		})
	}
	t.Run("answer at the limit is a wrong answer, not invalid", func(t *testing.T) {
		vf := newVerifyFixture(t, nil)
		_, err := vf.svc.Verify(t.Context(), &riskv1.VerifyRequest{
			Scene: riskv1.Scene_SCENE_PAY, UserId: 1, Answer: strings.Repeat("a", maxAnswerLen),
		})
		if errx.Code(err) != codes.PermissionDenied {
			t.Errorf("code %v, want PermissionDenied", errx.Code(err))
		}
	})
}

func TestServiceVerifyDisabled(t *testing.T) {
	vf := newVerifyFixture(t, func(d *Deps) { d.Tokens = nil })
	_, err := vf.svc.Verify(t.Context(), &riskv1.VerifyRequest{
		Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserId: 42, Answer: DefaultVerifyAnswer,
	})
	if err == nil {
		t.Fatal("want an error")
	}
	if !errx.IsDegraded(err) {
		t.Error("not a degraded error: the caller's sidecar would count it as a failure of risk")
	}
	if errx.Reason(err) != errx.ReasonFeatureDisabled {
		t.Errorf("reason %q", errx.Reason(err))
	}
	if c := errx.Code(err); c != codes.FailedPrecondition {
		t.Errorf("code %v, want FailedPrecondition", c)
	}
}

func TestServiceVerifyAnswer(t *testing.T) {
	tests := []struct {
		name    string
		configd string // Deps.VerifyAnswer
		answer  string
		wantOK  bool
	}{
		{"default answer", "", "ok", true},
		{"default: wrong", "", "nope", false},
		{"default: case matters", "", "OK", false},
		{"default: prefix", "", "o", false},
		{"custom answer", "secret", "secret", true},
		{"custom: default no longer works", "secret", "ok", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vf := newVerifyFixture(t, func(d *Deps) { d.VerifyAnswer = tt.configd })
			resp, err := vf.svc.Verify(t.Context(), &riskv1.VerifyRequest{
				Scene: riskv1.Scene_SCENE_COUPON_CLAIM, UserId: 7, Answer: tt.answer,
			})
			if !tt.wantOK {
				if errx.Code(err) != codes.PermissionDenied || errx.Reason(err) != ReasonVerifyFailed {
					t.Fatalf("err = %v (code %v, reason %q)", err, errx.Code(err), errx.Reason(err))
				}
				if resp != nil {
					t.Error("a wrong answer got a response")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			claims, err := vf.signer.Check(resp.GetToken(), 7, riskv1.Scene_SCENE_COUPON_CLAIM, verifyNow)
			if err != nil {
				t.Fatalf("issued token does not check: %v", err)
			}
			want := verifyNow.Add(verify.DefaultTTL)
			if got := resp.GetExpireTime().AsTime(); !got.Equal(want) {
				t.Errorf("expire_time %v, want %v", got, want)
			}
			if !claims.ExpireAt.Equal(want) {
				t.Errorf("claims expire %v, want %v", claims.ExpireAt, want)
			}
			// 凭证绑定用户和场景。
			if _, err := vf.signer.Check(resp.GetToken(), 8, riskv1.Scene_SCENE_COUPON_CLAIM, verifyNow); !errors.Is(err, verify.ErrMismatch) {
				t.Errorf("another user: %v", err)
			}
			if _, err := vf.signer.Check(resp.GetToken(), 7, riskv1.Scene_SCENE_PAY, verifyNow); !errors.Is(err, verify.ErrMismatch) {
				t.Errorf("another scene: %v", err)
			}
		})
	}
}

func TestServiceVerifyDecideWaives(t *testing.T) {
	vf := newVerifyFixture(t, nil)
	vf.lists.res = list.Result{Grey: true}
	req := greyReq(vf.token(t, 42, riskv1.Scene_SCENE_ORDER_SUBMIT))

	resp, err := vf.svc.Decide(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetDecision() != riskv1.Decision_DECISION_PASS || resp.GetReason() != "" || !resp.GetVerifyWaived() || resp.GetDegraded() {
		t.Errorf("decision %v reason %q waived %v degraded %v",
			resp.GetDecision(), resp.GetReason(), resp.GetVerifyWaived(), resp.GetDegraded())
	}
	// 命中的规则仍在：看得出本来是被谁要求验证的。
	if ids := hitIDs(resp); len(ids) != 1 || ids[0] != "order.grey" {
		t.Errorf("hits = %v", ids)
	}
	got := vf.rec.only(t)
	if got.rec.GetDecision() != riskv1.Decision_DECISION_PASS || !got.rec.GetVerifyWaived() || got.blocked {
		t.Errorf("record: decision %v waived %v blocked %v", got.rec.GetDecision(), got.rec.GetVerifyWaived(), got.blocked)
	}
	if got.rec.GetReason() != "" {
		t.Errorf("record reason %q", got.rec.GetReason())
	}
	// Nonces.Use 收到的标记是这次决策的编号，过期时间是凭证的。
	if want := strconv.FormatInt(resp.GetDecisionId(), 10); vf.nonces.lastBy != want {
		t.Errorf("by = %q, want %q", vf.nonces.lastBy, want)
	}
	if want := verifyNow.Add(verify.DefaultTTL); !vf.nonces.lastExp.Equal(want) {
		t.Errorf("expireAt = %v, want %v", vf.nonces.lastExp, want)
	}
}

func TestServiceVerifyTokenIsNotInTheTrail(t *testing.T) {
	vf := newVerifyFixture(t, nil)
	vf.lists.res = list.Result{Grey: true}
	tok := vf.token(t, 42, riskv1.Scene_SCENE_ORDER_SUBMIT)
	req := greyReq(tok)
	if _, err := vf.svc.Decide(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if got := vf.rec.only(t).rec.GetRequest().GetVerifyToken(); got != "" {
		t.Errorf("the trail kept the token: %q", got)
	}
	// 调用方的请求是它自己的，不能被改。
	if req.GetVerifyToken() != tok {
		t.Error("Decide modified the caller's request")
	}
	if got := vf.rec.only(t).rec.GetRequest().GetUserId(); got != 42 {
		t.Errorf("the trail's request lost its other fields: user %d", got)
	}
}

func TestServiceVerifyReplayIsRefused(t *testing.T) {
	vf := newVerifyFixture(t, nil)
	vf.lists.res = list.Result{Grey: true}
	tok := vf.token(t, 42, riskv1.Scene_SCENE_ORDER_SUBMIT)

	first, err := vf.svc.Decide(t.Context(), greyReq(tok))
	if err != nil || first.GetDecision() != riskv1.Decision_DECISION_PASS {
		t.Fatalf("first: %v, %v", first, err)
	}
	second, err := vf.svc.Decide(t.Context(), greyReq(tok))
	if err != nil {
		t.Fatal(err)
	}
	if second.GetDecision() != riskv1.Decision_DECISION_VERIFY || second.GetVerifyWaived() || second.GetDegraded() {
		t.Errorf("replay: decision %v waived %v degraded %v", second.GetDecision(), second.GetVerifyWaived(), second.GetDegraded())
	}
	if second.GetReason() != "GREYLISTED" {
		t.Errorf("replay reason %q", second.GetReason())
	}
}

func TestServiceVerifyTokenNotConsumedUnlessNeeded(t *testing.T) {
	t.Run("a pass request leaves the token alone", func(t *testing.T) {
		vf := newVerifyFixture(t, nil)
		tok := vf.token(t, 42, riskv1.Scene_SCENE_ORDER_SUBMIT)
		resp, err := vf.svc.Decide(t.Context(), greyReq(tok))
		if err != nil || resp.GetDecision() != riskv1.Decision_DECISION_PASS || resp.GetVerifyWaived() {
			t.Fatalf("%v, %v", resp, err)
		}
		if n := vf.nonces.calls.Load(); n != 0 {
			t.Fatalf("Use called %d times for a pass request", n)
		}
		// 之后被要求验证的请求还能用它。
		vf.lists.res = list.Result{Grey: true}
		resp, err = vf.svc.Decide(t.Context(), greyReq(tok))
		if err != nil || resp.GetDecision() != riskv1.Decision_DECISION_PASS || !resp.GetVerifyWaived() {
			t.Errorf("later use: %v, %v", resp, err)
		}
	})
	t.Run("a reject request is not saved by a token", func(t *testing.T) {
		vf := newVerifyFixture(t, nil)
		vf.lists.res = list.Result{Black: true, Grey: true}
		tok := vf.token(t, 42, riskv1.Scene_SCENE_ORDER_SUBMIT)
		resp, err := vf.svc.Decide(t.Context(), greyReq(tok))
		if err != nil {
			t.Fatal(err)
		}
		if resp.GetDecision() != riskv1.Decision_DECISION_REJECT || resp.GetVerifyWaived() {
			t.Errorf("decision %v waived %v", resp.GetDecision(), resp.GetVerifyWaived())
		}
		if n := vf.nonces.calls.Load(); n != 0 {
			t.Errorf("Use called %d times for a reject", n)
		}
	})
	t.Run("a whitelisted user passes directly", func(t *testing.T) {
		vf := newVerifyFixture(t, nil)
		vf.lists.res = list.Result{White: true, Grey: true}
		tok := vf.token(t, 42, riskv1.Scene_SCENE_ORDER_SUBMIT)
		resp, err := vf.svc.Decide(t.Context(), greyReq(tok))
		if err != nil || resp.GetDecision() != riskv1.Decision_DECISION_PASS || resp.GetVerifyWaived() {
			t.Fatalf("%v, %v", resp, err)
		}
		if n := vf.nonces.calls.Load(); n != 0 {
			t.Errorf("Use called %d times for a whitelisted user", n)
		}
	})
}

func TestServiceVerifyBadTokensNeverReachRedis(t *testing.T) {
	tests := []struct {
		name  string
		token func(vf *verifyFixture) string
	}{
		{"another user", func(vf *verifyFixture) string { return vf.token(t, 43, riskv1.Scene_SCENE_ORDER_SUBMIT) }},
		{"another scene", func(vf *verifyFixture) string { return vf.token(t, 42, riskv1.Scene_SCENE_COUPON_CLAIM) }},
		{"expired", func(vf *verifyFixture) string {
			tok, _, err := vf.signer.Issue(42, riskv1.Scene_SCENE_ORDER_SUBMIT, verifyNow.Add(-2*verify.DefaultTTL))
			if err != nil {
				t.Fatal(err)
			}
			return tok
		}},
		{"garbage", func(*verifyFixture) string { return "not-a-token" }},
		{"too long", func(*verifyFixture) string { return strings.Repeat("x", 4096) }},
		{"signed with another key", func(*verifyFixture) string {
			tok, _, err := newSigner(t, 'b').Issue(42, riskv1.Scene_SCENE_ORDER_SUBMIT, verifyNow)
			if err != nil {
				t.Fatal(err)
			}
			return tok
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vf := newVerifyFixture(t, nil)
			vf.lists.res = list.Result{Grey: true}
			resp, err := vf.svc.Decide(t.Context(), greyReq(tt.token(vf)))
			if err != nil {
				t.Fatal(err)
			}
			if resp.GetDecision() != riskv1.Decision_DECISION_VERIFY || resp.GetVerifyWaived() || resp.GetDegraded() {
				t.Errorf("decision %v waived %v degraded %v", resp.GetDecision(), resp.GetVerifyWaived(), resp.GetDegraded())
			}
			if n := vf.nonces.calls.Load(); n != 0 {
				t.Errorf("a bad token reached Redis (%d calls)", n)
			}
		})
	}
	t.Run("tokens are not configured", func(t *testing.T) {
		vf := newVerifyFixture(t, func(d *Deps) { d.Tokens = nil })
		vf.lists.res = list.Result{Grey: true}
		// 别的 Signer 签的、本来有效的凭证。
		tok := vf.token(t, 42, riskv1.Scene_SCENE_ORDER_SUBMIT)
		resp, err := vf.svc.Decide(t.Context(), greyReq(tok))
		if err != nil || resp.GetDecision() != riskv1.Decision_DECISION_VERIFY || resp.GetVerifyWaived() {
			t.Fatalf("%v, %v", resp, err)
		}
		if vf.nonces.calls.Load() != 0 {
			t.Error("Use called with no signer")
		}
	})
}

func TestServiceVerifyRedisUnavailable(t *testing.T) {
	wantAccepted := func(t *testing.T, resp *riskv1.DecideResponse, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if resp.GetDecision() != riskv1.Decision_DECISION_PASS || !resp.GetVerifyWaived() || !resp.GetDegraded() {
			t.Errorf("decision %v waived %v degraded %v", resp.GetDecision(), resp.GetVerifyWaived(), resp.GetDegraded())
		}
	}
	t.Run("Use fails", func(t *testing.T) {
		vf := newVerifyFixture(t, nil)
		vf.lists.res = list.Result{Grey: true}
		vf.nonces.err = errors.New("redis down")
		tok := vf.token(t, 42, riskv1.Scene_SCENE_ORDER_SUBMIT)
		resp, err := vf.svc.Decide(t.Context(), greyReq(tok))
		wantAccepted(t, resp, err)
		if vf.nonces.calls.Load() != 1 {
			t.Errorf("calls = %d", vf.nonces.calls.Load())
		}
	})
	t.Run("breaker opens after consecutive failures", func(t *testing.T) {
		vf := newVerifyFixture(t, nil)
		vf.lists.res = list.Result{Grey: true}
		vf.nonces.err = errors.New("redis down")
		tok := vf.token(t, 42, riskv1.Scene_SCENE_ORDER_SUBMIT)
		for range breaker.DefaultFailures {
			resp, err := vf.svc.Decide(t.Context(), greyReq(tok))
			wantAccepted(t, resp, err)
		}
		if n := vf.nonces.calls.Load(); n != breaker.DefaultFailures {
			t.Fatalf("calls before the breaker opened = %d, want %d", n, breaker.DefaultFailures)
		}
		for range 3 {
			resp, err := vf.svc.Decide(t.Context(), greyReq(tok))
			wantAccepted(t, resp, err)
		}
		if n := vf.nonces.calls.Load(); n != breaker.DefaultFailures {
			t.Errorf("Use was called with the breaker open: %d calls", n)
		}
	})
	t.Run("no Nonces configured", func(t *testing.T) {
		vf := newVerifyFixture(t, func(d *Deps) { d.Nonces = nil })
		vf.lists.res = list.Result{Grey: true}
		tok := vf.token(t, 42, riskv1.Scene_SCENE_ORDER_SUBMIT)
		resp, err := vf.svc.Decide(t.Context(), greyReq(tok))
		wantAccepted(t, resp, err)
	})
	t.Run("risk_counters switch is off", func(t *testing.T) {
		vf := newVerifyFixture(t, nil)
		vf.lists.res = list.Result{Grey: true}
		if err := vf.switches.SetMode(SwitchCounters, degrade.ModeOff); err != nil {
			t.Fatal(err)
		}
		tok := vf.token(t, 42, riskv1.Scene_SCENE_ORDER_SUBMIT)
		resp, err := vf.svc.Decide(t.Context(), greyReq(tok))
		wantAccepted(t, resp, err)
		if n := vf.nonces.calls.Load(); n != 0 {
			t.Errorf("Use called %d times with the switch off", n)
		}
	})
}

// 同一个凭证被很多请求同时拿来用，只能有一个放行：一次性靠 Nonces，不靠 Decide 自己。
func TestServiceVerifyConcurrentUseOfOneToken(t *testing.T) {
	vf := newVerifyFixture(t, nil)
	vf.lists.res = list.Result{Grey: true}
	tok := vf.token(t, 42, riskv1.Scene_SCENE_ORDER_SUBMIT)

	const n = 50
	var passes, verifies, other atomic.Int64
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			resp, err := vf.svc.Decide(t.Context(), greyReq(tok))
			switch {
			case err != nil:
				other.Add(1)
			case resp.GetDecision() == riskv1.Decision_DECISION_PASS && resp.GetVerifyWaived():
				passes.Add(1)
			case resp.GetDecision() == riskv1.Decision_DECISION_VERIFY && !resp.GetVerifyWaived():
				verifies.Add(1)
			default:
				other.Add(1)
			}
		})
	}
	wg.Wait()
	if passes.Load() != 1 || verifies.Load() != n-1 || other.Load() != 0 {
		t.Errorf("passes %d, verifies %d, other %d; want 1, %d, 0", passes.Load(), verifies.Load(), other.Load(), n-1)
	}
}
