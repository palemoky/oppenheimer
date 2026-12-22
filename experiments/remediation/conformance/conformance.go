// Package conformance 是两种实现共用的场景用例。同一套用例两边都要过，比较才有意义：
// 过了说明两边对外的行为一样，剩下的差别就只是各自为此要写、要运行、要懂的东西。
package conformance

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/experiments/remediation"
	"github.com/palemoky/oppenheimer/experiments/remediation/fakeexec"
)

// Harness 是一种实现在测试里的样子。每个用例拿到一个全新的。
type Harness interface {
	Service() remediation.Service
	Exec() *fakeexec.Fake
	// StartWorker 启动处理进程（手写实现的处理循环，Temporal 的 worker）。
	StartWorker(t *testing.T)
	// StopWorker 让处理进程“死掉”：手上的事不收尾，内存里的状态全部丢掉。
	// 进程内模拟得不如 kill -9 真（那个另做，见设计文档第 7 节），但恢复走的是同一条路径。
	StopWorker(t *testing.T)
}

// Policy 是用例假定的执行参数，各实现的 Harness 必须照这个配。时间都压得很短，为的是用例跑得快。
func Policy() remediation.Policy {
	return remediation.Policy{
		StepTimeout:    2 * time.Second,
		MaxAttempts:    3,
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     500 * time.Millisecond,
	}
}

const (
	// longTTL 是“不该过期”的用例用的审批时限。
	longTTL = 10 * time.Minute
	// settle 是等一张单走到某个状态的上限。强杀之后的恢复要等租约或者 activity 的时限到期，所以给得宽。
	settle = 40 * time.Second
)

// Run 对 newHarness 造出来的实现跑全部用例。
func Run(t *testing.T, newHarness func(t *testing.T) Harness) {
	cases := []struct {
		name string
		fn   func(t *testing.T, h Harness)
	}{
		{"ApprovedRunsEachStepOnce", approvedRunsEachStepOnce},
		{"ProposeIsIdempotent", proposeIsIdempotent},
		{"RejectedNeverRuns", rejectedNeverRuns},
		{"ExpiresWithoutDecision", expiresWithoutDecision},
		{"RepeatedApproveIsIdempotent", repeatedApproveIsIdempotent},
		{"ConcurrentDecisionsHaveOneWinner", concurrentDecisionsHaveOneWinner},
		{"TransientFailureIsRetried", transientFailureIsRetried},
		{"PermanentFailureIsNotRetried", permanentFailureIsNotRetried},
		{"AttemptsAreCapped", attemptsAreCapped},
		{"StalePreconditionSkipsApply", stalePreconditionSkipsApply},
		{"UnknownID", unknownID},
		{"SurvivesRestartWhileWaiting", survivesRestartWhileWaiting},
		{"DecisionWhileWorkerIsDown", decisionWhileWorkerIsDown},
		{"CrashDuringApplyRunsItAgain", crashDuringApplyRunsItAgain},
		{"CrashDuringVerifyDoesNotReapply", crashDuringVerifyDoesNotReapply},
		{"CrashLoopHitsTheAttemptCap", crashLoopHitsTheAttemptCap},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			h := newHarness(t)
			h.StartWorker(t)
			c.fn(t, h)
		})
	}
}

func proposal(ttl time.Duration) remediation.Proposal {
	return remediation.Proposal{
		ID:     "t-" + rand.Text(),
		RunID:  "run-1",
		Kind:   remediation.KindRestart,
		Target: "prod/order",
		Params: map[string]string{"reason_code": "stuck_consumer", "max_unavailable": "1"},
		Reason: "consumer group order.submit has not committed for 10 minutes",
		TTL:    ttl,
	}
}

var (
	approve = remediation.Decision{Approve: true, By: "alice"}
	reject  = remediation.Decision{Approve: false, By: "bob"}
)

func mustPropose(t *testing.T, h Harness, p remediation.Proposal) remediation.Record {
	t.Helper()
	rec, err := h.Service().Propose(t.Context(), p)
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	if rec.Status != remediation.StatusProposed {
		t.Fatalf("status after Propose = %s, want %s", rec.Status, remediation.StatusProposed)
	}
	return rec
}

func mustDecide(t *testing.T, h Harness, id string, d remediation.Decision) remediation.Record {
	t.Helper()
	rec, err := h.Service().Decide(t.Context(), id, d)
	if err != nil {
		t.Fatalf("Decide(%+v): %v", d, err)
	}
	return rec
}

// await 等这张单走到 want。走到了别的终态就不用再等了，直接失败。
func await(t *testing.T, h Harness, id string, want remediation.Status) remediation.Record {
	t.Helper()
	deadline := time.Now().Add(settle)
	var (
		rec remediation.Record
		err error
	)
	for time.Now().Before(deadline) {
		rec, err = h.Service().Get(t.Context(), id)
		if err == nil && rec.Status == want {
			return rec
		}
		if err == nil && rec.Status.Terminal() {
			t.Fatalf("remediation ended as %s (last error %q), want %s", rec.Status, rec.LastError, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("remediation did not reach %s within %s: status %s, err %v", want, settle, rec.Status, err)
	return rec
}

func wantCalls(t *testing.T, h Harness, id string, step fakeexec.Step, want int) {
	t.Helper()
	if got := h.Exec().Calls(id, step); got != want {
		t.Errorf("%s was called %d times, want %d", step, got, want)
	}
}

func wantNotPending(t *testing.T, h Harness, id string, d remediation.Decision, wantStatus remediation.Status) {
	t.Helper()
	rec, err := h.Service().Decide(t.Context(), id, d)
	if !errors.Is(err, remediation.ErrNotPending) {
		t.Fatalf("Decide(%+v) error = %v, want ErrNotPending", d, err)
	}
	if rec.Status != wantStatus {
		t.Errorf("Decide(%+v) returned status %s, want %s", d, rec.Status, wantStatus)
	}
}

func approvedRunsEachStepOnce(t *testing.T, h Harness) {
	p := proposal(longTTL)
	rec := mustPropose(t, h, p)
	if got := rec.ExpiresAt.Sub(rec.CreatedAt); got != longTTL {
		t.Errorf("ExpiresAt - CreatedAt = %s, want %s", got, longTTL)
	}
	if rec.Decision != nil {
		t.Errorf("Decision before deciding = %+v, want nil", rec.Decision)
	}

	rec = mustDecide(t, h, p.ID, approve)
	if rec.Decision == nil || *rec.Decision != approve {
		t.Errorf("Decision after approving = %+v, want %+v", rec.Decision, approve)
	}

	rec = await(t, h, p.ID, remediation.StatusSucceeded)
	if rec.Decision == nil || *rec.Decision != approve {
		t.Errorf("Decision on the finished record = %+v, want %+v", rec.Decision, approve)
	}
	if rec.LastError != "" {
		t.Errorf("LastError on a succeeded record = %q, want empty", rec.LastError)
	}
	for _, step := range []fakeexec.Step{fakeexec.StepPrecheck, fakeexec.StepApply, fakeexec.StepVerify} {
		wantCalls(t, h, p.ID, step, 1)
	}
	if got := h.Exec().Effects(p.ID); got != 1 {
		t.Errorf("effects = %d, want 1", got)
	}
}

func proposeIsIdempotent(t *testing.T, h Harness) {
	p := proposal(longTTL)
	first := mustPropose(t, h, p)
	second := mustPropose(t, h, p)
	if !first.CreatedAt.Equal(second.CreatedAt) {
		t.Errorf("second Propose returned a different record: created %s, then %s", first.CreatedAt, second.CreatedAt)
	}

	changed := p
	changed.Target = "prod/payment"
	if _, err := h.Service().Propose(t.Context(), changed); !errors.Is(err, remediation.ErrConflict) {
		t.Fatalf("Propose with the same id and different content: error = %v, want ErrConflict", err)
	}

	// 已经走完的单再提一次，拿到的还是那一张，不会再来一遍。
	mustDecide(t, h, p.ID, approve)
	await(t, h, p.ID, remediation.StatusSucceeded)
	rec, err := h.Service().Propose(t.Context(), p)
	if err != nil {
		t.Fatalf("Propose after the remediation finished: %v", err)
	}
	if rec.Status != remediation.StatusSucceeded {
		t.Errorf("Propose after the remediation finished returned status %s, want %s", rec.Status, remediation.StatusSucceeded)
	}
	wantCalls(t, h, p.ID, fakeexec.StepApply, 1)
}

func rejectedNeverRuns(t *testing.T, h Harness) {
	p := proposal(longTTL)
	mustPropose(t, h, p)
	rec := mustDecide(t, h, p.ID, reject)
	if rec.Status != remediation.StatusRejected {
		t.Fatalf("status after rejecting = %s, want %s", rec.Status, remediation.StatusRejected)
	}
	// 再拒绝一次是同一个决定，不报错；改口批准不行。
	mustDecide(t, h, p.ID, reject)
	wantNotPending(t, h, p.ID, approve, remediation.StatusRejected)

	rec = await(t, h, p.ID, remediation.StatusRejected)
	if rec.Decision == nil || *rec.Decision != reject {
		t.Errorf("Decision = %+v, want %+v", rec.Decision, reject)
	}
	wantCalls(t, h, p.ID, fakeexec.StepPrecheck, 0)
	wantCalls(t, h, p.ID, fakeexec.StepApply, 0)
}

func expiresWithoutDecision(t *testing.T, h Harness) {
	p := proposal(time.Second)
	mustPropose(t, h, p)
	await(t, h, p.ID, remediation.StatusExpired)
	// 过期之后批准和拒绝都晚了。
	wantNotPending(t, h, p.ID, approve, remediation.StatusExpired)
	wantNotPending(t, h, p.ID, reject, remediation.StatusExpired)
	wantCalls(t, h, p.ID, fakeexec.StepApply, 0)
}

func repeatedApproveIsIdempotent(t *testing.T, h Harness) {
	p := proposal(longTTL)
	mustPropose(t, h, p)
	mustDecide(t, h, p.ID, approve)
	// 执行中再点一次、执行完再点一次，都是同一个决定。
	mustDecide(t, h, p.ID, approve)
	await(t, h, p.ID, remediation.StatusSucceeded)
	rec := mustDecide(t, h, p.ID, approve)
	if rec.Status != remediation.StatusSucceeded {
		t.Errorf("status = %s, want %s", rec.Status, remediation.StatusSucceeded)
	}
	wantNotPending(t, h, p.ID, reject, remediation.StatusSucceeded)
	wantCalls(t, h, p.ID, fakeexec.StepApply, 1)
}

func concurrentDecisionsHaveOneWinner(t *testing.T, h Harness) {
	p := proposal(longTTL)
	mustPropose(t, h, p)

	const each = 4
	var (
		wg                       sync.WaitGroup
		mu                       sync.Mutex
		approved, rejected, lost int
		unexpected               []error
	)
	start := make(chan struct{})
	for i := range 2 * each {
		d := approve
		if i%2 == 1 {
			d = reject
		}
		wg.Go(func() {
			<-start
			_, err := h.Service().Decide(context.WithoutCancel(t.Context()), p.ID, d)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil && d.Approve:
				approved++
			case err == nil:
				rejected++
			case errors.Is(err, remediation.ErrNotPending):
				lost++
			default:
				unexpected = append(unexpected, err)
			}
		})
	}
	close(start)
	wg.Wait()

	if len(unexpected) > 0 {
		t.Fatalf("unexpected errors from concurrent Decide: %v", unexpected)
	}
	// 赢的那一种决定全部成功（相同的决定是幂等的），另一种全部被拒。
	switch {
	case approved == each && rejected == 0 && lost == each:
		await(t, h, p.ID, remediation.StatusSucceeded)
		wantCalls(t, h, p.ID, fakeexec.StepApply, 1)
	case rejected == each && approved == 0 && lost == each:
		await(t, h, p.ID, remediation.StatusRejected)
		wantCalls(t, h, p.ID, fakeexec.StepApply, 0)
	default:
		t.Fatalf("approved = %d, rejected = %d, lost = %d: want one side to win all %d and the other to lose all %d",
			approved, rejected, lost, each, each)
	}
}

func transientFailureIsRetried(t *testing.T, h Harness) {
	h.Exec().Fail(fakeexec.StepApply, 2)
	p := proposal(longTTL)
	mustPropose(t, h, p)
	mustDecide(t, h, p.ID, approve)
	await(t, h, p.ID, remediation.StatusSucceeded)
	wantCalls(t, h, p.ID, fakeexec.StepPrecheck, 1)
	wantCalls(t, h, p.ID, fakeexec.StepApply, 3)
	wantCalls(t, h, p.ID, fakeexec.StepVerify, 1)
}

func permanentFailureIsNotRetried(t *testing.T, h Harness) {
	h.Exec().FailPermanently(fakeexec.StepApply)
	p := proposal(longTTL)
	mustPropose(t, h, p)
	mustDecide(t, h, p.ID, approve)
	rec := await(t, h, p.ID, remediation.StatusFailed)
	if rec.LastError == "" {
		t.Error("LastError on a failed record is empty")
	}
	wantCalls(t, h, p.ID, fakeexec.StepApply, 1)
	wantCalls(t, h, p.ID, fakeexec.StepVerify, 0)
}

func attemptsAreCapped(t *testing.T, h Harness) {
	h.Exec().Fail(fakeexec.StepApply, -1)
	p := proposal(longTTL)
	mustPropose(t, h, p)
	mustDecide(t, h, p.ID, approve)
	rec := await(t, h, p.ID, remediation.StatusFailed)
	if rec.LastError == "" {
		t.Error("LastError on a failed record is empty")
	}
	wantCalls(t, h, p.ID, fakeexec.StepApply, Policy().MaxAttempts)
	wantCalls(t, h, p.ID, fakeexec.StepVerify, 0)
}

func stalePreconditionSkipsApply(t *testing.T, h Harness) {
	h.Exec().Stale()
	p := proposal(longTTL)
	mustPropose(t, h, p)
	mustDecide(t, h, p.ID, approve)
	await(t, h, p.ID, remediation.StatusStale)
	wantCalls(t, h, p.ID, fakeexec.StepPrecheck, 1)
	wantCalls(t, h, p.ID, fakeexec.StepApply, 0)
}

func unknownID(t *testing.T, h Harness) {
	id := "missing-" + rand.Text()
	if _, err := h.Service().Get(t.Context(), id); !errors.Is(err, remediation.ErrNotFound) {
		t.Errorf("Get of an unknown id: error = %v, want ErrNotFound", err)
	}
	if _, err := h.Service().Decide(t.Context(), id, approve); !errors.Is(err, remediation.ErrNotFound) {
		t.Errorf("Decide on an unknown id: error = %v, want ErrNotFound", err)
	}
}

func survivesRestartWhileWaiting(t *testing.T, h Harness) {
	p := proposal(longTTL)
	before := mustPropose(t, h, p)
	h.StopWorker(t)
	h.StartWorker(t)

	after := await(t, h, p.ID, remediation.StatusProposed)
	if !after.ExpiresAt.Equal(before.ExpiresAt) {
		t.Errorf("deadline moved across the restart: %s, then %s", before.ExpiresAt, after.ExpiresAt)
	}
	mustDecide(t, h, p.ID, approve)
	await(t, h, p.ID, remediation.StatusSucceeded)
	wantCalls(t, h, p.ID, fakeexec.StepApply, 1)
}

// 人点批准的时候处理进程正好不在。决定最后要生效；什么时候答复调用方，两种实现不一样（设计文档 6.3），
// 所以这里只要求：处理进程回来之后 Decide 成功，单走完。
func decisionWhileWorkerIsDown(t *testing.T, h Harness) {
	p := proposal(longTTL)
	mustPropose(t, h, p)
	h.StopWorker(t)

	done := make(chan error, 1)
	go func() {
		_, err := h.Service().Decide(context.WithoutCancel(t.Context()), p.ID, approve)
		done <- err
	}()
	time.Sleep(500 * time.Millisecond)
	h.StartWorker(t)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Decide issued while the worker was down: %v", err)
		}
	case <-time.After(settle):
		t.Fatalf("Decide issued while the worker was down did not return within %s", settle)
	}
	await(t, h, p.ID, remediation.StatusSucceeded)
	wantCalls(t, h, p.ID, fakeexec.StepApply, 1)
}

// 进程死在 Apply 中间：Apply 做没做成没人知道，只能再做一遍。至少一次，靠 Apply 幂等得到“效果上一次”。
func crashDuringApplyRunsItAgain(t *testing.T, h Harness) {
	entered := h.Exec().Hold(fakeexec.StepApply)
	p := proposal(longTTL)
	mustPropose(t, h, p)
	mustDecide(t, h, p.ID, approve)
	waitEntered(t, entered, fakeexec.StepApply)

	h.StopWorker(t)
	h.StartWorker(t)

	await(t, h, p.ID, remediation.StatusSucceeded)
	// 核对前提在死之前已经做完、记下了，不重做。
	wantCalls(t, h, p.ID, fakeexec.StepPrecheck, 1)
	wantCalls(t, h, p.ID, fakeexec.StepApply, 2)
	if got := h.Exec().Effects(p.ID); got != 1 {
		t.Errorf("effects = %d, want 1", got)
	}
}

// 进程死在 Verify 中间：Apply 已经做完并且记下了，重启后不能再做一遍。
// 要是进度没有落盘（只记了“批准了”），重启后会从头再来，Apply 就多做一次。
func crashDuringVerifyDoesNotReapply(t *testing.T, h Harness) {
	entered := h.Exec().Hold(fakeexec.StepVerify)
	p := proposal(longTTL)
	mustPropose(t, h, p)
	mustDecide(t, h, p.ID, approve)
	waitEntered(t, entered, fakeexec.StepVerify)

	h.StopWorker(t)
	h.StartWorker(t)

	await(t, h, p.ID, remediation.StatusSucceeded)
	wantCalls(t, h, p.ID, fakeexec.StepPrecheck, 1)
	wantCalls(t, h, p.ID, fakeexec.StepApply, 1)
	wantCalls(t, h, p.ID, fakeexec.StepVerify, 2)
}

// 一步每次都把进程弄死（没有一次报回结果）：尝试次数照样要到顶，单进失败，不能无限地重来。
// 只在“失败时”计数的实现过不了这一条：死掉的那次尝试没有机会报失败。
func crashLoopHitsTheAttemptCap(t *testing.T, h Harness) {
	entered := h.Exec().Hold(fakeexec.StepApply)
	p := proposal(longTTL)
	mustPropose(t, h, p)
	mustDecide(t, h, p.ID, approve)
	for range Policy().MaxAttempts {
		waitEntered(t, entered, fakeexec.StepApply)
		entered = h.Exec().Hold(fakeexec.StepApply)
		h.StopWorker(t)
		h.StartWorker(t)
	}
	rec := await(t, h, p.ID, remediation.StatusFailed)
	if rec.LastError == "" {
		t.Error("LastError on a failed record is empty")
	}
	wantCalls(t, h, p.ID, fakeexec.StepApply, Policy().MaxAttempts)
	wantCalls(t, h, p.ID, fakeexec.StepVerify, 0)
}

func waitEntered(t *testing.T, entered <-chan struct{}, step fakeexec.Step) {
	t.Helper()
	select {
	case <-entered:
	case <-time.After(settle):
		t.Fatalf("%s was not called within %s", step, settle)
	}
}
