package durable_test

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	sdklog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/palemoky/oppenheimer/experiments/remediation"
	"github.com/palemoky/oppenheimer/experiments/remediation/conformance"
	"github.com/palemoky/oppenheimer/experiments/remediation/durable"
	"github.com/palemoky/oppenheimer/experiments/remediation/fakeexec"
)

// addrEnv 是指定 Temporal 开发版 server 的环境变量（make temporal-up 启动，Makefile 导出）。
const addrEnv = "OPPENHEIMER_TEST_TEMPORAL_ADDR"

// quiet 把 SDK 的日志压到只剩错误：worker 被停掉时它会打一串 warn，都是用例故意造成的。
var quiet = sdklog.NewStructuredLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError + 1})))

// dial 连到开发版 server。没有设地址或者连不上时跳过：它是可选的依赖（和 Redis 的 Sentinel、Cluster 两种模式一样）。
func dial(t *testing.T) client.Client {
	t.Helper()
	addr := os.Getenv(addrEnv)
	if addr == "" {
		t.Skipf("%s is not set; run `make temporal-up` and `make test`", addrEnv)
	}
	c, err := client.Dial(client.Options{HostPort: addr, Logger: quiet})
	if err != nil {
		t.Skipf("temporal dev server at %s is not reachable (run `make temporal-up`): %v", addr, err)
	}
	t.Cleanup(c.Close)
	return c
}

type harness struct {
	c     client.Client
	queue string
	exec  *fakeexec.Fake
	svc   *durable.Service
	w     worker.Worker
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	c := dial(t)
	// 每个用例一个任务队列：worker 只拿自己这个用例的工作流。
	h := &harness{c: c, queue: "remediation-test-" + rand.Text(), exec: fakeexec.New()}
	svc, err := durable.NewService(c, h.queue, conformance.Policy())
	if err != nil {
		t.Fatalf("durable.NewService: %v", err)
	}
	h.svc = svc
	t.Cleanup(func() { h.StopWorker(t) })
	return h
}

func (h *harness) Service() remediation.Service { return h.svc }
func (h *harness) Exec() *fakeexec.Fake         { return h.exec }

func (h *harness) StartWorker(t *testing.T) {
	t.Helper()
	h.w = durable.NewWorker(h.c, h.queue, h.exec)
	if err := h.w.Start(); err != nil {
		t.Fatalf("start worker: %v", err)
	}
}

// StopWorker 停掉 worker，并清掉进程里缓存的工作流状态。
//
// SDK 把跑到一半的工作流留在一个进程级的缓存里（sticky cache），同一个进程里新起的 worker 会直接接着用，
// 不重放历史。真的进程重启没有这个缓存，所以这里手工清掉，逼新的 worker 从历史重放：要测的就是重放。
func (h *harness) StopWorker(*testing.T) {
	if h.w == nil {
		return
	}
	h.w.Stop()
	h.w = nil
	worker.PurgeStickyWorkflowCache()
}

func TestConformance(t *testing.T) {
	conformance.Run(t, func(t *testing.T) conformance.Harness { return newHarness(t) })
}

func testProposal(ttl time.Duration) remediation.Proposal {
	return remediation.Proposal{
		ID: "d-" + rand.Text(), RunID: "run-1", Kind: remediation.KindRestart, Target: "prod/order",
		Reason: "test", TTL: ttl,
	}
}

func awaitStatus(t *testing.T, svc remediation.Service, id string, want remediation.Status) remediation.Record {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		rec, err := svc.Get(t.Context(), id)
		if err == nil && rec.Status == want {
			return rec
		}
		if time.Now().After(deadline) {
			t.Fatalf("status = %s (err %v), want %s", rec.Status, err, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// 一张走完的单的历史能被现在的代码原样重放出来。改了工作流的代码之后，拿旧的历史跑一遍这个检查，
// 就知道在途的工作流会不会因为新代码“走了另一条路”而卡死（不确定性错误）。
// 手写实现没有对应的检查：它的“旧数据配新代码”问题是表结构和状态编码的兼容，靠迁移和评审。
func TestHistoryReplaysWithCurrentCode(t *testing.T) {
	h := newHarness(t)
	h.StartWorker(t)
	h.exec.Fail(fakeexec.StepApply, 1)
	p := testProposal(time.Minute)
	if _, err := h.svc.Propose(t.Context(), p); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	if _, err := h.svc.Decide(t.Context(), p.ID, remediation.Decision{Approve: true, By: "alice"}); err != nil {
		t.Fatalf("Decide: %v", err)
	}
	awaitStatus(t, h.svc, p.ID, remediation.StatusSucceeded)

	wid := durable.WorkflowID(p.ID)
	events := 0
	iter := h.c.GetWorkflowHistory(t.Context(), wid, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		ev, err := iter.Next()
		if err != nil {
			t.Fatalf("read history: %v", err)
		}
		events++
		t.Logf("%3d %s", ev.GetEventId(), ev.GetEventType())
	}
	// 记下来给设计文档的对比用：一张正常走完的单在服务端留下多少条事件。
	t.Logf("history of one approved remediation (apply retried once): %d events", events)

	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(durable.Workflow, workflow.RegisterOptions{Name: durable.WorkflowName})
	err := replayer.ReplayWorkflowExecution(t.Context(), h.c.WorkflowService(), quiet, "default", workflow.Execution{ID: wid})
	if err != nil {
		t.Fatalf("replaying the recorded history with the current code: %v", err)
	}
}

// worker 不在线时点批准，调用方等到自己的时限也拿不到答复。手写实现这时是立刻成功的（决定是数据库里的一次更新）。
// 这个用例把这一点钉住，并记下 worker 回来之后那个没有答复的决定到底有没有生效。
func TestDecideBlocksWhileNoWorkerIsRunning(t *testing.T) {
	h := newHarness(t)
	h.StartWorker(t)
	p := testProposal(time.Minute)
	if _, err := h.svc.Propose(t.Context(), p); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	h.StopWorker(t)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := h.svc.Decide(ctx, p.ID, remediation.Decision{Approve: true, By: "alice"})
	if err == nil {
		t.Fatal("Decide succeeded with no worker running; the comparison in the design doc assumes it cannot")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Logf("Decide with no worker failed with: %v", err)
	}

	h.StartWorker(t)
	time.Sleep(3 * time.Second)
	rec, err := h.svc.Get(t.Context(), p.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	t.Logf("after the worker came back, the decision that timed out left the record as: %s (apply called %d times)",
		rec.Status, h.exec.Calls(p.ID, fakeexec.StepApply))
}

// 下面两个用例不连 server：SDK 的测试环境在进程里跑工作流，时间是假的，等半小时的定时器一瞬间就过去。
// 手写实现的时间在数据库的时钟上，测过期只能真的等，所以那边的用例把时限压到了 1 秒。

func newEnv(t *testing.T, exec remediation.Executor) *testsuite.TestWorkflowEnvironment {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(quiet)
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(durable.Workflow, workflow.RegisterOptions{Name: durable.WorkflowName})
	env.RegisterActivity(&durable.Activities{Exec: exec})
	return env
}

func TestExpiresAfterThirtyMinutesOfWorkflowTime(t *testing.T) {
	exec := fakeexec.New()
	env := newEnv(t, exec)
	p := testProposal(30 * time.Minute)
	started := time.Now()
	env.ExecuteWorkflow(durable.WorkflowName, durable.Input{Proposal: p, Policy: remediation.DefaultPolicy()})
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Errorf("the test took %s of real time; the test environment should skip the 30-minute wait", elapsed)
	}
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	var rec remediation.Record
	if err := env.GetWorkflowResult(&rec); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if rec.Status != remediation.StatusExpired {
		t.Errorf("status = %s, want %s", rec.Status, remediation.StatusExpired)
	}
	if got := rec.UpdatedAt.Sub(rec.CreatedAt); got != 30*time.Minute {
		t.Errorf("expired %s after it was proposed, want 30m", got)
	}
	if got := exec.Calls(p.ID, fakeexec.StepApply); got != 0 {
		t.Errorf("apply was called %d times, want 0", got)
	}
}

type updateResult struct {
	t        *testing.T
	rejected error
	done     bool
}

func (u *updateResult) Accept()          {}
func (u *updateResult) Reject(err error) { u.rejected = err }
func (u *updateResult) Complete(_ any, err error) {
	if err != nil {
		u.t.Errorf("update completed with error: %v", err)
	}
	u.done = true
}

func TestApprovedTwentyMinutesInThenRejectionRefused(t *testing.T) {
	exec := fakeexec.New()
	env := newEnv(t, exec)
	p := testProposal(30 * time.Minute)

	approved := &updateResult{t: t}
	late := &updateResult{t: t}
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(durable.UpdateDecide, "approve", approved, remediation.Decision{Approve: true, By: "alice"})
		// 紧跟着来一个相反的决定：校验不通过，不进历史。
		env.UpdateWorkflow(durable.UpdateDecide, "reject", late, remediation.Decision{Approve: false, By: "bob"})
	}, 20*time.Minute)

	env.ExecuteWorkflow(durable.WorkflowName, durable.Input{Proposal: p, Policy: remediation.DefaultPolicy()})
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	var rec remediation.Record
	if err := env.GetWorkflowResult(&rec); err != nil {
		t.Fatalf("workflow result: %v", err)
	}
	if rec.Status != remediation.StatusSucceeded {
		t.Errorf("status = %s (last error %q), want %s", rec.Status, rec.LastError, remediation.StatusSucceeded)
	}
	if !approved.done || approved.rejected != nil {
		t.Errorf("the approval: done = %v, rejected = %v; want it accepted and completed", approved.done, approved.rejected)
	}
	if late.rejected == nil {
		t.Error("the opposite decision after the approval was not rejected by the validator")
	}
	if got := exec.Calls(p.ID, fakeexec.StepApply); got != 1 {
		t.Errorf("apply was called %d times, want 1", got)
	}
}
