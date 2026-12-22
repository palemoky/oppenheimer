// Package durable 是审批流程的 Temporal 实现：一张处置单是一个工作流，等审批是工作流里的一次等待，
// 执行阶段的三步是三个 activity。
//
// 手写实现里要自己负责的事（进度存在哪、谁来唤醒、租约、重试的计数、流水），这里都交给了 Temporal 的事件历史；
// 换来的是工作流代码必须确定（同样的历史重放出同样的决定），以及多一套要运行的服务。
// 对比见设计文档 6c 处置审批的第 6 节。
package durable

import (
	"errors"
	"fmt"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/palemoky/oppenheimer/experiments/remediation"
)

const (
	// WorkflowName 是工作流的类型名。写成常量而不是用函数名：函数改名不该让在途的工作流找不到自己的代码。
	WorkflowName = "Remediation"
	// QueryRecord 是读现在这张单的 query。
	QueryRecord = "record"
	// UpdateDecide 是记下人的决定的 update。
	UpdateDecide = "decide"

	// 错误的类型名：activity 和 update 的错误跨进程传的是字符串，靠它认回来。
	errTypeStale      = "Stale"
	errTypePermanent  = "Permanent"
	errTypeNotPending = "NotPending"
)

// Input 是工作流的输入。执行参数随输入进来、记在历史里：工作流代码不能读进程的配置，
// 否则改了配置之后重放出来的决定和当时的不一样。
type Input struct {
	Proposal remediation.Proposal `json:"proposal"`
	Policy   remediation.Policy   `json:"policy"`
}

// Workflow 是一张处置单的一生。
//
// 这个函数会被重放：进程重启之后，SDK 拿事件历史把它从头再跑一遍，跑到历史的尽头就恢复到了死之前的位置。
// 所以它里面不能有不确定的东西：时间用 workflow.Now，等待用 workflow 包的原语，不直接做 I/O。
func Workflow(ctx workflow.Context, in Input) (remediation.Record, error) {
	now := workflow.Now(ctx)
	rec := remediation.Record{
		Proposal:  in.Proposal,
		Status:    remediation.StatusProposed,
		CreatedAt: now,
		ExpiresAt: now.Add(in.Proposal.TTL),
		UpdatedAt: now,
	}
	set := func(s remediation.Status, lastErr string) {
		rec.Status, rec.LastError, rec.UpdatedAt = s, lastErr, workflow.Now(ctx)
	}

	if err := workflow.SetQueryHandler(ctx, QueryRecord, func() (remediation.Record, error) {
		return rec, nil
	}); err != nil {
		return rec, fmt.Errorf("register query handler: %w", err)
	}

	// 决定用 update 而不是 signal：update 有校验，也有返回值，调用方当场知道决定有没有被采纳。
	// signal 只是把消息放进历史，“来晚了”“和已有的决定相反”要调用方事后再查。
	// 代价在设计文档 6.3：update 要有 worker 在线才能被受理，signal 不用。
	err := workflow.SetUpdateHandlerWithOptions(ctx, UpdateDecide,
		func(_ workflow.Context, d remediation.Decision) (remediation.Record, error) {
			if rec.Decision == nil {
				rec.Decision = &d
				if d.Approve {
					set(remediation.StatusApproved, "")
				} else {
					set(remediation.StatusRejected, "")
				}
			}
			return rec, nil
		},
		workflow.UpdateHandlerOptions{
			// 校验不通过的 update 不进历史。工作流的代码是单线程跑的，所以这里的“先看再改”不需要锁，
			// 也不需要数据库那样的条件更新。
			Validator: func(_ workflow.Context, d remediation.Decision) error {
				if rec.Status == remediation.StatusProposed {
					return nil
				}
				if err := remediation.SameDecision(rec, d); err != nil {
					return temporal.NewNonRetryableApplicationError(err.Error(), errTypeNotPending, nil)
				}
				return nil
			},
		})
	if err != nil {
		return rec, fmt.Errorf("register update handler: %w", err)
	}

	// 等人决定，最多等 TTL。这一个定时器记在服务端，等几个小时、中间进程重启多少次都不影响它到点。
	if _, err := workflow.AwaitWithTimeout(ctx, in.Proposal.TTL, func() bool { return rec.Decision != nil }); err != nil {
		return rec, err
	}
	// 用“有没有决定”而不是 AwaitWithTimeout 的返回值来判断：定时器到点和 update 落在同一批事件里时，
	// 已经答复调用方“批准了”的决定不能再被当成过期。
	if rec.Decision == nil {
		set(remediation.StatusExpired, "")
		return rec, nil
	}
	if !rec.Decision.Approve {
		return rec, nil
	}

	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		// 一次尝试的时限。进程死掉的那次尝试不会报回任何结果，服务端等到这个时限才知道要重试。
		StartToCloseTimeout: in.Policy.StepTimeout,
		// 心跳让服务端更早发现进程没了，不用等满 StartToCloseTimeout。
		HeartbeatTimeout: heartbeatTimeout(in.Policy),
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:        in.Policy.InitialBackoff,
			BackoffCoefficient:     2,
			MaximumInterval:        in.Policy.MaxBackoff,
			MaximumAttempts:        int32(min(in.Policy.MaxAttempts, 1<<30)), //nolint:gosec // 上面封了顶，不会溢出
			NonRetryableErrorTypes: []string{errTypeStale, errTypePermanent},
		},
	})
	var a *Activities

	// 每个 activity 做完，结果就记进了历史。重放时走到这里直接拿历史里的结果，不会再执行一遍：
	// 手写实现里的 status 那一列（做到第几步了）在这里是历史自己。
	if err := workflow.ExecuteActivity(actx, a.Precheck, in.Proposal).Get(ctx, nil); err != nil {
		return finish(&rec, set, err), nil
	}
	set(remediation.StatusApplying, "")
	if err := workflow.ExecuteActivity(actx, a.Apply, in.Proposal).Get(ctx, nil); err != nil {
		return finish(&rec, set, err), nil
	}
	set(remediation.StatusVerifying, "")
	if err := workflow.ExecuteActivity(actx, a.Verify, in.Proposal).Get(ctx, nil); err != nil {
		return finish(&rec, set, err), nil
	}
	set(remediation.StatusSucceeded, "")
	return rec, nil
}

// finish 把一步的最终失败（重试耗尽，或者不可重试）记成终态。工作流本身照常结束：
// “处置失败了”是这张单的一个结果，不是工作流这段程序出了错。
func finish(rec *remediation.Record, set func(remediation.Status, string), err error) remediation.Record {
	status := remediation.StatusFailed
	msg := err.Error()
	if appErr, ok := errors.AsType[*temporal.ApplicationError](err); ok {
		msg = appErr.Message()
		if appErr.Type() == errTypeStale {
			status = remediation.StatusStale
		}
	}
	set(status, msg)
	return *rec
}
