package durable

import (
	"context"
	"errors"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/palemoky/oppenheimer/experiments/remediation"
)

// Activities 把 remediation.Executor 的三个方法包成 activity。工作流的代码不能做 I/O，
// 所有碰外部系统的事都在 activity 里；activity 是普通的 Go 代码，至少执行一次。
type Activities struct {
	Exec remediation.Executor
}

// heartbeatTimeout 是服务端多久收不到心跳就认定这次尝试没了。
func heartbeatTimeout(p remediation.Policy) time.Duration {
	return max(p.StepTimeout/3, time.Second)
}

// Precheck 核对处置的前提。
func (a *Activities) Precheck(ctx context.Context, p remediation.Proposal) error {
	return a.run(ctx, p, a.Exec.Precheck)
}

// Apply 执行处置。
func (a *Activities) Apply(ctx context.Context, p remediation.Proposal) error {
	return a.run(ctx, p, a.Exec.Apply)
}

// Verify 核对处置的效果。
func (a *Activities) Verify(ctx context.Context, p remediation.Proposal) error {
	return a.run(ctx, p, a.Exec.Verify)
}

func (a *Activities) run(ctx context.Context, p remediation.Proposal, call func(context.Context, remediation.Proposal) error) error {
	// worker 正常停下时 activity 的 ctx 不会马上取消（先关的是 GetWorkerStopChannel），这里把两者接起来：
	// 进程要退出时这一步立刻放手，和手写实现里 ctx 取消时的做法一样。
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := activity.GetWorkerStopChannel(ctx)

	// 心跳在旁边的协程里按固定的间隔发。它证明的只是“这个进程还活着”，不是“这一步有进展”：
	// Executor 的调用是不透明的，中间没有可以汇报的进度。
	hb := heartbeatTimeout(remediation.Policy{StepTimeout: activity.GetInfo(ctx).StartToCloseTimeout}) / 3
	go func() {
		ticker := time.NewTicker(hb)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				cancel()
				return
			case <-ticker.C:
				activity.RecordHeartbeat(ctx)
			}
		}
	}()

	err := call(ctx, p)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, remediation.ErrStale):
		return temporal.NewNonRetryableApplicationError(err.Error(), errTypeStale, err)
	case remediation.IsPermanent(err):
		return temporal.NewNonRetryableApplicationError(err.Error(), errTypePermanent, err)
	default:
		return err
	}
}
