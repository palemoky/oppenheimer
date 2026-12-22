package durable

import (
	"context"
	"errors"
	"fmt"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/palemoky/oppenheimer/experiments/remediation"
)

// Service 用 Temporal 的客户端实现 remediation.Service。它自己没有状态：单的一切都在工作流里。
type Service struct {
	c      client.Client
	queue  string
	policy remediation.Policy
}

// NewService 返回一个 Service。taskQueue 是处理这些工作流的 worker 监听的队列。
func NewService(c client.Client, taskQueue string, policy remediation.Policy) (*Service, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	return &Service{c: c, queue: taskQueue, policy: policy}, nil
}

// NewWorker 返回一个注册好工作流和 activity 的 worker，还没有启动。
func NewWorker(c client.Client, taskQueue string, exec remediation.Executor) worker.Worker {
	w := worker.New(c, taskQueue, worker.Options{})
	w.RegisterWorkflowWithOptions(Workflow, workflow.RegisterOptions{Name: WorkflowName})
	w.RegisterActivity(&Activities{Exec: exec})
	return w
}

// WorkflowID 是一张单对应的工作流 ID。
func WorkflowID(id string) string { return "remediation-" + id }

// Propose 实现 remediation.Service。
//
// 幂等靠工作流 ID：同一个 ID 的工作流还在跑时返回已有的那个（USE_EXISTING），已经结束的不许再开（REJECT_DUPLICATE）。
// 后一条只在历史的保留期之内成立：保留期过了，结束的工作流被清掉，同一个 ID 可以再开一个。
func (s *Service) Propose(ctx context.Context, p remediation.Proposal) (remediation.Record, error) {
	if err := p.Validate(); err != nil {
		return remediation.Record{}, err
	}
	fp, err := p.Fingerprint()
	if err != nil {
		return remediation.Record{}, err
	}
	_, err = s.c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       WorkflowID(p.ID),
		TaskQueue:                s.queue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}, WorkflowName, Input{Proposal: p, Policy: s.policy})
	if err != nil {
		if _, dup := errors.AsType[*serviceerror.WorkflowExecutionAlreadyStarted](err); !dup {
			return remediation.Record{}, fmt.Errorf("start workflow for %s: %w", p.ID, err)
		}
	}
	rec, err := s.Get(ctx, p.ID)
	if err != nil {
		return remediation.Record{}, err
	}
	got, err := rec.Proposal.Fingerprint()
	if err != nil {
		return remediation.Record{}, err
	}
	if got != fp {
		return rec, fmt.Errorf("%w: %s", remediation.ErrConflict, p.ID)
	}
	return rec, nil
}

// Decide 实现 remediation.Service。
func (s *Service) Decide(ctx context.Context, id string, d remediation.Decision) (remediation.Record, error) {
	var rec remediation.Record
	h, err := s.c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   WorkflowID(id),
		UpdateName:   UpdateDecide,
		Args:         []any{d},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err == nil {
		err = h.Get(ctx, &rec)
	}
	if err == nil {
		return rec, nil
	}
	// 校验没通过：和已有的决定相反。
	if appErr, ok := errors.AsType[*temporal.ApplicationError](err); ok && appErr.Type() == errTypeNotPending {
		rec, gerr := s.Get(ctx, id)
		if gerr != nil {
			return remediation.Record{}, gerr
		}
		return rec, fmt.Errorf("%w: status is %s", remediation.ErrNotPending, rec.Status)
	}
	// 工作流已经结束（或者根本没有）：update 送不进去了，按结束时的那张单来答。
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		rec, gerr := s.Get(ctx, id)
		if gerr != nil {
			return remediation.Record{}, gerr
		}
		return rec, remediation.SameDecision(rec, d)
	}
	return remediation.Record{}, fmt.Errorf("decide remediation %s: %w", id, err)
}

// Get 实现 remediation.Service。
//
// 结束了的工作流从它的结果里读（只要服务端在）；还在跑的要发 query，query 是 worker 重放历史算出来的，
// 所以 worker 不在线时读不到还在跑的单。手写实现读的是数据库的一行，没有这个依赖。
func (s *Service) Get(ctx context.Context, id string) (remediation.Record, error) {
	var rec remediation.Record
	wid := WorkflowID(id)
	desc, err := s.c.DescribeWorkflow(ctx, wid, "")
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			return rec, fmt.Errorf("%w: %s", remediation.ErrNotFound, id)
		}
		return rec, fmt.Errorf("describe workflow of %s: %w", id, err)
	}
	switch st := desc.Status; st {
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		if err := s.c.GetWorkflow(ctx, wid, "").Get(ctx, &rec); err != nil {
			return rec, fmt.Errorf("read workflow result of %s: %w", id, err)
		}
		return rec, nil
	case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
		val, err := s.c.QueryWorkflow(ctx, wid, "", QueryRecord)
		if err != nil {
			return rec, fmt.Errorf("query workflow of %s: %w", id, err)
		}
		if err := val.Get(&rec); err != nil {
			return rec, fmt.Errorf("decode query result of %s: %w", id, err)
		}
		return rec, nil
	default:
		// 被人手工终止、或者工作流的代码自己出了错。都不是这张单的正常结果，交给人看。
		return rec, fmt.Errorf("workflow of %s ended abnormally: %s", id, st)
	}
}
