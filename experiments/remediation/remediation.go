// Package remediation 是“带人工确认的处置动作”的审批流程，用两种办法各实现一遍来对比：
// handrolled 是手写的状态机（MySQL 的条件更新加扫描），durable 是 Temporal 的工作流。
//
// 这是对比实验，不是线上的功能：不接进诊断 Agent，执行器是假的。两种实现满足同一个 Service 接口，
// 跑同一套场景用例（conformance 包）。设计见 docs/design/6c-remediation-approval.md。
package remediation

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	jsonv1 "encoding/json"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"
)

// Kind 是处置动作的种类。
type Kind string

// 处置动作的种类。实验里执行器是假的，种类只是数据。
const (
	KindRestart      Kind = "restart"
	KindScale        Kind = "scale"
	KindShiftTraffic Kind = "shift_traffic"
)

// Status 是处置单的状态。
type Status string

// 处置单的状态。批准之后分三步走（核对前提、执行、核对效果），每走完一步状态往前挪一格：
// 进程在任何位置死掉，重启后从状态记着的那一步接着做，做完的步骤不重做。
const (
	// StatusProposed 是等人决定。
	StatusProposed Status = "proposed"
	// StatusApproved 是批准了，还没核对前提。
	StatusApproved Status = "approved"
	// StatusApplying 是前提核对过了，正在执行或者等着执行。
	StatusApplying Status = "applying"
	// StatusVerifying 是执行完了，正在核对效果。
	StatusVerifying Status = "verifying"
	// StatusSucceeded 是执行并核对过了。
	StatusSucceeded Status = "succeeded"
	// StatusFailed 是某一步重试耗尽，或者遇到了重试也不会成功的错误。
	StatusFailed Status = "failed"
	// StatusRejected 是人拒绝了。
	StatusRejected Status = "rejected"
	// StatusExpired 是到时限还没有人决定。
	StatusExpired Status = "expired"
	// StatusStale 是批准了，但执行之前发现前提已经不成立，没有执行。
	StatusStale Status = "stale"
)

// Terminal 报告 s 是不是终态。
func (s Status) Terminal() bool {
	switch s {
	case StatusSucceeded, StatusFailed, StatusRejected, StatusExpired, StatusStale:
		return true
	case StatusProposed, StatusApproved, StatusApplying, StatusVerifying:
		return false
	default:
		return false
	}
}

// Proposal 是一张处置单的内容。提出之后不可变。
type Proposal struct {
	// ID 是幂等键：同一个 ID 提两次得到同一张单，内容不同时报 ErrConflict。
	ID string `json:"id"`
	// RunID 是提出它的那次诊断运行。
	RunID string `json:"run_id"`
	Kind  Kind   `json:"kind"`
	// Target 是处置的对象，例如 "prod/order"。
	Target string            `json:"target"`
	Params map[string]string `json:"params,omitempty"`
	Reason string            `json:"reason"`
	// TTL 是等人决定的时限，从提出时算起。过了就作废：几个小时之前的判断不该拿来动现在的系统。
	TTL time.Duration `json:"ttl"`
}

// jsonOptions 是 Proposal 落盘用的编码：map 按 key 排序（同样的内容字节相同，摘要才相同），
// 时长写成纳秒数。json/v2 对 time.Duration 没有默认的表示，不给这个选项会报错；
// Temporal 的数据转换器用的是 v1，v1 本来就是纳秒数，两边一致。
var jsonOptions = json.JoinOptions(json.Deterministic(true), jsonv1.FormatDurationAsNano(true))

// Encode 返回 p 落盘用的 JSON。
func (p Proposal) Encode() ([]byte, error) {
	b, err := json.Marshal(p, jsonOptions)
	if err != nil {
		return nil, fmt.Errorf("marshal proposal: %w", err)
	}
	return b, nil
}

// DecodeProposal 解开 Encode 的输出。
func DecodeProposal(b []byte) (Proposal, error) {
	var p Proposal
	if err := json.Unmarshal(b, &p, jsonOptions); err != nil {
		return Proposal{}, fmt.Errorf("unmarshal proposal: %w", err)
	}
	return p, nil
}

// Fingerprint 是内容的摘要，用来判断同一个 ID 的两次提议是不是同一张单。
func (p Proposal) Fingerprint() (string, error) {
	b, err := p.Encode()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// Validate 检查必填的字段。
func (p Proposal) Validate() error {
	switch {
	case p.ID == "":
		return errors.New("proposal id is empty")
	case len(p.ID) > 64:
		return errors.New("proposal id is longer than 64 bytes")
	case p.Kind == "":
		return errors.New("proposal kind is empty")
	case p.Target == "":
		return errors.New("proposal target is empty")
	case p.TTL <= 0:
		return errors.New("proposal ttl must be positive")
	}
	return nil
}

// Decision 是人的决定。
type Decision struct {
	Approve bool   `json:"approve"`
	By      string `json:"by"`
}

// Record 是一张处置单现在的样子。
type Record struct {
	Proposal Proposal `json:"proposal"`
	Status   Status   `json:"status"`
	// Decision 在有人决定之前是 nil。
	Decision *Decision `json:"decision,omitempty"`
	// LastError 是最近一次失败的原因；成功的单上是空的。
	LastError string    `json:"last_error,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	ExpiresAt time.Time `json:"expires_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Service 是两种实现共同满足的接口。
type Service interface {
	// Propose 提出一张处置单。幂等：同一个 ID、同样的内容再提一次，返回已有的那张。
	Propose(ctx context.Context, p Proposal) (Record, error)
	// Decide 记下人的决定。幂等：和已经记下的决定相同时返回现在的单，不报错（人连点两次、客户端重试）；
	// 不同，或者单已经过期，返回 ErrNotPending 和现在的单。
	Decide(ctx context.Context, id string, d Decision) (Record, error)
	// Get 返回现在的单。
	Get(ctx context.Context, id string) (Record, error)
}

// Service 返回的错误，用 errors.Is 判断。
var (
	// ErrNotFound 是没有这张单。
	ErrNotFound = errors.New("remediation not found")
	// ErrConflict 是同一个 ID 已经有一张内容不同的单。
	ErrConflict = errors.New("remediation id reused with different content")
	// ErrNotPending 是这张单已经不在等这个决定了：已经有了相反的决定，或者过期了。
	ErrNotPending = errors.New("remediation is not pending this decision")
)

// Executor 是真正去动系统的那一层。实验里用 fakeexec 的假实现。
//
// 三个方法都可能被调用多次（重试、进程死掉之后重做），Apply 必须幂等：
// 用同一个 Proposal.ID 调两次和调一次的效果相同。两种实现都只能保证“至少一次”，靠它得到“效果上恰好一次”。
type Executor interface {
	// Precheck 核对处置的前提还成立。不成立时返回 ErrStale。
	Precheck(ctx context.Context, p Proposal) error
	// Apply 执行处置。
	Apply(ctx context.Context, p Proposal) error
	// Verify 核对处置的效果。
	Verify(ctx context.Context, p Proposal) error
}

// ErrStale 由 Executor.Precheck 返回：处置的前提已经不成立，不该再执行。
var ErrStale = errors.New("remediation precondition no longer holds")

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Permanent 把 err 标成“重试也不会成功”（和 kafkax.Permanent 同一个意思）。nil 原样返回。
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent 报告 err 是不是重试也不会成功的。ErrStale 也算。
func IsPermanent(err error) bool {
	if errors.Is(err, ErrStale) {
		return true
	}
	_, ok := errors.AsType[*permanentError](err)
	return ok
}

// Policy 是执行阶段的参数，两种实现共用。
type Policy struct {
	// StepTimeout 是每一步（核对前提、执行、核对效果）一次尝试的时限。
	StepTimeout time.Duration
	// MaxAttempts 是每一步的总尝试次数（含第一次）。耗尽之后单进 StatusFailed，不再自动重试，等人来看。
	MaxAttempts int
	// InitialBackoff、MaxBackoff 是两次尝试之间的间隔：每次翻倍，到 MaxBackoff 为止。
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
}

// DefaultPolicy 返回默认的执行参数。
func DefaultPolicy() Policy {
	return Policy{
		StepTimeout:    30 * time.Second,
		MaxAttempts:    5,
		InitialBackoff: time.Second,
		MaxBackoff:     30 * time.Second,
	}
}

// Validate 检查参数。
func (p Policy) Validate() error {
	if p.StepTimeout <= 0 || p.MaxAttempts <= 0 || p.InitialBackoff <= 0 || p.MaxBackoff < p.InitialBackoff {
		return fmt.Errorf("invalid policy: %+v", p)
	}
	return nil
}

// SameDecision 判断在已有记录 rec 上再来一个决定 d 该怎么答：nil 表示和已经记下的相同，可以原样返回；
// 否则是 ErrNotPending。只在 rec 已经不是 StatusProposed 时调用。两种实现共用这一条规则。
func SameDecision(rec Record, d Decision) error {
	if rec.Decision != nil && rec.Decision.Approve == d.Approve {
		return nil
	}
	return fmt.Errorf("%w: status is %s", ErrNotPending, rec.Status)
}
