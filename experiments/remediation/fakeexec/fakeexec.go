// Package fakeexec 是 remediation.Executor 的假实现：不碰任何真实的资源，只记下被调用了几次，
// 并且可以按用例的需要失败、卡住。
package fakeexec

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/palemoky/oppenheimer/experiments/remediation"
)

// Step 是执行阶段的一步。
type Step string

// 执行阶段的三步。
const (
	StepPrecheck Step = "precheck"
	StepApply    Step = "apply"
	StepVerify   Step = "verify"
)

// ErrTransient 是假执行器注入的、可以重试的错误。
var ErrTransient = errors.New("fakeexec: injected transient failure")

// Fake 是内存里的假执行器，并发安全。零值不能用，用 New。
type Fake struct {
	mu sync.Mutex
	// calls 是每张单每一步被调用的次数，含失败和被打断的。
	calls map[string]map[Step]int
	// effects 是每张单“真的生效”的次数。Apply 是幂等的，所以同一张单最多是 1。
	effects map[string]int
	// failures 是某一步接下来还要失败几次；负数表示一直失败。
	failures map[Step]int
	// permanent 里的步骤失败时返回重试也不会成功的错误。
	permanent map[Step]bool
	stale     bool
	// hold 里的步骤被调用时卡住，直到 ctx 取消或者 Release。只卡第一次。
	hold    map[Step]chan struct{}
	release map[Step]chan struct{}
	entered map[Step]chan struct{}
	// journal 不为空时，每次调用往这个文件追加一行。给跨进程的强杀实验看“到底执行了几次”。
	journal string
	// delay 是每一步开始之后先睡多久，给强杀留出时间窗口。
	delay map[Step]time.Duration
}

// New 返回一个什么都不注入的假执行器。
func New() *Fake {
	return &Fake{
		calls:     make(map[string]map[Step]int),
		effects:   make(map[string]int),
		failures:  make(map[Step]int),
		permanent: make(map[Step]bool),
		hold:      make(map[Step]chan struct{}),
		release:   make(map[Step]chan struct{}),
		entered:   make(map[Step]chan struct{}),
		delay:     make(map[Step]time.Duration),
	}
}

// Fail 让 step 接下来的 n 次调用失败；n 为负表示一直失败。
func (f *Fake) Fail(step Step, n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures[step] = n
}

// FailPermanently 让 step 的调用返回重试也不会成功的错误。
func (f *Fake) FailPermanently(step Step) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures[step] = -1
	f.permanent[step] = true
}

// Stale 让 Precheck 返回 remediation.ErrStale。
func (f *Fake) Stale() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stale = true
}

// Hold 让 step 的下一次调用卡住，直到它的 ctx 取消或者调用 Release。返回的通道在那次调用进来时关闭。
func (f *Fake) Hold(step Step) (entered <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	gate := make(chan struct{})
	f.hold[step], f.release[step] = gate, gate
	ch := make(chan struct{})
	f.entered[step] = ch
	return ch
}

// Release 放开 Hold 卡住的那次调用。
func (f *Fake) Release(step Step) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if ch, ok := f.release[step]; ok {
		close(ch)
		delete(f.release, step)
		delete(f.hold, step)
	}
}

// Journal 让每次调用往 path 追加一行。
func (f *Fake) Journal(path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.journal = path
}

// Delay 让 step 每次调用先睡 d。
func (f *Fake) Delay(step Step, d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.delay[step] = d
}

// Calls 返回这张单的 step 被调用了几次。
func (f *Fake) Calls(id string, step Step) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[id][step]
}

// Effects 返回这张单的处置真的生效了几次。
func (f *Fake) Effects(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.effects[id]
}

// Precheck 实现 remediation.Executor。
func (f *Fake) Precheck(ctx context.Context, p remediation.Proposal) error {
	if err := f.enter(ctx, p.ID, StepPrecheck); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stale {
		return remediation.ErrStale
	}
	return nil
}

// Apply 实现 remediation.Executor。幂等：同一张单第二次调用不再生效。
func (f *Fake) Apply(ctx context.Context, p remediation.Proposal) error {
	if err := f.enter(ctx, p.ID, StepApply); err != nil {
		return err
	}
	f.mu.Lock()
	if f.effects[p.ID] == 0 {
		f.effects[p.ID] = 1
	}
	f.mu.Unlock()
	f.log(p.ID, "apply-done")
	return nil
}

// Verify 实现 remediation.Executor。
func (f *Fake) Verify(ctx context.Context, p remediation.Proposal) error {
	if err := f.enter(ctx, p.ID, StepVerify); err != nil {
		return err
	}
	f.log(p.ID, "verify-done")
	return nil
}

// enter 记一次调用，然后按注入的设置睡、卡住或者失败。
func (f *Fake) enter(ctx context.Context, id string, step Step) error {
	f.mu.Lock()
	if f.calls[id] == nil {
		f.calls[id] = make(map[Step]int)
	}
	f.calls[id][step]++
	delay := f.delay[step]
	// 只卡第一次：拿走就从表里删掉，重试的那次调用直接过。Release 用的是 Hold 时另存的那一份。
	hold := f.hold[step]
	delete(f.hold, step)
	if entered, ok := f.entered[step]; ok {
		close(entered)
		delete(f.entered, step)
	}
	var err error
	if n := f.failures[step]; n != 0 {
		if n > 0 {
			f.failures[step] = n - 1
		}
		err = fmt.Errorf("%s %s: %w", step, id, ErrTransient)
		if f.permanent[step] {
			err = remediation.Permanent(err)
		}
	}
	f.mu.Unlock()

	f.log(id, string(step)+"-start")
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

// log 往 journal 追加一行。写不进去不影响执行：它只是给人看的。
func (f *Fake) log(id, what string) {
	f.mu.Lock()
	path := f.journal
	f.mu.Unlock()
	if path == "" {
		return
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600) //nolint:gosec // 路径来自实验的命令行参数
	if err != nil {
		return
	}
	defer func() { _ = file.Close() }()
	_, _ = fmt.Fprintf(file, "%s pid=%d %s %s\n", time.Now().UTC().Format("15:04:05.000"), os.Getpid(), id, what)
}
