package capture

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// 监督者的退避：第一次失败后等 supervisorMinBackoff，每次翻倍，不超过 supervisorMaxBackoff。
// 一次运行撑过 supervisorHealthyAfter 就算“起来过”，下一次失败从头退避。
const (
	supervisorMinBackoff   = time.Second
	supervisorMaxBackoff   = 30 * time.Second
	supervisorHealthyAfter = time.Minute
)

// run 是一条流水线的一次运行，*Pipeline 实现它。一次运行只能 Start 一次。
type run interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

// Supervisor 让一条流水线失败之后在进程内重启，不让它的失败变成整个进程的退出（ADR-0055）。
//
// 没有它的时候，流水线的 Start 一返回错误，app.Run 就停掉所有组件、进程退出，靠 Pod 重启恢复。
// 进程里有几条流水线（每个订单库一条），它们的源库互不相干：一条的源库不在了、位点续不上了，
// 另一条本来是好的，却跟着一起停。2026-12-02 的节点断电实验里就是这样：库 1 的源重建之后位点续不上，
// 进程反复退出，库 0 的商家索引也跟着不更新。
//
// 做法：每次运行用 newRun 新建一条流水线（Pipeline 是一次性的：Start 返回时连接和 done 都关了），
// 失败就记一条 ERROR、记一次 cdc.pipeline.failures，退避之后再来。它自己从不返回错误，只在 Stop 之后返回 nil。
//
// 不自动修任何东西：位点在源上已被清掉这种要人决定的情形（checkResumable），每一轮都失败、每一轮都报，
// 直到有人重置位点或者换了源。退避封顶 30 秒，所以那时每 30 秒一条 ERROR 和一次对源库的查询。
//
// 流水线不在跑的时候它的 cdc.lag_ms 没有值（Start 返回时注销），CDCPipelineMissing 靠这个发现。
type Supervisor struct {
	name   string
	newRun func() (run, error)
	log    *slog.Logger
	fail   metric.AddOption

	mu      sync.Mutex
	current run
	stopped bool
	stop    chan struct{}
	done    chan struct{}
}

// NewSupervisor 创建 cfg 这条流水线的监督者。配置在这里先校验一次（capture.New），不合法的配置在启动时就报错，
// 不留到运行时一轮一轮地失败。
func NewSupervisor(cfg Config) (*Supervisor, error) {
	if _, err := New(cfg); err != nil {
		return nil, err
	}
	return newSupervisor(cfg.Name, cfg.Logger, func() (run, error) { return New(cfg) }), nil
}

func newSupervisor(name string, logger *slog.Logger, newRun func() (run, error)) *Supervisor {
	return &Supervisor{
		name:   name,
		newRun: newRun,
		log:    logger.With("pipeline", name),
		fail:   metric.WithAttributes(attribute.String("pipeline", name)),
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
}

// Name 实现 app.Component。和 Pipeline 的名字一样，日志和错误信息里看不出差别。
func (s *Supervisor) Name() string { return "cdc-" + s.name }

// Start 实现 app.Component：一轮一轮地运行流水线，直到 Stop。ctx 只在必须立刻放弃时取消。
func (s *Supervisor) Start(ctx context.Context) error {
	defer close(s.done)
	backoff := supervisorMinBackoff
	for {
		r, err := s.begin()
		if errors.Is(err, errSupervisorStopped) {
			return nil
		}
		started := time.Now()
		if err == nil {
			err = r.Start(ctx)
		}
		if s.stopping() || ctx.Err() != nil {
			// 停止过程中的错误（最后一次位点没写成之类）只记下来：进程正在退出，重启没有意义，
			// 位点没推进的那一段下次启动会重读。
			if err != nil {
				s.log.WarnContext(ctx, "pipeline stopped with error", "error", err)
			}
			return nil
		}
		if err == nil {
			// 没有人叫它停，它自己正常返回了：不该发生，当成失败处理，免得悄悄不同步。
			err = errors.New("pipeline returned without being stopped")
		}
		if time.Since(started) >= supervisorHealthyAfter {
			backoff = supervisorMinBackoff
		}
		pipelineFailures.Add(ctx, 1, s.fail)
		s.log.ErrorContext(ctx, "pipeline failed, restarting after backoff", "backoff", backoff.String(), "error", err)

		t := time.NewTimer(backoff)
		select {
		case <-t.C:
		case <-s.stop:
			t.Stop()
			return nil
		case <-ctx.Done():
			t.Stop()
			return nil
		}
		backoff = min(backoff*2, supervisorMaxBackoff)
	}
}

var errSupervisorStopped = errors.New("supervisor stopped")

// begin 新建一次运行并登记成当前的。已经在停止时不再新建。
func (s *Supervisor) begin() (run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current = nil
	if s.stopped {
		return nil, errSupervisorStopped
	}
	r, err := s.newRun()
	if err != nil {
		return nil, fmt.Errorf("create pipeline: %w", err)
	}
	s.current = r
	return r, nil
}

func (s *Supervisor) stopping() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopped
}

// Stop 实现 app.Component：不再重启，让当前这一次运行做完最后一次位点推进后返回，等到 ctx 到期为止。
func (s *Supervisor) Stop(ctx context.Context) error {
	s.mu.Lock()
	first := !s.stopped
	s.stopped = true
	cur := s.current
	s.mu.Unlock()
	if first {
		close(s.stop)
	}
	var err error
	if cur != nil {
		err = cur.Stop(ctx)
	}
	select {
	case <-s.done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("stop %s: %w", s.Name(), ctx.Err())
	}
}
