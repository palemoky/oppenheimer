package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/worker"
)

// 本文件是领券受理端对闸门内存的检查，做法和 order 的同名文件一样（ADR-0034），理由也一样：
// 闸门的 Redis 不能淘汰键，写满之后所有写入都失败，包括落库的认领和结清。
//
// 券和下单用的是同一个 Redis 实例。每个领到券的人在里面留一个幂等键和一项已领数（2026-12-21 量到共约 204 字节，
// 幂等键要到批次的领取结束才过期），一个几百万张的批次自己就能把它写满。所以券的水位定得比 order 的（85%）低：
// 内存紧的时候先停的是领券，剩下的留给下单和“把已经放行的领券落完库”。

const (
	// DefaultGateMemoryWatermarkPercent 是 gated 的批次停止受理的水位：闸门已用内存占上限的百分比。
	// 和告警 RedisGateMemoryHigh 是同一条线，比 order 停止受理的 85% 低一成半。
	DefaultGateMemoryWatermarkPercent = 70
	// DefaultGateMemoryInterval 是采样间隔。
	DefaultGateMemoryInterval = time.Second
	// gateMemoryMaxAge 是一次采样的有效期。采不到新的数超过这么久就当作不知道、照常受理：
	// 闸门不可用由它的熔断器管，这里不能因为一个旧数永远关着。
	gateMemoryMaxAge = 10 * time.Second
	// gateMemoryProbeTimeout 是一次采样的时限。
	gateMemoryProbeTimeout = 500 * time.Millisecond
)

// errGateFull 是闸门内存到水位时受理的错误。什么都没有发生，稍后用同一个幂等键重试。
var errGateFull = errx.Degraded(errx.ReasonCouponUnavailable,
	"coupon gate has no room for new claims, retry later with the same idempotency key")

// gateMemorySample 是一次采样的结果。
type gateMemorySample struct {
	used, limit int64
	// at 是采到它的时刻（Service 的时钟）。
	at time.Time
}

// full 报告这次采样是否到了水位。没有设上限（limit 为 0）时永远不到。
func (m *gateMemorySample) full(percent int) bool {
	return m.limit > 0 && m.used >= m.limit/100*int64(percent)
}

// gateMemoryFull 报告现在是否应当因为闸门内存而拒绝受理。没有采样、采样过期、没开这项检查时都是 false。
func (s *Service) gateMemoryFull() bool {
	if s.gateCfg.MemoryWatermarkPercent <= 0 {
		return false
	}
	m := s.gateMem.Load()
	if m == nil || s.now().Sub(m.at) > gateMemoryMaxAge {
		return false
	}
	return m.full(s.gateCfg.MemoryWatermarkPercent)
}

// GateMemoryWatcher 周期性地读闸门的内存，存到 Service 上给受理用。实现 app.Component。
// 每个实例都要跑（各自的受理各自判断），不抢 leader。
type GateMemoryWatcher struct {
	svc    *Service
	logger *slog.Logger
	loop   *worker.Loop

	// 下面两个字段只在 RunOnce 里读写，RunOnce 由 loop 串行调用。只用来在状态变化时记一条日志。
	full, failing bool
}

// NewGateMemoryWatcher 返回采样的循环。interval 不大于 0 时用 DefaultGateMemoryInterval。svc 要带着 WithGate。
func NewGateMemoryWatcher(svc *Service, interval time.Duration) (*GateMemoryWatcher, error) {
	if svc.gate == nil {
		return nil, errors.New("new gate memory watcher: service has no gate")
	}
	w := &GateMemoryWatcher{svc: svc, logger: svc.logger.With("component", "gate-memory")}
	loop, err := worker.New(worker.Config{
		Name:       "gate-memory",
		Interval:   cmp.Or(max(interval, 0), DefaultGateMemoryInterval),
		Logger:     w.logger,
		RunOnStart: true,
	}, func(ctx context.Context) error {
		w.RunOnce(ctx)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("new gate memory watcher: %w", err)
	}
	w.loop = loop
	return w, nil
}

// Name 实现 app.Component。
func (w *GateMemoryWatcher) Name() string { return w.loop.Name() }

// Start 实现 app.Component。
func (w *GateMemoryWatcher) Start(ctx context.Context) error { return w.loop.Start(ctx) }

// Stop 实现 app.Component。
func (w *GateMemoryWatcher) Stop(ctx context.Context) error { return w.loop.Stop(ctx) }

// RunOnce 采样一次。失败时保留上一次的结果，由 gateMemoryMaxAge 让它过期。
// 不经过闸门的熔断器：一秒一次的只读调用说明不了闸门对受理是否可用。
func (w *GateMemoryWatcher) RunOnce(ctx context.Context) {
	s := w.svc
	pctx, cancel := context.WithTimeout(ctx, gateMemoryProbeTimeout)
	used, limit, err := s.gateMemProbe(pctx)
	cancel()
	if err != nil {
		if ctx.Err() == nil && !w.failing {
			w.failing = true
			w.logger.WarnContext(ctx, "read coupon gate memory failed, keeping the last sample until it expires", "error", err)
		}
		return
	}
	w.failing = false
	m := &gateMemorySample{used: used, limit: limit, at: s.now()}
	s.gateMem.Store(m)
	percent := s.gateCfg.MemoryWatermarkPercent
	if percent <= 0 {
		return
	}
	full := m.full(percent)
	switch {
	case full && !w.full:
		w.logger.WarnContext(ctx, "coupon gate memory reached the watermark, rejecting new gated claims",
			"used_bytes", used, "limit_bytes", limit, "watermark_percent", percent)
	case !full && w.full:
		w.logger.InfoContext(ctx, "coupon gate memory is below the watermark again, accepting gated claims",
			"used_bytes", used, "limit_bytes", limit, "watermark_percent", percent)
	}
	w.full = full
}
