package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"syscall"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/testmesh"
)

// 访问库的时限必须比调用方的边车到 payment 的每一条路由的超时短：库挂住时要在边车截断之前自己答出降级错误，
// 被截断的请求算 payment 的 5xx，连续 5 次就被摘除（ADR-0047）。
func TestDBTimeoutIsShorterThanRoutes(t *testing.T) {
	for route, got := range testmesh.RouteTimeouts(t, "deploy/cluster/mesh/payment.yaml") {
		if dbTimeout >= got {
			t.Errorf("route %s: timeout %s is not longer than the database time limit %s; the sidecar would cut the request first", route, got, dbTimeout)
		}
	}
}

// 库用不了（熔断器没有放行、等到了 dbTimeout）答降级错误 PAYMENT_UNAVAILABLE，不是“依赖超时”的 UNAVAILABLE：
// mysqlx.ErrUnavailable 里包着的超时是 dbTimeout 自己的，UNAVAILABLE 会被调用方的边车算成 payment 的失败。
func TestInternalMapsDatabaseUnavailableToDegraded(t *testing.T) {
	s := &Service{logger: slog.New(slog.DiscardHandler)}
	for name, err := range map[string]error{
		"time limit":   fmt.Errorf("%w: get payment: %w", mysqlx.ErrUnavailable, context.DeadlineExceeded),
		"breaker open": fmt.Errorf("%w: %w", mysqlx.ErrUnavailable, breaker.ErrOpen),
		"refused":      fmt.Errorf("insert payment: %w", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}),
	} {
		got := s.internal(t.Context(), "create payment", err)
		if status.Code(got) != codes.FailedPrecondition || errx.Reason(got) != errx.ReasonPaymentUnavailable {
			t.Errorf("%s: internal(%v) = %v, want PAYMENT_UNAVAILABLE", name, err, got)
		}
	}
	// 库答复的错误仍然是 INTERNAL。
	if got := s.internal(t.Context(), "create payment", errors.New("scan: bad value")); status.Code(got) != codes.Internal {
		t.Errorf("plain error: %v, want INTERNAL", got)
	}
}
