package service

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-sql-driver/mysql"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/palemoky/oppenheimer/pkg/errx"
)

// 库连不上是降级错误（FAILED_PRECONDITION 加 INVENTORY_UNAVAILABLE），库答复的别的错误仍然是 INTERNAL，
// 请求自己取消、超时按调用方的原因作答。错误都包了一层，和 store、retry 往上返回时一样。
func TestToStatusDatabaseUnavailable(t *testing.T) {
	s := &Service{logger: slog.New(slog.DiscardHandler)}
	wrap := func(err error) error { return fmt.Errorf("reserve order 7: begin: %w", err) }
	dial := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}

	cases := []struct {
		name   string
		err    error
		code   codes.Code
		reason string
	}{
		{"connection refused", wrap(dial), codes.FailedPrecondition, errx.ReasonInventoryUnavailable},
		{"connection reset", wrap(&net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}), codes.FailedPrecondition, errx.ReasonInventoryUnavailable},
		{"bad conn", wrap(driver.ErrBadConn), codes.FailedPrecondition, errx.ReasonInventoryUnavailable},
		{"invalid connection", wrap(mysql.ErrInvalidConn), codes.FailedPrecondition, errx.ReasonInventoryUnavailable},
		{"conn done", wrap(sql.ErrConnDone), codes.FailedPrecondition, errx.ReasonInventoryUnavailable},
		{"unexpected eof", wrap(io.ErrUnexpectedEOF), codes.FailedPrecondition, errx.ReasonInventoryUnavailable},
		{"too many connections", wrap(&mysql.MySQLError{Number: 1040}), codes.FailedPrecondition, errx.ReasonInventoryUnavailable},
		{"server shutdown", wrap(&mysql.MySQLError{Number: 1053}), codes.FailedPrecondition, errx.ReasonInventoryUnavailable},
		{"account connection limit", wrap(&mysql.MySQLError{Number: 1226}), codes.FailedPrecondition, errx.ReasonInventoryUnavailable},

		{"duplicate key", wrap(&mysql.MySQLError{Number: 1062}), codes.Internal, ""},
		{"table missing", wrap(&mysql.MySQLError{Number: 1146}), codes.Internal, ""},
		{"check constraint", wrap(&mysql.MySQLError{Number: 3819}), codes.Internal, ""},
		{"plain error", wrap(errors.New("scan: converting NULL to int64")), codes.Internal, ""},

		{"caller canceled", wrap(context.Canceled), codes.Canceled, ""},
		{"caller deadline", wrap(context.DeadlineExceeded), codes.DeadlineExceeded, ""},
		// 时限到了的同时连接也断了：按调用方的原因作答。
		{"deadline wins over the connection error", fmt.Errorf("%w: %w", context.DeadlineExceeded, dial), codes.DeadlineExceeded, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := s.toStatus(t.Context(), "reserve", c.err)
			if status.Code(got) != c.code || errx.Reason(got) != c.reason {
				t.Fatalf("toStatus(%v) = %v (code %s, reason %q), want code %s, reason %q",
					c.err, got, status.Code(got), errx.Reason(got), c.code, c.reason)
			}
			if c.reason != "" && !errx.IsDegraded(got) {
				t.Fatalf("toStatus(%v) = %v, want a degraded error", c.err, got)
			}
		})
	}
}

// dbCall：库挂住时在自己的时限内返回 errDBUnavailable（toStatus 答降级错误），连续失败后熔断器打开、不再碰库；
// 冷却期过后放一个探测，成功就合上。调用方自己取消的不算库的失败。库答复的错误原样返回、算成功。
func TestDBCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &Service{logger: slog.New(slog.DiscardHandler)}
		s.dbBreaker = s.newDBBreaker()
		ctx := t.Context()
		hang := func(ctx context.Context) error { <-ctx.Done(); return fmt.Errorf("select stock: %w", ctx.Err()) }

		// 库挂住：等满 dbCall 的时限，答降级错误。
		start := time.Now()
		for range 5 {
			err := s.dbCall(ctx, dbTimeout, hang)
			if !errors.Is(err, errDBUnavailable) {
				t.Fatalf("hanging database: err = %v, want errDBUnavailable", err)
			}
			if got := s.toStatus(ctx, "get stock", err); errx.Reason(got) != errx.ReasonInventoryUnavailable {
				t.Fatalf("toStatus(%v) = %v, want INVENTORY_UNAVAILABLE", err, got)
			}
		}
		if got := time.Since(start); got != 5*dbTimeout {
			t.Fatalf("five hanging calls took %v, want %v", got, 5*dbTimeout)
		}

		// 熔断器打开了：不调 fn，立刻返回。
		called := false
		start = time.Now()
		err := s.dbCall(ctx, dbTimeout, func(context.Context) error { called = true; return nil })
		if !errors.Is(err, errDBUnavailable) || called || time.Since(start) != 0 {
			t.Fatalf("open breaker: err = %v, called = %v, took %v", err, called, time.Since(start))
		}

		// 冷却期过后放一个探测，成功就合上。
		time.Sleep(dbBreakerCooldown)
		if err := s.dbCall(ctx, dbTimeout, func(context.Context) error { return nil }); err != nil {
			t.Fatalf("probe after the cooldown: %v", err)
		}
		if err := s.dbCall(ctx, dbTimeout, func(context.Context) error { return nil }); err != nil {
			t.Fatalf("after the breaker closed: %v", err)
		}

		// 调用方自己取消：原样返回，不算库的失败（连续十次也不打开）。
		for range 10 {
			cctx, cancel := context.WithCancel(ctx)
			cancel()
			if err := s.dbCall(cctx, dbTimeout, hang); errors.Is(err, errDBUnavailable) || !errors.Is(err, context.Canceled) {
				t.Fatalf("caller canceled: err = %v, want context.Canceled without errDBUnavailable", err)
			}
		}
		// 库答复的错误（唯一键冲突）：原样返回，算成功。
		dup := &mysql.MySQLError{Number: 1062}
		for range 10 {
			if err := s.dbCall(ctx, dbTimeout, func(context.Context) error { return dup }); !errors.Is(err, dup) || errors.Is(err, errDBUnavailable) {
				t.Fatalf("server answer: err = %v, want the MySQL error as is", err)
			}
		}
		if err := s.dbCall(ctx, dbTimeout, func(context.Context) error { return nil }); err != nil {
			t.Fatalf("breaker should still be closed: %v", err)
		}

		// 连接被拒绝：立刻失败，也计入熔断器。
		refused := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		for range 5 {
			if err := s.dbCall(ctx, dbTimeout, func(context.Context) error { return refused }); !errors.Is(err, errDBUnavailable) {
				t.Fatalf("connection refused: err = %v, want errDBUnavailable", err)
			}
		}
		called = false
		if err := s.dbCall(ctx, dbTimeout, func(context.Context) error { called = true; return nil }); !errors.Is(err, errDBUnavailable) || called {
			t.Fatalf("breaker should be open after five refusals: err = %v, called = %v", err, called)
		}
	})
}
