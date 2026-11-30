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
