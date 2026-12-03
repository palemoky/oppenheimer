package mysqlx_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"

	"github.com/go-sql-driver/mysql"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
)

func TestUnavailable(t *testing.T) {
	wrap := func(err error) error { return fmt.Errorf("reserve order 7: begin: %w", err) }
	dial := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"connection refused", wrap(dial), true},
		{"connection reset", wrap(&net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}), true},
		{"bad conn", wrap(driver.ErrBadConn), true},
		{"invalid connection", wrap(mysql.ErrInvalidConn), true},
		{"conn done", wrap(sql.ErrConnDone), true},
		{"eof", wrap(io.EOF), true},
		{"unexpected eof", wrap(io.ErrUnexpectedEOF), true},
		{"too many connections", wrap(&mysql.MySQLError{Number: 1040}), true},
		{"server shutdown", wrap(&mysql.MySQLError{Number: 1053}), true},
		{"global user connection limit", wrap(&mysql.MySQLError{Number: 1203}), true},
		{"account connection limit", wrap(&mysql.MySQLError{Number: 1226}), true},
		{"read-only during a switchover", wrap(&mysql.MySQLError{Number: 1290, Message: "The MySQL server is running with the --super-read-only option so it cannot execute this statement"}), true},
		{"plain read_only", wrap(&mysql.MySQLError{Number: 1290, Message: "The MySQL server is running with the --read-only option so it cannot execute this statement"}), true},
		{"1290 for another option", wrap(&mysql.MySQLError{Number: 1290, Message: "The MySQL server is running with the --secure-file-priv option so it cannot execute this statement"}), false},

		{"duplicate key", wrap(&mysql.MySQLError{Number: 1062}), false},
		{"deadlock", wrap(&mysql.MySQLError{Number: 1213}), false},
		{"table missing", wrap(&mysql.MySQLError{Number: 1146}), false},
		{"check constraint", wrap(&mysql.MySQLError{Number: 3819}), false},
		{"plain error", wrap(errors.New("scan: converting NULL to int64")), false},
		{"no rows", wrap(sql.ErrNoRows), false},

		// 请求自己的取消和超时说明不了库的状态。context.DeadlineExceeded 实现了 net.Error，要先排除。
		{"caller canceled", wrap(context.Canceled), false},
		{"caller deadline", wrap(context.DeadlineExceeded), false},
		{"deadline together with a connection error", fmt.Errorf("%w: %w", context.DeadlineExceeded, dial), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := mysqlx.Unavailable(c.err); got != c.want {
				t.Fatalf("Unavailable(%v) = %v, want %v", c.err, got, c.want)
			}
		})
	}
}
