package mysqlx_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
)

// 库挂住时在自己的时限内返回 ErrUnavailable，连续失败后熔断器打开、不再碰库；冷却期过后放一个探测，成功就合上。
// 调用方自己取消的不算库的失败。库答复的错误原样返回、算成功。连接被拒绝立刻失败，也计入熔断器。
func TestGuard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const d = 2 * time.Second
		g := mysqlx.NewGuard("test-db", nil)
		ctx := t.Context()
		hang := func(ctx context.Context) error { <-ctx.Done(); return fmt.Errorf("select: %w", ctx.Err()) }
		ok := func(context.Context) error { return nil }

		start := time.Now()
		for range 5 {
			if err := g.Do(ctx, d, hang); !errors.Is(err, mysqlx.ErrUnavailable) {
				t.Fatalf("hanging database: err = %v, want ErrUnavailable", err)
			}
		}
		if got := time.Since(start); got != 5*d {
			t.Fatalf("five hanging calls took %v, want %v", got, 5*d)
		}

		called := false
		start = time.Now()
		err := g.Do(ctx, d, func(context.Context) error { called = true; return nil })
		if !errors.Is(err, mysqlx.ErrUnavailable) || called || time.Since(start) != 0 {
			t.Fatalf("open breaker: err = %v, called = %v, took %v", err, called, time.Since(start))
		}

		time.Sleep(mysqlx.GuardCooldown)
		if err := g.Do(ctx, d, ok); err != nil {
			t.Fatalf("probe after the cooldown: %v", err)
		}
		if err := g.Do(ctx, d, ok); err != nil {
			t.Fatalf("after the breaker closed: %v", err)
		}

		for range 10 {
			cctx, cancel := context.WithCancel(ctx)
			cancel()
			if err := g.Do(cctx, d, hang); errors.Is(err, mysqlx.ErrUnavailable) || !errors.Is(err, context.Canceled) {
				t.Fatalf("caller canceled: err = %v, want context.Canceled without ErrUnavailable", err)
			}
		}
		dup := &mysql.MySQLError{Number: 1062}
		for range 10 {
			if err := g.Do(ctx, d, func(context.Context) error { return dup }); !errors.Is(err, dup) || errors.Is(err, mysqlx.ErrUnavailable) {
				t.Fatalf("server answer: err = %v, want the MySQL error as is", err)
			}
		}
		if err := g.Do(ctx, d, ok); err != nil {
			t.Fatalf("breaker should still be closed: %v", err)
		}

		refused := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		for range 5 {
			if err := g.Do(ctx, d, func(context.Context) error { return refused }); !errors.Is(err, mysqlx.ErrUnavailable) {
				t.Fatalf("connection refused: err = %v, want ErrUnavailable", err)
			}
		}
		called = false
		if err := g.Do(ctx, d, func(context.Context) error { called = true; return nil }); !errors.Is(err, mysqlx.ErrUnavailable) || called {
			t.Fatalf("breaker should be open after five refusals: err = %v, called = %v", err, called)
		}
	})
}
