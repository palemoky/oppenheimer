// Package migrations 是检索库的 goose 迁移，以及应用它们的函数。
package migrations

import (
	"context"
	"embed"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

// FS 包含这个目录下的全部迁移。
//
//go:embed *.sql
var FS embed.FS

// Up 把迁移应用到最新版本。
//
// 几个进程同时启动时用 Postgres 的会话级 advisory lock 排队（goose 自带的 PostgresSessionLocker），
// 连接断开时服务端自动释放，不会留下要人工清理的锁。Postgres 的 DDL 是事务性的，
// goose 把每个版本放在一个事务里，中途失败不会留下半套表。
func Up(ctx context.Context, pool *pgxpool.Pool) error {
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return fmt.Errorf("migrations: new locker: %w", err)
	}
	// 关掉它不会关 pool（stdlib.OpenDBFromPool 的约定）。
	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }()

	provider, err := goose.NewProvider(goose.DialectPostgres, db, FS,
		goose.WithSlog(slog.New(slog.DiscardHandler)),
		goose.WithSessionLocker(locker),
	)
	if err != nil {
		return fmt.Errorf("migrations: new provider: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("migrations: up: %w", err)
	}
	return nil
}
