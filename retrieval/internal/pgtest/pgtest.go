// Package pgtest 为集成测试提供隔离的 Postgres 数据库，规矩和 pkg/testdb 一样。
//
// 测试连接由环境变量 OPPENHEIMER_TEST_POSTGRES_DSN 指定的 Postgres（本地用 make up-core 启动的那个）。
// 每次调用 New 都新建一个随机命名的库并应用迁移，测试结束后删除，因此测试之间互不影响、可以并行。
// 这里不用 pkg/testdb：retrieval 模块不依赖 pkg（会把 otel、grpc、kafka 都带进依赖图）。
package pgtest

import (
	"context"
	"crypto/rand"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/palemoky/oppenheimer/retrieval/migrations"
)

// DSNEnv 是指定测试用 Postgres 的环境变量。它以 `/` 结尾，后面接库名（Makefile 里是这样导出的）。
const DSNEnv = "OPPENHEIMER_TEST_POSTGRES_DSN"

// New 返回一个连到全新数据库的连接池，库里已应用迁移。
//
// 未设置 DSNEnv 时跳过测试；但在 CI 里（CI 环境变量非空）视为失败，避免集成测试因配置遗漏而被悄悄跳过。
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool, name := Empty(t)
	if err := migrations.Up(t.Context(), pool); err != nil {
		t.Fatalf("migrate %s: %v", name, err)
	}
	return pool
}

// Empty 返回一个连到全新空库的连接池和库名，不应用任何迁移。跳过与失败的规则与 New 相同。
func Empty(t testing.TB) (*pgxpool.Pool, string) {
	t.Helper()

	base := os.Getenv(DSNEnv)
	if base == "" {
		if os.Getenv("CI") != "" {
			t.Fatalf("%s is not set in CI", DSNEnv)
		}
		t.Skipf("%s is not set; run `make up-core` and `make test`", DSNEnv)
	}
	if !strings.HasSuffix(base, "/") {
		t.Fatalf("%s must end with '/': %q", DSNEnv, base)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	admin, err := pgx.Connect(ctx, base+"postgres")
	if err != nil {
		t.Fatalf("connect to test postgres: %v", err)
	}
	// 不加引号的标识符会被折成小写，rand.Text 是大写的，先转成小写省得到处加引号。
	name := "test_" + strings.ToLower(rand.Text())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		_ = admin.Close(context.Background())
		t.Fatalf("create database: %v", err)
	}
	// t.Context() 在测试函数返回时就取消，而清理要在那之后执行，所以清理用独立的 context。
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		// WITH (FORCE)：测试里没关掉的连接不挡住删库。
		if _, err := admin.Exec(cleanupCtx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("drop database %s: %v", name, err)
		}
		_ = admin.Close(cleanupCtx)
	})

	pool, err := pgxpool.New(ctx, base+name)
	if err != nil {
		t.Fatalf("connect to %s: %v", name, err)
	}
	// 后注册的先执行：先关连接池，再删库。
	t.Cleanup(pool.Close)
	return pool, name
}
