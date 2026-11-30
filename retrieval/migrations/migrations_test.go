package migrations_test

import (
	"testing"

	"github.com/palemoky/oppenheimer/retrieval/internal/pgtest"
	"github.com/palemoky/oppenheimer/retrieval/migrations"
)

// 已经是最新时再跑一遍什么也不做：每个命令启动时都会跑迁移。
func TestUpIsIdempotent(t *testing.T) {
	pool := pgtest.New(t)
	if err := migrations.Up(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	var dim int
	err := pool.QueryRow(t.Context(),
		`SELECT atttypmod FROM pg_attribute WHERE attrelid = 'chunks'::regclass AND attname = 'embedding'`).Scan(&dim)
	if err != nil {
		t.Fatal(err)
	}
	if dim != 1024 {
		t.Errorf("embedding dimensions = %d", dim)
	}
}
