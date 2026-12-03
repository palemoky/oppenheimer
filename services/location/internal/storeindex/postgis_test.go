package storeindex

import (
	"context"
	crand "crypto/rand"
	"database/sql"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

func init() {
	for _, opts := range [][]PostGISOption{
		nil,
		{WithRangeFirst()},
		{WithPostGISOneShot()},
		{WithSpheroid()},
		{WithPostGISOneShot(), WithSpheroid()},
	} {
		name := NewPostGIS(nil, opts...).Name()
		factories = append(factories, factory{
			name: name,
			build: func(t testing.TB, _ *sql.DB, stores []store.Store) Index {
				idx := NewPostGIS(newTestPostgres(t), opts...)
				if err := idx.Load(t.Context(), stores); err != nil {
					t.Fatal(err)
				}
				return idx
			},
		})
	}
}

// postgresDSNEnv 指定测试用的 Postgres（仓库根的 Makefile 导出）。它以 / 结尾，后面接库名。
const postgresDSNEnv = "OPPENHEIMER_TEST_POSTGRES_DSN"

// newTestPostgres 新建一个随机名字的库、建好 postgis 扩展，返回连到它的连接池；测试结束时删库。
//
// 规矩照 pkg/testdb：没设环境变量时跳过，但在 CI 里（CI 非空）算失败，免得集成测试因为配置遗漏被悄悄跳过。
// 帮手放在这里而不是 pkg/：现在只有这一处用 Postgres 加 PostGIS，要建扩展也是这里特有的。
func newTestPostgres(t testing.TB) *pgxpool.Pool {
	t.Helper()
	base := os.Getenv(postgresDSNEnv)
	if base == "" {
		if os.Getenv("CI") != "" {
			t.Fatalf("%s is not set in CI", postgresDSNEnv)
		}
		t.Skipf("%s is not set; run `make up-core` and `make test`", postgresDSNEnv)
	}
	ctx := t.Context()
	admin, err := pgxpool.New(ctx, base+"postgres")
	if err != nil {
		t.Fatalf("connect to test postgres: %v", err)
	}
	// Postgres 不加引号的标识符一律折成小写，库名直接用小写，省得到处加引号。
	name := "test_" + strings.ToLower(crand.Text())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		admin.Close()
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		// t.Context() 此时已经取消，清理用独立的 context。WITH (FORCE) 断开还没关掉的连接。
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("drop database %s: %v", name, err)
		}
		admin.Close()
	})

	pool, err := pgxpool.New(ctx, base+name)
	if err != nil {
		t.Fatalf("connect to %s: %v", name, err)
	}
	// 后注册的先执行：先关连接池，再删库。
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, "CREATE EXTENSION postgis"); err != nil {
		t.Fatalf("create extension postgis: %v", err)
	}
	return pool
}

// postgisExplain 对 Nearby 用的同一条语句跑 EXPLAIN，返回执行计划的全文。
func postgisExplain(t testing.TB, p *PostGIS, how string, center geo.Point, radiusM float64, limit int) string {
	t.Helper()
	rows, err := p.pool.Query(t.Context(), "EXPLAIN "+how+" "+p.postgisQuery(), p.postgisArgs(center, radiusM, limit)...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var sb strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		sb.WriteString(line + "\n")
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return sb.String()
}

// TestPostGISUsesIndex 确认每一步都走了 GiST：Postgres 没有 FORCE INDEX，优化器觉得全表扫描便宜就会换掉，
// 对拍测试看不出来（结果一样对）。
func TestPostGISUsesIndex(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4)) //nolint:gosec // 测试数据要可重复
	center := geo.Point{Lat: 31.23, Lng: 121.47}
	// 表要够大，统计信息才让优化器觉得值得走索引。
	stores := cluster(r, 1, center, 20_000, 30_000)
	for _, opts := range [][]PostGISOption{nil, {WithRangeFirst()}, {WithPostGISOneShot()}} {
		idx := NewPostGIS(nil, opts...)
		t.Run(idx.Name(), func(t *testing.T) {
			idx = NewPostGIS(newTestPostgres(t), opts...)
			if err := idx.Load(t.Context(), stores); err != nil {
				t.Fatal(err)
			}
			plan := postgisExplain(t, idx, "(COSTS OFF)", center, 1000, 20)
			// 一次查满的只有一步，另外两种有 KNN 和圈范围两步。
			want := 2
			if idx.mode == postgisOneShot {
				want = 1
			}
			if got := strings.Count(plan, "idx_stores_pos"); got != want || strings.Contains(plan, "Seq Scan") {
				t.Errorf("%d scans on idx_stores_pos, want %d:\n%s", got, want, plan)
			}
			// 只有不先圈范围的那种一定按索引的顺序取（不然要排全表）。先圈范围的，优化器估计圆里行数少时会选
			// “位图扫描取出圆里的全部、再排序”，不用 KNN 的顺序（实测 1 公里里约 20 行时就是这样），两种都对，不查它。
			if idx.mode == postgisKNNOnly && !strings.Contains(plan, "Order By: (pos <-> ") {
				t.Errorf("the KNN step is not ordered by the index:\n%s", plan)
			}
		})
	}
}
