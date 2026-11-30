// Command retrieval 是检索公共层的命令行：入库、检索、评测、生成告警名的查询（设计文档 6b 检索 5.3、7.3 节）。
//
// 在仓库根目录执行：文档的来源记的是相对仓库根的路径，评测也按它去找文件。
//
//	retrieval ingest --kind runbook [--dir docs/runbooks] [--no-embed]
//	retrieval search [--method keyword|bm25|vector|hybrid|hybrid-bm25] [--limit 5] 查询……
//	retrieval eval [--set retrieval/eval/testdata/queries] [--out result.json] [--baseline old.json]
//	retrieval gen-alert-queries [--rules deploy/cluster/monitoring/rules] [--out ...]
//
// 环境变量：RETRIEVAL_POSTGRES_DSN（默认本机 make up-core 起的那个库）、OLLAMA_URL（默认 http://localhost:11434）。
// RETRIEVAL_EMBEDDER=siliconflow 时改用硅基流动上的 bge-m3（密钥在 SILICONFLOW_API_KEY），见 openEmbedder。
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/embed/ollama"
	"github.com/palemoky/oppenheimer/retrieval/embed/openaicompat"
	"github.com/palemoky/oppenheimer/retrieval/migrations"
	"github.com/palemoky/oppenheimer/retrieval/pgstore"
)

const (
	// 本机 make up-core 起的 Postgres 的开发用口令，和 Makefile、docker-compose 里的一样，不是机密。
	defaultDSN    = "postgres://postgres:oppenheimer@127.0.0.1:5433/retrieval_db" //nolint:gosec // 见上
	defaultOllama = "http://localhost:11434"
	// embedModel 是设计 6.2 节定的模型。
	embedModel = "bge-m3"
	// connectTimeout 是连库和跑迁移的时限。
	connectTimeout = 30 * time.Second
)

// 每个子命令整体的时限：全部语料入库估计一分钟以内（设计 6.2 节），评测几百条查询乘五种做法也是分钟级的。
// 卡住了就报错退出，不无限等。
const commandTimeout = 15 * time.Minute

func usage() {
	fmt.Fprintln(os.Stderr, `usage: retrieval <command> [flags]

commands:
  ingest             把一个目录的 Markdown 入库
  search             检索一条查询
  eval               跑查询集，打印对比表
  gen-alert-queries  从告警规则生成 A 类查询`)
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)

	var err error
	args := os.Args[2:]
	switch os.Args[1] {
	case "ingest":
		err = runIngest(ctx, args)
	case "search":
		err = runSearch(ctx, args)
	case "eval":
		err = runEval(ctx, args)
	case "gen-alert-queries":
		err = runGenAlertQueries(args)
	case "-h", "--help", "help":
		usage()
	default:
		usage()
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	cancel()
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "retrieval:", err)
		os.Exit(1)
	}
}

// openPool 连上检索库并把迁移跑到最新。
func openPool(ctx context.Context) (*pgxpool.Pool, error) {
	dsn := os.Getenv("RETRIEVAL_POSTGRES_DSN")
	if dsn == "" {
		dsn = defaultDSN
	}
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect: %w (is `make up-core` running?)", err)
	}
	if err := migrations.Up(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

func openEmbedder(ctx context.Context) (retrieval.Embedder, error) {
	switch which := os.Getenv("RETRIEVAL_EMBEDDER"); which {
	case "", "ollama":
	case "siliconflow":
		// 在线的 bge-m3。它和本机的算两个模型（Model() 不同），向量不混用：用它时入库和查询都用它，
		// 而且要指到另一个库（RETRIEVAL_POSTGRES_DSN），不然会把本机模型的向量全部换掉。
		base := os.Getenv("SILICONFLOW_BASE_URL")
		if base == "" {
			base = "https://api.siliconflow.cn/v1"
		}
		emb, err := openaicompat.New(base, os.Getenv("SILICONFLOW_API_KEY"), "siliconflow", "BAAI/bge-m3", pgstore.EmbeddingDim)
		if err != nil {
			return nil, fmt.Errorf("%w (is SILICONFLOW_API_KEY set?)", err)
		}
		return emb, nil
	default:
		return nil, fmt.Errorf("RETRIEVAL_EMBEDDER=%q: want ollama or siliconflow", which)
	}
	base := os.Getenv("OLLAMA_URL")
	if base == "" {
		base = defaultOllama
	}
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	emb, err := ollama.New(ctx, base, embedModel)
	if err != nil {
		return nil, fmt.Errorf("%w (is Ollama running at %s with %s pulled?)", err, base, embedModel)
	}
	return emb, nil
}

// errUsage 表示命令行参数不对，flag 包已经打印过用法。
var errUsage = errors.New("bad arguments")
