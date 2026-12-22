// Command remedy 是强杀实验用的命令行：同一组子命令可以对着两种实现跑，处理进程单独一个进程，可以被 kill -9。
// 做法和结果见 docs/design/6c-remediation-approval.md 第 7 节，脚本是 experiments/remediation/kill.sh。
//
//	remedy -impl handrolled|temporal worker  [-journal FILE] [-precheck-delay D] [-apply-delay D] [-verify-delay D]
//	remedy -impl handrolled|temporal propose -id ID [-ttl D]
//	remedy -impl handrolled|temporal decide  -id ID [-reject] [-timeout D]
//	remedy -impl handrolled|temporal get     -id ID
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"go.temporal.io/sdk/client"
	sdklog "go.temporal.io/sdk/log"

	"github.com/palemoky/oppenheimer/experiments/remediation"
	"github.com/palemoky/oppenheimer/experiments/remediation/durable"
	"github.com/palemoky/oppenheimer/experiments/remediation/fakeexec"
	"github.com/palemoky/oppenheimer/experiments/remediation/handrolled"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
)

const (
	dsnEnv      = "OPPENHEIMER_TEST_MYSQL_DSN"
	temporalEnv = "OPPENHEIMER_TEST_TEMPORAL_ADDR"
	database    = "remediation_exp"
	taskQueue   = "remediation-exp"
)

// policy 是实验用的执行参数：一步 10 秒的时限，手写实现的租约 12 秒。
func policy() remediation.Policy {
	return remediation.Policy{StepTimeout: 10 * time.Second, MaxAttempts: 5, InitialBackoff: time.Second, MaxBackoff: 5 * time.Second}
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "remedy:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	global := flag.NewFlagSet("remedy", flag.ContinueOnError)
	impl := global.String("impl", "", "handrolled or temporal")
	if err := global.Parse(args); err != nil {
		return err
	}
	if global.NArg() == 0 {
		return errors.New("missing subcommand: worker, propose, decide or get")
	}
	cmd, rest := global.Arg(0), global.Args()[1:]

	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	id := fs.String("id", "", "remediation id")
	ttl := fs.Duration("ttl", 10*time.Minute, "how long the proposal waits for a decision")
	rejectFlag := fs.Bool("reject", false, "reject instead of approve")
	timeout := fs.Duration("timeout", 30*time.Second, "how long decide waits for an answer")
	journal := fs.String("journal", "", "file the fake executor appends one line per call to")
	precheckDelay := fs.Duration("precheck-delay", 0, "how long the fake precheck takes")
	applyDelay := fs.Duration("apply-delay", 0, "how long the fake apply takes")
	verifyDelay := fs.Duration("verify-delay", 0, "how long the fake verify takes")
	if err := fs.Parse(rest); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	exec := fakeexec.New()
	exec.Journal(*journal)
	exec.Delay(fakeexec.StepPrecheck, *precheckDelay)
	exec.Delay(fakeexec.StepApply, *applyDelay)
	exec.Delay(fakeexec.StepVerify, *verifyDelay)

	svc, runWorker, closeFn, err := open(ctx, *impl, exec)
	if err != nil {
		return err
	}
	defer closeFn()

	switch cmd {
	case "worker":
		fmt.Printf("worker pid=%d impl=%s\n", os.Getpid(), *impl)
		return runWorker(ctx)
	case "propose":
		rec, err := svc.Propose(ctx, remediation.Proposal{
			ID: *id, RunID: "kill-experiment", Kind: remediation.KindRestart, Target: "prod/order",
			Reason: "kill experiment", TTL: *ttl,
		})
		return show(rec, err)
	case "decide":
		dctx, cancel := context.WithTimeout(ctx, *timeout)
		defer cancel()
		started := time.Now()
		rec, err := svc.Decide(dctx, *id, remediation.Decision{Approve: !*rejectFlag, By: "experimenter"})
		fmt.Printf("decide returned after %s\n", time.Since(started).Round(time.Millisecond))
		return show(rec, err)
	case "get":
		gctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		rec, err := svc.Get(gctx, *id)
		return show(rec, err)
	default:
		return fmt.Errorf("unknown subcommand %q", cmd)
	}
}

func show(rec remediation.Record, err error) error {
	if rec.Status != "" {
		fmt.Printf("status=%s last_error=%q\n", rec.Status, rec.LastError)
	}
	return err
}

// open 按 impl 连上对应的后端，返回对外的接口、处理进程的主循环和收尾函数。
func open(ctx context.Context, impl string, exec remediation.Executor) (remediation.Service, func(context.Context) error, func(), error) {
	switch impl {
	case "handrolled":
		db, err := openDB(ctx)
		if err != nil {
			return nil, nil, nil, err
		}
		p := policy()
		eng, err := handrolled.New(db, exec, handrolled.Config{
			Policy: p, Lease: p.StepTimeout + 2*time.Second, PollInterval: 500 * time.Millisecond, Concurrency: 4,
			Logger: slog.New(slog.NewTextHandler(os.Stderr, nil)),
		})
		if err != nil {
			_ = db.Close()
			return nil, nil, nil, err
		}
		return eng, eng.Run, func() { _ = db.Close() }, nil
	case "temporal":
		addr := os.Getenv(temporalEnv)
		if addr == "" {
			return nil, nil, nil, fmt.Errorf("%s is not set; run `make temporal-up`", temporalEnv)
		}
		logger := sdklog.NewStructuredLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
		c, err := client.Dial(client.Options{HostPort: addr, Logger: logger})
		if err != nil {
			return nil, nil, nil, fmt.Errorf("dial temporal at %s: %w", addr, err)
		}
		svc, err := durable.NewService(c, taskQueue, policy())
		if err != nil {
			c.Close()
			return nil, nil, nil, err
		}
		runWorker := func(ctx context.Context) error {
			w := durable.NewWorker(c, taskQueue, exec)
			if err := w.Start(); err != nil {
				return fmt.Errorf("start worker: %w", err)
			}
			<-ctx.Done()
			w.Stop()
			return nil
		}
		return svc, runWorker, c.Close, nil
	default:
		return nil, nil, nil, fmt.Errorf("-impl must be handrolled or temporal, got %q", impl)
	}
}

// openDB 连到测试用的 MySQL，建实验用的库并跑迁移。
func openDB(ctx context.Context) (*sql.DB, error) {
	dsn := os.Getenv(dsnEnv)
	if dsn == "" {
		return nil, fmt.Errorf("%s is not set; run this through make or export it", dsnEnv)
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", dsnEnv, err)
	}
	cfg.DBName = ""
	admin, err := mysqlx.Open(ctx, mysqlx.Config{DSN: cfg.FormatDSN(), MaxOpenConns: 1})
	if err != nil {
		return nil, fmt.Errorf("connect to mysql: %w", err)
	}
	_, err = admin.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS "+database)
	_ = admin.Close()
	if err != nil {
		return nil, fmt.Errorf("create database %s: %w", database, err)
	}
	cfg.DBName = database
	db, err := mysqlx.Open(ctx, mysqlx.Config{DSN: cfg.FormatDSN(), MaxOpenConns: 8})
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", database, err)
	}
	if err := mysqlx.Migrate(ctx, db, handrolled.Migrations, handrolled.MigrationsDir); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate %s: %w", database, err)
	}
	return db, nil
}
