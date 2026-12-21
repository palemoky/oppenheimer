package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	risk "github.com/palemoky/oppenheimer/services/risk"
	"github.com/palemoky/oppenheimer/services/risk/internal/engine"
	"github.com/palemoky/oppenheimer/services/risk/internal/list"
)

const adminUsage = `usage:
  risk                                   run the service
  risk rules check -file F               compile a rule set file without touching the database, print {"ok":true,...}
  risk rules publish -file F [-note S]   store the file as a new rule set version and make it active, print {"version":N}
  risk rules activate -version N         point the active version at an existing one (rollback), print {"version":N}
  risk rules show                        print the active version and its content
  risk list put -dim D -value V -type T [-reason S] [-ttl DUR]
                                         put a key on a list (dim: user|device|ip|address, type: black|white|grey)
  risk list remove -dim D -value V       take a key off its list, print {"found":bool}

Running replicas pick a rule set change up within RULE_REFRESH_INTERVAL (1s) and a list change within about a second.
Subcommands other than "rules check" use the database named by MYSQL_DSN and apply migrations first.`

// adminTimeout 是一条子命令的总时限。
const adminTimeout = 30 * time.Second

// runAdmin 执行管理规则集和名单的子命令。结果是一行 JSON，写到 out。
//
// 规则集只能发布新版本和切换版本，不能改已有的版本：一个版本号永远对应同一套规则，留痕里记的版本号才有意义。
func runAdmin(ctx context.Context, cfg config, args []string, out io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()
	if len(args) < 2 {
		return fmt.Errorf("incomplete command\n%s", adminUsage)
	}
	fs := flag.NewFlagSet(args[0]+" "+args[1], flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var (
		file    = fs.String("file", "", "rule set JSON file")
		note    = fs.String("note", "", "note stored with the version")
		version = fs.Int64("version", 0, "rule set version")
		dim     = fs.String("dim", "", "user|device|ip|address")
		value   = fs.String("value", "", "the key")
		typ     = fs.String("type", "", "black|white|grey")
		reason  = fs.String("reason", "", "why it is listed")
		ttl     = fs.Duration("ttl", 0, "how long the entry stays; 0 = until removed")
	)
	if err := fs.Parse(args[2:]); err != nil {
		return fmt.Errorf("%w\n%s", err, adminUsage)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q\n%s", fs.Arg(0), adminUsage)
	}

	var run func(ctx context.Context, store engine.Store) (any, error)
	switch args[0] + " " + args[1] {
	case "rules check":
		content, src, err := readRuleSet(*file)
		if err != nil {
			return err
		}
		if _, err := engine.Compile(0, src); err != nil {
			return err
		}
		return writeResult(out, map[string]any{"ok": true, "rules": len(src.Rules), "counters": len(src.Counters), "bytes": len(content)})
	case "rules publish":
		content, _, err := readRuleSet(*file)
		if err != nil {
			return err
		}
		run = func(ctx context.Context, store engine.Store) (any, error) {
			v, err := store.Publish(ctx, content, *note)
			return map[string]int64{"version": v}, err
		}
	case "rules activate":
		if *version <= 0 {
			return fmt.Errorf("-version must be positive\n%s", adminUsage)
		}
		run = func(ctx context.Context, store engine.Store) (any, error) {
			return map[string]int64{"version": *version}, store.Activate(ctx, *version)
		}
	case "rules show":
		run = func(ctx context.Context, store engine.Store) (any, error) {
			v, err := store.ActiveVersion(ctx)
			if err != nil {
				return nil, err
			}
			content, err := store.Content(ctx, v)
			if err != nil {
				return nil, err
			}
			return map[string]any{"version": v, "content": string(content)}, nil
		}
	case "list put":
		d, err := list.ParseDim(*dim)
		if err != nil {
			return err
		}
		t, err := list.ParseType(*typ)
		if err != nil {
			return err
		}
		if *ttl < 0 {
			return errors.New("-ttl must not be negative")
		}
		run = func(ctx context.Context, store engine.Store) (any, error) {
			e := list.Entry{Dim: d, Value: *value, Type: t, Reason: *reason}
			if *ttl > 0 {
				// 过期时间按库的钟算：名单是按库的时间同步和判断的，不和操作的人那台机器的钟比。
				var now time.Time
				if err := store.DB.QueryRowContext(ctx, `SELECT NOW(3)`).Scan(&now); err != nil {
					return nil, fmt.Errorf("read database time: %w", err)
				}
				e.ExpireAt = now.Add(*ttl)
			}
			return map[string]bool{"ok": true}, list.Put(ctx, store.DB, e)
		}
	case "list remove":
		d, err := list.ParseDim(*dim)
		if err != nil {
			return err
		}
		run = func(ctx context.Context, store engine.Store) (any, error) {
			found, err := list.Remove(ctx, store.DB, d, *value)
			return map[string]bool{"found": found}, err
		}
	default:
		return fmt.Errorf("unknown command %q\n%s", args[0]+" "+args[1], adminUsage)
	}

	db, err := mysqlx.Open(ctx, mysqlx.Config{DSN: cfg.mysqlDSN})
	if err != nil {
		return fmt.Errorf("open mysql: %w", err)
	}
	defer func() { _ = db.Close() }()
	if err := mysqlx.Migrate(ctx, db, risk.Migrations, risk.MigrationsDir); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	res, err := run(ctx, engine.Store{DB: db})
	if err != nil {
		return err
	}
	return writeResult(out, res)
}

func readRuleSet(path string) ([]byte, engine.SetSource, error) {
	if path == "" {
		return nil, engine.SetSource{}, fmt.Errorf("-file is required\n%s", adminUsage)
	}
	content, err := os.ReadFile(path) //nolint:gosec // 路径是操作的人在命令行上给的
	if err != nil {
		return nil, engine.SetSource{}, fmt.Errorf("read rule set: %w", err)
	}
	src, err := engine.Parse(content)
	if err != nil {
		return nil, engine.SetSource{}, err
	}
	return content, src, nil
}

func writeResult(out io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encode result: %w", err)
	}
	_, err = fmt.Fprintf(out, "%s\n", b)
	return err
}
