// Package mysqlx 封装 MySQL 的连接、事务、迁移和常见错误判断。
package mysqlx

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"path"
	"strings"
	"testing/fstest"
	"text/template"
	"time"

	"github.com/XSAM/otelsql"
	"github.com/go-sql-driver/mysql"
	"github.com/pressly/goose/v3"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// MySQL 错误码。
const (
	errDuplicateEntry  = 1062
	errLockWaitTimeout = 1205
	errDeadlock        = 1213
	errCheckViolated   = 3819
	errNoSuchTable     = 1146
)

// Role 说明一个连接池连的是哪一种库。它是链路和指标上的 db.role 属性，只有下面几个值。
//
// 订单库的主库池和从库池连的是同名的库（db.namespace 一样）：没有这个属性时两个池的连接池指标是同一条序列，
// 看不出满的是哪一个（阶段 4 写连接泄漏的故障点时发现的）。
type Role string

const (
	// RolePrimary 是主库，Config.Role 不写时的默认值。
	RolePrimary Role = "primary"
	// RoleReplica 是只读的从库。
	RoleReplica Role = "replica"
	// RoleArchive 是冷库（归档库）。
	RoleArchive Role = "archive"
)

// Config 是连接池配置。零值字段使用默认值。
type Config struct {
	// DSN 采用 go-sql-driver/mysql 的格式，例如 user:pass@tcp(127.0.0.1:3306)/dbname。
	DSN string
	// MaxOpenConns 默认 50。连接池上限要与 MySQL 的 max_connections 和服务副本数一起算。
	MaxOpenConns int
	// MaxIdleConns 默认等于 MaxOpenConns，避免突发流量下反复建连。
	MaxIdleConns int
	// ConnMaxLifetime 默认 30 分钟，需小于 MySQL 的 wait_timeout 和中间代理的空闲超时。
	// 它是上限：每条连接实际的寿命在它的 0.75 到 1 倍之间各取一个（lifetime.go）。
	ConnMaxLifetime time.Duration
	// ConnMaxIdleTime 默认 5 分钟。
	ConnMaxIdleTime time.Duration
	// Role 默认 RolePrimary。同一个进程里对同名的库开了不止一个池时（主库加从库）必须区分开。
	Role Role
	// ReadTimeout 是等服务端应答的上限（驱动的 readTimeout，每次读一个包重新计时），默认 DefaultReadTimeout，负数表示不设。
	// 它是兜底：对端整个没了由 keepalive 和 TCP_USER_TIMEOUT 在十来秒内发现（dial.go），这里管的是
	// “机器还在、mysqld 不应答”（进程被冻住、盘卡死）时不带 ctx 的 Commit、Rollback。
	// 一条语句合法地执行超过这个时间的池要调大或者关掉（对账的大查询）。
	ReadTimeout time.Duration
	// WriteTimeout 是把一个包写进套接字的上限，默认 DefaultWriteTimeout，负数表示不设。写只会在发送缓冲区满时阻塞，
	// 正常是微秒级的。
	WriteTimeout time.Duration
}

const (
	// DefaultReadTimeout 比 InnoDB 等行锁的上限（innodb_lock_wait_timeout，50 秒）长：等锁等到服务端自己报 1205 是合法的应答，
	// 不能被客户端先掐掉（掐掉的连接上事务还开着，要等服务端发现连接断了才回滚）。
	DefaultReadTimeout = 60 * time.Second
	// DefaultWriteTimeout 见 Config.WriteTimeout。
	DefaultWriteTimeout = 10 * time.Second
)

// timeoutOrDefault：0 用默认值，负数是不设（驱动里 0 表示没有超时）。
func timeoutOrDefault(d, def time.Duration) time.Duration {
	switch {
	case d == 0:
		return def
	case d < 0:
		return 0
	default:
		return d
	}
}

// Open 打开连接池并验证连通性。
//
// 无论 DSN 怎么写，都强制以下设置，保证各服务行为一致：
// 时间按 UTC 读写并解析为 time.Time；UPDATE 的受影响行数取“实际被修改的行数”
// （驱动默认行为，这里显式固定），因为条件更新靠它判断状态转换是否由本次调用完成。
func Open(ctx context.Context, cfg Config) (*sql.DB, error) {
	db, err := OpenLazy(cfg)
	if err != nil {
		return nil, err
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("mysqlx: ping: %w", err)
	}
	return db, nil
}

// driverConfig 把 cfg 变成交给驱动的配置：DSN 里写的加上这里强制的和默认的。
func driverConfig(cfg Config) (*mysql.Config, error) {
	parsed, err := mysql.ParseDSN(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("mysqlx: parse dsn: %w", err)
	}
	parsed.ParseTime = true
	parsed.Loc = time.UTC
	if parsed.Params == nil {
		parsed.Params = map[string]string{}
	}
	parsed.Params["time_zone"] = "'+00:00'"
	parsed.ClientFoundRows = false
	if parsed.Timeout == 0 {
		parsed.Timeout = 5 * time.Second
	}
	// 对端不应答时多久放手（ADR-0056）：建连时给套接字设好 keepalive 和 TCP_USER_TIMEOUT，再加读写超时兜底。
	// DSN 里自己写了 readTimeout、writeTimeout 的以 DSN 为准。
	if parsed.Net == "tcp" && parsed.DialFunc == nil {
		parsed.DialFunc = dialFunc(parsed.Timeout)
	}
	if parsed.ReadTimeout == 0 {
		parsed.ReadTimeout = timeoutOrDefault(cfg.ReadTimeout, DefaultReadTimeout)
	}
	if parsed.WriteTimeout == 0 {
		parsed.WriteTimeout = timeoutOrDefault(cfg.WriteTimeout, DefaultWriteTimeout)
	}
	return parsed, nil
}

// OpenLazy 和 Open 一样配置连接池，但不验证连通性：数据库此刻连不上也返回连接池，第一次使用时才建连接。
//
// 给可选的依赖用（从库、冷库，设计文档 1d 的 6.10）：它们在运行中坏了都能降级，启动时坏着也不该让服务起不来。
// 自己的主库仍然用 Open，连不上就启动失败。只有 DSN 本身写错才返回错误。
func OpenLazy(cfg Config) (*sql.DB, error) {
	role := cfg.Role
	switch role {
	case "":
		role = RolePrimary
	case RolePrimary, RoleReplica, RoleArchive:
	default:
		// 指标的标签只能是有限的枚举，不接受随手写的值。
		return nil, fmt.Errorf("mysqlx: unknown role %q", role)
	}
	parsed, err := driverConfig(cfg)
	if err != nil {
		return nil, err
	}

	base, err := mysql.NewConnector(parsed)
	if err != nil {
		return nil, fmt.Errorf("mysqlx: new connector: %w", err)
	}
	maxLifetime := orDefault(cfg.ConnMaxLifetime, 30*time.Minute)
	// 每条连接的寿命各自短一点，免得一起建的连接一起到期（lifetime.go）。
	connector := withLifetimeJitter(base, maxLifetime)
	// 链路和指标（设计文档 1d 的 8.4）：每条语句、每次开事务和提交各一个 span，并记录调用耗时。
	attrs := otelsql.WithAttributes(
		attribute.String("db.system.name", "mysql"),
		attribute.String("db.namespace", parsed.DBName),
		attribute.String("db.role", string(role)),
	)
	db := otelsql.OpenDB(connector, attrs,
		otelsql.WithSpanNameFormatter(spanName),
		// 同上，耗时指标里也不把 ErrSkip 记成 status=error。
		otelsql.WithDisableSkipErrMeasurement(true),
		otelsql.WithSpanOptions(otelsql.SpanOptions{
			// 这几类 span 每条语句都会多出来一两个，没有信息量：连接放回池子时的重置、遍历结果集、建连接。
			OmitConnResetSession: true,
			OmitRows:             true,
			OmitConnectorConnect: true,
			// 带参数的语句，驱动先返回 driver.ErrSkip，database/sql 再改走预处理：这是两者之间的约定，不是失败。
			// 不关的话每条带参数的语句都有一个标成 Error 的 span，后端按错误筛选时全是它。
			DisableErrSkip: true,
			// 没有父 span 的语句不建 span。中继、sweeper、应用者这些后台循环每秒都在查，ctx 里没有 span，
			// 不过滤的话每条语句都是一条孤立的链路。后台循环看指标。
			SpanFilter: func(ctx context.Context, _ otelsql.Method, _ string, _ []driver.NamedValue) bool {
				return trace.SpanContextFromContext(ctx).IsValid()
			},
		}),
	)
	// 连接池的指标：在用、空闲、等待次数和等待时长。连接池满是最常见的“慢但数据库不忙”的原因。
	if _, err := otelsql.RegisterDBStatsMetrics(db, attrs); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("mysqlx: register pool metrics: %w", err)
	}

	maxOpen := cfg.MaxOpenConns
	if maxOpen <= 0 {
		maxOpen = 50
	}
	maxIdle := cfg.MaxIdleConns
	if maxIdle <= 0 {
		maxIdle = maxOpen
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(maxLifetime)
	db.SetConnMaxIdleTime(orDefault(cfg.ConnMaxIdleTime, 5*time.Minute))
	return db, nil
}

// spanName 给数据库的 span 起名：有语句时用它的第一个词（SELECT、INSERT、UPDATE），没有时用操作本身
// （开事务、提交）。完整的语句在 span 的 db.query.text 属性里；语句全部用 ? 占位，不含参数值。
//
// 名字里不能带表名以外的变量：span 名是后端做聚合的维度，要是有限的几个。
var spanVerbs = map[string]struct{}{
	"SELECT": {}, "INSERT": {}, "UPDATE": {}, "DELETE": {}, "REPLACE": {},
	"BEGIN": {}, "COMMIT": {}, "ROLLBACK": {}, "SET": {}, "DO": {}, "WITH": {},
}

func spanName(_ context.Context, method otelsql.Method, query string) string {
	// 语句常常是多行的反引号字符串，第一个词后面跟的可能是换行；也可能以注释开头。
	// 只认下面这几个动词，其余一律叫 query：名字必须落在一个有限的集合里。
	if fields := strings.Fields(query); len(fields) > 0 {
		verb := strings.ToUpper(fields[0])
		if _, ok := spanVerbs[verb]; ok {
			return "mysql " + verb
		}
		return "mysql query"
	}
	// method 形如 sql.conn.begin_tx、sql.tx.commit，取最后一段。
	m := string(method)
	return "mysql " + m[strings.LastIndexByte(m, '.')+1:]
}

func orDefault(d, def time.Duration) time.Duration {
	if d <= 0 {
		return def
	}
	return d
}

// InTx 在事务里执行 fn。fn 返回错误或 panic 时回滚，否则提交。
//
// fn 里只应有数据库操作。不要在事务里发起 RPC 或其他慢操作：事务持有行锁，
// 持锁时间直接决定并发能力。
func InTx(ctx context.Context, db *sql.DB, fn func(tx *sql.Tx) error) (err error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("mysqlx: begin: %w", err)
	}

	committed := false
	defer func() {
		if committed {
			return
		}
		// 到这里要么 fn 返回了错误，要么正在 panic。回滚失败（通常是连接已断，
		// 服务端会自行回滚）不应盖过原始错误。
		if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) && err != nil {
			err = errors.Join(err, fmt.Errorf("mysqlx: rollback: %w", rbErr))
		}
	}()

	if err = fn(tx); err != nil {
		// 同一件事早一步：ctx 在事务中间结束，database/sql 回滚之后，fn 的下一条语句拿到的也是 sql.ErrTxDone。
		if cerr := ctx.Err(); cerr != nil && errors.Is(err, sql.ErrTxDone) && !errors.Is(err, cerr) {
			return fmt.Errorf("%w: %w", cerr, err)
		}
		return err
	}
	if err = tx.Commit(); err != nil {
		// ctx 在最后一条语句和提交之间到期（或被取消）时，database/sql 已经自己把事务回滚了，Commit 报的是
		// sql.ErrTxDone，里面没有 ctx 的错误。原样返回的话调用方认不出这是超时：Guard.Do 不计入熔断器，
		// 服务把它答成 INTERNAL，调用方的边车连续数到 5 次就把这个服务摘掉。把 ctx 的错误包进去。
		// 这种情形下事务确定没有提交（ErrTxDone 说明提交的语句没有发出去），和“提交的应答丢了”不是一回事。
		if cerr := ctx.Err(); cerr != nil && errors.Is(err, sql.ErrTxDone) {
			return fmt.Errorf("mysqlx: commit: %w: %w", cerr, err)
		}
		return fmt.Errorf("mysqlx: commit: %w", err)
	}
	committed = true
	return nil
}

// InTxValue 和 InTx 一样，fn 的结果作为返回值交出来。事务没有提交时返回零值：
// 回滚掉的事务里算出来的东西带不出去。
func InTxValue[T any](ctx context.Context, db *sql.DB, fn func(tx *sql.Tx) (T, error)) (T, error) {
	var out T
	err := InTx(ctx, db, func(tx *sql.Tx) (err error) {
		out, err = fn(tx)
		return err
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

// IsDuplicateKey 判断 err 是否为唯一键冲突。
func IsDuplicateKey(err error) bool { return hasNumber(err, errDuplicateEntry) }

// IsDeadlock 判断 err 是否为死锁。InnoDB 检测到死锁后会回滚其中一个事务，整个事务可以重试。
func IsDeadlock(err error) bool { return hasNumber(err, errDeadlock) }

// IsLockWaitTimeout 判断 err 是否为等待行锁超时。默认只回滚当前语句而不是整个事务。
func IsLockWaitTimeout(err error) bool { return hasNumber(err, errLockWaitTimeout) }

// IsCheckViolation 判断 err 是否为违反 CHECK 约束。
func IsCheckViolation(err error) bool { return hasNumber(err, errCheckViolated) }

// IsNoSuchTable 判断 err 是否为表不存在。
//
// 订单库扩容时，要搬走的分片表在旧库上被改名作为围栏（ADR-0015），之后按旧路由来的读写得到这个错误。
// 它表示“这个分片暂时不可用”，调用方应当稍后重试，不是数据或代码的问题。
func IsNoSuchTable(err error) bool { return hasNumber(err, errNoSuchTable) }

func hasNumber(err error, number uint16) bool {
	myErr, ok := errors.AsType[*mysql.MySQLError](err)
	return ok && myErr.Number == number
}

// Migrate 把 fsys 中 dir 目录下的 goose 迁移应用到最新版本。
//
// 多个实例同时启动时，迁移前先在一条专用连接上用 GET_LOCK 拿本库的迁移锁，同一个库上
// 同一时刻只有一个实例在执行，其余的等它做完再看到“已是最新”。等锁最多 60 秒，
// 超时返回 ErrMigrationLockTimeout。
//
// 锁只防并发，不防中途崩溃：MySQL 的 DDL 隐式提交，一个版本里有多条 DDL 时，进程在中间被杀
// 会留下部分表而版本号没记。迁移文件要写成可重入的（CREATE TABLE IF NOT EXISTS 等），
// 下次启动重跑这个版本才能成功。
func Migrate(ctx context.Context, db *sql.DB, fsys fs.FS, dir string) error {
	sub, err := fs.Sub(fsys, dir)
	if err != nil {
		return fmt.Errorf("mysqlx: migrations dir %q: %w", dir, err)
	}
	return migrate(ctx, db, sub, migrationLockTimeout)
}

// MigrateTemplate 把 fsys 中 dir 下的迁移文件当作 text/template 渲染（数据为 data），再应用到最新版本。
//
// 用于分库分表：同一组迁移文件按每个库上的分片渲染出不同的建表语句（例如用 {{range .Slots}}
// 为每个分片建一组表）。渲染结果放在内存里交给 goose，版本号仍按文件名，每个库各自记录。
// 模板引用了 data 里不存在的字段时返回错误，不会渲染出半截 SQL。
//
// 已应用过的版本不会因为 data 变了而重新执行：goose 只看版本号。改变一个库上有哪些分片
// 是一次数据迁移，不能靠改模板数据完成。
func MigrateTemplate(ctx context.Context, db *sql.DB, fsys fs.FS, dir string, data any) error {
	rendered, err := RenderMigrations(fsys, dir, data)
	if err != nil {
		return err
	}
	return migrate(ctx, db, rendered, migrationLockTimeout)
}

// RenderMigrations 把 fsys 中 dir 下的每个文件当作 text/template 渲染，返回以文件名为路径的内存文件系统。
// 只处理 dir 这一层的普通文件（goose 也只读这一层）。
func RenderMigrations(fsys fs.FS, dir string, data any) (fs.FS, error) {
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, fmt.Errorf("mysqlx: read migrations dir %q: %w", dir, err)
	}
	// fstest.MapFS 虽在 testing/ 下，但只依赖 testing/iotest 和基础库，不会把 testing 包
	// （以及它注册的 -test.* 命令行参数）带进生产二进制，已用 go list -deps 确认。
	out := fstest.MapFS{}
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		name := e.Name()
		src, err := fs.ReadFile(fsys, path.Join(dir, name))
		if err != nil {
			return nil, fmt.Errorf("mysqlx: read migration %s: %w", name, err)
		}
		tmpl, err := template.New(name).Option("missingkey=error").Parse(string(src))
		if err != nil {
			return nil, fmt.Errorf("mysqlx: parse migration template %s: %w", name, err)
		}
		var b bytes.Buffer
		if err := tmpl.Execute(&b, data); err != nil {
			return nil, fmt.Errorf("mysqlx: render migration %s: %w", name, err)
		}
		out[name] = &fstest.MapFile{Data: b.Bytes(), Mode: 0o444}
	}
	return out, nil
}

func migrate(ctx context.Context, db *sql.DB, fsys fs.FS, lockTimeout time.Duration) (err error) {
	provider, err := goose.NewProvider(goose.DialectMySQL, db, fsys, goose.WithSlog(slog.New(slog.DiscardHandler)))
	if err != nil {
		return fmt.Errorf("mysqlx: new migration provider: %w", err)
	}
	// 锁拿在 provider.Up 的外面，不交给 goose（WithSessionLocker）：goose v3.30.0 的 Up 先不加锁地查一次
	// “有没有没应用的版本”，这一步会建版本表再插入 0 号版本。MySQL 的 DDL 隐式提交，两步之间表是空的；
	// 另一个实例这时拿着锁读到空表，就报 missing zero version migration。几个副本同时在空库上启动时会撞上。
	// 锁包住整个 Up，建版本表也在锁里。
	//
	// 代价是锁和迁移不在同一条连接上：这里占一条，goose 另取一条。所以连接池至少要两条连接。
	if n := db.Stats().MaxOpenConnections; n == 1 {
		return errors.New("mysqlx: migrate needs a pool of at least 2 connections: one holds the migration lock")
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("mysqlx: connection for the migration lock: %w", err)
	}
	defer func() { err = errors.Join(err, conn.Close()) }()
	l := getLockLocker{timeout: lockTimeout}
	if err := l.Lock(ctx, conn); err != nil {
		return err
	}
	_, upErr := provider.Up(ctx)
	if upErr != nil {
		upErr = fmt.Errorf("mysqlx: migrate up: %w", upErr)
	}
	// ctx 可能已经取消，锁仍然要放。放不掉（这条连接中途断了）说明迁移期间的互斥可能没有成立，要报出来。
	return errors.Join(upErr, l.Unlock(context.WithoutCancel(ctx), conn))
}

// migrationLockTimeout 是等待迁移锁的上限。正常的迁移几秒内做完；等这么久还拿不到，
// 多半是持锁的实例卡住了，与其无限等下去不如启动失败，让人看到。
const migrationLockTimeout = 60 * time.Second

// ErrMigrationLockTimeout 表示在时限内没有拿到迁移锁。
var ErrMigrationLockTimeout = errors.New("mysqlx: timed out waiting for migration lock")

// getLockLocker 用 MySQL 的 GET_LOCK 做迁移锁。goose v3.30.0 只为 MySQL 提供了
// 基于表和租约的 Locker，需要额外的锁表和心跳；GET_LOCK 是会话级的，连接断开（包括进程被杀）
// 时服务端自动释放，不会留下需要人工清理的死锁。
//
// GET_LOCK 的等待时间只能精确到秒，不足一秒按一秒算。
type getLockLocker struct {
	timeout time.Duration
}

func (l getLockLocker) Lock(ctx context.Context, conn *sql.Conn) error {
	name, err := migrationLockName(ctx, conn)
	if err != nil {
		return err
	}
	// GET_LOCK 返回 1 表示拿到，0 表示超时，NULL 表示出错（例如被 KILL）。
	// 分成每次最多 lockWaitChunk 的几段来等：一次等满 60 秒的话，这条语句会撞上连接的读超时（DefaultReadTimeout），
	// 报出来的是“连接坏了”而不是“没拿到锁”。
	secs := max(1, int(l.timeout/time.Second))
	for waited := 0; waited < secs; {
		chunk := min(lockWaitChunk, secs-waited)
		var got sql.NullInt64
		if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, ?)", name, chunk).Scan(&got); err != nil {
			return fmt.Errorf("mysqlx: get migration lock %q: %w", name, err)
		}
		switch {
		case !got.Valid:
			return fmt.Errorf("mysqlx: get migration lock %q: GET_LOCK returned NULL", name)
		case got.Int64 == 1:
			return nil
		}
		waited += chunk
	}
	return fmt.Errorf("%w %q after %ds", ErrMigrationLockTimeout, name, secs)
}

// lockWaitChunk 是等迁移锁时每一次 GET_LOCK 的秒数，要明显小于连接的读超时。
const lockWaitChunk = 5

func (getLockLocker) Unlock(ctx context.Context, conn *sql.Conn) error {
	name, err := migrationLockName(ctx, conn)
	if err != nil {
		return err
	}
	// 返回 1 才是本连接持有并释放了；0 或 NULL 说明锁早已不在本连接上，迁移期间的互斥可能没有成立。
	var released sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT RELEASE_LOCK(?)", name).Scan(&released); err != nil {
		return fmt.Errorf("mysqlx: release migration lock %q: %w", name, err)
	}
	if !released.Valid || released.Int64 != 1 {
		return fmt.Errorf("mysqlx: release migration lock %q: not held by this session", name)
	}
	return nil
}

// migrationLockName 返回当前库的迁移锁名。GET_LOCK 的锁是实例级的，锁名带库名，
// 不同库（例如 order 的两个分库在同一个实例上时）的迁移互不阻塞。
func migrationLockName(ctx context.Context, conn *sql.Conn) (string, error) {
	var dbName sql.NullString
	if err := conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&dbName); err != nil {
		return "", fmt.Errorf("mysqlx: current database: %w", err)
	}
	if !dbName.Valid || dbName.String == "" {
		return "", errors.New("mysqlx: migrate: no database selected in DSN")
	}
	return lockNameFor(dbName.String), nil
}

// lockNameFor 返回库 dbName 的迁移锁名。锁名上限 64 字符，库名本身最长也是 64，
// 加上前缀超长时改用库名的哈希。
func lockNameFor(dbName string) string {
	const prefix = "goose_migrate:"
	const maxLen = 64
	if name := prefix + dbName; len(name) <= maxLen {
		return name
	}
	sum := sha256.Sum256([]byte(dbName))
	return prefix + hex.EncodeToString(sum[:])[:maxLen-len(prefix)]
}
