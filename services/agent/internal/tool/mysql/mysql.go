// Package mysql 是看 MySQL 实例内部状态的只读工具 mysql_inspect：谁在执行、谁开着事务、谁在等谁的锁、
// 最近一次死锁的两边、复制的状态。
//
// 不接受任何 SQL：每种视图的语句写死在 views.go 里，模型给的只有实例名（只用来在配置里查表，不进 SQL）和视图名。
// 用的是只有 PROCESS、REPLICATION CLIENT 和 performance_schema 的 SELECT 权限的账号，看不到任何业务库。
// 裁剪规则和别的工具一样（设计 3.4）：Text 是裁过的英文纯文本，Raw 是查出来的行的 JSON。
//
// 这一组在评测里是可选的工具组（eval.Variant.ToolGroups 里的 "mysql"），默认不给。
package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	mysqldrv "github.com/go-sql-driver/mysql"

	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

const (
	// defaultDialTimeout 是建 TCP 连接加握手的时限。
	defaultDialTimeout = 5 * time.Second
	// defaultReadTimeout 是等服务端应答一个包的上限，SHOW 语句不受 max_execution_time 管，靠它兜底。
	defaultReadTimeout = 10 * time.Second
	// defaultStatementTimeout 是会话的 max_execution_time（只管 SELECT）。
	defaultStatementTimeout = 5 * time.Second
	// maxOpenConns 是每个实例的连接池上限。账号在每个实例上最多 5 个连接（MAX_USER_CONNECTIONS），
	// 线上的 Agent、本机的评测和手工调用要一起分这 5 个。
	maxOpenConns = 2
	// connMaxIdleTime 让空闲的连接很快还回去，不长期占着账号的名额。
	connMaxIdleTime = time.Minute
	// connMaxLifetime 是一条连接最多用多久。
	connMaxLifetime = 3 * time.Minute
)

// Instance 是一个可以查的实例。
type Instance struct {
	// Name 是给模型看、模型用来点名的名字，例如 mysql-main。
	Name string
	// Addr 是 主机:端口。不给模型看。
	Addr string
}

// Config 是 mysql_inspect 的配置。
type Config struct {
	Instances []Instance
	User      string
	// Password 不进任何错误信息、日志、Text、Raw。
	Password string
	// Now 为 nil 时用 time.Now。只用来在 Raw 里记查询的时刻；给模型看的时间都取服务器自己的。
	Now func() time.Time
	// DialTimeout、ReadTimeout、StatementTimeout 为 0 时用默认值（5s、10s、5s）。
	DialTimeout      time.Duration
	ReadTimeout      time.Duration
	StatementTimeout time.Duration
}

// instanceName 是实例名允许的字符：它会出现在工具定义里（schema 的 enum）。
var instanceName = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

// ParseInstances 解析 名字=主机:端口,名字=主机:端口 的写法（-mysql-instances）。空串返回 nil。
func ParseInstances(s string) ([]Instance, error) {
	var out []Instance
	for item := range strings.SplitSeq(s, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		name, addr, ok := strings.Cut(item, "=")
		name, addr = strings.TrimSpace(name), strings.TrimSpace(addr)
		if !ok || name == "" || addr == "" {
			return nil, fmt.Errorf("mysql instance %q: want name=host:port", item)
		}
		if !instanceName.MatchString(name) {
			return nil, fmt.Errorf("mysql instance name %q: only letters, digits, '.', '_' and '-'", name)
		}
		if _, port, err := net.SplitHostPort(addr); err != nil || port == "" {
			return nil, fmt.Errorf("mysql instance %s: address %q is not host:port", name, addr)
		}
		if slices.ContainsFunc(out, func(in Instance) bool { return in.Name == name }) {
			return nil, fmt.Errorf("mysql instance %s is listed twice", name)
		}
		out = append(out, Instance{Name: name, Addr: addr})
	}
	return out, nil
}

// New 返回 mysql_inspect。每个实例一个连接池，懒连接：实例连不上不影响启动，调用时才报错。
// 只有配置本身不对（没有实例、名字重复或不合法、没有用户）才返回错误。用完调 Close。
func New(cfg Config) ([]tool.Tool, error) {
	if len(cfg.Instances) == 0 {
		return nil, errors.New("mysql: no instances")
	}
	if cfg.User == "" {
		return nil, errors.New("mysql: no user")
	}
	t := &inspectTool{now: cfg.Now, dbs: make(map[string]*sql.DB, len(cfg.Instances))}
	if t.now == nil {
		t.now = time.Now
	}
	stmtTimeout := orDefault(cfg.StatementTimeout, defaultStatementTimeout)
	t.stmtTimeout = stmtTimeout
	for _, in := range cfg.Instances {
		if !instanceName.MatchString(in.Name) {
			_ = t.Close()
			return nil, fmt.Errorf("mysql: instance name %q: only letters, digits, '.', '_' and '-'", in.Name)
		}
		if _, dup := t.dbs[in.Name]; dup {
			_ = t.Close()
			return nil, fmt.Errorf("mysql: instance %s is listed twice", in.Name)
		}
		dc := mysqldrv.NewConfig()
		dc.User = cfg.User
		dc.Passwd = cfg.Password
		dc.Net = "tcp"
		dc.Addr = in.Addr
		dc.Timeout = orDefault(cfg.DialTimeout, defaultDialTimeout)
		dc.ReadTimeout = orDefault(cfg.ReadTimeout, defaultReadTimeout)
		dc.WriteTimeout = dc.Timeout
		// 驱动不认识的参数按会话变量在建连接时 SET：每条连接的 SELECT 都受这个时限管。
		dc.Params = map[string]string{"max_execution_time": strconv.FormatInt(stmtTimeout.Milliseconds(), 10)}
		dc.ConnectionAttributes = "program_name:oppenheimer-agent"
		// 驱动自己打的日志（断线之类）里带着对端地址，而且不经过我们的日志，关掉；错误照样会返回给调用方。
		dc.Logger = nopLogger{}
		connector, err := mysqldrv.NewConnector(dc)
		if err != nil {
			_ = t.Close()
			// 不包装原错误：里面可能带着配置的内容。
			return nil, fmt.Errorf("mysql: instance %s: invalid connection settings", in.Name)
		}
		db := sql.OpenDB(connector)
		db.SetMaxOpenConns(maxOpenConns)
		db.SetMaxIdleConns(maxOpenConns)
		db.SetConnMaxIdleTime(connMaxIdleTime)
		db.SetConnMaxLifetime(connMaxLifetime)
		t.dbs[in.Name] = db
		t.names = append(t.names, in.Name)
	}
	return []tool.Tool{t}, nil
}

// Close 关掉 New 返回的工具的连接池。别的工具跳过。
func Close(tools []tool.Tool) error {
	var errs []error
	for _, t := range tools {
		if c, ok := t.(io.Closer); ok {
			errs = append(errs, c.Close())
		}
	}
	return errors.Join(errs...)
}

func orDefault(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

type nopLogger struct{}

func (nopLogger) Print(...any) {}

// describeError 把查询的错误改写成给模型看的话：分清连不上、连接数满了、没有权限、语句超时。
// 不带地址、账号所在的主机和密码。ctx 的错误保留在链上（%w），循环能认出超时。
func describeError(ctx context.Context, instance string, err error, stmtTimeout time.Duration) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		if te, ok := errors.AsType[*tool.TimeoutError](context.Cause(ctx)); ok {
			return fmt.Errorf("MySQL instance %s did not answer in time: %w", instance, te)
		}
		return fmt.Errorf("MySQL instance %s did not answer in time (or the agent's own 2 connections to it were busy with other queries): %w", instance, ctxErr)
	}
	if me, ok := errors.AsType[*mysqldrv.MySQLError](err); ok {
		return describeMySQLError(instance, me, stmtTimeout)
	}
	if errors.Is(err, mysqldrv.ErrInvalidConn) || errors.Is(err, driver.ErrBadConn) {
		return fmt.Errorf("the connection to MySQL instance %s broke during the query (the server may have restarted, killed the connection, or the network failed); try again", instance)
	}
	if ne, ok := errors.AsType[net.Error](err); ok && ne.Timeout() {
		return fmt.Errorf("MySQL instance %s did not answer in time: connecting or reading timed out (the server or the network to it may be overloaded or down)", instance)
	}
	if oe, ok := errors.AsType[*net.OpError](err); ok && oe.Err != nil {
		// *net.OpError 的文本里有对端的地址，只留原因（connection refused 之类）。
		return fmt.Errorf("cannot reach MySQL instance %s: %s (the server may be down or not accepting connections)", instance, causeText(oe.Err))
	}
	if de, ok := errors.AsType[*net.DNSError](err); ok {
		return fmt.Errorf("cannot reach MySQL instance %s: its address does not resolve (%s)", instance, de.Err)
	}
	return fmt.Errorf("query on MySQL instance %s failed: %s", instance, scrub(err.Error()))
}

// causeText 取系统调用错误的文本（connection refused），不要外层带地址的部分。
func causeText(err error) string {
	for {
		u := errors.Unwrap(err)
		if u == nil {
			return scrub(err.Error())
		}
		err = u
	}
}

// MySQL 的错误号（mysqld_error.h）。
const (
	erConCount          = 1040 // Too many connections
	erDBAccessDenied    = 1044
	erAccessDenied      = 1045
	erTableAccessDenied = 1142
	erColAccessDenied   = 1143
	erTooManyUserConns  = 1203 // 全局的 max_user_connections
	erSpecificAccess    = 1227
	erUserLimitReached  = 1226 // 账号自己的 MAX_USER_CONNECTIONS
	erQueryInterrupted  = 1317
	erQueryTimeout      = 3024 // max_execution_time
	erLockWaitTimeout   = 1205
)

func describeMySQLError(instance string, me *mysqldrv.MySQLError, stmtTimeout time.Duration) error {
	msg := scrub(me.Message)
	switch me.Number {
	case erConCount:
		return fmt.Errorf("MySQL instance %s refused the connection: Too many connections (MySQL error 1040). "+
			"All of its max_connections are in use right now; this is itself evidence that the instance's connections are exhausted "+
			"(look at which clients hold them with the sessions view once a connection is possible, and at connection metrics)", instance)
	case erUserLimitReached, erTooManyUserConns:
		return fmt.Errorf("MySQL instance %s refused the connection: the diagnosis account has reached its own connection limit on this instance "+
			"(MySQL error %d: max_user_connections). This limit is per account and is used up by other diagnosis sessions; "+
			"it says nothing about the instance's own connections. Try again in a moment", instance, me.Number)
	case erAccessDenied:
		return fmt.Errorf("MySQL instance %s rejected the diagnosis account's credentials (MySQL error 1045); "+
			"this is a configuration problem of the diagnosis agent, not a fault of the instance", instance)
	case erDBAccessDenied, erTableAccessDenied, erColAccessDenied, erSpecificAccess:
		return fmt.Errorf("the diagnosis account has no privilege for this view on MySQL instance %s (MySQL error %d: %s); "+
			"this is a limit of the diagnosis account, not a fault of the instance; use another view", instance, me.Number, msg)
	case erQueryTimeout:
		return fmt.Errorf("the query on MySQL instance %s was stopped after %s (max_execution_time, MySQL error 3024); "+
			"the instance may be overloaded or the tables queried are very large; try again or use another view", instance, stmtTimeout)
	case erQueryInterrupted:
		return fmt.Errorf("the query on MySQL instance %s was interrupted by the server (MySQL error 1317); try again", instance)
	case erLockWaitTimeout:
		return fmt.Errorf("the query on MySQL instance %s timed out waiting for a lock (MySQL error 1205): %s", instance, msg)
	}
	return fmt.Errorf("MySQL instance %s returned an error (MySQL error %d: %s)", instance, me.Number, msg)
}

// accountRef 是 MySQL 错误信息里的 'user'@'host'：host 是 Agent 自己的地址，不给模型。
var accountRef = regexp.MustCompile(`'[^']*'@'[^']*'`)

// addrRef 是 IPv4 地址（可能带端口）。
var addrRef = regexp.MustCompile(`\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b`)

// scrub 去掉错误信息里的账号和地址，压成一行并截短。
func scrub(s string) string {
	s = accountRef.ReplaceAllString(s, "the diagnosis account")
	s = addrRef.ReplaceAllString(s, "<address>")
	return oneLine(s, 300)
}
