package mysql

import (
	"context"
	"database/sql"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

// Name 是工具名。
const Name = "mysql_inspect"

// 五种视图。
const (
	viewSessions     = "sessions"
	viewTransactions = "transactions"
	viewLockWaits    = "lock_waits"
	viewDeadlock     = "deadlock"
	viewReplication  = "replication"
)

var views = []string{viewSessions, viewTransactions, viewLockWaits, viewDeadlock, viewReplication}

const description = `Look inside one MySQL instance (read-only; no SQL is accepted: each view runs fixed queries on performance_schema, ` +
	`information_schema.INNODB_TRX and SHOW statements). Every view starts with one line about the instance: primary or replica, ` +
	`server time (UTC) and uptime. Views: ` +
	`sessions: statements executing right now (longest first) with user, client address, database, seconds and the statement digest, ` +
	`after a count of connections per user and client and the total against max_connections. ` +
	`transactions: open InnoDB transactions (oldest first) with age, state, rows locked and modified, and the session that owns each; ` +
	`a session that is idle (Sleep) while its transaction stays open is flagged IDLE IN TRANSACTION: it keeps holding its locks. ` +
	`lock_waits: who waits for whom right now, grouped by the session holding the lock, with the table, index and lock mode. ` +
	`deadlock: the latest deadlock InnoDB detected (only the latest one is kept, and only since the last restart): ` +
	`both transactions, their sessions and statements, the locks held and wanted, and which one was rolled back. ` +
	`replication: on a replica the replication threads, lag, last errors and GTID sets; on a primary the connected replicas. ` +
	`Statements are shown as digests (literals replaced by ?), except the statement lines inside the deadlock view. ` +
	`Everything is a snapshot of this moment: a lock wait that already ended is not shown; ` +
	`metrics tell you when something happened, this tool tells you who is involved now.`

// inspectTool 建好之后只读（*sql.DB 并发安全），可以并发调用。
type inspectTool struct {
	names       []string
	dbs         map[string]*sql.DB
	now         func() time.Time
	stmtTimeout time.Duration

	closeOnce sync.Once
	closeErr  error
}

func (t *inspectTool) Def() llm.ToolDef {
	return llm.ToolDef{
		Name:        Name,
		Description: description,
		Schema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"instance": map[string]any{"type": "string", "enum": t.names, "description": "Which MySQL instance."},
				"view":     map[string]any{"type": "string", "enum": views, "description": "What to look at; see the tool description."},
			},
			"required":             []string{"instance", "view"},
			"additionalProperties": false,
		},
	}
}

// Close 关掉所有实例的连接池。可以调多次。
func (t *inspectTool) Close() error {
	t.closeOnce.Do(func() {
		var errs []error
		for _, db := range t.dbs {
			errs = append(errs, db.Close())
		}
		t.closeErr = errors.Join(errs...)
	})
	return t.closeErr
}

// serverName 是“实例名-序号”，StatefulSet 的 Pod 名的样子。
var serverName = regexp.MustCompile(`^(.+)-[0-9]+$`)

// resolve 把模型给的名字变成配置里的实例名。模型在别的工具里看到的是 Pod 名（mysql-main-0），常常直接拿来用
// （R2 里 13% 的调用因此报错），所以认不出原名时去掉末尾的序号再找一次，这时 server 是它点名的那台服务器，
// 连上之后要用 checkServer 核对。先按原名找：mysql-order-0 本身就是实例名。
func (t *inspectTool) resolve(name string) (instance, server string, ok bool) {
	if _, ok := t.dbs[name]; ok {
		return name, "", true
	}
	if m := serverName.FindStringSubmatch(name); m != nil {
		if _, ok := t.dbs[m[1]]; ok {
			return m[1], name, true
		}
	}
	return "", "", false
}

// checkServer 核对连到的就是模型点名的那台（Pod 的主机名就是 Pod 名）。一个实例名背后只有一个地址，通常是主库：
// 点名从库时不能把主库的数据当成从库的给出去。server 为空表示没有点名哪一台。
func checkServer(instance, server, hostname string) error {
	if server == "" || server == hostname {
		return nil
	}
	return fmt.Errorf("this tool cannot look inside %s (which says nothing about its health): instance %s is served by %s right now, and only that server can be inspected; "+
		"use instance %q to look at it (its replication view lists the connected replicas)", server, instance, hostname, instance)
}

type inspectArgs struct {
	Instance string `json:"instance"`
	View     string `json:"view"`
}

// rawResult 是 Raw 的外层：哪个实例、哪种视图、什么时候查的、查出来的行。
type rawResult struct {
	Instance  string    `json:"instance"`
	View      string    `json:"view"`
	QueriedAt time.Time `json:"queried_at"`
	Header    header    `json:"header"`
	Data      any       `json:"data"`
}

func (t *inspectTool) Call(ctx context.Context, input jsontext.Value) (tool.Result, error) {
	var args inspectArgs
	if err := tool.Decode(input, &args); err != nil {
		return tool.Result{}, err
	}
	instance, server, ok := t.resolve(args.Instance)
	if !ok {
		return tool.Result{}, fmt.Errorf("unknown instance %q; the instances are: %s", args.Instance, strings.Join(t.names, ", "))
	}
	db := t.dbs[instance]
	if !slices.Contains(views, args.View) {
		return tool.Result{}, fmt.Errorf("unknown view %q; the views are: %s", args.View, strings.Join(views, ", "))
	}
	queriedAt := t.now().UTC()

	// 头和视图用同一条连接：CONNECTION_ID() 认出自己这个会话，视图里去掉它。
	conn, err := db.Conn(ctx)
	if err != nil {
		return tool.Result{}, describeError(ctx, instance, err, t.stmtTimeout)
	}
	defer func() { _ = conn.Close() }()

	h, err := queryHeader(ctx, conn)
	if err != nil {
		return tool.Result{}, describeError(ctx, instance, err, t.stmtTimeout)
	}
	if err := checkServer(instance, server, h.Hostname); err != nil {
		return tool.Result{}, err
	}
	h.Instance = args.Instance

	var text string
	var data any
	switch args.View {
	case viewSessions:
		rows, qerr := querySessions(ctx, conn)
		err = qerr
		text, data = formatSessions(h, rows), rows
	case viewTransactions:
		rows, qerr := queryTransactions(ctx, conn)
		err = qerr
		text, data = formatTransactions(h, rows), rows
	case viewLockWaits:
		rows, qerr := queryLockWaits(ctx, conn)
		err = qerr
		text, data = formatLockWaits(h, rows), rows
	case viewDeadlock:
		status, qerr := queryInnoDBStatus(ctx, conn)
		err = qerr
		section, found := deadlockSection(status)
		text = formatDeadlock(h, section, found)
		// Raw 里也不留记录的十六进制转储：那是业务表里行的原值，这个账号本来读不到业务库，
		// 不能经这一节落进运行记录。留下的是去掉转储、不设总长上限的那一版。
		data = map[string]any{"found": found, "section": strings.Join(trimDeadlock(section, math.MaxInt).Lines, "\n")}
	case viewReplication:
		rep, qerr := queryReplication(ctx, conn)
		err = qerr
		text, data = formatReplication(h, rep), rep
	}
	if err != nil {
		return tool.Result{}, describeError(ctx, instance, err, t.stmtTimeout)
	}
	raw, err := json.Marshal(rawResult{Instance: instance, View: args.View, QueriedAt: queriedAt, Header: h, Data: data})
	if err != nil {
		return tool.Result{}, fmt.Errorf("encode the raw result: %w", err)
	}
	return tool.Result{Text: text, Raw: raw}, nil
}
