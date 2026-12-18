package mysql

import (
	"context"
	"database/sql"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	mysqldrv "github.com/go-sql-driver/mysql"
)

// 测试数据都是编的。

var testHeader = header{
	Instance: "db-a", ServerTime: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), UptimeSeconds: 90061,
	MaxConnections: 200, SystemTimeZone: "UTC", ConnectionID: 99,
}

func wantAll(t *testing.T, text string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(text, p) {
			t.Errorf("text does not contain %q:\n%s", p, text)
		}
	}
}

func wantNone(t *testing.T, text string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if strings.Contains(text, p) {
			t.Errorf("text contains %q:\n%s", p, text)
		}
	}
}

func TestResolveInstance(t *testing.T) {
	tl := &inspectTool{dbs: map[string]*sql.DB{"mysql-main": nil, "mysql-order-0": nil, "mysql-order-1": nil}}
	for _, c := range []struct {
		name, instance, server string
		ok                     bool
	}{
		{"mysql-main", "mysql-main", "", true},
		{"mysql-main-0", "mysql-main", "mysql-main-0", true},
		{"mysql-main-1", "mysql-main", "mysql-main-1", true},
		{"mysql-order-0", "mysql-order-0", "", true}, // 本身就是实例名，不能当成 mysql-order 的 0 号
		{"mysql-order-1-0", "mysql-order-1", "mysql-order-1-0", true},
		{"mysql-order-2", "", "", false},
		{"mysql-main-0-0", "", "", false},
		{"mysql-main-primary", "", "", false},
		{"", "", "", false},
	} {
		instance, server, ok := tl.resolve(c.name)
		if instance != c.instance || server != c.server || ok != c.ok {
			t.Errorf("resolve(%q) = %q, %q, %v; want %q, %q, %v", c.name, instance, server, ok, c.instance, c.server, c.ok)
		}
	}
}

func TestCheckServer(t *testing.T) {
	for _, server := range []string{"", "mysql-main-0"} {
		if err := checkServer("mysql-main", server, "mysql-main-0"); err != nil {
			t.Errorf("checkServer(%q) = %v, want nil", server, err)
		}
	}
	err := checkServer("mysql-main", "mysql-main-1", "mysql-main-0")
	if err == nil {
		t.Fatal("asking for the replica while connected to the primary must fail")
	}
	wantAll(t, err.Error(), "cannot look inside mysql-main-1 (which says nothing about its health)", "served by mysql-main-0 right now", `use instance "mysql-main"`)
}

func TestFormatHeader(t *testing.T) {
	if got, want := formatHeader(testHeader), "MySQL instance db-a: primary (read_only=OFF), server time 2026-12-01T10:00:00Z, up 1d01h."; got != want {
		t.Errorf("header = %q, want %q", got, want)
	}
	h := testHeader
	h.ReadOnly, h.SuperReadOnly = true, true
	wantAll(t, formatHeader(h), "replica or read-only (read_only=ON, super_read_only=ON)")
}

func TestFmtSecsAndStripPort(t *testing.T) {
	for n, want := range map[int64]string{0: "0s", 59: "59s", 61: "1m01s", 3600: "1h00m", 3725: "1h02m", 90061: "1d01h", -1: "?"} {
		if got := fmtSecs(n); got != want {
			t.Errorf("fmtSecs(%d) = %q, want %q", n, got, want)
		}
	}
	for in, want := range map[string]string{"10.1.2.3:5432": "10.1.2.3", "localhost": "localhost", "app-0.svc:33": "app-0.svc", "": "", "x:": "x:"} {
		if got := stripPort(in); got != want {
			t.Errorf("stripPort(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestFormatSessions(t *testing.T) {
	rows := []session{
		{ID: 1, User: "event_scheduler", Host: "localhost", Command: "Daemon", Seconds: 9000, State: "Waiting on empty queue"},
		{ID: 2, User: "system user", Command: "Connect", Seconds: 100},
		{ID: 10, User: "app", Host: "10.0.0.1:4000", DB: "shop", Command: "Sleep", Seconds: 3},
		{
			ID: 11, User: "app", Host: "10.0.0.1:4001", DB: "shop", Command: "Query", Seconds: 4, State: "updating",
			Digest: "UPDATE `t1` SET `v` = `v` + ? WHERE `id` = ?", Running: true,
		},
		{
			ID: 12, User: "app", Host: "10.0.0.2:4000", DB: "shop", Command: "Query", Seconds: 40, State: "executing",
			Digest: "SELECT " + strings.Repeat("`c`, ", 100) + "FROM `t2`", Running: true,
		},
		{ID: 13, User: "repl", Host: "10.0.0.9:5000", Command: "Binlog Dump GTID", Seconds: 80000},
		{ID: 99, User: "agent", Host: "10.0.0.7:1", Command: "Query", Seconds: 0, Running: true, Digest: "SELECT ..."},
	}
	text := formatSessions(testHeader, rows)
	wantAll(t, text,
		"Connections: 5 of max_connections 200",
		"app@10.0.0.1: 2 (1)", "app@10.0.0.2: 1 (1)", "repl@10.0.0.9: 1 (0)", "agent@10.0.0.7: 1 (0)",
		"Executing sessions (not Sleep; daemon, replication and binlog dump threads and this connection left out): 2, longest first:",
		"- session 12 app@10.0.0.2 db=shop Query for 40s state=\"executing\"",
		"- session 11 app@10.0.0.1 db=shop Query for 4s state=\"updating\"\n    current statement: UPDATE `t1` SET `v` = `v` + ? WHERE `id` = ?",
		"… [+",
	)
	wantNone(t, text, "session 99", "session 13", "event_scheduler", "system user", ":4000")
	if strings.Index(text, "session 12") > strings.Index(text, "session 11") {
		t.Error("not ordered by time, longest first")
	}

	// 一个会话都没在执行。
	text = formatSessions(testHeader, rows[:3])
	wantAll(t, text, "Executing sessions: none, every client session is idle (Sleep).")

	// 超过上限时写明一共多少。
	var many []session
	for i := range 45 {
		many = append(many, session{ID: int64(100 + i), User: fmt.Sprintf("u%d", i), Host: "h", Command: "Query", Seconds: int64(i)})
	}
	text = formatSessions(testHeader, many)
	wantAll(t, text, "[showing the 30 longest of 45 executing sessions]", "[25 more user@client pairs not shown]")
}

func TestFormatTransactions(t *testing.T) {
	rows := []transaction{
		{
			TrxID: "500", State: "RUNNING", AgeSeconds: 600, RowsLocked: 2, RowsModified: 1,
			Session: &session{
				ID: 20, User: "app", Host: "10.0.0.1:4000", DB: "shop", Command: "Sleep", Seconds: 590,
				Digest: "UPDATE `accounts` SET `balance` = `balance` - ? WHERE `id` = ?",
			},
		},
		{
			TrxID: "501", State: "LOCK WAIT", AgeSeconds: 30, WaitSeconds: new(int64(29)), RowsLocked: 1,
			Session: &session{
				ID: 21, User: "app", Host: "10.0.0.2:4000", DB: "shop", Command: "Query", Seconds: 29, State: "updating",
				Digest: "UPDATE `accounts` SET `balance` = `balance` + ? WHERE `id` = ?", Running: true,
			},
		},
		{TrxID: "502", State: "RUNNING", AgeSeconds: 5},
	}
	text := formatTransactions(testHeader, rows)
	wantAll(t, text,
		"Open InnoDB transactions: 3, oldest first. 1 IDLE IN TRANSACTION",
		"- trx 500 open 10m00s, RUNNING, 2 rows locked, 1 rows modified; session 20 app@10.0.0.1 db=shop, Sleep for 9m50s  << IDLE IN TRANSACTION\n"+
			"    last statement: UPDATE `accounts` SET `balance` = `balance` - ? WHERE `id` = ?",
		"- trx 501 open 30s, LOCK WAIT (waiting 29s for a lock), 1 rows locked, 0 rows modified; session 21 app@10.0.0.2 db=shop, Query for 29s state=\"updating\"\n"+
			"    current statement: UPDATE",
		"- trx 502 open 5s, RUNNING, 0 rows locked, 0 rows modified; no session",
	)
	if strings.Count(text, idleMark) != 1 {
		t.Errorf("want exactly one idle mark:\n%s", text)
	}
	wantAll(t, formatTransactions(testHeader, nil), "No open InnoDB transactions right now.")
}

func TestFormatLockWaits(t *testing.T) {
	holder := &session{ID: 20, User: "app", Host: "10.0.0.1:4000", DB: "shop", Command: "Sleep", Seconds: 590, Digest: "UPDATE `t1` SET `v` = ? WHERE `id` = ?"}
	mid := &session{ID: 21, User: "app", Host: "10.0.0.2:4000", DB: "shop", Command: "Query", Seconds: 20, Digest: "UPDATE `t1` SET `v` = ? WHERE `id` = ?", Running: true}
	waiter := func(id int64) *session {
		return &session{ID: id, User: "worker", Host: "10.0.0.3:4000", Command: "Query", Seconds: 10, Digest: "DELETE FROM `t1` WHERE `id` = ?", Running: true}
	}
	lw := func(waitTrx, holdTrx string, w, h *session, data string) lockWait {
		return lockWait{
			Schema: "shop", Table: "t1", Index: "PRIMARY", LockType: "RECORD", WantMode: "X,REC_NOT_GAP", HoldMode: "X,REC_NOT_GAP",
			WantData: data, WaitTrx: waitTrx, HoldTrx: holdTrx, WaitSecs: new(w.Seconds), HoldAge: new(h.Seconds + 10), Waiting: w, Blocking: h,
		}
	}
	rows := []lockWait{
		lw("601", "600", mid, holder, "1"),
		lw("602", "601", waiter(22), mid, "1"),
		lw("603", "600", waiter(23), holder, strings.Repeat("9", 100)),
		lw("604", "600", waiter(24), holder, "1"),
	}
	text := formatLockWaits(testHeader, rows)
	wantAll(t, text,
		"Lock waits right now: 4 (waiter, holder) pairs; 2 transactions hold locks that others wait for.",
		"Holder trx 600 (open 10m00s), session 20 app@10.0.0.1 db=shop, Sleep for 9m50s  << IDLE IN TRANSACTION; blocks 3:\n"+
			"    holder's last statement: UPDATE `t1` SET `v` = ? WHERE `id` = ?",
		"  - waiter trx 601, session 21 app@10.0.0.2 db=shop, Query, waiting 20s\n"+
			"      lock on `shop`.`t1` index PRIMARY: wants RECORD X,REC_NOT_GAP, holder has X,REC_NOT_GAP, record 1\n"+
			"      waiter's current statement: UPDATE",
		"Holder trx 601 (open 30s), session 21",
		"(itself waiting for a lock: see where it is a waiter); blocks 1:",
		"… [+",
	)
	if strings.Index(text, "Holder trx 600") > strings.Index(text, "Holder trx 601") {
		t.Error("the holder blocking the most is not first")
	}

	none := formatLockWaits(testHeader, nil)
	wantAll(t, none, "No lock waits right now.", "snapshot", "transactions view", "deadlock view")

	var many []lockWait
	for i := range 40 {
		many = append(many, lw(strconv.Itoa(700+i), "600", waiter(int64(100+i)), holder, "1"))
	}
	text = formatLockWaits(testHeader, many)
	wantAll(t, text, "blocks 40:", "[showing 30 of 40 pairs]")
	if n := strings.Count(text, "  - waiter trx"); n != maxRows {
		t.Errorf("%d waiters shown, want %d", n, maxRows)
	}
}

func TestFormatReplication(t *testing.T) {
	replica := replication{Channels: []map[string]string{{
		"Channel_Name": "", "Source_Host": "db-a-0.db", "Source_Port": "3306",
		"Replica_IO_Running": "Yes", "Replica_SQL_Running": "No", "Seconds_Behind_Source": "",
		"Replica_SQL_Running_State": "", "Last_IO_Errno": "0",
		"Last_SQL_Errno": "1062", "Last_SQL_Error": "Could not execute Write_rows event on table db1.t1; Duplicate entry '7' for key 't1.PRIMARY'",
		"Last_SQL_Error_Timestamp": "261201 09:59:00",
		"Retrieved_Gtid_Set":       "aaaaaaaa-0000-0000-0000-000000000001:1-100,\n" + strings.Repeat("bbbbbbbb-0000-0000-0000-000000000002:1-5,\n", 10),
		"Executed_Gtid_Set":        "aaaaaaaa-0000-0000-0000-000000000001:1-99",
	}}}
	h := testHeader
	h.ReadOnly, h.SuperReadOnly = true, true
	text := formatReplication(h, replica)
	wantAll(t, text,
		"This instance is a replica (1 replication channel(s)).",
		`Channel "" from source db-a-0.db:3306`,
		"IO thread running: Yes; SQL thread running: No; seconds behind source: NULL (unknown",
		"last IO error: none",
		"last SQL error: error 1062 at 261201 09:59:00: Could not execute Write_rows event",
		"retrieved GTID set: aaaaaaaa-0000-0000-0000-000000000001:1-100, bbbbbbbb", "… [+",
		"executed GTID set: aaaaaaaa-0000-0000-0000-000000000001:1-99",
	)

	primary := replication{
		Dumps:     []session{{ID: 30, User: "repl", Host: "10.0.0.8:5000", Command: "Binlog Dump GTID", Seconds: 3600, State: "Source has sent all binlog to replica; waiting for more updates"}},
		BinaryLog: map[string]string{"File": "binlog.000042", "Executed_Gtid_Set": "aaaaaaaa-0000-0000-0000-000000000001:1-100"},
	}
	text = formatReplication(testHeader, primary)
	wantAll(t, text,
		"This instance is not a replica",
		"Binlog dump sessions (connected replicas, and other binlog readers such as CDC): 1",
		`- session 30 repl@10.0.0.8, Binlog Dump GTID for 1h00m, state "Source has sent all binlog to replica; waiting for more updates"`,
		"Binary log: current file binlog.000042; executed GTID set: aaaaaaaa-0000-0000-0000-000000000001:1-100",
	)
	wantAll(t, formatReplication(testHeader, replication{}), "Binlog dump sessions (connected replicas, and other binlog readers such as CDC): 0")
}

func TestParseInstances(t *testing.T) {
	got, err := ParseInstances(" a=h1:3306, b-1=10.0.0.1:13306 ,")
	if err != nil || len(got) != 2 || got[0] != (Instance{"a", "h1:3306"}) || got[1] != (Instance{"b-1", "10.0.0.1:13306"}) {
		t.Errorf("ParseInstances = %v, %v", got, err)
	}
	if got, err := ParseInstances(""); err != nil || got != nil {
		t.Errorf("empty = %v, %v", got, err)
	}
	for in, want := range map[string]string{
		"a":               "want name=host:port",
		"a=h1":            "not host:port",
		"a b=h1:1":        "only letters",
		"a=h1:1,a=h2:1":   "listed twice",
		"=h1:1":           "want name=host:port",
		`a"x=h1:1`:        "only letters",
		"a=h1:3306,b=h2:": "not host:port",
	} {
		if _, err := ParseInstances(in); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ParseInstances(%q) = %v, want %q", in, err, want)
		}
	}
}

func TestDescribeError(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&mysqldrv.MySQLError{Number: 1040, Message: "Too many connections"}, "Too many connections (MySQL error 1040)"},
		{&mysqldrv.MySQLError{Number: 1040, Message: "Too many connections"}, "this is itself evidence that the instance's connections are exhausted"},
		{
			&mysqldrv.MySQLError{Number: 1226, Message: "User 'agent' has exceeded the 'max_user_connections' resource (current value: 5)"},
			"the diagnosis account has reached its own connection limit",
		},
		{&mysqldrv.MySQLError{Number: 1045, Message: "Access denied for user 'agent'@'10.0.0.7' (using password: YES)"}, "rejected the diagnosis account's credentials"},
		{
			&mysqldrv.MySQLError{Number: 1142, Message: "SELECT command denied to user 'agent'@'10.0.0.7' for table 'x'"},
			"no privilege for this view on MySQL instance db-a (MySQL error 1142: SELECT command denied to user the diagnosis account for table 'x')",
		},
		{&mysqldrv.MySQLError{Number: 3024, Message: "Query execution was interrupted, maximum statement execution time exceeded"}, "stopped after 5s (max_execution_time"},
		{
			&net.OpError{Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.IPv4(10, 0, 0, 5), Port: 3306}, Err: errors.New("connect: connection refused")},
			"cannot reach MySQL instance db-a: connect: connection refused",
		},
		{&net.OpError{Op: "dial", Net: "tcp", Err: timeoutErr{}}, "connecting or reading timed out"},
		{fmt.Errorf("sessions: %w", mysqldrv.ErrInvalidConn), "the connection to MySQL instance db-a broke"},
		{errors.New("something from 10.0.0.5:3306"), "query on MySQL instance db-a failed: something from <address>"},
	} {
		got := describeError(ctx, "db-a", tc.err, 5*time.Second).Error()
		if !strings.Contains(got, tc.want) {
			t.Errorf("describeError(%v) = %q, want %q", tc.err, got, tc.want)
		}
		wantNone(t, got, "10.0.0.", "'agent'@")
	}

	expired, cancel := context.WithTimeout(t.Context(), 0)
	defer cancel()
	<-expired.Done()
	err := describeError(expired, "db-a", errors.New("x"), time.Second)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "did not answer in time") {
		t.Errorf("ctx timeout: %v", err)
	}
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

func TestNewAndArguments(t *testing.T) {
	if _, err := New(Config{User: "u"}); err == nil {
		t.Error("New without instances succeeded")
	}
	if _, err := New(Config{Instances: []Instance{{"a", "127.0.0.1:1"}}}); err == nil {
		t.Error("New without a user succeeded")
	}
	if _, err := New(Config{User: "u", Instances: []Instance{{"a", "127.0.0.1:1"}, {"a", "127.0.0.1:2"}}}); err == nil {
		t.Error("New with a duplicate instance succeeded")
	}

	// 端口 1 上没有 MySQL：New 不连，调用时才报连不上，错误里没有地址和密码。
	const password = "s3cret-pass"
	tools, err := New(Config{User: "agent", Password: password, Instances: []Instance{{"db-a", "127.0.0.1:1"}, {"db-b", "127.0.0.1:2"}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = Close(tools) })
	tl := tools[0]
	def := tl.Def()
	if def.Name != Name {
		t.Errorf("name = %s", def.Name)
	}
	props := def.Schema["properties"].(map[string]any)
	if enum := props["instance"].(map[string]any)["enum"].([]string); strings.Join(enum, ",") != "db-a,db-b" {
		t.Errorf("instance enum = %v", enum)
	}

	for in, want := range map[string]string{
		`{"instance":"db-x","view":"sessions"}`:           `unknown instance "db-x"; the instances are: db-a, db-b`,
		`{"instance":"db-a","view":"queries"}`:            `unknown view "queries"; the views are: sessions, transactions, lock_waits, deadlock, replication`,
		`{"instance":"db-a","view":"sessions","sql":"x"}`: "invalid arguments",
		`{"instance":"db-a","view":"sessions"}`:           "cannot reach MySQL instance db-a",
	} {
		_, err := tl.Call(t.Context(), jsontext.Value(in))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Call(%s) = %v, want %q", in, err, want)
			continue
		}
		wantNone(t, err.Error(), password, "127.0.0.1")
	}
	if err := Close(tools); err != nil {
		t.Errorf("close: %v", err)
	}
	if err := Close(tools); err != nil {
		t.Errorf("second close: %v", err)
	}
}
