package mysql

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json/jsontext"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	mysqldrv "github.com/go-sql-driver/mysql"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

// 对着真的 MySQL（make up-core 起的那个，OPPENHEIMER_TEST_MYSQL_DSN）造出空闲着不提交的事务、一对锁等待和一次死锁，
// 用和集群上一样权限的临时账号（只有 PROCESS、REPLICATION CLIENT 和 performance_schema 的 SELECT）读出来。
// 表和数据都是临时库里编的。

// restrictedUser 建一个和集群上的 agent 账号同样权限的临时账号，测试结束时删掉。
func restrictedUser(t *testing.T, root *sql.DB) (user, password string) {
	t.Helper()
	user = "agent_t_" + strings.ToLower(rand.Text()[:10])
	password = rand.Text()
	ctx := t.Context()
	for _, q := range []string{
		fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED BY '%s' WITH MAX_USER_CONNECTIONS 5", user, password),
		fmt.Sprintf("GRANT PROCESS, REPLICATION CLIENT ON *.* TO '%s'@'%%'", user),
		fmt.Sprintf("GRANT SELECT ON performance_schema.* TO '%s'@'%%'", user),
	} {
		if _, err := root.ExecContext(ctx, q); err != nil {
			t.Fatalf("create the restricted user: %v", err)
		}
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := root.ExecContext(ctx, fmt.Sprintf("DROP USER IF EXISTS '%s'@'%%'", user)); err != nil {
			t.Errorf("drop user %s: %v", user, err)
		}
	})
	return user, password
}

// session 开一条独占的连接，返回它和它的会话号。
func openSession(t *testing.T, db *sql.DB) (*sql.Conn, int64) {
	t.Helper()
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	var id int64
	if err := conn.QueryRowContext(t.Context(), "SELECT CONNECTION_ID()").Scan(&id); err != nil {
		t.Fatal(err)
	}
	return conn, id
}

func exec(t *testing.T, conn *sql.Conn, q string) {
	t.Helper()
	if _, err := conn.ExecContext(t.Context(), q); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

// waitLockWaits 等到临时库里的锁等待有 n 对。
func waitLockWaits(t *testing.T, root *sql.DB, schema string, n int) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		var got int
		err := root.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM performance_schema.data_lock_waits w
JOIN performance_schema.data_locks l ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
WHERE l.OBJECT_SCHEMA = ?`, schema).Scan(&got)
		if err != nil {
			t.Fatal(err)
		}
		if got >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("lock waits in %s: %d, want %d", schema, got, n)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func inspect(t *testing.T, tl tool.Tool, instance, view string) string {
	t.Helper()
	res, err := tl.Call(t.Context(), jsontext.Value(fmt.Sprintf(`{"instance":%q,"view":%q}`, instance, view)))
	if err != nil {
		t.Fatalf("%s: %v", view, err)
	}
	if len(res.Raw) == 0 {
		t.Errorf("%s: Raw is empty", view)
	}
	// 落盘的原始结果里也不能有记录的十六进制转储（业务表里行的原值）。
	if strings.Contains(string(res.Raw), "; hex ") {
		t.Errorf("%s: Raw contains a hex dump of record contents", view)
	}
	t.Logf("%s:\n%s", view, res.Text)
	return res.Text
}

// lineWith 返回 text 里含 part 的那一行。
func lineWith(text, part string) string {
	for l := range strings.SplitSeq(text, "\n") {
		if strings.Contains(l, part) {
			return l
		}
	}
	return ""
}

func TestAgainstMySQL(t *testing.T) {
	root, schema := testdb.Empty(t)
	cfg, err := mysqldrv.ParseDSN(os.Getenv(testdb.DSNEnv))
	if err != nil {
		t.Fatal(err)
	}
	user, password := restrictedUser(t, root)
	tools, err := New(Config{User: user, Password: password, Instances: []Instance{{"local", cfg.Addr}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = Close(tools) })
	tl := tools[0]

	testdb.MustExec(t, root, "CREATE TABLE t1 (id INT PRIMARY KEY, v INT NOT NULL) ENGINE=InnoDB")
	testdb.MustExec(t, root, "INSERT INTO t1 VALUES (1, 0), (2, 0)")
	testdb.MustExec(t, root, "CREATE TABLE accounts (id INT PRIMARY KEY, balance INT NOT NULL) ENGINE=InnoDB")
	testdb.MustExec(t, root, "INSERT INTO accounts VALUES (1, 100), (2, 100)")

	// 空闲着不提交的事务 A，和等着它的 B。
	a, aID := openSession(t, root)
	b, bID := openSession(t, root)
	exec(t, a, "BEGIN")
	exec(t, a, "UPDATE t1 SET v = v + 1 WHERE id = 1")
	exec(t, b, "SET SESSION innodb_lock_wait_timeout = 30")
	bDone := make(chan error, 1)
	go func() {
		_, err := b.ExecContext(t.Context(), "UPDATE t1 SET v = v + 2 WHERE id = 1")
		bDone <- err
	}()
	waitLockWaits(t, root, schema, 1)

	text := inspect(t, tl, "local", "sessions")
	wantAll(t, text, "MySQL instance local: primary (read_only=OFF)", "of max_connections",
		fmt.Sprintf("- session %d root@", bID), "UPDATE `t1` SET `v` = `v` + ? WHERE `id` = ?")
	wantNone(t, text, fmt.Sprintf("- session %d ", aID)) // A 是 Sleep，不在执行的会话里

	text = inspect(t, tl, "local", "transactions")
	aLine := lineWith(text, fmt.Sprintf("session %d ", aID))
	if !strings.Contains(aLine, "Sleep for") || !strings.Contains(aLine, idleMark) {
		t.Errorf("A is not flagged idle in transaction: %q\n%s", aLine, text)
	}
	bLine := lineWith(text, fmt.Sprintf("session %d ", bID))
	if !strings.Contains(bLine, "LOCK WAIT (waiting") || strings.Contains(bLine, idleMark) {
		t.Errorf("B line: %q\n%s", bLine, text)
	}
	wantAll(t, text, "1 IDLE IN TRANSACTION", "last statement: UPDATE `t1` SET `v` = `v` + ? WHERE `id` = ?")

	text = inspect(t, tl, "local", "lock_waits")
	holder := lineWith(text, "Holder trx")
	if !strings.Contains(holder, fmt.Sprintf("session %d ", aID)) || !strings.Contains(holder, idleMark) || !strings.Contains(holder, "blocks 1:") {
		t.Errorf("holder line: %q\n%s", holder, text)
	}
	wantAll(t, text, "Lock waits right now: 1 (waiter, holder) pairs",
		"waiter trx", fmt.Sprintf("session %d root@", bID),
		fmt.Sprintf("lock on `%s`.`t1` index PRIMARY: wants RECORD X", schema), "record 1")

	exec(t, a, "ROLLBACK")
	if err := <-bDone; err != nil {
		t.Fatalf("B after A rolled back: %v", err)
	}
	wantAll(t, inspect(t, tl, "local", "lock_waits"), "No lock waits right now.")

	// 死锁：C 改 1 再改 2，D 改 2 再改 1。
	c, cID := openSession(t, root)
	d, dID := openSession(t, root)
	exec(t, c, "BEGIN")
	exec(t, d, "BEGIN")
	exec(t, c, "UPDATE accounts SET balance = balance - 1 WHERE id = 1")
	exec(t, d, "UPDATE accounts SET balance = balance - 1 WHERE id = 2")
	cDone := make(chan error, 1)
	go func() {
		_, err := c.ExecContext(t.Context(), "UPDATE accounts SET balance = balance + 1 WHERE id = 2")
		cDone <- err
	}()
	waitLockWaits(t, root, schema, 1)
	_, dErr := d.ExecContext(t.Context(), "UPDATE accounts SET balance = balance + 1 WHERE id = 1")
	cErr := <-cDone
	if mysqlx.IsDeadlock(cErr) == mysqlx.IsDeadlock(dErr) {
		t.Fatalf("want exactly one deadlock victim: c=%v d=%v", cErr, dErr)
	}
	exec(t, c, "ROLLBACK")
	exec(t, d, "ROLLBACK")

	text = inspect(t, tl, "local", "deadlock")
	wantAll(t, text, "Latest detected deadlock", "*** (1) TRANSACTION:", "*** (2) TRANSACTION:",
		fmt.Sprintf("MySQL thread id %d,", cID), fmt.Sprintf("MySQL thread id %d,", dID),
		"statement: UPDATE accounts SET balance = balance + 1 WHERE id = ",
		fmt.Sprintf("of table `%s`.`accounts`", schema), "*** WE ROLL BACK TRANSACTION (",
		"lines of record contents (hex dumps of the locked rows) were dropped")
	wantNone(t, text, "; hex ")

	text = inspect(t, tl, "local", "replication")
	wantAll(t, text, "This instance is not a replica", "Binlog dump sessions")

	// 点名的服务器（实例名-序号）不是连到的那台：报错，并说出实际是哪台，不给别的服务器的数据。
	var hostname string
	if err := root.QueryRowContext(t.Context(), "SELECT @@hostname").Scan(&hostname); err != nil {
		t.Fatal(err)
	}
	if _, err := tl.Call(t.Context(), jsontext.Value(`{"instance":"local-1","view":"sessions"}`)); err == nil {
		t.Error("asking for local-1 while connected to another server must fail")
	} else {
		wantAll(t, err.Error(), "cannot look inside local-1", "served by "+hostname+" right now")
	}

	// 并发调用：连接池只有 2 条，其余的排队等，都能做完，账号的连接数不超过池的上限。
	var wg sync.WaitGroup
	errs := make(chan error, 12)
	for i := range 12 {
		wg.Go(func() {
			_, err := tl.Call(t.Context(), jsontext.Value(fmt.Sprintf(`{"instance":"local","view":%q}`, views[i%len(views)])))
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("concurrent call: %v", err)
		}
	}
	var conns int
	if err := root.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM performance_schema.processlist WHERE USER = ?", user).Scan(&conns); err != nil {
		t.Fatal(err)
	}
	if conns > maxOpenConns {
		t.Errorf("the restricted user has %d connections, the pool allows %d", conns, maxOpenConns)
	}
}

// TestAgainstMySQLErrors 用真的服务器核对密码错了时的说法：不带密码、账号名和地址。
func TestAgainstMySQLErrors(t *testing.T) {
	root, _ := testdb.Empty(t)
	cfg, err := mysqldrv.ParseDSN(os.Getenv(testdb.DSNEnv))
	if err != nil {
		t.Fatal(err)
	}
	user, _ := restrictedUser(t, root)
	const wrong = "wrong-password-xyz"
	tools, err := New(Config{User: user, Password: wrong, Instances: []Instance{{"local", cfg.Addr}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = Close(tools) })
	_, err = tools[0].Call(t.Context(), jsontext.Value(`{"instance":"local","view":"sessions"}`))
	if err == nil || !strings.Contains(err.Error(), "rejected the diagnosis account's credentials") {
		t.Errorf("wrong password: %v", err)
	}
	if err != nil {
		wantNone(t, err.Error(), wrong, user, cfg.Addr)
	}
}
