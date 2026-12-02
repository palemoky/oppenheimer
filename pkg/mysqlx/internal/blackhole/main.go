// blackhole 量“对端不应答”时一条数据库连接多久报错（ADR-0056 的验证工具，不进任何镜像）。
//
// 用法（在集群的一个节点上，以一个专门的用户运行，DSN 从环境变量 DSN 读）：
//
//	blackhole
//
// 它开三条连接，各自发一条不带时限的语句，然后等 SIGUSR1：调用方在那一刻用 iptables 把这个用户
// 发往数据库的包全部丢掉（只丢这个进程的，别的流量不受影响），再发信号（pkill -USR1 -u <用户> blackhole）。
//
//	A：经 mysqlx 打开，黑洞之前已经在执行 SELECT SLEEP(100)。连接空闲、在等结果，由 keepalive 发现（预期约 11 秒）。
//	B：经 mysqlx 打开，黑洞之后才发 SELECT 1。数据发出去没有人确认，由 TCP_USER_TIMEOUT 发现（预期约 11 秒）。
//	C：对照，直接用驱动的默认设置（Go 默认的 keepalive，15 秒空闲加 9 次每次 15 秒），黑洞之前已经在执行 SELECT SLEEP(100)。
//	   预期到观察期结束（40 秒）还挂着。
//
// 另一种用法，量反方向（服务端多久发现客户端没了，ADR-0060）：
//
//	MODE=idle-tx blackhole
//
// 开一条连接、开一个事务、打印这条连接在服务端的编号（CONNECTION_ID），然后什么都不做，等到被杀。
// 调用方丢掉它的包之后在服务端查这个编号还在不在（information_schema.processlist）。
package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
)

const observe = 40 * time.Second

type result struct {
	name string
	err  error
	at   time.Duration
}

func main() {
	dsn := os.Getenv("DSN")
	if dsn == "" {
		fmt.Fprintln(os.Stderr, "usage: DSN=... blackhole")
		os.Exit(2)
	}
	ctx := context.Background()
	if os.Getenv("MODE") == "idle-tx" {
		idleTx(ctx, dsn)
		return
	}
	goSignal := make(chan os.Signal, 1)
	signal.Notify(goSignal, syscall.SIGUSR1)

	guarded, err := mysqlx.OpenLazy(mysqlx.Config{DSN: dsn, MaxOpenConns: 2})
	must(err)
	plain, err := sql.Open("mysql", dsn)
	must(err)
	connA, err := guarded.Conn(ctx)
	must(err)
	connB, err := guarded.Conn(ctx)
	must(err)
	connC, err := plain.Conn(ctx)
	must(err)
	for _, c := range []*sql.Conn{connA, connB, connC} {
		must(c.PingContext(ctx))
	}

	var start time.Time
	started := make(chan struct{})
	results := make(chan result, 3)
	sleepOn := func(name string, c *sql.Conn) {
		go func() {
			var n int
			err := c.QueryRowContext(ctx, "SELECT SLEEP(100)").Scan(&n)
			<-started
			results <- result{name, err, time.Since(start)}
		}()
	}
	sleepOn("A mysqlx, in flight (keepalive)", connA)
	sleepOn("C driver defaults, in flight (control)", connC)
	time.Sleep(2 * time.Second)
	fmt.Println("ready: A and C are waiting on SELECT SLEEP(100); drop the packets and send SIGUSR1")

	<-goSignal
	start = time.Now()
	close(started)
	go func() {
		var n int
		err := connB.QueryRowContext(ctx, "SELECT 1").Scan(&n)
		results <- result{"B mysqlx, sent after the blackhole (TCP_USER_TIMEOUT)", err, time.Since(start)}
	}()

	deadline := time.After(observe)
	seen := 0
	for seen < 3 {
		select {
		case r := <-results:
			seen++
			fmt.Printf("%-55s returned after %5.1fs: %v\n", r.name, r.at.Seconds(), r.err)
		case <-deadline:
			fmt.Printf("observation ended at %.0fs with %d of 3 calls still hanging\n", observe.Seconds(), 3-seen)
			os.Exit(0)
		}
	}
}

// idleTx 开一个事务后闲着：服务端这时在等这条连接的下一条语句，事务和它的锁都还在。
func idleTx(ctx context.Context, dsn string) {
	db, err := mysqlx.OpenLazy(mysqlx.Config{DSN: dsn, MaxOpenConns: 1})
	must(err)
	conn, err := db.Conn(ctx)
	must(err)
	tx, err := conn.BeginTx(ctx, nil)
	must(err)
	var id int64
	must(tx.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id))
	fmt.Println("ready: idle in a transaction, connection id", id)
	time.Sleep(10 * time.Minute)
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "blackhole:", err)
		os.Exit(1)
	}
}
