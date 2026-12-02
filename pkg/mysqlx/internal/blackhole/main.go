// blackhole 量“对端不应答”时一条数据库连接多久报错（ADR-0056 的验证工具，不进任何镜像）。
//
// 用法（在集群的一个节点上，以一个专门的用户运行，DSN 从环境变量 DSN 读）：
//
//	blackhole <go 文件的路径>
//
// 它开三条连接，各自发一条不带时限的语句，然后等“go 文件”出现：调用方在那一刻用 iptables 把这个用户
// 发往数据库的包全部丢掉（只丢这个进程的，别的流量不受影响），再创建 go 文件。
//
//	A：经 mysqlx 打开，黑洞之前已经在执行 SELECT SLEEP(100)。连接空闲、在等结果，由 keepalive 发现（预期约 11 秒）。
//	B：经 mysqlx 打开，黑洞之后才发 SELECT 1。数据发出去没有人确认，由 TCP_USER_TIMEOUT 发现（预期约 11 秒）。
//	C：对照，直接用驱动的默认设置（Go 默认的 keepalive，15 秒空闲加 9 次每次 15 秒），黑洞之前已经在执行 SELECT SLEEP(100)。
//	   预期到观察期结束（40 秒）还挂着。
package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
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
	if len(os.Args) != 2 || os.Getenv("DSN") == "" {
		fmt.Fprintln(os.Stderr, "usage: DSN=... blackhole <go file>")
		os.Exit(2)
	}
	goFile, dsn := os.Args[1], os.Getenv("DSN")
	ctx := context.Background()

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
	fmt.Println("ready: A and C are waiting on SELECT SLEEP(100); drop the packets and create", goFile)

	for {
		if _, err := os.Stat(goFile); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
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

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "blackhole:", err)
		os.Exit(1)
	}
}
