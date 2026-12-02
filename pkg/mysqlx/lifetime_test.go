package mysqlx_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/testdb"
)

// fakeConnector 建出来的连接什么都不做，只数被关了几条。
type fakeConnector struct{ closed atomic.Int64 }

func (c *fakeConnector) Connect(context.Context) (driver.Conn, error) { return &fakeConn{c: c}, nil }
func (c *fakeConnector) Driver() driver.Driver                        { return nil }

type fakeConn struct{ c *fakeConnector }

var errFake = errors.New("fake conn: not implemented")

func (f *fakeConn) Close() error                           { f.c.closed.Add(1); return nil }
func (*fakeConn) Begin() (driver.Tx, error)                { return nil, errFake }
func (*fakeConn) Prepare(string) (driver.Stmt, error)      { return nil, errFake }
func (*fakeConn) Ping(context.Context) error               { return nil }
func (*fakeConn) ResetSession(context.Context) error       { return nil }
func (*fakeConn) IsValid() bool                            { return true }
func (*fakeConn) CheckNamedValue(*driver.NamedValue) error { return nil }
func (*fakeConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return nil, errFake
}

func (*fakeConn) PrepareContext(context.Context, string) (driver.Stmt, error) {
	return nil, errFake
}

func (*fakeConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return nil, errFake
}

func (*fakeConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return nil, errFake
}

// 一起建的一批连接不在同一刻到期：最早不早于寿命的 0.75 倍，最晚不超过寿命，中间摊开。
func TestConnLifetimeIsSpread(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const (
			n        = 40
			lifetime = 30 * time.Minute
		)
		fc := &fakeConnector{}
		db := sql.OpenDB(mysqlx.WithLifetimeJitter(fc, lifetime))
		defer func() { _ = db.Close() }()
		db.SetMaxOpenConns(n)
		db.SetMaxIdleConns(n)
		db.SetConnMaxLifetime(lifetime)

		// 把池里的 n 条连接都拿出来再还回去：到期的连接是在还回去的时候被换掉的。
		useAll := func() {
			conns := make([]*sql.Conn, 0, n)
			for range n {
				c, err := db.Conn(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				conns = append(conns, c)
			}
			for _, c := range conns {
				if err := c.Close(); err != nil {
					t.Fatal(err)
				}
			}
		}

		useAll()
		minutesWithExpiry := 0
		for minute := 1; minute <= 30; minute++ {
			time.Sleep(time.Minute)
			before := fc.closed.Load()
			useAll()
			closed := fc.closed.Load()
			if closed > before {
				minutesWithExpiry++
			}
			// 第一批连接的寿命在 22.5 到 30 分钟之间；换上来的连接在这 30 分钟里到不了期。
			if minute <= 22 && closed != 0 {
				t.Fatalf("minute %d: %d connections closed, want none before 0.75 of the lifetime", minute, closed)
			}
			if minute == 30 && closed != n {
				t.Fatalf("minute 30: %d connections closed, want all %d by the lifetime", closed, n)
			}
		}
		// 40 条连接落在 8 个一分钟的格子里，全挤进 3 个以内的概率小于 1e-14。
		if minutesWithExpiry < 4 {
			t.Errorf("connections expired in %d distinct minutes, want them spread over at least 4", minutesWithExpiry)
		}
	})
}

// 寿命短到抖不出来时不包。
func TestConnLifetimeJitterSkipsTinyLifetime(t *testing.T) {
	t.Parallel()
	fc := &fakeConnector{}
	if got := mysqlx.WithLifetimeJitter(fc, 3*time.Nanosecond); got != driver.Connector(fc) {
		t.Errorf("connector was wrapped for a 3ns lifetime")
	}
}

// 真实的驱动连接包得上：驱动哪天少实现了一个接口，withLifetimeJitter 会悄悄不抖动，这里把它变成失败。
func TestConnLifetimeWrapsRealDriverConn(t *testing.T) {
	t.Parallel()
	dsn := os.Getenv(testdb.DSNEnv)
	if dsn == "" {
		if os.Getenv("CI") != "" {
			t.Fatalf("%s is not set in CI", testdb.DSNEnv)
		}
		t.Skipf("%s is not set; run `make up` and `make test`", testdb.DSNEnv)
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	base, err := mysql.NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := mysqlx.WithLifetimeJitter(base, time.Hour).Connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if !mysqlx.HasOwnLifetime(conn) {
		t.Fatal("the driver's connection no longer implements every interface in poolConn; lifetimes are not jittered")
	}
}
