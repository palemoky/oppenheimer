package mysqlx

import (
	"net"
	"testing"
	"time"
)

// 对端不应答时的两道和兜底的读写超时都配上了（ADR-0056）；DSN 里自己写的优先；负数是不设。
func TestDriverConfigTimeouts(t *testing.T) {
	t.Parallel()
	const dsn = "app:pw@tcp(127.0.0.1:3306)/db"
	for _, tc := range []struct {
		name      string
		cfg       Config
		wantRead  time.Duration
		wantWrite time.Duration
	}{
		{"defaults", Config{DSN: dsn}, DefaultReadTimeout, DefaultWriteTimeout},
		{"from config", Config{DSN: dsn, ReadTimeout: 5 * time.Minute, WriteTimeout: 3 * time.Second}, 5 * time.Minute, 3 * time.Second},
		{"disabled", Config{DSN: dsn, ReadTimeout: -1, WriteTimeout: -1}, 0, 0},
		{"dsn wins", Config{DSN: dsn + "?readTimeout=7s&writeTimeout=2s", ReadTimeout: time.Minute}, 7 * time.Second, 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := driverConfig(tc.cfg)
			if err != nil {
				t.Fatal(err)
			}
			if got.ReadTimeout != tc.wantRead || got.WriteTimeout != tc.wantWrite {
				t.Errorf("read/write timeout = %v/%v, want %v/%v", got.ReadTimeout, got.WriteTimeout, tc.wantRead, tc.wantWrite)
			}
			if got.DialFunc == nil {
				t.Error("DialFunc not set: connections would use the default 150s keepalive")
			}
			if got.Timeout != 5*time.Second {
				t.Errorf("dial timeout = %v, want 5s", got.Timeout)
			}
		})
	}
}

// 读超时的默认值要比 InnoDB 等行锁的上限（50 秒）长，迁移锁的每一段等待要比它短得多。
func TestTimeoutsLeaveRoomForLegitimateWaits(t *testing.T) {
	t.Parallel()
	if DefaultReadTimeout <= 50*time.Second {
		t.Errorf("DefaultReadTimeout %v must exceed innodb_lock_wait_timeout (50s)", DefaultReadTimeout)
	}
	if lockWaitChunk*time.Second*2 > DefaultReadTimeout {
		t.Errorf("lockWaitChunk %ds is too close to DefaultReadTimeout %v", lockWaitChunk, DefaultReadTimeout)
	}
	if total := keepAliveIdle + keepAliveCount*keepAliveInterval; total > 15*time.Second || tcpUserTimeout != total {
		t.Errorf("dead peer detection = %v (user timeout %v), want the two aligned and at most 15s", total, tcpUserTimeout)
	}
}

// 建连函数真的能连上，套接字选项设不上的话在这里就会报错（Linux 上包括 TCP_USER_TIMEOUT）。
func TestDialFuncConnects(t *testing.T) {
	t.Parallel()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	conn, err := dialFunc(2*time.Second)(t.Context(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	_ = conn.Close()
}
