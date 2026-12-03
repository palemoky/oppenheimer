package mysqlx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io/fs"
	"time"
)

// MigrateWithLockTimeout 与 Migrate 相同，但等锁时限可调，用于测试等锁超时。
func MigrateWithLockTimeout(ctx context.Context, db *sql.DB, fsys fs.FS, dir string, timeout time.Duration) error {
	sub, err := fs.Sub(fsys, dir)
	if err != nil {
		return err
	}
	return migrate(ctx, db, sub, timeout)
}

// LockNameFor 导出 lockNameFor 供测试使用。
var LockNameFor = lockNameFor

// SpanName 导出 spanName 供测试使用。
var SpanName = spanName

// WithLifetimeJitter 导出 withLifetimeJitter 供测试使用。
var WithLifetimeJitter = withLifetimeJitter

// HasOwnLifetime 报告 c 是不是带着自己到期时刻的连接。
func HasOwnLifetime(c driver.Conn) bool {
	_, ok := c.(*agedConn)
	return ok
}
