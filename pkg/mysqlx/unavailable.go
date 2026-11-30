package mysqlx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"

	"github.com/go-sql-driver/mysql"
)

// MySQL 的错误号：库答复了，但答的是“现在不接待”（ADR-0043、ADR-0045）。
const (
	erConCountError       = 1040 // Too many connections
	erServerShutdown      = 1053 // Server shutdown in progress
	erTooManyUserConnects = 1203 // 全局变量 max_user_connections 的上限
	erUserLimitReached    = 1226 // 账号自己的 MAX_USER_CONNECTIONS（app 账号撞到的是这个）
)

// Unavailable 判断 err 是不是“库现在连不上”：连接建不起来、连接断了、驱动的读写超时、库明确说现在不接待。
//
// 只有一个库的服务（inventory、payment、orderindex）用它把这类错误答成降级错误而不是 INTERNAL（ADR-0047）：
// 调用方的边车把 INTERNAL 算成这个服务的失败、连续 5 次摘除 30 秒，库回来之后请求还到不了服务。
//
// 库答复的别的错误（语法、约束、死锁、表不存在）说明它是通的，返回 false。
// 请求自己的取消和超时也返回 false：它们说明不了库的状态，由调用方按自己的规则作答
// （context.DeadlineExceeded 恰好也实现了 net.Error，所以要先排除）。
func Unavailable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if me, ok := errors.AsType[*mysql.MySQLError](err); ok {
		switch me.Number {
		case erConCountError, erServerShutdown, erTooManyUserConnects, erUserLimitReached:
			return true
		}
		return false
	}
	switch {
	case errors.Is(err, driver.ErrBadConn), errors.Is(err, mysql.ErrInvalidConn), errors.Is(err, sql.ErrConnDone),
		errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return true
	}
	_, ok := errors.AsType[net.Error](err)
	return ok
}
