package service

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"

	"github.com/go-sql-driver/mysql"
)

// MySQL 的错误号：库答复了，但答的是“现在不接待”。和 order 的 isServerRefusal 是同一组（ADR-0043、ADR-0045）。
const (
	erConCountError       = 1040 // Too many connections
	erServerShutdown      = 1053 // Server shutdown in progress
	erTooManyUserConnects = 1203 // 全局变量 max_user_connections 的上限
	erUserLimitReached    = 1226 // 账号自己的 MAX_USER_CONNECTIONS（app 账号撞到的是这个）
)

// isDBUnavailable 判断 err 是不是“库现在连不上”：连接建不起来、连接断了、库明确说现在不接待。
//
// 这类错误在 toStatus 里返回降级错误（INVENTORY_UNAVAILABLE），不返回 INTERNAL。出处是 2026-11-30 的实验
// （阶段 4 计划的 T5 前一半）：mysql-main 的 Pod 被杀，12 秒就回来了，业务却失败了约 50 秒。多出来的 40 秒是
// 调用方的边车把 inventory 的两个副本都摘除了（INTERNAL 算这个服务的失败，连续 5 次摘除 30 秒，ADR-0042），
// 库回来之后请求还到不了 inventory。库是 inventory 唯一的库，它不通时 inventory 确实什么都做不了；
// 但“被摘除”并没有让调用方更早失败，只是让恢复更晚。
//
// 只认连接一级的错误和那几个拒绝的错误号。库答复的别的错误（语法、约束、死锁、表不存在）说明它是通的，
// 错在语句或者数据，仍然是 INTERNAL。
//
// 管不到的：库“挂住”（网络不通、包被丢）时请求是等到时限的，错误是 context 的超时，不走这里；
// 那种情形要像 order 的展示读那样自己设更短的时限加熔断器（ADR-0043），这里没有做。
func isDBUnavailable(err error) bool {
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
