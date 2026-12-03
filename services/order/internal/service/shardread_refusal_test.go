package service

import (
	"errors"
	"fmt"
	"testing"

	"github.com/go-sql-driver/mysql"
)

// 主库答复“现在不接待”的几个错误号要算成主库不可用（降级），别的答复不算。
// 1226 是账号自己的连接上限（ADR-0045）：漏了它，坏库上的读会变成 INTERNAL，调用方的边车把整个 order 摘除。
func TestIsServerRefusal(t *testing.T) {
	t.Parallel()
	for number, want := range map[uint16]bool{
		1040: true,  // Too many connections
		1053: true,  // Server shutdown in progress
		1203: true,  // 全局的 max_user_connections
		1226: true,  // 账号的 MAX_USER_CONNECTIONS
		1146: false, // Table doesn't exist
		1213: false, // Deadlock
	} {
		err := fmt.Errorf("list orders: %w", &mysql.MySQLError{Number: number, Message: "x"})
		if got := isServerRefusal(err); got != want {
			t.Errorf("isServerRefusal(%d) = %v, want %v", number, got, want)
		}
	}
	if isServerRefusal(errors.New("dial tcp: connection refused")) {
		t.Error("a non-MySQL error is not a server refusal")
	}
}
