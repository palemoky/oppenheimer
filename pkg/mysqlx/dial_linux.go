//go:build linux

package mysqlx

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// controlUserTimeout 在连接建立之前给套接字设 TCP_USER_TIMEOUT（毫秒），见 dial.go。
func controlUserTimeout(network, _ string, c syscall.RawConn) error {
	if network != "tcp" && network != "tcp4" && network != "tcp6" {
		return nil
	}
	var serr error
	if err := c.Control(func(fd uintptr) {
		serr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT, int(tcpUserTimeout.Milliseconds()))
	}); err != nil {
		return err
	}
	return serr
}
