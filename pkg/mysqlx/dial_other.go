//go:build !linux

package mysqlx

import "syscall"

// controlUserTimeout 在 Linux 以外什么都不做：TCP_USER_TIMEOUT 是 Linux 的选项。开发机（macOS）上只有 keepalive 那一道。
func controlUserTimeout(string, string, syscall.RawConn) error { return nil }
