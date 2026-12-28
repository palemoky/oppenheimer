// Package envx 读环境变量里的配置。
//
// 各服务的 loadConfig 原来每个变量都是“读、判错、判范围、赋值”四段，变量一多，真正要紧的东西
// （变量之间的约束）就埋在里面了。Reader 把前三段收进一次调用，并且只记第一个错误：
// 调用方一行读一个变量，全部读完再看一次 Err，变量之间的约束单独写在后面。
//
//	var env envx.Reader
//	cfg.concurrency = env.Int("SUBMIT_CONCURRENCY", 8, envx.Min(1))
//	cfg.interval = env.Duration("OUTBOX_INTERVAL", 100*time.Millisecond)
//	if err := env.Err(); err != nil {
//		return cfg, err
//	}
//
// 规则对每个方法都一样：变量没设（或是空串）时返回默认值；设了但不合法时记下错误、仍然返回默认值，
// 调用方可以接着读，不会拿到一个半截的值。默认值是调用方自己的常量，不过范围检查
// （所以可以用一个范围之外的值表示“没设”，例如节点号的 idgen.Leased）。
package envx

import (
	"cmp"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

// Reader 读环境变量并记下第一个错误。零值可以直接用。
type Reader struct {
	err error
}

// Err 返回读的过程中遇到的第一个错误。
func (r *Reader) Err() error { return r.err }

func (r *Reader) failf(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf(format, args...)
	}
}

// Range 是一个整数配置允许的范围，两端都包含。
type Range struct{ lo, hi int64 }

// Min 是“至少 lo”。
func Min(lo int64) Range { return Range{lo: lo, hi: math.MaxInt64} }

// Between 是“在 lo 和 hi 之间”，两端都包含。
func Between(lo, hi int64) Range { return Range{lo: lo, hi: hi} }

// String 返回 key 的值，没设时返回 def。
func (r *Reader) String(key, def string) string { return cmp.Or(os.Getenv(key), def) }

// Int64 返回 key 的整数值，必须在 in 之内。
func (r *Reader) Int64(key string, def int64, in Range) int64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	switch {
	case err != nil:
		r.failf("%s: %q is not an integer", key, v)
	case n < in.lo && in.hi == math.MaxInt64:
		r.failf("%s must be at least %d, got %d", key, in.lo, n)
	case n < in.lo || n > in.hi:
		r.failf("%s must be between %d and %d, got %d", key, in.lo, in.hi, n)
	default:
		return n
	}
	return def
}

// Int 和 Int64 一样，返回 int。
func (r *Reader) Int(key string, def int, in Range) int {
	in.hi = min(in.hi, math.MaxInt)
	return int(r.Int64(key, int64(def), in))
}

// Duration 返回 key 的时长（time.ParseDuration 的写法），必须为正。
func (r *Reader) Duration(key string, def time.Duration) time.Duration {
	return r.duration(key, def, false)
}

// DurationOrZero 和 Duration 一样，但允许 0（通常表示关掉某个功能）。
func (r *Reader) DurationOrZero(key string, def time.Duration) time.Duration {
	return r.duration(key, def, true)
}

func (r *Reader) duration(key string, def time.Duration, zeroOK bool) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	switch {
	case err != nil:
		r.failf("%s: %q is not a duration", key, v)
	case d < 0:
		r.failf("%s must not be negative, got %s", key, d)
	case d == 0 && !zeroOK:
		r.failf("%s must be positive, got %s", key, d)
	default:
		return d
	}
	return def
}

// List 返回 key 里用逗号分开的各项，去掉两边的空白；没设时拆 def。
// 有一项是空的就报错，而不是悄悄丢掉：DSN 这样的列表里位置就是库号，丢掉一项后面的全部错位。
func (r *Reader) List(key, def string) []string {
	v := r.String(key, def)
	if v == "" {
		return nil
	}
	parts := strings.Split(v, ",")
	for i, p := range parts {
		if parts[i] = strings.TrimSpace(p); parts[i] == "" {
			// 只报是第几项，不把值打出来：DSN 列表里有密码，这个错误会进启动日志。
			r.failf("%s has an empty entry (item %d of %d)", key, i+1, len(parts))
			return nil
		}
	}
	return parts
}

// OnOff 返回 key 是不是 "on"。没设和 "off" 是 false，其他值报错：
// 开关写错了被当成关着，人以为开了其实没开。
func (r *Reader) OnOff(key string) bool {
	switch v := os.Getenv(key); v {
	case "", "off":
	case "on":
		return true
	default:
		r.failf("%s must be on or off, got %q", key, v)
	}
	return false
}
