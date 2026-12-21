package list

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"
)

// adminTimeout 是命令行加减名单时一条语句的时限。
const adminTimeout = 5 * time.Second

// maxReasonLen 是 reason 的最大字符数（list_entry.reason 是 VARCHAR(64)）。
const maxReasonLen = 64

// ErrInvalidEntry 表示要写的名单条目不合法。
var ErrInvalidEntry = errors.New("list: invalid entry")

// Entry 是一条名单，给命令行工具用。
type Entry struct {
	Dim      Dim
	Value    string
	Type     Type
	Reason   string
	ExpireAt time.Time // 零值表示不过期
}

func (e Entry) validate() error {
	switch {
	case !e.Dim.valid():
		return fmt.Errorf("%w: dim %d", ErrInvalidEntry, e.Dim)
	case !e.Type.valid():
		return fmt.Errorf("%w: list type %d", ErrInvalidEntry, e.Type)
	case len(e.Value) == 0 || len(e.Value) > MaxValueLen:
		return fmt.Errorf("%w: value must be 1..%d bytes, got %d", ErrInvalidEntry, MaxValueLen, len(e.Value))
	case !utf8.ValidString(e.Value):
		return fmt.Errorf("%w: value is not valid UTF-8", ErrInvalidEntry)
	case utf8.RuneCountInString(e.Reason) > maxReasonLen:
		return fmt.Errorf("%w: reason longer than %d characters", ErrInvalidEntry, maxReasonLen)
	}
	return nil
}

// Put 把一条名单写进库（有就改）：设成这个类型、原因和过期时间，状态改回生效。
//
// 只写库，不碰过滤器：各进程的增量同步在下一次（默认 1 秒内）读到它。
// 一个 (维度, 值) 只能在一种名单里，所以把灰名单上的人改成黑名单就是再 Put 一次。
func Put(ctx context.Context, db *sql.DB, e Entry) error {
	if err := e.validate(); err != nil {
		return err
	}
	var exp sql.NullTime
	if !e.ExpireAt.IsZero() {
		exp = sql.NullTime{Time: e.ExpireAt, Valid: true}
	}
	ctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()
	// 内容和原来一样时 MySQL 不改这一行，updated_at 也不变：没有变化，增量同步本来也不需要读到它。
	_, err := db.ExecContext(ctx,
		`INSERT INTO list_entry (dim, value, list_type, status, reason, expire_at) VALUES (?, ?, ?, ?, ?, ?) AS n
		 ON DUPLICATE KEY UPDATE list_type = n.list_type, status = n.status, reason = n.reason, expire_at = n.expire_at`,
		e.Dim, e.Value, e.Type, statusActive, e.Reason, exp)
	if err != nil {
		return fmt.Errorf("list: put: %w", err)
	}
	return nil
}

// Remove 把一条名单标成已移除。found 表示移除前它是生效的。
//
// 只改状态不删行：增量同步按 updated_at 往后读，删掉的行读不到，各进程就不知道它被移除了。
func Remove(ctx context.Context, db *sql.DB, dim Dim, value string) (found bool, err error) {
	if !dim.valid() {
		return false, fmt.Errorf("%w: dim %d", ErrInvalidEntry, dim)
	}
	ctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()
	res, err := db.ExecContext(ctx,
		`UPDATE list_entry SET status = ? WHERE dim = ? AND value = ? AND status = ?`,
		statusRemoved, dim, value, statusActive)
	if err != nil {
		return false, fmt.Errorf("list: remove: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("list: remove: %w", err)
	}
	return n > 0, nil
}
