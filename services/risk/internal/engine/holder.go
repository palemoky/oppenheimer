package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
)

// ErrNoActiveSet 表示还没有发布过任何规则集（rule_set_active 里没有那一行）。
var ErrNoActiveSet = errors.New("engine: no active rule set")

// Store 是规则集在库里的两张表（设计文档 9a 第 6 节）：rule_set 是不可变的版本，rule_set_active 的一行指着现用的。
type Store struct {
	DB *sql.DB
}

// ActiveVersion 读现在生效的版本号。
func (s Store) ActiveVersion(ctx context.Context) (int64, error) {
	var v int64
	err := s.DB.QueryRowContext(ctx, `SELECT version FROM rule_set_active WHERE id = 1`).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrNoActiveSet
	}
	if err != nil {
		return 0, fmt.Errorf("engine: read active version: %w", err)
	}
	return v, nil
}

// Content 读一个版本的内容。
func (s Store) Content(ctx context.Context, version int64) ([]byte, error) {
	var content []byte
	err := s.DB.QueryRowContext(ctx, `SELECT content FROM rule_set WHERE version = ?`, version).Scan(&content)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("engine: rule set version %d does not exist", version)
	}
	if err != nil {
		return nil, fmt.Errorf("engine: read rule set %d: %w", version, err)
	}
	return content, nil
}

// Publish 存一个新版本并让它生效，返回版本号。内容先编译一遍，编译不过的进不了库：
// 副本那边虽然也会拒绝编译不过的版本，但那时指针已经指过去了，线上会停在旧版本上并一直报错。
func (s Store) Publish(ctx context.Context, content []byte, note string) (int64, error) {
	src, err := Parse(content)
	if err != nil {
		return 0, err
	}
	if _, err := Compile(0, src); err != nil {
		return 0, err
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("engine: publish: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, `INSERT INTO rule_set (content, note) VALUES (?, ?)`, content, note)
	if err != nil {
		return 0, fmt.Errorf("engine: insert rule set: %w", err)
	}
	version, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("engine: insert rule set: %w", err)
	}
	if err := activate(ctx, tx, version); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("engine: publish: %w", err)
	}
	return version, nil
}

// Activate 把指针挪到一个已有的版本上，回滚用。那个版本当初发布时编译过；这里再编译一遍，
// 因为求值器可能升级过：旧版本的规则集在新的服务上未必还编译得过。
func (s Store) Activate(ctx context.Context, version int64) error {
	content, err := s.Content(ctx, version)
	if err != nil {
		return err
	}
	src, err := Parse(content)
	if err != nil {
		return err
	}
	if _, err := Compile(version, src); err != nil {
		return err
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("engine: activate: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := activate(ctx, tx, version); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("engine: activate: %w", err)
	}
	return nil
}

func activate(ctx context.Context, tx *sql.Tx, version int64) error {
	_, err := tx.ExecContext(ctx,
		`INSERT INTO rule_set_active (id, version) VALUES (1, ?) ON DUPLICATE KEY UPDATE version = VALUES(version)`, version)
	if err != nil {
		return fmt.Errorf("engine: move active pointer to %d: %w", version, err)
	}
	return nil
}

// Holder 拿着现用的规则集。求值的 goroutine 用 Load 取，不加锁；后台每秒调一次 Refresh。
//
// 换规则集是换指针：已经取到旧的那一套的请求用它求完为止，之后的请求看到新的。没有“换到一半”的状态。
type Holder struct {
	store  Store
	logger *slog.Logger
	cur    atomic.Pointer[Set]
	// rejected 是上一个编译不过的版本。同一个坏版本不用每秒再编译、再打一遍日志。只有 Refresh 读写它，
	// 而 Refresh 由一个循环串行调用。
	rejected int64
}

// NewHolder 创建 Holder。创建之后 Load 返回 nil，直到第一次 Refresh 成功。
func NewHolder(store Store, logger *slog.Logger) *Holder {
	return &Holder{store: store, logger: logger}
}

// Load 返回现用的规则集；还没有加载到时是 nil。
func (h *Holder) Load() *Set { return h.cur.Load() }

// Refresh 看一眼指针，变了就读出那个版本、整套编译、换上。编译不过时返回错误、继续用旧的。
// 返回值 changed 表示这一次换了规则集。
func (h *Holder) Refresh(ctx context.Context) (changed bool, err error) {
	version, err := h.store.ActiveVersion(ctx)
	if err != nil {
		return false, err
	}
	if cur := h.cur.Load(); cur != nil && cur.version == version {
		return false, nil
	}
	if version == h.rejected {
		return false, fmt.Errorf("engine: active rule set %d was rejected earlier, still serving the previous one", version)
	}
	content, err := h.store.Content(ctx, version)
	if err != nil {
		return false, err
	}
	src, err := Parse(content)
	if err == nil {
		var set *Set
		if set, err = Compile(version, src); err == nil {
			old := h.cur.Swap(set)
			h.rejected = 0
			var from int64
			if old != nil {
				from = old.version
			}
			h.logger.InfoContext(ctx, "rule set switched", "from", from, "to", version, "rules", set.nRules)
			return true, nil
		}
	}
	h.rejected = version
	ruleSetRejections.Add(ctx, 1)
	h.logger.ErrorContext(ctx, "active rule set does not compile, keeping the previous one", "version", version, "error", err)
	return false, fmt.Errorf("engine: rule set %d: %w", version, err)
}
