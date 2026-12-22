// Package handrolled 是审批流程的手写实现：一张 MySQL 表当状态机，一个轮询的处理循环推进它。
//
// 用的都是这个仓库里已经有的做法：带前置条件的更新（订单状态机）、到期时间加惰性判断（ADR-0069）、
// 租约加递增的令牌（ADR-0028）。要自己负责的事列在设计文档 6c 处置审批的第 4 节。
package handrolled

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/palemoky/oppenheimer/experiments/remediation"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/retry"
)

// Migrations 是表结构的 goose 迁移。
//
//go:embed migrations/*.sql
var Migrations embed.FS

// MigrationsDir 是迁移文件在 Migrations 中的目录。
const MigrationsDir = "migrations"

// 状态在表里的编码。0 只出现在流水的 from_status 里，表示新建。
const (
	codeProposed  = 1
	codeApproved  = 2
	codeApplying  = 3
	codeVerifying = 4
	codeSucceeded = 5
	codeFailed    = 6
	codeRejected  = 7
	codeExpired   = 8
	codeStale     = 9
)

const (
	decisionNone     = 0
	decisionApproved = 1
	decisionRejected = 2
)

var statusOf = map[int]remediation.Status{
	codeProposed:  remediation.StatusProposed,
	codeApproved:  remediation.StatusApproved,
	codeApplying:  remediation.StatusApplying,
	codeVerifying: remediation.StatusVerifying,
	codeSucceeded: remediation.StatusSucceeded,
	codeFailed:    remediation.StatusFailed,
	codeRejected:  remediation.StatusRejected,
	codeExpired:   remediation.StatusExpired,
	codeStale:     remediation.StatusStale,
}

// Config 是 Engine 的参数。
type Config struct {
	Policy remediation.Policy
	// Lease 是处理进程拿起一张单之后的租约：这么久没有推进，别的进程可以再拿。
	// 必须大于 Policy.StepTimeout，否则一步还没超时单就被别人拿走了，同一步会有两个进程在做。
	Lease time.Duration
	// PollInterval 是处理循环多久扫一次到期的单。批准之后最多等这么久才开始执行。
	PollInterval time.Duration
	// Concurrency 是同时推进的单数上限。
	Concurrency int
	Logger      *slog.Logger
}

// DefaultConfig 返回默认的参数。
func DefaultConfig() Config {
	p := remediation.DefaultPolicy()
	return Config{Policy: p, Lease: 2 * p.StepTimeout, PollInterval: time.Second, Concurrency: 4}
}

// Engine 实现 remediation.Service，并用 Run 推进批准了的单。Propose、Decide、Get 只读写数据库，
// 不需要 Run 在跑：处理进程不在的时候照样可以提单、审批、查询。
type Engine struct {
	db   *sql.DB
	exec remediation.Executor
	cfg  Config
	log  *slog.Logger
}

// New 返回一个 Engine。
func New(db *sql.DB, exec remediation.Executor, cfg Config) (*Engine, error) {
	if err := cfg.Policy.Validate(); err != nil {
		return nil, err
	}
	if cfg.Lease <= cfg.Policy.StepTimeout {
		return nil, fmt.Errorf("lease %s must be longer than the step timeout %s", cfg.Lease, cfg.Policy.StepTimeout)
	}
	if cfg.PollInterval <= 0 || cfg.Concurrency <= 0 {
		return nil, fmt.Errorf("poll interval and concurrency must be positive: %+v", cfg)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Engine{db: db, exec: exec, cfg: cfg, log: logger}, nil
}

// Propose 实现 remediation.Service。
func (e *Engine) Propose(ctx context.Context, p remediation.Proposal) (remediation.Record, error) {
	if err := p.Validate(); err != nil {
		return remediation.Record{}, err
	}
	fp, err := p.Fingerprint()
	if err != nil {
		return remediation.Record{}, err
	}
	body, err := p.Encode()
	if err != nil {
		return remediation.Record{}, err
	}
	ttl := p.TTL.Microseconds()
	err = mysqlx.InTx(ctx, e.db, func(tx *sql.Tx) error {
		// 等审批的单 due_at 等于 expires_at：到点还没人决定，处理循环把它拿起来作废。
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO remediation (id, fingerprint, proposal, status, expires_at, due_at)
			 VALUES (?, ?, ?, ?, NOW(6) + INTERVAL ? MICROSECOND, NOW(6) + INTERVAL ? MICROSECOND)`,
			p.ID, fp, string(body), codeProposed, ttl, ttl); err != nil {
			return err
		}
		return insertEvent(ctx, tx, p.ID, 0, codeProposed, "proposed by run "+p.RunID)
	})
	if err != nil && !mysqlx.IsDuplicateKey(err) {
		return remediation.Record{}, fmt.Errorf("insert remediation %s: %w", p.ID, err)
	}
	dup := err != nil
	row, err := e.read(ctx, p.ID)
	if err != nil {
		return remediation.Record{}, err
	}
	if dup && row.fingerprint != fp {
		return row.rec, fmt.Errorf("%w: %s", remediation.ErrConflict, p.ID)
	}
	return row.rec, nil
}

// Decide 实现 remediation.Service。
//
// 决定只靠一条带前置条件的更新：还在等审批、还没过期才写得进去。几个人同时点、点了批准又点拒绝、
// 卡着截止时刻点，都由这一条更新分出唯一的胜者，不需要先读后写。
func (e *Engine) Decide(ctx context.Context, id string, d remediation.Decision) (remediation.Record, error) {
	status, decision := codeRejected, decisionRejected
	if d.Approve {
		status, decision = codeApproved, decisionApproved
	}
	won := false
	err := mysqlx.InTx(ctx, e.db, func(tx *sql.Tx) error {
		// 批准之后 due_at 是现在，处理循环下一次扫到就开始做；拒绝是终态，due_at 清空。
		res, err := tx.ExecContext(ctx,
			`UPDATE remediation
			    SET status = ?, decision = ?, decided_by = ?, due_at = IF(?, NOW(6), NULL)
			  WHERE id = ? AND status = ? AND expires_at > NOW(6)`,
			status, decision, d.By, d.Approve, id, codeProposed)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		won = true
		return insertEvent(ctx, tx, id, codeProposed, status, "decided by "+d.By)
	})
	if err != nil {
		return remediation.Record{}, fmt.Errorf("decide remediation %s: %w", id, err)
	}
	row, err := e.read(ctx, id)
	if err != nil {
		return remediation.Record{}, err
	}
	if won {
		return row.rec, nil
	}
	return row.rec, remediation.SameDecision(row.rec, d)
}

// Get 实现 remediation.Service。
func (e *Engine) Get(ctx context.Context, id string) (remediation.Record, error) {
	row, err := e.read(ctx, id)
	return row.rec, err
}

type row struct {
	rec         remediation.Record
	fingerprint string
}

func (e *Engine) read(ctx context.Context, id string) (row, error) {
	var (
		r                  row
		body               []byte
		status, decision   int
		decidedBy, lastErr string
		overdue            bool
	)
	// overdue：过了截止时刻但处理循环还没来得及把它作废。读的时候就按过期答（惰性判断），
	// 这样“过没过期”不取决于处理循环有没有在跑、扫得勤不勤。
	err := e.db.QueryRowContext(ctx,
		`SELECT proposal, fingerprint, status, decision, decided_by, last_error, created_at, expires_at, updated_at,
		        (status = ? AND expires_at <= NOW(6)) AS overdue
		   FROM remediation WHERE id = ?`, codeProposed, id).
		Scan(&body, &r.fingerprint, &status, &decision, &decidedBy, &lastErr,
			&r.rec.CreatedAt, &r.rec.ExpiresAt, &r.rec.UpdatedAt, &overdue)
	if errors.Is(err, sql.ErrNoRows) {
		return row{}, fmt.Errorf("%w: %s", remediation.ErrNotFound, id)
	}
	if err != nil {
		return row{}, fmt.Errorf("read remediation %s: %w", id, err)
	}
	if r.rec.Proposal, err = remediation.DecodeProposal(body); err != nil {
		return row{}, fmt.Errorf("remediation %s: %w", id, err)
	}
	st, ok := statusOf[status]
	if !ok {
		return row{}, fmt.Errorf("remediation %s has unknown status %d", id, status)
	}
	if overdue {
		st = remediation.StatusExpired
	}
	r.rec.Status = st
	r.rec.LastError = lastErr
	if decision != decisionNone {
		r.rec.Decision = &remediation.Decision{Approve: decision == decisionApproved, By: decidedBy}
	}
	return r, nil
}

func insertEvent(ctx context.Context, tx *sql.Tx, id string, from, to int, note string) error {
	_, err := tx.ExecContext(ctx,
		`INSERT INTO remediation_event (id, from_status, to_status, note) VALUES (?, ?, ?, ?)`,
		id, from, to, truncate(note))
	return err
}

// truncate 把说明截到列宽以内。
func truncate(s string) string {
	const limit = 500
	if len(s) <= limit {
		return s
	}
	return s[:limit]
}

// Run 是处理循环：每隔 PollInterval 把到期的单拿起来推进，直到 ctx 结束。返回前等手上的单停下。
//
// ctx 结束时手上正在做的那一步不收尾，也不记成失败：和进程被杀一样，等租约到期由下一个进程接着做。
// 所以这里的“停下”和“死掉”走的是同一条恢复路径，不会有一条平时走不到的代码。
func (e *Engine) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	slots := make(chan struct{}, e.cfg.Concurrency)
	ticker := time.NewTicker(e.cfg.PollInterval)
	defer ticker.Stop()
	for {
		free := cap(slots) - len(slots)
		if free > 0 {
			claims, err := e.claim(ctx, free)
			if err != nil && ctx.Err() == nil {
				e.log.WarnContext(ctx, "claiming due remediations failed, will retry next tick", "error", err)
			}
			for _, c := range claims {
				slots <- struct{}{}
				wg.Go(func() {
					defer func() { <-slots }()
					e.drive(ctx, c)
				})
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// claim 是一张被拿起来的单。token 是这次拿到的租约令牌，之后每一次写都带着它。
type claim struct {
	id       string
	status   int
	token    int64
	attempts int
	proposal remediation.Proposal
}

// claim 把到期的单拿起来：租约令牌加一，due_at 推到“现在加租约”。
//
// SKIP LOCKED 让几个处理进程各拿各的，不互相等。执行阶段的单在这里就把 attempts 加一（一次尝试从被拿起来算起，
// 不是从失败算起）：一步把进程弄死的单每次重启都被再拿一次，如果只在失败时计数，它永远到不了上限。
func (e *Engine) claim(ctx context.Context, limit int) ([]claim, error) {
	var claims []claim
	lease := e.cfg.Lease.Microseconds()
	err := mysqlx.InTx(ctx, e.db, func(tx *sql.Tx) error {
		claims = claims[:0]
		due, err := scanDue(ctx, tx, limit)
		if err != nil {
			return err
		}
		for _, c := range due {
			if c.status != codeProposed && c.attempts >= e.cfg.Policy.MaxAttempts {
				// 前面的尝试都没有报回结果（进程每次都死在这一步上），次数用完了。
				const note = "attempts exhausted: the previous attempts never reported a result"
				if _, err := tx.ExecContext(ctx,
					`UPDATE remediation SET status = ?, last_error = ?, due_at = NULL, lease_token = lease_token + 1 WHERE id = ?`,
					codeFailed, note, c.id); err != nil {
					return err
				}
				if err := insertEvent(ctx, tx, c.id, c.status, codeFailed, note); err != nil {
					return err
				}
				continue
			}
			if c.status != codeProposed {
				c.attempts++
			}
			c.token++
			if _, err := tx.ExecContext(ctx,
				`UPDATE remediation SET lease_token = ?, attempts = ?, due_at = NOW(6) + INTERVAL ? MICROSECOND WHERE id = ?`,
				c.token, c.attempts, lease, c.id); err != nil {
				return err
			}
			claims = append(claims, c)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("claim due remediations: %w", err)
	}
	return claims, nil
}

// scanDue 锁住并读出到期的单，最多 limit 张。
func scanDue(ctx context.Context, tx *sql.Tx, limit int) ([]claim, error) {
	rows, err := tx.QueryContext(ctx,
		`SELECT id, status, lease_token, attempts, proposal
		   FROM remediation
		  WHERE due_at <= NOW(6)
		  ORDER BY due_at
		  LIMIT ? FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var due []claim
	for rows.Next() {
		var (
			c    claim
			body []byte
		)
		if err := rows.Scan(&c.id, &c.status, &c.token, &c.attempts, &body); err != nil {
			return nil, err
		}
		if c.proposal, err = remediation.DecodeProposal(body); err != nil {
			return nil, fmt.Errorf("remediation %s: %w", c.id, err)
		}
		due = append(due, c)
	}
	return due, rows.Err()
}

// drive 把一张拿起来的单往下推，直到终态、要等重试、租约丢了或者 ctx 结束。
func (e *Engine) drive(ctx context.Context, c claim) {
	for {
		var (
			call func(context.Context, remediation.Proposal) error
			next int
		)
		switch c.status {
		case codeProposed:
			// 被拿起来说明到了截止时刻还没人决定（等审批的单 due_at 就是截止时刻）。
			if _, err := e.transition(ctx, c, codeExpired, "no decision before the deadline"); err != nil {
				e.log.WarnContext(ctx, "expiring remediation failed, will retry after the lease", "id", c.id, "error", err)
			}
			return
		case codeApproved:
			call, next = e.exec.Precheck, codeApplying
		case codeApplying:
			call, next = e.exec.Apply, codeVerifying
		case codeVerifying:
			call, next = e.exec.Verify, codeSucceeded
		default:
			return
		}

		stepCtx, cancel := context.WithTimeout(ctx, e.cfg.Policy.StepTimeout)
		err := call(stepCtx, c.proposal)
		cancel()
		if ctx.Err() != nil {
			// 进程在退出。这一步做没做成不知道，也不去记：租约到期后下一个进程从同一步重做。
			return
		}

		var ok bool
		var werr error
		switch {
		case err == nil:
			ok, werr = e.transition(ctx, c, next, "")
		case errors.Is(err, remediation.ErrStale):
			ok, werr = e.transition(ctx, c, codeStale, err.Error())
			next = codeStale
		case remediation.IsPermanent(err) || c.attempts >= e.cfg.Policy.MaxAttempts:
			ok, werr = e.transition(ctx, c, codeFailed, err.Error())
			next = codeFailed
		default:
			if rerr := e.retryLater(ctx, c, err); rerr != nil {
				e.log.WarnContext(ctx, "scheduling the retry failed, the lease will expire instead", "id", c.id, "error", rerr)
			}
			return
		}
		if werr != nil {
			// 最要紧的一种情况在这里：Apply 已经做成了，但“做成了”没有写进去。租约到期后 Apply 会被再调一次，
			// 所以 Executor.Apply 必须幂等。手写的和 Temporal 的都躲不开这一条。
			e.log.WarnContext(ctx, "recording the step result failed, the step will run again after the lease",
				"id", c.id, "status", string(statusOf[c.status]), "error", werr)
			return
		}
		if !ok {
			e.log.WarnContext(ctx, "lost the lease, another worker has taken over", "id", c.id)
			return
		}
		if statusOf[next].Terminal() {
			return
		}
		// 接着做下一步，租约在 transition 里已经续上了。下一步的第一次尝试从现在算起。
		c.status, c.attempts = next, 1
	}
}

// transition 把单从 c.status 推到 to。只有租约还在自己手里（令牌没变）而且状态没被别人动过才写得进去；
// 返回 false 表示没写进去。到非终态时顺便续租、把 attempts 记成 1（下一步的第一次尝试）。
func (e *Engine) transition(ctx context.Context, c claim, to int, note string) (bool, error) {
	terminal := statusOf[to].Terminal()
	attempts := 1
	if terminal {
		attempts = c.attempts
	}
	ok := false
	err := mysqlx.InTx(ctx, e.db, func(tx *sql.Tx) error {
		ok = false
		res, err := tx.ExecContext(ctx,
			`UPDATE remediation
			    SET status = ?, attempts = ?, last_error = ?,
			        due_at = IF(?, NULL, NOW(6) + INTERVAL ? MICROSECOND)
			  WHERE id = ? AND status = ? AND lease_token = ?`,
			to, attempts, truncate(note), terminal, e.cfg.Lease.Microseconds(), c.id, c.status, c.token)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		ok = true
		return insertEvent(ctx, tx, c.id, c.status, to, note)
	})
	if err != nil {
		return false, fmt.Errorf("transition remediation %s to %s: %w", c.id, statusOf[to], err)
	}
	return ok, nil
}

// retryLater 记下这次失败，把 due_at 推到退避之后。状态不变，到点了处理循环再把它拿起来。
func (e *Engine) retryLater(ctx context.Context, c claim, cause error) error {
	backoff := retry.Backoff(retry.Policy{
		Initial: e.cfg.Policy.InitialBackoff, Max: e.cfg.Policy.MaxBackoff,
	}, c.attempts)
	_, err := e.db.ExecContext(ctx,
		`UPDATE remediation SET last_error = ?, due_at = NOW(6) + INTERVAL ? MICROSECOND
		  WHERE id = ? AND status = ? AND lease_token = ?`,
		truncate(cause.Error()), backoff.Microseconds(), c.id, c.status, c.token)
	if err != nil {
		return fmt.Errorf("schedule retry of remediation %s: %w", c.id, err)
	}
	return nil
}

// Events 返回一张单的状态流水，按发生的先后。给测试和实验的命令行看。
func (e *Engine) Events(ctx context.Context, id string) ([]string, error) {
	rows, err := e.db.QueryContext(ctx,
		`SELECT from_status, to_status, note FROM remediation_event WHERE id = ? ORDER BY seq`, id)
	if err != nil {
		return nil, fmt.Errorf("read events of %s: %w", id, err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var (
			from, to int
			note     string
		)
		if err := rows.Scan(&from, &to, &note); err != nil {
			return nil, fmt.Errorf("scan event of %s: %w", id, err)
		}
		line := string(statusOf[to])
		if from != 0 {
			line = string(statusOf[from]) + " -> " + line
		}
		if note != "" {
			line += " (" + note + ")"
		}
		out = append(out, line)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read events of %s: %w", id, err)
	}
	return out, nil
}
