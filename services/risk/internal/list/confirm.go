package list

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/palemoky/oppenheimer/pkg/breaker"
)

// list_entry.status 的取值。
const (
	statusActive  = 1
	statusRemoved = 2
)

// cacheKey 是确认缓存和合并查询的键。
type cacheKey struct {
	dim   Dim
	value string
}

// entryState 是一个 (维度, 值) 在库里的样子。typ 为 0 表示不在任何名单上（没有这一行，或者已经移除）。
// 过期不在这里判断：缓存的是行本身，过没过期按每次 Check 传进来的时刻算。
type entryState struct {
	typ      Type
	expireAt time.Time // 零值表示不过期
}

func (s entryState) listedAt(now time.Time) bool {
	return s.typ != 0 && (s.expireAt.IsZero() || s.expireAt.After(now))
}

// confirm 确认一个过滤器阳性的键。ok 为 false 表示确认不了（库出错、超时、熔断器打开，或者调用方的 ctx 先结束了）。
//
// 先看缓存；没有的话同一个键只有一个调用方去查库（leader），其余的等它的结果。查库用的 ctx 去掉了调用方的取消：
// 查询本身有 ConfirmTimeout 的时限，leader 的调用方走了，结果仍然对等着的人和缓存有用。
func (l *Lists) confirm(ctx context.Context, k cacheKey) (entryState, bool) {
	now := l.now()
	c := l.cache
	c.mu.Lock()
	if st, hit := c.getLocked(k, now); hit {
		c.mu.Unlock()
		confirms.Add(ctx, 1, outcomeCacheHit)
		return st, true
	}
	if call := c.inflight[k]; call != nil {
		c.mu.Unlock()
		select {
		case <-call.done:
			confirms.Add(ctx, 1, outcomeShared)
			return call.st, call.ok
		case <-ctx.Done():
			confirms.Add(ctx, 1, outcomeUnavailable)
			return entryState{}, false
		}
	}
	// 存进缓存和 inflight 的键要复制一份：k.value 可能是调用方一大块请求内存里的一段，不能被缓存拖住。
	k.value = strings.Clone(k.value)
	call := &flight{done: make(chan struct{})}
	c.inflight[k] = call
	epoch := c.epoch
	c.mu.Unlock()

	st, err := l.query(ctx, k)

	c.mu.Lock()
	if c.inflight[k] == call {
		delete(c.inflight, k)
	}
	// 查询期间这个键被增量同步失效过（epoch 变了），查到的可能是变之前的样子，不进缓存。
	if err == nil && epoch == c.epoch {
		c.putLocked(k, st, now.Add(l.confirmTTL))
	}
	c.mu.Unlock()
	call.st, call.ok = st, err == nil
	close(call.done)

	switch {
	case err != nil:
		confirms.Add(ctx, 1, outcomeUnavailable)
		// 熔断器打开时不记：那时每个阳性的键都会走到这里，熔断器的状态变化已经记过一次。
		if !errors.Is(err, breaker.ErrOpen) {
			l.logger.WarnContext(ctx, "risk list confirm failed", "dim", k.dim.String(), "error", err)
		}
	case st.typ != 0:
		confirms.Add(ctx, 1, outcomeListed)
	default:
		confirms.Add(ctx, 1, outcomeNotListed)
	}
	return st, err == nil
}

// query 经过熔断器查一次库。熔断器打开时立刻返回 breaker.ErrOpen，不等 ConfirmTimeout。
func (l *Lists) query(ctx context.Context, k cacheKey) (entryState, error) {
	done, err := l.breaker.Allow()
	if err != nil {
		return entryState{}, err
	}
	qctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.confirmTimeout)
	defer cancel()
	l.queries.Add(1)
	st, err := l.lookup(qctx, k)
	if err != nil {
		// ctx 去掉了调用方的取消，这里的错误都是库的：出错、连不上、到了 ConfirmTimeout。
		done(breaker.Failure)
		return entryState{}, err
	}
	done(breaker.Success)
	return st, nil
}

// queryEntry 按唯一键查一行。
func (l *Lists) queryEntry(ctx context.Context, k cacheKey) (entryState, error) {
	var (
		t      Type
		status int8
		exp    sql.NullTime
	)
	err := l.db.QueryRowContext(ctx,
		`SELECT list_type, status, expire_at FROM list_entry WHERE dim = ? AND value = ?`, k.dim, k.value,
	).Scan(&t, &status, &exp)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return entryState{}, nil
	case err != nil:
		return entryState{}, fmt.Errorf("list: confirm: %w", err)
	case status != statusActive || !t.valid():
		return entryState{}, nil
	}
	st := entryState{typ: t}
	if exp.Valid {
		st.expireAt = exp.Time
	}
	return st, nil
}

// flight 是一次进行中的确认查询，等着同一个键的调用方在 done 关闭后读 st、ok。
type flight struct {
	done chan struct{}
	st   entryState
	ok   bool
}

// confirmCache 是确认结果的缓存，加上进行中的查询（合并同一个键的并发确认）。
//
// 只有过滤器阳性的键会来这里（名单上的人和千分之一的误判），量不大，一把锁够用。
//
// 满了的时候随机淘汰一个：从 map 的 range 里取第一个删掉（Go 的 map 每次 range 从随机的位置开始）。
// 不用 LRU：LRU 要在每次命中时挪链表，命中路径上多一次写；这里的条目 10 秒就过期，
// 满了说明阳性的键在 10 秒里超过了 CacheSize 个，这时谁留谁走差别不大，淘汰错了只是多查一次库。
// 也不在满的时候扫一遍清过期的：十万个条目扫一遍要几毫秒，而且是在锁里。过期的条目在被读到时删掉。
type confirmCache struct {
	mu       sync.Mutex
	size     int
	entries  map[cacheKey]cacheEntry
	inflight map[cacheKey]*flight
	// epoch 在每次 invalidate 时加一，见 confirm。
	epoch uint64
}

type cacheEntry struct {
	st    entryState
	until time.Time
}

func newConfirmCache(size int) *confirmCache {
	return &confirmCache{
		size:     size,
		entries:  make(map[cacheKey]cacheEntry),
		inflight: make(map[cacheKey]*flight),
	}
}

func (c *confirmCache) getLocked(k cacheKey, now time.Time) (entryState, bool) {
	e, ok := c.entries[k]
	if !ok {
		return entryState{}, false
	}
	if !now.Before(e.until) {
		delete(c.entries, k)
		return entryState{}, false
	}
	return e.st, true
}

func (c *confirmCache) putLocked(k cacheKey, st entryState, until time.Time) {
	if _, exists := c.entries[k]; !exists && len(c.entries) >= c.size {
		for victim := range c.entries {
			delete(c.entries, victim)
			break
		}
	}
	c.entries[k] = cacheEntry{st: st, until: until}
}

// invalidate 删掉这些键的缓存和进行中的查询（之后来的确认重新查库，不去等一个可能读到旧值的查询）。
func (c *confirmCache) invalidate(keys []cacheKey) {
	if len(keys) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.epoch++
	for _, k := range keys {
		delete(c.entries, k)
		delete(c.inflight, k)
	}
}

func (c *confirmCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}
