package list

import (
	"context"
	"fmt"
	"time"

	"github.com/palemoky/oppenheimer/pkg/bloom"
)

// rebuildLocked 全量重建过滤器。调用方持有 syncMu。
//
// 顺序是：先读数据库的 NOW(3) 记作 T0，再扫描，再换快照，最后把增量游标设成 T0 - Overlap。
// 扫描是好几条查询（按主键分页），扫描期间有行变了：主键在已经扫过的那一段的行这一次看不到；
// 但它的 updated_at 一定不早于 T0 减去它所在事务的长度，换上快照之后的第一次增量从 T0 - Overlap 读起，
// 会把它补上。换快照之前加进旧快照的增量也不会丢：重建和增量由 syncMu 串行，而且游标同样被拨回去重读。
func (l *Lists) rebuildLocked(ctx context.Context) error {
	start := l.now()
	t0, err := l.dbNow(ctx)
	if err != nil {
		rebuildRounds.Add(ctx, 1, resultError)
		return err
	}
	counts, err := l.countActive(ctx, t0)
	if err != nil {
		rebuildRounds.Add(ctx, 1, resultError)
		return err
	}
	var next snapshot
	for t := Black; t <= Grey; t++ {
		f, err := bloom.New(max(l.minCapacity, 2*counts[t-1]), targetFPR)
		if err != nil {
			rebuildRounds.Add(ctx, 1, resultError)
			return fmt.Errorf("list: new filter: %w", err)
		}
		next.filters[t-1] = f
	}
	n, err := l.scanActive(ctx, t0, &next)
	if err != nil {
		rebuildRounds.Add(ctx, 1, resultError)
		return err
	}
	if l.afterScan != nil {
		l.afterScan()
	}
	l.snap.Store(&next)
	l.cursor = t0.Add(-l.overlap)
	now := l.now().UnixNano()
	l.lastRebuild.Store(now)
	l.lastSync.Store(now)

	rebuildRounds.Add(ctx, 1, resultOK)
	for t := Black; t <= Grey; t++ {
		f := next.filter(t)
		filterKeys.Record(ctx, int64(f.Added()), typeOpts[t]) //nolint:gosec // 键数远小于 int64 的上限
		// EstimatedFPR 要扫一遍位数组（一百万个键约 1.8 MB），五分钟一次可以接受。
		filterFPR.Record(ctx, int64(f.EstimatedFPR()*1e6), typeOpts[t])
	}
	l.logger.InfoContext(ctx, "risk lists rebuilt", "entries", n,
		"black", counts[Black-1], "white", counts[White-1], "grey", counts[Grey-1],
		"took", l.now().Sub(start).String())
	return nil
}

func (l *Lists) dbNow(ctx context.Context) (time.Time, error) {
	qctx, cancel := context.WithTimeout(ctx, syncQueryTimeout)
	defer cancel()
	var t time.Time
	if err := l.db.QueryRowContext(qctx, "SELECT NOW(3)").Scan(&t); err != nil {
		return time.Time{}, fmt.Errorf("list: read db time: %w", err)
	}
	return t, nil
}

// countActive 数每种名单生效的行，给过滤器定大小。没有 status 上的索引，是一次全表扫描，五分钟一次可以接受。
func (l *Lists) countActive(ctx context.Context, t0 time.Time) ([3]uint64, error) {
	var counts [3]uint64
	qctx, cancel := context.WithTimeout(ctx, syncQueryTimeout)
	defer cancel()
	rows, err := l.db.QueryContext(qctx,
		`SELECT list_type, COUNT(*) FROM list_entry
		 WHERE status = 1 AND (expire_at IS NULL OR expire_at > ?) GROUP BY list_type`, t0)
	if err != nil {
		return counts, fmt.Errorf("list: count entries: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var t Type
		var n uint64
		if err := rows.Scan(&t, &n); err != nil {
			return counts, fmt.Errorf("list: scan count: %w", err)
		}
		if t.valid() {
			counts[t-1] = n
		}
	}
	if err := rows.Err(); err != nil {
		return counts, fmt.Errorf("list: count entries: %w", err)
	}
	return counts, nil
}

// scanActive 按主键分页扫描生效、在 T0 没过期的行，加进 snap 的过滤器，返回加了多少个。
func (l *Lists) scanActive(ctx context.Context, t0 time.Time, snap *snapshot) (int, error) {
	var (
		lastID int64
		total  int
		buf    [2 + MaxValueLen]byte
	)
	for {
		n, last, err := l.scanPage(ctx, t0, lastID, snap, &buf)
		if err != nil {
			return total, err
		}
		total += n
		if last == 0 {
			return total, nil
		}
		lastID = last
	}
}

// scanPage 读一页，返回加了几个键和这一页最后一行的 id；没有读到行时 id 为 0。
func (l *Lists) scanPage(ctx context.Context, t0 time.Time, afterID int64, snap *snapshot, buf *[2 + MaxValueLen]byte) (n int, lastID int64, err error) {
	qctx, cancel := context.WithTimeout(ctx, syncQueryTimeout)
	defer cancel()
	rows, err := l.db.QueryContext(qctx,
		`SELECT id, dim, value, list_type FROM list_entry
		 WHERE id > ? AND status = 1 AND (expire_at IS NULL OR expire_at > ?)
		 ORDER BY id LIMIT ?`, afterID, t0, pageSize)
	if err != nil {
		return 0, 0, fmt.Errorf("list: scan entries: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var read int
	for rows.Next() {
		var (
			id    int64
			d     Dim
			value string
			t     Type
		)
		if err := rows.Scan(&id, &d, &value, &t); err != nil {
			return n, 0, fmt.Errorf("list: scan entry: %w", err)
		}
		read++
		lastID = id
		if addTo(snap, buf, d, value, t) {
			n++
		}
	}
	if err := rows.Err(); err != nil {
		return n, 0, fmt.Errorf("list: scan entries: %w", err)
	}
	if read < pageSize {
		// 最后一页：告诉调用方停下。
		return n, 0, nil
	}
	return n, lastID, nil
}

// addTo 把一行加进 snap 对应类型的过滤器。维度、类型或值不合法的行（不该有）跳过。
func addTo(snap *snapshot, buf *[2 + MaxValueLen]byte, d Dim, value string, t Type) bool {
	if !d.valid() || !t.valid() || value == "" || len(value) > MaxValueLen {
		return false
	}
	snap.filter(t).Add(encodeKey(buf, d, value))
	return true
}

// changedRow 是增量同步读到的一行。
type changedRow struct {
	id        int64
	key       cacheKey
	typ       Type
	active    bool
	updatedAt time.Time
}

// pollLocked 做一次增量同步。调用方持有 syncMu。
//
// # 为什么游标要往回留 Overlap
//
// updated_at 是语句执行时的时间，而行要等事务提交才看得见。一个早开始、晚提交的事务 A 写的行 R，
// updated_at 是 t1；A 还没提交时另一个事务写了行 S（updated_at 是 t2 > t1）并先提交了。
// 这时的增量读到 S 而看不到 R；如果游标直接推到 t2，A 提交之后 R 的 updated_at = t1 < t2，永远读不到，
// 要等下一次全量重建才进过滤器（新上黑名单的人最多晚 5 分钟生效）。
//
// 所以游标只推到“这一轮开始时库的时间减 Overlap”：提交得比开始晚不超过 Overlap 的事务都能被下一次读到。
// 代价是最近 Overlap 这段的行每一轮都再读一遍：加进过滤器是幂等的（置过的位再置一次），
// 从确认缓存里再删一次也没有坏处，只是一行刚写进来的头 Overlap 这段时间里它的确认多查几次库。
// 名单的写入是单条语句（Put、Remove），事务的长度是毫秒级，5 秒的余量很宽。更长的事务会漏，下一次重建补上。
//
// 游标跟着库的时间走，不跟着“读到的最大 updated_at”走：跟着后者的话，没有新写入时游标停在最后一批的前面，
// 那一批行每秒被重读一遍、它们的确认缓存每秒被清一遍，一直到下一次有写入为止。
// 时间取库的（和 updated_at 是同一个钟），取在读之前：读的过程中提交的行，下一轮还在回看的范围里。
func (l *Lists) pollLocked(ctx context.Context) error {
	start, err := l.dbNow(ctx)
	if err != nil {
		pollRounds.Add(ctx, 1, resultError)
		return err
	}
	cursor := l.cursor
	var (
		afterTime time.Time
		afterID   int64
		total     int
		buf       [2 + MaxValueLen]byte
	)
	for {
		rows, err := l.readChanged(ctx, cursor, afterTime, afterID)
		if err != nil {
			pollRounds.Add(ctx, 1, resultError)
			return err
		}
		snap := l.snap.Load()
		keys := make([]cacheKey, 0, len(rows))
		for _, r := range rows {
			if r.active {
				addTo(snap, &buf, r.key.dim, r.key.value, r.typ)
			}
			keys = append(keys, r.key)
		}
		// 先加过滤器再删缓存：删掉之后来的确认一定能在过滤器里测到新键。
		l.cache.invalidate(keys)
		total += len(rows)
		if len(rows) < pageSize {
			break
		}
		last := rows[len(rows)-1]
		afterTime, afterID = last.updatedAt, last.id
	}
	if next := start.Add(-l.overlap); next.After(l.cursor) {
		l.cursor = next
	}
	l.lastSync.Store(l.now().UnixNano())
	pollRounds.Add(ctx, 1, resultOK)
	if total > 0 {
		l.logger.DebugContext(ctx, "risk lists polled", "rows", total)
	}
	return nil
}

// readChanged 读一页 updated_at >= cursor 的行，按 (updated_at, id) 排序。afterTime 非零时只读排在
// (afterTime, afterID) 之后的（翻页）。走 idx_updated (updated_at, id)。
func (l *Lists) readChanged(ctx context.Context, cursor, afterTime time.Time, afterID int64) ([]changedRow, error) {
	qctx, cancel := context.WithTimeout(ctx, syncQueryTimeout)
	defer cancel()
	const cols = `SELECT id, dim, value, list_type, status, updated_at FROM list_entry `
	var (
		q    string
		args []any
	)
	if afterTime.IsZero() {
		q = cols + `WHERE updated_at >= ? ORDER BY updated_at, id LIMIT ?`
		args = []any{cursor, pageSize}
	} else {
		q = cols + `WHERE (updated_at, id) > (?, ?) ORDER BY updated_at, id LIMIT ?`
		args = []any{afterTime, afterID, pageSize}
	}
	rows, err := l.db.QueryContext(qctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("list: read changes: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []changedRow
	for rows.Next() {
		var (
			r      changedRow
			status int8
		)
		if err := rows.Scan(&r.id, &r.key.dim, &r.key.value, &r.typ, &status, &r.updatedAt); err != nil {
			return nil, fmt.Errorf("list: scan change: %w", err)
		}
		r.active = status == statusActive
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list: read changes: %w", err)
	}
	return out, nil
}
