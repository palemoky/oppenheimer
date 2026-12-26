package zone

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/palemoky/oppenheimer/pkg/worker"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

const (
	// DefaultRefreshInterval 是两次增量拉取的间隔。配送范围变更后，最多这么久（加上一次拉取的时间）
	// 各个副本的答案可能不一样（设计文档 10a 第 5 节）。
	DefaultRefreshInterval = 5 * time.Second

	// pageSize 是一次拉取的行数。启动时的全量装载也是按这个大小一页一页拉的。
	pageSize = 5000
)

// Source 是配送范围的来源，由 store.DB 实现。
type Source interface {
	ZonesAfter(ctx context.Context, after int64, limit int) ([]store.ZoneRow, error)
}

type entry struct {
	polygon  *Polygon
	version  int64
	merchant int64
}

// Cache 把全部配送范围放在内存里。Check 不做 I/O；Refresh 按变更序号增量地跟上数据库。
//
// 用一把读写锁保护一个 map。读的一方（每次下单一次）只加读锁，互相不挡；写的一方每 5 秒最多来一次，
// 一页一页地加写锁，每次持有的时间是往 map 里放几千个指针的时间。
// 没有用“整个 map 复制一份再原子地换上去”的做法：它让读完全无锁，但只要有一家门店改了范围，
// 就要复制十万个条目。读锁不是没有代价：加读锁要原子地改锁里的计数，所有的核改的是同一条缓存行，
// 核越多越慢。实测（M5，10 核，10 万个范围）一次 Check 单线程 48 纳秒，10 个核同时读时每次 85 纳秒。
// 这离进程内 p99 100 微秒的目标差三个数量级，所以不换；哪天这个数成了问题，换成原子指针加写时复制。
type Cache struct {
	src    Source
	logger *slog.Logger

	mu      sync.RWMutex
	zones   map[int64]entry
	version int64 // 已经装进来的最大的变更序号（水位）

	// refreshMu 让 Refresh 一次只跑一个：水位是“读出来、拉数据、再推进”，两个同时跑会互相覆盖。
	refreshMu sync.Mutex
	// refreshedAt 是上一次成功的 Refresh 结束的时间（Unix 纳秒），0 表示还没有成功过。
	refreshedAt atomic.Int64
	// rejected 是装载时因为不是合法的多边形而被丢掉的行数（累计）。
	rejected atomic.Int64
}

// NewCache 创建一个空的缓存。对外服务之前要先成功地 Refresh 一次（全量装载）。
func NewCache(src Source, logger *slog.Logger) *Cache {
	return &Cache{src: src, logger: logger, zones: make(map[int64]entry)}
}

// Check 判断 p 在不在门店的配送范围里。found 为 false 表示这家门店没有配送范围。
// version 是作出判断时用的那一版范围的变更序号。
func (c *Cache) Check(storeID int64, p geo.Point) (deliverable bool, version int64, found bool) {
	r, found := c.CheckStore(storeID, p)
	return r.Deliverable, r.Version, found
}

// Result 是一次配送范围判断的结果。
type Result struct {
	Deliverable bool
	// Version 是作出判断时用的那一版范围的变更序号。
	Version int64
	// MerchantID 是这家门店所属的商家；门店表里没有这家门店（只有范围）时是 0。
	// 它跟着范围一起装进来，范围不变它就不刷新：门店的商家写入后不改。
	MerchantID int64
}

// CheckStore 和 Check 一样，另外带上门店所属的商家。found 为 false 表示这家门店没有配送范围。
func (c *Cache) CheckStore(storeID int64, p geo.Point) (r Result, found bool) {
	c.mu.RLock()
	e, ok := c.zones[storeID]
	c.mu.RUnlock()
	if !ok {
		return Result{}, false
	}
	// 多边形创建后不再改变，出了锁再算。
	return Result{Deliverable: e.polygon.Contains(p), Version: e.version, MerchantID: e.merchant}, true
}

// Vertices 返回门店现在的配送范围的顶点（首尾不重复），没有配送范围时返回 nil。给运维地图画图用（ADR-0085），不做 I/O。
//
// 返回的是副本，调用方可以随便改：缓存里的多边形正被 Check 不加锁地读着，不能把它自己的切片交出去。
func (c *Cache) Vertices(storeID int64) []geo.Point {
	c.mu.RLock()
	e, ok := c.zones[storeID]
	c.mu.RUnlock()
	if !ok {
		return nil
	}
	// 多边形创建后不再改变，出了锁再复制。
	return e.polygon.Vertices()
}

// Refresh 把数据库里比水位新的配送范围全部装进来。启动时水位是 0，装的就是全量。
//
// 中途失败时已经装进来的那几页留着，水位停在最后一页的末尾，下一次从那里接着拉：
// 每一页都是按序号排好的一段，装进一页就可以推进到这一页的末尾。
func (c *Cache) Refresh(ctx context.Context) error {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()

	c.mu.RLock()
	after := c.version
	c.mu.RUnlock()

	loaded := 0
	for {
		rows, err := c.src.ZonesAfter(ctx, after, pageSize)
		if err != nil {
			return fmt.Errorf("refresh delivery zones after version %d: %w", after, err)
		}
		if len(rows) == 0 {
			break
		}
		// 校验和建多边形在锁外面做：自相交的检查是平方的，不能挡着读。
		entries := make([]entry, len(rows))
		for i, row := range rows {
			polygon, err := NewPolygon(row.Vertices)
			if err != nil {
				// 写入的一方入库前校验过，走到这里是有人绕过它直接改了表。这一行不能用，
				// 而且这家门店原来的范围也要拿掉（见下面）。水位照样推进，否则会永远卡在这一行上。
				c.rejected.Add(1)
				c.logger.ErrorContext(ctx, "delivery zone in the database is not a valid polygon, dropped",
					"store_id", row.StoreID, "version", row.Version, "error", err)
				continue
			}
			entries[i] = entry{polygon: polygon, version: row.Version, merchant: row.MerchantID}
		}

		c.mu.Lock()
		for i, row := range rows {
			if entries[i].polygon == nil {
				// 宁可答“这家门店没有配送范围”（下单被拒），也不拿一个数据库里已经不存在的旧范围接着接单。
				delete(c.zones, row.StoreID)
				continue
			}
			c.zones[row.StoreID] = entries[i]
		}
		after = rows[len(rows)-1].Version
		c.version = after
		c.mu.Unlock()

		loaded += len(rows)
		if len(rows) < pageSize {
			break
		}
	}
	c.refreshedAt.Store(time.Now().UnixNano())
	if loaded > 0 {
		c.logger.InfoContext(ctx, "delivery zones refreshed", "loaded", loaded, "version", after)
	}
	return nil
}

// Stats 是缓存当前的状态，给指标和日志用。
type Stats struct {
	// Zones 是内存里的配送范围个数。
	Zones int
	// Version 是水位：已经装进来的最大的变更序号。
	Version int64
	// RefreshedAt 是上一次成功刷新的时间，零值表示还没有成功过。
	RefreshedAt time.Time
	// Rejected 是累计丢掉的不合法的行数。
	Rejected int64
}

// Stats 返回当前的状态。
func (c *Cache) Stats() Stats {
	c.mu.RLock()
	s := Stats{Zones: len(c.zones), Version: c.version}
	c.mu.RUnlock()
	if ns := c.refreshedAt.Load(); ns != 0 {
		s.RefreshedAt = time.Unix(0, ns)
	}
	s.Rejected = c.rejected.Load()
	return s
}

// Loop 返回定时刷新的后台任务。每个实例各跑一个（各自的内存各自刷新），不用 leader 锁。
//
// 一轮失败只是这 5 秒没有跟上：worker.Loop 记下错误，下一轮接着从水位拉。期间 Check 用的是旧的范围，
// 旧了多久看 Stats().RefreshedAt。
func (c *Cache) Loop(interval time.Duration) (*worker.Loop, error) {
	return worker.New(worker.Config{
		Name:     "zone-refresh",
		Interval: interval,
		Logger:   c.logger,
	}, c.Refresh)
}
