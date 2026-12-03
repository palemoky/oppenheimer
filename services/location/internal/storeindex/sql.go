package storeindex

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

// candidateColumns 是每种 SQL 实现取候选时读的列，顺序和 queryCandidates 里的 Scan 一致。
const candidateColumns = "id, merchant_id, lat, lng"

// queryCandidates 执行一条取候选的查询，把结果读成 Candidate。给 MySQL 上的几种实现公用。
func queryCandidates(ctx context.Context, db *sql.DB, query string, args ...any) ([]Candidate, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query candidates: %w", err)
	}
	defer rows.Close()
	var out []Candidate
	for rows.Next() {
		var c Candidate
		if err := rows.Scan(&c.StoreID, &c.MerchantID, &c.Pos.Lat, &c.Pos.Lng); err != nil {
			return nil, fmt.Errorf("scan candidate: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read candidates: %w", err)
	}
	return out, nil
}

// Scan 是全表扫描：每家门店都取出来算一次距离。它没有“候选集盖不住圆”的可能，所以是对拍的基准。
// 不对外服务。
type Scan struct {
	db *sql.DB
}

// NewScan 创建全表扫描的实现。
func NewScan(db *sql.DB) *Scan { return &Scan{db: db} }

// Name 实现 Index。
func (*Scan) Name() string { return "scan" }

// Nearby 实现 Index。
func (s *Scan) Nearby(ctx context.Context, center geo.Point, radiusM float64, limit int) (Result, error) {
	candidates, err := queryCandidates(ctx, s.db, "SELECT "+candidateColumns+" FROM stores")
	if err != nil {
		return Result{}, err
	}
	return rank(center, radiusM, limit, candidates), nil
}

// GeoHash 用 stores.geohash 上的前缀查询取候选。主实现（ADR-0046）。
//
// 一次取候选：按半径和纬度选前缀的长度，取圆心的格子和周围的格子（geo.Cover），
// 每个格子是索引上的一段连续的范围（geohash LIKE 'wtw3g%'），几段用 OR 连起来，MySQL 在同一个索引上依次扫这几段。
//
// **由近到远，够了就停。** 调用方要的是最近的 limit 家，不是圆里的全部。商圈中心 10 公里的圆里有三万多家门店，
// 一次把它们全取出来、算距离、排序，最后只留 20 家，12 毫秒几乎全花在用不上的行上（基准量过，换哪种索引都一样，
// 因为那些门店确实在圆里）。所以先用一个小半径查，不够再把半径翻倍，直到够了或者到了调用方给的半径：
//
//   - 为什么“够了”就可以停：用半径 r 查的时候，候选盖住了整个半径 r 的圆，所以离圆心不超过 r 的门店一家不落。
//     其中已经有 limit 家，那么最近的 limit 家就在它们里面：圆外的门店都比它们远。结果和一次查满整个半径完全相同
//     （对拍测试对的就是这一条），只是少取了很多行。
//   - 为什么翻倍：每一轮的圆包含上一轮的，里面的门店会被重新取一遍。半径翻倍时面积是 4 倍，
//     前面各轮加起来不到最后一轮的三分之一，浪费是有上限的。每轮只加一点的话，轮数多、重复取的也多。
//   - 代价在稀疏的地方：圆里本来就不到 limit 家时，要一轮一轮扩到最大半径才知道，比一次查满多几次往返
//     （10 公里最多 8 轮）。每一轮在稀疏的地方只取到几行到几百行，所以多出来的主要是往返的时间。
type GeoHash struct {
	db      *sql.DB
	name    string
	index   string
	cover   func(center geo.Point, radiusM float64, maxPrecision int) []string
	oneShot bool
}

// firstRadiusM 是由近到远的第一轮用的半径。100 米在中低纬度选中的是 7 位的格子（约 150 米见方；
// 200 米就要退到 6 位，1.2 公里乘 0.6 公里，商圈里一格上千家）。商圈里 100 米以内就有几十家，一轮结束；郊区多扩几轮。
const firstRadiusM = 100

// GeoHashOption 调整 GeoHash 的做法。只有基准用得到：对外服务的用默认的。
type GeoHashOption func(*GeoHash)

// WithOneShot 不做由近到远，一次查满整个半径。量“够了就停”省了多少，也是和别的索引（都是一次查满）公平比较的那一档。
func WithOneShot() GeoHashOption {
	return func(g *GeoHash) {
		g.oneShot = true
		g.name += "_oneshot"
	}
}

// WithPlainIndex 改用只有 geohash 一列的索引（每个候选回表一次）。量覆盖索引省了多少。
func WithPlainIndex() GeoHashOption {
	return func(g *GeoHash) {
		g.index = "idx_stores_geohash"
		g.name += "_plain_index"
	}
}

// WithoutPruning 总是查满 9 个格子，不去掉和圆不相交的。量 geo.Cover 的那一步省了多少。
func WithoutPruning() GeoHashOption {
	return func(g *GeoHash) {
		g.cover = geo.CoverUnpruned
		g.name += "_9cells"
	}
}

// NewGeoHash 创建 GeoHash 前缀的实现。
func NewGeoHash(db *sql.DB, opts ...GeoHashOption) *GeoHash {
	g := &GeoHash{db: db, name: "geohash", index: "idx_stores_geohash_cover", cover: geo.Cover}
	for _, opt := range opts {
		opt(g)
	}
	return g
}

// Name 实现 Index。
func (g *GeoHash) Name() string { return g.name }

// Nearby 实现 Index。Result.Candidates 是各轮取出的行数的总和。
func (g *GeoHash) Nearby(ctx context.Context, center geo.Point, radiusM float64, limit int) (Result, error) {
	r := radiusM
	if !g.oneShot {
		r = min(firstRadiusM, radiusM)
	}
	fetched := 0
	for {
		candidates, err := g.candidates(ctx, center, r)
		if err != nil {
			return Result{}, err
		}
		fetched += len(candidates)
		// 按这一轮的半径过滤，不是按调用方的半径：这一轮的候选只保证盖住半径 r 的圆，
		// r 以外的门店有的取到了、有的没取到，拿它们排名会把更近的漏掉。
		res := rank(center, r, limit, candidates)
		if len(res.Hits) >= limit || r >= radiusM {
			res.Candidates = fetched
			return res, nil
		}
		r = min(2*r, radiusM)
	}
}

// candidates 取出盖住半径 radiusM 的圆的全部候选。
func (g *GeoHash) candidates(ctx context.Context, center geo.Point, radiusM float64) ([]Candidate, error) {
	prefixes := g.cover(center, radiusM, store.GeoHashPrecision)

	var sb strings.Builder
	// FORCE INDEX：这条查询该走哪个索引是确定的，不留给优化器按统计信息去猜。
	// 统计信息过时（刚灌完数据、还没有 ANALYZE）时，它在商圈里会估错行数、改成全表扫描，延迟翻几倍，
	// 而且只在最忙的那几个格子上发生，很难复现。
	sb.WriteString("SELECT " + candidateColumns + " FROM stores FORCE INDEX (" + g.index + ")")
	args := make([]any, 0, len(prefixes))
	for i, p := range prefixes {
		if p == "" {
			// 圆盖住了极点，没有哪个长度的格子够用，只能全部取出来（geo.PrecisionFor 返回 0 的情况）。
			// 这时 Cover 只返回这一个空前缀。
			break
		}
		if i == 0 {
			sb.WriteString(" WHERE ")
		} else {
			sb.WriteString(" OR ")
		}
		// 前缀只由 GeoHash 的 32 个字符组成，里面没有 LIKE 的通配符（% 和 _），不用转义。
		sb.WriteString("geohash LIKE ?")
		args = append(args, p+"%")
	}
	return queryCandidates(ctx, g.db, sb.String(), args...)
}
