package storeindex

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

// PostGIS 用 Postgres 加 PostGIS 的 geography 列和它上面的 GiST 索引取候选。只是对比（ADR-0046 的“实测”最后一段），
// 主实现不换；门店另存一份在 Postgres 里，和 Redis GEO 一样由 Load 灌进去。
//
// 下面几条是在 Postgres 19.0、PostGIS 3.7.0 上实测或查证的，做法由它们决定：
//
//  1. geography 的距离默认按 WGS84 椭球算（ST_Distance、ST_DWithin 不给第四个参数时），和这里的球面公式不是一回事：
//     上海附近东西方向椭球的距离是球面的 1.0020 倍，南北方向是 0.9971 倍（实测 7.6 公里的两段差 15 米和 26 米）。
//     整个椭球上两者之比在 0.9944（赤道的南北方向）到 1.0045（极点附近）之间。所以按椭球圈范围时，
//     “半径放大千分之一”盖不住圆，要放大千分之五（WithSpheroid）。
//  2. 第四个参数 use_spheroid 给 false 时按球面算，球的半径是椭球的平均半径 (2a+b)/3 = 6371008.77 米，
//     和 geo.EarthRadiusM（6371008.8）只差 5e-9。默认用球面：和别的实现同一个口径，放大千分之一就够。
//  3. geography 上的 `<->`（KNN 的距离）总是按球面算，不管 use_spheroid（实测和 ST_Distance(a, b, false) 逐位相同）。
//     GiST 索引能按它的顺序直接吐出最近的行（ORDER BY pos <-> 点 LIMIT n），不用先取出圆里的全部再排序。
//  4. 取最近的 limit 个不能直接 LIMIT limit 然后在进程里排：PostGIS 的距离和 geo.Haversine 不逐位相同，
//     第 limit 个附近距离几乎相等的两家（或者坐标相同的两家，对拍的数据里就有）谁排在前面不一定，截断的地方会对不上。
//     所以分两步，在一条语句里：先用 KNN 取最近的 limit 个，记下第 limit 个的距离 dk；再用 ST_DWithin 把
//     dk 放大一点（不超过查询半径）的圆里的全部取出来当候选。真正的前 limit 个的 haversine 距离不超过 dk 的
//     （1+误差）倍，一定都在里面；距离相同的也一个不漏。不够 limit 个时圆里的全部就是答案，第二步按整个半径取。
//  5. GiST 上的 geography 不能只读索引（索引里存的是有损的外接框，opclass 不支持 fetch），每个候选都要回表。
//     这一点和 MySQL 的 R 树一样（它也要回聚簇索引），和 GeoHash、H3 的覆盖索引不一样。
//  6. 经度 180 和 -180、极点、跨 180 度经线都不用特别处理：geography 的 GiST 索引用的是地心三维坐标的外接框，
//     没有经纬度的接缝。对拍的极点数据集直接跑。
//  7. 第一步“ST_DWithin 加 ORDER BY <-> LIMIT”的计划不稳定：优化器把 ST_DWithin 的行数估得极小（商圈中心 10 公里
//     估 10 行，实际 3.4 万行），按参数值定的计划（custom plan）选“位图扫描取出圆里的全部、再排前 limit 个”，13 毫秒；
//     同一条预备语句执行 5 次后换成不看参数值的通用计划（generic plan），走 KNN 的顺序扫描，0.4 毫秒。
//     pgx 默认缓存预备语句，所以基准里前几次慢、后面快；换成不缓存预备语句的连接方式（简单协议、事务模式的连接池）就一直慢。
//     第一步不加 ST_DWithin 时只有 KNN 一条路，两种计划都是 0.4 毫秒，郊区也只慢约 0.02 毫秒。
//     所以默认的第一步只用 KNN；先圈范围的写法留作对比（WithRangeFirst）。
type PostGIS struct {
	pool     *pgxpool.Pool
	name     string
	mode     postgisMode
	spheroid bool
}

type postgisMode int

const (
	// postgisKNNOnly 是默认的：第一步只用 KNN 取最近的 limit 个（第 4 条），不先圈范围（第 7 条），
	// 对应 GeoHash 主实现的“由近到远”。
	postgisKNNOnly postgisMode = iota
	// postgisRangeFirst 第一步先用 ST_DWithin 圈范围再 KNN。计划不稳定（第 7 条），只做对比。
	postgisRangeFirst
	// postgisOneShot 一次取出圆里的全部，对应 MySQL 空间索引和一次查满的 GeoHash。
	postgisOneShot
)

// PostGISOption 调整 PostGIS 的做法。只有基准和对拍用得到。
type PostGISOption func(*PostGIS)

// WithPostGISOneShot 不用 KNN，一次取出圆里的全部门店。和 MySQL 空间索引是同一个问题，比它们才公平。
func WithPostGISOneShot() PostGISOption {
	return func(p *PostGIS) {
		p.mode = postgisOneShot
		p.name += "_oneshot"
	}
}

// WithRangeFirst 第一步的 KNN 前面加上 ST_DWithin 的条件。量“先圈范围”有没有用：
// 稀疏的地方最近的 limit 个可能在半径外很远，只用 KNN 要一直走到凑够为止。代价是计划不稳定（第 7 条）。
func WithRangeFirst() PostGISOption {
	return func(p *PostGIS) {
		p.mode = postgisRangeFirst
		p.name += "_range"
	}
}

// WithSpheroid 圈范围时按椭球算（ST_DWithin 的默认），半径放大千分之五（第 1 条）。量椭球比球面贵多少。
func WithSpheroid() PostGISOption {
	return func(p *PostGIS) {
		p.spheroid = true
		p.name += "_spheroid"
	}
}

// NewPostGIS 创建 PostGIS 的实现。库里要先建好 postgis 扩展，门店要先用 Load 装进去。
func NewPostGIS(pool *pgxpool.Pool, opts ...PostGISOption) *PostGIS {
	p := &PostGIS{pool: pool, name: "postgis", mode: postgisKNNOnly}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// Name 实现 Index。
func (p *PostGIS) Name() string { return p.name }

// postgisSchema 是 Postgres 里的门店表。只有对比实现用它，所以不进 MySQL 的迁移，由 Load 建。
//
// pos 是由 lat、lng 生成的列：写入只给经纬度（COPY 的二进制格式不认识 geography 类型），两份坐标也不会不一致。
// 候选的坐标读的是 lat、lng 原值，不从 geography 里解出来，和别的实现取到的逐位相同。
const postgisSchema = `CREATE TABLE IF NOT EXISTS stores (
	id          bigint PRIMARY KEY,
	merchant_id bigint NOT NULL,
	lat         double precision NOT NULL,
	lng         double precision NOT NULL,
	pos         geography(Point, 4326) GENERATED ALWAYS AS (ST_SetSRID(ST_MakePoint(lng, lat), 4326)::geography) STORED
)`

// postgisIndex 在 COPY 之后建：一次建出来的 GiST 比逐行插入时维护的紧凑，是 Postgres 批量装载的常规做法。
// MySQL 那边的索引是随着分批插入建的，比索引大小时要注意这一点。
const postgisIndex = `CREATE INDEX IF NOT EXISTS idx_stores_pos ON stores USING gist (pos)`

// Load 建表、把门店用 COPY 写进去、建索引、收集统计信息。只用于空表：COPY 遇到已存在的门店号会报错，
// 装载是离线的一次性操作，不做覆盖。
func (p *PostGIS) Load(ctx context.Context, stores []store.Store) error {
	if _, err := p.pool.Exec(ctx, postgisSchema); err != nil {
		return fmt.Errorf("create postgis stores table: %w", err)
	}
	for _, s := range stores {
		if !s.Pos.Valid() {
			return fmt.Errorf("store %d: invalid position %+v", s.ID, s.Pos)
		}
	}
	n, err := p.pool.CopyFrom(ctx, pgx.Identifier{"stores"}, []string{"id", "merchant_id", "lat", "lng"},
		pgx.CopyFromSlice(len(stores), func(i int) ([]any, error) {
			s := stores[i]
			return []any{s.ID, s.MerchantID, s.Pos.Lat, s.Pos.Lng}, nil
		}))
	if err != nil {
		return fmt.Errorf("copy %d stores into postgis: %w", len(stores), err)
	}
	if n != int64(len(stores)) {
		return fmt.Errorf("copy into postgis: wrote %d of %d stores", n, len(stores))
	}
	// 不收集统计信息的话，优化器按“表很小”估算，可能不走 GiST（Postgres 没有 FORCE INDEX）。
	for _, stmt := range []string{postgisIndex, "ANALYZE stores"} {
		if _, err := p.pool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("postgis %q: %w", stmt, err)
		}
	}
	return nil
}

// 查询半径的放大倍数（第 1、2 条）。多取的候选由 rank 按 haversine 去掉，只影响候选数。
const (
	postgisSphereSlack   = 1 + 1e-3
	postgisSpheroidSlack = 1 + 5e-3
	// postgisMinCutM 加在第二步的半径上：dk 是 0（圆心正好在门店上）时乘多少倍都是 0，留 1 毫米给浮点误差。
	postgisMinCutM = 1e-3
)

// postgisCenter 是查询点。$1 是经度、$2 是纬度。ST_MakePoint 和类型转换都是 IMMUTABLE，执行时折成常量，
// 写几遍都只算一次，GiST 也能把它当作扫描的参数。
const postgisCenter = `ST_SetSRID(ST_MakePoint($1::float8, $2::float8), 4326)::geography`

// postgisQuery 返回取候选的 SQL。参数：$1 经度，$2 纬度，$3 放大后的半径（米），$4 limit，$5 放大倍数，$6 postgisMinCutM。
// 一次查满的只用前三个参数。单独拿出来是为了在测试里 EXPLAIN 同一条语句。
func (p *PostGIS) postgisQuery() string {
	within := func(radius string) string {
		return fmt.Sprintf("ST_DWithin(pos, %s, %s, %t)", postgisCenter, radius, p.spheroid)
	}
	if p.mode == postgisOneShot {
		return "SELECT " + candidateColumns + " FROM stores WHERE " + within("$3::float8")
	}
	knnWhere := ""
	if p.mode == postgisRangeFirst {
		knnWhere = " WHERE " + within("$3::float8")
	}
	// 第二步的半径放在标量子查询里：它变成执行前算好的一个参数，ST_DWithin 照样能用上索引。
	// 写成和 cut 的连接（FROM stores, cut）的话，半径是逐行的值，计划要另想办法。
	var sb strings.Builder
	sb.WriteString("WITH kth AS (SELECT pos <-> " + postgisCenter + " AS d FROM stores" + knnWhere +
		" ORDER BY pos <-> " + postgisCenter + " LIMIT $4::bigint)")
	sb.WriteString(" SELECT " + candidateColumns + " FROM stores WHERE " +
		within("(SELECT CASE WHEN count(*) < $4::bigint THEN $3::float8 ELSE least($3::float8, max(d) * $5::float8 + $6::float8) END FROM kth)"))
	return sb.String()
}

// postgisArgs 返回 postgisQuery 的参数。
func (p *PostGIS) postgisArgs(center geo.Point, radiusM float64, limit int) []any {
	slack := postgisSphereSlack
	if p.spheroid {
		slack = postgisSpheroidSlack
	}
	if p.mode == postgisOneShot {
		return []any{center.Lng, center.Lat, radiusM * slack}
	}
	return []any{center.Lng, center.Lat, radiusM * slack, int64(limit), slack, postgisMinCutM}
}

// Nearby 实现 Index。
func (p *PostGIS) Nearby(ctx context.Context, center geo.Point, radiusM float64, limit int) (Result, error) {
	rows, err := p.pool.Query(ctx, p.postgisQuery(), p.postgisArgs(center, radiusM, limit)...)
	if err != nil {
		return Result{}, fmt.Errorf("postgis query candidates: %w", err)
	}
	candidates, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Candidate, error) {
		var c Candidate
		err := row.Scan(&c.StoreID, &c.MerchantID, &c.Pos.Lat, &c.Pos.Lng)
		return c, err
	})
	if err != nil {
		return Result{}, fmt.Errorf("postgis read candidates: %w", err)
	}
	return rank(center, radiusM, limit, candidates), nil
}
