package storeindex

import (
	"context"
	"database/sql"
	"math"
	"strconv"
	"strings"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

// MySQLSpatial 用 stores.pos 上的空间索引（InnoDB 的 R 树）取候选：圆的外接矩形写成一个（或几个）多边形，
// MBRIntersects(多边形, pos) 让 R 树找出 MBR 和多边形的 MBR 相交的点。
//
// 下面几条是在 MySQL 9.7 上实测的（SRID 4326，地理坐标系），做法都是由它们决定的：
//
//  1. 地理坐标系里多边形的边是大圆弧（测地线），不是“纬度不变”的线。所以“四个角”围成的多边形不是经纬度上的矩形：
//     上下两条边都向极点方向鼓出去（60 到 61 度、经度跨 10 度的多边形，底边中点在 60.03 度左右）。
//     ST_Contains、ST_Intersects 按真正的多边形判断，会漏掉底边鼓出去那一条里的点（实测 60.0001 度的点不在里面）。
//     MBR 系列的函数比的是外接矩形，多边形的 MBR 把弧的鼓包也算进去，比经纬度矩形只大不小，所以只会多取、不会漏。
//  2. 能用上空间索引的：MBRContains、MBRWithin、MBRIntersects、MBRTouches 等；MBRCovers、MBRCoveredBy 即使 FORCE INDEX
//     也是全表扫描。MBRIntersects 在小表上优化器宁可全表扫描，所以要 FORCE INDEX。
//  3. 选 MBRIntersects 而不是 MBRContains：MBRContains 不含边界，恰好落在 MBR 边上的点不算。平常没有影响
//     （geo.BoundingBox 留了余量，圆里的点都严格在矩形内部），但有三处边界是躲不开的：拆块的接缝、180 度经线
//     （经度不能写成超出 [-180, 180] 的数来留余量，报错 3616）、极点（纬度到 90 为止，正好在极点上的门店只能在边上）。
//     实测 MBRContains 在这三处都漏点，MBRIntersects 都不漏。
//  4. 跨 180 度经线的多边形（顶点从东经 179.9 到西经 179.9）MySQL 按短的那一侧理解，MBR 也是跨经线的，
//     正好在 180 和 -180 上的点都在里面。所以跨经线时**不拆**成两个矩形，一个多边形就够了。
//     MBR 里 180 和 -180 是两个不同的值：以 -180 为顶点的多边形取不到存成 180 的点，反过来却取得到（MBR 被当成跨经线的），
//     所以顶点上的 -180 一律写成 180（同一条经线，见 wktLng）。
//  5. 测地线取短的那一侧，所以一条边的经度跨度不能到 180 度，否则 MySQL 会把多边形理解成另一侧的那一块。
//     宽的矩形（只在离极点很近的地方出现）按经度切成不超过 90 度的几块，用 UNION ALL 拼起来、在 Go 里去重。
//  6. 圆盖住极点时，矩形是“某个纬度到极点、全部经度”。写成一个绕极点一圈的多边形，不用索引时结果是对的，
//     **用索引时漏掉大半**（实测 2930 个点只取回 860 个，看起来是 R 树遍历时对“含极点”的 MBR 判断有问题）。
//     所以切成四块，每块是“那个纬度到 ±90 度、经度跨 90 度”的四边形（上边退化成极点），索引的结果和不用索引的一致，
//     正好在极点上的门店也取得到（第 3 条）。
//  7. 坐标轴的顺序：SRID 4326 的 WKT 规定纬度在前（'POINT(31.2 121.4)' 是北纬 31.2 度），
//     而写入时用的 POINT(经度, 纬度) 函数是经度在前（internal/store）。这里拼的是 WKT，所以纬度在前。
//     写反了不会报错（大部分经纬度两种读法都合法），只会取错地方的候选，对拍测试能抓到。
//  8. 慢：地理坐标系上 R 树的每一行都要做球面上的 MBR 计算。商圈里 3 公里（2.4 万行候选）EXPLAIN ANALYZE 显示
//     索引扫描本身 17 毫秒，加上逐行复查一共 140 毫秒，每行约 5 微秒；换成 MBRContains、ST_Intersects 都一样。
//     同样的数据放进 SRID 0（平面坐标系）的列、同一个矩形查，22 毫秒。见基准。
type MySQLSpatial struct {
	db *sql.DB
}

// NewMySQLSpatial 创建空间索引的实现。
func NewMySQLSpatial(db *sql.DB) *MySQLSpatial { return &MySQLSpatial{db: db} }

// Name 实现 Index。
func (*MySQLSpatial) Name() string { return "mysql_spatial" }

// spatialPieceDeg 是一块多边形最大的经度跨度。90 度离 180 度（测地线换边）还很远，块数又少。
const spatialPieceDeg = 90

// Nearby 实现 Index。
func (m *MySQLSpatial) Nearby(ctx context.Context, center geo.Point, radiusM float64, limit int) (Result, error) {
	query, args := spatialQuery(center, radiusM)
	candidates, err := queryCandidates(ctx, m.db, query, args...)
	if err != nil {
		return Result{}, err
	}
	if len(args) > 1 {
		// 正好在接缝上的门店两块都取到（MBRIntersects 含边界）。只有极点附近会拆块，去重的代价不在常见的路径上。
		candidates = dedupe(candidates)
	}
	return rank(center, radiusM, limit, candidates), nil
}

// spatialQuery 返回取候选的 SQL 和参数（每块多边形一个参数）。单独拿出来是为了在测试里 EXPLAIN 同一条语句。
func spatialQuery(center geo.Point, radiusM float64) (string, []any) {
	polygons := spatialPolygons(center, geo.BoundingBox(center, radiusM))
	var sb strings.Builder
	args := make([]any, 0, len(polygons))
	for i, p := range polygons {
		if i > 0 {
			sb.WriteString(" UNION ALL ")
		}
		// FORCE INDEX 的理由同 GeoHash：该走哪个索引是确定的，不让优化器按统计信息去猜。
		// 对 MBRIntersects 这一条更是必须的：表小的时候优化器宁可全表扫描（第 2 条）。
		sb.WriteString("SELECT " + candidateColumns + " FROM stores FORCE INDEX (idx_stores_pos)" +
			" WHERE MBRIntersects(ST_GeomFromText(?, 4326), pos)")
		args = append(args, p)
	}
	return sb.String(), args
}

// spatialPolygons 把外接矩形写成一个或几个 SRID 4326 的 WKT 多边形，它们的 MBR 合起来盖住整个矩形。
func spatialPolygons(center geo.Point, box geo.Box) []string {
	if box.MinLng == -180 && box.MaxLng == 180 {
		// geo.BoundingBox 只在圆盖住极点时给出全部经度：切成四块，每块从那个纬度到极点（第 6 条）。
		lat, pole := box.MinLat, 90.0
		if center.Lat < 0 {
			lat, pole = box.MaxLat, -90
		}
		out := make([]string, 0, 4)
		for west := -180.0; west < 180; west += spatialPieceDeg {
			w, e := wktLng(west), wktLng(west+spatialPieceDeg)
			out = append(out, wktPolygon([][2]float64{{lat, w}, {lat, e}, {pole, e}, {pole, w}}))
		}
		return out
	}
	width := box.MaxLng - box.MinLng
	if width < 0 {
		width += 360 // 跨 180 度经线（第 4 条）
	}
	n := max(1, int(math.Ceil(width/spatialPieceDeg)))
	out := make([]string, 0, n)
	for i := range n {
		// 接缝两边用同一个算式算出同一个数，MBRIntersects 含边界，接缝上的点两块都取得到，不用互相重叠。
		w := wktLng(box.MinLng + width*float64(i)/float64(n))
		e := wktLng(box.MinLng + width*float64(i+1)/float64(n))
		out = append(out, wktPolygon([][2]float64{{box.MinLat, w}, {box.MinLat, e}, {box.MaxLat, e}, {box.MaxLat, w}}))
	}
	return out
}

// wktLng 把经度折回 (-180, 180]：-180 写成 180（同一条经线，第 4 条），大于 180 的减 360。
func wktLng(lng float64) float64 {
	switch {
	case lng <= -180:
		return lng + 360
	case lng > 180:
		return lng - 360
	}
	return lng
}

// wktPolygon 把顶点（纬度, 经度）写成闭合的 WKT 多边形，纬度在前（第 7 条）。
// 'f' 加 -1 是能精确还原的最短写法，而且不会写成 MySQL 未必接受的指数形式。
func wktPolygon(vertices [][2]float64) string {
	var sb strings.Builder
	sb.WriteString("POLYGON((")
	for i, v := range append(vertices, vertices[0]) {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(strconv.FormatFloat(v[0], 'f', -1, 64))
		sb.WriteByte(' ')
		sb.WriteString(strconv.FormatFloat(v[1], 'f', -1, 64))
	}
	sb.WriteString("))")
	return sb.String()
}

// dedupe 去掉门店号重复的候选，保留第一次出现的。
func dedupe(candidates []Candidate) []Candidate {
	seen := make(map[int64]struct{}, len(candidates))
	out := candidates[:0]
	for _, c := range candidates {
		if _, ok := seen[c.StoreID]; ok {
			continue
		}
		seen[c.StoreID] = struct{}{}
		out = append(out, c)
	}
	return out
}
