package storeindex

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/uber/h3-go/v4"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

// H3 用 stores.h3_cell（分辨率 9 的格子）取候选。
//
// 一次查询分三步：
//
//  1. 在分辨率 9 上取圆心格子周围 k 圈的格子（GridDisk），k 取到能证明盖住整个圆的最小值（见 h3Cover）。
//  2. 把这些格子压缩（CompactCells）：7 个兄弟都在的换成父格子，一直往上并。圆的内部变成少数几个粗格子，
//     只有边缘还是 9 级的小格子。
//  3. 每个格子是 h3_cell 上的一段连续的范围（见 h3Range），相邻的范围合并，每段一条 SELECT，UNION ALL 拼起来查。
//
// 为什么不“按半径选一个粗的分辨率，在那个分辨率上 GridDisk”：H3 的父子关系不是几何上的包含。
// 一个格子的 7 个子格子拼起来不是它自己，而是一个边缘锯齿状、略微转了一个角度的“雪花”。
// 所以一个点在几何上落在 7 级的格子 P 里，它所在的 9 级格子的 7 级祖先却可能是 P 的邻居。
// 实测随机的 20 万个点，每一级（0 到 8）都有 6% 到 7% 是这样。
// 在粗的分辨率上证明了“这几个格子盖住了圆”，换成 h3_cell 上的范围以后查的是“祖先是这几个格子的 9 级格子”，
// 两者不是同一块地方，圆边上的门店会漏。在表里存的那一级（9 级）上做覆盖再往上压缩，查的范围和证明的范围是同一个集合。
// 代价是 10 公里的半径要在 9 级上展开五千多个格子再压缩，实测两三百微秒（纯 Go 的库，没有 cgo）。
type H3 struct {
	db *sql.DB
}

// NewH3 创建 H3 的实现。
func NewH3(db *sql.DB) *H3 { return &H3{db: db} }

// Name 实现 Index。
func (*H3) Name() string { return "h3" }

// Nearby 实现 Index。
func (h *H3) Nearby(ctx context.Context, center geo.Point, radiusM float64, limit int) (Result, error) {
	query, args, err := h3Query(center, radiusM)
	if err != nil {
		return Result{}, err
	}
	candidates, err := queryCandidates(ctx, h.db, query, args...)
	if err != nil {
		return Result{}, err
	}
	return rank(center, radiusM, limit, candidates), nil
}

// h3Query 返回取候选的 SQL 和参数。单独拿出来是为了在测试里 EXPLAIN 同一条语句。
func h3Query(center geo.Point, radiusM float64) (string, []any, error) {
	cells, err := h3Cover(center, radiusM)
	if err != nil {
		return "", nil, err
	}
	ranges, err := h3Ranges(cells)
	if err != nil {
		return "", nil, err
	}
	// 每段范围一条 SELECT，用 UNION ALL 拼起来，而不是一条 SELECT 里 OR 上几百个 BETWEEN。
	// 两种写法走的是同一个索引的同一批范围，差别在每一行的复查：OR 的写法对扫到的每一行都要把整个 OR 再算一遍
	// （索引条件下推，计划里的 with index condition），几百个条件乘几万行；UNION ALL 的每一条只复查自己的一个 BETWEEN。
	// 实测商圈里 10 公里（175 段、3.7 万行）：OR 106 毫秒，关掉下推（NO_ICP）165 毫秒，UNION ALL 42 毫秒；
	// 3 公里（57 段）差得少，16 对 13 毫秒。把范围放进 VALUES 再 JOIN 也试过，53 毫秒。
	//
	// FORCE INDEX 的理由同 GeoHash。idx_stores_h3_cell 和 geohash 的覆盖索引一样带着坐标和商家号，不回表。
	// （第一轮基准时它只有 h3_cell 一列，H3 的数和回表的 GeoHash 几乎一样；补上之后的数见 ADR-0046。）
	const part = "SELECT " + candidateColumns + " FROM stores FORCE INDEX (idx_stores_h3_cell) WHERE "
	var sb strings.Builder
	args := make([]any, 0, 2*len(ranges))
	for i, r := range ranges {
		if i > 0 {
			sb.WriteString(" UNION ALL ")
		}
		sb.WriteString(part)
		// h3_cell 是 BIGINT UNSIGNED，直接传 uint64（驱动支持）。
		if r.lo == r.hi {
			sb.WriteString("h3_cell = ?")
			args = append(args, r.lo)
		} else {
			sb.WriteString("h3_cell BETWEEN ? AND ?")
			args = append(args, r.lo, r.hi)
		}
	}
	return sb.String(), args, nil
}

// h3Cover 返回分辨率 store.H3Resolution 上的一组格子，圆里的每个点都落在其中某个格子里。
//
// 不能用“平均边长”直接算 k：同一个分辨率的六边形，面积在全球范围内差一倍左右，还有 12 个五边形，
// 按平均值算出来的 k 在格子偏大的地方是够的，在偏小的地方就会少一圈。这里不靠估算，而是对每个 k 做一次检查：
//
// 设 D 是到圆心格子的网格距离不超过 k 的格子。如果第 k+1 圈（距离恰好是 k+1）的每个格子都和圆不相交，那么圆在 D 里。
// 证明：假设圆里有一点 p 不在 D 里。圆心 c 和 p 之间的大圆弧整段都在圆里（半径不到半个地球的球冠是凸的）。
// 这段弧从 D 里出发、最后到了 D 外，离开 D 的那一刻进入一个不在 D 里、但和 D 里某个格子相邻的格子。
// H3 里有公共点的两个格子一定有公共边（每个顶点恰好是三个格子的公共顶点，三个两两相邻），所以它是 D 的邻居，
// 网格距离是 k+1，在第 k+1 圈里，而且和圆相交（弧上那一点在圆里），和假设矛盾。
//
// “格子和圆不相交”的判断：格子的边在 H3 的投影（每个二十面体面上的心射投影）里是直线，对应球面上的大圆弧；
// 从格子中心到格子里各点的距离，最大值在边界上取到，而到一段短的大圆弧上各点的距离在端点上最大，所以格子整个
// 落在“以格子中心为圆心、到最远顶点的距离为半径”的圆里（跨二十面体棱的格子，CellToBoundary 会多给几个顶点，
// 同样成立）。于是 圆心到格子中心的距离 减去 这个半径 大于 R，格子就在圆外（三角不等式）。这个判断偏保守：
// 少数其实不相交的格子会被当成相交，代价只是 k 多一圈。
//
// k 从一个偏小的估计开始往上试，第一个通过检查的就用。五边形附近 GridDiskDistances 自己会退回到逐格的广度优先遍历，
// 上面的证明只用到“网格距离”，对五边形同样成立。
func h3Cover(center geo.Point, radiusM float64) ([]h3.Cell, error) {
	origin, err := store.H3Cell(center)
	if err != nil {
		return nil, err
	}
	rho, err := h3Circumradius(origin)
	if err != nil {
		return nil, err
	}
	// 正六边形的外接圆半径是 e 时，第 j 圈离中心最近的格子中心在 1.5·j·e 处，真正需要的 j 大约是 (R+2e)/(1.5e)。
	// 从 R/(1.5e) 开始（总是偏小一点）往上试，多数查询试一两次。
	j := max(1, int(radiusM/(1.5*rho)))
	// 允许的最大圈数。10 公里的半径在 9 级上大约是 40 圈；比它大得多说明上面的推理出了问题，不要无限地试下去。
	const maxRing = 1000
	for j <= maxRing {
		hi := j + 3
		rings, err := origin.GridDiskDistances(hi)
		if err != nil {
			return nil, fmt.Errorf("h3 grid disk of %v, k %d: %w", origin, hi, err)
		}
		for ; j <= hi && j < len(rings); j++ {
			outside, err := h3RingOutside(rings[j], center, radiusM)
			if err != nil {
				return nil, err
			}
			if outside {
				var cells []h3.Cell
				for _, ring := range rings[:j] {
					cells = append(cells, ring...)
				}
				return cells, nil
			}
		}
	}
	return nil, fmt.Errorf("h3 cover of %+v radius %v m: no ring up to %d is outside the circle", center, radiusM, maxRing)
}

// h3RingOutside 报告一圈格子是不是都和圆不相交（判断方法见 h3Cover）。
func h3RingOutside(ring []h3.Cell, center geo.Point, radiusM float64) (bool, error) {
	// 往保守的方向留一点余量：坐标的误差在 1e-12 度（不到 1 微米）这一级，1 厘米绰绰有余。
	limit := radiusM*(1+1e-9) + 0.01
	for _, c := range ring {
		ll, err := c.LatLng()
		if err != nil {
			return false, fmt.Errorf("h3 center of %v: %w", c, err)
		}
		d := geo.Haversine(center, geo.Point{Lat: ll.Lat, Lng: ll.Lng})
		// 每个格子都算自己的外接圆半径，不用一个“全局最大的格子有多大”的常数挡掉远处的格子：
		// H3 不给这个数，自己估的常数错了就是漏。一圈最多两百多个格子，全算也只要几十微秒。
		rho, err := h3Circumradius(c)
		if err != nil {
			return false, err
		}
		if d-rho <= limit {
			return false, nil
		}
	}
	return true, nil
}

// h3Circumradius 返回格子中心到它最远的顶点的距离，米。
func h3Circumradius(c h3.Cell) (float64, error) {
	ll, err := c.LatLng()
	if err != nil {
		return 0, fmt.Errorf("h3 center of %v: %w", c, err)
	}
	boundary, err := c.Boundary()
	if err != nil {
		return 0, fmt.Errorf("h3 boundary of %v: %w", c, err)
	}
	if len(boundary) == 0 {
		return 0, errors.New("h3 boundary: no vertices")
	}
	centerPt := geo.Point{Lat: ll.Lat, Lng: ll.Lng}
	rho := 0.0
	for _, v := range boundary {
		rho = max(rho, geo.Haversine(centerPt, geo.Point{Lat: v.Lat, Lng: v.Lng}))
	}
	return rho, nil
}

// h3Span 是 h3_cell 上的一段闭区间。
type h3Span struct{ lo, hi uint64 }

// H3 编号的位布局（从高到低）：1 位保留、4 位模式、3 位保留、4 位分辨率、7 位基础格子，然后是 15 个 3 位的数字，
// 第 i 个数字说明第 i 级在第 i-1 级的哪个子格子（0 到 6），分辨率以下的数字全是 7（二进制 111）。
const (
	h3ResShift  = 52
	h3ResMask   = uint64(0xF) << h3ResShift
	h3DigitBits = 3
	h3DigitMask = uint64(7)
	h3MaxDigit  = 6
	h3BaseShift = 45
)

// h3DigitShift 返回第 i 级的数字在编号里的位置。
func h3DigitShift(i int) uint { return uint((h3.MaxResolution - i) * h3DigitBits) }

// h3Range 返回格子 c（分辨率 r ≤ 9）的全部 9 级子孙在编号上的范围。
//
// 猜想“同一个父格子的 9 级子孙编号连续”成立，理由在位布局上：c 的 9 级子孙和 c 的分辨率字段不同（都是 9），
// 但基础格子和第 1 到 r 个数字相同；第 r+1 到 9 个数字各取 0 到 6；第 10 到 15 个数字都是 7。
// 分辨率字段在数字的上面，所以它们共享编号的高位，只在低位上不同：最小的是第 r+1 到 9 位全取 0，最大的是全取 6。
// 反过来，这个区间里的整数如果是一个合法的 9 级编号，它的高位就和 c 的子孙相同，一定是 c 的子孙；
// 不合法的编号（某一位是 7、或者五边形删掉的那几个）不会出现在 h3_cell 里。所以 BETWEEN lo AND hi 不多也不少，
// 不需要把父格子展开成子格子写 IN。h3-go 的 CompactCells 也依赖同一个性质（文档：排序后每个父格子的子格子是连续的一段）。
// 测试里对照 Children 核对过。
func h3Range(c h3.Cell) (h3Span, error) {
	r := c.Resolution()
	if r > store.H3Resolution {
		return h3Span{}, fmt.Errorf("h3 range: cell %v has resolution %d, finer than the column's %d", c, r, store.H3Resolution)
	}
	// H3 编号的最高位是保留位、恒为 0，h3.Cell（int64）转成 uint64 不会变号。
	lo := uint64(c)&^h3ResMask | uint64(store.H3Resolution)<<h3ResShift //nolint:gosec // 见上一行
	hi := lo
	for i := r + 1; i <= store.H3Resolution; i++ {
		s := h3DigitShift(i)
		lo &^= h3DigitMask << s
		hi = hi&^(h3DigitMask<<s) | uint64(h3MaxDigit)<<s
	}
	return h3Span{lo: lo, hi: hi}, nil
}

// h3Next 返回编号上紧接着 x（一个合法的 9 级编号）的下一个“形式上合法”的 9 级编号：
// 像里程表一样，从第 9 位往前找第一个不是 6 的数字加 1，后面的数字归 0；全是 6 就进到下一个基础格子。
// x 和它之间的整数都不是合法的 9 级编号（中间的数要么某一位是 7，要么第 10 到 15 位不全是 7），
// 所以 [a, x] 和 [h3Next(x), b] 可以合成 [a, b]，不会多查任何门店。
func h3Next(x uint64) uint64 {
	for i := store.H3Resolution; i >= 1; i-- {
		s := h3DigitShift(i)
		if d := x >> s & h3DigitMask; d < h3MaxDigit {
			return x&^(h3DigitMask<<s) | (d+1)<<s
		}
		x &^= h3DigitMask << s
	}
	return x + 1<<h3BaseShift
}

// h3Ranges 把一组 9 级格子压缩、换成 h3_cell 上的范围，排好序并合并相邻的。
func h3Ranges(cells []h3.Cell) ([]h3Span, error) {
	compact, err := h3.CompactCells(cells)
	if err != nil {
		return nil, fmt.Errorf("h3 compact %d cells: %w", len(cells), err)
	}
	spans := make([]h3Span, 0, len(compact))
	for _, c := range compact {
		s, err := h3Range(c)
		if err != nil {
			return nil, err
		}
		spans = append(spans, s)
	}
	slices.SortFunc(spans, func(a, b h3Span) int { return cmp.Compare(a.lo, b.lo) })
	// 一圈格子压缩后，边缘上同一个父格子里剩下的几个兄弟往往编号相邻（例如第 9 位是 2、3、4 的三个），合成一段。
	// 10 公里的圆实测压缩后约 390 个格子，合并成 190 段，UNION ALL 的子查询少一半。
	out := spans[:0]
	for _, s := range spans {
		if n := len(out); n > 0 && (h3Next(out[n-1].hi) == s.lo || s.lo <= out[n-1].hi) {
			out[n-1].hi = max(out[n-1].hi, s.hi)
			continue
		}
		out = append(out, s)
	}
	return out, nil
}
