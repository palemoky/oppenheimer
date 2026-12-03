// Package zone 判断一个坐标在不在门店的配送范围里（设计文档 10a 第 5 节）。
//
// 配送范围全部放在进程内存里，判断不做任何 I/O：它要接进下单链路，下单的延迟预算里没有多一次数据库查询的位置。
package zone

import (
	"errors"
	"fmt"
	"math"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

// MaxVertices 是一个配送范围最多的顶点数。判断的开销和顶点数成正比，校验自相交是平方的；
// 人手画的范围几十个点，几百个点的多半是从别处导入的轮廓，应该先抽稀。
const MaxVertices = 256

// edgeToleranceDeg 是“点在边上”的容差，度。1e-9 度在地面上约 0.1 毫米。
//
// 落在边上算在范围内（设计定的）。严格的“在边上”在浮点数里几乎不可能成立：一条斜边的中点算出来
// 往往偏离这条边最后一位。不留容差的话，边上的点会随着舍入的方向时而在内、时而在外，
// 两个共用一条边的范围之间还会出现哪个都不算的缝。
const edgeToleranceDeg = 1e-9

// Polygon 是一个校验过的简单多边形（边不相交），创建后不再改变，可以并发读。
//
// 坐标当作平面坐标用：纬度是 y，经度是 x，边是这个平面上的直线。这和球面上的大圆弧不是一回事：
// 一条 5 公里长的东西向的边，在北纬 31 度它的中点比大圆弧偏南约 0.3 米。这是**定义**上的差别而不是误差：
// 只要画范围的工具也是把顶点用直线连起来（在地图上拖出来的多边形就是这样），两边说的就是同一个形状。
// 把经度按 cos(纬度) 缩放也没有必要：缩放是线性的，不改变点和多边形的内外关系。
type Polygon struct {
	vertices []geo.Point
	box      geo.Box
}

// NewPolygon 校验并创建多边形。顶点按顺时针或逆时针给都可以，首尾不要重复。
//
// 拒绝的情况：少于 3 个或多于 MaxVertices 个顶点；坐标不合法；相邻的顶点重合；
// 边自相交（包括两条不相邻的边碰在一起、一条边沿原路折回，所有点在一条线上也属于这种）；面积是零；
// 东西跨度超过 180 度（跨 180 度经线的范围不支持）。
//
// 自相交的多边形必须在入库前挡住：射线法对它也能给出答案，但那个答案是“奇偶规则”下的内外，
// 画成“8”字形的范围中间交叉的那一块算不算在内，画的人和程序的理解多半不一样。
func NewPolygon(vertices []geo.Point) (*Polygon, error) {
	n := len(vertices)
	if n < 3 {
		return nil, fmt.Errorf("polygon has %d vertices, need at least 3", n)
	}
	if n > MaxVertices {
		return nil, fmt.Errorf("polygon has %d vertices, at most %d allowed", n, MaxVertices)
	}
	vs := make([]geo.Point, n)
	copy(vs, vertices)

	box := geo.Box{MinLat: vs[0].Lat, MaxLat: vs[0].Lat, MinLng: vs[0].Lng, MaxLng: vs[0].Lng}
	for i, v := range vs {
		if !v.Valid() {
			return nil, fmt.Errorf("vertex %d: invalid coordinates %+v", i, v)
		}
		if v == vs[(i+1)%n] {
			return nil, fmt.Errorf("vertices %d and %d are the same point", i, (i+1)%n)
		}
		box.MinLat, box.MaxLat = min(box.MinLat, v.Lat), max(box.MaxLat, v.Lat)
		box.MinLng, box.MaxLng = min(box.MinLng, v.Lng), max(box.MaxLng, v.Lng)
	}
	if box.MaxLng-box.MinLng > 180 {
		return nil, errors.New("polygon spans more than 180 degrees of longitude (crossing the antimeridian is not supported)")
	}
	// 先查自相交再查面积：对称的“8”字形两半的有向面积正好抵消成零，先查面积的话报出来的原因是错的。
	if i, j, ok := findSelfIntersection(vs); ok {
		return nil, fmt.Errorf("polygon is self-intersecting: edge %d meets edge %d", i, j)
	}
	// 边不相交的多边形面积不会是零，走到这里只可能是顶点挤得太近，叉积在浮点数里下溢成了零。
	// 这样的多边形上所有的方向判断都不可信，拒绝。
	if signedArea(vs) == 0 {
		return nil, errors.New("polygon has zero area")
	}
	return &Polygon{vertices: vs, box: box}, nil
}

// Vertices 返回顶点的副本。
func (p *Polygon) Vertices() []geo.Point {
	out := make([]geo.Point, len(p.vertices))
	copy(out, p.vertices)
	return out
}

// Box 返回外接矩形。
func (p *Polygon) Box() geo.Box { return p.box }

// Contains 报告点在不在多边形里。落在边上、顶点上的算在内（容差见 edgeToleranceDeg）。
//
// 做法是射线法：从这个点向正东画一条射线，数它穿过多边形的边多少次，奇数次在内，偶数次在外。
// 对凹多边形同样成立，不需要把多边形拆成三角形或者凸的块。
func (p *Polygon) Contains(pt geo.Point) bool {
	// 先用外接矩形挡：大多数查询的点离范围很远，四次比较就结束了。矩形往外放一个容差，贴在矩形边上的点留给下面判断。
	if pt.Lat < p.box.MinLat-edgeToleranceDeg || pt.Lat > p.box.MaxLat+edgeToleranceDeg ||
		pt.Lng < p.box.MinLng-edgeToleranceDeg || pt.Lng > p.box.MaxLng+edgeToleranceDeg {
		return false
	}

	inside := false
	n := len(p.vertices)
	for i := range n {
		a, b := p.vertices[i], p.vertices[(i+1)%n]
		if onSegment(pt, a, b) {
			return true
		}
		// 这条边是不是跨过射线所在的那条水平线。**一头用大于、一头用不大于**（半开区间）是射线法里最要紧的一处：
		//   - 射线正好穿过一个顶点时，这个顶点属于两条边。两条边都算就数了两次，都不算就漏了一次；
		//     半开的规则让它恰好只算在“另一头在上面”的那条边上：两条边一上一下（射线真的穿过去了）算一次，
		//     都在上面算两次、都在下面算零次（射线只是擦过一个尖角，内外不变）。
		//   - 水平的边两头的纬度相同，条件不成立，直接被跳过，也不会走到下面的除法（除数是零）。
		if (a.Lat > pt.Lat) == (b.Lat > pt.Lat) {
			continue
		}
		// 边和这条水平线的交点的经度。交点在点的东边才算穿过了射线。
		crossLng := a.Lng + (pt.Lat-a.Lat)/(b.Lat-a.Lat)*(b.Lng-a.Lng)
		if crossLng > pt.Lng {
			inside = !inside
		}
	}
	return inside
}

// cross 是向量 oa 和 ob 的叉积：正数表示 o→a→b 是向左拐（逆时针），负数是向右拐，零是三点共线。
func cross(o, a, b geo.Point) float64 {
	return (a.Lng-o.Lng)*(b.Lat-o.Lat) - (a.Lat-o.Lat)*(b.Lng-o.Lng)
}

// onSegment 报告点 pt 到线段 ab 的距离是不是在容差以内。
func onSegment(pt, a, b geo.Point) bool {
	dx, dy := b.Lng-a.Lng, b.Lat-a.Lat
	length := math.Hypot(dx, dy)
	// 叉积除以线段的长度是点到这条直线的距离。
	if math.Abs(cross(a, b, pt)) > edgeToleranceDeg*length {
		return false
	}
	// 在直线上还不够，要在两个端点之间：投影到线段的方向上，落在 [0, 长度] 里（两头各放一个容差）。
	along := ((pt.Lng-a.Lng)*dx + (pt.Lat-a.Lat)*dy) / length
	return along >= -edgeToleranceDeg && along <= length+edgeToleranceDeg
}

// signedArea 是多边形的有向面积（鞋带公式），逆时针为正。单位是度的平方，只用来判断是不是零和绕向。
func signedArea(vs []geo.Point) float64 {
	sum := 0.0
	for i, v := range vs {
		w := vs[(i+1)%len(vs)]
		sum += v.Lng*w.Lat - w.Lng*v.Lat
	}
	return sum / 2
}

// findSelfIntersection 找两条有公共点的边（相邻的边在公共顶点上相接不算），返回它们的序号。
//
// 两两比较，顶点数的平方。MaxVertices 是 256 时最多 3 万多次，只在范围入库和装进内存时做一次，不在判断的路径上。
func findSelfIntersection(vs []geo.Point) (i, j int, found bool) {
	n := len(vs)
	for i := range n {
		a, b := vs[i], vs[(i+1)%n]
		// 相邻的两条边：只允许在公共顶点上相接。沿原路折回（下一条边倒着压在这一条上）时三点共线并且方向相反。
		c := vs[(i+2)%n]
		if cross(a, b, c) == 0 && (b.Lng-a.Lng)*(c.Lng-b.Lng)+(b.Lat-a.Lat)*(c.Lat-b.Lat) < 0 {
			return i, (i + 1) % n, true
		}
		for j := i + 2; j < n; j++ {
			if i == 0 && j == n-1 {
				continue // 第一条和最后一条也是相邻的
			}
			if segmentsTouch(a, b, vs[j], vs[(j+1)%n]) {
				return i, j, true
			}
		}
	}
	return 0, 0, false
}

// segmentsTouch 报告线段 ab 和 cd 有没有公共点（交叉、一条的端点落在另一条上、共线并且重叠都算）。
func segmentsTouch(a, b, c, d geo.Point) bool {
	d1, d2 := cross(c, d, a), cross(c, d, b)
	d3, d4 := cross(a, b, c), cross(a, b, d)
	// a、b 在 cd 的两侧，同时 c、d 在 ab 的两侧：交叉。
	if ((d1 > 0 && d2 < 0) || (d1 < 0 && d2 > 0)) && ((d3 > 0 && d4 < 0) || (d3 < 0 && d4 > 0)) {
		return true
	}
	// 有一个端点正好在另一条线段所在的直线上，再看它是不是落在线段的范围里。
	return (d1 == 0 && inBox(a, c, d)) || (d2 == 0 && inBox(b, c, d)) ||
		(d3 == 0 && inBox(c, a, b)) || (d4 == 0 && inBox(d, a, b))
}

// inBox 报告 p 在不在以 a、b 为对角的矩形里。已知 p 和 a、b 共线时，这就是“p 在线段 ab 上”。
func inBox(p, a, b geo.Point) bool {
	return p.Lng >= min(a.Lng, b.Lng) && p.Lng <= max(a.Lng, b.Lng) &&
		p.Lat >= min(a.Lat, b.Lat) && p.Lat <= max(a.Lat, b.Lat)
}
