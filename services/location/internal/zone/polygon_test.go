package zone

import (
	"math"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/palemoky/oppenheimer/services/location/internal/gen"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

// pt 用 (x, y) 也就是（经度，纬度）的顺序写点，测试里的图形照着平面坐标系画。
func pt(x, y float64) geo.Point { return geo.Point{Lat: y, Lng: x} }

func mustPolygon(t testing.TB, vs ...geo.Point) *Polygon {
	t.Helper()
	p, err := NewPolygon(vs)
	if err != nil {
		t.Fatalf("NewPolygon(%v): %v", vs, err)
	}
	return p
}

// 几个手画的形状，坐标都是小整数，哪个点在里面一眼看得出来。
var (
	// 正方形 (0,0)-(4,4)。
	square = []geo.Point{pt(0, 0), pt(4, 0), pt(4, 4), pt(0, 4)}
	// “凹”字形：正方形的上边中间被挖掉一块 (1,2)-(3,4)。
	//
	//	4 +--+     +--+
	//	  |  |     |  |
	//	2 |  +-----+  |
	//	  |           |
	//	0 +-----------+
	//	  0  1     3  4
	notch = []geo.Point{pt(0, 0), pt(4, 0), pt(4, 4), pt(3, 4), pt(3, 2), pt(1, 2), pt(1, 4), pt(0, 4)}
	// 菱形，四个顶点在坐标轴上：射线会正好穿过左右两个尖角。
	diamond = []geo.Point{pt(2, 0), pt(4, 2), pt(2, 4), pt(0, 2)}
	// 锯齿：上边有两个朝下的尖角，尖端在 y=2。从 y=2 上的点向东的射线会擦过这些尖端。
	//
	//	4 +   +   +
	//	  |\ / \ /|
	//	2 | v   v |
	//	  |       |
	//	0 +-------+
	//	  0 1 2 3 4
	saw = []geo.Point{pt(0, 0), pt(4, 0), pt(4, 4), pt(3, 2), pt(2, 4), pt(1, 2), pt(0, 4)}
)

func TestContains(t *testing.T) {
	tests := []struct {
		name    string
		polygon []geo.Point
		p       geo.Point
		want    bool
	}{
		{"square: center", square, pt(2, 2), true},
		{"square: outside to the east", square, pt(5, 2), false},
		{"square: outside to the west, ray crosses two edges", square, pt(-1, 2), false},
		{"square: outside above", square, pt(2, 5), false},
		{"square: on a vertex", square, pt(0, 0), true},
		{"square: on the opposite vertex", square, pt(4, 4), true},
		{"square: on the bottom edge (horizontal)", square, pt(2, 0), true},
		{"square: on the top edge (horizontal)", square, pt(1, 4), true},
		{"square: on the left edge (vertical)", square, pt(0, 3), true},
		{"square: on the right edge (vertical)", square, pt(4, 1), true},
		{"square: level with the top edge but outside", square, pt(-1, 4), false},
		{"square: level with the bottom edge but outside", square, pt(-1, 0), false},
		{"square: level with the bottom edge, to the east", square, pt(6, 0), false},

		{"notch: in the left arm", notch, pt(0.5, 3), true},
		{"notch: in the right arm", notch, pt(3.5, 3), true},
		{"notch: in the notch (inside the bounding box, outside the polygon)", notch, pt(2, 3), false},
		{"notch: below the notch", notch, pt(2, 1), true},
		{"notch: on the floor of the notch", notch, pt(2, 2), true},
		{"notch: on the wall of the notch", notch, pt(1, 3), true},
		{"notch: on the inner corner", notch, pt(3, 2), true},
		// 射线沿着凹口的底边（一条水平的边）走：它和这条边重合，不能数成穿过。
		{"notch: left of the floor, ray runs along a horizontal edge", notch, pt(0.5, 2), true},
		{"notch: outside, ray runs along the floor of the notch", notch, pt(-1, 2), false},
		// 射线沿着顶上的两段水平边走。
		{"notch: outside, level with both top edges", notch, pt(-1, 4), false},
		{"notch: in the notch, level with the top edges", notch, pt(2, 4), false},

		{"diamond: center", diamond, pt(2, 2), true},
		// 射线从左边的尖角穿进来、从右边的尖角穿出去：两个顶点各只能数一次。
		{"diamond: outside, ray passes through both side vertices", diamond, pt(-1, 2), false},
		{"diamond: inside, ray leaves through the right vertex", diamond, pt(1, 2), true},
		{"diamond: on the left vertex", diamond, pt(0, 2), true},
		{"diamond: outside, level with the top vertex", diamond, pt(0, 4), false},
		{"diamond: outside, level with the bottom vertex", diamond, pt(0, 0), false},
		{"diamond: on a slanted edge", diamond, pt(1, 1), true},
		{"diamond: just outside a slanted edge", diamond, pt(0.9, 0.9), false},

		// 射线擦过朝下的尖端（两条边都在射线的上方）：内外不变。
		{"saw: inside, ray grazes two downward spikes", saw, pt(0.5, 2), true},
		{"saw: between the spikes, ray grazes one", saw, pt(2, 2), true},
		{"saw: outside, ray grazes both spikes", saw, pt(-1, 2), false},
		{"saw: on a spike tip", saw, pt(1, 2), true},
		{"saw: in a gap between teeth", saw, pt(1, 3.5), false},
		{"saw: inside a tooth", saw, pt(2, 3.5), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := mustPolygon(t, tt.polygon...).Contains(tt.p); got != tt.want {
				t.Errorf("Contains(%+v) = %v, want %v", tt.p, got, tt.want)
			}
			// 顶点的起点和绕向不应该影响结果：把顶点转一圈、再反过来各试一遍。
			n := len(tt.polygon)
			for shift := range n {
				rotated := make([]geo.Point, n)
				reversed := make([]geo.Point, n)
				for i := range n {
					rotated[i] = tt.polygon[(i+shift)%n]
					reversed[n-1-i] = rotated[i]
				}
				if got := mustPolygon(t, rotated...).Contains(tt.p); got != tt.want {
					t.Errorf("rotated by %d: Contains(%+v) = %v, want %v", shift, tt.p, got, tt.want)
				}
				if got := mustPolygon(t, reversed...).Contains(tt.p); got != tt.want {
					t.Errorf("rotated by %d and reversed: Contains(%+v) = %v, want %v", shift, tt.p, got, tt.want)
				}
			}
		})
	}
}

func TestNewPolygonRejects(t *testing.T) {
	many := make([]geo.Point, MaxVertices+1)
	for i := range many {
		a := 2 * math.Pi * float64(i) / float64(len(many))
		many[i] = pt(math.Cos(a), math.Sin(a))
	}
	tests := []struct {
		name     string
		vertices []geo.Point
		wantErr  string
	}{
		{"no vertices", nil, "need at least 3"},
		{"two vertices", []geo.Point{pt(0, 0), pt(1, 1)}, "need at least 3"},
		{"too many vertices", many, "at most"},
		{"invalid latitude", []geo.Point{pt(0, 0), pt(1, 0), pt(0, 91)}, "invalid coordinates"},
		{"NaN", []geo.Point{pt(0, 0), pt(1, 0), pt(math.NaN(), 1)}, "invalid coordinates"},
		{"repeated vertex", []geo.Point{pt(0, 0), pt(1, 0), pt(1, 0), pt(0, 1)}, "same point"},
		{"first vertex repeated at the end", []geo.Point{pt(0, 0), pt(1, 0), pt(0, 1), pt(0, 0)}, "same point"},
		// 三个点在一条线上：最后一条边沿原路折回。
		{"all on one line", []geo.Point{pt(0, 0), pt(1, 1), pt(2, 2)}, "self-intersecting"},
		// 小到叉积下溢成零的三角形。
		{"too small for floating point", []geo.Point{pt(0, 0), pt(1e-170, 0), pt(0, 1e-170)}, "zero area"},
		// “8”字形：两条对边交叉。
		{"bow tie", []geo.Point{pt(0, 0), pt(4, 4), pt(4, 0), pt(0, 4)}, "self-intersecting"},
		// 一个顶点正好落在另一条边上：没有交叉，但两条不相邻的边碰在了一起。
		{"vertex touches another edge", []geo.Point{pt(0, 0), pt(4, 0), pt(4, 4), pt(2, 0), pt(0, 4)}, "self-intersecting"},
		// 两个顶点重合但不相邻：两个三角形在一个点上相接。
		{"two loops sharing a vertex", []geo.Point{pt(0, 0), pt(2, 2), pt(4, 0), pt(4, 4), pt(2, 2), pt(0, 4)}, "self-intersecting"},
		// 走出去再沿原路折回来：一根没有面积的“天线”。
		{"spike that folds back", []geo.Point{pt(0, 0), pt(4, 0), pt(4, 4), pt(2, 4), pt(2, 6), pt(2, 4), pt(0, 4)}, "self-intersecting"},
		{"folds back onto the previous edge", []geo.Point{pt(0, 0), pt(4, 0), pt(2, 0), pt(2, 4)}, "self-intersecting"},
		{"spans the antimeridian", []geo.Point{pt(179, 0), pt(-179, 0), pt(-179, 1), pt(179, 1)}, "antimeridian"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewPolygon(tt.vertices)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("err = %v, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

func TestNewPolygonAcceptsCollinearVerticesAlongAnEdge(t *testing.T) {
	// 一条边中间多一个点（三点共线、方向相同）不是自相交，画范围的工具经常产生这样的点。
	p := mustPolygon(t, pt(0, 0), pt(2, 0), pt(4, 0), pt(4, 4), pt(0, 4))
	if !p.Contains(pt(2, 2)) || !p.Contains(pt(2, 0)) || p.Contains(pt(2, -1)) {
		t.Error("polygon with a redundant vertex on an edge gives wrong answers")
	}
}

func TestPolygonIsACopy(t *testing.T) {
	vs := []geo.Point{pt(0, 0), pt(4, 0), pt(4, 4), pt(0, 4)}
	p := mustPolygon(t, vs...)
	vs[2] = pt(-10, -10)
	if !p.Contains(pt(3, 3)) {
		t.Error("changing the caller's slice changed the polygon")
	}
	got := p.Vertices()
	got[0] = pt(9, 9)
	if p.Vertices()[0] != pt(0, 0) {
		t.Error("changing the slice from Vertices changed the polygon")
	}
	if want := (geo.Box{MinLat: 0, MaxLat: 4, MinLng: 0, MaxLng: 4}); p.Box() != want {
		t.Errorf("Box = %+v, want %+v", p.Box(), want)
	}
}

// windingContains 是另一种独立的判断方法（绕数法：把多边形的每条边对这个点张的角加起来，
// 在里面加出一整圈，在外面加出零），只用来和射线法对拍。它慢（每条边一次 atan2），边界上的点不可靠。
func windingContains(vs []geo.Point, p geo.Point) bool {
	total := 0.0
	for i, a := range vs {
		b := vs[(i+1)%len(vs)]
		ax, ay := a.Lng-p.Lng, a.Lat-p.Lat
		bx, by := b.Lng-p.Lng, b.Lat-p.Lat
		total += math.Atan2(ax*by-ay*bx, ax*bx+ay*by)
	}
	return math.Abs(total) > math.Pi
}

// generatedZones 取生成器造的一批配送范围：6 到 12 个顶点的凹多边形。
func generatedZones(t testing.TB, n int) (stores []gen.Store, polygons []*Polygon) {
	t.Helper()
	cfg := gen.Default()
	cfg.Stores, cfg.Riders = n, 0
	g, err := gen.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for s := range g.Stores() {
		p, err := NewPolygon(g.Zone(s).Vertices)
		if err != nil {
			t.Fatalf("zone of store %d from the generator is rejected: %v", s.ID, err)
		}
		stores = append(stores, s)
		polygons = append(polygons, p)
	}
	return stores, polygons
}

func TestContainsAgreesWithWindingNumberOnGeneratedZones(t *testing.T) {
	stores, polygons := generatedZones(t, 2000)
	r := rand.New(rand.NewPCG(5, 5)) //nolint:gosec // 测试数据要可重复
	inside, outside := 0, 0
	for i, p := range polygons {
		box := p.Box()
		for range 200 {
			// 在外接矩形稍大一圈的范围里撒点：里面、外面、凹进去的地方都有。
			q := geo.Point{
				Lat: box.MinLat - 0.005 + r.Float64()*(box.MaxLat-box.MinLat+0.01),
				Lng: box.MinLng - 0.005 + r.Float64()*(box.MaxLng-box.MinLng+0.01),
			}
			want := windingContains(p.vertices, q)
			if got := p.Contains(q); got != want {
				t.Fatalf("store %d: Contains(%+v) = %v, winding number says %v; polygon %v", stores[i].ID, q, got, want, p.vertices)
			}
			if want {
				inside++
			} else {
				outside++
			}
		}
		// 生成的范围是围着门店的星形，门店自己一定在里面。
		if !p.Contains(stores[i].Pos) {
			t.Fatalf("store %d is outside its own zone", stores[i].ID)
		}
	}
	// 两种答案都要有足够多，否则对拍没有意义。
	if inside < 50_000 || outside < 50_000 {
		t.Errorf("unbalanced sample: %d inside, %d outside", inside, outside)
	}
}

func TestPointsOnAndAroundEdgesOfGeneratedZones(t *testing.T) {
	_, polygons := generatedZones(t, 2000)
	r := rand.New(rand.NewPCG(6, 6)) //nolint:gosec // 测试数据要可重复
	for _, p := range polygons {
		n := len(p.vertices)
		// 朝外的方向取决于绕向：逆时针的多边形，沿着边走时外面在右手边。
		outward := 1.0
		if signedArea(p.vertices) < 0 {
			outward = -1
		}
		for i := range n {
			a, b := p.vertices[i], p.vertices[(i+1)%n]
			if !p.Contains(a) {
				t.Fatalf("vertex %+v is not contained", a)
			}
			// 边上随机的一点。这些点是算出来的，偏离这条边最后一两位，要靠容差才算在边上。
			f := r.Float64()
			on := geo.Point{Lat: a.Lat + f*(b.Lat-a.Lat), Lng: a.Lng + f*(b.Lng-a.Lng)}
			if !p.Contains(on) {
				t.Fatalf("point %+v on edge %d (%+v - %+v) is not contained", on, i, a, b)
			}
			// 从边的中点往外、往里各挪 1e-6 度（约 10 厘米，是容差的一千倍）：一个在外，一个在内。
			// 中点离两头的顶点都远，挪这么一点不会跨到别的边那边去。
			mid := geo.Point{Lat: (a.Lat + b.Lat) / 2, Lng: (a.Lng + b.Lng) / 2}
			dx, dy := b.Lng-a.Lng, b.Lat-a.Lat
			length := math.Hypot(dx, dy)
			const step = 1e-6
			out := geo.Point{Lat: mid.Lat - outward*dx/length*step, Lng: mid.Lng + outward*dy/length*step}
			in := geo.Point{Lat: mid.Lat + outward*dx/length*step, Lng: mid.Lng - outward*dy/length*step}
			if p.Contains(out) {
				t.Fatalf("point 10 cm outside edge %d is contained: %+v, polygon %v", i, out, p.vertices)
			}
			if !p.Contains(in) {
				t.Fatalf("point 10 cm inside edge %d is not contained: %+v, polygon %v", i, in, p.vertices)
			}
		}
	}
}

func BenchmarkContains(b *testing.B) {
	stores, polygons := generatedZones(b, 1000)
	// 查询点离门店最多 6 公里：一部分在范围里，一部分在范围外但在外接矩形里，一部分被外接矩形挡掉。
	r := rand.New(rand.NewPCG(7, 7)) //nolint:gosec // 基准的输入要可重复
	points := make([]geo.Point, len(stores))
	for i, s := range stores {
		points[i] = geo.Offset(s.Pos, (r.Float64()*2-1)*6000, (r.Float64()*2-1)*6000)
	}
	i := 0
	for b.Loop() {
		polygons[i].Contains(points[i])
		if i++; i == len(polygons) {
			i = 0
		}
	}
}
