package geo

import (
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	refgeohash "github.com/mmcloughlin/geohash"
)

// destination 返回从 p 出发、沿方位角 bearing（弧度，正北为 0，顺时针）走 distM 米到达的点（球面上的精确公式）。
// 测试用它造“恰好在半径上”“刚好在半径里面”的点，不能用 Offset 的平面近似。
func destination(p Point, bearing, distM float64) Point {
	delta := distM / EarthRadiusM
	lat1, lng1 := rad(p.Lat), rad(p.Lng)
	lat2 := math.Asin(math.Sin(lat1)*math.Cos(delta) + math.Cos(lat1)*math.Sin(delta)*math.Cos(bearing))
	lng2 := lng1 + math.Atan2(math.Sin(bearing)*math.Sin(delta)*math.Cos(lat1), math.Cos(delta)-math.Sin(lat1)*math.Sin(lat2))
	lng := deg(lng2)
	for lng > 180 {
		lng -= 360
	}
	for lng < -180 {
		lng += 360
	}
	return Point{Lat: deg(lat2), Lng: lng}
}

func randPoint(r *rand.Rand, maxAbsLat float64) Point {
	return Point{Lat: (r.Float64()*2 - 1) * maxAbsLat, Lng: r.Float64()*360 - 180}
}

func TestPointValid(t *testing.T) {
	valid := []Point{{0, 0}, {90, 180}, {-90, -180}, {31.23, 121.47}}
	invalid := []Point{{90.0001, 0}, {0, 180.0001}, {-91, 0}, {0, -181}, {math.NaN(), 0}, {0, math.NaN()}, {math.Inf(1), 0}, {0, math.Inf(-1)}}
	for _, p := range valid {
		if !p.Valid() {
			t.Errorf("%+v: want valid", p)
		}
	}
	for _, p := range invalid {
		if p.Valid() {
			t.Errorf("%+v: want invalid", p)
		}
	}
}

func TestHaversine(t *testing.T) {
	oneDegree := EarthRadiusM * math.Pi / 180
	tests := []struct {
		name string
		a, b Point
		want float64
	}{
		{"same point", Point{31.23, 121.47}, Point{31.23, 121.47}, 0},
		{"one degree of latitude", Point{0, 0}, Point{1, 0}, oneDegree},
		{"one degree of longitude on the equator", Point{0, 0}, Point{0, 1}, oneDegree},
		{"one degree of longitude at 60N is half as long", Point{60, 0}, Point{60, 1}, oneDegree / 2},
		{"across the antimeridian", Point{0, 179.5}, Point{0, -179.5}, oneDegree},
		{"pole to pole", Point{90, 0}, Point{-90, 0}, EarthRadiusM * math.Pi},
		{"antipodes on the equator", Point{0, 0}, Point{0, 180}, EarthRadiusM * math.Pi},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Haversine(tt.a, tt.b)
			// 60 度纬线上的 1 度不是大圆，球面距离比沿纬线走略短，所以容差按相对误差万分之一给。
			if math.IsNaN(got) || math.Abs(got-tt.want) > 1e-4*tt.want+1e-6 {
				t.Errorf("Haversine = %v, want %v", got, tt.want)
			}
			if back := Haversine(tt.b, tt.a); back != got {
				t.Errorf("not symmetric: %v vs %v", got, back)
			}
		})
	}
}

func TestDestinationRoundTrip(t *testing.T) {
	// 测试自己的工具也要对：走出去的距离用 Haversine 量回来应该相等。
	r := rand.New(rand.NewPCG(1, 1))
	for range 2000 {
		p := randPoint(r, 85)
		d := r.Float64() * 10000
		q := destination(p, r.Float64()*2*math.Pi, d)
		if got := Haversine(p, q); math.Abs(got-d) > 1e-6 {
			t.Fatalf("from %+v walk %v m: measured %v", p, d, got)
		}
	}
}

func TestEncodeKnownVectors(t *testing.T) {
	tests := []struct {
		p    Point
		want string
	}{
		// GeoHash 的原始说明里的例子。
		{Point{57.64911, 10.40744}, "u4pruydqqvj"},
		{Point{0, 0}, "s00000000000"},
		{Point{-90, -180}, "000000000000"},
		// 纬度 90、经度 180 归最后一格。
		{Point{90, 180}, "zzzzzzzzzzzz"},
	}
	for _, tt := range tests {
		if got := Encode(tt.p, len(tt.want)); got != tt.want {
			t.Errorf("Encode(%+v) = %q, want %q", tt.p, got, tt.want)
		}
	}
}

func TestEncodeMatchesReference(t *testing.T) {
	r := rand.New(rand.NewPCG(2, 2))
	for range 20000 {
		p := randPoint(r, 90)
		for precision := 1; precision <= MaxPrecision; precision++ {
			got := Encode(p, precision)
			want := refgeohash.EncodeWithPrecision(p.Lat, p.Lng, uint(precision))
			if got != want {
				t.Fatalf("Encode(%+v, %d) = %q, reference %q", p, precision, got, want)
			}
		}
	}
}

func TestEncodeIsPrefixStable(t *testing.T) {
	// 长的 GeoHash 截短就是短的那个：这是前缀查询成立的前提。
	r := rand.New(rand.NewPCG(3, 3))
	for range 5000 {
		p := randPoint(r, 90)
		full := Encode(p, MaxPrecision)
		for precision := 1; precision < MaxPrecision; precision++ {
			if got := Encode(p, precision); got != full[:precision] {
				t.Fatalf("Encode(%+v, %d) = %q, not a prefix of %q", p, precision, got, full)
			}
		}
	}
}

func TestDecodeBoxContainsEncodedPoint(t *testing.T) {
	r := rand.New(rand.NewPCG(4, 4))
	for range 20000 {
		p := randPoint(r, 90)
		precision := 1 + r.IntN(MaxPrecision)
		h := Encode(p, precision)
		box, err := DecodeBox(h)
		if err != nil {
			t.Fatal(err)
		}
		// 左闭右开，没有任何容差：Encode 的二分和 box 的边界是同一组精确的数。
		if p.Lat < box.MinLat || p.Lat >= box.MaxLat || p.Lng < box.MinLng || p.Lng >= box.MaxLng {
			t.Fatalf("%+v encoded to %q but its box is %+v", p, h, box)
		}
		ref := refgeohash.BoundingBox(h)
		if box.MinLat != ref.MinLat || box.MaxLat != ref.MaxLat || box.MinLng != ref.MinLng || box.MaxLng != ref.MaxLng {
			t.Fatalf("DecodeBox(%q) = %+v, reference %+v", h, box, ref)
		}
	}
}

func TestParseCellRoundTripAndErrors(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 5))
	for range 5000 {
		h := Encode(randPoint(r, 90), 1+r.IntN(MaxPrecision))
		c, err := parseCell(h)
		if err != nil {
			t.Fatal(err)
		}
		if got := c.String(); got != h {
			t.Fatalf("round trip %q -> %q", h, got)
		}
	}
	for _, bad := range []string{"", "a", "wx4i", "WX4G", strings.Repeat("0", MaxPrecision+1)} {
		if _, err := DecodeBox(bad); err == nil {
			t.Errorf("DecodeBox(%q): want error", bad)
		}
		if _, err := Neighbors(bad); err == nil {
			t.Errorf("Neighbors(%q): want error", bad)
		}
	}
}

func TestNeighborsMatchReference(t *testing.T) {
	r := rand.New(rand.NewPCG(6, 6))
	for range 20000 {
		// 离开两极：参考实现在最北、最南一行会绕到地球另一侧去，那不是邻居（见 TestNeighborsAtPoles）。
		h := Encode(randPoint(r, 80), 1+r.IntN(MaxPrecision))
		if len(h) == 1 {
			continue // 长度 1 只有 4 行，到处都贴着极点
		}
		got, err := Neighbors(h)
		if err != nil {
			t.Fatal(err)
		}
		want := refgeohash.Neighbors(h)
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("Neighbors(%q) = %v, reference %v", h, got, want)
		}
	}
}

func TestNeighborsAcrossAntimeridian(t *testing.T) {
	// 东经 179.99 和西经 179.99 相距两公里，GeoHash 的第一个字符就不同。
	east := Encode(Point{10, 179.999}, 6)
	west := Encode(Point{10, -179.999}, 6)
	if east[0] == west[0] {
		t.Fatalf("expected different first characters, got %q and %q", east, west)
	}
	ns, err := Neighbors(east)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(ns, west) {
		t.Errorf("Neighbors(%q) = %v, want it to contain %q across the antimeridian", east, ns, west)
	}
}

func TestNeighborsAcrossEquatorAndPrimeMeridian(t *testing.T) {
	// 四个象限各一个点，彼此相距不到 1 米，四个 GeoHash 没有任何公共前缀。
	const e = 1e-6
	hashes := []string{
		Encode(Point{e, e}, 8), Encode(Point{e, -e}, 8), Encode(Point{-e, e}, 8), Encode(Point{-e, -e}, 8),
	}
	first := map[byte]bool{}
	for _, h := range hashes {
		first[h[0]] = true
	}
	if len(first) != 4 {
		t.Fatalf("expected 4 distinct first characters, got %v", hashes)
	}
	ns, err := Neighbors(hashes[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hashes[1:] {
		if !slices.Contains(ns, h) {
			t.Errorf("Neighbors(%q) = %v, missing %q", hashes[0], ns, h)
		}
	}
}

func TestNeighborsAtPoles(t *testing.T) {
	for _, p := range []Point{{90, 12.3}, {-90, -45.6}} {
		h := Encode(p, 5)
		ns, err := Neighbors(h)
		if err != nil {
			t.Fatal(err)
		}
		if len(ns) != 5 {
			t.Errorf("Neighbors(%q) at the pole: got %d cells %v, want 5", h, len(ns), ns)
		}
		box, _ := DecodeBox(h)
		for _, n := range ns {
			nb, _ := DecodeBox(n)
			// 邻居要么在同一行，要么在靠赤道的那一行，不会跑到别的地方。
			if math.Abs(nb.MinLat-box.MinLat) > (box.MaxLat-box.MinLat)*1.5 {
				t.Errorf("neighbor %q of %q is not adjacent in latitude", n, h)
			}
		}
	}
}

func TestNeighborsAreDistinct(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 7))
	for range 5000 {
		h := Encode(randPoint(r, 90), 1+r.IntN(4))
		ns, err := Neighbors(h)
		if err != nil {
			t.Fatal(err)
		}
		seen := map[string]bool{h: true}
		for _, n := range ns {
			if seen[n] {
				t.Fatalf("Neighbors(%q) = %v has a duplicate or the cell itself", h, ns)
			}
			seen[n] = true
		}
	}
}

func TestPrecisionFor(t *testing.T) {
	tests := []struct {
		name   string
		center Point
		radius float64
		want   int
	}{
		// 赤道上：6 位的格子高 611 米，7 位的只有 153 米。
		{"500m on the equator", Point{0, 0}, 500, 6},
		// 5 位的格子 4.9 公里见方。
		{"3km on the equator", Point{0, 0}, 3000, 5},
		{"10km on the equator", Point{0, 0}, 10000, 4},
		{"3km in Shanghai", Point{31.23, 121.47}, 3000, 5},
		// 北纬 60 度 5 位的格子只有 2.4 公里宽，盖不住 3 公里的半径，要退一档。
		{"3km at 60N", Point{60, 10}, 3000, 4},
		{"circle covers the pole", Point{89.95, 0}, 10000, 0},
		{"tiny radius is capped by maxPrecision", Point{0, 0}, 0.5, 10},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := PrecisionFor(tt.center, tt.radius, 10); got != tt.want {
				h, w := CellSizeM(max(got, 1), tt.center.Lat)
				t.Errorf("PrecisionFor = %d (cell %.0fm x %.0fm), want %d", got, h, w, tt.want)
			}
		})
	}
}

func TestPrecisionForRadiusEqualToCellEdge(t *testing.T) {
	// 半径恰好等于格子的高：还可以用这个长度（留了千万分之一的余量，所以取略小一点的半径）；再大一点就要退一档。
	height, _ := CellSizeM(6, 0)
	if got := PrecisionFor(Point{0, 0}, height*(1-1e-6), 10); got != 6 {
		t.Errorf("radius just under the cell height: precision %d, want 6", got)
	}
	if got := PrecisionFor(Point{0, 0}, height*(1+1e-6), 10); got != 5 {
		t.Errorf("radius just over the cell height: precision %d, want 5", got)
	}
}

// coveredBy 报告 p 的格子是不是在 prefixes 之中。
func coveredBy(p Point, prefixes []string) bool {
	h := Encode(p, MaxPrecision)
	return slices.ContainsFunc(prefixes, func(prefix string) bool { return strings.HasPrefix(h, prefix) })
}

// checkCover 在圆里和圆周上撒点，确认每个点的格子都在 Cover 返回的前缀之中。
func checkCover(t *testing.T, r *rand.Rand, center Point, radius float64) {
	t.Helper()
	prefixes := Cover(center, radius, 10)
	if len(prefixes) == 0 || len(prefixes) > 9 {
		t.Fatalf("Cover(%+v, %v) returned %d prefixes: %v", center, radius, len(prefixes), prefixes)
	}
	if !coveredBy(center, prefixes) {
		t.Fatalf("Cover(%+v, %v) = %v does not cover the center", center, radius, prefixes)
	}
	const bearings = 64
	for i := range bearings {
		bearing := 2 * math.Pi * float64(i) / bearings
		// 圆周上（往里收一点点，免得 destination 的浮点误差把点推到圆外）、圆周附近随机一点、圆里随机一点。
		for _, d := range []float64{radius * (1 - 1e-9), radius * (0.9 + 0.1*r.Float64()), radius * r.Float64()} {
			p := destination(center, bearing, d)
			if Haversine(center, p) > radius {
				continue
			}
			if !coveredBy(p, prefixes) {
				t.Fatalf("Cover(%+v, %v) = %v misses %+v (bearing %.3f, %.3f m, geohash %s)",
					center, radius, prefixes, p, bearing, d, Encode(p, 10))
			}
		}
	}
}

func TestCoverContainsTheWholeCircle(t *testing.T) {
	r := rand.New(rand.NewPCG(8, 8))
	for range 3000 {
		// 纬度一直取到 89.9：包括格子变得很窄的高纬度和盖住极点的情况。
		center := randPoint(r, 89.9)
		radius := 1 + r.Float64()*9999
		checkCover(t, r, center, radius)
	}
}

func TestCoverAtCellEdgesAndCorners(t *testing.T) {
	// 圆心紧贴着格子的边和角（里外各一点点），半径取会选中这个长度的各种大小。
	r := rand.New(rand.NewPCG(9, 9))
	anchors := []Point{{31.23, 121.47}, {0, 0}, {0, 180}, {0, -180}, {60, 10}, {-45, 179.99}, {75, -30}, {84, 100}}
	for _, a := range anchors {
		for precision := 4; precision <= 8; precision++ {
			box, err := DecodeBox(Encode(a, precision))
			if err != nil {
				t.Fatal(err)
			}
			height, width := CellSizeM(precision, a.Lat)
			edge := min(height, width)
			const eps = 1e-9
			lats := []float64{box.MinLat, box.MinLat + eps, box.MaxLat - eps, box.MaxLat, (box.MinLat + box.MaxLat) / 2}
			lngs := []float64{box.MinLng, box.MinLng + eps, box.MaxLng - eps, box.MaxLng, (box.MinLng + box.MaxLng) / 2}
			for _, lat := range lats {
				for _, lng := range lngs {
					center := Point{Lat: lat, Lng: lng}
					if !center.Valid() {
						continue
					}
					for _, radius := range []float64{edge * 0.999, edge, edge * 1.001, edge / 2, edge * 2} {
						if radius > 10000 {
							continue
						}
						checkCover(t, r, center, radius)
					}
				}
			}
		}
	}
}

func TestCoverPrunesCellsOutsideTheCircle(t *testing.T) {
	// 圆心在格子正中、半径远小于格子时只需要圆心那一格。
	box, _ := DecodeBox(Encode(Point{31.23, 121.47}, 5))
	center := Point{Lat: (box.MinLat + box.MaxLat) / 2, Lng: (box.MinLng + box.MaxLng) / 2}
	// 3 公里会选 5 位（4.9 公里见方），圆心在正中时圆伸出格子（2.45 公里到边），所以用 4.9 公里的格子配 2.6 公里以上的半径不行；
	// 这里要的是“选中 5 位而圆不出格”：半径 2.44 公里以下、又大于 6 位的边长（611 米，否则会选 6 位）。
	got := Cover(center, 2000, 5)
	if len(got) != 1 {
		t.Errorf("circle inside one cell: Cover = %v, want just the center cell", got)
	}
	// 贴着西南角：圆伸进西、南、西南三个邻居，一共 4 个。
	corner := Point{Lat: box.MinLat + 1e-6, Lng: box.MinLng + 1e-6}
	if got := Cover(corner, 2000, 5); len(got) != 4 {
		t.Errorf("circle at a corner: Cover = %v, want 4 cells", got)
	}
}

func TestCoverWholeWorldAtThePole(t *testing.T) {
	if got := Cover(Point{89.99, 0}, 5000, 10); !slices.Equal(got, []string{""}) {
		t.Errorf("Cover at the pole = %v, want a single empty prefix", got)
	}
}

// 矩形里（含边和角）的点都要被盖住，前缀的个数不超过上限，而且选的是放得下的最细的一档。
func TestCoverBoxContainsTheWholeBox(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 11))
	check := func(box Box) {
		t.Helper()
		prefixes := CoverBox(box, 32, 10)
		if len(prefixes) == 0 || len(prefixes) > 32 {
			t.Fatalf("CoverBox(%+v): %d prefixes", box, len(prefixes))
		}
		points := []Point{{box.MinLat, box.MinLng}, {box.MinLat, box.MaxLng}, {box.MaxLat, box.MinLng}, {box.MaxLat, box.MaxLng}}
		for range 32 {
			points = append(points, Point{
				Lat: box.MinLat + r.Float64()*(box.MaxLat-box.MinLat),
				Lng: box.MinLng + r.Float64()*(box.MaxLng-box.MinLng),
			})
		}
		for _, p := range points {
			if !coveredBy(p, prefixes) {
				t.Fatalf("CoverBox(%+v) = %v misses %+v", box, prefixes, p)
			}
		}
	}
	for range 3000 {
		// 边长从几米到几十度都要有，所以指数是均匀的。
		sw, size := randPoint(r, 90), math.Pow(10, r.Float64()*6-4.5)
		check(Box{MinLat: sw.Lat, MaxLat: min(sw.Lat+size, 90), MinLng: sw.Lng, MaxLng: min(sw.Lng+2*size, 180)})
	}
	check(Box{MinLat: -90, MaxLat: 90, MinLng: -180, MaxLng: 180})
	check(Box{MinLat: 31.23, MaxLat: 31.23, MinLng: 121.47, MaxLng: 121.47})
	check(Box{MinLat: -1, MaxLat: 1, MinLng: -1, MaxLng: 1})

	// 上海一个城区大小的视野：5 位的格子（约 4.9 公里乘 4.2 公里）放得下，6 位的就太多了。
	if got := CoverBox(Box{MinLat: 31.15, MaxLat: 31.3, MinLng: 121.4, MaxLng: 121.55}, 32, 10); len(got[0]) != 5 {
		t.Errorf("a 15 km box is covered by %d-character cells, want 5: %v", len(got[0]), got)
	}
	if got := CoverBox(Box{MinLat: -90, MaxLat: 90, MinLng: -180, MaxLng: 180}, 31, 10); !slices.Equal(got, []string{""}) {
		t.Errorf("no level fits: %v, want a single empty prefix", got)
	}
}

func TestBoundingBoxContainsTheCircle(t *testing.T) {
	r := rand.New(rand.NewPCG(10, 10))
	for range 5000 {
		center := randPoint(r, 89.9)
		radius := 1 + r.Float64()*9999
		box := BoundingBox(center, radius)
		for i := range 32 {
			p := destination(center, 2*math.Pi*float64(i)/32, radius*(1-1e-9))
			if !box.Contains(p) {
				t.Fatalf("BoundingBox(%+v, %v) = %+v misses %+v", center, radius, box, p)
			}
		}
	}
}

func TestBoundingBoxIsTight(t *testing.T) {
	// 外接矩形不能大得离谱：在上海 3 公里的圆，矩形的半宽应该就是 3 公里出头。
	center := Point{31.23, 121.47}
	box := BoundingBox(center, 3000)
	east := Haversine(center, Point{center.Lat, box.MaxLng})
	north := Haversine(center, Point{box.MaxLat, center.Lng})
	if east < 3000 || east > 3001 || north < 3000 || north > 3000.01 {
		t.Errorf("half extents: east %.3f m, north %.3f m", east, north)
	}
}

func TestOffset(t *testing.T) {
	p := Point{31.23, 121.47}
	q := Offset(p, 3000, 4000)
	if got := Haversine(p, q); math.Abs(got-5000) > 5 {
		t.Errorf("Offset 3km east 4km north: distance %v, want about 5000", got)
	}
}

func BenchmarkEncode(b *testing.B) {
	p := Point{31.23, 121.47}
	for b.Loop() {
		Encode(p, 10)
	}
}

func BenchmarkHaversine(b *testing.B) {
	p, q := Point{31.23, 121.47}, Point{31.25, 121.50}
	for b.Loop() {
		Haversine(p, q)
	}
}

func BenchmarkCover(b *testing.B) {
	p := Point{31.23, 121.47}
	for b.Loop() {
		Cover(p, 3000, 10)
	}
}
