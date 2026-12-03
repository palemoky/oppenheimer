package storeindex

import (
	"database/sql"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/uber/h3-go/v4"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

func init() {
	factories = append(factories, factory{
		name:  "h3",
		build: func(_ testing.TB, db *sql.DB, _ []store.Store) Index { return NewH3(db) },
	})
}

// TestH3Range 对照 Children 核对“一个格子的 9 级子孙是编号上连续的一段”：
// 每个子孙都在 [lo, hi] 里，lo 和 hi 本身就是子孙，而且区间里合法的 9 级编号都是子孙（在区间里随机取数检查）。
func TestH3Range(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 9)) //nolint:gosec // 测试数据要可重复
	var parents []h3.Cell
	for res := 0; res <= store.H3Resolution; res++ {
		if res >= 3 { // 3 级以上展开到 9 级是 7^6 个，再粗的太多了
			for range 20 {
				c, err := h3.LatLngToCell(h3.NewLatLng(r.Float64()*180-90, r.Float64()*360-180), res)
				if err != nil {
					t.Fatal(err)
				}
				parents = append(parents, c)
			}
		}
		if res >= 4 {
			pentagons, err := h3.Pentagons(res)
			if err != nil {
				t.Fatal(err)
			}
			parents = append(parents, pentagons[:3]...)
		}
	}
	for _, p := range parents {
		span, err := h3Range(p)
		if err != nil {
			t.Fatal(err)
		}
		children, err := p.Children(store.H3Resolution)
		if err != nil {
			t.Fatal(err)
		}
		lo, hi := slices.MinFunc(children, cmpCell), slices.MaxFunc(children, cmpCell)
		if uint64(lo) != span.lo || uint64(hi) != span.hi {
			t.Fatalf("%v (res %d, pentagon %v): range [%x, %x], children span [%x, %x]",
				p, p.Resolution(), p.IsPentagon(), span.lo, span.hi, uint64(lo), uint64(hi))
		}
		// 区间里的数随机取一些：合法的 9 级编号必须以 p 为祖先。
		for range 2000 {
			x := h3.Cell(span.lo + r.Uint64N(span.hi-span.lo+1))
			if !x.IsValid() || x.Resolution() != store.H3Resolution {
				continue
			}
			if anc, err := x.Parent(p.Resolution()); err != nil || anc != p {
				t.Fatalf("%v in the range of %v but its ancestor is %v (%v)", x, p, anc, err)
			}
		}
	}
}

func cmpCell(a, b h3.Cell) int { return int(min(max(a-b, -1), 1)) }

// TestH3Next 核对 h3Next 给出的是编号上紧接着的那个合法 9 级编号：对一个 7 级格子的全部 9 级子孙按编号排序，
// 每个的 h3Next 都是下一个。
func TestH3Next(t *testing.T) {
	c, err := h3.LatLngToCell(h3.NewLatLng(31.23, 121.47), 7)
	if err != nil {
		t.Fatal(err)
	}
	children, err := c.Children(store.H3Resolution)
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(children, cmpCell)
	for i := range len(children) - 1 {
		if got := h3Next(uint64(children[i])); got != uint64(children[i+1]) {
			t.Fatalf("h3Next(%v) = %x, want %v", children[i], got, children[i+1])
		}
	}
	// 最后一个进位到 c 的下一个兄弟的第一个子孙。
	last := children[len(children)-1]
	if got := h3.Cell(h3Next(uint64(last))); !got.IsValid() || got.Resolution() != store.H3Resolution {
		t.Errorf("h3Next(%v) = %v is not a valid res-9 cell", last, got)
	}
}

// TestH3CoverContainsCircle 不经过数据库，直接查 h3Cover 的结论：圆里随机取点，每个点所在的 9 级格子都在覆盖里。
// 包括格子形状最扭曲的地方：五边形旁边、极点、180 度经线、二十面体的棱附近（随机的点会踩到）。
func TestH3CoverContainsCircle(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 13)) //nolint:gosec // 测试数据要可重复
	centers := []geo.Point{{Lat: 31.23, Lng: 121.47}, {Lat: 0.001, Lng: 179.999}, {Lat: 89.99, Lng: 0}, {Lat: -89.95, Lng: -120}}
	pentagons, err := h3.Pentagons(store.H3Resolution)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pentagons {
		ll, err := p.LatLng()
		if err != nil {
			t.Fatal(err)
		}
		centers = append(centers, geo.Point{Lat: ll.Lat, Lng: ll.Lng})
	}
	for range 30 {
		centers = append(centers, geo.Point{Lat: math.Asin(2*r.Float64()-1) * 180 / math.Pi, Lng: r.Float64()*360 - 180})
	}
	for _, c := range centers {
		for _, radius := range []float64{1, 150, 500, 3000, MaxRadiusM} {
			cells, err := h3Cover(c, radius)
			if err != nil {
				t.Fatal(err)
			}
			set := make(map[h3.Cell]bool, len(cells))
			for _, x := range cells {
				set[x] = true
			}
			for range 3000 {
				// 一半的点在离边界 1% 以内，边界上最容易漏。
				d := radius * math.Sqrt(r.Float64())
				if r.IntN(2) == 0 {
					d = radius * (0.99 + 0.01*r.Float64())
				}
				p := destination(c, r.Float64()*2*math.Pi, d)
				cell, err := store.H3Cell(p)
				if err != nil {
					t.Fatal(err)
				}
				if !set[cell] {
					t.Fatalf("center %+v radius %v: point %+v (%v m away) in cell %v, not covered by %d cells",
						c, radius, p, geo.Haversine(c, p), cell, len(cells))
				}
			}
		}
	}
}

// TestH3RangesAreExact 核对“范围合起来正好是覆盖的那些格子”：把每段范围里的合法 9 级编号数出来，
// 和压缩前的格子数相同（不多查、不少查）。
func TestH3RangesAreExact(t *testing.T) {
	for _, radius := range []float64{500, 3000, MaxRadiusM} {
		cells, err := h3Cover(geo.Point{Lat: 31.23, Lng: 121.47}, radius)
		if err != nil {
			t.Fatal(err)
		}
		ranges, err := h3Ranges(cells)
		if err != nil {
			t.Fatal(err)
		}
		want := make(map[uint64]bool, len(cells))
		for _, c := range cells {
			want[uint64(c)] = true
		}
		n := 0
		for _, s := range ranges {
			for x := s.lo; ; x = h3Next(x) {
				if !want[x] {
					t.Fatalf("radius %v: range [%x, %x] contains %x, which is not in the cover", radius, s.lo, s.hi, x)
				}
				n++
				if x >= s.hi {
					break
				}
			}
		}
		if n != len(cells) {
			t.Errorf("radius %v: ranges hold %d cells, cover has %d", radius, n, len(cells))
		}
		t.Logf("radius %v m: %d cells -> %d ranges", radius, len(cells), len(ranges))
	}
}
