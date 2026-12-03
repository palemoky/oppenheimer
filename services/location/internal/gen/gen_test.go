package gen

import (
	"math"
	"slices"
	"testing"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

func small() Config {
	cfg := Default()
	cfg.Stores, cfg.Riders = 20_000, 5_000
	return cfg
}

func mustNew(t *testing.T, cfg Config) *Generator {
	t.Helper()
	g, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestSameSeedSameData(t *testing.T) {
	a, b := mustNew(t, small()), mustNew(t, small())
	sa, sb := slices.Collect(a.Stores()), slices.Collect(b.Stores())
	if !slices.Equal(sa, sb) {
		t.Fatal("stores differ between two generators with the same seed")
	}
	if !slices.Equal(slices.Collect(a.Riders()), slices.Collect(b.Riders())) {
		t.Fatal("riders differ between two generators with the same seed")
	}
	// 同一个生成器再生成一遍也一样：迭代器每次从头开始，不带着上一次的随机数状态。
	if !slices.Equal(sa, slices.Collect(a.Stores())) {
		t.Fatal("second iteration of Stores differs from the first")
	}
	for _, s := range sa[:200] {
		if !slices.Equal(a.Zone(s).Vertices, b.Zone(s).Vertices) {
			t.Fatalf("zone of store %d differs", s.ID)
		}
	}
}

func TestDifferentSeedDifferentData(t *testing.T) {
	cfg := small()
	a := mustNew(t, cfg)
	cfg.Seed++
	b := mustNew(t, cfg)
	if slices.Equal(slices.Collect(a.Stores()), slices.Collect(b.Stores())) {
		t.Fatal("different seeds produced identical stores")
	}
}

func TestStreamsAreIndependent(t *testing.T) {
	// 改骑手的数量不改变门店，先生成骑手还是先生成门店也不影响。
	cfg := small()
	a := mustNew(t, cfg)
	cfg.Riders *= 2
	b := mustNew(t, cfg)
	_ = slices.Collect(b.Riders())
	if !slices.Equal(slices.Collect(a.Stores()), slices.Collect(b.Stores())) {
		t.Fatal("stores changed when the number of riders changed")
	}
	// 配送范围只由门店决定，和调用的顺序无关。
	stores := slices.Collect(a.Stores())
	last := a.Zone(stores[len(stores)-1])
	_ = a.Zone(stores[0])
	if !slices.Equal(last.Vertices, a.Zone(stores[len(stores)-1]).Vertices) {
		t.Fatal("zone depends on call order")
	}
}

func TestStoresAreInTheirCity(t *testing.T) {
	g := mustNew(t, small())
	cities := map[int32]City{}
	for _, c := range g.Config().Cities {
		cities[c.ID] = c
	}
	perCity := map[int32]int{}
	var prev int64
	for s := range g.Stores() {
		if s.ID != prev+1 {
			t.Fatalf("store ids not consecutive: %d after %d", s.ID, prev)
		}
		prev = s.ID
		city, ok := cities[s.CityID]
		if !ok || !s.Pos.Valid() || s.MerchantID < 1 {
			t.Fatalf("bad store %+v", s)
		}
		// 商圈中心在 0.8 倍半径以内，门店再散开几个标准差（最大 2.5 公里），不该离市中心超过 2 倍半径。
		if d := geo.Haversine(city.Center, s.Pos); d > 2*city.RadiusM {
			t.Fatalf("store %d is %.0f m from the center of city %d", s.ID, d, city.ID)
		}
		perCity[s.CityID]++
	}
	// 城市之间按权重分：0.5、0.3、0.2，各留两个百分点的出入。
	total := float64(g.Config().Stores)
	for _, c := range g.Config().Cities {
		if share := float64(perCity[c.ID]) / total; math.Abs(share-c.Weight) > 0.02 {
			t.Errorf("city %d holds %.3f of the stores, want about %.2f", c.ID, share, c.Weight)
		}
	}
}

func TestStoresAreClustered(t *testing.T) {
	// 这份数据存在的理由：格子之间要倾斜。6 位的格子（约 1.2 公里乘 0.6 公里）里，
	// 最挤的格子的门店数应该是中位数的几十倍。均匀分布时两者差不多。
	g := mustNew(t, small())
	perCell := map[string]int{}
	for s := range g.Stores() {
		perCell[geo.Encode(s.Pos, 6)]++
	}
	counts := make([]int, 0, len(perCell))
	for _, n := range perCell {
		counts = append(counts, n)
	}
	slices.Sort(counts)
	median, top := counts[len(counts)/2], counts[len(counts)-1]
	if top < 30*median {
		t.Errorf("densest cell has %d stores, median cell %d: not skewed enough", top, median)
	}
	t.Logf("%d cells, median %d, p99 %d, max %d", len(counts), median, counts[len(counts)*99/100], top)
}

// segmentsCross 报告线段 ab 和 cd 是不是相交在各自的内部（共用端点的相邻边不算）。
func segmentsCross(a, b, c, d geo.Point) bool {
	cross := func(o, p, q geo.Point) float64 {
		return (p.Lng-o.Lng)*(q.Lat-o.Lat) - (p.Lat-o.Lat)*(q.Lng-o.Lng)
	}
	d1, d2 := cross(c, d, a), cross(c, d, b)
	d3, d4 := cross(a, b, c), cross(a, b, d)
	return d1*d2 < 0 && d3*d4 < 0
}

// signedArea 是多边形的有向面积（度的平方）：逆时针为正。
func signedArea(vs []geo.Point) float64 {
	sum := 0.0
	for i, v := range vs {
		w := vs[(i+1)%len(vs)]
		sum += v.Lng*w.Lat - w.Lng*v.Lat
	}
	return sum / 2
}

func TestZonesAreSimplePolygonsAroundTheStore(t *testing.T) {
	g := mustNew(t, small())
	concave := 0
	checked := 0
	for s := range g.Stores() {
		if s.ID%10 != 0 {
			continue
		}
		checked++
		z := g.Zone(s)
		n := len(z.Vertices)
		if z.StoreID != s.ID || n < 6 || n > 12 {
			t.Fatalf("store %d: zone %+v", s.ID, z)
		}
		for i, v := range z.Vertices {
			// 顶点离门店 2 到 5 公里，缩进去的最少是 2 公里的三成。平面近似有一点出入。
			if d := geo.Haversine(s.Pos, v); d < 590 || d > 5010 {
				t.Fatalf("store %d: vertex %d is %.0f m from the store", s.ID, i, d)
			}
			// 不相邻的两条边不能相交。
			for j := i + 2; j < n; j++ {
				if i == 0 && j == n-1 {
					continue // 首尾两条边是相邻的
				}
				if segmentsCross(v, z.Vertices[(i+1)%n], z.Vertices[j], z.Vertices[(j+1)%n]) {
					t.Fatalf("store %d: edges %d and %d cross", s.ID, i, j)
				}
			}
		}
		if signedArea(z.Vertices) <= 0 {
			t.Fatalf("store %d: vertices are not counter-clockwise", s.ID)
		}
		// 凹的顶点：在逆时针的多边形里向右拐。
		for i := range n {
			a, b, c := z.Vertices[(i+n-1)%n], z.Vertices[i], z.Vertices[(i+1)%n]
			if (b.Lng-a.Lng)*(c.Lat-b.Lat)-(b.Lat-a.Lat)*(c.Lng-b.Lng) < 0 {
				concave++
				break
			}
		}
	}
	// 大多数范围应该是凹的：只有凸多边形的数据测不出点在多边形内的判断。
	if concave < checked/2 {
		t.Errorf("only %d of %d zones are concave", concave, checked)
	}
}

func TestRiders(t *testing.T) {
	g := mustNew(t, small())
	n := 0
	for r := range g.Riders() {
		n++
		if r.ID != int64(n) || !r.Pos.Valid() || r.CityID < 1 {
			t.Fatalf("bad rider %+v (index %d)", r, n)
		}
	}
	if n != g.Config().Riders {
		t.Errorf("generated %d riders, want %d", n, g.Config().Riders)
	}
}

func TestIterationStopsEarly(t *testing.T) {
	g := mustNew(t, small())
	n := 0
	for range g.Stores() {
		if n++; n == 10 {
			break
		}
	}
	for range g.Riders() {
		break
	}
}

func TestHotspots(t *testing.T) {
	g := mustNew(t, small())
	for _, c := range g.Config().Cities {
		hs := g.Hotspots(c.ID)
		if len(hs) != c.Hotspots {
			t.Errorf("city %d: %d hotspots, want %d", c.ID, len(hs), c.Hotspots)
		}
	}
	if hs := g.Hotspots(999); len(hs) != 0 {
		t.Errorf("unknown city has hotspots: %v", hs)
	}
}

func TestValidate(t *testing.T) {
	mutate := func(f func(*Config)) Config {
		cfg := Default()
		cfg.Cities = slices.Clone(cfg.Cities)
		f(&cfg)
		return cfg
	}
	bad := map[string]Config{
		"no cities":        mutate(func(c *Config) { c.Cities = nil }),
		"negative stores":  mutate(func(c *Config) { c.Stores = -1 }),
		"uniform share":    mutate(func(c *Config) { c.UniformShare = 1.5 }),
		"duplicate city":   mutate(func(c *Config) { c.Cities[1].ID = c.Cities[0].ID }),
		"invalid center":   mutate(func(c *Config) { c.Cities[0].Center.Lat = 91 }),
		"zero radius":      mutate(func(c *Config) { c.Cities[0].RadiusM = 0 }),
		"no hotspots":      mutate(func(c *Config) { c.Cities[0].Hotspots = 0 }),
		"zero weight":      mutate(func(c *Config) { c.Cities[0].Weight = 0 }),
		"NaN weight":       mutate(func(c *Config) { c.Cities[0].Weight = math.NaN() }),
		"oversized radius": mutate(func(c *Config) { c.Cities[0].RadiusM = 1e6 }),
	}
	for name, cfg := range bad {
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
	if _, err := New(Default()); err != nil {
		t.Errorf("default config: %v", err)
	}
}

func TestMerchants(t *testing.T) {
	// 0 沿用“门店数除以 5”：和显式写成门店数除以 5 的配置生成同一份数据。
	cfg := small()
	def := slices.Collect(mustNew(t, cfg).Stores())
	cfg.Merchants = cfg.Stores / 5
	if !slices.Equal(def, slices.Collect(mustNew(t, cfg).Stores())) {
		t.Fatal("Merchants=0 differs from Merchants=Stores/5")
	}
	maxID := int64(0)
	for _, s := range def {
		maxID = max(maxID, s.MerchantID)
	}
	if maxID < 3_000 || maxID > int64(cfg.Stores/5) {
		t.Fatalf("default merchant ids reach %d, want about %d", maxID, cfg.Stores/5)
	}

	// Merchants=2：商家号只有 1 和 2，且两个都出现；门店的位置不受影响。
	cfg.Merchants = 2
	few := slices.Collect(mustNew(t, cfg).Stores())
	seen := map[int64]int{}
	for i, s := range few {
		seen[s.MerchantID]++
		if s.ID != def[i].ID || s.CityID != def[i].CityID || s.Pos != def[i].Pos {
			t.Fatalf("store %d: Merchants changed more than the merchant id", s.ID)
		}
	}
	if len(seen) != 2 || seen[1] == 0 || seen[2] == 0 {
		t.Fatalf("merchant ids = %v, want exactly 1 and 2", seen)
	}

	cfg.Merchants = -1
	if _, err := New(cfg); err == nil {
		t.Fatal("negative merchants accepted")
	}
}
