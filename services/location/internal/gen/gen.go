// Package gen 生成门店、配送范围、骑手的模拟数据。
//
// 同一份 Config 每次生成完全相同的数据（随机数只来自 Config.Seed），基准才能重复、对拍失败了才能复现。
// 它只管“生成”，不碰数据库：写库的是 cmd/location-seed，测试和基准直接拿这里的结果用。
package gen

import (
	"cmp"
	"errors"
	"fmt"
	"iter"
	"math"
	"math/rand/v2"
	"slices"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

// City 是一个城市的形状：一个中心、一个大致的半径、若干个商圈。
type City struct {
	ID     int32
	Name   string
	Center geo.Point
	// RadiusM 是城区的半径。均匀撒的那部分门店落在这个圆里，商圈的中心也在这个圆里。
	RadiusM float64
	// Hotspots 是商圈的个数。
	Hotspots int
	// Weight 是这个城市占全部门店和骑手的比例（各城市的 Weight 不必加起来等于 1，按比例分）。
	Weight float64
}

// Config 决定生成什么。零值不能用，从 Default 改。
type Config struct {
	Seed   uint64
	Cities []City
	Stores int
	Riders int
	// Merchants 是商家数，商家号取 [1, Merchants]。0 表示沿用“门店数除以 5”（平均一个商家 5 家店）。
	// 压测时给一个很小的数（比如 2），任何一个 SKU 都能配上很多家门店。
	Merchants int
	// UniformShare 是不属于任何商圈、均匀撒在全城的门店的比例。
	UniformShare float64
}

// Default 是设计文档 10a 第 3 节定的规模：3 个城市、10 万家门店、5 万名骑手，一成的门店均匀分布。
//
// 城市的中心取的是三个真实城市的市中心，只是为了让纬度有差别（北纬 22 度到 40 度，同一个长度的 GeoHash 格子
// 宽度差 17%）；商圈的位置是随机的，和真实的商圈没有关系。
func Default() Config {
	return Config{
		Seed: 20261130,
		Cities: []City{
			{ID: 1, Name: "shanghai", Center: geo.Point{Lat: 31.2304, Lng: 121.4737}, RadiusM: 25000, Hotspots: 12, Weight: 0.5},
			{ID: 2, Name: "beijing", Center: geo.Point{Lat: 39.9042, Lng: 116.4074}, RadiusM: 25000, Hotspots: 10, Weight: 0.3},
			{ID: 3, Name: "shenzhen", Center: geo.Point{Lat: 22.5431, Lng: 114.0579}, RadiusM: 18000, Hotspots: 8, Weight: 0.2},
		},
		Stores:       100_000,
		Riders:       50_000,
		UniformShare: 0.1,
	}
}

// Validate 检查配置能不能用。
func (c Config) Validate() error {
	if len(c.Cities) == 0 {
		return errors.New("gen: no cities")
	}
	if c.Stores < 0 || c.Riders < 0 || c.Merchants < 0 {
		return fmt.Errorf("gen: negative counts (stores %d, riders %d, merchants %d)", c.Stores, c.Riders, c.Merchants)
	}
	if c.UniformShare < 0 || c.UniformShare > 1 {
		return fmt.Errorf("gen: uniform share %v out of [0, 1]", c.UniformShare)
	}
	seen := map[int32]bool{}
	for _, city := range c.Cities {
		switch {
		case seen[city.ID]:
			return fmt.Errorf("gen: duplicate city id %d", city.ID)
		case !city.Center.Valid():
			return fmt.Errorf("gen: city %d: invalid center %+v", city.ID, city.Center)
		case city.RadiusM <= 0 || city.RadiusM > 100_000:
			return fmt.Errorf("gen: city %d: radius %v m out of (0, 100km]", city.ID, city.RadiusM)
		case city.Hotspots < 1:
			return fmt.Errorf("gen: city %d: needs at least one hotspot", city.ID)
		case !(city.Weight > 0):
			return fmt.Errorf("gen: city %d: weight must be positive", city.ID)
		}
		seen[city.ID] = true
	}
	return nil
}

// Store 是一家门店。
type Store struct {
	ID         int64
	MerchantID int64
	CityID     int32
	Pos        geo.Point
}

// Zone 是一家门店的配送范围：一个简单多边形（不自相交），顶点按逆时针排，首尾不重复。
type Zone struct {
	StoreID  int64
	Vertices []geo.Point
}

// Rider 是一名骑手和他的初始位置。
type Rider struct {
	ID     int64
	CityID int32
	Pos    geo.Point
}

// Hotspot 是一个商圈：中心、门店散开的程度、热度。
type Hotspot struct {
	Center geo.Point
	// SigmaM 是门店到商圈中心的距离在东西、南北两个方向上的标准差。
	SigmaM float64
	// weight 是这个商圈在城市里的相对热度。
	weight float64
}

// Generator 按一份配置生成数据。方法之间互不影响：先调哪个、调几次，结果都一样。
type Generator struct {
	cfg      Config
	hotspots map[int32][]Hotspot
}

// 每一类数据用自己的随机数流（PCG 的第二个种子不同），加骑手不会改变门店。
const (
	streamHotspots = 1 + iota
	streamStores
	streamRiders
	streamZones
)

// New 创建生成器。
func New(cfg Config) (*Generator, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	g := &Generator{cfg: cfg, hotspots: make(map[int32][]Hotspot, len(cfg.Cities))}
	r := rand.New(rand.NewPCG(cfg.Seed, streamHotspots)) //nolint:gosec // 要的就是可重复的伪随机数
	for _, city := range cfg.Cities {
		hs := make([]Hotspot, city.Hotspots)
		for i := range hs {
			hs[i] = Hotspot{
				// 商圈的中心偏向市中心：半径取均匀随机数而不是它的平方根，圆心附近更密。
				Center: polar(city.Center, r.Float64()*city.RadiusM*0.8, r.Float64()*2*math.Pi),
				// 有的商圈是一条街（几百米），有的是一片（两三公里）。
				SigmaM: 400 + r.Float64()*2100,
				// 热度按 1/(排名) 递减（Zipf）：最热的商圈的门店数是第十名的十倍。
				// 均匀的热度测不出“一个格子里的门店数是别的格子的上百倍”这种倾斜。
				weight: 1 / float64(i+1),
			}
		}
		g.hotspots[city.ID] = hs
	}
	return g, nil
}

// Config 返回生成器用的配置。
func (g *Generator) Config() Config { return g.cfg }

// Hotspots 返回一个城市的商圈，按热度从高到低。基准用它取“商圈中心”的查询点。
func (g *Generator) Hotspots(cityID int32) []Hotspot {
	return slices.Clone(g.hotspots[cityID])
}

// polar 返回从 center 沿方位角 bearing 走 distM 米的点（平面近似，城市的尺度上够用）。
func polar(center geo.Point, distM, bearing float64) geo.Point {
	return geo.Offset(center, distM*math.Sin(bearing), distM*math.Cos(bearing))
}

// pickCity 按 Weight 选一个城市。
func (g *Generator) pickCity(r *rand.Rand) City {
	total := 0.0
	for _, c := range g.cfg.Cities {
		total += c.Weight
	}
	x := r.Float64() * total
	for _, c := range g.cfg.Cities {
		if x < c.Weight {
			return c
		}
		x -= c.Weight
	}
	return g.cfg.Cities[len(g.cfg.Cities)-1]
}

// position 在一个城市里取一个位置：uniformShare 的概率均匀撒在全城，其余的落在某个商圈周围。
func (g *Generator) position(r *rand.Rand, city City, uniformShare float64) geo.Point {
	if r.Float64() < uniformShare {
		// 圆里均匀分布：半径要取随机数的平方根，否则圆心附近会更密（面积和半径的平方成正比）。
		return polar(city.Center, city.RadiusM*math.Sqrt(r.Float64()), r.Float64()*2*math.Pi)
	}
	hs := g.hotspots[city.ID]
	total := 0.0
	for _, h := range hs {
		total += h.weight
	}
	x := r.Float64() * total
	h := hs[len(hs)-1]
	for _, cand := range hs {
		if x < cand.weight {
			h = cand
			break
		}
		x -= cand.weight
	}
	return geo.Offset(h.Center, r.NormFloat64()*h.SigmaM, r.NormFloat64()*h.SigmaM)
}

// Stores 依次生成全部门店，门店号从 1 开始连续。
func (g *Generator) Stores() iter.Seq[Store] {
	return func(yield func(Store) bool) {
		r := rand.New(rand.NewPCG(g.cfg.Seed, streamStores)) //nolint:gosec // 同上
		// 没指定商家数时平均一个商家 5 家店。
		merchants := int64(max(cmp.Or(g.cfg.Merchants, g.cfg.Stores/5), 1))
		for i := range g.cfg.Stores {
			city := g.pickCity(r)
			s := Store{
				ID:         int64(i + 1),
				MerchantID: 1 + r.Int64N(merchants),
				CityID:     city.ID,
				Pos:        g.position(r, city, g.cfg.UniformShare),
			}
			if !yield(s) {
				return
			}
		}
	}
}

// Riders 依次生成全部骑手，骑手号从 1 开始连续。骑手比门店散一些（三成不在商圈里）：他们在路上。
func (g *Generator) Riders() iter.Seq[Rider] {
	return func(yield func(Rider) bool) {
		r := rand.New(rand.NewPCG(g.cfg.Seed, streamRiders)) //nolint:gosec // 同上
		for i := range g.cfg.Riders {
			city := g.pickCity(r)
			rd := Rider{ID: int64(i + 1), CityID: city.ID, Pos: g.position(r, city, 0.3)}
			if !yield(rd) {
				return
			}
		}
	}
}

// Zone 生成一家门店的配送范围。只由种子和门店决定，和调用的顺序无关。
//
// 形状是“星形”的：从门店向四周按角度递增的方向各走一段距离得到顶点（6 到 12 个，2 到 5 公里）。
// 角度严格递增、每个顶点都从门店直接看得见，所以边不会相交；约三分之一的顶点缩到一半以内的距离，
// 多边形因此是凹的（河、高架、另一家店的地盘把范围咬掉一块）。凹多边形才测得出点在多边形内的判断对不对：
// 对凸多边形成立的很多偷懒做法（比如只看点在每条边的同一侧）在凹的上面是错的。
func (g *Generator) Zone(s Store) Zone {
	// 每家店一个独立的随机数流：PCG 的第二个种子里带着门店号（左移 8 位，不和上面几个流的编号撞）。
	r := rand.New(rand.NewPCG(g.cfg.Seed, streamZones+uint64(s.ID)<<8)) //nolint:gosec // 同上
	n := 6 + r.IntN(7)
	step := 2 * math.Pi / float64(n)
	start := r.Float64() * 2 * math.Pi
	vs := make([]geo.Point, n)
	for i := range vs {
		// 每个顶点在自己那一份角度里抖动，最多占 80%，相邻的两个顶点不会重合或者换了顺序。
		// 方位角是顺时针的，所以倒着排，让顶点按逆时针。
		bearing := start - (float64(i)+0.1+0.8*r.Float64())*step
		dist := 2000 + r.Float64()*3000
		if r.IntN(3) == 0 {
			dist *= 0.3 + 0.2*r.Float64()
		}
		vs[i] = polar(s.Pos, dist, bearing)
	}
	return Zone{StoreID: s.ID, Vertices: vs}
}
