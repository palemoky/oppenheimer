package rider

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

// 这个文件是给运维地图读位置索引用的（ADR-0085）：一个城市里、一个矩形里现在有哪些骑手。
// 只读，不碰上报、下线、查附近那三个脚本，也不往 Redis 里多写任何东西。
//
// 做法靠的是 GEO 的存法：GEO 就是一个有序集合，成员的分数是把经纬度各切 26 刀、
// 再把两串 26 位按“经度、纬度、经度、纬度……”交错成的 52 位整数（经度占高位）。
// 所以“分数的前 n 位相同”就是“在同一个格子里”，一个格子对应分数上连续的一段：
//
//	一个格子里有多少名骑手  = ZCOUNT geo 这一段的下界 上界     O(log N)，不取成员
//	一个格子里是哪些骑手    = ZRANGE geo 下界 上界 BYSCORE WITHSCORES，坐标从分数解出来
//
// 和标准的 GeoHash 只有一处不同：Redis 的纬度范围是 ±85.05112878（Web 墨卡托的边界），不是 ±90，
// 所以这里的格子和 geo 包里 GeoHash 的格子对不齐，编码和解码要按 Redis 的范围另算一遍。
// 测试里拿真的 Redis 对拍（ZSCORE、GEOPOS），Redis 改了存法的话测试会先坏。
const (
	geoLatMin = -MaxAbsLat
	geoLatMax = MaxAbsLat
	geoLngMin = -180.0
	geoLngMax = 180.0

	// geoStep 是经度、纬度各自的位数，scoreBits 是分数的总位数。
	geoStep   = 26
	scoreBits = 2 * geoStep

	// extentCells、extentRounds 是 Extent 每一轮数多少个格子、最多数几轮。
	// 一轮 256 个格子把范围的每条边缩到十六分之一上下，从整个地球到一个城市三四轮就够。
	extentCells  = 256
	extentRounds = 5
)

// ErrBadBox 表示矩形不能用：不是合法的坐标、下界大于上界，或者跨过了 180 度经线。
var ErrBadBox = errors.New("rider: box must be valid, have min <= max, and not cross the antimeridian")

// axisIndex 把 [lo, hi] 均分成 2^bits 份，返回 v 落在第几份（从 0 起）。超出范围的按边界算。
//
// 和 Redis 的算法一致：它先算 26 位的序号，粗的格子取这个序号的高几位。乘以 2 的幂在浮点数上是精确的，
// 所以“直接按 bits 位算”和“算出 26 位再右移”得到同一个数。
func axisIndex(v, lo, hi float64, bits uint) uint64 {
	v = min(max(v, lo), hi)
	i := uint64((v - lo) / (hi - lo) * float64(uint64(1)<<bits))
	// v 正好等于 hi 时算出来是 2^bits，归到最后一份里。
	return min(i, uint64(1)<<bits-1)
}

// interleave 把经度的序号 x 和纬度的序号 y 交错成 bits 位的前缀，经度在先。
// bits 是奇数时经度比纬度多一位。
func interleave(x, y uint64, bits uint) uint64 {
	lngBits, latBits := (bits+1)/2, bits/2
	var p uint64
	for i := range bits {
		if i%2 == 0 {
			lngBits--
			p = p<<1 | x>>lngBits&1
		} else {
			latBits--
			p = p<<1 | y>>latBits&1
		}
	}
	return p
}

// scoreOf 返回 Redis 的 GEOADD 给这个坐标算的分数。只有测试用它（对拍 ZSCORE），留在这里是为了和 pointOf 成对。
func scoreOf(p geo.Point) uint64 {
	return interleave(axisIndex(p.Lng, geoLngMin, geoLngMax, geoStep), axisIndex(p.Lat, geoLatMin, geoLatMax, geoStep), scoreBits)
}

// pointOf 从分数解出坐标：52 位的格子（赤道上约 0.6 米乘 0.3 米）的中心，和 GEOPOS 返回的是同一个点。
func pointOf(score uint64) geo.Point {
	var x, y uint64
	for i := range uint(geoStep) {
		y |= score >> (2 * i) & 1 << i
		x |= score >> (2*i + 1) & 1 << i
	}
	g := grid{bits: scoreBits}
	b := g.box(x, y)
	return geo.Point{Lat: (b.MinLat + b.MaxLat) / 2, Lng: (b.MinLng + b.MaxLng) / 2}
}

// grid 是盖住一个矩形的一组格子：前缀 bits 位，经度的序号从 x0 到 x1，纬度的序号从 y0 到 y1，都含两端。
type grid struct {
	bits           uint
	x0, x1, y0, y1 uint64
}

func (g grid) lngBits() uint { return (g.bits + 1) / 2 }
func (g grid) latBits() uint { return g.bits / 2 }

// size 是格子的个数。最大是 2^26 乘 2^26，不会溢出。
func (g grid) size() uint64 { return (g.x1 - g.x0 + 1) * (g.y1 - g.y0 + 1) }

// all 按固定的顺序（先纬度后经度）走一遍格子。countCells 返回的计数也是这个顺序。
func (g grid) all() iter.Seq2[uint64, uint64] {
	return func(yield func(cx, cy uint64) bool) {
		for cy := g.y0; cy <= g.y1; cy++ {
			for cx := g.x0; cx <= g.x1; cx++ {
				if !yield(cx, cy) {
					return
				}
			}
		}
	}
}

// scoreRange 返回一个格子在分数上的那一段，含两端。
func (g grid) scoreRange(cx, cy uint64) (lo, hi uint64) {
	shift := scoreBits - g.bits
	lo = interleave(cx, cy, g.bits) << shift
	return lo, lo + uint64(1)<<shift - 1
}

// box 返回一个格子的四条边。
func (g grid) box(cx, cy uint64) geo.Box {
	lngCell := (geoLngMax - geoLngMin) / float64(uint64(1)<<g.lngBits())
	latCell := (geoLatMax - geoLatMin) / float64(uint64(1)<<g.latBits())
	return geo.Box{
		MinLat: geoLatMin + float64(cy)*latCell,
		MaxLat: geoLatMin + float64(cy+1)*latCell,
		MinLng: geoLngMin + float64(cx)*lngCell,
		MaxLng: geoLngMin + float64(cx+1)*lngCell,
	}
}

func gridAt(box geo.Box, bits uint) grid {
	g := grid{bits: bits}
	g.x0 = axisIndex(box.MinLng, geoLngMin, geoLngMax, g.lngBits())
	g.x1 = axisIndex(box.MaxLng, geoLngMin, geoLngMax, g.lngBits())
	g.y0 = axisIndex(box.MinLat, geoLatMin, geoLatMax, g.latBits())
	g.y1 = axisIndex(box.MaxLat, geoLatMin, geoLatMax, g.latBits())
	return g
}

// gridFor 选最细的、格子数不超过 maxCells 的一档。
//
// 位数每多一位，格子在一个方向上对半切一次（先切经度、再切纬度，轮流），所以选出来的格子数在
// maxCells 的一半到 maxCells 之间。位数是奇数时格子在地图上接近正方形（经度多切了一刀，
// 正好抵掉经度范围是纬度范围两倍的那一倍），偶数时是横着的长方形。
func gridFor(box geo.Box, maxCells int) grid {
	for bits := uint(scoreBits); bits > 0; bits-- {
		if g := gridAt(box, bits); g.size() <= uint64(max(maxCells, 1)) {
			return g
		}
	}
	// 0 位：整个范围是一个格子。
	return grid{}
}

// checkBox 核对矩形，并把纬度收到 Redis GEO 的范围里（范围外面不可能有骑手）。
func checkBox(box geo.Box) (geo.Box, error) {
	sw := geo.Point{Lat: box.MinLat, Lng: box.MinLng}
	ne := geo.Point{Lat: box.MaxLat, Lng: box.MaxLng}
	if !sw.Valid() || !ne.Valid() || box.MinLat > box.MaxLat || box.MinLng > box.MaxLng {
		return geo.Box{}, fmt.Errorf("%w: %+v", ErrBadBox, box)
	}
	box.MinLat = min(max(box.MinLat, geoLatMin), geoLatMax)
	box.MaxLat = min(max(box.MaxLat, geoLatMin), geoLatMax)
	return box, nil
}

// Cell 是一个格子和里面的骑手数。
type Cell struct {
	Box   geo.Box
	Count int64
}

// Position 是一名骑手现在的位置。
type Position struct {
	RiderID int64
	// Pos 是索引里存的位置，见 Hit.Pos。
	Pos        geo.Point
	ReportedAt time.Time
	// Busy 表示骑手在 busy 里（有一单派给了他）。只是提示，见 busy.go。
	Busy bool
}

// View 是一个城市在一个矩形里的骑手。骑手多的时候只有每个格子的计数（Cells），少的时候是逐个的骑手（Riders），
// 两样不会同时有。
type View struct {
	// AsOf 是读的时候位置索引的时钟。页面上“多久之前上报的”按它算，不按浏览器的时钟。
	AsOf time.Time
	// Bits 是格子的前缀位数，越大格子越小。
	Bits int
	// Detailed 为 true 时 Riders 有效，否则 Cells 有效。
	Detailed bool
	// Total 在 Detailed 时是矩形里在线的骑手数；否则是各个格子的计数之和，它比矩形里的多：
	// 边上的格子有一部分在矩形外面，而且计数里包括已经过期、还没被清理的骑手（最多晚一个清理间隔）。
	Total int64
	// Cells 只有非空的格子。
	Cells  []Cell
	Riders []Position
}

// View 返回一个城市在 box 里的骑手。格子数不超过 maxCells；格子里的骑手合计不超过 maxPoints 时给出逐个的骑手。
//
// 一共一到三次往返，每次是一个管道，没有脚本：读到的几样东西之间不需要一致（它只是给人看的），
// 所以不值得为它让 Redis 停下来执行一段脚本，上报在同一个实例上每秒上万次。代价是几次往返之间骑手在动：
// 刚进到一个原先是空的格子里的骑手这一次看不到，下一次刷新就有了。
func (x *Index) View(ctx context.Context, cityID int32, box geo.Box, maxCells, maxPoints int) (View, error) {
	box, err := checkBox(box)
	if err != nil {
		return View{}, err
	}
	keys := x.keys(cityID)
	g := gridFor(box, maxCells)
	counts, err := x.countCells(ctx, keys[0], g)
	if err != nil {
		return View{}, err
	}
	v := View{AsOf: x.now(), Bits: int(g.bits)}
	for _, n := range counts {
		v.Total += n
	}
	if v.Total > int64(maxPoints) {
		i := 0
		for cx, cy := range g.all() {
			if counts[i] > 0 {
				v.Cells = append(v.Cells, Cell{Box: g.box(cx, cy), Count: counts[i]})
			}
			i++
		}
		return v, nil
	}
	if v.Riders, err = x.ridersIn(ctx, keys, g, counts, box); err != nil {
		return View{}, err
	}
	v.Detailed, v.Total = true, int64(len(v.Riders))
	return v, nil
}

// countCells 数每个格子里的骑手，顺序和 g.all 一致。一个管道，每个格子一条 ZCOUNT。
func (x *Index) countCells(ctx context.Context, geoKey string, g grid) ([]int64, error) {
	pipe := x.rdb.Pipeline()
	cmds := make([]*redis.IntCmd, 0, g.size())
	for cx, cy := range g.all() {
		lo, hi := g.scoreRange(cx, cy)
		cmds = append(cmds, pipe.ZCount(ctx, geoKey, strconv.FormatUint(lo, 10), strconv.FormatUint(hi, 10)))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("count riders in %d cells: %w", len(cmds), err)
	}
	counts := make([]int64, len(cmds))
	for i, c := range cmds {
		counts[i] = c.Val()
	}
	return counts, nil
}

// ridersIn 取出非空的格子里、落在 box 里、没有过期的骑手。
func (x *Index) ridersIn(ctx context.Context, keys []string, g grid, counts []int64, box geo.Box) ([]Position, error) {
	pipe := x.rdb.Pipeline()
	var ranges []*redis.ZSliceCmd
	i := 0
	for cx, cy := range g.all() {
		if counts[i] > 0 {
			lo, hi := g.scoreRange(cx, cy)
			ranges = append(ranges, pipe.ZRangeArgsWithScores(ctx, redis.ZRangeArgs{
				Key: keys[0], Start: strconv.FormatUint(lo, 10), Stop: strconv.FormatUint(hi, 10), ByScore: true,
			}))
		}
		i++
	}
	if len(ranges) == 0 {
		return nil, nil
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("read riders in %d cells: %w", len(ranges), err)
	}
	var (
		riders  []Position
		members []string
	)
	for _, r := range ranges {
		for _, z := range r.Val() {
			// 分数是 52 位以内的整数，放在 float64 里是精确的。
			pos := pointOf(uint64(z.Score))
			if !box.Contains(pos) {
				continue
			}
			member, _ := z.Member.(string)
			id, err := strconv.ParseInt(member, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("read riders: rider id %q: %w", member, err)
			}
			riders = append(riders, Position{RiderID: id, Pos: pos})
			members = append(members, member)
		}
	}
	if len(riders) == 0 {
		return nil, nil
	}

	// 上报时间和忙不忙各一条 ZMSCORE。成员不在集合里时这一位是 0：
	// 上报时间是 0 说明骑手在两次往返之间下线或者被清理了，不要他；busy 是 0 说明没有被占。
	pipe = x.rdb.Pipeline()
	seen := pipe.ZMScore(ctx, keys[1], members...)
	busy := pipe.ZMScore(ctx, keys[3], members...)
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("read report times of %d riders: %w", len(members), err)
	}
	// 和 Nearby 用同一条界线：派单看不到的骑手，地图上也不画。
	cutoff := x.cutoff()
	online := riders[:0]
	for i, r := range riders {
		at := int64(seen.Val()[i])
		if at < cutoff {
			continue
		}
		r.ReportedAt, r.Busy = time.UnixMilli(at), busy.Val()[i] != 0
		online = append(online, r)
	}
	return online, nil
}

// Extent 返回包住一个城市全部骑手的矩形（由格子拼成，比精确的外接矩形大不到一个格子）。
// 索引里没有这个城市的骑手时 ok 是 false。包括已经过期、还没被清理的骑手。
//
// 地图不知道一个城市在哪（库里没有城市的坐标），打开时靠它定位。做法是从整个地球开始一轮一轮地缩：
// 数一遍格子，取非空格子的外接矩形，再在这个矩形里数更细的格子。
func (x *Index) Extent(ctx context.Context, cityID int32) (box geo.Box, ok bool, err error) {
	geoKey := x.keys(cityID)[0]
	box = geo.Box{MinLat: geoLatMin, MaxLat: geoLatMax, MinLng: geoLngMin, MaxLng: geoLngMax}
	for range extentRounds {
		g := gridFor(box, extentCells)
		counts, err := x.countCells(ctx, geoKey, g)
		if err != nil {
			return geo.Box{}, false, err
		}
		var next geo.Box
		found, i := false, 0
		for cx, cy := range g.all() {
			if counts[i] > 0 {
				b := g.box(cx, cy)
				if !found {
					next, found = b, true
				} else {
					next = geo.Box{
						MinLat: min(next.MinLat, b.MinLat), MaxLat: max(next.MaxLat, b.MaxLat),
						MinLng: min(next.MinLng, b.MinLng), MaxLng: max(next.MaxLng, b.MaxLng),
					}
				}
			}
			i++
		}
		if !found {
			// 第一轮就是空的：没有骑手。后面的轮次里变空了（骑手在两轮之间都下线了）就用上一轮的结果。
			return box, ok, nil
		}
		if ok && next == box {
			break
		}
		box, ok = next, true
	}
	return box, ok, nil
}
