package geo

import (
	"fmt"
	"math"
)

// GeoHash 把一个坐标变成一个字符串，性质是：**前缀相同的坐标在同一个格子里**，前缀越长格子越小。
// 这样“某个格子里的所有点”就是一次字符串前缀查询，普通的 B+ 树索引就能做。
//
// 做法是二分。经度的范围 [-180, 180] 对半分，点在右半边记 1、左半边记 0，然后在点所在的那一半里接着分；
// 纬度 [-90, 90] 同样。两串二进制位交错起来（经度在前：第 0、2、4… 位是经度，第 1、3、5… 位是纬度），
// 每 5 位查表变成一个字符（32 个字符的表，去掉了容易看错的 a、i、l、o）。
//
// 交错的意思是把二维的格子编号拉成一维的，走的是 Z 字形（Z-order 曲线）。Z 字形的毛病就是 GeoHash 的
// 边界问题：一维上相邻的一定在二维上挨着，反过来不成立。Z 字每走完一个小块要跳到下一个小块的开头，
// 跳过去的那条边两侧的点离得很近，编号却差得很远；跨过赤道或本初子午线的两个点连第一个字符都不同。
// 所以查附近不能只查圆心所在的格子，要把周围 8 个格子一起查（Cover）。

// MaxPrecision 是支持的最长的 GeoHash：12 个字符 60 位，格子约 3.7 厘米乘 1.9 厘米。
const MaxPrecision = 12

const base32 = "0123456789bcdefghjkmnpqrstuvwxyz"

// base32Index 是 base32 的反查表，不在表里的字符是 -1。
var base32Index = func() (t [256]int8) {
	for i := range t {
		t[i] = -1
	}
	for i := range len(base32) {
		t[base32[i]] = int8(i)
	}
	return t
}()

// cell 是一个格子在网格里的行列号。precision 个字符共 5×precision 位，经度在前，
// 所以总位数是奇数（长度是奇数）时经度比纬度多一位。经度的范围是纬度的 2 倍，于是：
//   - 长度是奇数：经度多分了一次，每格的经度跨度和纬度跨度相等，在赤道上是正方形（5 位：4.9 公里见方）。
//   - 长度是偶数：两边分的次数一样，每格的经度跨度是纬度跨度的 2 倍，在赤道上是 2:1 的长方形（6 位：1.2 公里乘 0.6 公里）。
//
// 离开赤道后经度方向按 cos(纬度) 变窄，见 PrecisionFor。
type cell struct {
	lat, lng         uint64 // 行号（从南往北）、列号（从西往东）
	latBits, lngBits uint
}

func bitsFor(precision int) (latBits, lngBits uint) {
	total := uint(5 * precision)
	return total / 2, (total + 1) / 2
}

// Encode 返回坐标的 GeoHash，precision 是字符数，在 [1, MaxPrecision] 以内。调用方保证坐标合法（Point.Valid）。
//
// 每一步和区间的中点比较，中点都是 180 乘上一个二进制小数，在 float64 里是精确的，所以一个点落在哪个格子
// 没有浮点误差：它一定在 cellBox 给出的那个矩形里（左闭右开；纬度 90 和经度 180 归最后一格）。
func Encode(p Point, precision int) string {
	c := cellOf(p, precision)
	return c.String()
}

func cellOf(p Point, precision int) cell {
	latBits, lngBits := bitsFor(precision)
	c := cell{latBits: latBits, lngBits: lngBits}
	lo, hi := -180.0, 180.0
	for range lngBits {
		mid := (lo + hi) / 2
		c.lng <<= 1
		if p.Lng >= mid {
			c.lng |= 1
			lo = mid
		} else {
			hi = mid
		}
	}
	lo, hi = -90.0, 90.0
	for range latBits {
		mid := (lo + hi) / 2
		c.lat <<= 1
		if p.Lat >= mid {
			c.lat |= 1
			lo = mid
		} else {
			hi = mid
		}
	}
	return c
}

// String 把行列号的位交错起来（经度在前），每 5 位一个字符。
func (c cell) String() string {
	total := c.latBits + c.lngBits
	var buf [MaxPrecision]byte
	var ch byte
	latLeft, lngLeft := c.latBits, c.lngBits
	for i := range total {
		ch <<= 1
		if i%2 == 0 {
			lngLeft--
			ch |= byte(c.lng >> lngLeft & 1) //nolint:gosec // 只取一位
		} else {
			latLeft--
			ch |= byte(c.lat >> latLeft & 1) //nolint:gosec // 只取一位
		}
		if i%5 == 4 {
			buf[i/5] = base32[ch]
			ch = 0
		}
	}
	return string(buf[:total/5])
}

// parseCell 是 String 的逆运算。
func parseCell(hash string) (cell, error) {
	if len(hash) == 0 || len(hash) > MaxPrecision {
		return cell{}, fmt.Errorf("geohash %q: length must be in 1..%d", hash, MaxPrecision)
	}
	latBits, lngBits := bitsFor(len(hash))
	c := cell{latBits: latBits, lngBits: lngBits}
	bit := 0
	for i := range len(hash) {
		v := base32Index[hash[i]]
		if v < 0 {
			return cell{}, fmt.Errorf("geohash %q: invalid character %q", hash, hash[i])
		}
		for shift := 4; shift >= 0; shift-- {
			b := uint64(v >> shift & 1) //nolint:gosec // v 在 0..31 之间，只取一位
			if bit%2 == 0 {
				c.lng = c.lng<<1 | b
			} else {
				c.lat = c.lat<<1 | b
			}
			bit++
		}
	}
	return c, nil
}

// box 返回格子盖住的矩形。行列号乘 180 不超过 2^38，除以 2 的幂是精确的，所以边界和 Encode 里二分用的中点完全一致。
func (c cell) box() Box {
	latStep := 180 / float64(uint64(1)<<c.latBits)
	lngStep := 360 / float64(uint64(1)<<c.lngBits)
	return Box{
		MinLat: -90 + float64(c.lat)*latStep,
		MaxLat: -90 + float64(c.lat+1)*latStep,
		MinLng: -180 + float64(c.lng)*lngStep,
		MaxLng: -180 + float64(c.lng+1)*lngStep,
	}
}

// DecodeBox 返回一个 GeoHash 的格子盖住的矩形。
func DecodeBox(hash string) (Box, error) {
	c, err := parseCell(hash)
	if err != nil {
		return Box{}, err
	}
	return c.box(), nil
}

// Neighbors 返回一个格子周围的格子（不含它自己），最多 8 个。
//
// 在行列号上加减一，再编码回去。两个边界：
//   - 经度是首尾相接的：最东一列的东边是最西一列（跨 180 度经线），列号取模。
//   - 纬度不是：最北一行的北边没有格子（那是北极点），所以贴着两极的格子只有 5 个邻居。
//
// 常见的另一种写法是查两张“邻居表”递归地改最后一个字符，看不出在做什么，也容易在 180 度经线上出错。
func Neighbors(hash string) ([]string, error) {
	c, err := parseCell(hash)
	if err != nil {
		return nil, err
	}
	return c.neighbors(nil), nil
}

func (c cell) neighbors(out []string) []string {
	// 行列号最多 30 位，全部用无符号数算：“减一”写成“加上总数减一再取模”，不经过负数。
	rows, cols := uint64(1)<<c.latBits, uint64(1)<<c.lngBits
	for _, dLat := range [3]uint64{rows - 1, 0, 1} { // 南、同一行、北
		lat := c.lat + dLat
		// 行号不绕回：最南一行往南、最北一行往北都没有格子。
		if (dLat == rows-1 && c.lat == 0) || (dLat == 1 && c.lat == rows-1) {
			continue
		}
		for _, dLng := range [3]uint64{cols - 1, 0, 1} { // 西、同一列、东
			if dLat == 0 && dLng == 0 {
				continue
			}
			n := c
			n.lat = lat % rows
			// 列号绕回。长度至少是 1 时一共有 8 列，三个列号互不相同，不会出现重复的邻居。
			n.lng = (c.lng + dLng) % cols
			out = append(out, n.String())
		}
	}
	return out
}

// PrecisionFor 返回查一个圆应该用的 GeoHash 长度：格子的高和宽都不小于圆在那个方向上伸出的距离时，
// 最长（格子最小）的那个长度，不超过 maxPrecision。这时圆心所在的格子加上周围 8 个一定盖住整个圆：
// 圆心在中间那格里，圆向任何一个方向伸出去都不超过一个格子的边长，出不了外面那一圈。
//
// 返回 0 表示没有这样的长度（圆盖住了极点，或者大到连最粗的格子也不够），只能全部扫一遍。
//
// 为什么要按纬度算而不是查一张“长度对应多少公里”的表：格子的经度跨度是固定的度数，
// 换成米要乘 cos(纬度)。同一个长度的格子在赤道上宽 4.9 公里，在北纬 60 度只有 2.4 公里。
// 按赤道的表选长度，到了高纬度圆就会从格子的东西两侧漏出去。
func PrecisionFor(center Point, radiusM float64, maxPrecision int) int {
	// 半径放大一点点再比（见 slack）：恰好相等时宁可多用一档更粗的格子，不能漏。
	delta := slack(radiusM / EarthRadiusM)
	span, ok := lngSpan(rad(center.Lat), delta)
	if !ok {
		return 0
	}
	needLat, needLng := deg(delta), deg(span)
	for p := min(maxPrecision, MaxPrecision); p >= 1; p-- {
		latBits, lngBits := bitsFor(p)
		height := 180 / float64(uint64(1)<<latBits)
		width := 360 / float64(uint64(1)<<lngBits)
		if height >= needLat && width >= needLng {
			return p
		}
	}
	return 0
}

// Cover 返回一组 GeoHash 前缀，它们的格子合起来盖住以 center 为圆心、radiusM 为半径的圆。
// 返回一个空字符串表示“所有格子”（见 PrecisionFor 返回 0 的情况）。
//
// 先取圆心的格子和周围 8 个，再去掉和圆的外接矩形不相交的。圆心在格子正中、半径又比格子小得多时
// 只剩 1 个；贴着一条边时剩 2 个，贴着角时剩 4 个。去掉的格子里不可能有圆里的点（圆在外接矩形里），
// 所以不影响正确性，只是少查几个前缀。
func Cover(center Point, radiusM float64, maxPrecision int) []string {
	return cover(center, radiusM, maxPrecision, true)
}

// CoverUnpruned 和 Cover 一样，但不去掉任何格子：总是圆心的格子加上全部邻居（教科书上的“查 9 个格子”）。
// 只给基准用，量“去掉不相交的格子”省了多少。
func CoverUnpruned(center Point, radiusM float64, maxPrecision int) []string {
	return cover(center, radiusM, maxPrecision, false)
}

func cover(center Point, radiusM float64, maxPrecision int, prune bool) []string {
	p := PrecisionFor(center, radiusM, maxPrecision)
	if p == 0 {
		return []string{""}
	}
	c := cellOf(center, p)
	out := make([]string, 0, 9)
	out = append(out, c.String())
	if !prune {
		return c.neighbors(out)
	}
	bbox := BoundingBox(center, radiusM)
	for _, h := range c.neighbors(make([]string, 0, 8)) {
		n, err := parseCell(h)
		if err != nil {
			// neighbors 的输出是 String 编出来的，不会解不开。
			panic(fmt.Sprintf("geo: neighbor %q of %q: %v", h, c.String(), err))
		}
		if boxesIntersect(n.box(), bbox) {
			out = append(out, h)
		}
	}
	return out
}

// CoverBox 返回一组 GeoHash 前缀，它们的格子合起来盖住矩形 box：在前缀不超过 maxCells 个的前提下选最长的（格子最小的）那一档。
// 运维地图按视野查门店用（ADR-0085）：视野是矩形，用 Cover 要先套一个外接圆，会多取出将近一倍的面积。
//
// box 必须是合法的、不跨 180 度经线的（MinLng 不大于 MaxLng）。maxCells 不到 32（一个字符的全部格子）时，
// 大的矩形可能哪一档都放不下，这时返回一个空字符串，表示“所有格子”，和 Cover 一样。
func CoverBox(box Box, maxCells, maxPrecision int) []string {
	for p := min(maxPrecision, MaxPrecision); p >= 1; p-- {
		// 行列号随坐标单调不减，所以矩形里的点的行列号一定在两个角的行列号之间。
		sw := cellOf(Point{Lat: box.MinLat, Lng: box.MinLng}, p)
		ne := cellOf(Point{Lat: box.MaxLat, Lng: box.MaxLng}, p)
		// 行列号各不超过 30 位，乘起来不会溢出。
		if (ne.lat-sw.lat+1)*(ne.lng-sw.lng+1) > uint64(max(maxCells, 0)) {
			continue
		}
		var out []string
		c := sw
		for c.lat = sw.lat; c.lat <= ne.lat; c.lat++ {
			for c.lng = sw.lng; c.lng <= ne.lng; c.lng++ {
				out = append(out, c.String())
			}
		}
		return out
	}
	return []string{""}
}

// boxesIntersect 报告格子 a 和矩形 b 有没有公共点。a 是 GeoHash 的格子，不跨 180 度经线；b 可能跨。
// 边界相碰算相交：宁可多查。
func boxesIntersect(a, b Box) bool {
	if a.MaxLat < b.MinLat || a.MinLat > b.MaxLat {
		return false
	}
	overlap := func(minLng, maxLng float64) bool { return a.MaxLng >= minLng && a.MinLng <= maxLng }
	if b.MinLng <= b.MaxLng {
		return overlap(b.MinLng, b.MaxLng)
	}
	return overlap(b.MinLng, 180) || overlap(-180, b.MaxLng)
}

// CellSizeM 返回长度为 precision 的格子在纬度 lat 上的高和宽，米。给日志、基准和文档里的表用。
func CellSizeM(precision int, lat float64) (heightM, widthM float64) {
	latBits, lngBits := bitsFor(precision)
	heightM = rad(180/float64(uint64(1)<<latBits)) * EarthRadiusM
	widthM = rad(360/float64(uint64(1)<<lngBits)) * EarthRadiusM * math.Cos(rad(lat))
	return heightM, widthM
}
