// Package geo 放和存储无关的几何：坐标、球面距离、GeoHash。
package geo

import "math"

// EarthRadiusM 是地球的平均半径（IUGG），米。
//
// MySQL 的 ST_Distance_Sphere 默认用 6370986，Redis GEO 用 6372797.560856，三个数都不一样，
// 差出千分之零点三：10 公里的半径上是 3 米。所以别的存储算出来的距离不能直接当结果，
// 只能当候选，最后一律用这里的 Haversine 再算一遍（ADR-0046 的第 4 条）。
const EarthRadiusM = 6371008.8

// Point 是 WGS84 坐标，单位度。
type Point struct {
	Lat float64
	Lng float64
}

// Valid 报告坐标是不是在合法范围内。NaN 和无穷和任何数比较都是 false，所以也被挡掉。
func (p Point) Valid() bool {
	return p.Lat >= -90 && p.Lat <= 90 && p.Lng >= -180 && p.Lng <= 180
}

func rad(deg float64) float64 { return deg * math.Pi / 180 }
func deg(rad float64) float64 { return rad * 180 / math.Pi }

// Haversine 返回两点之间的球面直线距离（大圆距离），米。
//
// 用 haversine 公式而不用球面余弦定理（acos(sin·sin + cos·cos·cos)）：两点很近时后者要对一个
// 非常接近 1 的数取 acos，浮点误差被放大；haversine 在近距离上是稳定的，而这里几乎全是几公里以内的距离。
func Haversine(a, b Point) float64 {
	lat1, lat2 := rad(a.Lat), rad(b.Lat)
	sinLat := math.Sin((lat2 - lat1) / 2)
	sinLng := math.Sin(rad(b.Lng-a.Lng) / 2)
	h := sinLat*sinLat + math.Cos(lat1)*math.Cos(lat2)*sinLng*sinLng
	// 浮点误差可能让 h 略大于 1（两点几乎正对着地球两端），asin 会得到 NaN。
	return 2 * EarthRadiusM * math.Asin(math.Sqrt(min(h, 1)))
}

// Box 是经纬度上的矩形。MinLng 大于 MaxLng 表示它跨过 180 度经线。
type Box struct {
	MinLat, MaxLat float64
	MinLng, MaxLng float64
}

// Contains 报告点在不在矩形里（含边）。
func (b Box) Contains(p Point) bool {
	if p.Lat < b.MinLat || p.Lat > b.MaxLat {
		return false
	}
	if b.MinLng <= b.MaxLng {
		return p.Lng >= b.MinLng && p.Lng <= b.MaxLng
	}
	return p.Lng >= b.MinLng || p.Lng <= b.MaxLng
}

// lngSpan 返回以纬度 lat 上的一点为圆心、角半径 delta（弧度）的圆在经度上向一侧最多伸出多少弧度。
// 圆盖住了极点时返回 ok=false：这时所有经度上都有圆里的点。
//
// 这个数不是 delta/cos(lat)。圆在经度上伸得最远的那一点不在圆心的纬度上，而是更靠近极点一些，
// 精确值是 asin(sin(delta)/cos(lat))（对球面直角三角形用正弦定理）。它总是比 delta/cos(lat) 大一点，
// 用后者会在高纬度漏掉圆的两个“肩膀”。
func lngSpan(lat, delta float64) (span float64, ok bool) {
	// 圆里纬度的绝对值最大能到 |lat|+delta，到了 90 度就是盖住了极点。
	if math.Abs(lat)+delta >= math.Pi/2 {
		return 0, false
	}
	return math.Asin(math.Sin(delta) / math.Cos(lat)), true
}

// slack 把一个角半径（弧度）放大一点点：相对千万分之一，再加 1e-12 弧度（地面上 6 微米）。
//
// “圆里的点一定在外接矩形里”“格子的边长不小于半径”这类判断两边都经过三角函数和度与弧度的换算，
// 恰好相等时会差出最后几位（高纬度上 asin 的斜率大，误差被放大十几倍，测试里撞到过 4 纳米的出入）。
// 这些判断错在“多查一点”的方向上没有代价，错在“漏掉”的方向上就是错的结果，所以统一往大了放。
func slack(delta float64) float64 { return delta*(1+1e-7) + 1e-12 }

// BoundingBox 返回圆的外接矩形：圆里的每个点都在矩形里（留了 slack 的余量，所以比精确的外接矩形大几微米）。
// 圆盖住极点或者宽到绕地球一圈时，经度范围是整个 [-180, 180]。
func BoundingBox(center Point, radiusM float64) Box {
	delta := slack(radiusM / EarthRadiusM)
	b := Box{
		MinLat: max(center.Lat-deg(delta), -90),
		MaxLat: min(center.Lat+deg(delta), 90),
		MinLng: -180,
		MaxLng: 180,
	}
	span, ok := lngSpan(rad(center.Lat), delta)
	if !ok || span >= math.Pi {
		return b
	}
	b.MinLng = wrapLng(center.Lng - deg(span))
	b.MaxLng = wrapLng(center.Lng + deg(span))
	return b
}

// wrapLng 把经度折回 [-180, 180]。
func wrapLng(lng float64) float64 {
	switch {
	case lng < -180:
		return lng + 360
	case lng > 180:
		return lng - 360
	}
	return lng
}

// Offset 返回从 p 向东 eastM 米、向北 northM 米的点。只在几十公里以内用（生成模拟数据、测试里造边界上的点），
// 把这一小块地面当平面。
func Offset(p Point, eastM, northM float64) Point {
	lat := p.Lat + deg(northM/EarthRadiusM)
	lng := p.Lng + deg(eastM/(EarthRadiusM*math.Cos(rad(p.Lat))))
	return Point{Lat: max(min(lat, 90), -90), Lng: wrapLng(lng)}
}
