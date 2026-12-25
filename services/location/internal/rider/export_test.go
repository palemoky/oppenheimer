package rider

import "github.com/palemoky/oppenheimer/services/location/internal/geo"

// 给包外的测试用：对拍 Redis 的 GEO 编码（view.go）。
var (
	ScoreOf = scoreOf
	PointOf = pointOf
)

// GridFor 返回 gridFor 选出来的格子数和前缀位数。
func GridFor(box geo.Box, maxCells int) (cells uint64, bits uint) {
	g := gridFor(box, maxCells)
	return g.size(), g.bits
}
