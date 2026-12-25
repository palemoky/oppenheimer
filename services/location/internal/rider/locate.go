package rider

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

// Locate 返回一名骑手最新的位置和它的上报时间，给“用户看自己这一单的骑手在哪”用（ADR-0086）。
//
// online 为 false 表示他不在线：索引里没有他（没上报过、下线了、被清理了），或者上报时间早于过期的界线。
// 过期的界线和 Nearby 是同一条：后台的清理每 10 秒一轮，不在这里过滤的话，断了线的骑手会在用户的图上
// 多停十几秒再突然消失。
//
// 位置和上报时间是在一个事务里读的（MULTI），和上报的脚本不会交错，读到的是同一次上报的两样东西。
// 两个键带同一个哈希标签，在 Redis Cluster 里是同一个槽。
func (x *Index) Locate(ctx context.Context, cityID int32, riderID int64) (pos geo.Point, reportedAt time.Time, online bool, err error) {
	keys := x.keys(cityID)
	member := strconv.FormatInt(riderID, 10)
	var (
		posCmd  *redis.GeoPosCmd
		seenCmd *redis.FloatCmd
	)
	// 骑手不在索引里时 ZSCORE 答空，TxPipelined 把它当成错误（redis.Nil）返回；那不是失败，下面按每条命令各自的结果看。
	if _, err := x.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		posCmd = p.GeoPos(ctx, keys[0], member)
		seenCmd = p.ZScore(ctx, keys[1], member)
		return nil
	}); err != nil && !errors.Is(err, redis.Nil) {
		return geo.Point{}, time.Time{}, false, fmt.Errorf("locate rider: %w", err)
	}
	seen, err := seenCmd.Result()
	if errors.Is(err, redis.Nil) {
		return geo.Point{}, time.Time{}, false, nil
	}
	if err != nil {
		return geo.Point{}, time.Time{}, false, fmt.Errorf("locate rider: read reported_at: %w", err)
	}
	found, err := posCmd.Result()
	if err != nil {
		return geo.Point{}, time.Time{}, false, fmt.Errorf("locate rider: read position: %w", err)
	}
	// 有序集合的分数是浮点数，毫秒时间戳在 2^53 以内，是精确的整数。
	seenMs := int64(seen)
	if seenMs < x.cutoff() || len(found) != 1 || found[0] == nil {
		return geo.Point{}, time.Time{}, false, nil
	}
	return geo.Point{Lat: found[0].Latitude, Lng: found[0].Longitude}, time.UnixMilli(seenMs), true, nil
}
