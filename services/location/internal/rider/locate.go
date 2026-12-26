package rider

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

// Located 是一名在线骑手最新的位置和它的上报时间。
type Located struct {
	Pos        geo.Point
	ReportedAt time.Time
}

// Locate 返回一名骑手最新的位置和它的上报时间，给“用户看自己这一单的骑手在哪”用（ADR-0086）。
//
// online 为 false 表示他不在线，判断的规则见 LocateMany。
func (x *Index) Locate(ctx context.Context, cityID int32, riderID int64) (pos geo.Point, reportedAt time.Time, online bool, err error) {
	found, err := x.LocateMany(ctx, cityID, []int64{riderID})
	if err != nil {
		return geo.Point{}, time.Time{}, false, err
	}
	l, online := found[riderID]
	return l.Pos, l.ReportedAt, online, nil
}

// LocateMany 一次往返读同一个城市里一批骑手最新的位置，给批量的推送用（ADR-0087）。结果里只有在线的骑手。
//
// 不在结果里表示他不在线：索引里没有他（没上报过、下线了、被清理了），或者上报时间早于过期的界线。
// 过期的界线和 Nearby 是同一条：后台的清理每 10 秒一轮，不在这里过滤的话，断了线的骑手会在用户的图上
// 多停十几秒再突然消失。
//
// 位置和上报时间是在一个事务里读的（MULTI），和上报的脚本不会交错，每名骑手读到的是同一次上报的两样东西。
// 两个键带同一个哈希标签，在 Redis Cluster 里是同一个槽。两条命令都是每名骑手 O(1) 或 O(log N)，一批多大由调用方限制。
func (x *Index) LocateMany(ctx context.Context, cityID int32, riderIDs []int64) (map[int64]Located, error) {
	if len(riderIDs) == 0 {
		return nil, nil
	}
	keys := x.keys(cityID)
	members := make([]string, len(riderIDs))
	for i, id := range riderIDs {
		members[i] = strconv.FormatInt(id, 10)
	}
	var (
		posCmd  *redis.GeoPosCmd
		seenCmd *redis.FloatSliceCmd
	)
	if _, err := x.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		posCmd = p.GeoPos(ctx, keys[0], members...)
		seenCmd = p.ZMScore(ctx, keys[1], members...)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("locate %d riders: %w", len(riderIDs), err)
	}
	positions, seen := posCmd.Val(), seenCmd.Val()
	if len(positions) != len(riderIDs) || len(seen) != len(riderIDs) {
		return nil, fmt.Errorf("locate %d riders: got %d positions and %d report times", len(riderIDs), len(positions), len(seen))
	}
	cutoff := x.cutoff()
	out := make(map[int64]Located, len(riderIDs))
	for i, id := range riderIDs {
		// 有序集合的分数是浮点数，毫秒时间戳在 2^53 以内，是精确的整数。不在集合里的骑手这一位是 0，早于界线。
		seenMs := int64(seen[i])
		if seenMs < cutoff || positions[i] == nil {
			continue
		}
		out[id] = Located{
			Pos:        geo.Point{Lat: positions[i].Latitude, Lng: positions[i].Longitude},
			ReportedAt: time.UnixMilli(seenMs),
		}
	}
	return out, nil
}
