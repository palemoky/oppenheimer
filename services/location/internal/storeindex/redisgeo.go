package storeindex

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

// RedisGeoMaxAbsLat 是 Redis GEO 能存的纬度的绝对值上限（Web 墨卡托投影的边界）。更靠近极点的门店 GEOADD 会拒绝。
const RedisGeoMaxAbsLat = 85.05112878

// redisEarthRadiusM 是 Redis GEO 算距离用的地球半径（源码 geohash_helper.c 的 EARTH_RADIUS_IN_METERS）。
const redisEarthRadiusM = 6372797.560856

// redisGeoQuantM 是 Redis 量化坐标带来的位置误差上限，米。
//
// GEOADD 把经纬度编成 52 位的 GeoHash（经度、纬度各 26 位）当作有序集合的分数，取回来的是格子的中心。
// 经度一格 360/2^26 度、纬度一格 180/2^26 度，中心离原来的点最多各半格：经度 2.7e-6 度（赤道上 0.30 米）、
// 纬度 1.3e-6 度（0.15 米），合起来不到 0.34 米。Redis 判断“在不在半径里”用的是量化后的门店坐标和原样的圆心，
// 所以门店的距离在它看来最多差这么多。取 1 米，另外的部分给两边各自的浮点误差。
const redisGeoQuantM = 1.0

// RedisGeo 用 Redis 的 GEO（有序集合上的 52 位 GeoHash）取候选：GEOSEARCH ... BYRADIUS。
//
// 门店存两份：
//   - {prefix}stores:geo：GEO 集合，成员只是门店号。
//   - {prefix}stores:info：Hash，门店号 → 商家号和精确的经纬度（24 字节的定长编码）。
//
// 坐标不能从 GEO 集合里取：它是量化过的，和原始的差零点几米，拿它算的距离和别的实现对不上（对拍要求逐位相同），
// 结果的 Pos 也会和库里的不一样。所以 GEOSEARCH 只给门店号，再用 HMGET 取精确值，一共两次往返。
// 两次可以用一个 Lua 脚本合成一次，省一个往返（本机几十微秒）；这里没这样做，先看两条命令各花多少。
type RedisGeo struct {
	rdb     redis.UniversalClient
	geoKey  string
	infoKey string
}

// NewRedisGeo 创建 Redis GEO 的实现。prefix 是键的前缀（见 pkg/redisx），门店要先用 Load 装进去。
func NewRedisGeo(rdb redis.UniversalClient, prefix string) *RedisGeo {
	return &RedisGeo{rdb: rdb, geoKey: prefix + "stores:geo", infoKey: prefix + "stores:info"}
}

// Name 实现 Index。
func (*RedisGeo) Name() string { return "redis_geo" }

// redisLoadBatch 是一个管道里的门店数：一次 GEOADD 和一次 HSET 各带这么多个。
const redisLoadBatch = 1000

// Load 把门店写进 Redis，已存在的门店号覆盖。纬度超出 RedisGeoMaxAbsLat 的返回错误。
//
// 两个键不在一个事务里写：装载是离线的一次性操作，中途失败重跑即可。真要在线维护时，门店搬家要先改 info 再改 geo，
// 查询才不会取到一个 info 里没有的门店（Nearby 对这种情况返回错误，而不是悄悄少一家）。
func (r *RedisGeo) Load(ctx context.Context, stores []store.Store) error {
	for batch := range slices.Chunk(stores, redisLoadBatch) {
		locs := make([]*redis.GeoLocation, 0, len(batch))
		info := make([]any, 0, 2*len(batch))
		for _, s := range batch {
			if !s.Pos.Valid() || math.Abs(s.Pos.Lat) > RedisGeoMaxAbsLat {
				return fmt.Errorf("store %d: position %+v not supported by redis geo", s.ID, s.Pos)
			}
			id := strconv.FormatInt(s.ID, 10)
			locs = append(locs, &redis.GeoLocation{Name: id, Longitude: s.Pos.Lng, Latitude: s.Pos.Lat})
			info = append(info, id, encodeRedisInfo(s.MerchantID, s.Pos))
		}
		_, err := r.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
			p.GeoAdd(ctx, r.geoKey, locs...)
			p.HSet(ctx, r.infoKey, info...)
			return nil
		})
		if err != nil {
			return fmt.Errorf("load %d stores into redis geo: %w", len(batch), err)
		}
	}
	return nil
}

// Nearby 实现 Index。
func (r *RedisGeo) Nearby(ctx context.Context, center geo.Point, radiusM float64, limit int) (Result, error) {
	if math.Abs(center.Lat) > RedisGeoMaxAbsLat {
		return Result{}, fmt.Errorf("redis geo: center latitude %v beyond ±%v", center.Lat, RedisGeoMaxAbsLat)
	}
	// 查询半径放大到 Redis 的口径：
	//   - 地球半径不同：同样两个点，Redis 算出来的距离是这里的 6372797.56/6371008.8 = 1.000281 倍（10 公里多 2.8 米）。
	//     按这个比例放大，再乘 1+2e-5 给两边的浮点误差留余量。
	//   - 量化：Redis 看到的门店坐标最多偏 0.34 米，再加 redisGeoQuantM。
	// 多取的候选由 rank 按真实的距离去掉，放大只影响候选数（10 公里的圆多出一圈几米宽的环，可以忽略）。
	queryM := radiusM*(redisEarthRadiusM/geo.EarthRadiusM)*(1+2e-5) + redisGeoQuantM
	// 圆心的经度正好是 180 时，Redis 只取到经线西边（东经 179.99 那一侧）的门店，漏掉东边（西经 179.99 那一侧）的。
	// 实测 Redis 8.10：同样的查询，圆心写 180 少一半，写 -180 两边都取到。是同一条经线，换成 -180。
	lng := center.Lng
	if lng == 180 {
		lng = -180
	}
	ids, err := r.rdb.GeoSearch(ctx, r.geoKey, &redis.GeoSearchQuery{
		Longitude: lng, Latitude: center.Lat, Radius: queryM, RadiusUnit: "m",
	}).Result()
	if err != nil {
		return Result{}, fmt.Errorf("redis geosearch: %w", err)
	}
	if len(ids) == 0 {
		return rank(center, radiusM, limit, nil), nil
	}
	vals, err := r.rdb.HMGet(ctx, r.infoKey, ids...).Result()
	if err != nil {
		return Result{}, fmt.Errorf("redis hmget %d stores: %w", len(ids), err)
	}
	candidates := make([]Candidate, len(ids))
	for i, v := range vals {
		raw, ok := v.(string)
		if !ok {
			// GEO 集合里有、info 里没有：两个键不一致。返回错误，不能当作“这家不在附近”。
			return Result{}, fmt.Errorf("redis geo: store %s has no info", ids[i])
		}
		id, err := strconv.ParseInt(ids[i], 10, 64)
		if err != nil {
			return Result{}, fmt.Errorf("redis geo: bad member %q: %w", ids[i], err)
		}
		c, err := decodeRedisInfo(id, raw)
		if err != nil {
			return Result{}, err
		}
		candidates[i] = c
	}
	return rank(center, radiusM, limit, candidates), nil
}

// redisInfoLen 是 info 里一个值的长度：商家号、纬度、经度，各 8 字节，小端。
// 存 float64 的原始位而不是十进制字符串：取回来逐位相同，也不用解析。
const redisInfoLen = 24

func encodeRedisInfo(merchantID int64, p geo.Point) string {
	b := make([]byte, 0, redisInfoLen)
	b = binary.LittleEndian.AppendUint64(b, uint64(merchantID)) //nolint:gosec // 按位重新解释，decode 时原样换回
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(p.Lat))
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(p.Lng))
	return string(b)
}

func decodeRedisInfo(id int64, raw string) (Candidate, error) {
	if len(raw) != redisInfoLen {
		return Candidate{}, fmt.Errorf("redis geo: store %d: info is %d bytes, want %d", id, len(raw), redisInfoLen)
	}
	b := []byte(raw)
	return Candidate{
		StoreID:    id,
		MerchantID: int64(binary.LittleEndian.Uint64(b[0:8])), //nolint:gosec // encode 的逆运算
		Pos: geo.Point{
			Lat: math.Float64frombits(binary.LittleEndian.Uint64(b[8:16])),
			Lng: math.Float64frombits(binary.LittleEndian.Uint64(b[16:24])),
		},
	}, nil
}
