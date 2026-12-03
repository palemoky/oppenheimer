// Package rider 是骑手的位置索引：每个骑手只留最新的一个位置，放在 Redis 里（设计文档 10a 第 6 节，ADR-0046）。
//
// 每个城市四个键，键名里带 {城市号} 的哈希标签：一个脚本里碰的键都属于同一个城市，以后上 Redis Cluster
// 时它们在同一个槽里，脚本照样能跑。
//
//	rider:geo:{city}   GEO（有序集合）  骑手号 → 位置
//	rider:seen:{city}  有序集合         骑手号 → 最新一次上报的时间（毫秒）
//	rider:off:{city}   有序集合         骑手号 → 下线的时间（毫秒），只留一个过期时间那么久
//	rider:busy:{city}  有序集合         骑手号 → 被派单占上的时间（毫秒）。只是提示，事实在 MySQL（见 busy.go）
//
// 三件事各是一个 Lua 脚本，在 Redis 里原子地执行：上报、下线、查附近。分成几条命令发的话，
// 两次上报、上报和下线、上报和清理之间都能交错出“位置是新的、时间是旧的”这种对不上的状态。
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

const (
	// DefaultTTL 是骑手多久不上报就不算在线。上报的间隔是 5 秒，30 秒是连丢 5 次。
	DefaultTTL = 30 * time.Second

	// DefaultMaxClockSkew 是允许骑手端的时钟比服务端快多少。见 Report。
	DefaultMaxClockSkew = 5 * time.Second

	// DefaultSweepInterval 是后台清理的间隔。
	DefaultSweepInterval = 10 * time.Second

	// sweepBatch 是清理时一次脚本最多删多少名骑手。脚本执行期间 Redis 不处理别的命令，一次不能删太多。
	sweepBatch = 500

	// MaxAbsLat 是 Redis GEO 支持的最大纬度（它内部用的是墨卡托投影的范围）。超过的坐标 GEOADD 会报错。
	MaxAbsLat = 85.05112878
)

// ErrFutureTimestamp 表示上报的时间比服务端的时间快出了允许的范围。
var ErrFutureTimestamp = errors.New("rider: reported_at is too far in the future")

// ErrUnsupportedLatitude 表示坐标的纬度超出了 Redis GEO 的范围。
var ErrUnsupportedLatitude = errors.New("rider: latitude is beyond what the location index supports")

// reportScript 是一次上报。
//
//	KEYS: geo, seen, off, busy
//	ARGV: 骑手号, 经度, 纬度, 上报时间(毫秒), 过期的界线(毫秒，早于它的上报不要)
//
// 返回两位：第 0 位是这次上报生效了没有，第 1 位是骑手在不在 busy 里（有没有派给他的单，设计文档 10b 的 5.6）。
// 第 1 位和这次上报生效与否无关：被丢掉的上报也照样告诉他有单。顺手在这里看是因为同一个脚本、同一个槽，
// 不多一次往返；5 万名骑手不用各自去轮询 MySQL。
//
// 丢掉的三种情况，顺序有讲究：
//
//  1. 上报时间早于过期的界线：这个位置写进去也立刻算过期，不写。有了这一条，下线的标记只用留一个过期时间那么久。
//  2. 上报时间不晚于下线的时间：这是骑手下线之前发出、路上耽搁了的上报。没有这一条，下线后晚到的一次上报
//     会把骑手重新放回索引里（“诈尸”），在过期之前的 30 秒里他会被派单，而人已经收工了。
//  3. 上报时间不晚于已有的上报时间：乱序或者重复的上报。位置只能往新的方向变。
//
// 第 3 条让上报是幂等的：同一次上报执行两遍，第二遍被丢掉，状态不变。所以客户端库自己重试是安全的
// （只是重试的那一次返回 0，调用方看到的 accepted 是 false，它只是个提示）。
var reportScript = redis.NewScript(`
local busy = 0
if redis.call('ZSCORE', KEYS[4], ARGV[1]) then busy = 2 end
local ts = tonumber(ARGV[4])
if ts < tonumber(ARGV[5]) then return busy end
local off = redis.call('ZSCORE', KEYS[3], ARGV[1])
if off then
  if ts <= tonumber(off) then return busy end
  redis.call('ZREM', KEYS[3], ARGV[1])
end
local seen = redis.call('ZSCORE', KEYS[2], ARGV[1])
if seen and ts <= tonumber(seen) then return busy end
redis.call('GEOADD', KEYS[1], ARGV[2], ARGV[3], ARGV[1])
redis.call('ZADD', KEYS[2], ts, ARGV[1])
return 1 + busy
`)

// offlineScript 是骑手下线：从位置和上报时间里去掉，记下下线的时间。
//
//	KEYS: geo, seen, off
//	ARGV: 骑手号, 下线时间(毫秒)
//
// 下线时间只往大了改（GT）：两次下线的请求乱序到达时留晚的那个。重复执行结果相同。
var offlineScript = redis.NewScript(`
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('ZADD', KEYS[3], 'GT', ARGV[2], ARGV[1])
return 1
`)

// nearbyScript 查附近在线、空闲的骑手。
//
//	KEYS: geo, seen, busy
//	ARGV: 经度, 纬度, 半径(米), 最多几个, 过期的界线(毫秒)
//
// 返回若干个 {骑手号, 经度, 纬度, 上报时间}，由近到远，都是字符串（Lua 的数返回给 Redis 时小数部分会被截掉）。
//
// 过期的骑手在这里过滤掉，**正确性靠这一步**，不靠后台的清理跑得及时：清理每 10 秒一轮，
// 光靠它的话，一个 30 秒没上报的骑手最多还会再被查到 10 秒。
//
// 为什么放在脚本里而不是取回来再过滤：GEOSEARCH 的 COUNT 是在过滤之前截断的。先取最近的 N 个、
// 回到进程里发现其中几个过期了，结果就不足 N 个，而圈里明明还有在线的骑手。脚本里发现不够时把 COUNT 翻倍重查，
// 直到够了或者圈里的骑手取完了。清理在跑的时候过期的骑手很少，几乎总是第一轮就够。
//
// 被派单占着的骑手（在 busy 里的）也在这里过滤，理由相同：商圈里最近的 N 个可能全是忙的。
// busy 只是提示（事实在 MySQL 的 riders.current_order_id），它错了不会派错单，只会让匹配多试几个候选，
// 或者让某个骑手暂时不被查到，由对账改回来（设计文档 10b 的 5.4）。
var nearbyScript = redis.NewScript(`
local limit = tonumber(ARGV[4])
local cutoff = tonumber(ARGV[5])
local count = limit
while true do
  local found = redis.call('GEOSEARCH', KEYS[1], 'FROMLONLAT', ARGV[1], ARGV[2], 'BYRADIUS', ARGV[3], 'm', 'ASC', 'COUNT', count, 'WITHCOORD')
  local out = {}
  for _, item in ipairs(found) do
    local seen = redis.call('ZSCORE', KEYS[2], item[1])
    if seen and tonumber(seen) >= cutoff and not redis.call('ZSCORE', KEYS[3], item[1]) then
      out[#out + 1] = {item[1], item[2][1], item[2][2], seen}
      if #out == limit then break end
    end
  end
  if #out == limit or #found < count then return out end
  count = count * 2
end
`)

// sweepScript 删掉一批过期的骑手和过期的下线标记。
//
//	KEYS: geo, seen, off
//	ARGV: 过期的界线(毫秒), 一次最多删几个
//
// 返回删掉的骑手数。“找出过期的”和“删掉”在一个脚本里：分成两步的话，中间骑手正好又上报了一次，
// 就会把一个刚刚上报的骑手删掉。
var sweepScript = redis.NewScript(`
local stale = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', '(' .. ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
if #stale > 0 then
  redis.call('ZREM', KEYS[1], unpack(stale))
  redis.call('ZREM', KEYS[2], unpack(stale))
end
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', '(' .. ARGV[1])
return #stale
`)

// Config 是位置索引的配置。零值字段用默认值。
type Config struct {
	// Prefix 加在所有键的前面，隔离不同的环境（见 pkg/redisx）。
	Prefix string
	// TTL 见 DefaultTTL。
	TTL time.Duration
	// MaxClockSkew 见 DefaultMaxClockSkew。
	MaxClockSkew time.Duration
	// Now 是时钟，默认 time.Now。测试用它控制时间。
	Now func() time.Time
}

// Index 是骑手的位置索引。并发安全。
type Index struct {
	rdb    redis.UniversalClient
	prefix string
	ttl    time.Duration
	skew   time.Duration
	now    func() time.Time
}

// New 创建位置索引。
func New(rdb redis.UniversalClient, cfg Config) *Index {
	idx := &Index{rdb: rdb, prefix: cfg.Prefix, ttl: cfg.TTL, skew: cfg.MaxClockSkew, now: cfg.Now}
	if idx.ttl <= 0 {
		idx.ttl = DefaultTTL
	}
	if idx.skew <= 0 {
		idx.skew = DefaultMaxClockSkew
	}
	if idx.now == nil {
		idx.now = time.Now
	}
	return idx
}

// TTL 返回骑手多久不上报就不算在线。
func (x *Index) TTL() time.Duration { return x.ttl }

func (x *Index) keys(cityID int32) []string {
	tag := "{" + strconv.FormatInt(int64(cityID), 10) + "}"
	return []string{
		x.prefix + "rider:geo:" + tag, x.prefix + "rider:seen:" + tag,
		x.prefix + "rider:off:" + tag, x.prefix + "rider:busy:" + tag,
	}
}

// cutoff 返回过期的界线：上报时间早于它的不算在线。
func (x *Index) cutoff() int64 { return x.now().Add(-x.ttl).UnixMilli() }

// Reported 是一次上报的结果。
type Reported struct {
	// Accepted 为 false 表示这次上报被丢掉了（过期的、乱序的、重复的、下线之前发出的），不是错误。
	Accepted bool
	// Busy 表示骑手在 busy 里：有一单派给了他（等他接，或者他在送）。只是提示，详情和裁决在 MySQL。
	Busy bool
}

// Report 记下骑手的位置。
//
// reportedAt 是骑手端的时间，在线不在线、上报的先后都按它算，所以不能全信：
//   - 骑手端的时钟快了一小时，他的上报时间就在一小时以后。这个位置一小时之内不会过期（人早下线了还在被派单），
//     而且时钟校准之后的上报全都“比已有的旧”，一个也进不来。所以比服务端快出 MaxClockSkew 的直接拒绝（ErrFutureTimestamp）。
//   - 时钟慢的没有这种危害：慢得不多照常生效，慢过 TTL 的被当成过期的丢掉，这个骑手等于一直不在线，会被发现。
//
// 为什么不干脆用服务端收到的时间：那样乱序就分不出来了。两次上报先发的后到时，按到达时间算，旧位置会盖掉新位置。
func (x *Index) Report(ctx context.Context, cityID int32, riderID int64, pos geo.Point, reportedAt time.Time) (Reported, error) {
	if pos.Lat > MaxAbsLat || pos.Lat < -MaxAbsLat {
		return Reported{}, fmt.Errorf("%w: %v", ErrUnsupportedLatitude, pos.Lat)
	}
	if reportedAt.After(x.now().Add(x.skew)) {
		return Reported{}, fmt.Errorf("%w: %s", ErrFutureTimestamp, reportedAt.UTC().Format(time.RFC3339Nano))
	}
	n, err := reportScript.Run(ctx, x.rdb, x.keys(cityID),
		riderID, formatCoord(pos.Lng), formatCoord(pos.Lat), reportedAt.UnixMilli(), x.cutoff()).Int()
	if err != nil {
		return Reported{}, fmt.Errorf("report rider location: %w", err)
	}
	return Reported{Accepted: n&1 != 0, Busy: n&2 != 0}, nil
}

// SetOffline 让骑手下线：立刻从索引里去掉，并且让下线之前发出的上报不再生效。骑手本来就不在线时也成功。
//
// 下线的时间取服务端的当前时间。它和上报时间（骑手端的时钟）比较，两个时钟的差会带来两种小出入，都只持续时钟差那么久：
// 骑手端慢的话，下线后马上再上线，头几次上报会被当成“下线之前的”丢掉；骑手端快的话，下线之前最后几秒发出的上报
// 晚到时不会被挡住，他会在索引里多留到过期。
func (x *Index) SetOffline(ctx context.Context, cityID int32, riderID int64) error {
	if err := offlineScript.Run(ctx, x.rdb, x.keys(cityID)[:3], riderID, x.now().UnixMilli()).Err(); err != nil {
		return fmt.Errorf("set rider offline: %w", err)
	}
	return nil
}

// Hit 是附近的一名骑手。
type Hit struct {
	RiderID int64
	// Pos 是索引里存的位置。Redis 把坐标压成 52 位，和上报的坐标差几十厘米以内，比定位本身的误差小一个数量级。
	Pos geo.Point
	// DistanceM 是到查询点的球面距离，米，按 Pos 算。
	DistanceM float64
	// ReportedAt 是这个位置的上报时间。
	ReportedAt time.Time
}

// searchRadius 把查询半径放大一点交给 Redis，取回来的再按自己的距离公式过滤。
//
// Redis 的距离用的地球半径是 6372797.56 米，比这里用的大万分之 2.8，所以同样两个点 Redis 算出来的距离更大：
// 按原样的半径去查，离圆周最后那几米的骑手会被 Redis 判在圈外。放大千分之一盖住这个差别，再加 1 米盖住坐标压缩的误差。
func searchRadius(radiusM float64) float64 { return radiusM*1.001 + 1 }

// Nearby 返回以 center 为圆心、radiusM 以内在线、没被派单占着的骑手，由近到远，最多 limit 个。
func (x *Index) Nearby(ctx context.Context, cityID int32, center geo.Point, radiusM float64, limit int) ([]Hit, error) {
	if center.Lat > MaxAbsLat || center.Lat < -MaxAbsLat {
		return nil, fmt.Errorf("%w: %v", ErrUnsupportedLatitude, center.Lat)
	}
	keys := x.keys(cityID)
	raw, err := nearbyScript.Run(ctx, x.rdb, []string{keys[0], keys[1], keys[3]},
		formatCoord(center.Lng), formatCoord(center.Lat), formatCoord(searchRadius(radiusM)), limit, x.cutoff()).Slice()
	if err != nil {
		return nil, fmt.Errorf("nearby riders: %w", err)
	}
	hits := make([]Hit, 0, len(raw))
	for _, item := range raw {
		h, err := parseHit(item)
		if err != nil {
			return nil, fmt.Errorf("nearby riders: %w", err)
		}
		h.DistanceM = geo.Haversine(center, h.Pos)
		// Redis 是按放大了的半径取的，这里按真正的半径收回来。它们本来就排在最后（Redis 由近到远返回，
		// 两边的距离只差一个固定的比例，顺序是一样的），去掉它们不会让结果里漏掉更近的骑手。
		if h.DistanceM <= radiusM {
			hits = append(hits, h)
		}
	}
	return hits, nil
}

func parseHit(item any) (Hit, error) {
	fields, ok := item.([]any)
	if !ok || len(fields) != 4 {
		return Hit{}, fmt.Errorf("unexpected reply item %v", item)
	}
	var strs [4]string
	for i, f := range fields {
		s, ok := f.(string)
		if !ok {
			return Hit{}, fmt.Errorf("unexpected reply field %v", f)
		}
		strs[i] = s
	}
	id, err := strconv.ParseInt(strs[0], 10, 64)
	if err != nil {
		return Hit{}, fmt.Errorf("rider id %q: %w", strs[0], err)
	}
	lng, err := strconv.ParseFloat(strs[1], 64)
	if err != nil {
		return Hit{}, fmt.Errorf("longitude %q: %w", strs[1], err)
	}
	lat, err := strconv.ParseFloat(strs[2], 64)
	if err != nil {
		return Hit{}, fmt.Errorf("latitude %q: %w", strs[2], err)
	}
	// 有序集合的分数是浮点数，毫秒时间戳在 2^53 以内，是精确的整数；按浮点数解析再取整。
	seen, err := strconv.ParseFloat(strs[3], 64)
	if err != nil {
		return Hit{}, fmt.Errorf("reported_at %q: %w", strs[3], err)
	}
	return Hit{RiderID: id, Pos: geo.Point{Lat: lat, Lng: lng}, ReportedAt: time.UnixMilli(int64(seen))}, nil
}

// Sweep 删掉一个城市里过期的骑手和过期的下线标记，返回删掉的骑手数。
//
// 它只管不让键无限地变大：在线不在线由 Nearby 在查询时判断，这里晚一点、漏一轮都不影响结果。
// 每个实例都可以跑，不用选主：删的是“上报时间早于界线的”，谁删都一样，重复删什么也不会发生。
func (x *Index) Sweep(ctx context.Context, cityID int32) (removed int, err error) {
	keys := x.keys(cityID)[:3]
	for {
		n, err := sweepScript.Run(ctx, x.rdb, keys, x.cutoff(), sweepBatch).Int()
		if err != nil {
			return removed, fmt.Errorf("sweep stale riders of city %d: %w", cityID, err)
		}
		removed += n
		if n < sweepBatch {
			return removed, nil
		}
	}
}

// Count 返回一个城市的索引里有多少名骑手（包括已经过期、还没被清理的）。给指标和测试用。
func (x *Index) Count(ctx context.Context, cityID int32) (int64, error) {
	n, err := x.rdb.ZCard(ctx, x.keys(cityID)[1]).Result()
	if err != nil {
		return 0, fmt.Errorf("count riders of city %d: %w", cityID, err)
	}
	return n, nil
}

// formatCoord 把坐标写成最短的、能原样读回来的十进制。
func formatCoord(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }
