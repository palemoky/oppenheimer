package rider

import (
	"context"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// 本文件是 rider:busy:{city}：哪些骑手正被派单占着（设计文档 10b 的 5.4）。
//
// 它是提示，不是事实。事实是 MySQL 里的 riders.current_order_id，占用靠那一列上的条件更新裁决（ADR-0064）。
// 这里的作用只有两个：Nearby 不把忙的骑手查出来，Report 顺手告诉骑手“有你的单”。两边不一致时不会派错单：
//
//	Redis 说闲、MySQL 说忙：查出来的候选占不上，匹配换下一个。
//	Redis 说忙、MySQL 说闲：这个骑手暂时不被查到，由 ReconcileBusy 改回来。
//
// 所以写的顺序可以简单：MySQL 提交之后再改这里，中间崩溃就是上面两种之一。
// 库存闸门不能这样：闸门偏小会少卖，所以它的先后顺序是严格的。

// SetBusy 记下骑手被占上了。at 是占上的时间（毫秒），对账靠它认出“刚刚才占上的”。
func (x *Index) SetBusy(ctx context.Context, cityID int32, riderID int64, atMs int64) error {
	err := x.rdb.ZAdd(ctx, x.keys(cityID)[3], redis.Z{Score: float64(atMs), Member: riderID}).Err()
	if err != nil {
		return fmt.Errorf("mark rider busy: %w", err)
	}
	return nil
}

// ClearBusy 记下骑手空闲了。本来就不在里面时也成功。
func (x *Index) ClearBusy(ctx context.Context, cityID int32, riderID int64) error {
	if err := x.rdb.ZRem(ctx, x.keys(cityID)[3], riderID).Err(); err != nil {
		return fmt.Errorf("mark rider idle: %w", err)
	}
	return nil
}

// clearBusyBeforeScript 把一批骑手从 busy 里去掉，但只去掉占上的时间早于界线的。
//
//	KEYS: busy
//	ARGV: 界线(毫秒), 骑手号...
//
// “读出来、和 MySQL 比、删掉”不是原子的：比完之后、删之前，这个骑手可能刚好又被占上了（分数变成了新的时间）。
// 所以删的时候在脚本里再看一眼分数，新占上的不删。返回删掉的个数。
var clearBusyBeforeScript = redis.NewScript(`
local cutoff = tonumber(ARGV[1])
local n = 0
for i = 2, #ARGV do
  local at = redis.call('ZSCORE', KEYS[1], ARGV[i])
  if at and tonumber(at) < cutoff then
    redis.call('ZREM', KEYS[1], ARGV[i])
    n = n + 1
  end
end
return n
`)

// reconcileBatch 是对账时一次脚本或者一条命令最多带多少名骑手。
const reconcileBatch = 500

// ReconcileBusy 以 MySQL 为准把一个城市的 busy 改对。busy 是 MySQL 里此刻被占着的骑手，
// graceCutoffMs 之后才占上的不动（可能是正在进行的写：MySQL 提交了、Redis 还没改，或者反过来）。
//
// 返回补上的和去掉的个数。每个实例都可以跑：补的是 NX，去的带着分数的条件，重复做什么也不会发生。
//
// 它自己也有空子：读完 MySQL 之后骑手被释放了、ClearBusy 也跑完了，这里才把他补进去，他就多“忙”一轮。
// 补进去的分数是 nowMs，下一轮对账时它还在宽限期以内的话要再等一轮才被去掉。可以接受：只是一个骑手晚十几秒接到单。
func (x *Index) ReconcileBusy(ctx context.Context, cityID int32, busy []int64, nowMs, graceCutoffMs int64) (added, removed int, err error) {
	key := x.keys(cityID)[3]
	want := make(map[int64]bool, len(busy))
	for _, id := range busy {
		want[id] = true
	}
	// 城市里在途的派单不超过骑手数（几万），一次读回来。
	have, err := x.rdb.ZRange(ctx, key, 0, -1).Result()
	if err != nil {
		return 0, 0, fmt.Errorf("read busy riders of city %d: %w", cityID, err)
	}
	var extra []any
	for _, m := range have {
		id, err := strconv.ParseInt(m, 10, 64)
		if err != nil || !want[id] {
			extra = append(extra, m)
		}
		delete(want, id)
	}
	for len(extra) > 0 {
		n := min(len(extra), reconcileBatch)
		args := append([]any{graceCutoffMs}, extra[:n]...)
		got, err := clearBusyBeforeScript.Run(ctx, x.rdb, []string{key}, args...).Int()
		if err != nil {
			return added, removed, fmt.Errorf("clear stale busy riders of city %d: %w", cityID, err)
		}
		removed += got
		extra = extra[n:]
	}
	missing := make([]redis.Z, 0, len(want))
	for id := range want {
		missing = append(missing, redis.Z{Score: float64(nowMs), Member: id})
	}
	for len(missing) > 0 {
		n := min(len(missing), reconcileBatch)
		got, err := x.rdb.ZAddNX(ctx, key, missing[:n]...).Result()
		if err != nil {
			return added, removed, fmt.Errorf("add missing busy riders of city %d: %w", cityID, err)
		}
		added += int(got)
		missing = missing[n:]
	}
	return added, removed, nil
}
