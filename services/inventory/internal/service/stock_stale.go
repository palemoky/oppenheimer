package service

import (
	"context"
	"errors"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	inventoryv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/inventory/v1"
	"github.com/palemoky/oppenheimer/pkg/degrade"
)

// 库不通时查库存答上一次查到的数（ADR-0059）。
//
// 查库存是展示用的：商品页上的库存数旧几分钟没有关系，整块报错才难看。下单不读这里，照旧走闸门和 Reserve，
// 库不通时下单本来就被拒。2026-12-02 的节点断电实验里库存的库 16 分钟不在，查库存的请求全部是 503：
// 查询缓存只留 1 秒，挡不住。
//
// 做法：每次从库（或者查询缓存）查到一个 SKU，就在进程里记一份；之后查库失败、而且失败的原因是“库不通”
// （errDBUnavailable：熔断器没放行、连不上、等到了时限）时，记着的那一份还没有超过 maxAge 就拿它答，
// 并在响应里标上 stale。别的错误（调用方自己取消、库答复的错误）照常返回：那些不是“库不在”，答旧数会盖住真问题。
//
// 记在进程里，不放 Redis：这条路是给“依赖坏了”的时候走的，不该再多依赖一个东西；代价是每个副本记的是
// 自己查过的 SKU，刚重启的副本什么都没有，这时照旧答 INVENTORY_UNAVAILABLE。

// SwitchStaleStock 是这条降级路径的开关：关掉之后库不通时查库存照旧报错，不答旧数。
const SwitchStaleStock = "stale_stock"

const (
	// DefaultStaleStockMaxAge 是旧数最多旧到什么程度还拿来答。
	DefaultStaleStockMaxAge = 10 * time.Minute
	// staleStockMaxEntries 是最多记多少个 SKU。记满之后新的 SKU 不再记（已经记着的照常更新）：
	// 记着的多半是被查得多的那些，随便挤掉一个不如不挤。一条记录约一百字节，这个数是几兆内存。
	staleStockMaxEntries = 50000
)

type staleEntry struct {
	resp *inventoryv1.GetStockResponse
	at   time.Time
}

// staleStock 记着每个 SKU 最近一次查到的库存。可并发使用；锁只包住对 map 的读写，不包住查库。
type staleStock struct {
	maxAge time.Duration
	sw     *degrade.Switch
	now    func() time.Time

	mu    sync.Mutex
	bySKU map[int64]staleEntry
}

// newStaleStock 创建记录。maxAge <= 0 时返回 nil（不启用）。set 不为 nil 时登记开关。
func newStaleStock(maxAge time.Duration, set *degrade.Set) *staleStock {
	if maxAge <= 0 {
		return nil
	}
	st := &staleStock{maxAge: maxAge, now: time.Now, bySKU: make(map[int64]staleEntry)}
	if set != nil {
		st.sw = set.Switch(SwitchStaleStock, "stock queries fail instead of answering the last known value when the database is unavailable")
	}
	return st
}

// settle 拿到一次查询的结果，决定最后答什么：查到了就记下来；SKU 不存在就忘掉；库不通就看有没有能答的旧数。
// st 为 nil 时原样返回。
func (st *staleStock) settle(ctx context.Context, skuID int64, resp *inventoryv1.GetStockResponse, found bool, err error) (*inventoryv1.GetStockResponse, bool, error) {
	if st == nil {
		return resp, found, err
	}
	switch {
	case err == nil && found:
		st.remember(skuID, resp)
	case err == nil:
		st.forget(skuID)
	case errors.Is(err, errDBUnavailable) && ctx.Err() == nil && !st.sw.Off():
		if last, ok := st.last(skuID); ok {
			staleStockServed.Add(ctx, 1)
			return last, true, nil
		}
	}
	return resp, found, err
}

func (st *staleStock) remember(skuID int64, resp *inventoryv1.GetStockResponse) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if _, ok := st.bySKU[skuID]; !ok && len(st.bySKU) >= staleStockMaxEntries {
		return
	}
	// 不复制：响应是每次查询新建的（或者缓存解码出来的），之后没有人改它；答旧数时才复制（last）。
	st.bySKU[skuID] = staleEntry{resp: resp, at: st.now()}
}

func (st *staleStock) forget(skuID int64) {
	st.mu.Lock()
	defer st.mu.Unlock()
	delete(st.bySKU, skuID)
}

// last 返回还没有过期的旧数的一份拷贝，标上 stale。过期的顺手删掉。
func (st *staleStock) last(skuID int64) (*inventoryv1.GetStockResponse, bool) {
	st.mu.Lock()
	e, ok := st.bySKU[skuID]
	if ok && st.now().Sub(e.at) > st.maxAge {
		delete(st.bySKU, skuID)
		ok = false
	}
	st.mu.Unlock()
	if !ok {
		return nil, false
	}
	out, _ := proto.Clone(e.resp).(*inventoryv1.GetStockResponse)
	out.Stale = true
	return out, true
}
