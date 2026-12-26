package stockgate_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/palemoky/oppenheimer/pkg/redisx"
	"github.com/palemoky/oppenheimer/pkg/stockgate"
	"github.com/palemoky/oppenheimer/pkg/testredis"
)

const ttl = time.Hour

type env struct {
	t      *testing.T
	gate   *stockgate.Gate
	rdb    redis.UniversalClient
	prefix string
	nextID atomic.Int64
}

// newRedis 是 testredis.New 加上放长的读写超时。默认的 1 秒正好等于丢包后的初始重传时间：连接池里的连接
// 在第一次使用时才握手，本机到 Redis 的端口转发停顿 1 秒就报 i/o timeout，而且 go-redis 不重试握手的超时。
func newRedis(t *testing.T) (*redis.Client, string) {
	t.Helper()
	rdb, prefix := testredis.New(t)
	c, ok := rdb.(*redis.Client)
	if !ok {
		t.Fatalf("test redis client is %T, want *redis.Client", rdb)
	}
	return c.WithTimeout(5 * time.Second), prefix
}

func newEnv(t *testing.T) *env {
	rdb, prefix := newRedis(t)
	e := &env{t: t, gate: stockgate.New(rdb, prefix, stockgate.WithRequestTime()), rdb: rdb, prefix: prefix}
	e.nextID.Store(1000)
	return e
}

func (e *env) load(sku, avail, limit int64) {
	e.t.Helper()
	if _, err := e.gate.Load(e.t.Context(), sku, avail, limit); err != nil {
		e.t.Fatal(err)
	}
}

// hold 用新的订单号和以订单号为名的幂等键受理一次。
func (e *env) hold(user int64, items ...stockgate.Item) stockgate.HoldResult {
	e.t.Helper()
	id := e.nextID.Add(1)
	return e.holdAs(id, user, "k"+strconv.FormatInt(id, 10), "h", items...)
}

func (e *env) holdAs(order, user int64, key, hash string, items ...stockgate.Item) stockgate.HoldResult {
	e.t.Helper()
	res, err := e.gate.Hold(e.t.Context(), stockgate.HoldRequest{
		OrderID: order, UserID: user, IdempotencyKey: key, RequestHash: []byte(hash),
		Items: items, Now: time.Now(), IdempotencyTTL: ttl,
	})
	if err != nil {
		// Errorf 而不是 Fatal：这个辅助函数也在并发的 goroutine 里用，Fatal 只能在测试的 goroutine 里调用。
		e.t.Errorf("hold order %d: %v", order, err)
	}
	return res
}

// parallel 用固定数量的 worker 并发执行 n 次 fn。
// 不为每次调用起一个 goroutine：几百个 goroutine 同时新建 Redis 连接，在带竞态检测的慢环境里会超时，
// 那测的是连接池而不是脚本的原子性。
func parallel(n int, fn func(i int)) {
	const workers = 16
	var wg sync.WaitGroup
	var next atomic.Int64
	for range workers {
		wg.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				fn(i)
			}
		})
	}
	wg.Wait()
}

func (e *env) stock(sku int64) stockgate.Stock {
	e.t.Helper()
	st, ok, err := e.gate.Stock(e.t.Context(), sku)
	if err != nil {
		e.t.Fatal(err)
	}
	if !ok {
		e.t.Fatalf("sku %d not loaded", sku)
	}
	return st
}

func (e *env) assertStock(sku, avail, held int64) {
	e.t.Helper()
	if st := e.stock(sku); st.Avail != avail || st.Held != held {
		e.t.Fatalf("sku %d: avail=%d held=%d, want avail=%d held=%d", sku, st.Avail, st.Held, avail, held)
	}
}

func item(sku int64, qty int32) stockgate.Item { return stockgate.Item{SKUID: sku, Quantity: qty} }

func must[T any](t *testing.T) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

// 防止：并发受理时扣多了（超卖的源头）或扣少了。库存 50，200 个请求各买 1 个，恰好 50 个成功。
func TestHoldNeverOverdraws(t *testing.T) {
	e := newEnv(t)
	e.load(1, 50, 0)

	var held, rejected atomic.Int64
	parallel(200, func(i int) {
		switch res := e.hold(int64(i+1), item(1, 1)); res.Outcome {
		case stockgate.Held:
			held.Add(1)
		case stockgate.Insufficient:
			rejected.Add(1)
		default:
			t.Errorf("unexpected outcome %v", res.Outcome)
		}
	})

	if held.Load() != 50 || rejected.Load() != 150 {
		t.Fatalf("held=%d rejected=%d, want 50 and 150", held.Load(), rejected.Load())
	}
	e.assertStock(1, 0, 50)
}

// 防止：多 SKU 订单扣了一半。第二个 SKU 不够时，第一个也不能扣，也不能留下占用和幂等键。
func TestHoldIsAllOrNothing(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 0)
	e.load(2, 1, 0)

	res := e.holdAs(7, 100, "key", "h", item(1, 3), item(2, 2))
	if res.Outcome != stockgate.Insufficient || res.SKUID != 2 {
		t.Fatalf("result = %+v, want Insufficient on sku 2", res)
	}
	e.assertStock(1, 10, 0)
	e.assertStock(2, 1, 0)
	if _, ok, _ := e.gate.Get(t.Context(), 7); ok {
		t.Fatal("rejected hold left a hold record")
	}
	// 幂等键没有被占住：同一个键换一个买得到的数量可以成功。
	if res := e.holdAs(8, 100, "key", "h2", item(1, 3), item(2, 1)); res.Outcome != stockgate.Held {
		t.Fatalf("retry after rejection = %+v, want Held", res)
	}
	e.assertStock(1, 7, 3)
	e.assertStock(2, 0, 1)
}

// 防止：没装载的 SKU 被当成库存为 0（应当让调用方去装载），或被凭空创建。
func TestHoldNotLoaded(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 0)
	res := e.hold(100, item(1, 1), item(2, 1))
	if res.Outcome != stockgate.NotLoaded || res.SKUID != 2 {
		t.Fatalf("result = %+v, want NotLoaded on sku 2", res)
	}
	e.assertStock(1, 10, 0)
	if _, ok, _ := e.gate.Stock(t.Context(), 2); ok {
		t.Fatal("sku 2 was created by a rejected hold")
	}
}

// 防止：限购不生效；归还后额度不恢复；支付后额度被错误地恢复。
func TestPurchaseLimit(t *testing.T) {
	e := newEnv(t)
	e.load(1, 100, 2)

	first := e.hold(100, item(1, 2))
	if first.Outcome != stockgate.Held {
		t.Fatalf("first = %+v", first)
	}
	if res := e.hold(100, item(1, 1)); res.Outcome != stockgate.LimitExceeded {
		t.Fatalf("over limit = %+v, want LimitExceeded", res)
	}
	// 别的用户不受影响。
	if res := e.hold(200, item(1, 2)); res.Outcome != stockgate.Held {
		t.Fatalf("other user = %+v, want Held", res)
	}

	// 取消后额度恢复。
	must[bool](t)(e.gate.Return(t.Context(), first.OrderID))
	second := e.hold(100, item(1, 2))
	if second.Outcome != stockgate.Held {
		t.Fatalf("after return = %+v, want Held", second)
	}
	// 支付后额度不恢复：已经买到了。
	must[bool](t)(e.gate.Settle(t.Context(), second.OrderID))
	if res := e.hold(100, item(1, 1)); res.Outcome != stockgate.LimitExceeded {
		t.Fatalf("after settle = %+v, want LimitExceeded", res)
	}
}

// 防止：同一个幂等键扣两次；内容不同的复用没有被识别出来。
func TestIdempotencyKey(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 0)

	if res := e.holdAs(7, 100, "key", "h", item(1, 3)); res.Outcome != stockgate.Held || res.OrderID != 7 {
		t.Fatalf("first = %+v", res)
	}
	// 重试用了新的订单号，但幂等键相同：返回第一次的订单号，不再扣。
	if res := e.holdAs(8, 100, "key", "h", item(1, 3)); res.Outcome != stockgate.Duplicate || res.OrderID != 7 {
		t.Fatalf("duplicate = %+v, want Duplicate of order 7", res)
	}
	if res := e.holdAs(9, 100, "key", "other", item(1, 1)); res.Outcome != stockgate.KeyReused || res.OrderID != 7 {
		t.Fatalf("reused = %+v, want KeyReused of order 7", res)
	}
	// 幂等键按用户隔离。
	if res := e.holdAs(10, 200, "key", "h", item(1, 3)); res.Outcome != stockgate.Held {
		t.Fatalf("other user same key = %+v, want Held", res)
	}
	e.assertStock(1, 4, 6)

	// 并发的重复请求只有一个扣到。
	var heldCount atomic.Int64
	parallel(20, func(i int) {
		if res := e.holdAs(int64(100+i), 300, "same", "h", item(1, 1)); res.Outcome == stockgate.Held {
			heldCount.Add(1)
		}
	})
	if heldCount.Load() != 1 {
		t.Fatalf("concurrent duplicates held %d times, want 1", heldCount.Load())
	}
	e.assertStock(1, 3, 7)
}

// 防止：归还执行多次加回多次（库存凭空变多）。这是占用记录存在的理由。
func TestReturnIsIdempotent(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 0)
	e.load(2, 10, 0)
	res := e.hold(100, item(1, 3), item(2, 4))
	e.assertStock(1, 7, 3)

	var returned atomic.Int64
	parallel(10, func(int) {
		ok, err := e.gate.Return(t.Context(), res.OrderID)
		if err != nil {
			t.Error(err)
		}
		if ok {
			returned.Add(1)
		}
	})
	if returned.Load() != 1 {
		t.Fatalf("returned %d times, want 1", returned.Load())
	}
	e.assertStock(1, 10, 0)
	e.assertStock(2, 10, 0)

	// 没有受理过的订单号：什么都不做。
	if ok := must[bool](t)(e.gate.Return(t.Context(), 424242)); ok {
		t.Fatal("return of unknown order reported true")
	}
	e.assertStock(1, 10, 0)
}

// 防止：已支付的订单被归还（卖掉的又加回来）；结清把数量加了回去。
func TestSettleThenReturn(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 0)
	res := e.hold(100, item(1, 3))

	if ok := must[bool](t)(e.gate.Settle(t.Context(), res.OrderID)); !ok {
		t.Fatal("settle reported false")
	}
	e.assertStock(1, 7, 0)
	if ok := must[bool](t)(e.gate.Settle(t.Context(), res.OrderID)); ok {
		t.Fatal("second settle reported true")
	}
	if ok := must[bool](t)(e.gate.Return(t.Context(), res.OrderID)); ok {
		t.Fatal("return after settle reported true")
	}
	e.assertStock(1, 7, 0)
}

// 防止：回收和落库同时得手。同一笔占用，认领和“未认领才归还”并发，只能有一方成功：
// 认领成功则数量不加回，回收成功则认领必须失败。
func TestClaimAndReapAreMutuallyExclusive(t *testing.T) {
	e := newEnv(t)
	e.load(1, 1000, 0)

	for range 100 {
		res := e.hold(100, item(1, 1))
		before := e.stock(1)

		var claimed bool
		var reap stockgate.ReapResult
		var wg sync.WaitGroup
		wg.Go(func() {
			_, ok, err := e.gate.Claim(t.Context(), res.OrderID, time.Now())
			if err != nil {
				t.Error(err)
			}
			claimed = ok
		})
		wg.Go(func() {
			r, err := e.gate.ReturnIfUnclaimed(t.Context(), res.OrderID)
			if err != nil {
				t.Error(err)
			}
			reap = r
		})
		wg.Wait()

		after := e.stock(1)
		switch {
		case claimed && reap == stockgate.ReapClaimed:
			if after != before {
				t.Fatalf("claimed hold changed stock: %+v -> %+v", before, after)
			}
			// 清理，让下一轮从干净的状态开始。
			must[bool](t)(e.gate.Return(t.Context(), res.OrderID))
		case !claimed && reap == stockgate.ReapReturned:
			if after.Avail != before.Avail+1 || after.Held != before.Held-1 {
				t.Fatalf("reaped hold: %+v -> %+v", before, after)
			}
		default:
			t.Fatalf("claimed=%v reap=%v: both or neither won", claimed, reap)
		}
	}
}

// 防止：认领不幂等（重复投递的消息第二次认领失败，订单被丢掉）；Get 改变了认领状态。
func TestClaimAndGet(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 0)
	e.load(2, 10, 0)
	at := time.UnixMilli(1_700_000_000_123).UTC()
	_, err := e.gate.Hold(t.Context(), stockgate.HoldRequest{
		OrderID: 7, UserID: 100, IdempotencyKey: "k", RequestHash: []byte("h"),
		Items: []stockgate.Item{item(1, 2), item(2, 3)}, Now: at, IdempotencyTTL: ttl,
	})
	if err != nil {
		t.Fatal(err)
	}

	info, ok, err := e.gate.Get(t.Context(), 7)
	if err != nil || !ok {
		t.Fatalf("Get = %v, %v", ok, err)
	}
	want := []stockgate.Item{item(1, 2), item(2, 3)}
	if info.UserID != 100 || info.Claimed || !info.At.Equal(at) || !slices.Equal(info.Items, want) {
		t.Fatalf("Get = %+v", info)
	}
	for range 2 {
		info, ok, err = e.gate.Claim(t.Context(), 7, time.Now())
		if err != nil || !ok || !info.Claimed || !slices.Equal(info.Items, want) {
			t.Fatalf("Claim = %+v, %v, %v", info, ok, err)
		}
	}
	if r := must[stockgate.ReapResult](t)(e.gate.ReturnIfUnclaimed(t.Context(), 7)); r != stockgate.ReapClaimed {
		t.Fatalf("reap claimed hold = %v, want ReapClaimed", r)
	}
	if _, ok, _ := e.gate.Claim(t.Context(), 999, time.Now()); ok {
		t.Fatal("claim of unknown order succeeded")
	}
}

// 防止：没落库的订单被归还后，幂等键还指着那个不存在的订单，用户重试永远得到一个查不到的订单号。
// 而已落库的订单归还后，幂等键必须保留，重放才能得到同一个订单。
func TestAbortFreesIdempotencyKeyButReturnKeepsIt(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 0)

	e.holdAs(7, 100, "aborted", "h", item(1, 1))
	must[bool](t)(e.gate.Abort(t.Context(), 7))
	if res := e.holdAs(8, 100, "aborted", "h", item(1, 1)); res.Outcome != stockgate.Held || res.OrderID != 8 {
		t.Fatalf("after abort = %+v, want a fresh Held", res)
	}

	e.holdAs(9, 100, "reaped", "h", item(1, 1))
	must[stockgate.ReapResult](t)(e.gate.ReturnIfUnclaimed(t.Context(), 9))
	if res := e.holdAs(10, 100, "reaped", "h", item(1, 1)); res.Outcome != stockgate.Held {
		t.Fatalf("after reap = %+v, want a fresh Held", res)
	}

	e.holdAs(11, 100, "returned", "h", item(1, 1))
	must[bool](t)(e.gate.Return(t.Context(), 11))
	if res := e.holdAs(12, 100, "returned", "h", item(1, 1)); res.Outcome != stockgate.Duplicate || res.OrderID != 11 {
		t.Fatalf("after return = %+v, want Duplicate of order 11", res)
	}
}

// 防止：幂等键过期后补回的映射不生效。
func TestPointIdempotency(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 0)
	if err := e.gate.PointIdempotency(t.Context(), 100, "old", 55, []byte("h"), ttl); err != nil {
		t.Fatal(err)
	}
	if res := e.holdAs(56, 100, "old", "h", item(1, 1)); res.Outcome != stockgate.Duplicate || res.OrderID != 55 {
		t.Fatalf("result = %+v, want Duplicate of order 55", res)
	}
	e.assertStock(1, 10, 0)
}

// 防止：占用存在了多久跟着调用方的时钟走。默认的闸门两头都用 Redis 的时钟：
// 受理方的时钟慢了十分钟（或者快了十分钟），刚登记的占用都不算“超过一分钟”；
// 过了宽限期（这里用 50 毫秒），不管受理方和回收方的时钟是什么都列得出来。
// 2026-12-01 的时钟偏移实验里，慢 90 秒的副本刚受理的占用被另一个副本的回收任务当成孤儿收走了。
func TestHoldsOlderThanIgnoresCallerClocks(t *testing.T) {
	rdb, prefix := newRedis(t)
	gate := stockgate.New(rdb, prefix)
	if _, err := gate.Load(t.Context(), 1, 10, 0); err != nil {
		t.Fatal(err)
	}
	skews := map[int64]time.Duration{1: -10 * time.Minute, 2: 0, 3: 10 * time.Minute}
	for id, skew := range skews {
		res, err := gate.Hold(t.Context(), stockgate.HoldRequest{
			OrderID: id, UserID: 100, IdempotencyKey: strconv.FormatInt(id, 10), RequestHash: []byte("h"),
			Items: []stockgate.Item{item(1, 1)}, Now: time.Now().Add(skew), IdempotencyTTL: ttl,
		})
		if err != nil || res.Outcome != stockgate.Held {
			t.Fatalf("hold %d: %+v, %v", id, res, err)
		}
	}
	// 回收方的时钟也乱给：结果不该跟着它变。
	for _, now := range []time.Time{time.Now().Add(-time.Hour), time.Now(), time.Now().Add(time.Hour)} {
		got := must[[]int64](t)(gate.HoldsOlderThan(t.Context(), now, time.Minute, 10))
		if len(got) != 0 {
			t.Fatalf("HoldsOlderThan(1m) with caller clock %s = %v, want none: the holds are milliseconds old", now.Format(time.TimeOnly), got)
		}
	}
	time.Sleep(80 * time.Millisecond)
	got := must[[]int64](t)(gate.HoldsOlderThan(t.Context(), time.Now().Add(-time.Hour), 50*time.Millisecond, 10))
	slices.Sort(got)
	if !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("HoldsOlderThan(50ms) after 80ms = %v, want [1 2 3]", got)
	}
	if got := must[[]int64](t)(gate.HoldsOlderThan(t.Context(), time.Now(), 50*time.Millisecond, 2)); len(got) != 2 {
		t.Fatalf("HoldsOlderThan limit 2 = %v, want 2 ids", got)
	}
	// 认领之后不再列出；占用上的 ts 仍然是受理方给的时间（订单的创建时间由它来）。
	info, ok, err := gate.Claim(t.Context(), 1, time.Now())
	if err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	if d := time.Until(info.At); d > -9*time.Minute || d < -11*time.Minute {
		t.Errorf("accepted at %s, want the caller's time (10 minutes ago)", info.At)
	}
	got = must[[]int64](t)(gate.HoldsOlderThan(t.Context(), time.Now(), 50*time.Millisecond, 10))
	slices.Sort(got)
	if !slices.Equal(got, []int64{2, 3}) {
		t.Fatalf("HoldsOlderThan after claim = %v, want [2 3]", got)
	}
}

// 可控时钟的那种用法（WithRequestTime）下，HoldsOlderThan 就是“now 减 age 之前登记的”。
// “落库跟不上”的记号：没有记过时读到的是没有；记过之后在窗口之内读得到，过了窗口读不到；再记一次又读得到。
func TestLandingBehindMark(t *testing.T) {
	e := newEnv(t)
	base := time.UnixMilli(1_700_000_000_000)
	behind := func(now time.Time, d time.Duration) bool {
		t.Helper()
		return must[bool](t)(e.gate.LandingBehindWithin(t.Context(), now, d))
	}
	if behind(base, time.Minute) {
		t.Fatal("behind before any mark")
	}
	if err := e.gate.MarkLandingBehind(t.Context(), base); err != nil {
		t.Fatal(err)
	}
	if !behind(base.Add(59*time.Second), time.Minute) {
		t.Error("not behind 59s after the mark with a 1m window")
	}
	if behind(base.Add(time.Minute), time.Minute) {
		t.Error("still behind exactly 1m after the mark with a 1m window")
	}
	if err := e.gate.MarkLandingBehind(t.Context(), base.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if !behind(base.Add(2*time.Minute+time.Second), time.Minute) {
		t.Error("not behind right after the second mark")
	}
	// 记号有过期时间，不会永远留在 Redis 里。
	if ttl := e.rdb.PTTL(t.Context(), e.prefix+"gate:behind_at").Val(); ttl <= 0 || ttl > time.Hour {
		t.Errorf("mark ttl = %v, want within (0, 1h]", ttl)
	}
	for _, d := range []time.Duration{0, -time.Second, time.Hour + time.Second} {
		if _, err := e.gate.LandingBehindWithin(t.Context(), base, d); err == nil {
			t.Errorf("LandingBehindWithin(%v) accepted an out-of-range window", d)
		}
	}
}

// 默认（不带 WithRequestTime）记号用的是 Redis 的时钟：调用方传一个差了一小时的 now 也不影响结果。
func TestLandingBehindMarkIgnoresCallerClocks(t *testing.T) {
	rdb, prefix := newRedis(t)
	gate := stockgate.New(rdb, prefix)
	if err := gate.MarkLandingBehind(t.Context(), time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if !must[bool](t)(gate.LandingBehindWithin(t.Context(), time.Now().Add(time.Hour), time.Minute)) {
		t.Error("mark written and read with skewed caller clocks was not seen")
	}
}

func TestHoldsOlderThanWithRequestTime(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 0)
	base := time.UnixMilli(1_700_000_000_000)
	for i, id := range []int64{1, 2, 3} {
		_, err := e.gate.Hold(t.Context(), stockgate.HoldRequest{
			OrderID: id, UserID: 100, IdempotencyKey: strconv.FormatInt(id, 10), RequestHash: []byte("h"),
			Items: []stockgate.Item{item(1, 1)}, Now: base.Add(time.Duration(i) * time.Minute), IdempotencyTTL: ttl,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	got := must[[]int64](t)(e.gate.HoldsOlderThan(t.Context(), base.Add(3*time.Minute), time.Minute, 10))
	if !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("HoldsOlderThan = %v, want [1 2]", got)
	}
}

// 防止：回收任务拿不到旧的占用，或把还在宽限期内的也拿出来。
func TestHoldsBefore(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 0)
	base := time.UnixMilli(1_700_000_000_000)
	for i, id := range []int64{1, 2, 3} {
		_, err := e.gate.Hold(t.Context(), stockgate.HoldRequest{
			OrderID: id, UserID: 100, IdempotencyKey: strconv.FormatInt(id, 10), RequestHash: []byte("h"),
			Items: []stockgate.Item{item(1, 1)}, Now: base.Add(time.Duration(i) * time.Minute), IdempotencyTTL: ttl,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	got := must[[]int64](t)(e.gate.HoldsBefore(t.Context(), base.Add(2*time.Minute), 10))
	if !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("HoldsBefore = %v, want [1 2]", got)
	}
	if got := must[[]int64](t)(e.gate.HoldsBefore(t.Context(), base.Add(time.Hour), 1)); !slices.Equal(got, []int64{1}) {
		t.Fatalf("HoldsBefore limit 1 = %v, want [1]", got)
	}
	// 归还后不再出现。
	must[bool](t)(e.gate.Return(t.Context(), 1))
	if got := must[[]int64](t)(e.gate.HoldsBefore(t.Context(), base.Add(time.Hour), 10)); !slices.Equal(got, []int64{2, 3}) {
		t.Fatalf("HoldsBefore after return = %v, want [2 3]", got)
	}

	// 认领后从待回收的列表移到已认领的列表：已认领的占用要活到订单结束，
	// 留在原列表里会一直排在最前面，把后面的孤儿挡在回收任务的一批之外。
	for range 2 { // 重复认领不改变结果
		if _, ok, err := e.gate.Claim(t.Context(), 2, time.Now()); err != nil || !ok {
			t.Fatalf("Claim = %v, %v", ok, err)
		}
	}
	if got := must[[]int64](t)(e.gate.HoldsBefore(t.Context(), base.Add(time.Hour), 10)); !slices.Equal(got, []int64{3}) {
		t.Fatalf("HoldsBefore after claim = %v, want [3]", got)
	}
	if got := must[[]int64](t)(e.gate.ClaimedBefore(t.Context(), base.Add(time.Hour), 10)); !slices.Equal(got, []int64{2}) {
		t.Fatalf("ClaimedBefore = %v, want [2]", got)
	}
	// 按受理时间而不是认领时间排：订单 2 是在 base+1m 受理的。
	if got := must[[]int64](t)(e.gate.ClaimedBefore(t.Context(), base.Add(time.Minute), 10)); len(got) != 0 {
		t.Fatalf("ClaimedBefore(base+1m) = %v, want none", got)
	}
	// 已认领的占用结束后，从已认领的列表里消失。
	must[bool](t)(e.gate.Settle(t.Context(), 2))
	if got := must[[]int64](t)(e.gate.ClaimedBefore(t.Context(), base.Add(time.Hour), 10)); len(got) != 0 {
		t.Fatalf("ClaimedBefore after settle = %v, want none", got)
	}
}

// Queued 数的是背压比较的那个队列：受理加一个未认领的，认领把它移到已认领，结束（回收、结清、归还）把它去掉；
// 被背压拒绝的受理不进队列。
func TestQueued(t *testing.T) {
	e := newEnv(t)
	want := func(unclaimed, claimed int64) {
		t.Helper()
		u, c, err := e.gate.Queued(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if u != unclaimed || c != claimed {
			t.Fatalf("Queued = %d unclaimed, %d claimed; want %d, %d", u, c, unclaimed, claimed)
		}
	}
	want(0, 0)
	e.load(1, 100, 0)
	now := time.Now()
	ids := e.admit(now, 5, stockgate.BacklogLimit{})
	want(5, 0)
	for _, id := range ids[:3] {
		e.claim(id, now)
	}
	e.claim(ids[0], now) // 重复认领不重复计数
	want(2, 3)

	// 背压按同一个数拒绝：上限取现在的未认领数，下一个受理被拒，拒绝时报的也是这个数。
	if res := e.holdAt(now, stockgate.BacklogLimit{MaxQueue: 2}); res.Outcome != stockgate.Backlogged || res.Queued != 2 || res.Rule != stockgate.BacklogQueue {
		t.Fatalf("hold at the queue limit = %+v, want Backlogged with 2 queued", res)
	}
	want(2, 3)

	e.reap(ids[3:4])
	must[bool](t)(e.gate.Settle(t.Context(), ids[0]))
	must[bool](t)(e.gate.Return(t.Context(), ids[1]))
	want(1, 1)
}

// 防止：重复装载用 MySQL 的值覆盖闸门里的数量，抹掉还没落到 MySQL 的占用。
func TestLoadOnlyOnce(t *testing.T) {
	e := newEnv(t)
	if ok := must[bool](t)(e.gate.Load(t.Context(), 1, 10, 0)); !ok {
		t.Fatal("first load reported false")
	}
	e.hold(100, item(1, 4))
	if ok := must[bool](t)(e.gate.Load(t.Context(), 1, 10, 5)); ok {
		t.Fatal("second load reported true")
	}
	st := e.stock(1)
	if st.Avail != 6 || st.Held != 4 || st.Limit != 5 {
		t.Fatalf("stock after reload = %+v, want avail=6 held=4 limit=5", st)
	}
	if got := must[[]int64](t)(e.gate.SKUs(t.Context())); !slices.Equal(got, []int64{1}) {
		t.Fatalf("SKUs = %v", got)
	}
}

// 防止：对账修正把闸门调得比 MySQL 的可售还大，或调成负数；修正抹掉并发的扣减。
func TestAdjust(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 0)

	adjust := func(delta, maxAvail int64) int64 {
		t.Helper()
		v, ok, err := e.gate.Adjust(t.Context(), 1, delta, maxAvail)
		if err != nil || !ok {
			t.Errorf("Adjust = %v, %v", ok, err)
		}
		return v
	}
	if v := adjust(5, 100); v != 15 {
		t.Fatalf("adjust +5 = %d, want 15", v)
	}
	if v := adjust(50, 20); v != 20 {
		t.Fatalf("adjust capped = %d, want 20", v)
	}
	if v := adjust(-100, 20); v != 0 {
		t.Fatalf("adjust floored = %d, want 0", v)
	}
	if _, ok, err := e.gate.Adjust(t.Context(), 2, 1, 10); err != nil || ok {
		t.Fatalf("adjust unloaded sku = %v, %v; want false", ok, err)
	}

	// 增量修正与并发的扣减互不影响：从 100 开始，50 个扣减和一次 -10 的修正，最后一定是 40。
	adjust(100, 100)
	var wg sync.WaitGroup
	wg.Go(func() { parallel(50, func(i int) { e.hold(int64(i+1), item(1, 1)) }) })
	wg.Go(func() { adjust(-10, 1000) })
	wg.Wait()
	e.assertStock(1, 40, 50)
}

// Redis 客户端把回复超时的 Adjust 原样再发一遍时，增量只加一遍。
//
// 对账给 Adjust 的时限（2 秒）比客户端的读超时长：Redis 停顿之后第一遍其实执行了、只是回复晚到，
// go-redis 在新连接上重发，调用方看到的是一次成功。这里用一个把回复扣住的转发造出这个局面：
// 读超时 100 毫秒、回复扣 400 毫秒、调用方的时限 3 秒。没有操作号的话结果是 80 不是 90。
func TestAdjustIsAppliedOnceWhenTheClientResendsIt(t *testing.T) {
	e := newEnv(t)
	e.load(1, 100, 0)

	p := testredis.NewProxy(t, 400*time.Millisecond)
	slow, err := redisx.Open(t.Context(), redisx.Config{Addr: p.Addr(), PoolSize: 2, ReadTimeout: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	gate := stockgate.New(slow, e.prefix)
	// 先调一次把脚本装进去：EVALSHA 找不到脚本再 EVAL 是另一回事，不要混进来。
	if v, ok, err := gate.Adjust(t.Context(), 1, 0, 1000); err != nil || !ok || v != 100 {
		t.Fatalf("adjust by 0 = %d, %v, %v; want 100", v, ok, err)
	}

	p.HoldNextReply()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	v, ok, err := gate.Adjust(ctx, 1, -10, 1000)
	if err != nil || !ok || v != 90 {
		t.Errorf("adjust -10 with a late reply = %d, %v, %v; want 90", v, ok, err)
	}
	// 等被扣住的那份回复过去，再看闸门里的数。
	time.Sleep(500 * time.Millisecond)
	e.assertStock(1, 90, 0)

	// 下一次调用是新的操作号，照常加。
	if v, ok, err := gate.Adjust(t.Context(), 1, -10, 1000); err != nil || !ok || v != 80 {
		t.Errorf("the next adjust = %d, %v, %v; want 80", v, ok, err)
	}
}

// 防止：Redis 丢过数据后，旧订单的归还把还没重新装载的 SKU 凭空创建出来（之后会被当作已装载）。
func TestReturnDoesNotResurrectMissingSKU(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 0)
	res := e.hold(100, item(1, 3))
	if err := e.rdb.Del(t.Context(), e.prefix+"gate:sku:1").Err(); err != nil {
		t.Fatal(err)
	}
	if ok := must[bool](t)(e.gate.Return(t.Context(), res.OrderID)); !ok {
		t.Fatal("return reported false")
	}
	if _, ok, _ := e.gate.Stock(t.Context(), 1); ok {
		t.Fatal("return recreated the sku key")
	}
}

// 防止：参数不合法的请求进了脚本。
func TestHoldValidates(t *testing.T) {
	e := newEnv(t)
	good := stockgate.HoldRequest{
		OrderID: 1, UserID: 1, IdempotencyKey: "k", Items: []stockgate.Item{item(1, 1)},
		Now: time.Now(), IdempotencyTTL: ttl,
	}
	for name, mutate := range map[string]func(*stockgate.HoldRequest){
		"no order":   func(r *stockgate.HoldRequest) { r.OrderID = 0 },
		"no user":    func(r *stockgate.HoldRequest) { r.UserID = 0 },
		"no key":     func(r *stockgate.HoldRequest) { r.IdempotencyKey = "" },
		"no items":   func(r *stockgate.HoldRequest) { r.Items = nil },
		"no ttl":     func(r *stockgate.HoldRequest) { r.IdempotencyTTL = 0 },
		"bad qty":    func(r *stockgate.HoldRequest) { r.Items = []stockgate.Item{item(1, 0)} },
		"bad sku id": func(r *stockgate.HoldRequest) { r.Items = []stockgate.Item{item(0, 1)} },
	} {
		req := good
		mutate(&req)
		if _, err := e.gate.Hold(t.Context(), req); err == nil {
			t.Errorf("%s: Hold succeeded, want error", name)
		}
	}
}

// 积压的背压：排队超过 MaxWait 的未认领占用多于 MaxStale 个时拒绝受理，闸门不变。
func TestHoldBacklog(t *testing.T) {
	e := newEnv(t)
	e.load(1, 100, 0)
	start := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	limit := stockgate.BacklogLimit{MaxWait: 30 * time.Second, MaxStale: 2}
	hold := func(at time.Time, key string, backlog stockgate.BacklogLimit) stockgate.HoldResult {
		t.Helper()
		res, err := e.gate.Hold(t.Context(), stockgate.HoldRequest{
			OrderID: e.nextID.Add(1), UserID: 7, IdempotencyKey: key, RequestHash: []byte("h"),
			Items: []stockgate.Item{{SKUID: 1, Quantity: 1}}, Now: at, IdempotencyTTL: ttl, Backlog: backlog,
		})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	avail := func() int64 {
		t.Helper()
		st, _, err := e.gate.Stock(t.Context(), 1)
		if err != nil {
			t.Fatal(err)
		}
		return st.Avail
	}

	// 落库在 start 还活着（心跳），这个测试只看第二条：排队超时的个数。
	if _, _, err := e.gate.Claim(t.Context(), 999_999, start); err != nil {
		t.Fatal(err)
	}
	// 三笔占用在 start 受理，之后一直没被认领。
	var first stockgate.HoldResult
	for i := range 3 {
		res := hold(start, "old"+strconv.Itoa(i), limit)
		if res.Outcome != stockgate.Held {
			t.Fatalf("old %d: %v", i, res.Outcome)
		}
		if i == 0 {
			first = res
		}
	}

	// 排队时长恰好等于 MaxWait 不算超时（截止是开区间）。
	if res := hold(start.Add(30*time.Second), "at-limit", limit); res.Outcome != stockgate.Held {
		t.Fatalf("at the limit: %v, want HELD", res.Outcome)
	}
	// 再晚 1 毫秒，三笔都超时，多于 MaxStale=2。
	late := start.Add(30*time.Second + time.Millisecond)
	before := avail()
	res := hold(late, "late", limit)
	if res.Outcome != stockgate.Backlogged || res.Queued != 3 || res.Rule != stockgate.BacklogStale {
		t.Fatalf("late: %+v, want BACKLOGGED with 3 stale", res)
	}
	if got := avail(); got != before {
		t.Fatalf("avail changed from %d to %d on a backlogged hold", before, got)
	}
	// 被拒绝时没有写幂等键：同一个键稍后可以正常受理。
	if res := hold(late, "late", stockgate.BacklogLimit{}); res.Outcome != stockgate.Held {
		t.Fatalf("retry of a backlogged key without limit: %v, want HELD", res.Outcome)
	}

	// 已受理过的请求重试时仍然得到原来的订单，不会因为积压被拒绝。
	if res := hold(late, "old0", limit); res.Outcome != stockgate.Duplicate || res.OrderID != first.OrderID {
		t.Fatalf("duplicate while backlogged: %+v", res)
	}
	// 卖完的请求得到“卖完”，而不是“稍后重试”。
	if res, err := e.gate.Hold(t.Context(), stockgate.HoldRequest{
		OrderID: e.nextID.Add(1), UserID: 7, IdempotencyKey: "huge", RequestHash: []byte("h"),
		Items: []stockgate.Item{{SKUID: 1, Quantity: 1000}}, Now: late, IdempotencyTTL: ttl, Backlog: limit,
	}); err != nil || res.Outcome != stockgate.Insufficient {
		t.Fatalf("sold out while backlogged: %+v, %v", res, err)
	}

	// 认领之后不再算在队列里：认领一笔，剩下两笔超时，不多于 MaxStale。
	if _, ok, err := e.gate.Claim(t.Context(), first.OrderID, late); err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	if res := hold(late, "after-claim", limit); res.Outcome != stockgate.Held {
		t.Fatalf("after claim: %v, want HELD", res.Outcome)
	}
}

func TestHoldRejectsNegativeBacklogLimit(t *testing.T) {
	e := newEnv(t)
	e.load(1, 100, 0)
	for _, b := range []stockgate.BacklogLimit{{MaxQueue: -1}, {MaxWait: -time.Second}, {MaxWait: time.Second, MaxStale: -1}} {
		_, err := e.gate.Hold(t.Context(), stockgate.HoldRequest{
			OrderID: e.nextID.Add(1), UserID: 7, IdempotencyKey: "k", RequestHash: []byte("h"),
			Items: []stockgate.Item{{SKUID: 1, Quantity: 1}}, Now: time.Now(), IdempotencyTTL: ttl, Backlog: b,
		})
		if err == nil {
			t.Errorf("backlog %+v: want error", b)
		}
	}
}

// 队列长度上限：未认领的占用达到 MaxQueue 时拒绝，队列永远不超过 MaxQueue；认领一笔就空出一个位置。
func TestHoldQueueLimit(t *testing.T) {
	e := newEnv(t)
	e.load(1, 100, 0)
	limit := stockgate.BacklogLimit{MaxQueue: 3}
	now := time.Now()
	hold := func(key string) stockgate.HoldResult {
		t.Helper()
		res, err := e.gate.Hold(t.Context(), stockgate.HoldRequest{
			OrderID: e.nextID.Add(1), UserID: 7, IdempotencyKey: key, RequestHash: []byte("h"),
			Items: []stockgate.Item{{SKUID: 1, Quantity: 1}}, Now: now, IdempotencyTTL: ttl, Backlog: limit,
		})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	var first int64
	for i := range 3 {
		res := hold("q" + strconv.Itoa(i))
		if res.Outcome != stockgate.Held {
			t.Fatalf("hold %d: %v", i, res.Outcome)
		}
		if i == 0 {
			first = res.OrderID
		}
	}
	if res := hold("q3"); res.Outcome != stockgate.Backlogged || res.Queued != 3 {
		t.Fatalf("4th hold: %+v, want BACKLOGGED with 3 queued", res)
	}
	if _, ok, err := e.gate.Claim(t.Context(), first, time.Now()); err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	if res := hold("q3"); res.Outcome != stockgate.Held {
		t.Fatalf("after claim: %v, want HELD", res.Outcome)
	}
}

// 并发受理时队列长度上限仍然严格成立：脚本里的检查和写入是原子的。
func TestHoldQueueLimitConcurrent(t *testing.T) {
	e := newEnv(t)
	e.load(1, 1000, 0)
	const maxQueue = 50
	var held atomic.Int64
	parallel(300, func(i int) {
		res, err := e.gate.Hold(t.Context(), stockgate.HoldRequest{
			OrderID: e.nextID.Add(1), UserID: int64(i + 1), IdempotencyKey: "c", RequestHash: []byte("h"),
			Items: []stockgate.Item{{SKUID: 1, Quantity: 1}}, Now: time.Now(), IdempotencyTTL: ttl,
			Backlog: stockgate.BacklogLimit{MaxQueue: maxQueue},
		})
		if err != nil {
			t.Errorf("hold: %v", err)
			return
		}
		if res.Outcome == stockgate.Held {
			held.Add(1)
		}
	})
	if n := held.Load(); n != maxQueue {
		t.Fatalf("held %d, want exactly %d", n, maxQueue)
	}
	if n, err := e.rdb.ZCard(t.Context(), e.prefix+"gate:holds").Result(); err != nil || n != maxQueue {
		t.Fatalf("queue length %d (%v), want %d", n, err, maxQueue)
	}
}

// ---------- 落库心跳（第三条背压） ----------

var stallLimit = stockgate.BacklogLimit{MaxWait: 30 * time.Second, MaxStale: 2}

// holdAt 在 at 时刻用新的订单号和幂等键受理一件 SKU 1。
func (e *env) holdAt(at time.Time, backlog stockgate.BacklogLimit) stockgate.HoldResult {
	e.t.Helper()
	id := e.nextID.Add(1)
	res, err := e.gate.Hold(e.t.Context(), stockgate.HoldRequest{
		OrderID: id, UserID: 7, IdempotencyKey: "k" + strconv.FormatInt(id, 10), RequestHash: []byte("h"),
		Items: []stockgate.Item{item(1, 1)}, Now: at, IdempotencyTTL: ttl, Backlog: backlog,
	})
	if err != nil {
		e.t.Errorf("hold order %d: %v", id, err)
	}
	return res
}

// admit 在 at 时刻连续受理最多 n 次，返回被受理的订单号；遇到 Backlogged 就停下。
func (e *env) admit(at time.Time, n int, backlog stockgate.BacklogLimit) []int64 {
	e.t.Helper()
	var ids []int64
	for range n {
		res := e.holdAt(at, backlog)
		switch res.Outcome {
		case stockgate.Held:
			ids = append(ids, res.OrderID)
		case stockgate.Backlogged:
			return ids
		default:
			e.t.Fatalf("hold: %+v", res)
		}
	}
	return ids
}

func (e *env) claim(orderID int64, at time.Time) bool {
	e.t.Helper()
	_, ok, err := e.gate.Claim(e.t.Context(), orderID, at)
	if err != nil {
		e.t.Fatalf("claim %d: %v", orderID, err)
	}
	return ok
}

func (e *env) reap(ids []int64) {
	e.t.Helper()
	for _, id := range ids {
		if r := must[stockgate.ReapResult](e.t)(e.gate.ReturnIfUnclaimed(e.t.Context(), id)); r != stockgate.ReapReturned {
			e.t.Fatalf("reap %d = %v, want ReapReturned", id, r)
		}
	}
}

func (e *env) heartbeat() (int64, bool) {
	e.t.Helper()
	v, err := e.rdb.Get(e.t.Context(), e.prefix+"gate:claim_at").Int64()
	if errors.Is(err, redis.Nil) {
		return 0, false
	}
	if err != nil {
		e.t.Fatal(err)
	}
	return v, true
}

// stall 让落库在 start 还活着、之后停住：受理一批，时间推过 MaxWait 后被第二条拒绝，
// 回收任务把它们还掉。返回此刻的时间。
func (e *env) stall(start time.Time) time.Time {
	e.t.Helper()
	e.claim(1, start)
	queued := e.admit(start, 10, stallLimit)
	if len(queued) != 10 {
		e.t.Fatalf("live landing admitted %d, want 10", len(queued))
	}
	now := start.Add(stallLimit.MaxWait + time.Second)
	if res := e.holdAt(now, stallLimit); res.Outcome != stockgate.Backlogged {
		e.t.Fatalf("stale queue: %+v, want BACKLOGGED", res)
	}
	e.reap(queued)
	return now
}

// 防止：落库停住时，回收任务把排队超时的占用还掉后受理重新打开，新订单再排到超时、再被回收，循环下去。
// 心跳不会被回收抹掉：每个宽限期最多放进 MaxStale+1 个探测订单。
func TestHoldStalledLandingDoesNotCycle(t *testing.T) {
	e := newEnv(t)
	e.load(1, 1000, 0)
	now := e.stall(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))

	for cycle := range 5 {
		probes := e.admit(now, 50, stallLimit)
		if int64(len(probes)) != stallLimit.MaxStale+1 {
			t.Fatalf("cycle %d: admitted %d while landing is stalled, want %d", cycle, len(probes), stallLimit.MaxStale+1)
		}
		before := e.stock(1)
		res := e.holdAt(now, stallLimit)
		if res.Outcome != stockgate.Backlogged || res.Queued != stallLimit.MaxStale+1 || res.Rule != stockgate.BacklogStalled {
			t.Fatalf("cycle %d: %+v, want BACKLOGGED with %d queued", cycle, res, stallLimit.MaxStale+1)
		}
		if after := e.stock(1); after != before {
			t.Fatalf("backlogged hold changed stock: %+v -> %+v", before, after)
		}
		now = now.Add(stallLimit.MaxWait + time.Second)
		e.reap(probes)
	}
	e.assertStock(1, 1000, 0)
}

// 落库恢复：一次认领刷新心跳后受理恢复正常。占用不存在的认领也算，
// 恢复后的消费者最先消费到的往往正是已被回收的订单的消息。
func TestHoldResumesAfterClaim(t *testing.T) {
	for name, claimLive := range map[string]bool{"hold exists": true, "hold reaped": false} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.load(1, 1000, 0)
			now := e.stall(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
			probes := e.admit(now, 50, stallLimit)
			if int64(len(probes)) != stallLimit.MaxStale+1 {
				t.Fatalf("stalled landing admitted %d, want %d", len(probes), stallLimit.MaxStale+1)
			}

			target := int64(424242) // 已被回收或从未存在
			if claimLive {
				target = probes[0]
			}
			now = now.Add(time.Second)
			if ok := e.claim(target, now); ok != claimLive {
				t.Fatalf("claim %d = %v, want %v", target, ok, claimLive)
			}
			if got := e.admit(now, 20, stallLimit); len(got) != 20 {
				t.Fatalf("after claim admitted %d, want 20", len(got))
			}
		})
	}
}

// 冷启动：没有心跳、队列为空，第一批照常受理，直到队列超过 MaxStale。
func TestHoldColdStart(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	e := newEnv(t)
	e.load(1, 1000, 0)
	if got := e.admit(now, 50, stallLimit); int64(len(got)) != stallLimit.MaxStale+1 {
		t.Fatalf("cold start admitted %d, want %d", len(got), stallLimit.MaxStale+1)
	}
	if _, ok := e.heartbeat(); ok {
		t.Fatal("Hold wrote the heartbeat")
	}

	// MaxStale 为 0 也不会因为没有心跳而永远关闭：放进一个探测订单。
	e2 := newEnv(t)
	e2.load(1, 1000, 0)
	if got := e2.admit(now, 50, stockgate.BacklogLimit{MaxWait: time.Second}); len(got) != 1 {
		t.Fatalf("cold start with MaxStale=0 admitted %d, want 1", len(got))
	}
}

// 心跳只往前走；Get 不刷新心跳；重复认领、认领不存在的占用都推进心跳。
func TestHeartbeat(t *testing.T) {
	e := newEnv(t)
	e.load(1, 1000, 0)
	t0 := time.UnixMilli(1_700_000_000_000)
	res := e.holdAt(t0, stockgate.BacklogLimit{})

	if _, ok, err := e.gate.Get(t.Context(), res.OrderID); err != nil || !ok {
		t.Fatalf("Get = %v, %v", ok, err)
	}
	if _, ok, err := e.gate.Get(t.Context(), 999); err != nil || ok {
		t.Fatalf("Get unknown = %v, %v", ok, err)
	}
	if _, ok := e.heartbeat(); ok {
		t.Fatal("Get wrote the heartbeat")
	}

	later := t0.Add(time.Minute)
	if !e.claim(res.OrderID, later) {
		t.Fatal("claim failed")
	}
	for _, at := range []time.Time{t0, later.Add(-time.Millisecond)} {
		e.claim(999, at)
		e.claim(res.OrderID, at)
		if v, ok := e.heartbeat(); !ok || v != later.UnixMilli() {
			t.Fatalf("heartbeat after an earlier claim = %d, %v; want %d", v, ok, later.UnixMilli())
		}
	}

	latest := later.Add(time.Second)
	e.claim(res.OrderID, latest) // 已认领过
	if v, _ := e.heartbeat(); v != latest.UnixMilli() {
		t.Fatalf("heartbeat after reclaim = %d, want %d", v, latest.UnixMilli())
	}
	e.claim(999, latest.Add(time.Second)) // 占用不存在
	if v, _ := e.heartbeat(); v != latest.Add(time.Second).UnixMilli() {
		t.Fatalf("heartbeat after claiming a missing hold = %d, want %d", v, latest.Add(time.Second).UnixMilli())
	}
	if _, _, err := e.gate.Get(t.Context(), res.OrderID); err != nil {
		t.Fatal(err)
	}
	if v, _ := e.heartbeat(); v != latest.Add(time.Second).UnixMilli() {
		t.Fatalf("Get moved the heartbeat to %d", v)
	}
}

// MaxWait 为 0 时不看心跳，只有队列长度上限生效。
func TestHoldNoMaxWaitIgnoresHeartbeat(t *testing.T) {
	e := newEnv(t)
	e.load(1, 1000, 0)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	if got := e.admit(now, 20, stockgate.BacklogLimit{MaxStale: 0}); len(got) != 20 {
		t.Fatalf("MaxWait=0 admitted %d, want 20", len(got))
	}
	if got := e.admit(now, 20, stockgate.BacklogLimit{MaxQueue: 25}); len(got) != 5 {
		t.Fatalf("MaxQueue=25 admitted %d more, want 5", len(got))
	}
}

// 并发受理和认领：心跳最终是最大的认领时间，库存恒等式成立，每个受理的订单恰好在一个队列里。
func TestHoldAndClaimConcurrent(t *testing.T) {
	e := newEnv(t)
	const total = 1000
	e.load(1, total, 0)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	first := e.nextID.Load() + 1

	var held, backlogged, claimed, maxBeat atomic.Int64
	parallel(600, func(i int) {
		if i%2 == 0 {
			switch res := e.holdAt(now, stallLimit); res.Outcome {
			case stockgate.Held:
				held.Add(1)
			case stockgate.Backlogged:
				backlogged.Add(1)
			default:
				t.Errorf("hold: %+v", res)
			}
			return
		}
		// 认领一个可能已受理、可能还没受理的订单号，时间乱序。
		at := now.Add(time.Duration(i%37) * time.Millisecond)
		_, ok, err := e.gate.Claim(t.Context(), first+int64(i/2), at)
		if err != nil {
			t.Errorf("claim: %v", err)
			return
		}
		if ok {
			claimed.Add(1)
		}
		for {
			cur := maxBeat.Load()
			if at.UnixMilli() <= cur || maxBeat.CompareAndSwap(cur, at.UnixMilli()) {
				break
			}
		}
	})

	if held.Load()+backlogged.Load() != 300 {
		t.Fatalf("held=%d backlogged=%d, want 300 in total", held.Load(), backlogged.Load())
	}
	e.assertStock(1, total-held.Load(), held.Load())
	queued := must[int64](t)(e.rdb.ZCard(t.Context(), e.prefix+"gate:holds").Result())
	inClaimed := must[int64](t)(e.rdb.ZCard(t.Context(), e.prefix+"gate:claimed").Result())
	if queued+inClaimed != held.Load() || inClaimed != claimed.Load() {
		t.Fatalf("holds=%d claimed=%d, want %d in total and %d claimed", queued, inClaimed, held.Load(), claimed.Load())
	}
	if v, ok := e.heartbeat(); !ok || v != maxBeat.Load() {
		t.Fatalf("heartbeat = %d, %v; want %d", v, ok, maxBeat.Load())
	}
}

// Memory 读的是整个实例的数：已用内存总是正的，上限没设时是 0。
func TestMemory(t *testing.T) {
	e := newEnv(t)
	used, limit, err := e.gate.Memory(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if used <= 0 || limit < 0 {
		t.Errorf("Memory = used %d, limit %d; want used > 0 and limit >= 0", used, limit)
	}
	want, err := e.rdb.ConfigGet(t.Context(), "maxmemory").Result()
	if err != nil {
		t.Fatal(err)
	}
	if got := strconv.FormatInt(limit, 10); want["maxmemory"] != got {
		t.Errorf("limit = %s, want the instance's maxmemory %s", got, want["maxmemory"])
	}
}

// ---------- 按队列计数的背压（HoldRequest.Queue） ----------

// holdIn 在 at 时刻受理一件 SKU 1，排进队列 queue。
func (e *env) holdIn(queue string, at time.Time, backlog stockgate.BacklogLimit) stockgate.HoldResult {
	e.t.Helper()
	id := e.nextID.Add(1)
	res, err := e.gate.Hold(e.t.Context(), stockgate.HoldRequest{
		OrderID: id, UserID: 7, IdempotencyKey: "k" + strconv.FormatInt(id, 10), RequestHash: []byte("h"),
		Items: []stockgate.Item{item(1, 1)}, Now: at, IdempotencyTTL: ttl, Backlog: backlog, Queue: queue,
	})
	if err != nil {
		e.t.Fatalf("hold order %d: %v", id, err)
	}
	return res
}

// queueLen 返回队列 queue 的索引里有几个成员。
func (e *env) queueLen(queue string) int64 {
	e.t.Helper()
	n, err := e.rdb.ZCard(e.t.Context(), e.prefix+"gate:holds:q:"+queue).Result()
	if err != nil {
		e.t.Fatal(err)
	}
	return n
}

// 队列长度上限按队列各数各的：一条满了只拒绝排进它的，别的队列照常受理。
// 占用离开队列的四条路（认领、撤销、回收、归还）都把它从这条队列里拿掉，空出位置。
func TestHoldQueueLimitPerQueue(t *testing.T) {
	e := newEnv(t)
	e.load(1, 100, 0)
	limit := stockgate.BacklogLimit{MaxQueue: 2}
	now := time.Now()

	var q0 []int64
	for i := range 2 {
		res := e.holdIn("0", now, limit)
		if res.Outcome != stockgate.Held {
			t.Fatalf("queue 0 hold %d: %+v", i, res)
		}
		q0 = append(q0, res.OrderID)
	}
	if res := e.holdIn("0", now, limit); res.Outcome != stockgate.Backlogged || res.Rule != stockgate.BacklogQueue || res.Queued != 2 {
		t.Fatalf("queue 0 is full: got %+v, want Backlogged by the queue rule with 2 queued", res)
	}
	// 全部占用已经有 2 个（等于上限），但它们都在队列 0 里：队列 1 不受影响。
	var q1 []int64
	for i := range 2 {
		res := e.holdIn("1", now, limit)
		if res.Outcome != stockgate.Held {
			t.Fatalf("queue 1 hold %d while queue 0 is full: %+v", i, res)
		}
		q1 = append(q1, res.OrderID)
	}
	if res := e.holdIn("1", now, limit); res.Outcome != stockgate.Backlogged {
		t.Fatalf("queue 1 is full: got %+v", res)
	}
	e.assertStock(1, 96, 4)

	// 认领。
	if !e.claim(q0[0], now) {
		t.Fatal("claim failed")
	}
	if n := e.queueLen("0"); n != 1 {
		t.Fatalf("queue 0 has %d after a claim, want 1", n)
	}
	// 撤销（发消息失败）。
	if ok, err := e.gate.Abort(t.Context(), q0[1]); err != nil || !ok {
		t.Fatalf("abort: %v %v", ok, err)
	}
	// 回收（未认领超时）。
	if r, err := e.gate.ReturnIfUnclaimed(t.Context(), q1[0]); err != nil || r != stockgate.ReapReturned {
		t.Fatalf("reap: %v %v", r, err)
	}
	// 归还（没有先认领就归还，正常流程里不会发生，但索引也要跟着清）。
	if ok, err := e.gate.Return(t.Context(), q1[1]); err != nil || !ok {
		t.Fatalf("return: %v %v", ok, err)
	}
	if a, b := e.queueLen("0"), e.queueLen("1"); a != 0 || b != 0 {
		t.Fatalf("queues have %d and %d members after all holds left, want 0 and 0", a, b)
	}
	for _, q := range []string{"0", "1"} {
		if res := e.holdIn(q, now, limit); res.Outcome != stockgate.Held {
			t.Fatalf("queue %s after it drained: %+v", q, res)
		}
	}
}

// 第二条（排队超时的个数）也按队列数：队列 0 里有超时的，只拒绝排进队列 0 的。
func TestHoldStaleCountPerQueue(t *testing.T) {
	e := newEnv(t)
	e.load(1, 100, 0)
	limit := stockgate.BacklogLimit{MaxWait: 30 * time.Second, MaxStale: 1}
	start := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	for i := range 2 {
		if res := e.holdIn("0", start, limit); res.Outcome != stockgate.Held {
			t.Fatalf("old hold %d: %+v", i, res)
		}
	}
	later := start.Add(31 * time.Second)
	// 落库活着（心跳是新的）：这个测试只看第二条。
	e.claim(999_999, later)
	if res := e.holdIn("0", later, limit); res.Outcome != stockgate.Backlogged || res.Rule != stockgate.BacklogStale || res.Queued != 2 {
		t.Fatalf("queue 0 has 2 stale holds: got %+v, want Backlogged by the stale rule", res)
	}
	if res := e.holdIn("1", later, limit); res.Outcome != stockgate.Held {
		t.Fatalf("queue 1 has no stale holds: got %+v", res)
	}
}

// 第三条不分队列：落库整个没有动静时，全部占用超过 MaxStale 就拒绝，不管新订单排进哪条队列。
func TestHoldStalledIgnoresQueues(t *testing.T) {
	e := newEnv(t)
	e.load(1, 100, 0)
	start := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	// 没有心跳。三笔占用分在三条队列里，每条队列自己都没有超过任何上限。
	for _, q := range []string{"0", "1", "2"} {
		if res := e.holdIn(q, start, stallLimit); res.Outcome != stockgate.Held {
			t.Fatalf("probe in queue %s: %+v", q, res)
		}
	}
	if res := e.holdIn("3", start, stallLimit); res.Outcome != stockgate.Backlogged || res.Rule != stockgate.BacklogStalled {
		t.Fatalf("landing has no heartbeat and 3 holds are queued: got %+v, want Backlogged by the stalled rule", res)
	}
}

// 索引里的残留：占用已经不在了（这里模拟旧版本的脚本认领了它，没有清索引），条目还留在队列的索引里。
// 在 IndexHorizon 之内它仍然占着位置；过了之后 Hold 把它丢掉，位置空出来。不设 IndexHorizon 就一直占着。
func TestHoldQueueIndexDropsLeftovers(t *testing.T) {
	e := newEnv(t)
	e.load(1, 100, 0)
	start := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	limit := stockgate.BacklogLimit{MaxQueue: 1, IndexHorizon: 2 * time.Minute}
	res := e.holdIn("0", start, limit)
	if res.Outcome != stockgate.Held {
		t.Fatalf("first hold: %+v", res)
	}
	// 旧版本的认领：从 gate:holds 移到 gate:claimed，不碰 gate:holds:q:0。
	id := strconv.FormatInt(res.OrderID, 10)
	if err := e.rdb.ZRem(t.Context(), e.prefix+"gate:holds", id).Err(); err != nil {
		t.Fatal(err)
	}
	if err := e.rdb.HSet(t.Context(), e.prefix+"gate:hold:"+id, "claimed", "1").Err(); err != nil {
		t.Fatal(err)
	}

	if res := e.holdIn("0", start.Add(time.Minute), limit); res.Outcome != stockgate.Backlogged {
		t.Fatalf("leftover within the horizon still counts: got %+v", res)
	}
	noHorizon := stockgate.BacklogLimit{MaxQueue: 1}
	if res := e.holdIn("0", start.Add(time.Hour), noHorizon); res.Outcome != stockgate.Backlogged {
		t.Fatalf("without a horizon the leftover stays: got %+v", res)
	}
	if res := e.holdIn("0", start.Add(2*time.Minute+time.Second), limit); res.Outcome != stockgate.Held {
		t.Fatalf("leftover past the horizon is dropped: got %+v", res)
	}
	if n := e.queueLen("0"); n != 1 {
		t.Fatalf("queue 0 has %d members, want 1 (the new hold only)", n)
	}
}

// 不分队列的占用（Queue 为空）不进任何队列的索引，也不被队列的上限数进去；它自己仍然按全部占用数。
func TestHoldWithoutQueueIsUnchanged(t *testing.T) {
	e := newEnv(t)
	e.load(1, 100, 0)
	limit := stockgate.BacklogLimit{MaxQueue: 2}
	now := time.Now()
	for i := range 2 {
		if res := e.holdIn("", now, limit); res.Outcome != stockgate.Held {
			t.Fatalf("hold %d: %+v", i, res)
		}
	}
	if res := e.holdIn("", now, limit); res.Outcome != stockgate.Backlogged || res.Queued != 2 {
		t.Fatalf("got %+v, want Backlogged with 2 queued", res)
	}
	if res := e.holdIn("0", now, limit); res.Outcome != stockgate.Held {
		t.Fatalf("queue 0 is empty: got %+v", res)
	}
	keys, err := e.rdb.Keys(t.Context(), e.prefix+"gate:holds:q:*").Result()
	if err != nil || len(keys) != 1 {
		t.Fatalf("queue index keys %v (%v), want only queue 0", keys, err)
	}
}

func TestHoldRejectsBadQueueName(t *testing.T) {
	e := newEnv(t)
	e.load(1, 100, 0)
	for _, q := range []string{"a:b", "0 1", "队列", strings.Repeat("x", 33)} {
		_, err := e.gate.Hold(t.Context(), stockgate.HoldRequest{
			OrderID: e.nextID.Add(1), UserID: 7, IdempotencyKey: "k", RequestHash: []byte("h"),
			Items: []stockgate.Item{item(1, 1)}, Now: time.Now(), IdempotencyTTL: ttl, Queue: q,
		})
		if err == nil {
			t.Errorf("queue %q: want error", q)
		}
	}
}

// 并发受理、同时并发认领时，每条队列的上限仍然严格成立，全部认领完之后索引是空的。
func TestHoldQueueLimitPerQueueConcurrent(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10000, 0)
	const (
		queues   = 4
		maxQueue = 20
	)
	limit := stockgate.BacklogLimit{MaxQueue: maxQueue}
	var (
		mu   sync.Mutex
		held []int64
		over atomic.Int64
	)
	stop := make(chan struct{})
	var watcher sync.WaitGroup
	watcher.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			for q := range queues {
				if e.queueLen(strconv.Itoa(q)) > maxQueue {
					over.Add(1)
				}
			}
		}
	})
	parallel(400, func(i int) {
		id := e.nextID.Add(1)
		res, err := e.gate.Hold(t.Context(), stockgate.HoldRequest{
			OrderID: id, UserID: int64(i + 1), IdempotencyKey: "c", RequestHash: []byte("h"),
			Items: []stockgate.Item{item(1, 1)}, Now: time.Now(), IdempotencyTTL: ttl,
			Backlog: limit, Queue: strconv.Itoa(i % queues),
		})
		if err != nil {
			t.Errorf("hold: %v", err)
			return
		}
		if res.Outcome != stockgate.Held {
			return
		}
		mu.Lock()
		held = append(held, id)
		mu.Unlock()
		// 一半的占用马上被认领，给后来的腾位置。
		if i%2 == 0 {
			if _, _, err := e.gate.Claim(t.Context(), id, time.Now()); err != nil {
				t.Errorf("claim: %v", err)
			}
		}
	})
	close(stop)
	watcher.Wait()
	if n := over.Load(); n != 0 {
		t.Fatalf("a queue was seen above its limit %d times", n)
	}
	if len(held) < queues*maxQueue {
		t.Fatalf("held %d, want at least %d (every queue filled)", len(held), queues*maxQueue)
	}
	for _, id := range held {
		if _, _, err := e.gate.Claim(t.Context(), id, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	for q := range queues {
		if n := e.queueLen(strconv.Itoa(q)); n != 0 {
			t.Fatalf("queue %d has %d members after every hold was claimed", q, n)
		}
	}
	if n, err := e.rdb.ZCard(t.Context(), e.prefix+"gate:holds").Result(); err != nil || n != 0 {
		t.Fatalf("gate:holds has %d (%v), want 0", n, err)
	}
}

// Reject 按原因少还一样（见它的说明）：正本说没有货的，数量不加回、已购数量减回去；
// 正本说到限购的，数量加回、已购数量不减。两种都删幂等键，重复调用只有第一次生效。
func TestRejectKeepsTheSideThatWasWrong(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 1)

	e.holdAs(7, 100, "k", "h", item(1, 1))
	if ok := must[bool](t)(e.gate.Reject(t.Context(), 7, stockgate.RejectNoStock)); !ok {
		t.Fatal("reject reported false")
	}
	e.assertStock(1, 9, 0)
	if ok := must[bool](t)(e.gate.Reject(t.Context(), 7, stockgate.RejectNoStock)); ok {
		t.Fatal("second reject reported true")
	}
	// 同一个用户、同一个键再来：是一次全新的受理，没有被限购挡住。
	if res := e.holdAs(8, 100, "k", "h", item(1, 1)); res.Outcome != stockgate.Held || res.OrderID != 8 {
		t.Fatalf("after reject for stock = %+v, want a fresh Held", res)
	}

	must[bool](t)(e.gate.Reject(t.Context(), 8, stockgate.RejectUserLimit))
	e.assertStock(1, 9, 0)
	if res := e.holdAs(9, 100, "k", "h", item(1, 1)); res.Outcome != stockgate.LimitExceeded {
		t.Fatalf("after reject for user limit = %+v, want LimitExceeded", res)
	}
	if res := e.holdAs(10, 200, "k", "h", item(1, 1)); res.Outcome != stockgate.Held {
		t.Fatalf("another user = %+v, want Held", res)
	}
	if _, err := e.gate.Reject(t.Context(), 10, 0); err == nil {
		t.Fatal("reject with an unknown reason did not fail")
	}
}

func TestIdempotencyLookup(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 0)
	if _, _, found := must3(t)(e.gate.Idempotency(t.Context(), 100, "k", []byte("h"))); found {
		t.Fatal("found a key that was never used")
	}
	e.holdAs(7, 100, "k", "h", item(1, 1))
	id, same, found := must3(t)(e.gate.Idempotency(t.Context(), 100, "k", []byte("h")))
	if !found || !same || id != 7 {
		t.Fatalf("lookup = %d, %v, %v", id, same, found)
	}
	if _, same, found := must3(t)(e.gate.Idempotency(t.Context(), 100, "k", []byte("other"))); !found || same {
		t.Fatalf("lookup with another hash: same = %v, found = %v", same, found)
	}
	e.assertStock(1, 9, 1) // 只读，不扣
	must[bool](t)(e.gate.Abort(t.Context(), 7))
	if _, _, found := must3(t)(e.gate.Idempotency(t.Context(), 100, "k", []byte("h"))); found {
		t.Fatal("found the key of an aborted hold")
	}
}

func TestClaimManyAndSettleMany(t *testing.T) {
	e := newEnv(t)
	e.load(1, 10, 5)
	e.holdAs(7, 100, "a", "h", item(1, 1))
	e.holdAs(8, 101, "b", "h", item(1, 1))

	// 脚本不在 Redis 里（重启过、换了主库）时管道自己装载再重发。
	if err := e.rdb.ScriptFlush(t.Context()).Err(); err != nil {
		t.Fatal(err)
	}
	held := must[[]bool](t)(e.gate.ClaimMany(t.Context(), []int64{7, 999, 8, 7}, time.Now()))
	if want := []bool{true, false, true, true}; !slices.Equal(held, want) {
		t.Fatalf("held = %v, want %v", held, want)
	}
	// 认领了的不再被回收。
	if r := must[stockgate.ReapResult](t)(e.gate.ReturnIfUnclaimed(t.Context(), 7)); r != stockgate.ReapClaimed {
		t.Fatalf("reap after ClaimMany = %v, want ReapClaimed", r)
	}
	if err := e.rdb.ScriptFlush(t.Context()).Err(); err != nil {
		t.Fatal(err)
	}
	if err := e.gate.SettleMany(t.Context(), []int64{7, 999, 8, 7}); err != nil {
		t.Fatal(err)
	}
	// 结清不把数量加回去，占用没有了。
	e.assertStock(1, 8, 0)
	if _, found, err := e.gate.Get(t.Context(), 7); err != nil || found {
		t.Fatalf("hold 7 after SettleMany: found=%v err=%v", found, err)
	}
	if held := must[[]bool](t)(e.gate.ClaimMany(t.Context(), nil, time.Now())); len(held) != 0 {
		t.Fatalf("ClaimMany(nil) = %v", held)
	}
}

func must3(t *testing.T) func(int64, bool, bool, error) (int64, bool, bool) {
	return func(id int64, same, found bool, err error) (int64, bool, bool) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return id, same, found
	}
}

// Unload 只拿掉没有占用的 SKU，连同每人已购数量和登记；有占用时不动；之后的 Hold 得到 NotLoaded。
func TestUnload(t *testing.T) {
	e := newEnv(t)
	ctx := t.Context()
	e.load(1, 10, 1)
	e.load(2, 10, 0)
	busy := e.hold(100, item(1, 1))
	done := e.hold(101, item(1, 1))
	if ok := must[bool](t)(e.gate.Settle(ctx, done.OrderID)); !ok {
		t.Fatal("settle reported false")
	}

	// 用户 100 的占用还在：不动。
	if got := must[stockgate.UnloadResult](t)(e.gate.Unload(ctx, 1)); got != stockgate.UnloadBusy {
		t.Fatalf("Unload with a live hold = %v, want UnloadBusy", got)
	}
	e.assertStock(1, 8, 1)
	if n := must[int64](t)(e.rdb.HLen(ctx, e.prefix+"gate:bought:1").Result()); n != 2 {
		t.Fatalf("bought entries after a refused unload = %d, want 2", n)
	}

	if ok := must[bool](t)(e.gate.Settle(ctx, busy.OrderID)); !ok {
		t.Fatal("settle reported false")
	}
	if got := must[stockgate.UnloadResult](t)(e.gate.Unload(ctx, 1)); got != stockgate.Unloaded {
		t.Fatalf("Unload = %v, want Unloaded", got)
	}
	for _, k := range []string{"gate:sku:1", "gate:bought:1"} {
		if n := must[int64](t)(e.rdb.Exists(ctx, e.prefix+k).Result()); n != 0 {
			t.Errorf("%s still exists after Unload", k)
		}
	}
	if got := must[[]int64](t)(e.gate.SKUs(ctx)); !slices.Equal(got, []int64{2}) {
		t.Fatalf("SKUs after Unload = %v, want [2]", got)
	}
	// 另一个 SKU 不受影响。
	e.assertStock(2, 10, 0)

	// 再来一次、对从没装载过的 SKU：都是 UnloadNotLoaded，不报错。
	for _, sku := range []int64{1, 9} {
		if got := must[stockgate.UnloadResult](t)(e.gate.Unload(ctx, sku)); got != stockgate.UnloadNotLoaded {
			t.Fatalf("Unload(%d) again = %v, want UnloadNotLoaded", sku, got)
		}
	}
	if res := e.hold(102, item(1, 1)); res.Outcome != stockgate.NotLoaded {
		t.Fatalf("Hold after Unload = %v, want NotLoaded", res.Outcome)
	}

	// 数量的 key 丢了、只剩每人已购数量和登记（Redis 丢过数据）：也清掉。
	e.load(3, 5, 1)
	settled := e.hold(103, item(3, 1))
	must[bool](t)(e.gate.Settle(ctx, settled.OrderID))
	if err := e.rdb.Del(ctx, e.prefix+"gate:sku:3").Err(); err != nil {
		t.Fatal(err)
	}
	if got := must[stockgate.UnloadResult](t)(e.gate.Unload(ctx, 3)); got != stockgate.UnloadNotLoaded {
		t.Fatalf("Unload of a half-lost sku = %v, want UnloadNotLoaded", got)
	}
	if n := must[int64](t)(e.rdb.Exists(ctx, e.prefix+"gate:bought:3").Result()); n != 0 {
		t.Error("gate:bought:3 still exists")
	}
	if got := must[[]int64](t)(e.gate.SKUs(ctx)); !slices.Equal(got, []int64{2}) {
		t.Fatalf("SKUs at the end = %v, want [2]", got)
	}
}
