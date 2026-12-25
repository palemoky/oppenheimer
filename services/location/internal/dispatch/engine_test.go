package dispatch_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/palemoky/oppenheimer/api/eventx"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/testredis"
	"github.com/palemoky/oppenheimer/services/location/internal/dispatch"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
)

var quiet = slog.New(slog.DiscardHandler)

// clock 是可以拨的时钟，位置索引和派单共用。
type clock struct{ ms atomic.Int64 }

func (c *clock) Now() time.Time          { return time.UnixMilli(c.ms.Load()).UTC() }
func (c *clock) Advance(d time.Duration) { c.ms.Add(d.Milliseconds()) }

// riders 把真的位置索引接成 dispatch.Riders，并且可以让它出故障。
type riders struct {
	*rider.Index
	// down 为 true 时所有的操作都失败（Redis 不可用）。
	down atomic.Bool
	// dropBusy 为 true 时 SetBusy、ClearBusy 假装成功但什么都不做（进程在 MySQL 提交之后、改 Redis 之前崩溃）。
	dropBusy atomic.Bool
	// locates 数 Locate 被调了几次（用户查进展时读骑手的位置）。
	locates atomic.Int64
	// batches 数 LocateMany 被调了几次，asked 记下它被问过的骑手。
	batches atomic.Int64
	mu      sync.Mutex
	asked   []int64
	// onBatch 不为 nil 时在 LocateMany 读之前调用。
	onBatch func()
}

var errRedisDown = errors.New("redis is down")

func (r *riders) Cities() []int32 { return []int32{testCity} }
func (r *riders) Nearby(ctx context.Context, city int32, c geo.Point, radius float64, limit int) ([]rider.Hit, error) {
	if r.down.Load() {
		return nil, errRedisDown
	}
	return r.Index.Nearby(ctx, city, c, radius, limit)
}

func (r *riders) SetBusy(ctx context.Context, city int32, id int64, at int64) error {
	if r.down.Load() {
		return errRedisDown
	}
	if r.dropBusy.Load() {
		return nil
	}
	return r.Index.SetBusy(ctx, city, id, at)
}

func (r *riders) ClearBusy(ctx context.Context, city int32, id int64) error {
	if r.down.Load() {
		return errRedisDown
	}
	if r.dropBusy.Load() {
		return nil
	}
	return r.Index.ClearBusy(ctx, city, id)
}

func (r *riders) Locate(ctx context.Context, city int32, id int64) (geo.Point, time.Time, bool, error) {
	r.locates.Add(1)
	if r.down.Load() {
		return geo.Point{}, time.Time{}, false, errRedisDown
	}
	return r.Index.Locate(ctx, city, id)
}

func (r *riders) LocateMany(ctx context.Context, city int32, ids []int64) (map[int64]rider.Located, error) {
	r.batches.Add(1)
	r.mu.Lock()
	r.asked = append(r.asked, ids...)
	r.mu.Unlock()
	if r.onBatch != nil {
		r.onBatch()
	}
	if r.down.Load() {
		return nil, errRedisDown
	}
	return r.Index.LocateMany(ctx, city, ids)
}

func (r *riders) ReconcileBusy(ctx context.Context, city int32, busy []int64, now, grace int64) (int, int, error) {
	if r.down.Load() {
		return 0, 0, errRedisDown
	}
	return r.Index.ReconcileBusy(ctx, city, busy, now, grace)
}

type world struct {
	*fixture
	clock  *clock
	riders *riders
	engine *dispatch.Engine
	server *dispatch.Server
}

// newWorld 建一个完整的派单环境：MySQL、Redis、nRiders 名骑手（还没上报位置）。
func newWorld(t *testing.T, nRiders int) *world {
	t.Helper()
	f := newFixture(t, nRiders)
	rdb, prefix := testredis.New(t)
	c := &clock{}
	c.ms.Store(t0.UnixMilli())
	rs := &riders{Index: rider.New(rdb, rider.Config{Prefix: prefix, Now: c.Now})}
	e := dispatch.NewEngine(dispatch.Config{Store: f.st, Riders: rs, Logger: quiet, Now: c.Now})
	return &world{fixture: f, clock: c, riders: rs, engine: e, server: dispatch.NewServer(e)}
}

// online 让骑手在门店正东 eastM 米的地方上报一次，返回应答里的 has_dispatch。
func (w *world) online(t *testing.T, riderID int64, eastM float64) (busy bool) {
	t.Helper()
	res, err := w.riders.Report(t.Context(), testCity, riderID, geo.Offset(center, eastM, 0), w.clock.Now())
	if err != nil {
		t.Fatalf("report rider %d: %v", riderID, err)
	}
	return res.Busy
}

func paidEvent(orderID int64, at time.Time) *eventv1.OrderEvent {
	return &eventv1.OrderEvent{
		OrderId: orderID, UserId: 100 + orderID, OccurTime: timestamppb.New(at),
		Body: &eventv1.OrderEvent_Paid{Paid: &eventv1.OrderPaid{
			PaymentId: 9, Delivery: &eventv1.PaidDelivery{StoreId: testStore, Lat: 31.24, Lng: 121.48},
		}},
	}
}

// paid 投递一条带配送的 paid 事件。
func (w *world) paid(t *testing.T, orderID int64) {
	t.Helper()
	if err := w.engine.HandleOrderEvent(t.Context(), paidEvent(orderID, w.clock.Now())); err != nil {
		t.Fatalf("handle paid event of order %d: %v", orderID, err)
	}
}

func (w *world) matchOnce(t *testing.T) {
	t.Helper()
	if _, err := w.engine.MatchOnce(t.Context()); err != nil {
		t.Fatalf("match: %v", err)
	}
}

func (w *world) expireOnce(t *testing.T) int {
	t.Helper()
	n, err := w.engine.ExpireOnce(t.Context())
	if err != nil {
		t.Fatalf("expire: %v", err)
	}
	return n
}

// nearbyIDs 返回位置索引认为在线、空闲的骑手，由近到远。
func (w *world) nearbyIDs(t *testing.T) []int64 {
	t.Helper()
	hits, err := w.riders.Index.Nearby(t.Context(), testCity, center, 5000, 100)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]int64, len(hits))
	for i, h := range hits {
		ids[i] = h.RiderID
	}
	return ids
}

func ids(want ...int64) []int64 { return want }

func sameIDs(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// 整条路：付款的事件 → 派给最近的骑手 → 他从上报的应答里得知 → 取单、接单、送达 → 他又可以接单了。
func TestPaidOrderIsDispatchedToTheNearestRider(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 3)
	w.online(t, 1, 400)
	w.online(t, 2, 100) // 最近
	w.online(t, 3, 250)

	w.paid(t, 1)
	wantStatus(t, w.get(t, 1), dispatch.StatusOffered, 1, 2)
	// 忙的骑手不再被查出来。
	if got := w.nearbyIDs(t); !sameIDs(got, ids(3, 1)) {
		t.Errorf("nearby idle riders = %v, want [3 1]", got)
	}
	// 骑手 2 下一次上报时得知有单，别人没有。
	w.clock.Advance(time.Second)
	if !w.online(t, 2, 100) {
		t.Error("rider 2 was not told about his dispatch in the report reply")
	}
	if w.online(t, 3, 250) {
		t.Error("rider 3 was told he has a dispatch")
	}

	got, err := w.server.GetRiderDispatch(t.Context(), &locationv1.GetRiderDispatchRequest{RiderId: 2})
	if err != nil {
		t.Fatal(err)
	}
	d := got.GetDispatch()
	if d.GetOrderId() != 1 || d.GetStatus() != locationv1.DispatchStatus_DISPATCH_STATUS_OFFERED || d.GetAttempt() != 1 {
		t.Fatalf("rider dispatch = %v", d)
	}
	if want := t0.Add(dispatch.DefaultOfferTimeout).UnixMilli(); d.GetOfferExpireAtMs() != want {
		t.Errorf("offer expires at %d, want %d", d.GetOfferExpireAtMs(), want)
	}
	// 骑手拿得到取货和送货的位置。
	if d.GetStorePosition().GetLat() != center.Lat || d.GetDestination().GetLat() != 31.24 {
		t.Errorf("positions for the rider: store %v, destination %v", d.GetStorePosition(), d.GetDestination())
	}
	// 空闲的骑手：空的答复，不是错误。
	if got, err := w.server.GetRiderDispatch(t.Context(), &locationv1.GetRiderDispatchRequest{RiderId: 3}); err != nil || got.GetDispatch() != nil {
		t.Errorf("idle rider: %v, %v", got, err)
	}

	if _, err := w.server.AcceptDispatch(t.Context(), &locationv1.AcceptDispatchRequest{OrderId: 1, RiderId: 2, Attempt: d.GetAttempt()}); err != nil {
		t.Fatal(err)
	}
	// 用户看得到进展，带着门店和收货地址的位置（在图上画，ADR-0086）；别的用户看不到。
	user, err := w.server.GetDispatch(t.Context(), &locationv1.GetDispatchRequest{OrderId: 1, UserId: 101})
	if err != nil {
		t.Fatal(err)
	}
	if ud := user.GetDispatch(); ud.GetStatus() != locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED || ud.GetRiderId() != 2 ||
		ud.GetDestination().GetLat() != 31.24 || ud.GetStorePosition().GetLat() != center.Lat {
		t.Errorf("dispatch for the user = %v", ud)
	}
	if _, err := w.server.GetDispatch(t.Context(), &locationv1.GetDispatchRequest{OrderId: 1, UserId: 999}); !errx.Is(err, errx.ReasonDispatchNotFound) {
		t.Errorf("another user's view: err = %v, want DISPATCH_NOT_FOUND", err)
	}

	if _, err := w.server.CompleteDispatch(t.Context(), &locationv1.CompleteDispatchRequest{OrderId: 1, RiderId: 2}); err != nil {
		t.Fatal(err)
	}
	wantStatus(t, w.get(t, 1), dispatch.StatusDelivered, 1, 2)
	if got := w.nearbyIDs(t); !sameIDs(got, ids(2, 3, 1)) {
		t.Errorf("after delivery nearby idle riders = %v, want [2 3 1]", got)
	}
	w.clock.Advance(time.Second)
	if w.online(t, 2, 100) {
		t.Error("rider 2 is still told he has a dispatch after delivering it")
	}
	if got := w.events(t, 1); !equal(got, []string{"accepted", "delivered"}) {
		t.Errorf("events = %v", got)
	}
}

// 重复投递、不带配送的 paid、别的事件、坏消息。
func TestOrderEventHandling(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.online(t, 1, 100)
	for range 3 {
		w.paid(t, 1)
	}
	var rows, attempts int
	if err := w.db.QueryRowContext(t.Context(), "SELECT (SELECT COUNT(*) FROM dispatches), (SELECT COUNT(*) FROM dispatch_attempts)").Scan(&rows, &attempts); err != nil {
		t.Fatal(err)
	}
	if rows != 1 || attempts != 1 {
		t.Errorf("after three deliveries of one paid event: %d dispatches, %d attempts; want 1 and 1", rows, attempts)
	}

	// 不带配送的 paid 和别的事件：什么也不做。
	noDelivery := &eventv1.OrderEvent{OrderId: 2, UserId: 102, Body: &eventv1.OrderEvent_Paid{Paid: &eventv1.OrderPaid{PaymentId: 1}}}
	cancelled := &eventv1.OrderEvent{OrderId: 3, UserId: 103, Body: &eventv1.OrderEvent_Cancelled{Cancelled: &eventv1.OrderCancelled{}}}
	for _, ev := range []*eventv1.OrderEvent{noDelivery, cancelled} {
		if err := w.engine.HandleOrderEvent(t.Context(), ev); err != nil {
			t.Errorf("event %v: %v", ev, err)
		}
	}
	if err := w.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM dispatches").Scan(&rows); err != nil || rows != 1 {
		t.Errorf("dispatches = %d (err %v), want still 1", rows, err)
	}

	// 门店不存在、没有订单号：重试也不会好，必须标成 Permanent，否则挡住分区。
	unknownStore := paidEvent(4, t0)
	unknownStore.GetPaid().GetDelivery().StoreId = 404
	noOrder := paidEvent(0, t0)
	for name, ev := range map[string]*eventv1.OrderEvent{"unknown store": unknownStore, "no order id": noOrder} {
		if err := w.engine.HandleOrderEvent(t.Context(), ev); !kafkax.IsPermanent(err) {
			t.Errorf("%s: err = %v, want a permanent error", name, err)
		}
	}
	// 解不开的消息体。
	h := w.engine.OrderEventHandler(0)
	if err := h(t.Context(), kafkax.Message{Value: []byte{0xff, 0xff}}); !kafkax.IsPermanent(err) {
		t.Errorf("garbage payload: err = %v, want a permanent error", err)
	}
	// 正常的消息体经过 handler。
	_, value, err := eventx.MarshalOrderEvent(paidEvent(5, t0))
	if err != nil {
		t.Fatal(err)
	}
	if err := h(t.Context(), kafkax.Message{Value: value}); err != nil {
		t.Fatal(err)
	}
	wantStatus(t, w.get(t, 5), dispatch.StatusPending, 1, 0) // 唯一的骑手已经被订单 1 占着
}

// 骑手拒绝：马上改派给下一个，不再找他；都拒了就没人可派。
func TestRejectReassignsToAnotherRider(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	w.online(t, 1, 100)
	w.online(t, 2, 300)
	w.paid(t, 1)
	wantStatus(t, w.get(t, 1), dispatch.StatusOffered, 1, 1)

	reject := func(rider int64, attempt int32) error {
		_, err := w.server.RejectDispatch(t.Context(), &locationv1.RejectDispatchRequest{OrderId: 1, RiderId: rider, Attempt: attempt})
		return err
	}
	if err := reject(1, 1); err != nil {
		t.Fatal(err)
	}
	// 重复的拒绝成功；之后再接这一轮不行。
	if err := reject(1, 1); err != nil {
		t.Errorf("repeated reject: %v", err)
	}
	_, err := w.server.AcceptDispatch(t.Context(), &locationv1.AcceptDispatchRequest{OrderId: 1, RiderId: 1, Attempt: 1})
	if errx.Code(err) != codes.FailedPrecondition || !errx.Is(err, errx.ReasonDispatchNotOffered) {
		t.Errorf("accept after rejecting: err = %v, want FAILED_PRECONDITION DISPATCH_NOT_OFFERED", err)
	}
	// 骑手 1 空闲了（别的单可以找他），但这一单不再找他：派给骑手 2。
	w.matchOnce(t)
	wantStatus(t, w.get(t, 1), dispatch.StatusOffered, 2, 2)
	if got := w.nearbyIDs(t); !sameIDs(got, ids(1)) {
		t.Errorf("nearby idle riders = %v, want [1]", got)
	}
	if err := reject(2, 2); err != nil {
		t.Fatal(err)
	}
	w.matchOnce(t)
	d := w.get(t, 1)
	wantStatus(t, d, dispatch.StatusPending, 3, 0)
	if !d.NextMatchAt.After(w.clock.Now()) || d.MatchTries != 1 {
		t.Errorf("with nobody left the dispatch was not deferred: next match at %s, tries %d", d.NextMatchAt, d.MatchTries)
	}
}

// 超时改派：15 秒没答复，放回去、释放骑手、派给别人；他迟到的接单被拒绝。
func TestOfferTimeoutReassigns(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	w.online(t, 1, 100)
	w.online(t, 2, 300)
	w.paid(t, 1)
	wantStatus(t, w.get(t, 1), dispatch.StatusOffered, 1, 1)

	w.clock.Advance(dispatch.DefaultOfferTimeout - time.Second)
	if n := w.expireOnce(t); n != 0 {
		t.Fatalf("expired %d offers one second before the deadline", n)
	}
	w.clock.Advance(time.Second)
	w.online(t, 1, 100)
	w.online(t, 2, 300)
	if n := w.expireOnce(t); n != 1 {
		t.Fatalf("expired %d offers at the deadline, want 1", n)
	}
	wantStatus(t, w.get(t, 1), dispatch.StatusPending, 2, 0)
	if got := w.nearbyIDs(t); !sameIDs(got, ids(1, 2)) {
		t.Errorf("after the timeout nearby idle riders = %v, want [1 2]", got)
	}
	w.matchOnce(t)
	wantStatus(t, w.get(t, 1), dispatch.StatusOffered, 2, 2)

	_, err := w.server.AcceptDispatch(t.Context(), &locationv1.AcceptDispatchRequest{OrderId: 1, RiderId: 1, Attempt: 1})
	if !errx.Is(err, errx.ReasonDispatchNotOffered) {
		t.Errorf("late accept by the first rider: err = %v, want DISPATCH_NOT_OFFERED", err)
	}
	if _, err := w.server.AcceptDispatch(t.Context(), &locationv1.AcceptDispatchRequest{OrderId: 1, RiderId: 2, Attempt: 2}); err != nil {
		t.Errorf("accept by the second rider: %v", err)
	}
}

// 圈里没人时半径翻倍：3 公里外的骑手也派得到；4 公里以外的不找。
func TestMatchWidensTheRadius(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	w.online(t, 1, 4500)
	w.paid(t, 1)
	wantStatus(t, w.get(t, 1), dispatch.StatusPending, 1, 0)
	w.online(t, 2, 3000)
	w.clock.Advance(dispatch.DefaultMinBackoff)
	w.matchOnce(t)
	wantStatus(t, w.get(t, 1), dispatch.StatusOffered, 1, 2)
}

// 没人接：退避着重试，到总时限置为失败并发出 failed 事件。
func TestDispatchFailsAtTheDeadline(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.paid(t, 1)
	last := w.get(t, 1)
	wantStatus(t, last, dispatch.StatusPending, 1, 0)
	// 一秒一秒地走完 10 分钟：间隔越来越长，但不超过上限。
	rounds := 0
	for range int(dispatch.DefaultDeadline / time.Second) {
		w.clock.Advance(time.Second)
		w.matchOnce(t)
		d := w.get(t, 1)
		if d.Status != dispatch.StatusPending {
			break
		}
		if d.MatchTries != last.MatchTries {
			rounds++
			if gap := d.NextMatchAt.Sub(w.clock.Now()); gap > dispatch.DefaultMaxBackoff || gap < 0 {
				t.Fatalf("after %d tries the next match is %s away, want within (0, %s]", d.MatchTries, gap, dispatch.DefaultMaxBackoff)
			}
		}
		last = d
	}
	d := w.get(t, 1)
	wantStatus(t, d, dispatch.StatusFailed, 1, 0)
	if d.FailReason != dispatch.ReasonNoRider {
		t.Errorf("fail reason = %q", d.FailReason)
	}
	if !w.clock.Now().Equal(d.DeadlineAt) {
		t.Errorf("failed at %s, the deadline was %s: it should fail in the round right at the deadline", w.clock.Now(), d.DeadlineAt)
	}
	// 10 分钟、上限 15 秒：至少 40 轮；没有退避的话是 600 轮。
	if rounds < 40 || rounds > 120 {
		t.Errorf("matched %d times in 10 minutes, want between 40 and 120 (backoff up to 15s with jitter)", rounds)
	}
	if got := w.events(t, 1); !equal(got, []string{"failed"}) {
		t.Errorf("events = %v, want one failed", got)
	}
	// 失败之后骑手出现了也不再派。
	w.online(t, 1, 100)
	w.matchOnce(t)
	wantStatus(t, w.get(t, 1), dispatch.StatusFailed, 1, 0)
}

// 总时限从付款算起：事件晚到了 9 分 50 秒，只剩 10 秒。
func TestDeadlineCountsFromPayment(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	paidAt := w.clock.Now()
	w.clock.Advance(dispatch.DefaultDeadline - 10*time.Second)
	if err := w.engine.HandleOrderEvent(t.Context(), paidEvent(1, paidAt)); err != nil {
		t.Fatal(err)
	}
	if d := w.get(t, 1); !d.DeadlineAt.Equal(paidAt.Add(dispatch.DefaultDeadline)) || !d.PaidAt.Equal(paidAt) {
		t.Errorf("deadline %s, paid at %s; want %s and %s", d.DeadlineAt, d.PaidAt, paidAt.Add(dispatch.DefaultDeadline), paidAt)
	}
}

// Redis 不可用：建单照常，匹配做不了，单子留在 PENDING 往后推；恢复之后派出去。
// 已经派出去的单接单、送达不受影响。
func TestRedisOutageKeepsDispatchesPending(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	w.online(t, 1, 100)
	w.online(t, 2, 200)
	w.paid(t, 1)
	wantStatus(t, w.get(t, 1), dispatch.StatusOffered, 1, 1)

	w.riders.down.Store(true)
	w.paid(t, 2)
	d := w.get(t, 2)
	wantStatus(t, d, dispatch.StatusPending, 1, 0)
	if !d.NextMatchAt.After(w.clock.Now()) {
		t.Error("the dispatch was not deferred while the index is down: the match loop would spin on it")
	}
	// 接单、送达只碰 MySQL。
	if _, err := w.server.AcceptDispatch(t.Context(), &locationv1.AcceptDispatchRequest{OrderId: 1, RiderId: 1, Attempt: 1}); err != nil {
		t.Errorf("accept during the outage: %v", err)
	}
	if _, err := w.server.CompleteDispatch(t.Context(), &locationv1.CompleteDispatchRequest{OrderId: 1, RiderId: 1}); err != nil {
		t.Errorf("complete during the outage: %v", err)
	}
	if err := w.engine.ReconcileOnce(t.Context()); !errors.Is(err, errRedisDown) {
		t.Errorf("reconcile during the outage: err = %v", err)
	}

	w.riders.down.Store(false)
	// 骑手 1 在 MySQL 里已经空闲了，Redis 里还标着忙（ClearBusy 没做成）：他暂时接不到单，订单 2 派给了骑手 2。
	w.clock.Advance(dispatch.DefaultMinBackoff)
	w.matchOnce(t)
	wantStatus(t, w.get(t, 2), dispatch.StatusOffered, 1, 2)
	// 对账把骑手 1 改回空闲（过了宽限期之后）。
	if got := w.nearbyIDs(t); len(got) != 0 {
		t.Fatalf("nearby idle riders = %v, want none before reconciliation", got)
	}
	w.clock.Advance(dispatch.DefaultBusyGrace + time.Second)
	w.online(t, 1, 100)
	if err := w.engine.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := w.nearbyIDs(t); !sameIDs(got, ids(1)) {
		t.Errorf("after reconciliation nearby idle riders = %v, want [1]", got)
	}
}

// 进程在 MySQL 提交之后、改 Redis 之前崩溃：Redis 说闲、MySQL 说忙。别的单会把他查出来，占不上，换下一个。
// 对账把提示补上。
func TestLostBusyHintOnlyCostsAConflict(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	w.online(t, 1, 100)
	w.online(t, 2, 200)
	w.riders.dropBusy.Store(true)
	w.paid(t, 1)
	wantStatus(t, w.get(t, 1), dispatch.StatusOffered, 1, 1)
	if got := w.nearbyIDs(t); !sameIDs(got, ids(1, 2)) {
		t.Fatalf("nearby = %v: the hint was supposed to be lost", got)
	}
	w.riders.dropBusy.Store(false)

	// 订单 2 先看中骑手 1，占不上，同一次匹配里换成骑手 2。
	w.paid(t, 2)
	wantStatus(t, w.get(t, 2), dispatch.StatusOffered, 1, 2)
	if got := w.occupant(t, 1); got != 1 {
		t.Errorf("rider 1 is occupied by order %d, want order 1", got)
	}

	// 宽限期以内对账不动刚占上的；骑手 1 的提示是丢了的，补上。
	if err := w.engine.ReconcileOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := w.nearbyIDs(t); len(got) != 0 {
		t.Errorf("after reconciliation nearby idle riders = %v, want none", got)
	}
	w.clock.Advance(time.Second)
	if !w.online(t, 1, 100) {
		t.Error("rider 1 is still not told about his dispatch after reconciliation")
	}
}

// 对账不碰刚刚才占上的：MySQL 的名单是旧的（读的时候他还没被占上），不能把他从 Redis 里去掉。
func TestReconcileSparesRecentOccupancy(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.online(t, 1, 100)
	now := w.clock.Now().UnixMilli()
	if err := w.riders.Index.SetBusy(t.Context(), testCity, 1, now); err != nil {
		t.Fatal(err)
	}
	grace := dispatch.DefaultBusyGrace.Milliseconds()
	// MySQL 的名单里没有他，但他是刚占上的：不动。
	added, removed, err := w.riders.Index.ReconcileBusy(t.Context(), testCity, nil, now, now-grace)
	if err != nil || added != 0 || removed != 0 {
		t.Errorf("within the grace period: added=%d removed=%d err=%v, want no change", added, removed, err)
	}
	// 过了宽限期还不在名单里：去掉。
	later := now + grace + 1
	added, removed, err = w.riders.Index.ReconcileBusy(t.Context(), testCity, nil, later, later-grace)
	if err != nil || added != 0 || removed != 1 {
		t.Errorf("after the grace period: added=%d removed=%d err=%v, want one removed", added, removed, err)
	}
	// 再跑一遍什么也不发生；名单里有而 Redis 里没有的补上，补两遍只算一次。
	for i, wantAdded := range []int{2, 0} {
		added, removed, err = w.riders.Index.ReconcileBusy(t.Context(), testCity, []int64{1, 7}, later, later-grace)
		if err != nil || added != wantAdded || removed != 0 {
			t.Errorf("round %d: added=%d removed=%d err=%v, want %d added", i, added, removed, err, wantAdded)
		}
	}
}

// 高峰：很多单同时到，骑手不够。几个实例同时匹配，每个骑手最多一单，占上的单数正好是骑手数。
func TestConcurrentMatchingNeverDoubleBooksARider(t *testing.T) {
	t.Parallel()
	const (
		nRiders   = 12
		nOrders   = 40
		instances = 6
	)
	w := newWorld(t, nRiders)
	for r := int64(1); r <= nRiders; r++ {
		w.online(t, r, float64(50*r))
	}
	// 先把单都建成 PENDING（位置索引暂时不可用，建单时那一次匹配做不了）。
	w.riders.down.Store(true)
	for o := int64(1); o <= nOrders; o++ {
		w.paid(t, o)
	}
	w.riders.down.Store(false)
	w.clock.Advance(dispatch.DefaultMinBackoff)

	var wg sync.WaitGroup
	start := make(chan struct{})
	for range instances {
		wg.Go(func() {
			<-start
			for range 3 {
				if _, err := w.engine.MatchOnce(t.Context()); err != nil {
					t.Errorf("match: %v", err)
				}
			}
		})
	}
	close(start)
	wg.Wait()

	var offered, pending int
	err := w.db.QueryRowContext(t.Context(), `SELECT
		(SELECT COUNT(*) FROM dispatches WHERE status = ?), (SELECT COUNT(*) FROM dispatches WHERE status = ?)`,
		dispatch.StatusOffered, dispatch.StatusPending).Scan(&offered, &pending)
	if err != nil {
		t.Fatal(err)
	}
	if offered != nRiders || pending != nOrders-nRiders {
		t.Errorf("offered=%d pending=%d, want %d and %d", offered, pending, nRiders, nOrders-nRiders)
	}
	var distinct int
	if err := w.db.QueryRowContext(t.Context(), "SELECT COUNT(DISTINCT rider_id) FROM dispatches WHERE status = ?", dispatch.StatusOffered).Scan(&distinct); err != nil {
		t.Fatal(err)
	}
	if distinct != offered {
		t.Errorf("%d offered dispatches share %d riders: a rider was double-booked", offered, distinct)
	}
	if got := w.nearbyIDs(t); len(got) != 0 {
		t.Errorf("idle riders left = %v while orders are still pending", got)
	}
	// 不变量在 Cleanup 里再核对一遍（wantConsistent）。
}

// 用户查配送进展时，骑手的位置只在“他接了这一单、还没送达”的时候给，而且只给下单的人（ADR-0086）。
func TestUserSeesTheRiderOnlyWhileHeDelivers(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	// 付款时还没有骑手在线，这一单先停在 PENDING。
	w.paid(t, 1)
	owner := &locationv1.GetDispatchRequest{OrderId: 1, UserId: 101}

	// track 以下单的人的身份查一次，返回状态和骑手的位置（没有时为 nil）。
	track := func(want locationv1.DispatchStatus) *locationv1.RiderLocation {
		t.Helper()
		got, err := w.server.GetDispatch(t.Context(), owner)
		if err != nil {
			t.Fatalf("GetDispatch: %v", err)
		}
		if got.GetDispatch().GetStatus() != want {
			t.Fatalf("status = %v, want %v", got.GetDispatch().GetStatus(), want)
		}
		return got.GetRiderLocation()
	}

	// 还在找骑手、派给了骑手但他没接：不给位置，也不去读位置索引。
	if loc := track(locationv1.DispatchStatus_DISPATCH_STATUS_PENDING); loc != nil {
		t.Errorf("pending: rider location = %v, want none", loc)
	}
	w.clock.Advance(dispatch.DefaultMaxBackoff)
	w.online(t, 1, 300)
	w.matchOnce(t)
	if loc := track(locationv1.DispatchStatus_DISPATCH_STATUS_OFFERED); loc != nil {
		t.Errorf("offered: rider location = %v, want none (he may still reject)", loc)
	}
	if n := w.riders.locates.Load(); n != 0 {
		t.Errorf("the location index was read %d times before anyone accepted, want 0", n)
	}

	if _, err := w.server.AcceptDispatch(t.Context(), &locationv1.AcceptDispatchRequest{OrderId: 1, RiderId: 1, Attempt: 1}); err != nil {
		t.Fatal(err)
	}
	// 接单之后给：位置是他最新一次上报的，时间是那次上报的时间。
	w.clock.Advance(5 * time.Second)
	w.online(t, 1, 200)
	reportedAt := w.clock.Now()
	loc := track(locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED)
	want := geo.Offset(center, 200, 0)
	if loc == nil || geo.Haversine(want, geo.Point{Lat: loc.GetPosition().GetLat(), Lng: loc.GetPosition().GetLng()}) > 1 ||
		loc.GetReportedAtMs() != reportedAt.UnixMilli() {
		t.Fatalf("accepted: rider location = %v, want about %v reported at %d", loc, want, reportedAt.UnixMilli())
	}

	// 别人拿这个订单号来问：和没有这一单一样，而且不在位置索引上产生读。
	before := w.riders.locates.Load()
	got, err := w.server.GetDispatch(t.Context(), &locationv1.GetDispatchRequest{OrderId: 1, UserId: 999})
	if !errx.Is(err, errx.ReasonDispatchNotFound) || got != nil {
		t.Errorf("another user: %v, %v, want DISPATCH_NOT_FOUND", got, err)
	}
	if n := w.riders.locates.Load(); n != before {
		t.Errorf("another user's query read the location index %d times, want 0", n-before)
	}

	// 位置索引坏了：进展照常答，只是没有位置。
	w.riders.down.Store(true)
	if loc := track(locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED); loc != nil {
		t.Errorf("index down: rider location = %v, want none", loc)
	}
	w.riders.down.Store(false)

	// 骑手断线超过在线的时限：状态还是 accepted，位置不给了（还没有被后台清理掉，靠查询时过滤）。
	w.clock.Advance(rider.DefaultTTL + time.Second)
	if loc := track(locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED); loc != nil {
		t.Errorf("stale rider: rider location = %v, want none", loc)
	}
	// 他重新上报之后又有了。
	w.online(t, 1, 100)
	if loc := track(locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED); loc == nil {
		t.Error("rider reported again but his location is still missing")
	}

	// 送达之后不再给，哪怕他还在线、还在上报。
	if _, err := w.server.CompleteDispatch(t.Context(), &locationv1.CompleteDispatchRequest{OrderId: 1, RiderId: 1}); err != nil {
		t.Fatal(err)
	}
	w.clock.Advance(5 * time.Second)
	w.online(t, 1, 50)
	before = w.riders.locates.Load()
	if loc := track(locationv1.DispatchStatus_DISPATCH_STATUS_DELIVERED); loc != nil {
		t.Errorf("delivered: rider location = %v, want none", loc)
	}
	if n := w.riders.locates.Load(); n != before {
		t.Errorf("a delivered order still read the location index %d times", n-before)
	}
}

// 调用方自己放弃了（ctx 取消）：读位置的那一步返回它的错误，不把“没读到”当成“骑手不在线”答回去。
func TestTrackingStopsWhenTheCallerGivesUp(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.online(t, 1, 100)
	w.paid(t, 1)
	w.matchOnce(t)
	if _, err := w.server.AcceptDispatch(t.Context(), &locationv1.AcceptDispatchRequest{OrderId: 1, RiderId: 1, Attempt: 1}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := w.server.GetDispatch(ctx, &locationv1.GetDispatchRequest{OrderId: 1, UserId: 101}); !errors.Is(err, context.Canceled) {
		t.Errorf("GetDispatch with a cancelled context: %v, %v, want context.Canceled", got, err)
	}
}
