package dispatch_test

import (
	"context"
	"database/sql"
	"errors"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/api/eventx"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	location "github.com/palemoky/oppenheimer/services/location"
	"github.com/palemoky/oppenheimer/services/location/internal/dispatch"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

const (
	testTopic = "test.dispatch.events"
	testCity  = 1
	testStore = 7
)

var (
	center = geo.Point{Lat: 31.23, Lng: 121.47}
	t0     = time.Date(2026, 12, 3, 8, 0, 0, 0, time.UTC)
)

type fixture struct {
	db *sql.DB
	st *dispatch.Store
}

// newFixture 建一个库：一家门店，riders 名骑手（号从 1 起）。
func newFixture(t *testing.T, riders int) *fixture {
	t.Helper()
	db := testdb.New(t, location.Migrations, location.MigrationsDir)
	base := store.New(db)
	if err := base.UpsertStores(t.Context(), []store.Store{{ID: testStore, MerchantID: 1, CityID: testCity, Pos: center}}); err != nil {
		t.Fatal(err)
	}
	rs := make([]store.Rider, riders)
	for i := range rs {
		rs[i] = store.Rider{ID: int64(i + 1), CityID: testCity}
	}
	if err := base.UpsertRiders(t.Context(), rs); err != nil {
		t.Fatal(err)
	}
	f := &fixture{db: db, st: dispatch.NewStore(db, testTopic)}
	// 每个用例结束时两边都要对得上：占用和派单的状态是一起改的。
	t.Cleanup(func() { f.wantConsistent(t) })
	return f
}

func (f *fixture) wantConsistent(t *testing.T) {
	t.Helper()
	// Cleanup 里 t.Context() 已经取消了。
	bad, err := f.st.Violations(context.WithoutCancel(t.Context()))
	if err != nil {
		t.Errorf("check invariants: %v", err)
	}
	for _, b := range bad {
		t.Errorf("invariant violated: %s", b)
	}
}

// create 建一条派单，总时限是 t0 之后 10 分钟。
func (f *fixture) create(t *testing.T, orderID int64) {
	t.Helper()
	created, err := f.st.Create(t.Context(), dispatch.New{
		OrderID: orderID, UserID: 100 + orderID, StoreID: testStore, DestLat: 31.24, DestLng: 121.48,
		PaidAt: t0, Deadline: t0.Add(10 * time.Minute),
	}, t0)
	if err != nil || !created {
		t.Fatalf("create dispatch %d: created=%v err=%v", orderID, created, err)
	}
}

func (f *fixture) get(t *testing.T, orderID int64) *dispatch.Dispatch {
	t.Helper()
	d, err := f.st.Get(t.Context(), orderID)
	if err != nil {
		t.Fatalf("get dispatch %d: %v", orderID, err)
	}
	return d
}

func (f *fixture) offer(t *testing.T, orderID int64, attempt int32, riderID int64) {
	t.Helper()
	res, err := f.st.Offer(t.Context(), orderID, attempt, riderID, t0.Add(15*time.Second), t0)
	if err != nil || res != dispatch.Offered {
		t.Fatalf("offer order %d to rider %d: result=%v err=%v", orderID, riderID, res, err)
	}
}

// occupant 返回占着骑手的订单号，0 表示空闲。
func (f *fixture) occupant(t *testing.T, riderID int64) int64 {
	t.Helper()
	var cur sql.Null[int64]
	if err := f.db.QueryRowContext(t.Context(), "SELECT current_order_id FROM riders WHERE id = ?", riderID).Scan(&cur); err != nil {
		t.Fatal(err)
	}
	return cur.V
}

// events 返回 outbox 里某笔订单的事件的种类，按写入顺序。
func (f *fixture) events(t *testing.T, orderID int64) []string {
	t.Helper()
	rows, err := f.db.QueryContext(t.Context(), "SELECT topic, payload FROM outbox ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var (
			topic   string
			payload []byte
		)
		if err := rows.Scan(&topic, &payload); err != nil {
			t.Fatal(err)
		}
		if topic != testTopic {
			t.Errorf("outbox topic = %q, want %q", topic, testTopic)
		}
		ev, err := eventx.UnmarshalDispatchEvent(payload)
		if err != nil {
			t.Fatal(err)
		}
		if ev.GetOrderId() != orderID {
			continue
		}
		switch ev.GetBody().(type) {
		case *eventv1.DispatchEvent_Accepted:
			out = append(out, "accepted")
		case *eventv1.DispatchEvent_Delivered:
			out = append(out, "delivered")
		case *eventv1.DispatchEvent_Failed:
			out = append(out, "failed")
		default:
			out = append(out, "unknown")
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func wantStatus(t *testing.T, d *dispatch.Dispatch, status dispatch.Status, attempt int32, riderID int64) {
	t.Helper()
	if d.Status != status || d.Attempt != attempt || d.RiderID != riderID {
		t.Errorf("dispatch %d: status=%s attempt=%d rider=%d, want %s, %d, %d",
			d.OrderID, d.Status, d.Attempt, d.RiderID, status, attempt, riderID)
	}
}

func equal(a, b []string) bool {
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

// 一条派单从头走到送达：每一步的状态、占用和事件。
func TestLifecycle(t *testing.T) {
	t.Parallel()
	f := newFixture(t, 2)
	f.create(t, 1)
	d := f.get(t, 1)
	wantStatus(t, d, dispatch.StatusPending, 1, 0)
	if d.CityID != testCity || d.StoreLat != center.Lat || d.StoreLng != center.Lng {
		t.Errorf("dispatch took city %d and store position (%v, %v) from the stores table", d.CityID, d.StoreLat, d.StoreLng)
	}

	f.offer(t, 1, 1, 1)
	wantStatus(t, f.get(t, 1), dispatch.StatusOffered, 1, 1)
	if got := f.occupant(t, 1); got != 1 {
		t.Errorf("rider 1 is occupied by %d, want order 1", got)
	}
	if cur, err := f.st.OfRider(t.Context(), 1); err != nil || cur.OrderID != 1 {
		t.Errorf("OfRider(1) = %v, %v; want order 1", cur, err)
	}
	if _, err := f.st.OfRider(t.Context(), 2); !errors.Is(err, dispatch.ErrNotFound) {
		t.Errorf("OfRider(2) err = %v, want ErrNotFound", err)
	}

	if _, _, err := f.st.Accept(t.Context(), 1, 1, 1, t0.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	wantStatus(t, f.get(t, 1), dispatch.StatusAccepted, 1, 1)

	released, _, err := f.st.Complete(t.Context(), 1, 1, t0.Add(time.Minute))
	if err != nil || !released {
		t.Fatalf("complete: released=%v err=%v", released, err)
	}
	wantStatus(t, f.get(t, 1), dispatch.StatusDelivered, 1, 1)
	if got := f.occupant(t, 1); got != 0 {
		t.Errorf("rider 1 is still occupied by %d after delivery", got)
	}
	if got := f.events(t, 1); !equal(got, []string{"accepted", "delivered"}) {
		t.Errorf("events = %v, want accepted, delivered", got)
	}
}

// 以订单号幂等：同一个 paid 事件投多少次、并发地投，只有一条派单。
func TestCreateIsIdempotent(t *testing.T) {
	t.Parallel()
	f := newFixture(t, 1)
	var created atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			ok, err := f.st.Create(t.Context(), dispatch.New{OrderID: 1, UserID: 9, StoreID: testStore, PaidAt: t0, Deadline: t0.Add(time.Minute)}, t0)
			if err != nil {
				t.Errorf("create: %v", err)
			}
			if ok {
				created.Add(1)
			}
		})
	}
	wg.Wait()
	if n := created.Load(); n != 1 {
		t.Errorf("created %d times, want 1", n)
	}
	var rows int
	if err := f.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM dispatches").Scan(&rows); err != nil || rows != 1 {
		t.Errorf("dispatch rows = %d (err %v), want 1", rows, err)
	}

	// 门店不存在：重试也没用的错误。
	_, err := f.st.Create(t.Context(), dispatch.New{OrderID: 2, UserID: 9, StoreID: 999, PaidAt: t0, Deadline: t0.Add(time.Minute)}, t0)
	if !errors.Is(err, dispatch.ErrStoreNotFound) {
		t.Errorf("create with an unknown store: err = %v, want ErrStoreNotFound", err)
	}
}

// 不变量一：N 笔订单同时抢同一个骑手，恰好一笔占上；其余的看到 RiderBusy，自己的派单原样不动。
func TestConcurrentOffersOccupyARiderOnce(t *testing.T) {
	t.Parallel()
	const orders = 24
	f := newFixture(t, 1)
	for id := int64(1); id <= orders; id++ {
		f.create(t, id)
	}
	var (
		wg           sync.WaitGroup
		offered      atomic.Int32
		busy         atomic.Int32
		start        = make(chan struct{})
		winningOrder atomic.Int64
	)
	for id := int64(1); id <= orders; id++ {
		wg.Go(func() {
			<-start
			res, err := f.st.Offer(t.Context(), id, 1, 1, t0.Add(15*time.Second), t0)
			switch {
			case err != nil:
				t.Errorf("offer order %d: %v", id, err)
			case res == dispatch.Offered:
				offered.Add(1)
				winningOrder.Store(id)
			case res == dispatch.RiderBusy:
				busy.Add(1)
			default:
				t.Errorf("offer order %d: unexpected result %v", id, res)
			}
		})
	}
	close(start)
	wg.Wait()
	if offered.Load() != 1 || busy.Load() != orders-1 {
		t.Fatalf("offered=%d busy=%d, want 1 and %d", offered.Load(), busy.Load(), orders-1)
	}
	win := winningOrder.Load()
	if got := f.occupant(t, 1); got != win {
		t.Errorf("rider is occupied by order %d, the winning offer was order %d", got, win)
	}
	for id := int64(1); id <= orders; id++ {
		d := f.get(t, id)
		if id == win {
			wantStatus(t, d, dispatch.StatusOffered, 1, 1)
		} else {
			// 输了的事务整个回滚：派单还是 PENDING，没有留下派给谁、没有留下这一轮的记录。
			wantStatus(t, d, dispatch.StatusPending, 1, 0)
		}
	}
	var attempts int
	if err := f.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM dispatch_attempts").Scan(&attempts); err != nil || attempts != 1 {
		t.Errorf("attempt rows = %d (err %v), want 1", attempts, err)
	}
}

// 同一笔订单被两个匹配器同时派给不同的骑手：只有一个生效，另一个骑手不被占。
func TestConcurrentOffersOfOneOrderOccupyOneRider(t *testing.T) {
	t.Parallel()
	const riders = 16
	f := newFixture(t, riders)
	f.create(t, 1)
	var (
		wg      sync.WaitGroup
		offered atomic.Int32
		start   = make(chan struct{})
	)
	for r := int64(1); r <= riders; r++ {
		wg.Go(func() {
			<-start
			res, err := f.st.Offer(t.Context(), 1, 1, r, t0.Add(15*time.Second), t0)
			if err != nil {
				t.Errorf("offer to rider %d: %v", r, err)
			}
			if res == dispatch.Offered {
				offered.Add(1)
			} else if res != dispatch.Stale {
				t.Errorf("offer to rider %d: result %v, want Offered or Stale", r, res)
			}
		})
	}
	close(start)
	wg.Wait()
	if offered.Load() != 1 {
		t.Fatalf("offered %d times, want 1", offered.Load())
	}
	d := f.get(t, 1)
	occupied := 0
	for r := int64(1); r <= riders; r++ {
		if got := f.occupant(t, r); got != 0 {
			occupied++
			if r != d.RiderID {
				t.Errorf("rider %d is occupied but the dispatch names rider %d", r, d.RiderID)
			}
		}
	}
	if occupied != 1 {
		t.Errorf("%d riders are occupied, want 1", occupied)
	}
}

// 被停用的骑手、不存在的骑手占不上。
func TestOfferSkipsInactiveAndUnknownRiders(t *testing.T) {
	t.Parallel()
	f := newFixture(t, 1)
	f.create(t, 1)
	testdb.MustExec(t, f.db, "UPDATE riders SET status = 2 WHERE id = 1")
	for _, rider := range []int64{1, 404} {
		res, err := f.st.Offer(t.Context(), 1, 1, rider, t0.Add(15*time.Second), t0)
		if err != nil || res != dispatch.RiderBusy {
			t.Errorf("offer to rider %d: result=%v err=%v, want RiderBusy", rider, res, err)
		}
	}
	wantStatus(t, f.get(t, 1), dispatch.StatusPending, 1, 0)
}

// 不变量二：超时改派和骑手接单同时发生，只有一个成功，占用和状态对得上。重复很多轮，让两种结局都出现。
func TestExpireAndAcceptAreMutuallyExclusive(t *testing.T) {
	t.Parallel()
	const rounds = 60
	f := newFixture(t, rounds)
	accepted, expired := 0, 0
	for i := int64(1); i <= rounds; i++ {
		f.create(t, i)
		f.offer(t, i, 1, i)
		late := t0.Add(time.Minute) // 已经过了接单的截止时间
		var (
			wg        sync.WaitGroup
			acceptErr error
			released  int64
			start     = make(chan struct{})
		)
		wg.Go(func() {
			<-start
			_, _, acceptErr = f.st.Accept(t.Context(), i, i, 1, late)
		})
		wg.Go(func() {
			<-start
			var err error
			if released, err = f.st.Expire(t.Context(), i, 1, late); err != nil {
				t.Errorf("expire: %v", err)
			}
		})
		close(start)
		wg.Wait()

		d := f.get(t, i)
		switch {
		case acceptErr == nil && released == 0:
			accepted++
			wantStatus(t, d, dispatch.StatusAccepted, 1, i)
			if got := f.occupant(t, i); got != i {
				t.Errorf("round %d: accepted, but the rider is occupied by %d", i, got)
			}
		case errors.Is(acceptErr, dispatch.ErrNotOffered) && released == i:
			expired++
			wantStatus(t, d, dispatch.StatusPending, 2, 0)
			if got := f.occupant(t, i); got != 0 {
				t.Errorf("round %d: expired, but the rider is still occupied by %d", i, got)
			}
		default:
			t.Fatalf("round %d: accept err = %v, expire released rider %d: both or neither took effect", i, acceptErr, released)
		}
	}
	t.Logf("accepted %d, expired %d", accepted, expired)
	if accepted == 0 || expired == 0 {
		t.Errorf("only one outcome ever happened (accepted %d, expired %d): the race was not exercised", accepted, expired)
	}
}

// 轮次挡住上一轮迟到的答复：骑手 1 超时被改派，这一单又轮回到他，他上一轮的“接单”和“拒绝”都不能算数。
func TestStaleAttemptCannotAnswerALaterOffer(t *testing.T) {
	t.Parallel()
	f := newFixture(t, 1)
	f.create(t, 1)
	f.offer(t, 1, 1, 1)
	if rider, err := f.st.Expire(t.Context(), 1, 1, t0.Add(time.Minute)); err != nil || rider != 1 {
		t.Fatalf("expire: rider=%d err=%v", rider, err)
	}
	// 第二轮又派给了骑手 1（匹配器平时不会这样做，这里是为了证明只靠状态和骑手号挡不住）。
	f.offer(t, 1, 2, 1)

	if _, _, err := f.st.Accept(t.Context(), 1, 1, 1, t0.Add(2*time.Minute)); !errors.Is(err, dispatch.ErrNotOffered) {
		t.Errorf("accept with the first attempt: err = %v, want ErrNotOffered", err)
	}
	if _, _, err := f.st.Reject(t.Context(), 1, 1, 1, t0.Add(2*time.Minute)); !errors.Is(err, dispatch.ErrNotOffered) {
		t.Errorf("reject with the first attempt: err = %v, want ErrNotOffered", err)
	}
	if rider, err := f.st.Expire(t.Context(), 1, 1, t0.Add(2*time.Minute)); err != nil || rider != 0 {
		t.Errorf("expire with the first attempt: rider=%d err=%v, want a no-op", rider, err)
	}
	wantStatus(t, f.get(t, 1), dispatch.StatusOffered, 2, 1)

	if _, _, err := f.st.Accept(t.Context(), 1, 1, 2, t0.Add(2*time.Minute)); err != nil {
		t.Errorf("accept with the current attempt: %v", err)
	}
}

// 接单、拒绝、送达都可以重复调用；别的骑手、别的轮次不行。
func TestAnswersAreIdempotent(t *testing.T) {
	t.Parallel()
	f := newFixture(t, 3)
	f.create(t, 1)
	f.offer(t, 1, 1, 1)

	// 骑手 2 不能替骑手 1 接单、拒绝、送达。
	if _, _, err := f.st.Accept(t.Context(), 1, 2, 1, t0); !errors.Is(err, dispatch.ErrNotOffered) {
		t.Errorf("accept by another rider: err = %v", err)
	}
	if _, _, err := f.st.Reject(t.Context(), 1, 2, 1, t0); !errors.Is(err, dispatch.ErrNotOffered) {
		t.Errorf("reject by another rider: err = %v", err)
	}
	// 还没接单就报送达。
	if _, _, err := f.st.Complete(t.Context(), 1, 1, t0); !errors.Is(err, dispatch.ErrNotOffered) {
		t.Errorf("complete before accepting: err = %v", err)
	}

	// 拒绝两次：第二次成功但不再释放谁。
	released, _, err := f.st.Reject(t.Context(), 1, 1, 1, t0)
	if err != nil || !released {
		t.Fatalf("reject: released=%v err=%v", released, err)
	}
	released, _, err = f.st.Reject(t.Context(), 1, 1, 1, t0)
	if err != nil || released {
		t.Errorf("repeated reject: released=%v err=%v, want a successful no-op", released, err)
	}
	wantStatus(t, f.get(t, 1), dispatch.StatusPending, 2, 0)
	// 拒绝之后再接上一轮：不行。
	if _, _, err := f.st.Accept(t.Context(), 1, 1, 1, t0); !errors.Is(err, dispatch.ErrNotOffered) {
		t.Errorf("accept after rejecting: err = %v", err)
	}

	f.offer(t, 1, 2, 2)
	for range 2 {
		if _, _, err := f.st.Accept(t.Context(), 1, 2, 2, t0); err != nil {
			t.Errorf("accept: %v", err)
		}
	}
	// 接了之后不能再拒，超时任务也动不了它。
	if _, _, err := f.st.Reject(t.Context(), 1, 2, 2, t0); !errors.Is(err, dispatch.ErrNotOffered) {
		t.Errorf("reject after accepting: err = %v", err)
	}
	if rider, err := f.st.Expire(t.Context(), 1, 2, t0.Add(time.Hour)); err != nil || rider != 0 {
		t.Errorf("expire after accepting: rider=%d err=%v", rider, err)
	}
	released, _, err = f.st.Complete(t.Context(), 1, 2, t0)
	if err != nil || !released {
		t.Fatalf("complete: released=%v err=%v", released, err)
	}
	released, _, err = f.st.Complete(t.Context(), 1, 2, t0)
	if err != nil || released {
		t.Errorf("repeated complete: released=%v err=%v, want a successful no-op", released, err)
	}
	// 送达之后重复的接单仍然算成功（同一个骑手、同一轮）。
	if _, _, err := f.st.Accept(t.Context(), 1, 2, 2, t0); err != nil {
		t.Errorf("accept after delivery: %v", err)
	}
	if got := f.events(t, 1); !equal(got, []string{"accepted", "delivered"}) {
		t.Errorf("events = %v, want exactly one accepted and one delivered", got)
	}
	tried, err := f.st.TriedRiders(t.Context(), 1)
	if err != nil || len(tried) != 2 || !tried[1] || !tried[2] {
		t.Errorf("tried riders = %v (err %v), want 1 and 2", tried, err)
	}
	// 不存在的订单。
	if _, _, err := f.st.Accept(t.Context(), 404, 1, 1, t0); !errors.Is(err, dispatch.ErrNotOffered) {
		t.Errorf("accept an unknown order: err = %v", err)
	}
}

// 超时任务只动过了截止时间的；没到时间的不动。
func TestExpireRespectsTheDeadline(t *testing.T) {
	t.Parallel()
	f := newFixture(t, 1)
	f.create(t, 1)
	f.offer(t, 1, 1, 1) // 截止时间是 t0 + 15 秒
	if rider, err := f.st.Expire(t.Context(), 1, 1, t0.Add(14*time.Second)); err != nil || rider != 0 {
		t.Errorf("expire before the deadline: rider=%d err=%v, want a no-op", rider, err)
	}
	due, err := f.st.ExpiredOffers(t.Context(), t0.Add(14*time.Second), 10)
	if err != nil || len(due) != 0 {
		t.Errorf("expired offers before the deadline = %d (err %v)", len(due), err)
	}
	due, err = f.st.ExpiredOffers(t.Context(), t0.Add(15*time.Second), 10)
	if err != nil || len(due) != 1 {
		t.Fatalf("expired offers at the deadline = %d (err %v), want 1", len(due), err)
	}
	if rider, err := f.st.Expire(t.Context(), 1, 1, t0.Add(15*time.Second)); err != nil || rider != 1 {
		t.Errorf("expire at the deadline: rider=%d err=%v", rider, err)
	}
}

// 到总时限没人接：置为失败、发 failed 事件，没有骑手被占着。正等骑手答复的不失败。
func TestFailAfterTheDeadline(t *testing.T) {
	t.Parallel()
	f := newFixture(t, 1)
	f.create(t, 1) // 总时限 t0 + 10 分钟
	late := t0.Add(10 * time.Minute)

	if failed, err := f.st.Fail(t.Context(), 1, 1, dispatch.ReasonNoRider, late.Add(-time.Second)); err != nil || failed {
		t.Errorf("fail before the deadline: failed=%v err=%v", failed, err)
	}
	f.offer(t, 1, 1, 1)
	if failed, err := f.st.Fail(t.Context(), 1, 1, dispatch.ReasonNoRider, late); err != nil || failed {
		t.Errorf("fail while offered: failed=%v err=%v", failed, err)
	}
	if _, err := f.st.Expire(t.Context(), 1, 1, late); err != nil {
		t.Fatal(err)
	}
	// 轮次不对的不生效。
	if failed, err := f.st.Fail(t.Context(), 1, 1, dispatch.ReasonNoRider, late); err != nil || failed {
		t.Errorf("fail with a stale attempt: failed=%v err=%v", failed, err)
	}
	failed, err := f.st.Fail(t.Context(), 1, 2, dispatch.ReasonNoRider, late)
	if err != nil || !failed {
		t.Fatalf("fail: failed=%v err=%v", failed, err)
	}
	d := f.get(t, 1)
	wantStatus(t, d, dispatch.StatusFailed, 2, 0)
	if d.FailReason != dispatch.ReasonNoRider {
		t.Errorf("fail reason = %q", d.FailReason)
	}
	if failed, err := f.st.Fail(t.Context(), 1, 2, dispatch.ReasonNoRider, late); err != nil || failed {
		t.Errorf("repeated fail: failed=%v err=%v", failed, err)
	}
	if got := f.events(t, 1); !equal(got, []string{"failed"}) {
		t.Errorf("events = %v, want one failed", got)
	}
	// 失败了的不会再被派出去。
	if res, err := f.st.Offer(t.Context(), 1, 2, 1, late, late); err != nil || res != dispatch.Stale {
		t.Errorf("offer a failed dispatch: result=%v err=%v, want Stale", res, err)
	}
}

// 推迟：下一次匹配的时间之前不在“该匹配了”的名单里；改派之后计数清零。
func TestGetMany(t *testing.T) {
	t.Parallel()
	f := newFixture(t, 1)
	for id := range int64(3) {
		f.create(t, id+1)
	}
	f.offer(t, 2, 1, 1)

	// 重复的只查一次，没有的不在结果里；每一条和 Get 读到的一样。
	got, err := f.st.GetMany(t.Context(), []int64{3, 2, 404, 2, 3, 3})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("GetMany returned %d dispatches, want orders 2 and 3 once each", len(got))
	}
	seen := map[int64]bool{}
	for _, d := range got {
		seen[d.OrderID] = true
		if one := f.get(t, d.OrderID); *d != *one {
			t.Errorf("GetMany order %d = %+v, Get = %+v", d.OrderID, d, one)
		}
	}
	if !seen[2] || !seen[3] {
		t.Errorf("GetMany returned orders %v, want 2 and 3", seen)
	}

	// 空的一批不发查询：连接池已经关了也不报错。
	closed, err := sql.Open("mysql", "nobody@tcp(127.0.0.1:1)/none")
	if err != nil {
		t.Fatal(err)
	}
	_ = closed.Close()
	if got, err := dispatch.NewStore(closed, testTopic).GetMany(t.Context(), nil); err != nil || len(got) != 0 {
		t.Errorf("GetMany with no ids = %v, %v, want nothing and no query", got, err)
	}
}

func TestDeferAndDuePending(t *testing.T) {
	t.Parallel()
	f := newFixture(t, 1)
	f.create(t, 1)
	f.create(t, 2)
	if err := f.st.Defer(t.Context(), 1, 1, t0.Add(4*time.Second), t0); err != nil {
		t.Fatal(err)
	}
	due, err := f.st.DuePending(t.Context(), t0.Add(time.Second), 10)
	if err != nil || len(due) != 1 || due[0].OrderID != 2 {
		t.Fatalf("due = %v (err %v), want only order 2", due, err)
	}
	due, err = f.st.DuePending(t.Context(), t0.Add(4*time.Second), 10)
	if err != nil || len(due) != 2 || due[0].OrderID != 2 || due[1].OrderID != 1 {
		t.Fatalf("due = %v (err %v), want orders 2 then 1", due, err)
	}
	if got := f.get(t, 1).MatchTries; got != 1 {
		t.Errorf("match tries = %d, want 1", got)
	}
	// 轮次不对的推迟不生效。
	if err := f.st.Defer(t.Context(), 1, 9, t0.Add(time.Hour), t0); err != nil {
		t.Fatal(err)
	}
	if got := f.get(t, 1).MatchTries; got != 1 {
		t.Errorf("a stale defer changed match tries to %d", got)
	}
	f.offer(t, 1, 1, 1)
	if _, err := f.st.Expire(t.Context(), 1, 1, t0.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if d := f.get(t, 1); d.MatchTries != 0 || !d.NextMatchAt.Equal(t0.Add(time.Minute)) {
		t.Errorf("after reassignment: match tries = %d, next match at %s; want 0 and now", d.MatchTries, d.NextMatchAt)
	}
}

// 一锅乱炖：很多订单、很少的骑手，匹配、接单、拒绝、超时、送达随机地并发。
// 任何时刻骑手和派单两边都对得上，结束时没有骑手被两单占着（wantConsistent 在 Cleanup 里再查一遍）。
func TestRandomConcurrentTransitionsKeepInvariants(t *testing.T) {
	t.Parallel()
	const (
		orders  = 40
		riders  = 6
		workers = 12
		steps   = 150
	)
	f := newFixture(t, riders)
	for id := int64(1); id <= orders; id++ {
		f.create(t, id)
	}
	var wg sync.WaitGroup
	stop := make(chan struct{})
	// 一个协程不停地查不变量。
	var checks atomic.Int32
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			bad, err := f.st.Violations(t.Context())
			if err != nil {
				t.Errorf("check invariants: %v", err)
				return
			}
			for _, b := range bad {
				t.Errorf("invariant violated mid-run: %s", b)
			}
			checks.Add(1)
		}
	})
	var work sync.WaitGroup
	for w := range workers {
		work.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(w), 42))
			now := t0.Add(time.Hour) // 所有的接单截止时间都已经过了：超时随时可以发生
			for range steps {
				order := rng.Int64N(orders) + 1
				rider := rng.Int64N(riders) + 1
				d, err := f.st.Get(t.Context(), order)
				if err != nil {
					t.Errorf("get: %v", err)
					return
				}
				switch rng.IntN(6) {
				case 0, 1:
					_, err = f.st.Offer(t.Context(), order, d.Attempt, rider, t0, now)
				case 2:
					_, _, err = f.st.Accept(t.Context(), order, d.RiderID, d.Attempt, now)
					err = ignoreNotOffered(err)
				case 3:
					_, _, err = f.st.Reject(t.Context(), order, d.RiderID, d.Attempt, now)
					err = ignoreNotOffered(err)
				case 4:
					_, err = f.st.Expire(t.Context(), order, d.Attempt, now)
				case 5:
					_, _, err = f.st.Complete(t.Context(), order, d.RiderID, now)
					err = ignoreNotOffered(err)
				}
				if err != nil {
					t.Errorf("transition: %v", err)
					return
				}
			}
		})
	}
	work.Wait()
	close(stop)
	wg.Wait()
	if checks.Load() == 0 {
		t.Error("the invariant checker never ran")
	}
	// 至少有一些订单走到了送达，否则这个用例没有覆盖到释放。
	var delivered int
	if err := f.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM dispatches WHERE status = ?", dispatch.StatusDelivered).Scan(&delivered); err != nil {
		t.Fatal(err)
	}
	if delivered == 0 {
		t.Error("no dispatch was delivered: the release path was not exercised")
	}
	t.Logf("delivered %d of %d, %d invariant checks", delivered, orders, checks.Load())
}

func ignoreNotOffered(err error) error {
	if errors.Is(err, dispatch.ErrNotOffered) {
		return nil
	}
	return err
}

// 运维地图上在途的派单：只有 OFFERED、ACCEPTED，门店或者收货点在视野里的，这个城市的。
func TestUnderwayInBox(t *testing.T) {
	t.Parallel()
	f := newFixture(t, 5)
	f.create(t, 1) // PENDING
	f.create(t, 2) // OFFERED
	f.offer(t, 2, 1, 2)
	for _, id := range []int64{3, 4} { // 3 停在 ACCEPTED，4 送达
		f.create(t, id)
		f.offer(t, id, 1, id)
		if _, _, err := f.st.Accept(t.Context(), id, id, 1, t0); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := f.st.Complete(t.Context(), 4, 4, t0); err != nil {
		t.Fatal(err)
	}
	f.create(t, 5) // FAILED
	if failed, err := f.st.Fail(t.Context(), 5, 1, dispatch.ReasonNoRider, t0.Add(10*time.Minute)); err != nil || !failed {
		t.Fatalf("fail: %v, %v", failed, err)
	}

	// 门店在 (31.23, 121.47)，收货点在 (31.24, 121.48)。
	around := func(lat, lng float64) geo.Box {
		return geo.Box{MinLat: lat - 0.002, MaxLat: lat + 0.002, MinLng: lng - 0.002, MaxLng: lng + 0.002}
	}
	both := geo.Box{MinLat: 31.2, MaxLat: 31.3, MinLng: 121.4, MaxLng: 121.5}
	for _, tc := range []struct {
		name  string
		city  int32
		box   geo.Box
		limit int
		want  []int64
	}{
		{"both ends in view", testCity, both, 10, []int64{2, 3}},
		{"only the store in view", testCity, around(31.23, 121.47), 10, []int64{2, 3}},
		{"only the destination in view", testCity, around(31.24, 121.48), 10, []int64{2, 3}},
		// 纬度是收货点的、经度是门店的：两端都不在里面，四个条件不能串起来用。
		{"neither end in view", testCity, around(31.24, 121.47), 10, nil},
		{"far away", testCity, around(39.9, 116.4), 10, nil},
		{"another city", testCity + 1, both, 10, nil},
		{"limit", testCity, both, 1, []int64{2}},
	} {
		got, err := f.st.UnderwayInBox(t.Context(), tc.city, tc.box, tc.limit)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		var ids []int64
		for _, d := range got {
			ids = append(ids, d.OrderID)
			if d.RiderID != d.OrderID {
				t.Errorf("%s: order %d has rider %d, want %d", tc.name, d.OrderID, d.RiderID, d.OrderID)
			}
		}
		slices.Sort(ids)
		if !slices.Equal(ids, tc.want) {
			t.Errorf("%s: orders %v, want %v", tc.name, ids, tc.want)
		}
	}

	query, args := dispatch.UnderwayInBoxQuery(testCity, both, 501)
	var plan string
	if err := f.db.QueryRowContext(t.Context(), "EXPLAIN FORMAT=TREE "+query, args...).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "Index range scan on dispatches using idx_dispatches_offer") || strings.Contains(plan, "Table scan") {
		t.Errorf("does not use a range of the status index:\n%s", plan)
	}
	t.Log(plan)
}
