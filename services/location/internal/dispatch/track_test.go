package dispatch_test

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/location/internal/dispatch"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

// metricReader 收集本测试包里的指标。全局的 MeterProvider 是进程级状态，只在 TestMain 里设一次。
var metricReader = sdkmetric.NewManualReader()

func TestMain(m *testing.M) {
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader)))
	os.Exit(m.Run())
}

// trackCounts 返回 dispatch.track.locations 现在的值，按 result 分。
func trackCounts(t *testing.T) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := metricReader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if d, ok := m.Data.(metricdata.Sum[int64]); ok && m.Name == "dispatch.track.locations" {
				for _, dp := range d.DataPoints {
					if dp.Attributes.Len() != 1 {
						t.Errorf("dispatch.track.locations has labels %v, want result only", dp.Attributes.ToSlice())
					}
					v, _ := dp.Attributes.Value(attribute.Key("result"))
					out[v.AsString()] += dp.Value
				}
			}
		}
	}
	return out
}

func watcher(orderID, userID int64) *locationv1.DispatchWatcher {
	return &locationv1.DispatchWatcher{OrderId: orderID, UserId: userID}
}

// track 批量查一次，按订单号返回结果，顺便核对每一单最多出现一次、user_id 是下单的人（100 + 订单号）。
func (w *world) track(t *testing.T, watchers ...*locationv1.DispatchWatcher) map[int64]*locationv1.TrackedDispatch {
	t.Helper()
	resp, err := w.server.TrackDispatches(t.Context(), &locationv1.TrackDispatchesRequest{Watchers: watchers})
	if err != nil {
		t.Fatalf("TrackDispatches: %v", err)
	}
	out := map[int64]*locationv1.TrackedDispatch{}
	for _, e := range resp.GetTracked() {
		id := e.GetDispatch().GetOrderId()
		if out[id] != nil {
			t.Errorf("order %d appears twice", id)
		}
		if e.GetUserId() != 100+id {
			t.Errorf("order %d answered for user %d, want %d", id, e.GetUserId(), 100+id)
		}
		out[id] = e
	}
	return out
}

// accepted 建一条派单，由骑手接下。
func (w *world) accepted(t *testing.T, orderID, riderID int64) {
	t.Helper()
	w.create(t, orderID)
	w.offer(t, orderID, 1, riderID)
	if _, _, err := w.st.Accept(t.Context(), orderID, riderID, 1, t0); err != nil {
		t.Fatal(err)
	}
}

func near(loc *locationv1.RiderLocation, want geo.Point) bool {
	return loc != nil && geo.Haversine(want, geo.Point{Lat: loc.GetPosition().GetLat(), Lng: loc.GetPosition().GetLng()}) <= 1
}

// 五种状态混在一批里：都答进展，只有 ACCEPTED 带位置，也只读它的骑手。每一项和 GetDispatch 的答案一样。
func TestTrackDispatchesFollowsTheRulesOfGetDispatch(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 4)
	w.create(t, 1) // PENDING
	w.create(t, 2) // OFFERED，骑手 2
	w.offer(t, 2, 1, 2)
	w.accepted(t, 3, 3) // ACCEPTED，骑手 3
	w.accepted(t, 4, 4) // DELIVERED，骑手 4
	if _, _, err := w.st.Complete(t.Context(), 4, 4, t0); err != nil {
		t.Fatal(err)
	}
	w.create(t, 5) // FAILED
	if failed, err := w.st.Fail(t.Context(), 5, 1, dispatch.ReasonNoRider, t0.Add(10*time.Minute)); err != nil || !failed {
		t.Fatalf("fail: %v, %v", failed, err)
	}
	for id := range int64(4) {
		w.online(t, id+1, 100*float64(id+1))
	}

	watchers := []*locationv1.DispatchWatcher{watcher(1, 101), watcher(2, 102), watcher(3, 103), watcher(4, 104), watcher(5, 105), watcher(404, 504)}
	got := w.track(t, watchers...)
	if len(got) != 5 {
		t.Errorf("%d entries, want 5 (order 404 does not exist)", len(got))
	}
	if !slices.Equal(w.riders.asked, ids(3)) || w.riders.batches.Load() != 1 {
		t.Errorf("read riders %v in %d batches, want rider 3 in one", w.riders.asked, w.riders.batches.Load())
	}
	for id, want := range map[int64]locationv1.DispatchStatus{
		1: locationv1.DispatchStatus_DISPATCH_STATUS_PENDING,
		2: locationv1.DispatchStatus_DISPATCH_STATUS_OFFERED,
		3: locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED,
		4: locationv1.DispatchStatus_DISPATCH_STATUS_DELIVERED,
		5: locationv1.DispatchStatus_DISPATCH_STATUS_FAILED,
	} {
		e := got[id]
		if e.GetDispatch().GetStatus() != want {
			t.Errorf("order %d: status %v, want %v", id, e.GetDispatch().GetStatus(), want)
		}
		if (e.GetRiderLocation() != nil) != (id == 3) {
			t.Errorf("order %d (%v): rider location = %v", id, want, e.GetRiderLocation())
		}
		one, err := w.server.GetDispatch(t.Context(), &locationv1.GetDispatchRequest{OrderId: id, UserId: 100 + id})
		if err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(one.GetDispatch(), e.GetDispatch()) || !proto.Equal(one.GetRiderLocation(), e.GetRiderLocation()) {
			t.Errorf("order %d: batch answered %v, GetDispatch answered %v", id, e, one)
		}
	}
	if loc := got[3].GetRiderLocation(); !near(loc, geo.Offset(center, 300, 0)) || loc.GetReportedAtMs() != w.clock.Now().UnixMilli() {
		t.Errorf("rider location = %v", loc)
	}
}

// 别人的订单不在结果里，也不在位置索引上产生任何读；同一批里主人和别人都问，只有主人那一项。
func TestTrackDispatchesHidesOtherUsersOrders(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	w.accepted(t, 1, 1)
	w.accepted(t, 2, 2)
	w.online(t, 1, 100)
	w.online(t, 2, 200)

	if got := w.track(t, watcher(1, 999), watcher(2, 101), watcher(404, 101)); len(got) != 0 {
		t.Errorf("strangers got %v, want nothing", got)
	}
	if n := w.riders.batches.Load() + w.riders.locates.Load(); n != 0 {
		t.Errorf("strangers' queries read the location index %d times, want 0", n)
	}

	// 陌生人排在主人前面和后面都一样；主人重复问也只答一次。
	got := w.track(t, watcher(1, 999), watcher(1, 101), watcher(1, 998), watcher(1, 101), watcher(2, 999))
	if len(got) != 1 || !near(got[1].GetRiderLocation(), geo.Offset(center, 100, 0)) {
		t.Errorf("owner and strangers in one batch: %v, want the owner's entry of order 1 only", got)
	}
	if !slices.Equal(w.riders.asked, ids(1)) {
		t.Errorf("read riders %v, want rider 1 once", w.riders.asked)
	}
}

// 两个城市的订单在一批里：位置索引按城市分键，每个城市一次往返，各自对得上。
func TestTrackDispatchesAcrossCities(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 2)
	const city2, store2, rider2 = 2, 8, 50
	center2 := geo.Point{Lat: 39.9, Lng: 116.4}
	base := store.New(w.db)
	if err := base.UpsertStores(t.Context(), []store.Store{{ID: store2, MerchantID: 1, CityID: city2, Pos: center2}}); err != nil {
		t.Fatal(err)
	}
	if err := base.UpsertRiders(t.Context(), []store.Rider{{ID: rider2, CityID: city2}}); err != nil {
		t.Fatal(err)
	}
	w.accepted(t, 1, 1)
	w.accepted(t, 2, 2)
	if _, err := w.st.Create(t.Context(), dispatch.New{
		OrderID: 3, UserID: 103, StoreID: store2, DestLat: 39.91, DestLng: 116.41, PaidAt: t0, Deadline: t0.Add(10 * time.Minute),
	}, t0); err != nil {
		t.Fatal(err)
	}
	w.offer(t, 3, 1, rider2)
	if _, _, err := w.st.Accept(t.Context(), 3, rider2, 1, t0); err != nil {
		t.Fatal(err)
	}
	w.online(t, 1, 100)
	w.online(t, 2, 200)
	if _, err := w.riders.Report(t.Context(), city2, rider2, center2, w.clock.Now()); err != nil {
		t.Fatal(err)
	}

	got := w.track(t, watcher(1, 101), watcher(3, 103), watcher(2, 102))
	for id, want := range map[int64]geo.Point{1: geo.Offset(center, 100, 0), 2: geo.Offset(center, 200, 0), 3: center2} {
		if loc := got[id].GetRiderLocation(); !near(loc, want) {
			t.Errorf("order %d: rider location = %v, want about %v", id, loc, want)
		}
	}
	if n := w.riders.batches.Load(); n != 2 {
		t.Errorf("%d reads of the location index for two cities, want 2", n)
	}
}

// 位置是尽力而为的：骑手断线、位置索引坏了，进展照常答，只是没有位置。计数和 GetDispatch 一样，每一项记一次。
// 不并行：它看的是进程级的计数器（并行的用例要等不并行的都跑完才开始）。
func TestTrackDispatchesWithoutLocations(t *testing.T) {
	w := newWorld(t, 3)
	for id := range int64(3) {
		w.accepted(t, id+1, id+1)
	}
	w.online(t, 1, 100)
	w.clock.Advance(rider.DefaultTTL + time.Second) // 骑手 1 断线了，骑手 3 从没上报过
	w.online(t, 2, 200)
	all := []*locationv1.DispatchWatcher{watcher(1, 101), watcher(2, 102), watcher(3, 103), watcher(3, 999)}

	check := func(what string, shown []int64, want map[string]int64) {
		t.Helper()
		before := trackCounts(t)
		got := w.track(t, all...)
		after := trackCounts(t)
		if len(got) != 3 {
			t.Errorf("%s: %d entries, want 3", what, len(got))
		}
		for id, e := range got {
			if e.GetDispatch().GetStatus() != locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED ||
				(e.GetRiderLocation() != nil) != slices.Contains(shown, id) {
				t.Errorf("%s: order %d = %v, want accepted, locations only for %v", what, id, e, shown)
			}
		}
		for _, result := range []string{"shown", "offline", "unavailable"} {
			if n := after[result] - before[result]; n != want[result] {
				t.Errorf("%s: dispatch.track.locations{result=%s} grew by %d, want %d", what, result, n, want[result])
			}
		}
	}
	check("stale riders", ids(2), map[string]int64{"shown": 1, "offline": 2})
	w.riders.down.Store(true)
	check("index down", nil, map[string]int64{"unavailable": 3})
}

// 调用方放弃了：返回它的错误，不把“没读到”当成“不在线”答回去。查库之前取消和读位置时取消都一样。
func TestTrackDispatchesStopsWhenTheCallerGivesUp(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.accepted(t, 1, 1)
	w.online(t, 1, 100)
	req := &locationv1.TrackDispatchesRequest{Watchers: []*locationv1.DispatchWatcher{watcher(1, 101)}}

	ctx, cancel := context.WithCancel(t.Context())
	w.riders.onBatch = cancel
	if got, err := w.server.TrackDispatches(ctx, req); !errors.Is(err, context.Canceled) || w.riders.batches.Load() != 1 {
		t.Errorf("cancelled while reading locations: %v, %v after %d reads, want context.Canceled", got, err, w.riders.batches.Load())
	}
	if got, err := w.server.TrackDispatches(ctx, req); !errors.Is(err, context.Canceled) {
		t.Errorf("already cancelled: %v, %v, want context.Canceled", got, err)
	}
}

func TestTrackDispatchesValidatesTheBatch(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 0)
	full := make([]*locationv1.DispatchWatcher, 200)
	for i := range full {
		full[i] = watcher(int64(i+1), 1)
	}
	if got := w.track(t, full...); len(got) != 0 {
		t.Errorf("200 unknown orders: %v, want nothing", got)
	}
	for name, watchers := range map[string][]*locationv1.DispatchWatcher{
		"empty":             nil,
		"201 entries":       append(slices.Clone(full), watcher(201, 1)),
		"zero order id":     {watcher(1, 1), watcher(0, 1)},
		"negative order id": {watcher(-1, 1)},
		"zero user id":      {watcher(1, 0)},
		"negative user id":  {watcher(1, 1), watcher(2, -5)},
		"nil entry":         {nil},
	} {
		got, err := w.server.TrackDispatches(t.Context(), &locationv1.TrackDispatchesRequest{Watchers: watchers})
		if errx.Code(err) != codes.InvalidArgument || !errx.Is(err, errx.ReasonInvalidArgument) || got != nil {
			t.Errorf("%s: %v, %v, want INVALID_ARGUMENT", name, got, err)
		}
	}
}
