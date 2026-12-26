package service_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/codes"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/testredis"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
	"github.com/palemoky/oppenheimer/services/location/internal/service"
)

var quiet = slog.New(slog.DiscardHandler)

// riderService 建一个只有骑手那部分的服务（门店索引和配送范围是 nil，这些测试不碰它们）。
func riderService(t *testing.T, index service.RiderIndex, opts ...func(*service.RidersConfig)) (*service.Service, *degrade.Set) {
	t.Helper()
	switches := degrade.New("location", quiet)
	cfg := service.RidersConfig{Index: index, Cities: []int32{1, 2}, Switches: switches, Logger: quiet}
	for _, opt := range opts {
		opt(&cfg)
	}
	return service.New(nil, nil, service.NewRiders(cfg), quiet), switches
}

func realIndex(t *testing.T) *rider.Index {
	t.Helper()
	rdb, prefix := testredis.New(t)
	return rider.New(rdb, rider.Config{Prefix: prefix})
}

func reportReq(riderID int64, pos geo.Point, at time.Time) *locationv1.ReportRiderLocationRequest {
	return &locationv1.ReportRiderLocationRequest{RiderId: riderID, CityId: 1, Position: pb(pos), ReportedAtMs: at.UnixMilli()}
}

func wantErr(t *testing.T, err error, code codes.Code, reason string) {
	t.Helper()
	if errx.Code(err) != code || !errx.Is(err, reason) {
		t.Errorf("err = %v, want %v reason=%s", err, code, reason)
	}
}

func wantDegraded(t *testing.T, err error) {
	t.Helper()
	// FAILED_PRECONDITION，绝不能是 UNAVAILABLE：调用方的边车会把 UNAVAILABLE 算成 location 的失败，连续 5 次就把整个服务摘掉。
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonRiderLocationUnavailable)
}

func TestRiderLifecycleThroughTheService(t *testing.T) {
	svc, _ := riderService(t, realIndex(t))
	now := time.Now()

	res, err := svc.ReportRiderLocation(t.Context(), reportReq(7, geo.Offset(center, 300, 0), now))
	if err != nil || !res.GetAccepted() {
		t.Fatalf("first report: %v, %v", res, err)
	}
	// 同一次上报再发一遍（客户端重试）：成功，但没有生效。
	res, err = svc.ReportRiderLocation(t.Context(), reportReq(7, geo.Offset(center, 300, 0), now))
	if err != nil || res.GetAccepted() {
		t.Errorf("duplicate report: %v, %v, want accepted=false and no error", res, err)
	}
	if _, err := svc.ReportRiderLocation(t.Context(), reportReq(8, geo.Offset(center, 100, 0), now)); err != nil {
		t.Fatal(err)
	}

	nearby := func() []*locationv1.RiderHit {
		t.Helper()
		res, err := svc.NearbyRiders(t.Context(), &locationv1.NearbyRidersRequest{CityId: 1, Center: pb(center), RadiusM: 1000, Limit: 10})
		if err != nil {
			t.Fatal(err)
		}
		return res.GetRiders()
	}
	got := nearby()
	if len(got) != 2 || got[0].GetRiderId() != 8 || got[1].GetRiderId() != 7 {
		t.Fatalf("nearby riders: %v, want 8 then 7", got)
	}
	if got[1].GetReportedAtMs() != now.UnixMilli() || got[1].GetDistanceM() < 299 || got[1].GetDistanceM() > 301 {
		t.Errorf("rider 7: %v", got[1])
	}
	// 另一个城市看不到。
	other, err := svc.NearbyRiders(t.Context(), &locationv1.NearbyRidersRequest{CityId: 2, Center: pb(center), RadiusM: 1000, Limit: 10})
	if err != nil || len(other.GetRiders()) != 0 {
		t.Errorf("city 2: %v, %v", other.GetRiders(), err)
	}

	if _, err := svc.SetRiderOffline(t.Context(), &locationv1.SetRiderOfflineRequest{RiderId: 8, CityId: 1}); err != nil {
		t.Fatal(err)
	}
	if got := nearby(); len(got) != 1 || got[0].GetRiderId() != 7 {
		t.Errorf("after rider 8 went offline: %v", got)
	}
	// 下线是幂等的。
	if _, err := svc.SetRiderOffline(t.Context(), &locationv1.SetRiderOfflineRequest{RiderId: 8, CityId: 1}); err != nil {
		t.Errorf("second offline: %v", err)
	}
}

func TestRiderRequestsAreValidated(t *testing.T) {
	// 索引用一个调用了就报错的假实现：不合法的请求不应该走到它。
	idx := &fakeIndex{err: errors.New("must not be called")}
	svc, _ := riderService(t, idx)
	now := time.Now()

	report := map[string]func(*locationv1.ReportRiderLocationRequest){
		"zero rider id":     func(r *locationv1.ReportRiderLocationRequest) { r.RiderId = 0 },
		"negative rider id": func(r *locationv1.ReportRiderLocationRequest) { r.RiderId = -1 },
		"no position":       func(r *locationv1.ReportRiderLocationRequest) { r.Position = nil },
		"invalid position":  func(r *locationv1.ReportRiderLocationRequest) { r.Position.Lng = 181 },
		"no timestamp":      func(r *locationv1.ReportRiderLocationRequest) { r.ReportedAtMs = 0 },
	}
	for name, mutate := range report {
		t.Run("report/"+name, func(t *testing.T) {
			req := reportReq(1, center, now)
			mutate(req)
			_, err := svc.ReportRiderLocation(t.Context(), req)
			wantErr(t, err, codes.InvalidArgument, errx.ReasonInvalidArgument)
		})
	}
	t.Run("report/unknown city", func(t *testing.T) {
		req := reportReq(1, center, now)
		req.CityId = 99
		_, err := svc.ReportRiderLocation(t.Context(), req)
		wantErr(t, err, codes.NotFound, errx.ReasonCityNotFound)
	})
	t.Run("offline/zero rider id", func(t *testing.T) {
		_, err := svc.SetRiderOffline(t.Context(), &locationv1.SetRiderOfflineRequest{CityId: 1})
		wantErr(t, err, codes.InvalidArgument, errx.ReasonInvalidArgument)
	})
	t.Run("offline/unknown city", func(t *testing.T) {
		_, err := svc.SetRiderOffline(t.Context(), &locationv1.SetRiderOfflineRequest{RiderId: 1, CityId: 99})
		wantErr(t, err, codes.NotFound, errx.ReasonCityNotFound)
	})
	nearby := map[string]func(*locationv1.NearbyRidersRequest){
		"no center":           func(r *locationv1.NearbyRidersRequest) { r.Center = nil },
		"radius over the cap": func(r *locationv1.NearbyRidersRequest) { r.RadiusM = 10001 },
		"zero radius":         func(r *locationv1.NearbyRidersRequest) { r.RadiusM = 0 },
		"limit over the cap":  func(r *locationv1.NearbyRidersRequest) { r.Limit = 101 },
		"zero limit":          func(r *locationv1.NearbyRidersRequest) { r.Limit = 0 },
	}
	for name, mutate := range nearby {
		t.Run("nearby/"+name, func(t *testing.T) {
			req := &locationv1.NearbyRidersRequest{CityId: 1, Center: pb(center), RadiusM: 1000, Limit: 10}
			mutate(req)
			_, err := svc.NearbyRiders(t.Context(), req)
			wantErr(t, err, codes.InvalidArgument, errx.ReasonInvalidArgument)
		})
	}
	t.Run("nearby/unknown city", func(t *testing.T) {
		_, err := svc.NearbyRiders(t.Context(), &locationv1.NearbyRidersRequest{CityId: 99, Center: pb(center), RadiusM: 1000, Limit: 10})
		wantErr(t, err, codes.NotFound, errx.ReasonCityNotFound)
	})
	if n := idx.calls.Load(); n != 0 {
		t.Errorf("the index was called %d times by invalid requests", n)
	}
}

func TestRiderArgumentErrorsFromTheIndex(t *testing.T) {
	// 这两种是索引自己发现的参数问题，要翻译成 INVALID_ARGUMENT，而且不能算进熔断器：
	// 一个时钟不准的骑手不停地上报，不应该把所有人的位置上报熔断掉。
	svc, _ := riderService(t, realIndex(t))
	for range 20 {
		_, err := svc.ReportRiderLocation(t.Context(), reportReq(1, center, time.Now().Add(time.Hour)))
		wantErr(t, err, codes.InvalidArgument, errx.ReasonInvalidArgument)
	}
	_, err := svc.ReportRiderLocation(t.Context(), reportReq(1, geo.Point{Lat: 88, Lng: 10}, time.Now()))
	wantErr(t, err, codes.InvalidArgument, errx.ReasonInvalidArgument)
	// 熔断器没有打开：正常的上报照常生效。
	res, err := svc.ReportRiderLocation(t.Context(), reportReq(2, center, time.Now()))
	if err != nil || !res.GetAccepted() {
		t.Errorf("a valid report after 21 invalid ones: %v, %v", res, err)
	}
}

// fakeIndex 是可以控制成败和快慢的位置索引。
type fakeIndex struct {
	calls atomic.Int64
	mu    sync.Mutex
	err   error
	// block 为 true 时每次调用都挂到 ctx 结束，模拟 Redis 连得上但不回应。
	block bool
}

func (f *fakeIndex) set(err error, block bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err, f.block = err, block
}

func (f *fakeIndex) call(ctx context.Context) error {
	f.calls.Add(1)
	f.mu.Lock()
	err, block := f.err, f.block
	f.mu.Unlock()
	if block {
		<-ctx.Done()
		return ctx.Err()
	}
	return err
}

func (f *fakeIndex) Report(ctx context.Context, _ int32, _ int64, _ geo.Point, _ time.Time) (rider.Reported, error) {
	return rider.Reported{Accepted: true}, f.call(ctx)
}

func (f *fakeIndex) SetBusy(ctx context.Context, _ int32, _ int64, _ int64) error { return f.call(ctx) }

func (f *fakeIndex) ClearBusy(ctx context.Context, _ int32, _ int64) error { return f.call(ctx) }

func (f *fakeIndex) ReconcileBusy(ctx context.Context, _ int32, _ []int64, _, _ int64) (int, int, error) {
	return 0, 0, f.call(ctx)
}
func (f *fakeIndex) SetOffline(ctx context.Context, _ int32, _ int64) error { return f.call(ctx) }
func (f *fakeIndex) Nearby(ctx context.Context, _ int32, _ geo.Point, _ float64, _ int) ([]rider.Hit, error) {
	return nil, f.call(ctx)
}
func (f *fakeIndex) Sweep(ctx context.Context, _ int32) (int, error) { return 0, f.call(ctx) }
func (f *fakeIndex) View(ctx context.Context, _ int32, _ geo.Box, _, _ int) (rider.View, error) {
	return rider.View{}, f.call(ctx)
}

func (f *fakeIndex) Extent(ctx context.Context, _ int32) (geo.Box, bool, error) {
	return geo.Box{}, false, f.call(ctx)
}

func (f *fakeIndex) Locate(ctx context.Context, _ int32, _ int64) (geo.Point, time.Time, bool, error) {
	return geo.Point{}, time.Time{}, false, f.call(ctx)
}

func (f *fakeIndex) LocateMany(ctx context.Context, _ int32, _ []int64) (map[int64]rider.Located, error) {
	return nil, f.call(ctx)
}

// allThree 依次调用骑手的三个接口，返回各自的错误。
func allThree(t *testing.T, svc *service.Service) [3]error {
	t.Helper()
	_, e1 := svc.ReportRiderLocation(t.Context(), reportReq(1, center, time.Now()))
	_, e2 := svc.SetRiderOffline(t.Context(), &locationv1.SetRiderOfflineRequest{RiderId: 1, CityId: 1})
	_, e3 := svc.NearbyRiders(t.Context(), &locationv1.NearbyRidersRequest{CityId: 1, Center: pb(center), RadiusM: 1000, Limit: 10})
	return [3]error{e1, e2, e3}
}

func TestSwitchOffDegradesRidersOnly(t *testing.T) {
	idx := &fakeIndex{}
	svc, switches := riderService(t, idx)
	for _, err := range allThree(t, svc) {
		if err != nil {
			t.Fatalf("with the switch on: %v", err)
		}
	}
	before := idx.calls.Load()

	if err := switches.SetMode(service.SwitchRiderLocation, degrade.ModeOff); err != nil {
		t.Fatal(err)
	}
	for _, err := range allThree(t, svc) {
		wantDegraded(t, err)
	}
	// 关着的时候不碰 Redis。
	if got := idx.calls.Load(); got != before {
		t.Errorf("the index was called %d times while switched off", got-before)
	}
	// 重新打开就恢复。
	if err := switches.SetMode(service.SwitchRiderLocation, degrade.ModeAuto); err != nil {
		t.Fatal(err)
	}
	for _, err := range allThree(t, svc) {
		if err != nil {
			t.Errorf("after switching back on: %v", err)
		}
	}
}

func TestStoresAndZonesKeepWorkingWhileRidersAreDegraded(t *testing.T) {
	svc := newServiceWithRiders(t, &fakeIndex{err: errors.New("redis is down")})
	for _, err := range allThree(t, svc) {
		wantDegraded(t, err)
	}
	stores, err := svc.NearbyStores(t.Context(), &locationv1.NearbyStoresRequest{Center: pb(center), RadiusM: 1000, Limit: 10})
	if err != nil || len(stores.GetStores()) != 2 {
		t.Errorf("NearbyStores while riders are degraded: %v, %v", stores.GetStores(), err)
	}
	check, err := svc.CheckDelivery(t.Context(), &locationv1.CheckDeliveryRequest{StoreId: 1, Destination: pb(center)})
	if err != nil || !check.GetDeliverable() {
		t.Errorf("CheckDelivery while riders are degraded: %v, %v", check, err)
	}
}

func TestBreakerOpensAfterRepeatedFailuresAndRecovers(t *testing.T) {
	idx := &fakeIndex{err: errors.New("redis is down")}
	var now atomic.Int64
	now.Store(time.Now().UnixNano())
	br := breaker.New(breaker.Config{Name: "test", Now: func() time.Time { return time.Unix(0, now.Load()) }})
	svc, _ := riderService(t, idx, func(c *service.RidersConfig) { c.Breaker = br })

	// 连续失败：每一次都是降级错误，到第 5 次熔断器打开。
	for i := range breaker.DefaultFailures {
		_, err := svc.ReportRiderLocation(t.Context(), reportReq(1, center, time.Now()))
		wantDegraded(t, err)
		if i < breaker.DefaultFailures-1 && br.State() != breaker.Closed {
			t.Fatalf("breaker opened after %d failures", i+1)
		}
	}
	if br.State() != breaker.Open {
		t.Fatalf("breaker is %v after %d failures, want open", br.State(), breaker.DefaultFailures)
	}
	// 打开之后不再碰索引，立刻答降级。
	before := idx.calls.Load()
	for _, err := range allThree(t, svc) {
		wantDegraded(t, err)
	}
	if got := idx.calls.Load(); got != before {
		t.Errorf("the index was called %d times while the breaker was open", got-before)
	}

	// Redis 恢复，冷却时间过去：放一个探测，成功后关闭。
	idx.set(nil, false)
	now.Add(int64(breaker.DefaultCooldown + time.Second))
	if _, err := svc.ReportRiderLocation(t.Context(), reportReq(1, center, time.Now())); err != nil {
		t.Fatalf("probe after cooldown: %v", err)
	}
	if br.State() != breaker.Closed {
		t.Errorf("breaker is %v after a successful probe, want closed", br.State())
	}
}

func TestSlowIndexIsCutOffByTheTimeout(t *testing.T) {
	// Redis 连得上但不回应：每个请求最多等时限那么久，而不是等到调用方自己的时限。
	idx := &fakeIndex{block: true}
	svc, _ := riderService(t, idx, func(c *service.RidersConfig) { c.Timeout = 30 * time.Millisecond })
	start := time.Now()
	_, err := svc.NearbyRiders(t.Context(), &locationv1.NearbyRidersRequest{CityId: 1, Center: pb(center), RadiusM: 1000, Limit: 10})
	wantDegraded(t, err)
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("a hung index held the request for %v", took)
	}
}

func TestCallerCancellationDoesNotTripTheBreaker(t *testing.T) {
	// 调用方自己取消了（它的上游超时了、客户端断开了）：这说明不了 Redis 的状态，不能算失败。
	idx := &fakeIndex{block: true}
	br := breaker.New(breaker.Config{Name: "test"})
	svc, _ := riderService(t, idx, func(c *service.RidersConfig) { c.Breaker = br; c.Timeout = time.Minute })
	for range 3 * breaker.DefaultFailures {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := svc.ReportRiderLocation(ctx, reportReq(1, center, time.Now()))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	}
	if br.State() != breaker.Closed {
		t.Errorf("breaker is %v after cancelled calls, want closed", br.State())
	}
}

func TestUnreachableRedisDegradesInsteadOfFailing(t *testing.T) {
	// 真的客户端，连一个没有人监听的端口。
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 200 * time.Millisecond})
	t.Cleanup(func() { _ = rdb.Close() })
	svc, _ := riderService(t, rider.New(rdb, rider.Config{}))
	for range 2 {
		for _, err := range allThree(t, svc) {
			wantDegraded(t, err)
		}
	}
}

func TestSweepLoop(t *testing.T) {
	idx := &fakeIndex{}
	switches := degrade.New("location", quiet)
	riders := service.NewRiders(service.RidersConfig{Index: idx, Cities: []int32{1, 2, 3}, Switches: switches, Logger: quiet})
	loop, err := riders.SweepLoop(10 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- loop.Start(t.Context()) }()
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}
	// 每一轮三个城市各清一次。
	waitFor("two rounds of sweeping", func() bool { return idx.calls.Load() >= 6 })

	// 开关关掉之后不再碰索引。
	if err := switches.SetMode(service.SwitchRiderLocation, degrade.ModeOff); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond) // 让在途的那一轮结束
	before := idx.calls.Load()
	time.Sleep(100 * time.Millisecond)
	if got := idx.calls.Load(); got != before {
		t.Errorf("sweeper called the index %d times while switched off", got-before)
	}
	if err := loop.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Errorf("Start returned %v", err)
	}
}

// 用户看骑手在哪时读位置的那一次（Locate，ADR-0086）参与熔断，和运维地图的读相反：它是请求路径上的轻读，
// 失败说明的就是 Redis 有问题；熔断器打开之后它不再碰 Redis，直接答降级，调用方照常答进展、不带位置。
func TestLocateTakesPartInTheBreaker(t *testing.T) {
	idx := &fakeIndex{err: errors.New("redis is down")}
	br := breaker.New(breaker.Config{Name: "test"})
	switches := degrade.New("location", quiet)
	riders := service.NewRiders(service.RidersConfig{Index: idx, Cities: []int32{1}, Switches: switches, Breaker: br, Logger: quiet})

	for range breaker.DefaultFailures {
		if _, _, _, err := riders.Locate(t.Context(), 1, 7); !service.ErrDegraded(err) {
			t.Fatalf("Locate while the index fails: %v, want degraded", err)
		}
	}
	if br.State() != breaker.Open {
		t.Fatalf("breaker %s after %d failed Locate calls, want open", br.State(), breaker.DefaultFailures)
	}
	before := idx.calls.Load()
	if _, _, _, err := riders.Locate(t.Context(), 1, 7); !service.ErrDegraded(err) || idx.calls.Load() != before {
		t.Errorf("Locate while the breaker is open: %v, %d more calls to the index", err, idx.calls.Load()-before)
	}

	// 调用方自己取消了：不算失败，返回它的错误。
	idx2 := &fakeIndex{block: true}
	br2 := breaker.New(breaker.Config{Name: "test2"})
	riders2 := service.NewRiders(service.RidersConfig{Index: idx2, Cities: []int32{1}, Switches: degrade.New("location", quiet), Breaker: br2, Logger: quiet})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, _, err := riders2.Locate(ctx, 1, 7); !errors.Is(err, context.Canceled) || br2.State() != breaker.Closed {
		t.Errorf("Locate with a cancelled context: %v, breaker %s", err, br2.State())
	}
}

// 批量读位置（LocateMany，ADR-0087）和 Locate 一样参与熔断：一批算一次成败，不按骑手数算。
func TestLocateManyTakesPartInTheBreaker(t *testing.T) {
	batch := []int64{7, 8, 9}
	failed, _ := delta(t, "location.rider.degraded", attribute.String("op", "locate_many"), attribute.String("cause", "failed"))
	idx := &fakeIndex{err: errors.New("redis is down")}
	br := breaker.New(breaker.Config{Name: "test"})
	switches := degrade.New("location", quiet)
	riders := service.NewRiders(service.RidersConfig{Index: idx, Cities: []int32{1}, Switches: switches, Breaker: br, Logger: quiet})

	for i := range breaker.DefaultFailures {
		if br.State() != breaker.Closed {
			t.Fatalf("breaker %s after %d failed batches, want closed", br.State(), i)
		}
		if _, err := riders.LocateMany(t.Context(), 1, batch); !service.ErrDegraded(err) {
			t.Fatalf("LocateMany while the index fails: %v, want degraded", err)
		}
	}
	if br.State() != breaker.Open {
		t.Fatalf("breaker %s after %d failed LocateMany calls, want open", br.State(), breaker.DefaultFailures)
	}
	if n := failed(); n != int64(breaker.DefaultFailures) {
		t.Errorf("degraded{op=locate_many,cause=failed} grew by %d, want %d", n, breaker.DefaultFailures)
	}
	before := idx.calls.Load()
	if _, err := riders.LocateMany(t.Context(), 1, batch); !service.ErrDegraded(err) || idx.calls.Load() != before {
		t.Errorf("LocateMany while the breaker is open: %v, %d more calls to the index", err, idx.calls.Load()-before)
	}

	// 开关关着：不碰位置索引。
	idx2 := &fakeIndex{}
	br2 := breaker.New(breaker.Config{Name: "test2"})
	switches2 := degrade.New("location", quiet)
	riders2 := service.NewRiders(service.RidersConfig{Index: idx2, Cities: []int32{1}, Switches: switches2, Breaker: br2, Logger: quiet})
	if err := switches2.SetMode(service.SwitchRiderLocation, degrade.ModeOff); err != nil {
		t.Fatal(err)
	}
	if _, err := riders2.LocateMany(t.Context(), 1, batch); !service.ErrDegraded(err) || idx2.calls.Load() != 0 {
		t.Errorf("LocateMany while the switch is off: %v, %d calls to the index", err, idx2.calls.Load())
	}
	if err := switches2.SetMode(service.SwitchRiderLocation, degrade.ModeAuto); err != nil {
		t.Fatal(err)
	}

	// 调用方自己取消了：不算失败，返回它的错误。
	idx2.set(nil, true)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := riders2.LocateMany(ctx, 1, batch); !errors.Is(err, context.Canceled) || br2.State() != breaker.Closed {
		t.Errorf("LocateMany with a cancelled context: %v, breaker %s", err, br2.State())
	}
}

// 运维地图的读（View、Extent、PeekMany）看开关和熔断器，但不参与熔断：它失败多少次熔断器都不打开，
// 熔断器不是闭合的时候它也不去碰 Redis、不占半开时的那一个探测名额。
func TestMapReadsStayOutOfTheBreaker(t *testing.T) {
	idx := &fakeIndex{err: errors.New("the query took too long")}
	var now atomic.Int64
	now.Store(time.Now().UnixNano())
	br := breaker.New(breaker.Config{Name: "test", Now: func() time.Time { return time.Unix(0, now.Load()) }})
	switches := degrade.New("location", quiet)
	riders := service.NewRiders(service.RidersConfig{Index: idx, Cities: []int32{1}, Switches: switches, Breaker: br, Logger: quiet})
	svc := service.New(nil, nil, riders, quiet)
	box := geo.Box{MinLat: 31, MaxLat: 32, MinLng: 121, MaxLng: 122}

	// 不认识的城市不碰索引。
	if _, err := riders.View(t.Context(), 9, box, 100, 100); !errors.Is(err, service.ErrUnknownCity) {
		t.Errorf("unknown city: %v", err)
	}
	if _, err := riders.PeekMany(t.Context(), 9, []int64{1}); !errors.Is(err, service.ErrUnknownCity) {
		t.Errorf("unknown city: %v", err)
	}
	if _, _, err := riders.Extent(t.Context(), 9); !errors.Is(err, service.ErrUnknownCity) || idx.calls.Load() != 0 {
		t.Errorf("unknown city: %v, %d calls", err, idx.calls.Load())
	}

	// 失败 30 次（熔断器是连续 5 次失败就打开）：错误原样返回，不是降级，熔断器还是闭合的。
	for range 10 {
		if _, err := riders.View(t.Context(), 1, box, 100, 100); err == nil || service.ErrDegraded(err) {
			t.Fatalf("View: %v, want the index error itself", err)
		}
		if _, _, err := riders.Extent(t.Context(), 1); err == nil || service.ErrDegraded(err) {
			t.Fatalf("Extent: %v, want the index error itself", err)
		}
		if _, err := riders.PeekMany(t.Context(), 1, []int64{1}); err == nil || service.ErrDegraded(err) {
			t.Fatalf("PeekMany: %v, want the index error itself", err)
		}
	}
	if br.State() != breaker.Closed || idx.calls.Load() != 30 {
		t.Fatalf("after 30 failed map reads: breaker %s, %d calls", br.State(), idx.calls.Load())
	}

	// 真正的请求把熔断器打开之后，地图不再碰索引。
	for range breaker.DefaultFailures {
		_, err := svc.ReportRiderLocation(t.Context(), reportReq(1, center, time.Now()))
		wantDegraded(t, err)
	}
	if br.State() != breaker.Open {
		t.Fatalf("breaker %s, want open", br.State())
	}
	before := idx.calls.Load()
	if _, err := riders.View(t.Context(), 1, box, 100, 100); !service.ErrDegraded(err) {
		t.Errorf("View while the breaker is open: %v", err)
	}
	if _, err := riders.PeekMany(t.Context(), 1, []int64{1}); !service.ErrDegraded(err) {
		t.Errorf("PeekMany while the breaker is open: %v", err)
	}
	// 半开：那一个探测名额留给真正的请求。
	now.Add(int64(breaker.DefaultCooldown + time.Second))
	if _, _, err := riders.Extent(t.Context(), 1); !service.ErrDegraded(err) {
		t.Errorf("Extent while the breaker is half-open: %v", err)
	}
	if got := idx.calls.Load(); got != before {
		t.Errorf("the index was called %d times by the map while the breaker was not closed", got-before)
	}
	idx.set(nil, false)
	if _, err := svc.ReportRiderLocation(t.Context(), reportReq(1, center, time.Now())); err != nil {
		t.Fatalf("the probe: %v", err)
	}
	if _, err := riders.View(t.Context(), 1, box, 100, 100); err != nil || br.State() != breaker.Closed {
		t.Errorf("after recovery: %v, breaker %s", err, br.State())
	}

	// 开关关着也一样。
	if err := switches.SetMode(service.SwitchRiderLocation, degrade.ModeOff); err != nil {
		t.Fatal(err)
	}
	before = idx.calls.Load()
	if _, err := riders.View(t.Context(), 1, box, 100, 100); !service.ErrDegraded(err) || idx.calls.Load() != before {
		t.Errorf("View with the switch off: %v", err)
	}
}

// 地图的一次读有自己的时限，不会被一个挂住的 Redis 拖住不放。
func TestMapReadTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		idx := &fakeIndex{block: true}
		riders := service.NewRiders(service.RidersConfig{Index: idx, Cities: []int32{1}, Switches: degrade.New("location", quiet), Logger: quiet})
		start := time.Now()
		_, err := riders.View(t.Context(), 1, geo.Box{}, 100, 100)
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != service.DefaultViewTimeout {
			t.Errorf("View on a hung index: %v after %v", err, time.Since(start))
		}
	})
}
