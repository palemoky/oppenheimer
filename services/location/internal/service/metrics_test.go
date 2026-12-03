package service_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/service"
)

// metricReader 收集本测试包里的指标。全局的 MeterProvider 是进程级状态，只在 TestMain 里设一次；
// 包级变量里建的仪表经全局 meter 的代理在这之后生效。断言都看差值。
var metricReader = sdkmetric.NewManualReader()

func TestMain(m *testing.M) {
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader)))
	os.Exit(m.Run())
}

// metricValue 返回名为 name、标签包含 attrs 的数据点的合计：计数器是值的和，直方图的 sum 是记录值的和、count 是记录次数。
// labels 收集这个指标出现过的全部标签名。
func metricValue(t *testing.T, name string, attrs ...attribute.KeyValue) (sum int64, count uint64, labels map[string]bool) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := metricReader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	labels = map[string]bool{}
	match := func(set attribute.Set) bool {
		for _, kv := range set.ToSlice() {
			labels[string(kv.Key)] = true
		}
		for _, kv := range attrs {
			if v, ok := set.Value(kv.Key); !ok || v.String() != kv.Value.String() {
				return false
			}
		}
		return true
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range d.DataPoints {
					if match(dp.Attributes) {
						sum += dp.Value
						count++
					}
				}
			case metricdata.Histogram[int64]:
				for _, dp := range d.DataPoints {
					if match(dp.Attributes) {
						sum += dp.Sum
						count += dp.Count
					}
				}
			}
		}
	}
	return sum, count, labels
}

// delta 记下现在的值，返回的函数报告从那时起涨了多少（计数器看 sum，直方图看 count）。
func delta(t *testing.T, name string, attrs ...attribute.KeyValue) (sum func() int64, count func() uint64) {
	t.Helper()
	s0, c0, _ := metricValue(t, name, attrs...)
	return func() int64 { s, _, _ := metricValue(t, name, attrs...); return s - s0 },
		func() uint64 { _, c, _ := metricValue(t, name, attrs...); return c - c0 }
}

func TestStoreAndDeliveryMetrics(t *testing.T) {
	svc := newService(t)
	candSum, candCount := delta(t, "location.stores.nearby.candidates", attribute.String("index", "geohash"))
	hitsSum, hitsCount := delta(t, "location.stores.nearby.hits")
	deliverable, _ := delta(t, "location.delivery.checks", attribute.String("result", "deliverable"))
	outOfZone, _ := delta(t, "location.delivery.checks", attribute.String("result", "out_of_zone"))
	notFound, _ := delta(t, "location.delivery.checks", attribute.String("result", "store_not_found"))

	// 1 公里里有两家门店；3 公里外的第三家在同一个格子里时会被取成候选，所以候选数不少于命中数。
	if _, err := svc.NearbyStores(t.Context(), &locationv1.NearbyStoresRequest{Center: pb(center), RadiusM: 1000, Limit: 10}); err != nil {
		t.Fatal(err)
	}
	if candCount() != 1 || hitsCount() != 1 || hitsSum() != 2 || candSum() < 2 {
		t.Errorf("after one query: candidates recorded %d times (sum %d), hits recorded %d times (sum %d)",
			candCount(), candSum(), hitsCount(), hitsSum())
	}
	// 被拒绝的请求不记。
	_, _ = svc.NearbyStores(t.Context(), &locationv1.NearbyStoresRequest{Center: pb(center), RadiusM: -1, Limit: 10})
	if candCount() != 1 {
		t.Errorf("a rejected query was recorded")
	}

	check := func(storeID int64, east float64) {
		_, _ = svc.CheckDelivery(t.Context(), &locationv1.CheckDeliveryRequest{StoreId: storeID, Destination: pb(geo.Offset(center, east, 0))})
	}
	check(1, 100)  // 在范围里
	check(1, 100)  // 在范围里
	check(1, 900)  // 门店 1 的范围是 500 米，出去了
	check(3, 100)  // 门店 3 没有范围
	check(-1, 100) // 参数不合法：不记
	if deliverable() != 2 || outOfZone() != 1 || notFound() != 1 {
		t.Errorf("delivery checks: deliverable %d, out_of_zone %d, store_not_found %d; want 2, 1, 1", deliverable(), outOfZone(), notFound())
	}
}

func TestRiderMetrics(t *testing.T) {
	idx := &fakeIndex{}
	svc, switches := riderService(t, idx)
	accepted, _ := delta(t, "location.rider.reports", attribute.String("result", "accepted"))
	switchOff, _ := delta(t, "location.rider.degraded", attribute.String("op", "report"), attribute.String("cause", "switch_off"))
	failed, _ := delta(t, "location.rider.degraded", attribute.String("op", "nearby"), attribute.String("cause", "failed"))
	breakerOpen, _ := delta(t, "location.rider.degraded", attribute.String("cause", "breaker_open"))

	for range 3 {
		if _, err := svc.ReportRiderLocation(t.Context(), reportReq(1, center, time.Now())); err != nil {
			t.Fatal(err)
		}
	}
	if accepted() != 3 {
		t.Errorf("accepted reports: %d, want 3", accepted())
	}

	if err := switches.SetMode(service.SwitchRiderLocation, degrade.ModeOff); err != nil {
		t.Fatal(err)
	}
	_, _ = svc.ReportRiderLocation(t.Context(), reportReq(1, center, time.Now()))
	if switchOff() != 1 || accepted() != 3 {
		t.Errorf("with the switch off: degraded %d, accepted %d; want 1 and still 3", switchOff(), accepted())
	}
	if err := switches.SetMode(service.SwitchRiderLocation, degrade.ModeAuto); err != nil {
		t.Fatal(err)
	}

	// 连续失败到熔断器打开，之后的调用记成 breaker_open。
	idx.set(errors.New("redis is down"), false)
	nearby := &locationv1.NearbyRidersRequest{CityId: 1, Center: pb(center), RadiusM: 1000, Limit: 10}
	for range 7 {
		_, _ = svc.NearbyRiders(t.Context(), nearby)
	}
	if failed() != 5 || breakerOpen() != 2 {
		t.Errorf("7 calls against a broken index: failed %d, breaker_open %d; want 5 and 2", failed(), breakerOpen())
	}
}

func TestMetricLabelsAreBoundedEnumerations(t *testing.T) {
	// 跑过上面的用例之后，每个指标出现过的标签名只能是这几个。门店号、骑手号、城市号、坐标进了标签的话，
	// 时间序列的条数会跟着数据量涨。
	svc := newService(t)
	_, _ = svc.NearbyStores(t.Context(), &locationv1.NearbyStoresRequest{Center: pb(center), RadiusM: 1000, Limit: 10})
	_, _ = svc.CheckDelivery(t.Context(), &locationv1.CheckDeliveryRequest{StoreId: 1, Destination: pb(center)})
	rsvc, _ := riderService(t, &fakeIndex{err: errors.New("down")})
	_, _ = rsvc.ReportRiderLocation(t.Context(), reportReq(1, center, time.Now()))

	allowed := map[string][]string{
		"location.stores.nearby.candidates": {"index"},
		"location.stores.nearby.hits":       {},
		"location.delivery.checks":          {"result"},
		"location.rider.reports":            {"result"},
		"location.rider.degraded":           {"op", "cause"},
		"location.rider.swept":              {},
	}
	for name, want := range allowed {
		_, _, labels := metricValue(t, name)
		for label := range labels {
			ok := false
			for _, w := range want {
				ok = ok || w == label
			}
			if !ok {
				t.Errorf("%s has label %q, allowed: %v", name, label, want)
			}
		}
	}
}
