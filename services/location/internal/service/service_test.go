package service_test

import (
	"math"
	"testing"

	"google.golang.org/grpc/codes"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/location"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/service"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
	"github.com/palemoky/oppenheimer/services/location/internal/storeindex"
	"github.com/palemoky/oppenheimer/services/location/internal/zone"
)

var center = geo.Point{Lat: 31.23, Lng: 121.47}

func pb(p geo.Point) *locationv1.Point { return &locationv1.Point{Lat: p.Lat, Lng: p.Lng} }

// newService 建一个带数据的服务：门店 1、2、3 在 center 的正东 100、500、3000 米，
// 门店 1 的配送范围是 center 周围 1 公里见方，门店 3 没有配送范围。
func newService(t *testing.T) *service.Service {
	t.Helper()
	return newServiceWithRiders(t, nil)
}

// newServiceWithRiders 和 newService 一样，另外接上一个骑手的位置索引（nil 表示不接）。
func newServiceWithRiders(t *testing.T, index service.RiderIndex) *service.Service {
	t.Helper()
	db := testdb.New(t, location.Migrations, location.MigrationsDir)
	st := store.New(db)
	err := st.UpsertStores(t.Context(), []store.Store{
		{ID: 1, MerchantID: 11, CityID: 1, Pos: geo.Offset(center, 100, 0)},
		{ID: 2, MerchantID: 22, CityID: 1, Pos: geo.Offset(center, 500, 0)},
		{ID: 3, MerchantID: 33, CityID: 1, Pos: geo.Offset(center, 3000, 0)},
	})
	if err != nil {
		t.Fatal(err)
	}
	square := func(id int64, half float64) store.Zone {
		return store.Zone{StoreID: id, Vertices: []geo.Point{
			geo.Offset(center, -half, -half), geo.Offset(center, half, -half),
			geo.Offset(center, half, half), geo.Offset(center, -half, half),
		}}
	}
	if _, err := st.PutZones(t.Context(), []store.Zone{square(1, 500), square(2, 2000)}); err != nil {
		t.Fatal(err)
	}
	zones := zone.NewCache(st, quiet)
	if err := zones.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	var riders *service.Riders
	if index != nil {
		riders = service.NewRiders(service.RidersConfig{
			Index: index, Cities: []int32{1}, Switches: degrade.New("location", quiet), Logger: quiet,
		})
	}
	return service.New(storeindex.NewGeoHash(db), zones, riders, quiet)
}

func TestNearbyStores(t *testing.T) {
	svc := newService(t)
	res, err := svc.NearbyStores(t.Context(), &locationv1.NearbyStoresRequest{Center: pb(center), RadiusM: 1000, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.GetStores()) != 2 {
		t.Fatalf("got %d stores, want 2 (the third is 3 km away): %v", len(res.GetStores()), res.GetStores())
	}
	first, second := res.GetStores()[0], res.GetStores()[1]
	if first.GetStoreId() != 1 || first.GetMerchantId() != 11 || second.GetStoreId() != 2 || second.GetMerchantId() != 22 {
		t.Errorf("stores = %v", res.GetStores())
	}
	if math.Abs(first.GetDistanceM()-100) > 0.5 || math.Abs(second.GetDistanceM()-500) > 0.5 {
		t.Errorf("distances = %v, %v, want about 100 and 500", first.GetDistanceM(), second.GetDistanceM())
	}
	if want := geo.Offset(center, 100, 0); first.GetPosition().GetLat() != want.Lat || first.GetPosition().GetLng() != want.Lng {
		t.Errorf("position of store 1 = %v, want %+v", first.GetPosition(), want)
	}

	// limit 截断，留下最近的。
	res, err = svc.NearbyStores(t.Context(), &locationv1.NearbyStoresRequest{Center: pb(center), RadiusM: 10000, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.GetStores()) != 1 || res.GetStores()[0].GetStoreId() != 1 {
		t.Errorf("limit 1: %v", res.GetStores())
	}

	// 圆里没有门店：空结果，不是错误。
	res, err = svc.NearbyStores(t.Context(), &locationv1.NearbyStoresRequest{Center: pb(geo.Offset(center, 0, 50_000)), RadiusM: 1000, Limit: 10})
	if err != nil || len(res.GetStores()) != 0 {
		t.Errorf("empty area: %v, %v", res.GetStores(), err)
	}
}

func TestNearbyStoresRejectsBadArguments(t *testing.T) {
	svc := newService(t)
	ok := func() *locationv1.NearbyStoresRequest {
		return &locationv1.NearbyStoresRequest{Center: pb(center), RadiusM: 1000, Limit: 10}
	}
	tests := map[string]func(*locationv1.NearbyStoresRequest){
		"no center":           func(r *locationv1.NearbyStoresRequest) { r.Center = nil },
		"latitude too large":  func(r *locationv1.NearbyStoresRequest) { r.Center.Lat = 90.5 },
		"longitude too small": func(r *locationv1.NearbyStoresRequest) { r.Center.Lng = -180.5 },
		"NaN latitude":        func(r *locationv1.NearbyStoresRequest) { r.Center.Lat = math.NaN() },
		"infinite longitude":  func(r *locationv1.NearbyStoresRequest) { r.Center.Lng = math.Inf(1) },
		"zero radius":         func(r *locationv1.NearbyStoresRequest) { r.RadiusM = 0 },
		"negative radius":     func(r *locationv1.NearbyStoresRequest) { r.RadiusM = -5 },
		"radius over the cap": func(r *locationv1.NearbyStoresRequest) { r.RadiusM = 10000.5 },
		"NaN radius":          func(r *locationv1.NearbyStoresRequest) { r.RadiusM = math.NaN() },
		"infinite radius":     func(r *locationv1.NearbyStoresRequest) { r.RadiusM = math.Inf(1) },
		"zero limit":          func(r *locationv1.NearbyStoresRequest) { r.Limit = 0 },
		"negative limit":      func(r *locationv1.NearbyStoresRequest) { r.Limit = -1 },
		"limit over the cap":  func(r *locationv1.NearbyStoresRequest) { r.Limit = 101 },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			req := ok()
			mutate(req)
			_, err := svc.NearbyStores(t.Context(), req)
			if errx.Code(err) != codes.InvalidArgument || !errx.Is(err, errx.ReasonInvalidArgument) {
				t.Errorf("err = %v, want INVALID_ARGUMENT", err)
			}
		})
	}
	// 上限本身是允许的。
	req := ok()
	req.RadiusM, req.Limit = 10000, 100
	if _, err := svc.NearbyStores(t.Context(), req); err != nil {
		t.Errorf("radius and limit exactly at the cap: %v", err)
	}
	// 空请求不能让服务崩掉。
	if _, err := svc.NearbyStores(t.Context(), nil); errx.Code(err) != codes.InvalidArgument {
		t.Errorf("nil request: %v", err)
	}
}

func TestCheckDelivery(t *testing.T) {
	svc := newService(t)
	tests := []struct {
		name    string
		storeID int64
		dest    geo.Point
		want    bool
		version int64
	}{
		{"inside the zone of store 1", 1, geo.Offset(center, 300, -300), true, 1},
		{"outside the zone of store 1", 1, geo.Offset(center, 800, 0), false, 1},
		// 同一个地址，门店 2 的范围更大，送得到。
		{"same address, store 2 delivers", 2, geo.Offset(center, 800, 0), true, 2},
		{"on the corner of the zone counts as inside", 1, geo.Offset(center, 500, 500), true, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := svc.CheckDelivery(t.Context(), &locationv1.CheckDeliveryRequest{StoreId: tt.storeID, Destination: pb(tt.dest)})
			if err != nil {
				t.Fatal(err)
			}
			if res.GetDeliverable() != tt.want || res.GetZoneVersion() != tt.version {
				t.Errorf("deliverable=%v version=%d, want %v and %d", res.GetDeliverable(), res.GetZoneVersion(), tt.want, tt.version)
			}
			// 门店所属的商家跟着答复回去（门店 1 属于商家 11，门店 2 属于 22），在不在范围里都带。
			if want := tt.storeID * 11; res.GetMerchantId() != want {
				t.Errorf("merchant_id = %d, want %d", res.GetMerchantId(), want)
			}
		})
	}
}

func TestCheckDeliveryErrors(t *testing.T) {
	svc := newService(t)
	tests := []struct {
		name   string
		req    *locationv1.CheckDeliveryRequest
		code   codes.Code
		reason string
	}{
		// 门店存在但没有配送范围，和门店不存在是同一个答案：这个接口只认配送范围。
		{"store without a zone", &locationv1.CheckDeliveryRequest{StoreId: 3, Destination: pb(center)}, codes.NotFound, errx.ReasonStoreNotFound},
		{"unknown store", &locationv1.CheckDeliveryRequest{StoreId: 999, Destination: pb(center)}, codes.NotFound, errx.ReasonStoreNotFound},
		{"zero store id", &locationv1.CheckDeliveryRequest{Destination: pb(center)}, codes.InvalidArgument, errx.ReasonInvalidArgument},
		{"negative store id", &locationv1.CheckDeliveryRequest{StoreId: -1, Destination: pb(center)}, codes.InvalidArgument, errx.ReasonInvalidArgument},
		{"no destination", &locationv1.CheckDeliveryRequest{StoreId: 1}, codes.InvalidArgument, errx.ReasonInvalidArgument},
		{"invalid destination", &locationv1.CheckDeliveryRequest{StoreId: 1, Destination: &locationv1.Point{Lat: 100, Lng: 0}}, codes.InvalidArgument, errx.ReasonInvalidArgument},
		{"nil request", nil, codes.InvalidArgument, errx.ReasonInvalidArgument},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := svc.CheckDelivery(t.Context(), tt.req)
			if errx.Code(err) != tt.code || !errx.Is(err, tt.reason) {
				t.Errorf("err = %v, want %v reason=%s", err, tt.code, tt.reason)
			}
		})
	}
}
