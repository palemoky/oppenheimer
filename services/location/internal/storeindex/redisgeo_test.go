package storeindex

import (
	"database/sql"
	"testing"

	"github.com/palemoky/oppenheimer/pkg/testredis"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

func init() {
	factories = append(factories, factory{
		name:      "redis_geo",
		maxAbsLat: RedisGeoMaxAbsLat,
		build: func(t testing.TB, _ *sql.DB, stores []store.Store) Index {
			rdb, prefix := testredis.New(t)
			idx := NewRedisGeo(rdb, prefix)
			if err := idx.Load(t.Context(), stores); err != nil {
				t.Fatal(err)
			}
			return idx
		},
	})
}

func TestRedisInfoRoundTrip(t *testing.T) {
	p := geo.Point{Lat: -33.868820123456789, Lng: 151.209295987654321}
	c, err := decodeRedisInfo(42, encodeRedisInfo(7, p))
	if err != nil {
		t.Fatal(err)
	}
	if c != (Candidate{StoreID: 42, MerchantID: 7, Pos: p}) {
		t.Errorf("round trip: %+v", c)
	}
	if _, err := decodeRedisInfo(42, "short"); err == nil {
		t.Error("short value accepted")
	}
}
