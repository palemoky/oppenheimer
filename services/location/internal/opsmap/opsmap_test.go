package opsmap_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/services/location/internal/dispatch"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/opsmap"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
	"github.com/palemoky/oppenheimer/services/location/internal/service"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

// fakeRiders 记下最后一次被问的参数，答固定的结果。
type fakeRiders struct {
	view   rider.View
	extent geo.Box
	found  bool
	// located 是 PeekMany 的结果。
	located map[int64]rider.Located
	err     error

	city      int32
	box       geo.Box
	maxCells  int
	maxPoints int
	asked     []int64
}

// fakeDB 顶替门店表、派单表和配送范围的缓存，记下最后一次被问的参数。
type fakeDB struct {
	stores     []store.Store
	zones      map[int64][]geo.Point
	dispatches []*dispatch.Dispatch
	err        error
	// block 为 true 时一直不答，直到 ctx 到期。
	block bool

	city int32
	box  geo.Box
}

func (f *fakeDB) call(ctx context.Context, cityID int32, box geo.Box) error {
	f.city, f.box = cityID, box
	if f.block {
		<-ctx.Done()
		return ctx.Err()
	}
	return f.err
}

func (f *fakeDB) StoresInBox(ctx context.Context, cityID int32, box geo.Box, limit int) ([]store.Store, error) {
	if err := f.call(ctx, cityID, box); err != nil {
		return nil, err
	}
	return f.stores[:min(limit, len(f.stores))], nil
}

func (f *fakeDB) UnderwayInBox(ctx context.Context, cityID int32, box geo.Box, limit int) ([]*dispatch.Dispatch, error) {
	if err := f.call(ctx, cityID, box); err != nil {
		return nil, err
	}
	return f.dispatches[:min(limit, len(f.dispatches))], nil
}

func (f *fakeDB) Vertices(storeID int64) []geo.Point { return f.zones[storeID] }

func (f *fakeRiders) Cities() []int32 { return []int32{1, 7} }

func (f *fakeRiders) View(_ context.Context, cityID int32, box geo.Box, maxCells, maxPoints int) (rider.View, error) {
	f.city, f.box, f.maxCells, f.maxPoints = cityID, box, maxCells, maxPoints
	return f.view, f.err
}

func (f *fakeRiders) PeekMany(_ context.Context, cityID int32, riderIDs []int64) (map[int64]rider.Located, error) {
	f.city, f.asked = cityID, riderIDs
	return f.located, f.err
}

func (f *fakeRiders) Extent(_ context.Context, cityID int32) (geo.Box, bool, error) {
	f.city = cityID
	return f.extent, f.found, f.err
}

func serve(t *testing.T, riders opsmap.Riders, cfg opsmap.Config) *httptest.Server {
	t.Helper()
	return serveDB(t, riders, &fakeDB{}, cfg)
}

func newMux(t *testing.T, riders opsmap.Riders, db *fakeDB, cfg opsmap.Config) *http.ServeMux {
	t.Helper()
	cfg.Riders, cfg.Stores, cfg.Zones, cfg.Dispatches = riders, db, db, db
	cfg.Logger = slog.New(slog.DiscardHandler)
	mux := http.NewServeMux()
	if err := opsmap.Register(mux, cfg); err != nil {
		t.Fatal(err)
	}
	return mux
}

func serveDB(t *testing.T, riders opsmap.Riders, db *fakeDB, cfg opsmap.Config) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(newMux(t, riders, db, cfg))
	t.Cleanup(srv.Close)
	return srv
}

func get(t *testing.T, srv *httptest.Server, path string) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, res.Header, string(body)
}

func TestPageAndStaticFilesAreServedFromTheBinary(t *testing.T) {
	srv := serve(t, &fakeRiders{}, opsmap.Config{})
	code, header, body := get(t, srv, "/ops/map")
	if code != http.StatusOK || !strings.HasPrefix(header.Get("Content-Type"), "text/html") || !strings.Contains(body, "/ops/map/static/leaflet.js") {
		t.Errorf("page: %d %q, %d bytes", code, header.Get("Content-Type"), len(body))
	}
	for path, want := range map[string]string{
		"/ops/map/static/leaflet.js":  "Leaflet 1.9.4",
		"/ops/map/static/leaflet.css": ".leaflet-pane",
	} {
		code, _, body := get(t, srv, path)
		if code != http.StatusOK || !strings.Contains(body, want) {
			t.Errorf("%s: %d, %d bytes, want it to contain %q", path, code, len(body), want)
		}
	}
	// 只读：别的方法不接。
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/ops/map/riders", nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST /ops/map/riders: %d, want 405", res.StatusCode)
	}
}

func TestConfigListsCitiesAndTheTileSource(t *testing.T) {
	type config struct {
		Cities          []int32 `json:"cities"`
		TileURL         string  `json:"tile_url"`
		TileAttribution string  `json:"tile_attribution"`
	}
	read := func(cfg opsmap.Config) config {
		code, _, body := get(t, serve(t, &fakeRiders{}, cfg), "/ops/map/config")
		var got config
		if err := json.Unmarshal([]byte(body), &got); err != nil || code != http.StatusOK {
			t.Fatalf("config: %d %s: %v", code, body, err)
		}
		return got
	}
	got := read(opsmap.Config{})
	if len(got.Cities) != 2 || got.TileURL != opsmap.DefaultTileURL || !strings.Contains(got.TileAttribution, "OpenStreetMap") {
		t.Errorf("defaults: %+v", got)
	}
	got = read(opsmap.Config{TileURL: "http://tiles.internal/{z}/{x}/{y}.png", TileAttribution: "ours"})
	if got.TileURL != "http://tiles.internal/{z}/{x}/{y}.png" || got.TileAttribution != "ours" {
		t.Errorf("overridden: %+v", got)
	}
}

func TestRidersAnswersCellsOrRiders(t *testing.T) {
	asOf := time.UnixMilli(1_800_000_000_000)
	f := &fakeRiders{view: rider.View{
		AsOf: asOf, Bits: 27, Total: 12345,
		Cells: []rider.Cell{{Box: geo.Box{MinLat: 31, MaxLat: 31.5, MinLng: 121, MaxLng: 121.5}, Count: 12345}},
	}}
	srv := serve(t, f, opsmap.Config{})
	code, _, body := get(t, srv, "/ops/map/riders?city=7&south=30.5&west=120.25&north=32&east=122.75")
	want := `{"city":7,"mode":"cells","total":12345,"as_of_ms":1800000000000,"bits":27,` +
		`"cells":[{"south":31,"west":121,"north":31.5,"east":121.5,"count":12345}],"riders":[]}`
	if code != http.StatusOK || body != want {
		t.Errorf("cells: %d\n got %s\nwant %s", code, body, want)
	}
	if f.city != 7 || f.box != (geo.Box{MinLat: 30.5, MaxLat: 32, MinLng: 120.25, MaxLng: 122.75}) || f.maxCells < 100 || f.maxPoints < 100 {
		t.Errorf("View was asked for city %d box %+v, %d cells, %d points", f.city, f.box, f.maxCells, f.maxPoints)
	}

	// 骑手号超过 2^53 也要原样到浏览器，所以是字符串。
	f.view = rider.View{AsOf: asOf, Bits: 40, Detailed: true, Total: 1, Riders: []rider.Position{
		{RiderID: 9007199254740993, Pos: geo.Point{Lat: 31.25, Lng: 121.5}, ReportedAt: asOf.Add(-3 * time.Second), Busy: true},
	}}
	code, _, body = get(t, srv, "/ops/map/riders?city=1&south=31&west=121&north=32&east=122")
	want = `{"city":1,"mode":"riders","total":1,"as_of_ms":1800000000000,"bits":40,"cells":[],` +
		`"riders":[{"id":"9007199254740993","lat":31.25,"lng":121.5,"seen_ms":1799999997000,"busy":true}]}`
	if code != http.StatusOK || body != want {
		t.Errorf("riders: %d\n got %s\nwant %s", code, body, want)
	}
}

func TestExtent(t *testing.T) {
	f := &fakeRiders{extent: geo.Box{MinLat: 31, MaxLat: 31.5, MinLng: 121, MaxLng: 121.75}, found: true}
	srv := serve(t, f, opsmap.Config{})
	code, _, body := get(t, srv, "/ops/map/extent?city=7")
	want := `{"city":7,"found":true,"box":{"south":31,"west":121,"north":31.5,"east":121.75}}`
	if code != http.StatusOK || body != want || f.city != 7 {
		t.Errorf("extent: %d\n got %s\nwant %s", code, body, want)
	}
	f.found = false
	if code, _, body := get(t, srv, "/ops/map/extent?city=7"); code != http.StatusOK || !strings.Contains(body, `"found":false`) {
		t.Errorf("no riders: %d %s", code, body)
	}
}

func TestErrorsMapToStatusCodes(t *testing.T) {
	// 降级的错误从真的 Riders 里拿：开关关着的时候它返回的就是那个错误。
	degraded := degradedErr(t)
	box := "&south=31&west=121&north=32&east=122"
	for _, tc := range []struct {
		name string
		path string
		err  error
		want int
	}{
		{"city missing", "/ops/map/riders?south=31&west=121&north=32&east=122", nil, http.StatusBadRequest},
		{"city not a number", "/ops/map/extent?city=abc", nil, http.StatusBadRequest},
		{"edge missing", "/ops/map/riders?city=1&south=31&west=121&north=32", nil, http.StatusBadRequest},
		{"edge not a number", "/ops/map/riders?city=1&south=x&west=121&north=32&east=122", nil, http.StatusBadRequest},
		{"bad box", "/ops/map/riders?city=1" + box, rider.ErrBadBox, http.StatusBadRequest},
		{"unknown city", "/ops/map/riders?city=9" + box, service.ErrUnknownCity, http.StatusNotFound},
		{"unknown city extent", "/ops/map/extent?city=9", service.ErrUnknownCity, http.StatusNotFound},
		{"degraded", "/ops/map/riders?city=1" + box, degraded, http.StatusServiceUnavailable},
		{"redis failed", "/ops/map/extent?city=1", errors.New("i/o timeout"), http.StatusBadGateway},
	} {
		srv := serve(t, &fakeRiders{err: tc.err}, opsmap.Config{})
		code, header, body := get(t, srv, tc.path)
		if code != tc.want || !strings.Contains(body, `"error":"`) || header.Get("Content-Type") != "application/json" {
			t.Errorf("%s: %d %s, want %d with an error body", tc.name, code, body, tc.want)
		}
	}
}

// degradedErr 返回位置索引降级时 service.Riders 给出的那个错误。
func degradedErr(t *testing.T) error {
	t.Helper()
	switches := degrade.New("location", slog.New(slog.DiscardHandler))
	riders := service.NewRiders(service.RidersConfig{Cities: []int32{1}, Switches: switches, Logger: slog.New(slog.DiscardHandler)})
	if err := switches.SetMode(service.SwitchRiderLocation, degrade.ModeOff); err != nil {
		t.Fatal(err)
	}
	_, err := riders.View(t.Context(), 1, geo.Box{}, 1, 1)
	if !service.ErrDegraded(err) {
		t.Fatalf("View with the switch off: %v, want the degraded error", err)
	}
	return err
}

const viewport = "south=31&west=121&north=32&east=122"

func TestStoresCarryTheirZones(t *testing.T) {
	db := &fakeDB{
		stores: []store.Store{
			{ID: 9007199254740993, MerchantID: 5, CityID: 7, Pos: geo.Point{Lat: 31.25, Lng: 121.5}},
			{ID: 2, MerchantID: 5, CityID: 7, Pos: geo.Point{Lat: 31.5, Lng: 121.25}},
		},
		zones: map[int64][]geo.Point{9007199254740993: {{Lat: 31, Lng: 121}, {Lat: 31, Lng: 122}, {Lat: 32, Lng: 121.5}}},
	}
	code, _, body := get(t, serveDB(t, &fakeRiders{}, db, opsmap.Config{}), "/ops/map/stores?city=7&"+viewport)
	want := `{"city":7,"truncated":false,"stores":[` +
		`{"id":"9007199254740993","lat":31.25,"lng":121.5,"zone":[[31,121],[31,122],[32,121.5]]},` +
		`{"id":"2","lat":31.5,"lng":121.25,"zone":[]}]}`
	if code != http.StatusOK || body != want {
		t.Errorf("stores: %d\n got %s\nwant %s", code, body, want)
	}
	if db.city != 7 || db.box != (geo.Box{MinLat: 31, MaxLat: 32, MinLng: 121, MaxLng: 122}) {
		t.Errorf("asked for city %d box %+v", db.city, db.box)
	}
}

// 正好 500 家照画，多一家就一家都不给，只说太多。
func TestTooManyStoresAreNotListed(t *testing.T) {
	db := &fakeDB{stores: make([]store.Store, 500)}
	srv := serveDB(t, &fakeRiders{}, db, opsmap.Config{})
	if code, _, body := get(t, srv, "/ops/map/stores?city=1&"+viewport); code != http.StatusOK ||
		!strings.Contains(body, `"truncated":false`) || strings.Count(body, `"id"`) != 500 {
		t.Errorf("500 stores: %d, %d listed", code, strings.Count(body, `"id"`))
	}
	db.stores = make([]store.Store, 501)
	want := `{"city":1,"truncated":true,"stores":[]}`
	if code, _, body := get(t, srv, "/ops/map/stores?city=1&"+viewport); code != http.StatusOK || body != want {
		t.Errorf("501 stores: %d %.200s, want %s", code, body, want)
	}
}

func underway() []*dispatch.Dispatch {
	return []*dispatch.Dispatch{
		{
			OrderID: 9007199254740993, UserID: 4242, StoreID: 9, CityID: 1, Status: dispatch.StatusAccepted, RiderID: 11,
			StoreLat: 31.25, StoreLng: 121.5, DestLat: 31.5, DestLng: 121.75,
		},
		{
			OrderID: 2, UserID: 4242, StoreID: 9, CityID: 1, Status: dispatch.StatusOffered, RiderID: 12,
			StoreLat: 31.25, StoreLng: 121.5, DestLat: 31, DestLng: 121,
		},
	}
}

func TestDispatchesCarryTheRidersPosition(t *testing.T) {
	riders := &fakeRiders{located: map[int64]rider.Located{
		11: {Pos: geo.Point{Lat: 31.375, Lng: 121.625}, ReportedAt: time.UnixMilli(1_800_000_000_000)},
	}}
	code, _, body := get(t, serveDB(t, riders, &fakeDB{dispatches: underway()}, opsmap.Config{}), "/ops/map/dispatches?city=1&"+viewport)
	// 骑手 12 不在线：没有 rider 字段。响应里没有 user_id。
	want := `{"city":1,"truncated":false,"riders_available":true,"dispatches":[` +
		`{"order_id":"9007199254740993","status":"accepted","store":{"lat":31.25,"lng":121.5},"dest":{"lat":31.5,"lng":121.75},` +
		`"rider_id":"11","rider":{"lat":31.375,"lng":121.625,"seen_ms":1800000000000}},` +
		`{"order_id":"2","status":"offered","store":{"lat":31.25,"lng":121.5},"dest":{"lat":31,"lng":121},"rider_id":"12"}]}`
	if code != http.StatusOK || body != want {
		t.Errorf("dispatches: %d\n got %s\nwant %s", code, body, want)
	}
	if riders.city != 1 || !slices.Equal(riders.asked, []int64{11, 12}) {
		t.Errorf("located riders %v in city %d", riders.asked, riders.city)
	}
}

func TestDispatchesAreCapped(t *testing.T) {
	db := &fakeDB{}
	for i := range 501 {
		db.dispatches = append(db.dispatches, &dispatch.Dispatch{OrderID: int64(i + 1), RiderID: int64(i + 1), Status: dispatch.StatusOffered})
	}
	riders := &fakeRiders{}
	code, _, body := get(t, serveDB(t, riders, db, opsmap.Config{}), "/ops/map/dispatches?city=1&"+viewport)
	if n := strings.Count(body, `"order_id"`); code != http.StatusOK || !strings.Contains(body, `"truncated":true`) || n != 500 || len(riders.asked) != 500 {
		t.Errorf("501 dispatches: %d, %d listed, %d riders located, want 500 and truncated", code, n, len(riders.asked))
	}
}

// 位置索引降级或者出错时派单照样返回，只是没有骑手的位置，并且说明是没读到。
func TestDispatchesWithoutThePositionIndex(t *testing.T) {
	for name, err := range map[string]error{"degraded": degradedErr(t), "redis failed": errors.New("i/o timeout")} {
		srv := serveDB(t, &fakeRiders{err: err}, &fakeDB{dispatches: underway()}, opsmap.Config{})
		code, _, body := get(t, srv, "/ops/map/dispatches?city=1&"+viewport)
		if code != http.StatusOK || !strings.Contains(body, `"riders_available":false`) ||
			strings.Count(body, `"order_id"`) != 2 || strings.Contains(body, `"rider":`) {
			t.Errorf("%s: %d %s", name, code, body)
		}
	}
	// 没有派单时不去读位置索引，也就谈不上读不到。
	riders := &fakeRiders{err: errors.New("must not be called")}
	want := `{"city":1,"truncated":false,"riders_available":true,"dispatches":[]}`
	if code, _, body := get(t, serveDB(t, riders, &fakeDB{}, opsmap.Config{}), "/ops/map/dispatches?city=1&"+viewport); code != http.StatusOK || body != want {
		t.Errorf("no dispatches: %d %s", code, body)
	}
}

func TestLayerErrors(t *testing.T) {
	for _, layer := range []string{"stores", "dispatches"} {
		for _, tc := range []struct {
			name, query string
			err         error
			want        int
		}{
			{"city missing", viewport, nil, http.StatusBadRequest},
			{"edge missing", "city=1&south=31&west=121&north=32", nil, http.StatusBadRequest},
			{"not a number", "city=1&south=NaN&west=121&north=32&east=122", nil, http.StatusBadRequest},
			{"upside down", "city=1&south=32&west=121&north=31&east=122", nil, http.StatusBadRequest},
			{"off the earth", "city=1&south=31&west=121&north=32&east=181", nil, http.StatusBadRequest},
			{"unknown city", "city=9&" + viewport, nil, http.StatusNotFound},
			{"mysql failed", "city=1&" + viewport, errors.New("connection refused"), http.StatusServiceUnavailable},
		} {
			db := &fakeDB{err: tc.err}
			srv := serveDB(t, &fakeRiders{}, db, opsmap.Config{})
			code, header, body := get(t, srv, "/ops/map/"+layer+"?"+tc.query)
			if code != tc.want || !strings.Contains(body, `"error":"`) || header.Get("Content-Type") != "application/json" {
				t.Errorf("%s, %s: %d %s, want %d with an error body", layer, tc.name, code, body, tc.want)
			}
			if tc.err == nil {
				if db.city != 0 {
					t.Errorf("%s, %s: the database was queried", layer, tc.name)
				}
				continue
			}
			// 别的图层照常。
			if code, _, body := get(t, srv, "/ops/map/riders?city=1&"+viewport); code != http.StatusOK {
				t.Errorf("riders while %s fail: %d %s", layer, code, body)
			}
		}
	}
}

// MySQL 挂住时一秒就答 503，不会占着连接一直等。
func TestLayersTimeOut(t *testing.T) {
	for _, layer := range []string{"stores", "dispatches"} {
		synctest.Test(t, func(t *testing.T) {
			mux := newMux(t, &fakeRiders{}, &fakeDB{block: true}, opsmap.Config{})
			rec := httptest.NewRecorder()
			start := time.Now()
			mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/ops/map/"+layer+"?city=1&"+viewport, nil))
			if rec.Code != http.StatusServiceUnavailable || time.Since(start) != time.Second {
				t.Errorf("%s on a hung database: %d after %v", layer, rec.Code, time.Since(start))
			}
		})
	}
}
