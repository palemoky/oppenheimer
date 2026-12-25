package opsmap_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/opsmap"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
	"github.com/palemoky/oppenheimer/services/location/internal/service"
)

// fakeRiders 记下最后一次被问的参数，答固定的结果。
type fakeRiders struct {
	view   rider.View
	extent geo.Box
	found  bool
	err    error

	city      int32
	box       geo.Box
	maxCells  int
	maxPoints int
}

func (f *fakeRiders) Cities() []int32 { return []int32{1, 7} }

func (f *fakeRiders) View(_ context.Context, cityID int32, box geo.Box, maxCells, maxPoints int) (rider.View, error) {
	f.city, f.box, f.maxCells, f.maxPoints = cityID, box, maxCells, maxPoints
	return f.view, f.err
}

func (f *fakeRiders) Extent(_ context.Context, cityID int32) (geo.Box, bool, error) {
	f.city = cityID
	return f.extent, f.found, f.err
}

func serve(t *testing.T, riders opsmap.Riders, cfg opsmap.Config) *httptest.Server {
	t.Helper()
	cfg.Riders = riders
	cfg.Logger = slog.New(slog.DiscardHandler)
	mux := http.NewServeMux()
	if err := opsmap.Register(mux, cfg); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(mux)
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
