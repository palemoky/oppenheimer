// Package opsmap 是运维看的骑手地图（ADR-0085）：一个页面加五个只读的接口，挂在 location 的管理端口上
// （和 /healthz、/degrade 同一个端口，不经过入口，不在对外的接口规范里）。
//
//	GET /ops/map            页面（Leaflet 画在 OpenStreetMap 的底图上）
//	GET /ops/map/config     城市的列表、底图的地址
//	GET /ops/map/extent     一个城市的骑手在哪一块，打开时定位用
//	GET /ops/map/riders     一个城市在当前视野里的骑手：多的时候是每个格子的计数，少的时候是逐个的骑手
//	GET /ops/map/stores     视野里的门店和各自的配送范围，太多时只说太多
//	GET /ops/map/dispatches 视野里在途的派单，带骑手现在的位置
//
// 骑手来自 Redis，门店和派单来自 MySQL，配送范围来自进程内存。每个图层一个接口，一个依赖坏了只少一个图层。
//
// 页面和 Leaflet 都编在二进制里，打开它只需要能连到管理端口；底图的瓦片由浏览器自己去取。
package opsmap

import (
	"context"
	"embed"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/palemoky/oppenheimer/services/location/internal/dispatch"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/leaflet"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
	"github.com/palemoky/oppenheimer/services/location/internal/service"
	"github.com/palemoky/oppenheimer/services/location/internal/store"
)

const (
	// DefaultTileURL 是 OpenStreetMap 官方的瓦片服务器。它的使用条款只允许轻量的使用，并且要求底图的地址
	// 不改代码就能换，所以这里是默认值，用 OPS_MAP_TILE_URL 换成镜像或者自己托管的瓦片。
	DefaultTileURL = "https://tile.openstreetmap.org/{z}/{x}/{y}.png"
	// DefaultTileAttribution 是 OpenStreetMap 要求的署名，页面右下角一直显示。
	DefaultTileAttribution = `&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors`

	// maxCells 是一次最多数多少个格子。每个格子是一条 ZCOUNT，这个数就是一次刷新给 Redis 的命令数的上限；
	// 实际的格子数在它的一半到它之间，在一屏地图上大约是四五十像素见方。
	maxCells = 600
	// maxPoints 是视野里的骑手不超过多少名时逐个画出来。再多的话点会叠在一起看不清，而且每个点都要取成员。
	maxPoints = 2000

	// maxStores 是视野里的门店不超过多少家时才画。商圈里一屏能有上万家，画出来是一片色块；
	// 每家还带着配送范围的顶点，响应的大小也靠它封顶。
	maxStores = 500
	// maxDispatches 是一次最多画多少条在途的派单。
	maxDispatches = 500

	// dbTimeout 是一次刷新读 MySQL 的时限。这个连接池也是查附近的门店和派单在用的，给人看的页面不能长时间占着一条连接。
	dbTimeout = time.Second
)

// Riders 是这个包对位置索引的全部要求，由 service.Riders 实现。
type Riders interface {
	Cities() []int32
	View(ctx context.Context, cityID int32, box geo.Box, maxCells, maxPoints int) (rider.View, error)
	Extent(ctx context.Context, cityID int32) (geo.Box, bool, error)
	PeekMany(ctx context.Context, cityID int32, riderIDs []int64) (map[int64]rider.Located, error)
}

// Stores 按视野查门店，由 store.DB 实现。
type Stores interface {
	StoresInBox(ctx context.Context, cityID int32, box geo.Box, limit int) ([]store.Store, error)
}

// Zones 给出门店的配送范围，由 zone.Cache 实现。它在内存里，不做 I/O。
type Zones interface {
	Vertices(storeID int64) []geo.Point
}

// Dispatches 按视野查在途的派单，由 dispatch.Store 实现。
type Dispatches interface {
	UnderwayInBox(ctx context.Context, cityID int32, box geo.Box, limit int) ([]*dispatch.Dispatch, error)
}

// Config 是 Register 的参数。
type Config struct {
	Riders     Riders
	Stores     Stores
	Zones      Zones
	Dispatches Dispatches
	// TileURL、TileAttribution 是底图的地址模板和署名，空着用默认值。
	TileURL         string
	TileAttribution string
	Logger          *slog.Logger
}

//go:embed index.html
var files embed.FS

type handler struct {
	riders     Riders
	stores     Stores
	zones      Zones
	dispatches Dispatches
	config     configResponse
	logger     *slog.Logger
}

// Register 把页面和接口登记到管理端口的路由上。
func Register(mux *http.ServeMux, cfg Config) error {
	page, err := files.ReadFile("index.html")
	if err != nil {
		return fmt.Errorf("opsmap: page: %w", err)
	}
	h := &handler{
		riders:     cfg.Riders,
		stores:     cfg.Stores,
		zones:      cfg.Zones,
		dispatches: cfg.Dispatches,
		config: configResponse{
			TileURL:         cfg.TileURL,
			TileAttribution: cfg.TileAttribution,
		},
		logger: cfg.Logger,
	}
	if h.config.TileURL == "" {
		h.config.TileURL = DefaultTileURL
	}
	if h.config.TileAttribution == "" {
		h.config.TileAttribution = DefaultTileAttribution
	}
	if h.logger == nil {
		h.logger = slog.Default()
	}
	mux.HandleFunc("GET /ops/map", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		// 页面跟着二进制走，不让浏览器留着旧的。
		w.Header().Set("Cache-Control", "no-cache")
		// 写响应失败说明客户端已断开，没有可做的补救。
		_, _ = w.Write(page)
	})
	mux.Handle("GET /ops/map/static/", http.StripPrefix("/ops/map/static/", http.FileServerFS(leaflet.FS())))
	mux.HandleFunc("GET /ops/map/config", h.getConfig)
	mux.HandleFunc("GET /ops/map/extent", h.getExtent)
	mux.HandleFunc("GET /ops/map/riders", h.getRiders)
	mux.HandleFunc("GET /ops/map/stores", h.getStores)
	mux.HandleFunc("GET /ops/map/dispatches", h.getDispatches)
	return nil
}

type configResponse struct {
	Cities          []int32 `json:"cities"`
	TileURL         string  `json:"tile_url"`
	TileAttribution string  `json:"tile_attribution"`
}

type boxJSON struct {
	South float64 `json:"south"`
	West  float64 `json:"west"`
	North float64 `json:"north"`
	East  float64 `json:"east"`
}

func boxOf(b geo.Box) boxJSON {
	return boxJSON{South: b.MinLat, West: b.MinLng, North: b.MaxLat, East: b.MaxLng}
}

type extentResponse struct {
	City int32 `json:"city"`
	// Found 为 false 表示索引里现在没有这个城市的骑手，Box 没有意义。
	Found bool    `json:"found"`
	Box   boxJSON `json:"box"`
}

type cellJSON struct {
	boxJSON

	Count int64 `json:"count"`
}

type riderJSON struct {
	// 64 位的号写成字符串：JavaScript 的数只有 53 位是精确的（对外的接口也是这么做的）。
	ID     int64   `json:"id,string"`
	Lat    float64 `json:"lat"`
	Lng    float64 `json:"lng"`
	SeenMs int64   `json:"seen_ms"`
	Busy   bool    `json:"busy"`
}

type ridersResponse struct {
	City int32 `json:"city"`
	// Mode 是 "cells" 或者 "riders"，对应下面哪一个数组有内容。
	Mode   string      `json:"mode"`
	Total  int64       `json:"total"`
	AsOfMs int64       `json:"as_of_ms"`
	Bits   int         `json:"bits"`
	Cells  []cellJSON  `json:"cells"`
	Riders []riderJSON `json:"riders"`
}

type storeJSON struct {
	ID  int64   `json:"id,string"`
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
	// Zone 是配送范围的顶点 [纬度, 经度]，首尾不重复；没有配送范围时是空的。
	// 用数组不用对象：五百家门店几千个顶点，字段名会占掉响应的一半。Leaflet 收的也是这个形状。
	Zone [][2]float64 `json:"zone"`
}

type storesResponse struct {
	City int32 `json:"city"`
	// Truncated 表示视野里的门店超过 maxStores 家，这时 Stores 是空的：只画其中随便的五百家会让人以为别处没有门店。
	Truncated bool        `json:"truncated"`
	Stores    []storeJSON `json:"stores"`
}

type pointJSON struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

type riderAtJSON struct {
	pointJSON

	SeenMs int64 `json:"seen_ms"`
}

// dispatchJSON 是地图上的一条派单。不带 user_id：看“这一单送到哪了”用不着知道是谁下的。
type dispatchJSON struct {
	OrderID int64 `json:"order_id,string"`
	// Status 是 "offered" 或者 "accepted"。
	Status  string    `json:"status"`
	Store   pointJSON `json:"store"`
	Dest    pointJSON `json:"dest"`
	RiderID int64     `json:"rider_id,string"`
	// Rider 是骑手现在的位置，不在线或者位置索引不可用时没有这个字段。
	Rider *riderAtJSON `json:"rider,omitzero"`
}

type dispatchesResponse struct {
	City int32 `json:"city"`
	// Truncated 表示还有没列出来的。和门店不一样，这时照样给前 maxDispatches 条：派单多的时候更要看。
	Truncated bool `json:"truncated"`
	// RidersAvailable 为 false 表示骑手的位置这一次没读到（降级或者出错），和“骑手不在线”区分开。
	RidersAvailable bool           `json:"riders_available"`
	Dispatches      []dispatchJSON `json:"dispatches"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func (h *handler) getConfig(w http.ResponseWriter, _ *http.Request) {
	cfg := h.config
	cfg.Cities = h.riders.Cities()
	writeJSON(w, http.StatusOK, cfg)
}

func (h *handler) getExtent(w http.ResponseWriter, r *http.Request) {
	city, err := cityOf(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}
	box, found, err := h.riders.Extent(r.Context(), city)
	if err != nil {
		h.fail(w, r, "extent", err)
		return
	}
	writeJSON(w, http.StatusOK, extentResponse{City: city, Found: found, Box: boxOf(box)})
}

func (h *handler) getRiders(w http.ResponseWriter, r *http.Request) {
	city, box, err := viewportOf(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}
	v, err := h.riders.View(r.Context(), city, box, maxCells, maxPoints)
	if err != nil {
		h.fail(w, r, "riders", err)
		return
	}
	out := ridersResponse{City: city, Mode: "cells", Total: v.Total, AsOfMs: v.AsOf.UnixMilli(), Bits: v.Bits}
	if v.Detailed {
		out.Mode = "riders"
		out.Riders = make([]riderJSON, len(v.Riders))
		for i, p := range v.Riders {
			out.Riders[i] = riderJSON{ID: p.RiderID, Lat: p.Pos.Lat, Lng: p.Pos.Lng, SeenMs: p.ReportedAt.UnixMilli(), Busy: p.Busy}
		}
	} else {
		out.Cells = make([]cellJSON, len(v.Cells))
		for i, c := range v.Cells {
			out.Cells[i] = cellJSON{boxJSON: boxOf(c.Box), Count: c.Count}
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *handler) getStores(w http.ResponseWriter, r *http.Request) {
	city, box, ok := h.layerViewport(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), dbTimeout)
	defer cancel()
	// 多要一家，用来分辨“正好 maxStores 家”和“还有更多”。
	stores, err := h.stores.StoresInBox(ctx, city, box, maxStores+1)
	if err != nil {
		h.failDB(w, r, "stores", err)
		return
	}
	out := storesResponse{City: city}
	if len(stores) > maxStores {
		out.Truncated = true
		writeJSON(w, http.StatusOK, out)
		return
	}
	out.Stores = make([]storeJSON, len(stores))
	for i, s := range stores {
		vertices := h.zones.Vertices(s.ID)
		zone := make([][2]float64, len(vertices))
		for j, v := range vertices {
			zone[j] = [2]float64{v.Lat, v.Lng}
		}
		out.Stores[i] = storeJSON{ID: s.ID, Lat: s.Pos.Lat, Lng: s.Pos.Lng, Zone: zone}
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *handler) getDispatches(w http.ResponseWriter, r *http.Request) {
	city, box, ok := h.layerViewport(w, r)
	if !ok {
		return
	}
	found, err := h.underway(r.Context(), city, box)
	if err != nil {
		h.failDB(w, r, "dispatches", err)
		return
	}
	out := dispatchesResponse{City: city, RidersAvailable: true}
	if len(found) > maxDispatches {
		out.Truncated = true
		found = found[:maxDispatches]
	}

	riderIDs := make([]int64, len(found))
	for i, d := range found {
		riderIDs[i] = d.RiderID
	}
	var located map[int64]rider.Located
	if len(riderIDs) > 0 {
		located, err = h.riders.PeekMany(r.Context(), city, riderIDs)
	}
	switch {
	case err == nil:
	case r.Context().Err() != nil:
		// 浏览器自己取消了，没有人在等答复。
		return
	default:
		// 派单的事实在 MySQL，已经读到了。位置是可选的，读不到就只画门店和收货点。
		out.RidersAvailable = false
		if !service.ErrDegraded(err) {
			h.logger.WarnContext(r.Context(), "ops map read failed", "op", "dispatch riders", "error", err)
		}
	}

	out.Dispatches = make([]dispatchJSON, len(found))
	for i, d := range found {
		out.Dispatches[i] = dispatchJSON{
			OrderID: d.OrderID,
			Status:  d.Status.String(),
			Store:   pointJSON{Lat: d.StoreLat, Lng: d.StoreLng},
			Dest:    pointJSON{Lat: d.DestLat, Lng: d.DestLng},
			RiderID: d.RiderID,
		}
		if l, online := located[d.RiderID]; online {
			out.Dispatches[i].Rider = &riderAtJSON{
				Lat: l.Pos.Lat, Lng: l.Pos.Lng,
				SeenMs: l.ReportedAt.UnixMilli(),
			}
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// underway 读视野里在途的派单，多要一条用来判断有没有截断。时限只管 MySQL 这一段，骑手的位置另有自己的时限。
func (h *handler) underway(ctx context.Context, city int32, box geo.Box) ([]*dispatch.Dispatch, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	return h.dispatches.UnderwayInBox(ctx, city, box, maxDispatches+1)
}

// layerViewport 读出并核对门店、派单两个图层的参数，不能用时已经写好了错误的响应，ok 为 false。
// 骑手的图层不走这里：城市和矩形由位置索引那一侧核对。
func (h *handler) layerViewport(w http.ResponseWriter, r *http.Request) (city int32, box geo.Box, ok bool) {
	city, box, err := viewportOf(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return 0, geo.Box{}, false
	}
	if !slices.Contains(h.riders.Cities(), city) {
		h.fail(w, r, "viewport", fmt.Errorf("%w: %d", service.ErrUnknownCity, city))
		return 0, geo.Box{}, false
	}
	sw, ne := geo.Point{Lat: box.MinLat, Lng: box.MinLng}, geo.Point{Lat: box.MaxLat, Lng: box.MaxLng}
	// ParseFloat 认得 "NaN" 和 "Inf"，Valid 把它们也挡掉。
	if !sw.Valid() || !ne.Valid() || box.MinLat > box.MaxLat || box.MinLng > box.MaxLng {
		h.fail(w, r, "viewport", fmt.Errorf("%w: %+v", rider.ErrBadBox, box))
		return 0, geo.Box{}, false
	}
	return city, box, true
}

// failDB 答一次 MySQL 读失败。和位置索引出错时的 502 不同，这里固定是 503：过一会儿再刷新就好。
func (h *handler) failDB(w http.ResponseWriter, r *http.Request, op string, err error) {
	if r.Context().Err() != nil {
		// 同 fail：浏览器自己取消了。dbTimeout 到期时外面的 ctx 还是好的，不会走到这里。
		return
	}
	h.logger.WarnContext(r.Context(), "ops map read failed", "op", op, "error", err)
	writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "reading " + op + " from the database failed: " + err.Error()})
}

// fail 把读位置索引的错误翻译成状态码。
func (h *handler) fail(w http.ResponseWriter, r *http.Request, op string, err error) {
	switch {
	case errors.Is(err, service.ErrUnknownCity):
		writeJSON(w, http.StatusNotFound, errorResponse{Error: err.Error()})
	case errors.Is(err, rider.ErrBadBox):
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
	case service.ErrDegraded(err):
		// 开关关着或者熔断器开着：页面上照实显示，不是地图的故障。
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "rider location index is degraded (switch off or breaker open)"})
	case r.Context().Err() != nil:
		// 浏览器自己取消了（视野变了，上一次的请求不要了）。没有人在等答复，也不值得记日志。
	default:
		h.logger.WarnContext(r.Context(), "ops map read failed", "op", op, "error", err)
		writeJSON(w, http.StatusBadGateway, errorResponse{Error: "reading the rider location index failed: " + err.Error()})
	}
}

func cityOf(r *http.Request) (int32, error) {
	n, err := strconv.ParseInt(r.URL.Query().Get("city"), 10, 32)
	if err != nil {
		return 0, errors.New("city must be an integer")
	}
	return int32(n), nil
}

// viewportOf 读出城市和视野的四个边，只核对它们是数。
func viewportOf(r *http.Request) (city int32, box geo.Box, err error) {
	if city, err = cityOf(r); err != nil {
		return 0, geo.Box{}, err
	}
	for name, dst := range map[string]*float64{
		"south": &box.MinLat, "west": &box.MinLng, "north": &box.MaxLat, "east": &box.MaxLng,
	} {
		if *dst, err = strconv.ParseFloat(r.URL.Query().Get(name), 64); err != nil {
			return 0, geo.Box{}, errors.New(name + " must be a number")
		}
	}
	return city, box, nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	// 写响应失败说明客户端已断开，没有可做的补救。
	_ = json.MarshalWrite(w, v)
}
