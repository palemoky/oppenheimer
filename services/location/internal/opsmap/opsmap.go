// Package opsmap 是运维看的骑手地图（ADR-0085）：一个页面加三个只读的接口，挂在 location 的管理端口上
// （和 /healthz、/degrade 同一个端口，不经过入口，不在对外的接口规范里）。
//
//	GET /ops/map            页面（Leaflet 画在 OpenStreetMap 的底图上）
//	GET /ops/map/config     城市的列表、底图的地址
//	GET /ops/map/extent     一个城市的骑手在哪一块，打开时定位用
//	GET /ops/map/riders     一个城市在当前视野里的骑手：多的时候是每个格子的计数，少的时候是逐个的骑手
//
// 页面和 Leaflet 都编在二进制里，打开它只需要能连到管理端口；底图的瓦片由浏览器自己去取。
package opsmap

import (
	"context"
	"embed"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
	"github.com/palemoky/oppenheimer/services/location/internal/service"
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
)

// Riders 是这个包对位置索引的全部要求，由 service.Riders 实现。
type Riders interface {
	Cities() []int32
	View(ctx context.Context, cityID int32, box geo.Box, maxCells, maxPoints int) (rider.View, error)
	Extent(ctx context.Context, cityID int32) (geo.Box, bool, error)
}

// Config 是 Register 的参数。
type Config struct {
	Riders Riders
	// TileURL、TileAttribution 是底图的地址模板和署名，空着用默认值。
	TileURL         string
	TileAttribution string
	Logger          *slog.Logger
}

//go:embed index.html static
var files embed.FS

type handler struct {
	riders Riders
	config configResponse
	logger *slog.Logger
}

// Register 把页面和接口登记到管理端口的路由上。
func Register(mux *http.ServeMux, cfg Config) error {
	static, err := fs.Sub(files, "static")
	if err != nil {
		return fmt.Errorf("opsmap: static files: %w", err)
	}
	page, err := files.ReadFile("index.html")
	if err != nil {
		return fmt.Errorf("opsmap: page: %w", err)
	}
	h := &handler{
		riders: cfg.Riders,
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
	mux.Handle("GET /ops/map/static/", http.StripPrefix("/ops/map/static/", http.FileServerFS(static)))
	mux.HandleFunc("GET /ops/map/config", h.getConfig)
	mux.HandleFunc("GET /ops/map/extent", h.getExtent)
	mux.HandleFunc("GET /ops/map/riders", h.getRiders)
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
	city, err := cityOf(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}
	var box geo.Box
	for name, dst := range map[string]*float64{
		"south": &box.MinLat, "west": &box.MinLng, "north": &box.MaxLat, "east": &box.MaxLng,
	} {
		if *dst, err = strconv.ParseFloat(r.URL.Query().Get(name), 64); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: name + " must be a number"})
			return
		}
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

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	// 写响应失败说明客户端已断开，没有可做的补救。
	_ = json.MarshalWrite(w, v)
}
