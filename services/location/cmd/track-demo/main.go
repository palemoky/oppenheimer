// Command track-demo 是“用户看骑手在哪”（ADR-0086）的本机演示：一个页面加一个扮演骑手的小程序。
//
// 它只是 gateway 的一个客户端，不连数据库、不连 Redis，也不部署到集群：
//
//   - 页面（GET /）是用户看的那一面。它调真的用户接口，把门店、收货地址和骑手画在地图上：先每隔几秒查
//     GET /api/v1/orders/{order_id}/delivery，有了派单之后换成推送（GET /api/v1/streams/orders/{order_id}/delivery，
//     SSE，ADR-0087），推送连不上就接着轮询。页面自己不知道骑手在哪，看到的全是接口答的。
//   - 在地图上点一下（POST /demo/orders）会让这个程序替你走一遍前面的流程：找一家能送到那里的门店、下单、付款，
//     然后扮演一名骑手：上线、接单、骑到门店、再骑到收货地址、送达。骑手的每一步也都是调 gateway 的骑手接口。
//   - /api/ 下只转发页面要用的三个只读接口（配送进展的查询和推送、附近的门店）。这个程序听在局域网上，
//     不能变成一个谁都能借来写数据的代理。
//
// 用法（本机，先 make up、make run、make seed，再用 location-seed 灌门店和骑手，见 test/k6/README.md 的 rider 一节）：
//
//	go run ./services/location/cmd/track-demo
//	open http://127.0.0.1:8097/
//
// 一次只跑一单：扮演的骑手只有一名（-rider）。
package main

import (
	"context"
	"embed"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/leaflet"
	"github.com/palemoky/oppenheimer/services/location/internal/opsmap"
)

//go:embed index.html
var files embed.FS

type config struct {
	listen  string
	gateway *url.URL
	// host 不为空时作为请求的 Host 头（经集群的入口时是 api.oppenheimer.test）。
	host string
	// skus 是每个商家拿来下单的 SKU：门店属于哪个商家，就得买那个商家的东西（设计 10b 的 4.3）。
	skus map[int64]int64
	// rider、city 是扮演的那名骑手，要在 location_db 的 riders 表里。
	rider int64
	city  int32
	// center 是页面打开时地图的中心。
	center geo.Point
	// speed 是骑手的速度，米每秒。真的电动车约 8，演示时调快，不然一单要看几分钟。
	speed float64
	// rideM 是希望门店离收货地址多远，米：在能送到的门店里挑距离最接近它的。挑最近的那家往往只有几十米，
	// 骑手一两次上报就到了，页面上看不出他在动。
	rideM float64
	// report 是骑手上报位置的间隔，和真的骑手端一样默认 5 秒。
	report time.Duration
	// poll 是页面轮询配送进展的间隔。
	poll time.Duration
	// acceptDelay 是骑手看到派单之后隔多久才接，留出时间让页面上看得到“等骑手接单”。
	acceptDelay time.Duration
	tileURL     string
	tileAttr    string
}

func parseSKUs(s string) (map[int64]int64, error) {
	out := map[int64]int64{}
	for pair := range strings.SplitSeq(s, ",") {
		m, sku, ok := strings.Cut(strings.TrimSpace(pair), "=")
		if !ok {
			return nil, fmt.Errorf("%q is not merchant=sku", pair)
		}
		mid, err1 := strconv.ParseInt(m, 10, 64)
		sid, err2 := strconv.ParseInt(sku, 10, 64)
		if err1 != nil || err2 != nil || mid <= 0 || sid <= 0 {
			return nil, fmt.Errorf("%q is not merchant=sku", pair)
		}
		out[mid] = sid
	}
	return out, nil
}

func parsePoint(s string) (geo.Point, error) {
	a, b, ok := strings.Cut(s, ",")
	lat, err1 := strconv.ParseFloat(strings.TrimSpace(a), 64)
	lng, err2 := strconv.ParseFloat(strings.TrimSpace(b), 64)
	if !ok || err1 != nil || err2 != nil || lat < -90 || lat > 90 || lng < -180 || lng > 180 {
		return geo.Point{}, fmt.Errorf("%q is not lat,lng", s)
	}
	return geo.Point{Lat: lat, Lng: lng}, nil
}

func loadConfig(args []string) (config, error) {
	fs := flag.NewFlagSet("track-demo", flag.ContinueOnError)
	var (
		cfg     config
		gateway = fs.String("gateway", "http://127.0.0.1:8080", "gateway 的地址")
		skus    = fs.String("skus", "1=1001,2=2001", "每个商家用来下单的 SKU，商家号=SKU，逗号分隔（默认是 make seed 写的那几个）")
		center  = fs.String("at", "31.23,121.47", "页面打开时地图的中心，纬度,经度")
		city    = fs.Int64("city", 1, "扮演的骑手所在的城市")
	)
	// 默认听在所有地址上：演示是给人在别的机器上看的。/api/ 只转发两个只读接口，见包注释。
	fs.StringVar(&cfg.listen, "listen", "0.0.0.0:8097", "页面听的地址")
	fs.StringVar(&cfg.host, "host", "", "请求 gateway 时用的 Host 头（经集群的入口时填 api.oppenheimer.test）")
	fs.Int64Var(&cfg.rider, "rider", 1, "扮演的骑手号，要在 location_db 的 riders 表里")
	fs.Float64Var(&cfg.speed, "speed", 15, "骑手的速度，米每秒")
	fs.Float64Var(&cfg.rideM, "ride", 1000, "希望门店离收货地址多远，米：在能送到的门店里挑最接近这个距离的")
	fs.DurationVar(&cfg.report, "report", 5*time.Second, "骑手上报位置的间隔")
	fs.DurationVar(&cfg.poll, "poll", 5*time.Second, "页面轮询配送进展的间隔")
	fs.DurationVar(&cfg.acceptDelay, "accept-delay", 4*time.Second, "骑手看到派单之后隔多久接")
	fs.StringVar(&cfg.tileURL, "tile-url", opsmap.DefaultTileURL, "底图的地址模板")
	fs.StringVar(&cfg.tileAttr, "tile-attribution", opsmap.DefaultTileAttribution, "底图的署名")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	var err error
	if cfg.gateway, err = url.Parse(*gateway); err != nil || cfg.gateway.Host == "" {
		return config{}, fmt.Errorf("-gateway %q is not a URL", *gateway)
	}
	if cfg.skus, err = parseSKUs(*skus); err != nil {
		return config{}, fmt.Errorf("-skus: %w", err)
	}
	if cfg.center, err = parsePoint(*center); err != nil {
		return config{}, fmt.Errorf("-at: %w", err)
	}
	if *city <= 0 || *city > math.MaxInt32 {
		return config{}, fmt.Errorf("-city %d is out of range", *city)
	}
	cfg.city = int32(*city)
	if cfg.rider <= 0 || cfg.rideM < 0 || cfg.speed <= 0 || cfg.report <= 0 || cfg.poll <= 0 || cfg.acceptDelay < 0 {
		return config{}, errors.New("-rider, -city, -speed, -report and -poll must be positive, -ride and -accept-delay not negative")
	}
	return cfg, nil
}

// pageConfig 是页面启动时取的配置。
type pageConfig struct {
	Center          point  `json:"center"`
	TileURL         string `json:"tile_url"`
	TileAttribution string `json:"tile_attribution"`
	PollMs          int64  `json:"poll_ms"`
	// ViewerUserID 是页面没有订单时查附近的门店用的用户号（接口要求带 X-User-Id）。
	ViewerUserID string `json:"viewer_user_id"`
}

// streamUserParam 是页面订阅推送时带用户号的查询参数。浏览器的 EventSource 不能带自定义的请求头，
// 而 gateway 的身份是接入层填的 X-User-Id；这个程序在这里扮演接入层，把参数换成头再转发。
// 真的接入层是从登录态（cookie、令牌）里得到用户号的，不会让客户端自己报。
const streamUserParam = "user_id"

// proxied 报告 /api/ 下的一个请求能不能转发：只有页面要用的三个只读接口。stream 为 true 表示它是推送的那一个。
func proxied(r *http.Request) (ok, stream bool) {
	if r.Method != http.MethodGet {
		return false, false
	}
	p := r.URL.Path
	if p == "/api/v1/stores/nearby" {
		return true, false
	}
	rest, isOrder := strings.CutPrefix(p, "/api/v1/orders/")
	if !isOrder {
		rest, stream = strings.CutPrefix(p, "/api/v1/streams/orders/")
		if !stream {
			return false, false
		}
	}
	id, isDelivery := strings.CutSuffix(rest, "/delivery")
	if !isDelivery || id == "" {
		return false, false
	}
	if _, err := strconv.ParseInt(id, 10, 64); err != nil {
		return false, false
	}
	return true, stream
}

func newMux(cfg config, sim *simulator, logger *slog.Logger) (*http.ServeMux, error) {
	page, err := files.ReadFile("index.html")
	if err != nil {
		return nil, fmt.Errorf("read index.html: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		// 写响应失败说明客户端已断开，没有可做的补救。
		_, _ = w.Write(page)
	})
	mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServerFS(leaflet.FS())))
	mux.HandleFunc("GET /demo/config", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, pageConfig{
			Center: pointOf(cfg.center), TileURL: cfg.tileURL, TileAttribution: cfg.tileAttr,
			PollMs: cfg.poll.Milliseconds(), ViewerUserID: strconv.FormatInt(viewerUserID, 10),
		})
	})
	mux.HandleFunc("POST /demo/orders", sim.handleStart)
	mux.HandleFunc("GET /demo/session", sim.handleSession)

	proxy := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(cfg.gateway)
			if cfg.host != "" {
				r.Out.Host = cfg.host
			}
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			logger.WarnContext(r.Context(), "gateway is not reachable", "error", err)
			writeJSON(w, http.StatusBadGateway, map[string]any{
				"error": map[string]string{"code": "GATEWAY_UNREACHABLE", "message": "the demo could not reach the gateway"},
			})
		},
	}
	mux.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) {
		ok, stream := proxied(r)
		if !ok {
			writeJSON(w, http.StatusForbidden, map[string]any{
				"error": map[string]string{"code": "NOT_PROXIED", "message": "the demo only forwards the delivery and nearby-stores queries"},
			})
			return
		}
		if stream {
			// 见 streamUserParam。参数不往后传：gateway 的接口没有它。
			q := r.URL.Query()
			if uid := q.Get(streamUserParam); uid != "" {
				r.Header.Set("X-User-Id", uid)
			}
			q.Del(streamUserParam)
			r.URL.RawQuery = q.Encode()
		}
		// 推送的响应是 text/event-stream，ReverseProxy 认得它，每写一次就冲给页面，不用另外设 FlushInterval。
		proxy.ServeHTTP(w, r)
	})
	return mux, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	// 写响应失败说明客户端已断开，没有可做的补救。
	_ = json.MarshalWrite(w, v)
}

func run(ctx context.Context, args []string, logger *slog.Logger) error {
	cfg, err := loadConfig(args)
	if err != nil {
		return err
	}
	sim := newSimulator(ctx, cfg, &http.Client{Timeout: 10 * time.Second}, logger)
	mux, err := newMux(cfg, sim, logger)
	if err != nil {
		return err
	}
	srv := &http.Server{Addr: cfg.listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	logger.InfoContext(ctx, "track demo is listening", "addr", cfg.listen, "gateway", cfg.gateway.String(), "rider", cfg.rider, "city", cfg.city)
	select {
	case err := <-errc:
		return fmt.Errorf("listen on %s: %w", cfg.listen, err)
	case <-ctx.Done():
	}
	// 让扮演的骑手下线、在途的请求答完再退出。
	sim.wait()
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shut down: %w", err)
	}
	return nil
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], logger)
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		logger.ErrorContext(ctx, "track demo failed", "error", err)
		os.Exit(1)
	}
}
