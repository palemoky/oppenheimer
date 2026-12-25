package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	mrand "math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

const (
	// viewerUserID 是页面还没有订单时查附近的门店用的用户号；每一单另用一个随机的用户号（demoUserBase 起）。
	// 系统里没有登录，用户号是直接信任的请求头，这两个数只要不和别的造数撞上就行。
	viewerUserID = 880_100_000
	demoUserBase = 880_200_000

	// searchRadiusM 是找门店的半径，nearbyLimit 是一次最多看几家。
	searchRadiusM = 3000
	nearbyLimit   = 50
	// riderStartM 是骑手上线时离门店多远。让他先骑一段到门店，页面上看得到“去取货”这一程。
	riderStartM = 400

	// sessionTimeout 是一单从点下去到送达最多多久。超过了就放弃，并尽量把骑手手里的单了结掉。
	sessionTimeout = 8 * time.Minute
	// offerTimeout 是付款之后等派单到骑手手里最多多久。
	offerTimeout = 90 * time.Second
	landTimeout  = 20 * time.Second
	// defaultTick 是扮演骑手的那个循环多久走一步（挪一下位置、看要不要上报、取一次单）。
	defaultTick = time.Second
)

type point struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

func pointOf(p geo.Point) point { return point{Lat: p.Lat, Lng: p.Lng} }
func (p point) geo() geo.Point  { return geo.Point{Lat: p.Lat, Lng: p.Lng} }

// step 是演示程序做的一件事，页面上原样列出来，让人分得清“接口答的”和“演示程序替你做的”。
type step struct {
	At   time.Time `json:"at"`
	Text string    `json:"text"`
}

// session 是一次演示：一笔订单从下单到送达。
type session struct {
	ID          int64  `json:"id"`
	UserID      string `json:"user_id"`
	OrderID     string `json:"order_id,omitempty"`
	Destination point  `json:"destination"`
	// State 是 running、done 或 failed。
	State string `json:"state"`
	Error string `json:"error,omitempty"`
	Steps []step `json:"steps"`
}

// apiError 是 gateway 答的非 2xx。
type apiError struct {
	Status  int
	Code    string
	Message string
}

func (e *apiError) Error() string {
	return fmt.Sprintf("gateway answered %d %s: %s", e.Status, e.Code, e.Message)
}

// identity 是请求以谁的身份发：用户（X-User-Id）或者骑手（X-Rider-Id、X-Rider-City）。
type identity struct {
	user  int64
	rider int64
	city  int32
}

type simulator struct {
	cfg    config
	hc     *http.Client
	logger *slog.Logger
	// base 是整个程序的 ctx：程序退出时在跑的那一单跟着停。
	base context.Context
	// tick 见 defaultTick。测试里调小。
	tick time.Duration

	mu      sync.Mutex
	cur     *session
	running bool
	seq     int64
	wg      sync.WaitGroup
}

func newSimulator(base context.Context, cfg config, hc *http.Client, logger *slog.Logger) *simulator {
	return &simulator{cfg: cfg, hc: hc, logger: logger, base: base, tick: defaultTick}
}

// wait 等在跑的那一单收尾（程序退出时用）。
func (s *simulator) wait() { s.wg.Wait() }

// call 以 as 的身份调 gateway 的一个接口。path 可以带查询串；body 不为 nil 时按 JSON 发，out 不为 nil 时把应答解进去。
//
// path 里出现的门店号、订单号都是先按整数解析过的（见 numericID），不会把应答里的任意字符串拼进地址。
func (s *simulator) call(ctx context.Context, method, path string, as identity, idemKey string, body, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
		rd = bytes.NewReader(b)
	}
	ref, err := url.Parse(path)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	target := *s.cfg.gateway
	target.Path, target.RawQuery = ref.Path, ref.RawQuery
	req, err := http.NewRequestWithContext(ctx, method, target.String(), rd)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	if s.cfg.host != "" {
		req.Host = s.cfg.host
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if as.rider != 0 {
		req.Header.Set("X-Rider-Id", strconv.FormatInt(as.rider, 10))
		req.Header.Set("X-Rider-City", strconv.FormatInt(int64(as.city), 10))
	} else {
		req.Header.Set("X-User-Id", strconv.FormatInt(as.user, 10))
	}
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	resp, err := s.hc.Do(req)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("%s %s: read response: %w", method, path, err)
	}
	if resp.StatusCode/100 != 2 {
		var e struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		// 解不出来就只留状态码：入口自己答的 404、503 没有这个结构。
		_ = json.Unmarshal(raw, &e)
		return &apiError{Status: resp.StatusCode, Code: e.Error.Code, Message: e.Error.Message}
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("%s %s: decode response: %w", method, path, err)
		}
	}
	return nil
}

func (s *simulator) riderID() identity { return identity{rider: s.cfg.rider, city: s.cfg.city} }

// snapshot 返回当前（或者最近一次）演示的一份拷贝。
func (s *simulator) snapshot() *session {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cur == nil {
		return nil
	}
	c := *s.cur
	c.Steps = append([]step(nil), s.cur.Steps...)
	return &c
}

// note 记下演示程序做的一件事。
func (s *simulator) note(format string, args ...any) {
	text := fmt.Sprintf(format, args...)
	s.mu.Lock()
	s.cur.Steps = append(s.cur.Steps, step{At: time.Now().UTC(), Text: text})
	s.mu.Unlock()
	s.logger.Info("demo step", "step", text)
}

func (s *simulator) handleSession(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"session": s.snapshot()})
}

// handleStart 开始一次演示：在请求体给的位置下一单。已经有一单在跑时答 409（扮演的骑手只有一名）。
func (s *simulator) handleStart(w http.ResponseWriter, r *http.Request) {
	var dest point
	if err := json.UnmarshalRead(io.LimitReader(r.Body, 1<<10), &dest); err != nil ||
		dest.Lat < -85 || dest.Lat > 85 || dest.Lng < -180 || dest.Lng > 180 || (dest.Lat == 0 && dest.Lng == 0) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]string{"code": "INVALID_ARGUMENT", "message": "body must be {lat, lng}"}})
		return
	}
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{"error": map[string]string{"code": "DEMO_BUSY", "message": "a delivery is still running"}})
		return
	}
	s.running = true
	s.seq++
	user := demoUserBase + mrand.Int64N(1_000_000) //nolint:gosec // 演示用的用户号，只要不撞上，不是秘密
	s.cur = &session{ID: s.seq, UserID: strconv.FormatInt(user, 10), Destination: dest, State: "running", Steps: []step{}}
	s.mu.Unlock()

	// 这一单比发起它的那个请求活得久，所以跟的是程序的 ctx，不是请求的。
	s.wg.Go(func() { //nolint:contextcheck // 见上一行
		ctx, cancel := context.WithTimeout(s.base, sessionTimeout)
		defer cancel()
		err := s.deliver(ctx, user, dest.geo())
		s.mu.Lock()
		if err != nil {
			s.cur.State, s.cur.Error = "failed", err.Error()
		} else {
			s.cur.State = "done"
		}
		s.running = false
		s.mu.Unlock()
		if err != nil {
			s.logger.WarnContext(ctx, "demo delivery failed", "error", err)
		}
	})
	writeJSON(w, http.StatusAccepted, map[string]any{"session": s.snapshot()})
}

type nearbyStore struct {
	StoreID    string  `json:"store_id"`
	MerchantID string  `json:"merchant_id"`
	Position   point   `json:"position"`
	DistanceM  float64 `json:"distance_m"`
}

// pickStore 找一家能送到 dest、而且配了 SKU 的门店：按“离收货地址的距离有多接近 -ride”排，挨个问“能不能送到”，
// 取第一家能送的。用的是用户下单前会调的那两个接口（附近的门店、配送范围判断）。
func (s *simulator) pickStore(ctx context.Context, user int64, dest geo.Point) (nearbyStore, int64, error) {
	q := url.Values{
		"lat": {formatCoord(dest.Lat)}, "lng": {formatCoord(dest.Lng)},
		"radius_m": {strconv.Itoa(searchRadiusM)}, "limit": {strconv.Itoa(nearbyLimit)},
	}
	var list struct {
		Stores []nearbyStore `json:"stores"`
	}
	if err := s.call(ctx, http.MethodGet, "/api/v1/stores/nearby?"+q.Encode(), identity{user: user}, "", nil, &list); err != nil {
		return nearbyStore{}, 0, fmt.Errorf("查附近的门店: %w", err)
	}
	slices.SortStableFunc(list.Stores, func(a, b nearbyStore) int {
		return cmp.Compare(math.Abs(a.DistanceM-s.cfg.rideM), math.Abs(b.DistanceM-s.cfg.rideM))
	})
	q = url.Values{"lat": {formatCoord(dest.Lat)}, "lng": {formatCoord(dest.Lng)}}
	for _, st := range list.Stores {
		merchant, err := strconv.ParseInt(st.MerchantID, 10, 64)
		if err != nil || !numericID(st.StoreID) {
			continue
		}
		sku, ok := s.cfg.skus[merchant]
		if !ok {
			continue
		}
		var check struct {
			Deliverable bool `json:"deliverable"`
		}
		if err := s.call(ctx, http.MethodGet, "/api/v1/stores/"+st.StoreID+"/deliverable?"+q.Encode(), identity{user: user}, "", nil, &check); err != nil {
			return nearbyStore{}, 0, fmt.Errorf("问门店 %s 能不能送到: %w", st.StoreID, err)
		}
		if check.Deliverable {
			return st, sku, nil
		}
	}
	return nearbyStore{}, 0, fmt.Errorf("这里 %d 米以内的 %d 家门店都送不到这个位置（或者它们的商家没有配 SKU，见 -skus）", searchRadiusM, len(list.Stores))
}

// placeOrder 下一笔带配送的订单，等它落库，付款。返回订单号。
func (s *simulator) placeOrder(ctx context.Context, user int64, store nearbyStore, sku int64, dest geo.Point) (string, error) {
	body := map[string]any{
		"items":    []map[string]any{{"sku_id": strconv.FormatInt(sku, 10), "quantity": 1}},
		"delivery": map[string]any{"store_id": store.StoreID, "destination": pointOf(dest)},
	}
	var created struct {
		OrderID string `json:"order_id"`
	}
	if err := s.call(ctx, http.MethodPost, "/api/v1/orders", identity{user: user}, rand.Text(), body, &created); err != nil {
		return "", fmt.Errorf("下单: %w", err)
	}
	if !numericID(created.OrderID) {
		return "", fmt.Errorf("下单的应答里订单号是 %q，不是数字", created.OrderID)
	}
	s.mu.Lock()
	s.cur.OrderID = created.OrderID
	s.mu.Unlock()
	s.note("下单：订单 %s，SKU %d 一件，从门店 %s 送", created.OrderID, sku, store.StoreID)

	// 下单是异步的：202 只表示进了队列，等它落库（状态离开 creating）才能付款。
	landCtx, cancel := context.WithTimeout(ctx, landTimeout)
	defer cancel()
	for {
		var o struct {
			Status string `json:"status"`
		}
		err := s.call(landCtx, http.MethodGet, "/api/v1/orders/"+created.OrderID, identity{user: user}, "", nil, &o)
		var ae *apiError
		switch {
		case err == nil && o.Status == "pending_payment":
			if err := s.call(ctx, http.MethodPost, "/api/v1/orders/"+created.OrderID+"/pay", identity{user: user}, "", nil, nil); err != nil {
				return "", fmt.Errorf("付款: %w", err)
			}
			s.note("付款。派单在付款之后异步建立")
			return created.OrderID, nil
		case err == nil && o.Status != "creating":
			return "", fmt.Errorf("订单落库之后的状态是 %s，不能付款", o.Status)
		case err != nil && (!errors.As(err, &ae) || ae.Status != http.StatusServiceUnavailable):
			// 503 是“订单还没落库、说不清状态”的约定答复，接着等；别的错误不等。
			return "", fmt.Errorf("等订单落库: %w", err)
		}
		if err := sleep(landCtx, 300*time.Millisecond); err != nil {
			return "", fmt.Errorf("订单 %d 秒内没有落库", int(landTimeout.Seconds()))
		}
	}
}

// rider 是扮演的那名骑手：记着他现在在哪、上一次什么时候上报的。
type rider struct {
	s          *simulator
	pos        geo.Point
	lastReport time.Time
	// refused 表示上一次上报被“位置服务降级”拒了。只用来在变化的时候记一笔，不重复刷屏。
	refused bool
}

// report 上报一次位置。
//
// 位置服务降级时 gateway 答 503（RIDER_LOCATION_UNAVAILABLE）：这不让演示停下来，骑手接着骑、下一个间隔再报，
// 和真的骑手端一样。这样关掉 location 的开关 rider_location 时，页面上能看到“状态还在、骑手的位置没有了”。
// 别的错误照常返回。
func (r *rider) report(ctx context.Context) error {
	body := map[string]any{"position": pointOf(r.pos), "reported_at_ms": time.Now().UnixMilli()}
	err := r.s.call(ctx, http.MethodPost, "/api/v1/rider/location", r.s.riderID(), "", body, nil)
	r.lastReport = time.Now()
	var ae *apiError
	switch {
	case err == nil:
		if r.refused {
			r.refused = false
			r.s.note("位置上报恢复了")
		}
		return nil
	case errors.As(err, &ae) && ae.Status == http.StatusServiceUnavailable && ae.Code == "RIDER_LOCATION_UNAVAILABLE":
		if !r.refused {
			r.refused = true
			r.s.note("位置上报被拒了（位置服务降级），骑手接着骑，每 %s 再试一次", r.s.cfg.report)
		}
		return nil
	default:
		return fmt.Errorf("骑手上报位置: %w", err)
	}
}

// reportIfDue 到了上报的间隔就上报一次。
func (r *rider) reportIfDue(ctx context.Context) error {
	if time.Since(r.lastReport) < r.s.cfg.report {
		return nil
	}
	return r.report(ctx)
}

// idle 让骑手原地待 d 这么久，期间照常按间隔上报。
func (r *rider) idle(ctx context.Context, d time.Duration) error {
	for end := time.Now().Add(d); time.Now().Before(end); {
		if err := sleep(ctx, min(r.s.tick, time.Until(end))); err != nil {
			return err
		}
		if err := r.reportIfDue(ctx); err != nil {
			return err
		}
	}
	return nil
}

// ride 让骑手按 speed 从现在的位置骑到 to，期间按间隔上报；到了之后再上报一次，让用户看到他确实到了。
func (r *rider) ride(ctx context.Context, to geo.Point) error {
	from, total, start := r.pos, geo.Haversine(r.pos, to), time.Now()
	for {
		if err := sleep(ctx, r.s.tick); err != nil {
			return err
		}
		done := r.s.cfg.speed * time.Since(start).Seconds()
		if total <= 0 || done >= total {
			r.pos = to
			return r.report(ctx)
		}
		// 几公里以内把地面当平面，按比例在两点之间取。
		f := done / total
		r.pos = geo.Point{Lat: from.Lat + (to.Lat-from.Lat)*f, Lng: from.Lng + (to.Lng-from.Lng)*f}
		if err := r.reportIfDue(ctx); err != nil {
			return err
		}
	}
}

type riderDispatch struct {
	OrderID string `json:"order_id"`
	Status  string `json:"status"`
	Attempt int32  `json:"attempt"`
}

// awaitOffer 等这一单派到骑手手里，期间照常上报。返回派单的轮次（接单时要原样带上）。
func (r *rider) awaitOffer(ctx context.Context, orderID string) (int32, error) {
	ctx, cancel := context.WithTimeout(ctx, offerTimeout)
	defer cancel()
	for {
		var got struct {
			Dispatch *riderDispatch `json:"dispatch"`
		}
		if err := r.s.call(ctx, http.MethodGet, "/api/v1/rider/dispatch", r.s.riderID(), "", nil, &got); err != nil {
			return 0, fmt.Errorf("骑手取单: %w", err)
		}
		if d := got.Dispatch; d != nil {
			if d.OrderID != orderID {
				return 0, fmt.Errorf("骑手 %d 手里是另一笔订单 %s（上一次演示没有收尾？）", r.s.cfg.rider, d.OrderID)
			}
			return d.Attempt, nil
		}
		if err := r.idle(ctx, r.s.tick); err != nil {
			return 0, fmt.Errorf("付款后 %d 秒这一单还没有派到骑手 %d 手里（别的骑手离门店更近，或者派单没有在跑）", int(offerTimeout.Seconds()), r.s.cfg.rider)
		}
	}
}

// deliver 走完一单：找门店、骑手上线、下单、付款、接单、取货、送达、骑手下线。
func (s *simulator) deliver(ctx context.Context, user int64, dest geo.Point) (err error) {
	store, sku, err := s.pickStore(ctx, user, dest)
	if err != nil {
		return err
	}
	storePos := store.Position.geo()
	s.note("选了门店 %s（商家 %s），离收货地址 %.0f 米", store.StoreID, store.MerchantID, geo.Haversine(storePos, dest))

	// 骑手从门店的另一侧上线：背着收货地址的方向退 riderStartM 米。
	r := &rider{s: s, pos: awayFrom(storePos, dest, riderStartM)}
	if err := r.report(ctx); err != nil {
		return err
	}
	s.note("骑手 %d 上线，在离门店 %d 米的地方，每 %s 上报一次位置", s.cfg.rider, riderStartM, s.cfg.report)
	var (
		accepted bool
		orderID  string
		attempt  int32
	)
	// 不管走到哪一步出的错，骑手都要收尾：手里的单了结掉、下线。不然他会一直占着这一单，下一次演示派不到他。
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err != nil && accepted {
			if cerr := s.call(cleanup, http.MethodPost, "/api/v1/rider/dispatches/"+orderID+"/complete", s.riderID(), "", map[string]any{"attempt": attempt}, nil); cerr != nil {
				s.logger.WarnContext(cleanup, "could not complete the dispatch while cleaning up", "order", orderID, "error", cerr)
			}
		}
		if oerr := s.call(cleanup, http.MethodPost, "/api/v1/rider/offline", s.riderID(), "", nil, nil); oerr != nil {
			s.logger.WarnContext(cleanup, "could not set the rider offline", "error", oerr)
			return
		}
		s.note("骑手 %d 下线", s.cfg.rider)
	}()

	if orderID, err = s.placeOrder(ctx, user, store, sku, dest); err != nil {
		return err
	}
	if attempt, err = r.awaitOffer(ctx, orderID); err != nil {
		return err
	}
	s.note("派单到了骑手 %d 手里（第 %d 轮），%s 之后接单", s.cfg.rider, attempt, s.cfg.acceptDelay)
	if err := r.idle(ctx, s.cfg.acceptDelay); err != nil {
		return err
	}
	if err := s.call(ctx, http.MethodPost, "/api/v1/rider/dispatches/"+orderID+"/accept", s.riderID(), "", map[string]any{"attempt": attempt}, nil); err != nil {
		return fmt.Errorf("骑手接单: %w", err)
	}
	accepted = true
	s.note("骑手接单，去门店取货（%.0f 米，每秒 %.0f 米）", geo.Haversine(r.pos, storePos), s.cfg.speed)
	if err := r.ride(ctx, storePos); err != nil {
		return err
	}
	s.note("到店取货，出发去收货地址（%.0f 米）", geo.Haversine(storePos, dest))
	if err := r.ride(ctx, dest); err != nil {
		return err
	}
	if err := s.call(ctx, http.MethodPost, "/api/v1/rider/dispatches/"+orderID+"/complete", s.riderID(), "", map[string]any{"attempt": attempt}, nil); err != nil {
		return fmt.Errorf("骑手送达: %w", err)
	}
	accepted = false
	s.note("送达。之后用户的接口不再给骑手的位置")
	// 送达之后骑手还在线、还在上报的几秒：页面上应当已经看不到他了。
	return r.idle(ctx, s.cfg.report+s.tick)
}

// awayFrom 返回从 p 背着 other 的方向走 m 米的点；两点重合时向东。
func awayFrom(p, other geo.Point, m float64) geo.Point {
	east := (p.Lng - other.Lng) * math.Cos(p.Lat*math.Pi/180)
	north := p.Lat - other.Lat
	n := math.Hypot(east, north)
	if n == 0 {
		return geo.Offset(p, m, 0)
	}
	return geo.Offset(p, m*east/n, m*north/n)
}

func formatCoord(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

// numericID 报告 gateway 答的一个号是不是正整数。号要拼进后面请求的路径里，不是数字的不用。
func numericID(id string) bool {
	n, err := strconv.ParseInt(id, 10, 64)
	return err == nil && n > 0
}

// sleep 等 d 这么久，ctx 结束时提前返回它的错误。
func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
