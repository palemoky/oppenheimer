// 带配送的订单：门店查询、配送范围判断、下单时的范围检查、付款后派单、骑手接单和送达、拒绝后改派。
//
// 门店、配送范围和骑手在 location 启动前用 location-e2e-seed 灌好（本机是 scripts/e2e.sh，集群上是 e2e-seed 这个 Job）；
// 下面的常数和 services/location/cmd/location-e2e-seed 里的一致，改的时候两边一起改。
// 每个用例用自己的片区（门店、商家、两名骑手），片区之间隔 11 公里，比派单找骑手的最大半径（4 公里）远，
// 所以用例可以并行，互不抢骑手。派单是异步的，全部用轮询加时限等状态，不 sleep 固定的时间。
package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	seedCity         = 1
	seedStoreBase    = 880000
	seedMerchantBase = 770000
	seedRiderBase    = 660000
	seedBaseLat      = 31.0
	seedBaseLng      = 121.0
	seedStep         = 0.1
	seedHalf         = 0.01

	// 各用例的片区。
	areaQuery    = 0
	areaRange    = 1
	areaFlow     = 2
	areaReject   = 3
	areaNoDeliv  = 4
	areaStream   = 5
	deliveryWait = 20 * time.Second
)

type point struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

type area struct {
	k        int
	store    int64
	merchant int64
	center   point
	riders   [2]int64
}

func newArea(k int) area {
	return area{
		k:        k,
		store:    int64(seedStoreBase + k),
		merchant: int64(seedMerchantBase + k),
		center:   point{Lat: seedBaseLat + float64(k)*seedStep, Lng: seedBaseLng},
		riders:   [2]int64{int64(seedRiderBase + 2*k), int64(seedRiderBase + 2*k + 1)},
	}
}

// inside 是配送范围内、离门店 dLat 度的一点；outside 是范围外的一点（范围的半边长是 0.01 度）。
func (a area) inside(dLat float64) point { return point{Lat: a.center.Lat + dLat, Lng: a.center.Lng} }

func (a area) outside() point { return point{Lat: a.center.Lat + 5*seedHalf, Lng: a.center.Lng} }

type delivery struct {
	OrderID  string `json:"order_id"`
	StoreID  string `json:"store_id"`
	Status   string `json:"status"`
	RiderID  string `json:"rider_id"`
	FailCode string `json:"fail_reason"`
	// 下面三个是“看骑手在哪”用的（ADR-0086）。RiderLocation 只在 accepted 时有。
	StorePosition point          `json:"store_position"`
	Destination   point          `json:"destination"`
	RiderLocation *riderLocation `json:"rider_location"`
}

type riderLocation struct {
	Position   point     `json:"position"`
	ReportTime time.Time `json:"report_time"`
}

// near 报告两个点是不是差不多在同一处（各差不到 1e-5 度，约 1 米）。位置索引把坐标压成 52 位，读回来不是逐位相同的。
func near(a, b point) bool {
	return math.Abs(a.Lat-b.Lat) < 1e-5 && math.Abs(a.Lng-b.Lng) < 1e-5
}

type riderDispatch struct {
	OrderID string `json:"order_id"`
	StoreID string `json:"store_id"`
	Status  string `json:"status"`
	Attempt int32  `json:"attempt"`
}

type riderDispatchResult struct {
	Dispatch *riderDispatch `json:"dispatch"`
}

type riderAck struct {
	Accepted    bool `json:"accepted"`
	HasDispatch bool `json:"has_dispatch"`
}

type nearbyStores struct {
	Stores []struct {
		StoreID    string  `json:"store_id"`
		MerchantID string  `json:"merchant_id"`
		DistanceM  float64 `json:"distance_m"`
	} `json:"stores"`
}

type deliveryCheck struct {
	StoreID     string `json:"store_id"`
	Deliverable bool   `json:"deliverable"`
}

// riderCall 以骑手的身份发请求（X-Rider-Id、X-Rider-City，不带 X-User-Id）。
func riderCall(t testing.TB, method, path string, rider int64, body any) response {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal %s %s: %v", method, path, err)
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, baseURL+path, rd)
	if err != nil {
		t.Fatalf("build %s %s: %v", method, path, err)
	}
	req.Header.Set("X-Rider-Id", strconv.FormatInt(rider, 10))
	req.Header.Set("X-Rider-City", strconv.Itoa(seedCity))
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s %s: %v", method, path, err)
	}
	return response{status: resp.StatusCode, header: resp.Header, body: b}
}

// reportLocation 骑手在 pos 上报位置（用现在的时间，保证算在线）。
func reportLocation(t testing.TB, rider int64, pos point) riderAck {
	t.Helper()
	r := riderCall(t, http.MethodPost, "/api/v1/rider/location", rider,
		map[string]any{"position": pos, "reported_at_ms": time.Now().UnixMilli()})
	if r.status != http.StatusOK {
		t.Fatalf("rider %d report location: status %d: %s", rider, r.status, r.body)
	}
	var ack riderAck
	r.decode(t, &ack)
	return ack
}

func getRiderDispatch(t testing.TB, rider int64) *riderDispatch {
	t.Helper()
	r := riderCall(t, http.MethodGet, "/api/v1/rider/dispatch", rider, nil)
	if r.status != http.StatusOK {
		t.Fatalf("rider %d get dispatch: status %d: %s", rider, r.status, r.body)
	}
	var res riderDispatchResult
	r.decode(t, &res)
	return res.Dispatch
}

// waitRiderDispatch 轮询直到骑手手里有这一单（订单号 orderID）。间隔 250ms，在 getRiderDispatch 的限流（5/s）之内。
func waitRiderDispatch(t testing.TB, rider int64, orderID string) riderDispatch {
	t.Helper()
	var d *riderDispatch
	eventually(t, deliveryWait, fmt.Sprintf("order %s to be offered to rider %d", orderID, rider), func() bool {
		d = getRiderDispatch(t, rider)
		if d == nil {
			time.Sleep(200 * time.Millisecond)
			return false
		}
		return true
	})
	if d.OrderID != orderID {
		t.Fatalf("rider %d got dispatch of order %s, want %s", rider, d.OrderID, orderID)
	}
	return *d
}

func dispatchAction(t testing.TB, rider int64, orderID, action string, attempt int32) response {
	t.Helper()
	return riderCall(t, http.MethodPost, "/api/v1/rider/dispatches/"+orderID+"/"+action, rider,
		map[string]any{"attempt": attempt})
}

// getDelivery 查订单的配送进展；found 为 false 表示 404（还没有派单）。
func getDelivery(t testing.TB, user int64, orderID string) (d delivery, found bool) {
	t.Helper()
	r := mustCall(t, http.MethodGet, "/api/v1/orders/"+orderID+"/delivery", user, "", nil)
	switch r.status {
	case http.StatusOK:
		r.decode(t, &d)
		return d, true
	case http.StatusNotFound:
		if code := r.errorCode(); code != "DISPATCH_NOT_FOUND" {
			t.Fatalf("delivery of order %s: 404 with code %q, want DISPATCH_NOT_FOUND: %s", orderID, code, r.body)
		}
		return delivery{}, false
	default:
		t.Fatalf("get delivery of order %s: status %d: %s", orderID, r.status, r.body)
		return delivery{}, false
	}
}

// waitDelivery 轮询直到配送进展满足 cond。间隔 150ms，在 getDelivery 的限流（10/s）之内。
func waitDelivery(t testing.TB, user int64, orderID, what string, cond func(delivery) bool) delivery {
	t.Helper()
	var d delivery
	eventually(t, deliveryWait, what, func() bool {
		var found bool
		d, found = getDelivery(t, user, orderID)
		if !found || !cond(d) {
			time.Sleep(100 * time.Millisecond)
			return false
		}
		return true
	})
	return d
}

// createDeliveryOrder 提交带配送的订单，返回原始应答（不等落库），由调用方判断是 202 还是被拒。
func createDeliveryOrder(t testing.TB, user, sku int64, store int64, dest point) response {
	t.Helper()
	body := createOrderBody(sku, 1)
	body["delivery"] = map[string]any{"store_id": strconv.FormatInt(store, 10), "destination": dest}
	return mustCall(t, http.MethodPost, "/api/v1/orders", user, newKey(), body)
}

// mustCreateDeliveryOrder 提交带配送的订单并等它落库，返回订单号。
func mustCreateDeliveryOrder(t testing.TB, a area, user, sku int64, dest point) string {
	t.Helper()
	r := createDeliveryOrder(t, user, sku, a.store, dest)
	if r.status != http.StatusAccepted {
		t.Fatalf("create delivery order: status %d: %s", r.status, r.body)
	}
	var o order
	r.decode(t, &o)
	waitLanded(t, user, o.OrderID)
	return o.OrderID
}

func payAndWait(t testing.TB, user int64, orderID string) {
	t.Helper()
	if r := mustCall(t, http.MethodPost, "/api/v1/orders/"+orderID+"/pay", user, "", nil); r.status != http.StatusAccepted {
		t.Fatalf("pay %s: status %d: %s", orderID, r.status, r.body)
	}
	eventually(t, 10*time.Second, "order "+orderID+" to become paid", func() bool {
		return getOrder(t, user, orderID).Status == "paid"
	})
}

// ---------- 场景 ----------

// 附近的门店查得到灌进去的门店；配送范围内可送，范围外不可送。
func TestStoresNearbyAndDeliverable(t *testing.T) {
	t.Parallel()
	a := newArea(areaQuery)

	q := url.Values{
		"lat":      {strconv.FormatFloat(a.inside(0.002).Lat, 'f', -1, 64)},
		"lng":      {strconv.FormatFloat(a.center.Lng, 'f', -1, 64)},
		"radius_m": {"1000"},
	}
	r := mustCall(t, http.MethodGet, "/api/v1/stores/nearby?"+q.Encode(), newUser(), "", nil)
	if r.status != http.StatusOK {
		t.Fatalf("nearby: status %d: %s", r.status, r.body)
	}
	var near nearbyStores
	r.decode(t, &near)
	// 片区之间隔 11 公里，1 公里内只有这一家。
	if len(near.Stores) != 1 {
		t.Fatalf("nearby stores = %+v, want exactly store %d", near.Stores, a.store)
	}
	s := near.Stores[0]
	if s.StoreID != strconv.FormatInt(a.store, 10) || s.MerchantID != strconv.FormatInt(a.merchant, 10) {
		t.Errorf("nearby store = %+v, want store %d of merchant %d", s, a.store, a.merchant)
	}
	if s.DistanceM < 150 || s.DistanceM > 300 { // 0.002 度纬度约 222 米
		t.Errorf("distance_m = %.1f, want about 222", s.DistanceM)
	}

	check := func(p point) deliveryCheck {
		t.Helper()
		path := fmt.Sprintf("/api/v1/stores/%d/deliverable?lat=%s&lng=%s", a.store,
			strconv.FormatFloat(p.Lat, 'f', -1, 64), strconv.FormatFloat(p.Lng, 'f', -1, 64))
		r := mustCall(t, http.MethodGet, path, newUser(), "", nil)
		if r.status != http.StatusOK {
			t.Fatalf("deliverable: status %d: %s", r.status, r.body)
		}
		var c deliveryCheck
		r.decode(t, &c)
		return c
	}
	if c := check(a.inside(0.005)); !c.Deliverable {
		t.Errorf("inside the zone: deliverable = false, want true")
	}
	if c := check(a.outside()); c.Deliverable {
		t.Errorf("outside the zone: deliverable = true, want false")
	}

	// 不存在的门店是 404。
	r = mustCall(t, http.MethodGet, "/api/v1/stores/1/deliverable?lat=31&lng=121", newUser(), "", nil)
	if r.status != http.StatusNotFound || r.errorCode() != "STORE_NOT_FOUND" {
		t.Errorf("unknown store: status %d code %q, want 404 STORE_NOT_FOUND: %s", r.status, r.errorCode(), r.body)
	}
}

// 收货地址在配送范围外：下单被拒，库存没被占。
func TestDeliveryOutOfRangeRejected(t *testing.T) {
	t.Parallel()
	a := newArea(areaRange)
	sku, user := newMerchantSKU(t, a.merchant, 5), newUser()

	r := createDeliveryOrder(t, user, sku, a.store, a.outside())
	if r.status != http.StatusConflict || r.errorCode() != "OUT_OF_DELIVERY_RANGE" {
		t.Fatalf("out-of-range order: status %d code %q, want 409 OUT_OF_DELIVERY_RANGE: %s", r.status, r.errorCode(), r.body)
	}
	// 被拒发生在库存闸门之前：一件都没占。再等一会儿看订单队列里也没有偷偷落库的。
	wantStock(t, sku, stock{Available: 5})
	time.Sleep(300 * time.Millisecond)
	wantStock(t, sku, stock{Available: 5})

	// 对照：同一个门店、同一个商品，范围内的地址能下单。
	mustCreateDeliveryOrder(t, a, user, sku, a.inside(0.003))
	wantStock(t, sku, stock{Available: 4, Reserved: 1})
}

// 完整的一条：骑手上线 → 下单 → 付款 → 派单 → 接单 → 送达。
func TestDeliveryFullFlow(t *testing.T) {
	t.Parallel()
	a := newArea(areaFlow)
	rider := a.riders[0]
	sku, user := newMerchantSKU(t, a.merchant, 5), newUser()

	reportLocation(t, rider, a.inside(0.001))
	orderID := mustCreateDeliveryOrder(t, a, user, sku, a.inside(0.004))

	// 付款之前没有派单。
	if _, found := getDelivery(t, user, orderID); found {
		t.Fatalf("delivery of unpaid order %s exists", orderID)
	}
	payAndWait(t, user, orderID)

	// 用户能看到派单（已派出），骑手能取到单。
	d := waitDelivery(t, user, orderID, "delivery to be offered", func(d delivery) bool { return d.Status == "offered" })
	if d.StoreID != strconv.FormatInt(a.store, 10) {
		t.Errorf("delivery store = %s, want %d", d.StoreID, a.store)
	}
	if d.RiderID != "" {
		t.Errorf("offered delivery already shows rider %q", d.RiderID)
	}
	// 门店和收货地址的位置一直有；骑手还没接单，他在哪不给。
	if !near(d.StorePosition, a.center) || !near(d.Destination, a.inside(0.004)) {
		t.Errorf("delivery store at %+v, destination %+v; want %+v and %+v", d.StorePosition, d.Destination, a.center, a.inside(0.004))
	}
	if d.RiderLocation != nil {
		t.Errorf("offered delivery already shows where the rider is: %+v", d.RiderLocation)
	}
	rd := waitRiderDispatch(t, rider, orderID)
	if rd.Status != "offered" || rd.Attempt < 1 {
		t.Fatalf("rider dispatch = %+v, want offered with attempt >= 1", rd)
	}
	// 上报位置的应答提示有一单（只是提示，可能晚几秒，轮询到为止；间隔在上报的限流 2/s 之内）。
	eventually(t, deliveryWait, "location ack to carry has_dispatch", func() bool {
		if reportLocation(t, rider, a.inside(0.001)).HasDispatch {
			return true
		}
		time.Sleep(600 * time.Millisecond)
		return false
	})

	// 接单：用户看到 accepted 和骑手号。
	if r := dispatchAction(t, rider, orderID, "accept", rd.Attempt); r.status != http.StatusNoContent {
		t.Fatalf("accept: status %d: %s", r.status, r.body)
	}
	d = waitDelivery(t, user, orderID, "delivery to be accepted", func(d delivery) bool { return d.Status == "accepted" })
	if d.RiderID != strconv.FormatInt(rider, 10) {
		t.Errorf("accepted by rider %q, want %d", d.RiderID, rider)
	}
	// 接单之后用户看得到骑手在哪，而且跟着他的上报走：骑手挪到新的位置再上报一次，用户下一次查到的就是新的位置。
	if d.RiderLocation == nil || !near(d.RiderLocation.Position, a.inside(0.001)) {
		t.Errorf("accepted delivery shows the rider at %+v, want %+v", d.RiderLocation, a.inside(0.001))
	}
	moved := time.Now()
	reportLocation(t, rider, a.inside(0.003))
	d = waitDelivery(t, user, orderID, "the rider's new location to show", func(d delivery) bool {
		return d.RiderLocation != nil && near(d.RiderLocation.Position, a.inside(0.003))
	})
	if rt := d.RiderLocation.ReportTime; rt.Before(moved.Add(-time.Second)) || rt.After(time.Now().Add(time.Second)) {
		t.Errorf("rider location reported at %v, want about %v", rt, moved)
	}
	if cur := getRiderDispatch(t, rider); cur == nil || cur.Status != "accepted" {
		t.Errorf("rider's dispatch after accept = %+v, want accepted", cur)
	}
	// 重复接单是幂等的。
	if r := dispatchAction(t, rider, orderID, "accept", rd.Attempt); r.status != http.StatusNoContent {
		t.Errorf("repeated accept: status %d: %s", r.status, r.body)
	}

	// 送达。
	if r := dispatchAction(t, rider, orderID, "complete", rd.Attempt); r.status != http.StatusNoContent {
		t.Fatalf("complete: status %d: %s", r.status, r.body)
	}
	d = waitDelivery(t, user, orderID, "delivery to be delivered", func(d delivery) bool { return d.Status == "delivered" })
	if d.RiderID != strconv.FormatInt(rider, 10) {
		t.Errorf("delivered by rider %q, want %d", d.RiderID, rider)
	}
	// 送达之后骑手在哪不再给，哪怕他还在线。
	reportLocation(t, rider, a.inside(0.004))
	if d, _ := getDelivery(t, user, orderID); d.Status != "delivered" || d.RiderLocation != nil {
		t.Errorf("delivered order still shows where the rider is: %+v", d)
	}
	if cur := getRiderDispatch(t, rider); cur != nil {
		t.Errorf("rider still holds %+v after delivering", cur)
	}

	// 别的用户看不到这个订单的配送。
	if _, found := getDelivery(t, newUser(), orderID); found {
		t.Errorf("other user can see the delivery of order %s", orderID)
	}
	// 骑手下线是幂等的。
	for range 2 {
		if r := riderCall(t, http.MethodPost, "/api/v1/rider/offline", rider, nil); r.status != http.StatusNoContent {
			t.Errorf("offline: status %d: %s", r.status, r.body)
		}
	}
}

// 骑手拒绝之后改派给第二名骑手，第一名不会再被派到这一单。
func TestDeliveryRejectedThenReassigned(t *testing.T) {
	t.Parallel()
	a := newArea(areaReject)
	first, second := a.riders[0], a.riders[1]
	sku, user := newMerchantSKU(t, a.merchant, 5), newUser()

	// first 离门店近，先被派到。
	reportLocation(t, first, a.inside(0.0005))
	reportLocation(t, second, a.inside(0.003))
	orderID := mustCreateDeliveryOrder(t, a, user, sku, a.inside(0.004))
	payAndWait(t, user, orderID)

	rd := waitRiderDispatch(t, first, orderID)
	if r := dispatchAction(t, first, orderID, "reject", rd.Attempt); r.status != http.StatusNoContent {
		t.Fatalf("reject: status %d: %s", r.status, r.body)
	}

	rd2 := waitRiderDispatch(t, second, orderID)
	if rd2.Attempt <= rd.Attempt {
		t.Errorf("reassigned attempt = %d, want > %d", rd2.Attempt, rd.Attempt)
	}
	if cur := getRiderDispatch(t, first); cur != nil {
		t.Errorf("rider who rejected still holds %+v", cur)
	}
	// 旧的一轮已经作废：第一名再接这一单被拒。
	if r := dispatchAction(t, first, orderID, "accept", rd.Attempt); r.status != http.StatusConflict || r.errorCode() != "DISPATCH_NOT_OFFERED" {
		t.Errorf("stale accept: status %d code %q, want 409 DISPATCH_NOT_OFFERED: %s", r.status, r.errorCode(), r.body)
	}

	if r := dispatchAction(t, second, orderID, "accept", rd2.Attempt); r.status != http.StatusNoContent {
		t.Fatalf("accept by second rider: status %d: %s", r.status, r.body)
	}
	d := waitDelivery(t, user, orderID, "delivery to be accepted by the second rider", func(d delivery) bool { return d.Status == "accepted" })
	if d.RiderID != strconv.FormatInt(second, 10) {
		t.Errorf("accepted by rider %q, want %d", d.RiderID, second)
	}
}

// 不带配送的订单：付款后订单照常变成已支付，查配送是 404（DISPATCH_NOT_FOUND）。
func TestOrderWithoutDeliveryHasNoDispatch(t *testing.T) {
	t.Parallel()
	a := newArea(areaNoDeliv)
	sku, user := newMerchantSKU(t, a.merchant, 5), newUser()

	// 骑手在线，也不该有派单。
	reportLocation(t, a.riders[0], a.inside(0.001))
	o := mustCreateOrder(t, user, sku, 1)
	payAndWait(t, user, o.OrderID)
	wantStock(t, sku, stock{Available: 4, Sold: 1})

	// 派单若会被建立，是在 paid 事件之后几百毫秒内；这里在一段时间里反复确认一直是 404。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if d, found := getDelivery(t, user, o.OrderID); found {
			t.Fatalf("order without delivery got dispatch %+v", d)
		}
		time.Sleep(250 * time.Millisecond)
	}
	if cur := getRiderDispatch(t, a.riders[0]); cur != nil {
		t.Errorf("rider got dispatch %+v for an order without delivery", cur)
	}
}

// sseEvent 是推送里的一个事件。
type sseEvent struct{ kind, data string }

// openDeliveryStream 订阅一单的配送进展（SSE，ADR-0087）。连上了返回事件的通道（流结束时关闭）；
// 没连上返回应答的状态码和错误码。
func openDeliveryStream(t *testing.T, user int64, orderID string) (events <-chan sseEvent, status int, code string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/api/v1/streams/orders/"+orderID+"/delivery", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-User-Id", strconv.FormatInt(user, 10))
	// 不用共用的 client：它有 15 秒的总超时，会把流掐断。
	resp, err := (&http.Client{}).Do(req) //nolint:bodyclose // 两条路各自关：没连上的在下面读完就关，连上的由读事件的协程在流结束时关
	if err != nil {
		t.Fatalf("open delivery stream of order %s: %v", orderID, err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return nil, resp.StatusCode, response{status: resp.StatusCode, body: b}.errorCode()
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("stream Content-Type = %q, want text/event-stream", ct)
	}
	ch := make(chan sseEvent, 256)
	go func() {
		defer close(ch)
		defer resp.Body.Close()
		var ev sseEvent
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			line := sc.Text()
			if kind, ok := strings.CutPrefix(line, "event: "); ok {
				ev.kind = kind
			} else if data, ok := strings.CutPrefix(line, "data: "); ok {
				ev.data = data
			} else if line == "" && ev.kind != "" {
				ch <- ev
				ev = sseEvent{}
			}
		}
	}()
	return ch, resp.StatusCode, ""
}

// nextDelivery 等推送里下一份满足 cond 的配送进展。中间不满足的那几份跳过（位置每次上报都会来一份）。
func nextDelivery(t *testing.T, events <-chan sseEvent, what string, cond func(delivery) bool) delivery {
	t.Helper()
	timeout := time.After(deliveryWait)
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				t.Fatalf("stream ended while waiting for %s", what)
			}
			if ev.kind != "delivery" {
				t.Fatalf("got event %+v while waiting for %s", ev, what)
			}
			var d delivery
			if err := json.Unmarshal([]byte(ev.data), &d); err != nil {
				t.Fatalf("delivery event is not JSON: %v: %s", err, ev.data)
			}
			if cond(d) {
				return d
			}
		case <-timeout:
			t.Fatalf("timed out waiting for %s on the stream", what)
		}
	}
}

// 推送（SSE）：和轮询的接口是同一份数据。连上先收到当前的状态，之后骑手接单、移动、送达各推一份，
// 送达之后收到 end，连接结束。经过的是和别的接口一样的整条路：gateway、它的边车、location、MySQL 和 Redis。
func TestDeliveryStream(t *testing.T) {
	t.Parallel()
	a := newArea(areaStream)
	rider := a.riders[0]
	sku, user := newMerchantSKU(t, a.merchant, 5), newUser()

	reportLocation(t, rider, a.inside(0.001))
	orderID := mustCreateDeliveryOrder(t, a, user, sku, a.inside(0.004))

	// 还没有派单：订阅和轮询一样答 404，不开出一条什么都收不到的连接。
	if _, status, code := openDeliveryStream(t, user, orderID); status != http.StatusNotFound || code != "DISPATCH_NOT_FOUND" {
		t.Fatalf("stream of an unpaid order: status %d code %q, want 404 DISPATCH_NOT_FOUND", status, code)
	}
	payAndWait(t, user, orderID)
	waitDelivery(t, user, orderID, "delivery to be offered", func(d delivery) bool { return d.Status == "offered" })

	// 别人订阅不了这一单。
	if _, status, code := openDeliveryStream(t, newUser(), orderID); status != http.StatusNotFound || code != "DISPATCH_NOT_FOUND" {
		t.Fatalf("stream opened by another user: status %d code %q, want 404 DISPATCH_NOT_FOUND", status, code)
	}

	events, status, code := openDeliveryStream(t, user, orderID)
	if status != http.StatusOK {
		t.Fatalf("open stream: status %d code %q", status, code)
	}
	// 连上的第一份是当前的状态：已派出，没有骑手号，没有骑手的位置。
	first := nextDelivery(t, events, "the current state", func(delivery) bool { return true })
	if first.Status != "offered" || first.RiderID != "" || first.RiderLocation != nil {
		t.Fatalf("first event = %+v, want offered without a rider", first)
	}

	// 接单：推过来 accepted、骑手号和他的位置。
	rd := waitRiderDispatch(t, rider, orderID)
	if r := dispatchAction(t, rider, orderID, "accept", rd.Attempt); r.status != http.StatusNoContent {
		t.Fatalf("accept: status %d: %s", r.status, r.body)
	}
	d := nextDelivery(t, events, "accepted with the rider's location", func(d delivery) bool {
		return d.Status == "accepted" && d.RiderLocation != nil
	})
	if d.RiderID != strconv.FormatInt(rider, 10) || !near(d.RiderLocation.Position, a.inside(0.001)) {
		t.Errorf("accepted event = %+v, want rider %d at %+v", d, rider, a.inside(0.001))
	}

	// 骑手动了：不用再查，新的位置自己来。
	reportLocation(t, rider, a.inside(0.003))
	nextDelivery(t, events, "the rider's new location", func(d delivery) bool {
		return d.RiderLocation != nil && near(d.RiderLocation.Position, a.inside(0.003))
	})

	// 送达：最后一份状态不带位置，然后是 end，然后连接结束。
	if r := dispatchAction(t, rider, orderID, "complete", rd.Attempt); r.status != http.StatusNoContent {
		t.Fatalf("complete: status %d: %s", r.status, r.body)
	}
	last := nextDelivery(t, events, "delivered", func(d delivery) bool { return d.Status == "delivered" })
	if last.RiderLocation != nil {
		t.Errorf("delivered event still shows where the rider is: %+v", last.RiderLocation)
	}
	select {
	case ev, ok := <-events:
		if !ok || ev.kind != "end" || ev.data != `{"reason":"done"}` {
			t.Fatalf("after the final state got %+v (open=%v), want end with reason done", ev, ok)
		}
	case <-time.After(deliveryWait):
		t.Fatal("no end event after the order was delivered")
	}
	select {
	case ev, ok := <-events:
		if ok {
			t.Fatalf("got %+v after end, want the stream closed", ev)
		}
	case <-time.After(deliveryWait):
		t.Fatal("the stream stayed open after end")
	}

	// 送完之后再订阅：一份状态加 end，马上结束。
	again, status, code := openDeliveryStream(t, user, orderID)
	if status != http.StatusOK {
		t.Fatalf("stream of a delivered order: status %d code %q", status, code)
	}
	if d := nextDelivery(t, again, "the delivered state", func(delivery) bool { return true }); d.Status != "delivered" {
		t.Errorf("state of a delivered order = %+v", d)
	}
	if ev, ok := <-again; !ok || ev.kind != "end" {
		t.Errorf("after the delivered state got %+v (open=%v), want end", ev, ok)
	}
	if r := riderCall(t, http.MethodPost, "/api/v1/rider/offline", rider, nil); r.status != http.StatusNoContent {
		t.Errorf("offline: status %d: %s", r.status, r.body)
	}
}
