package httpapi_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi"
	"github.com/palemoky/oppenheimer/services/gateway/internal/stream"
)

// trackedDispatch 是一个假的 location：记着每一单是谁的、现在什么样，GetDispatch 和 TrackDispatches 都按归属答。
// 和别的测试用的 fakeDispatch 不同，它可以被 hub 的协程和测试同时用。
type trackedDispatch struct {
	locationv1.DispatchServiceClient
	mu       sync.Mutex
	owner    map[int64]int64
	dispatch map[int64]*locationv1.Dispatch
	location map[int64]*locationv1.RiderLocation
	trackErr error
	tracks   int
	gets     int
}

func newTrackedDispatch() *trackedDispatch {
	return &trackedDispatch{
		owner:    map[int64]int64{},
		dispatch: map[int64]*locationv1.Dispatch{},
		location: map[int64]*locationv1.RiderLocation{},
	}
}

// put 设一单现在的样子。updatedMs 每次给不同的值，模拟 location 改了这一行。
func (f *trackedDispatch) put(orderID, userID int64, st locationv1.DispatchStatus, updatedMs int64, loc *locationv1.RiderLocation) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.owner[orderID] = userID
	f.dispatch[orderID] = &locationv1.Dispatch{
		OrderId: orderID, StoreId: 9, Status: st, RiderId: 8,
		StorePosition: &locationv1.Point{Lat: 31.5, Lng: 121.25},
		Destination:   &locationv1.Point{Lat: 31.25, Lng: 121.5},
		CreatedAtMs:   1_800_000_000_000, UpdatedAtMs: updatedMs,
	}
	f.location[orderID] = loc
}

func (f *trackedDispatch) remove(orderID int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.owner, orderID)
}

func (f *trackedDispatch) failTracking(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.trackErr = err
}

func (f *trackedDispatch) counts() (gets, tracks int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gets, f.tracks
}

func (f *trackedDispatch) GetDispatch(_ context.Context, in *locationv1.GetDispatchRequest, _ ...grpc.CallOption) (*locationv1.GetDispatchResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gets++
	if owner, ok := f.owner[in.GetOrderId()]; !ok || owner != in.GetUserId() {
		return nil, errx.New(codes.NotFound, errx.ReasonDispatchNotFound, "no dispatch")
	}
	return &locationv1.GetDispatchResponse{Dispatch: f.dispatch[in.GetOrderId()], RiderLocation: f.location[in.GetOrderId()]}, nil
}

func (f *trackedDispatch) TrackDispatches(_ context.Context, in *locationv1.TrackDispatchesRequest, _ ...grpc.CallOption) (*locationv1.TrackDispatchesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tracks++
	if f.trackErr != nil {
		return nil, f.trackErr
	}
	out := &locationv1.TrackDispatchesResponse{}
	for _, w := range in.GetWatchers() {
		if owner, ok := f.owner[w.GetOrderId()]; !ok || owner != w.GetUserId() {
			continue
		}
		out.Tracked = append(out.Tracked, &locationv1.TrackedDispatch{
			UserId: w.GetUserId(), Dispatch: f.dispatch[w.GetOrderId()], RiderLocation: f.location[w.GetOrderId()],
		})
	}
	return out, nil
}

func riderAt(lat, lng float64, reportedMs int64) *locationv1.RiderLocation {
	return &locationv1.RiderLocation{Position: &locationv1.Point{Lat: lat, Lng: lng}, ReportedAtMs: reportedMs}
}

// streamEnv 是一个真的 HTTP 服务（流要真的往连接上写），后面是 gateway 的路由、一个在跑的 hub 和假的 location。
type streamEnv struct {
	srv      *httptest.Server
	hub      *stream.Hub
	dispatch *trackedDispatch
	switches *degrade.Set
}

type streamOpts struct {
	hub    func(*stream.Config)
	stream func(*httpapi.StreamConfig)
	// callTimeout 是普通接口的总时限，零值取 1 秒。
	callTimeout time.Duration
	noHub       bool
}

func newStreamEnv(t *testing.T, o streamOpts) *streamEnv {
	t.Helper()
	e := &streamEnv{dispatch: newTrackedDispatch(), switches: degrade.New("gateway", slog.New(slog.DiscardHandler))}
	sc := httpapi.StreamConfig{}
	if !o.noHub {
		// 轮询间隔取得很短：测试等的是“事件到了”，不是“过了多久”，间隔只决定测试跑多快。
		cfg := stream.Config{Tracker: httpapi.NewDeliveryTracker(e.dispatch), Logger: slog.New(slog.DiscardHandler), Interval: 5 * time.Millisecond}
		if o.hub != nil {
			o.hub(&cfg)
		}
		hub, err := stream.New(cfg)
		if err != nil {
			t.Fatalf("stream.New: %v", err)
		}
		e.hub = hub
		sc.Hub = hub
		go func() { _ = hub.Start(context.WithoutCancel(t.Context())) }()
		t.Cleanup(func() { _ = hub.Stop(context.WithoutCancel(t.Context())) })
	}
	if o.stream != nil {
		o.stream(&sc)
	}
	h := httpapi.New(httpapi.Deps{Dispatch: e.dispatch, Location: &fakeLocation{}}, httpapi.Config{
		Logger:      slog.New(slog.DiscardHandler),
		CallTimeout: cmpOr(o.callTimeout, time.Second),
		Degrade:     e.switches,
		Stream:      sc,
	})
	e.srv = httptest.NewServer(h)
	// 先停 hub 再关服务：和进程退出时的顺序一样，否则 Close 会等着还开着的流。
	t.Cleanup(func() {
		if e.hub != nil {
			_ = e.hub.Stop(context.WithoutCancel(t.Context()))
		}
		e.srv.Close()
	})
	return e
}

func cmpOr(d, def time.Duration) time.Duration {
	if d == 0 {
		return def
	}
	return d
}

// sseEvent 是流里的一个事件。
type sseEvent struct{ kind, data string }

// sseStream 是一条打开的流。事件由后台的协程读出来放进 events，读到头时关闭 events。
type sseStream struct {
	resp     *http.Response
	events   chan sseEvent
	comments chan string
	retryMs  chan int
	cancel   context.CancelFunc
}

// open 订阅一单。返回的状态码不是 200 时没有流，body 是错误的 JSON。
func (e *streamEnv) open(t *testing.T, orderID, user string) (*sseStream, int, string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.srv.URL+"/api/v1/streams/orders/"+orderID+"/delivery", nil)
	if err != nil {
		t.Fatal(err)
	}
	if user != "" {
		req.Header.Set("X-User-Id", user)
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := e.srv.Client().Do(req)
	if err != nil {
		cancel()
		t.Fatalf("open stream: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		cancel()
		return &sseStream{resp: resp}, resp.StatusCode, string(body)
	}
	s := &sseStream{resp: resp, events: make(chan sseEvent, 64), comments: make(chan string, 64), retryMs: make(chan int, 1), cancel: cancel}
	t.Cleanup(s.close)
	go s.read()
	return s, resp.StatusCode, ""
}

func (s *sseStream) read() {
	defer close(s.events)
	sc := bufio.NewScanner(s.resp.Body)
	var ev sseEvent
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			if ev.kind != "" || ev.data != "" {
				s.events <- ev
			}
			ev = sseEvent{}
		case strings.HasPrefix(line, ":"):
			select {
			case s.comments <- line:
			default:
			}
		case strings.HasPrefix(line, "retry: "):
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "retry: "))
			select {
			case s.retryMs <- n:
			default:
			}
		case strings.HasPrefix(line, "event: "):
			ev.kind = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			ev.data = strings.TrimPrefix(line, "data: ")
		}
	}
}

func (s *sseStream) close() {
	if s.cancel != nil {
		s.cancel()
		_ = s.resp.Body.Close()
	}
}

// eventTimeout 是等一个事件最多等多久。只是为了让坏掉的测试不会一直挂着，正常时几毫秒就到。
const eventTimeout = 10 * time.Second

// next 等下一个事件。流结束了就失败。
func (s *sseStream) next(t *testing.T) sseEvent {
	t.Helper()
	select {
	case ev, ok := <-s.events:
		if !ok {
			t.Fatal("stream ended, want another event")
		}
		return ev
	case <-time.After(eventTimeout):
		t.Fatal("no event in time")
	}
	return sseEvent{}
}

// ended 等流结束，中间不能再有事件。
func (s *sseStream) ended(t *testing.T) {
	t.Helper()
	select {
	case ev, ok := <-s.events:
		if ok {
			t.Fatalf("got event %+v, want the stream to end", ev)
		}
	case <-time.After(eventTimeout):
		t.Fatal("stream did not end in time")
	}
}

// eventually 等 cond 成立。
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func (e *streamEnv) get(t *testing.T, path, user string) (int, string, http.Header) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, e.srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-User-Id", user)
	resp, err := e.srv.Client().Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return resp.StatusCode, string(body), resp.Header
}

const (
	accepted  = locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED
	pending   = locationv1.DispatchStatus_DISPATCH_STATUS_PENDING
	delivered = locationv1.DispatchStatus_DISPATCH_STATUS_DELIVERED
)

func TestStreamDeliverySendsTheStateThenOnlyChanges(t *testing.T) {
	e := newStreamEnv(t, streamOpts{})
	e.dispatch.put(5, 7, accepted, 1000, riderAt(31.23, 121.47, 2000))

	s, status, body := e.open(t, "5", "7")
	if status != http.StatusOK {
		t.Fatalf("status = %d, body %s", status, body)
	}
	if ct := s.resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("Content-Type = %q, want text/event-stream", ct)
	}
	if cc := s.resp.Header.Get("Cache-Control"); cc != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", cc)
	}
	if s.resp.Header.Get(httpapi.TraceIDHeader) == "" {
		t.Error("stream response has no trace id header")
	}

	// 第一份和轮询的接口答的一字不差：同一份数据，只是换了送法。
	first := s.next(t)
	_, polled, _ := e.get(t, "/api/v1/orders/5/delivery", "7")
	if first.kind != "delivery" || first.data != polled {
		t.Fatalf("first event = %+v\nwant delivery with the polled body %s", first, polled)
	}
	select {
	case ms := <-s.retryMs:
		if ms < 2000 || ms > 5000 {
			t.Errorf("retry = %d ms, want between 2000 and 5000", ms)
		}
	default:
		t.Error("no retry line before the first event")
	}

	// 骑手动了：收到新的一份。
	e.dispatch.put(5, 7, accepted, 1000, riderAt(31.24, 121.48, 7000))
	moved := s.next(t)
	if moved.kind != "delivery" || !strings.Contains(moved.data, `"lat":31.24`) {
		t.Fatalf("event after the rider moved = %+v", moved)
	}

	// 什么都没变的这一段，hub 问了很多轮，一个事件都不该有。
	_, before := e.dispatch.counts()
	eventually(t, "20 more polling rounds", func() bool { _, n := e.dispatch.counts(); return n >= before+20 })
	select {
	case ev := <-s.events:
		t.Fatalf("got %+v while nothing changed", ev)
	default:
	}

	// 送达：最后一份状态，然后 end，然后连接结束。
	e.dispatch.put(5, 7, delivered, 9000, nil)
	last := s.next(t)
	if last.kind != "delivery" || !strings.Contains(last.data, `"status":"delivered"`) || strings.Contains(last.data, "rider_location") {
		t.Fatalf("final state = %+v", last)
	}
	if end := s.next(t); end.kind != "end" || end.data != `{"reason":"done"}` {
		t.Fatalf("end = %+v", end)
	}
	s.ended(t)
	eventually(t, "the connection to leave the hub", func() bool { return e.hub.Connections() == 0 })
}

func TestStreamDeliveryOfAFinishedOrderEndsAtOnce(t *testing.T) {
	e := newStreamEnv(t, streamOpts{})
	e.dispatch.put(5, 7, delivered, 1000, nil)

	s, status, body := e.open(t, "5", "7")
	if status != http.StatusOK {
		t.Fatalf("status = %d, body %s", status, body)
	}
	if ev := s.next(t); ev.kind != "delivery" || !strings.Contains(ev.data, `"status":"delivered"`) {
		t.Fatalf("first event = %+v", ev)
	}
	if ev := s.next(t); ev.kind != "end" || ev.data != `{"reason":"done"}` {
		t.Fatalf("second event = %+v", ev)
	}
	s.ended(t)
	// 没有登记过，也就没有被问过。
	if n := e.hub.Connections(); n != 0 {
		t.Errorf("connections = %d, want 0", n)
	}
	if _, tracks := e.dispatch.counts(); tracks != 0 {
		t.Errorf("tracker asked %d times about a finished order", tracks)
	}
}

func TestStreamDeliveryRejectsBeforeOpening(t *testing.T) {
	e := newStreamEnv(t, streamOpts{})
	e.dispatch.put(5, 7, accepted, 1000, nil)

	for _, tt := range []struct {
		name, order, user string
		status            int
		code              string
	}{
		{"someone else's order looks like no order", "5", "8", http.StatusNotFound, errx.ReasonDispatchNotFound},
		{"no dispatch yet", "6", "7", http.StatusNotFound, errx.ReasonDispatchNotFound},
		{"bad order id", "abc", "7", http.StatusBadRequest, "INVALID_ARGUMENT"},
		{"no user", "5", "", http.StatusUnauthorized, "UNAUTHENTICATED"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, status, body := e.open(t, tt.order, tt.user)
			if status != tt.status || !strings.Contains(body, `"code":"`+tt.code+`"`) {
				t.Fatalf("status = %d, body %s; want %d %s", status, body, tt.status, tt.code)
			}
			// 错误照普通接口答 JSON：EventSource 遇到它不会重连，页面退回轮询。
			if ct := s.resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
				t.Errorf("Content-Type = %q, want JSON", ct)
			}
		})
	}
	if n := e.hub.Connections(); n != 0 {
		t.Errorf("connections = %d after only rejected requests, want 0", n)
	}
}

func TestStreamDeliveryLimitsConnections(t *testing.T) {
	e := newStreamEnv(t, streamOpts{hub: func(c *stream.Config) { c.MaxPerUser = 1; c.MaxConnections = 2 }})
	e.dispatch.put(5, 7, accepted, 1000, nil)
	e.dispatch.put(6, 7, accepted, 1000, nil)
	e.dispatch.put(15, 17, accepted, 1000, nil)
	e.dispatch.put(25, 27, accepted, 1000, nil)

	first, status, _ := e.open(t, "5", "7")
	if status != http.StatusOK {
		t.Fatalf("first stream: status = %d", status)
	}
	first.next(t)

	s, status, body := e.open(t, "6", "7")
	if status != http.StatusTooManyRequests || !strings.Contains(body, `"code":"TOO_MANY_STREAMS"`) {
		t.Fatalf("second stream of one user: status = %d, body %s", status, body)
	}
	if ra := s.resp.Header.Get("Retry-After"); ra != "10" {
		t.Errorf("Retry-After = %q, want 10", ra)
	}

	other, status, _ := e.open(t, "15", "17")
	if status != http.StatusOK {
		t.Fatalf("another user's stream: status = %d", status)
	}
	other.next(t)

	if _, status, body := e.open(t, "25", "27"); status != http.StatusTooManyRequests || !strings.Contains(body, `"code":"STREAMS_BUSY"`) {
		t.Fatalf("stream beyond the instance limit: status = %d, body %s", status, body)
	}

	// 客户端走了，名额就回来。
	first.close()
	eventually(t, "the closed stream to leave the hub", func() bool { return e.hub.Connections() == 1 })
	again, status, body := e.open(t, "6", "7")
	if status != http.StatusOK {
		t.Fatalf("stream after the first one closed: status = %d, body %s", status, body)
	}
	again.next(t)
}

func TestStreamDeliveryOutlivesTheCallTimeout(t *testing.T) {
	// 普通接口的总时限是 30 毫秒。流不受它管：过了几倍这么久之后还能收到事件。
	e := newStreamEnv(t, streamOpts{callTimeout: 30 * time.Millisecond})
	e.dispatch.put(5, 7, accepted, 1000, riderAt(31.23, 121.47, 2000))
	s, status, body := e.open(t, "5", "7")
	if status != http.StatusOK {
		t.Fatalf("status = %d, body %s", status, body)
	}
	s.next(t)

	time.Sleep(150 * time.Millisecond)
	e.dispatch.put(5, 7, accepted, 1000, riderAt(31.24, 121.48, 7000))
	if ev := s.next(t); ev.kind != "delivery" || !strings.Contains(ev.data, `"lat":31.24`) {
		t.Fatalf("event after the call timeout = %+v", ev)
	}
}

func TestStreamDeliveryHeartbeatsAndMaxAge(t *testing.T) {
	e := newStreamEnv(t, streamOpts{stream: func(c *httpapi.StreamConfig) {
		c.Heartbeat = 10 * time.Millisecond
		c.MaxAge = 200 * time.Millisecond
	}})
	e.dispatch.put(5, 7, pending, 1000, nil)
	s, status, body := e.open(t, "5", "7")
	if status != http.StatusOK {
		t.Fatalf("status = %d, body %s", status, body)
	}
	s.next(t)

	select {
	case c := <-s.comments:
		if c != ": keep-alive" {
			t.Errorf("comment = %q", c)
		}
	case <-time.After(eventTimeout):
		t.Fatal("no heartbeat")
	}
	// 到了最长时间：直接断开，没有 end。客户端会把它当成断线，自己重连。
	s.ended(t)
	eventually(t, "the aged-out stream to leave the hub", func() bool { return e.hub.Connections() == 0 })
}

func TestStreamDeliveryEndsWhenTheOrderIsGone(t *testing.T) {
	e := newStreamEnv(t, streamOpts{})
	e.dispatch.put(5, 7, accepted, 1000, nil)
	s, _, _ := e.open(t, "5", "7")
	s.next(t)

	e.dispatch.remove(5)
	if ev := s.next(t); ev.kind != "end" || ev.data != `{"reason":"gone"}` {
		t.Fatalf("event = %+v, want end with reason gone", ev)
	}
	s.ended(t)
}

func TestStreamDeliveryKeepsTheConnectionWhileLocationIsDown(t *testing.T) {
	e := newStreamEnv(t, streamOpts{})
	e.dispatch.put(5, 7, accepted, 1000, riderAt(31.23, 121.47, 2000))
	s, _, _ := e.open(t, "5", "7")
	s.next(t)

	e.dispatch.failTracking(errors.New("location is down"))
	if ev := s.next(t); ev.kind != "degraded" || ev.data != `{"degraded":true}` {
		t.Fatalf("event = %+v, want degraded true", ev)
	}
	if n := e.hub.Connections(); n != 1 {
		t.Fatalf("connections = %d, want the stream kept open", n)
	}

	e.dispatch.put(5, 7, accepted, 1000, riderAt(31.24, 121.48, 7000))
	e.dispatch.failTracking(nil)
	if ev := s.next(t); ev.kind != "degraded" || ev.data != `{"degraded":false}` {
		t.Fatalf("event = %+v, want degraded false", ev)
	}
	if ev := s.next(t); ev.kind != "delivery" || !strings.Contains(ev.data, `"lat":31.24`) {
		t.Fatalf("event = %+v, want the state that changed while location was down", ev)
	}
}

func TestStreamDeliverySwitch(t *testing.T) {
	e := newStreamEnv(t, streamOpts{})
	e.dispatch.put(5, 7, accepted, 1000, nil)
	s, status, _ := e.open(t, "5", "7")
	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}
	s.next(t)

	if err := e.switches.SetMode(httpapi.SwitchDeliveryStream, degrade.ModeOff); err != nil {
		t.Fatal(err)
	}
	// 已经连着的被请走，带着原因，客户端不再重连。
	if ev := s.next(t); ev.kind != "end" || ev.data != `{"reason":"disabled"}` {
		t.Fatalf("event = %+v, want end with reason disabled", ev)
	}
	s.ended(t)
	// 新来的在最前面被挡住，没有问 location。
	gets, _ := e.dispatch.counts()
	r, status, body := e.open(t, "5", "7")
	if status != http.StatusServiceUnavailable || !strings.Contains(body, `"code":"FEATURE_DISABLED"`) {
		t.Fatalf("status = %d, body %s", status, body)
	}
	if r.resp.Header.Get("Retry-After") == "" {
		t.Error("no Retry-After on the switched-off response")
	}
	if after, _ := e.dispatch.counts(); after != gets {
		t.Errorf("location asked %d times for a switched-off stream", after-gets)
	}
	// 轮询的接口不受这个开关影响：它是推送关掉之后的退路。
	if status, _, _ := e.get(t, "/api/v1/orders/5/delivery", "7"); status != http.StatusOK {
		t.Errorf("polling status = %d while the stream is switched off, want 200", status)
	}

	if err := e.switches.SetMode(httpapi.SwitchDeliveryStream, degrade.ModeAuto); err != nil {
		t.Fatal(err)
	}
	back, status, body := e.open(t, "5", "7")
	if status != http.StatusOK {
		t.Fatalf("after switching back on: status = %d, body %s", status, body)
	}
	back.next(t)
}

func TestStreamDeliveryWithoutAHub(t *testing.T) {
	e := newStreamEnv(t, streamOpts{noHub: true})
	e.dispatch.put(5, 7, accepted, 1000, nil)
	if _, status, body := e.open(t, "5", "7"); status != http.StatusServiceUnavailable || !strings.Contains(body, `"code":"FEATURE_DISABLED"`) {
		t.Fatalf("status = %d, body %s", status, body)
	}
}

func TestStreamDeliveryIsCutWhenTheHubStops(t *testing.T) {
	e := newStreamEnv(t, streamOpts{})
	e.dispatch.put(5, 7, accepted, 1000, nil)
	s, _, _ := e.open(t, "5", "7")
	s.next(t)

	if err := e.hub.Stop(t.Context()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	// 没有 end：客户端要重连，落到别的副本上。
	s.ended(t)
	// 这个副本在退出，新的订阅答 503，不带降级的原因码。
	if _, status, body := e.open(t, "5", "7"); status != http.StatusServiceUnavailable || !strings.Contains(body, `"code":"UNAVAILABLE"`) {
		t.Fatalf("status = %d, body %s", status, body)
	}
}

// 流结束之后，同一条 TCP 连接接着用来发普通请求：写的时限必须已经清掉。
// 没清的话，下一个请求在时限（这里是 30 毫秒）过后写响应会失败。
func TestStreamDeliveryLeavesTheConnectionUsable(t *testing.T) {
	e := newStreamEnv(t, streamOpts{stream: func(c *httpapi.StreamConfig) { c.WriteTimeout = 30 * time.Millisecond }})
	e.dispatch.put(5, 7, delivered, 1000, nil)
	s, _, _ := e.open(t, "5", "7")
	s.next(t)
	s.next(t)
	s.ended(t)
	_ = s.resp.Body.Close()

	time.Sleep(100 * time.Millisecond)
	var reused bool
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused },
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.srv.URL+"/api/v1/orders/5/delivery", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-User-Id", "7")
	resp, err := e.srv.Client().Do(req)
	if err != nil {
		t.Fatalf("request after the stream: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"status":"delivered"`) {
		t.Fatalf("request after the stream: status %d, err %v, body %s", resp.StatusCode, err, body)
	}
	if !reused {
		t.Skip("the client opened a new connection, the reuse path was not exercised")
	}
}

// socketBuffer 返回一个在套接字建好、还没有监听或连接之前把缓冲区（SO_SNDBUF 或 SO_RCVBUF）设成 size 的 Control。
// 要在握手之前设：连上之后再调小，macOS 的回环上不起作用（实测要压进 500 KB 才卡住）。
// 监听的套接字上设的发送缓冲区，接进来的连接会继承。
func socketBuffer(opt, size int) func(network, address string, c syscall.RawConn) error {
	return func(_, _ string, c syscall.RawConn) error {
		var serr error
		if err := c.Control(func(fd uintptr) { serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, opt, size) }); err != nil {
			return err
		}
		return serr
	}
}

// 客户端连上之后一个字节也不收：两头的缓冲区满了，Write 就卡住。写的时限到了要把这条连接断开，
// hub 里不再留着它，原因记成 slow。没有时限的话，这条连接的协程和它在 hub 里的位置会一直占着，
// 直到客户端那头的 TCP 连接消失。
//
// 用真的 TCP 连接而不是假的 ResponseWriter：要验的正是“时限穿过 gin 的 ResponseWriter 落到了连接上”。
// 落不到的话 SetWriteDeadline 报 ErrNotSupported，而 eventWriter 是忽略这个错误的。
func TestStreamDeliveryCutsAClientThatDoesNotRead(t *testing.T) {
	e := newStreamEnv(t, streamOpts{
		// 一毫秒一轮：下面每毫秒改一次这一单，推得越快缓冲区满得越快（macOS 的回环上调小了也还有三百多 KB）。
		hub:    func(c *stream.Config) { c.Interval = time.Millisecond },
		stream: func(c *httpapi.StreamConfig) { c.WriteTimeout = 50 * time.Millisecond },
	})
	// 另起一个监听，两头的缓冲区都调小，不然要压进几百 KB 才卡得住。
	ln, err := (&net.ListenConfig{Control: socketBuffer(syscall.SO_SNDBUF, 4<<10)}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(e.srv.Config.Handler)
	_ = srv.Listener.Close()
	srv.Listener = ln
	srv.Start()
	t.Cleanup(srv.Close)

	e.dispatch.put(5, 7, accepted, 1000, riderAt(31.25, 121.5, 1000))
	slow := attribute.String("reason", "slow")
	before := counter(t, "gateway.stream.closed", slow)

	conn, err := (&net.Dialer{Control: socketBuffer(syscall.SO_RCVBUF, 4<<10)}).DialContext(t.Context(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	// 后登记的先执行：用例失败时先关掉客户端这一头，卡着的 Write 才会返回，srv.Close 才不会一直等。
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := io.WriteString(conn, "GET /api/v1/streams/orders/5/delivery HTTP/1.1\r\nHost: gateway\r\nX-User-Id: 7\r\nAccept: text/event-stream\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the stream to open", func() bool { return e.hub.Connections() == 1 })

	// 不停地改这一单，每一轮都有一份新的状态要推。客户端不收，推出去的都压在两头的缓冲区里。
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for ms := int64(1001); ; ms++ {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
				e.dispatch.put(5, 7, accepted, ms, riderAt(31.25, 121.5, ms))
			}
		}
	})
	eventually(t, "the stream of a client that does not read to be cut", func() bool { return e.hub.Connections() == 0 })
	close(stop)
	wg.Wait()

	if got := counter(t, "gateway.stream.closed", slow) - before; got != 1 {
		t.Errorf("gateway.stream.closed{reason=slow} grew by %d, want 1", got)
	}
	// 服务端把连接关了：把压着的读完就到头。写到一半断的，没有 end。
	if err := conn.SetReadDeadline(time.Now().Add(eventTimeout)); err != nil {
		t.Fatal(err)
	}
	rest, err := io.ReadAll(conn)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("the connection is still open after the stream was cut (read %d bytes)", len(rest))
	}
	if strings.Contains(string(rest), "event: end") {
		t.Error("a stream cut for being slow got an end event, the client would not reconnect")
	}
}
