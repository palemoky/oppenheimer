package httpapi

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi/oas"
	"github.com/palemoky/oppenheimer/services/gateway/internal/stream"
)

// 配送进展的推送（SSE，ADR-0087）。
//
// 分工：谁在看哪一单、多久问一次 location、发不发，都在 internal/stream 的 hub 里；这里只管一条连接：
// 建立时照普通接口查一次（归属、当前状态、各种拒绝都在写出 200 之前），之后把 hub 交过来的东西写成事件。
//
// 这条路由不经过 withDeadline：那个 5 秒的总时限会把流掐断。建立时的那一次调用自己带时限。

// 推送的默认参数。
const (
	// DefaultStreamHeartbeat 是多久发一行注释，让入口和中间的设备知道连接是活的。入口对流的空闲超时是 60 秒。
	DefaultStreamHeartbeat = 15 * time.Second
	// DefaultStreamMaxAge 是一条连接最长开多久，到了就断开让客户端重连（实际取它的 0.9 到 1.1 倍，免得一起断）：
	// 连接跟着副本数重新分布，限流和开关每隔这么久重新过一遍。入口对流的最长时间是 15 分钟，是它的兜底。
	DefaultStreamMaxAge = 10 * time.Minute
	// DefaultStreamWriteTimeout 是往连接上写一次的时限。写不出去说明客户端收得太慢或者已经不在了，断开。
	DefaultStreamWriteTimeout = 5 * time.Second
	// streamBusyRetryAfter 是连接满了时 429 的 Retry-After。连接是分钟级的，1 秒后再来多半还是满的。
	streamBusyRetryAfter = 10 * time.Second
	// 给 EventSource 的重连间隔，在这两个数之间随机：一个副本退出时它上面的连接一起断，不让它们同一刻回来。
	streamRetryFloor = 2 * time.Second
	streamRetryCeil  = 5 * time.Second
)

// 推送特有的错误码。
const (
	codeTooManyStreams = "TOO_MANY_STREAMS"
	codeStreamsBusy    = "STREAMS_BUSY"
)

// streamRoutes 是长连接的路由，withDeadline 跳过它们。
var streamRoutes = map[routeKey]bool{
	{http.MethodGet, "/api/v1/streams/orders/:order_id/delivery"}: true,
}

// StreamConfig 是推送的配置。Hub 为 nil 时推送的接口答 503 FEATURE_DISABLED。
type StreamConfig struct {
	// Hub 由调用方建好并作为组件运行（它要先于 HTTP 服务停止，见 stream.Hub.Stop）。
	Hub *stream.Hub
	// 下面三个零值取默认。
	Heartbeat    time.Duration
	MaxAge       time.Duration
	WriteTimeout time.Duration
}

var (
	// streamOpened 是订阅请求的结果：opened（连上了）、user_limit、busy（两种 429）、stopped（进程在退出）。
	// 建立之前被别的原因拒绝的（404、限流、开关）不在这里，它们和普通接口一样看 HTTP 的指标。
	streamOpened = otelx.Counter(meter, "gateway.stream.opened", "订阅推送的请求数，按结果分")
	// streamEvents 是发出去的事件数，按种类分（delivery、degraded、end）。心跳不算。
	streamEvents = otelx.Counter(meter, "gateway.stream.events", "推送发出去的事件数，按种类分")

	streamOpenedOK        = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "opened")))
	streamOpenedUserLimit = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "user_limit")))
	streamOpenedBusy      = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "busy")))
	streamOpenedStopped   = metric.WithAttributeSet(attribute.NewSet(attribute.String("outcome", "stopped")))

	streamEventDelivery = metric.WithAttributeSet(attribute.NewSet(attribute.String("kind", "delivery")))
	streamEventDegraded = metric.WithAttributeSet(attribute.NewSet(attribute.String("kind", "degraded")))
	streamEventEnd      = metric.WithAttributeSet(attribute.NewSet(attribute.String("kind", "end")))
)

// encodeDelivery 把一单的配送进展编码成发给客户端的 JSON，并报告它是不是终态。
//
// 建立连接时的那一份和 hub 之后问回来的每一份都从这里出：hub 靠比较字节判断变没变，两条路必须编码得一模一样。
func encodeDelivery(d *locationv1.Dispatch, loc *locationv1.RiderLocation) (payload []byte, terminal bool, err error) {
	payload, err = json.Marshal(toDelivery(d, loc))
	if err != nil {
		return nil, false, fmt.Errorf("encode delivery: %w", err)
	}
	switch d.GetStatus() {
	case locationv1.DispatchStatus_DISPATCH_STATUS_DELIVERED, locationv1.DispatchStatus_DISPATCH_STATUS_FAILED:
		terminal = true
	case locationv1.DispatchStatus_DISPATCH_STATUS_UNSPECIFIED, locationv1.DispatchStatus_DISPATCH_STATUS_PENDING,
		locationv1.DispatchStatus_DISPATCH_STATUS_OFFERED, locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED:
	}
	return payload, terminal, nil
}

// deliveryTracker 用 location 的 TrackDispatches 实现 stream.Tracker。
type deliveryTracker struct {
	dsp locationv1.DispatchServiceClient
}

// NewDeliveryTracker 返回给 stream.Hub 用的 Tracker：一批一次 TrackDispatches。
// “谁能看到什么”仍然由 location 逐项判断，这里不判断，只转格式。
func NewDeliveryTracker(dsp locationv1.DispatchServiceClient) stream.Tracker {
	return deliveryTracker{dsp: dsp}
}

func (t deliveryTracker) Track(ctx context.Context, keys []stream.Key) (map[stream.Key]stream.State, error) {
	req := &locationv1.TrackDispatchesRequest{Watchers: make([]*locationv1.DispatchWatcher, len(keys))}
	for i, k := range keys {
		req.Watchers[i] = &locationv1.DispatchWatcher{OrderId: k.OrderID, UserId: k.UserID}
	}
	resp, err := t.dsp.TrackDispatches(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("track dispatches: %w", err)
	}
	out := make(map[stream.Key]stream.State, len(resp.GetTracked()))
	for _, td := range resp.GetTracked() {
		d := td.GetDispatch()
		if d == nil {
			continue
		}
		payload, terminal, err := encodeDelivery(d, td.GetRiderLocation())
		if err != nil {
			return nil, err
		}
		out[stream.Key{OrderID: d.GetOrderId(), UserID: td.GetUserId()}] = stream.State{Payload: payload, Terminal: terminal}
	}
	return out, nil
}

// StreamDelivery 实现 oas.ServerInterface。
func (s *server) StreamDelivery(c *gin.Context, rawOrderID oas.OrderId) {
	orderID, ok := pathID(c, "order_id", rawOrderID)
	if !ok {
		return
	}
	ctx := c.Request.Context()
	uid := userID(c)
	otelx.SetOrder(ctx, orderID, uid)
	dsp, ok := s.dispatch(c)
	if !ok {
		return
	}
	if s.stream.Hub == nil {
		writeDegraded(c, errx.ReasonFeatureDisabled, "this feature is not available yet, retry later")
		return
	}

	// 建立时照轮询的接口查一次：不是他的订单、还没有派单，在这里就是 404，不会开出一条什么都收不到的连接。
	callCtx, cancel := context.WithTimeout(ctx, s.callTimeout)
	resp, err := dsp.GetDispatch(callCtx, &locationv1.GetDispatchRequest{OrderId: orderID, UserId: uid})
	cancel()
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	if resp.GetDispatch() == nil {
		s.writeEmptyResponse(c, "GetDispatch")
		return
	}
	payload, terminal, err := encodeDelivery(resp.GetDispatch(), resp.GetRiderLocation())
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}

	// 已经是终态的订单不登记：发一份状态和 end 就结束，不占连接的名额。
	var sub *stream.Subscription
	if !terminal {
		sub, err = s.stream.Hub.Subscribe(stream.Key{OrderID: orderID, UserID: uid}, payload)
		switch {
		case errors.Is(err, stream.ErrTooManyForUser):
			streamOpened.Add(ctx, 1, streamOpenedUserLimit)
			writeStreamRejected(c, codeTooManyStreams, "too many open streams for this user, close another page or poll instead")
			return
		case errors.Is(err, stream.ErrFull):
			streamOpened.Add(ctx, 1, streamOpenedBusy)
			writeStreamRejected(c, codeStreamsBusy, "this server has too many open streams, poll instead and retry later")
			return
		case err != nil:
			// 进程在退出。不是降级：客户端重试会落到别的副本上。
			streamOpened.Add(ctx, 1, streamOpenedStopped)
			writeError(c, http.StatusServiceUnavailable, "UNAVAILABLE", "server is shutting down, retry")
			return
		}
		defer sub.Close()
	}
	streamOpened.Add(ctx, 1, streamOpenedOK)

	w := newEventWriter(c.Writer, s.stream.WriteTimeout)
	defer w.release()
	h := c.Writer.Header()
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	// 中间的缓存和代理不能存、也不能攒着：攒着的话事件到不了客户端。X-Accel-Buffering 是给 Nginx 一类的代理看的。
	h.Set("Cache-Control", "no-store")
	h.Set("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)

	// hub 自己结束的连接（终态、查不到、开关、退出）它已经按原因计过数，这里只记它看不到的那几种。
	if reason, byHub := s.serveStream(ctx, w, sub, payload, terminal); !byHub {
		stream.ClosedCounter().Add(ctx, 1, stream.Closed(reason))
	}
}

// serveStream 写一条连接上的所有事件，返回它为什么结束。sub 为 nil 表示订单已经是终态。
// byHub 为 true 表示是 hub 结束的这条连接，原因在 hub 那里，reason 没有意义。
func (s *server) serveStream(ctx context.Context, w *eventWriter, sub *stream.Subscription, initial []byte, terminal bool) (reason stream.CloseReason, byHub bool) {
	retry := streamRetryFloor + rand.N(streamRetryCeil-streamRetryFloor) //nolint:gosec // 抖动，不是密码学用途
	if err := w.raw("retry: " + strconv.FormatInt(retry.Milliseconds(), 10) + "\n\n"); err != nil {
		return stream.CloseSlow, false
	}
	if err := w.event(ctx, "delivery", initial, streamEventDelivery); err != nil {
		return stream.CloseSlow, false
	}
	if terminal {
		if err := w.event(ctx, "end", endPayload(stream.EndDone), streamEventEnd); err != nil {
			return stream.CloseSlow, false
		}
		return stream.CloseDone, false
	}

	heartbeat := time.NewTicker(s.stream.Heartbeat)
	defer heartbeat.Stop()
	// 0.9 到 1.1 倍：同一时刻连上来的一批（比如一次发版之后）不在同一时刻一起到期。
	maxAge := time.NewTimer(s.stream.MaxAge*9/10 + rand.N(s.stream.MaxAge/5+1)) //nolint:gosec // 抖动，不是密码学用途
	defer maxAge.Stop()

	for {
		select {
		case <-ctx.Done():
			return stream.CloseClient, false
		case <-maxAge.C:
			return stream.CloseMaxAge, false
		case <-heartbeat.C:
			if err := w.raw(": keep-alive\n\n"); err != nil {
				return stream.CloseSlow, false
			}
		case <-sub.Ready():
			u := sub.Take()
			if u.Degraded != nil {
				if err := w.event(ctx, "degraded", degradedPayload(*u.Degraded), streamEventDegraded); err != nil {
					return stream.CloseSlow, false
				}
			}
			if u.State != nil {
				if err := w.event(ctx, "delivery", u.State, streamEventDelivery); err != nil {
					return stream.CloseSlow, false
				}
			}
			if u.End != "" {
				// 写不出去也不改原因：这条连接已经被 hub 按它的原因结束并计数了。
				_ = w.event(ctx, "end", endPayload(u.End), streamEventEnd)
				return 0, true
			}
			if u.Closed {
				return 0, true
			}
		}
	}
}

func endPayload(reason string) []byte {
	return []byte(`{"reason":"` + reason + `"}`)
}

func degradedPayload(degraded bool) []byte {
	return []byte(`{"degraded":` + strconv.FormatBool(degraded) + `}`)
}

// writeStreamRejected 写出“连接到了上限”的 429。和下游说“忙”的 429 一样带 Retry-After，没有产生任何效果。
func writeStreamRejected(c *gin.Context, code, message string) {
	otelx.SetReason(c.Request.Context(), code)
	c.Header("Retry-After", strconv.FormatInt(retryAfterSeconds(streamBusyRetryAfter), 10))
	writeError(c, http.StatusTooManyRequests, code, message)
}

// eventWriter 往一条连接上写 SSE，每次写都带时限，写完立刻冲出去。
type eventWriter struct {
	w       gin.ResponseWriter
	rc      *http.ResponseController
	timeout time.Duration
}

func newEventWriter(w gin.ResponseWriter, timeout time.Duration) *eventWriter {
	return &eventWriter{w: w, rc: http.NewResponseController(w), timeout: timeout}
}

// event 写一个事件。data 是一行 JSON（json.Marshal 的输出里没有换行）。
func (e *eventWriter) event(ctx context.Context, kind string, data []byte, counted metric.AddOption) error {
	buf := make([]byte, 0, len(kind)+len(data)+16)
	buf = append(buf, "event: "...)
	buf = append(buf, kind...)
	buf = append(buf, "\ndata: "...)
	buf = append(buf, data...)
	buf = append(buf, "\n\n"...)
	if err := e.write(buf); err != nil {
		return err
	}
	streamEvents.Add(ctx, 1, counted)
	return nil
}

func (e *eventWriter) raw(s string) error { return e.write([]byte(s)) }

func (e *eventWriter) write(b []byte) error {
	// 写的时限：客户端不收、内核的缓冲区满了之后，Write 会一直卡着，这条连接的协程和它排着的东西就一直占着。
	// 测试里的 ResponseRecorder 不支持设时限（ErrNotSupported），那里也不会卡。
	if err := e.rc.SetWriteDeadline(time.Now().Add(e.timeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return fmt.Errorf("set write deadline: %w", err)
	}
	if _, err := e.w.Write(b); err != nil {
		return fmt.Errorf("write event: %w", err)
	}
	if err := e.flush(); err != nil {
		return fmt.Errorf("flush event: %w", err)
	}
	return nil
}

// flush 把写进去的冲到连接上，并把写不出去的错误带回来。
//
// 不用 ResponseController.Flush：它先认 http.Flusher，而 gin 的 ResponseWriter 实现了没有返回值的 Flush，
// 于是错误在那里被吞掉。一个事件只有两百来字节，Write 只是放进 net/http 的缓冲区，真正往连接上写是在这里；
// 吞掉之后“写的时限到了”这件事 handler 看不到，只能等 net/http 因为写失败取消请求的 ctx，
// 连接照样断，原因却记成了 client（2026-12-26 补慢客户端的测试时发现的）。
// 所以自己往里找：先找能报错的 FlushError（net/http 的 response 有），一层层 Unwrap，都没有再退回 Flush。
func (e *eventWriter) flush() error {
	var rw http.ResponseWriter = e.w
	for {
		switch t := rw.(type) {
		case interface{ FlushError() error }:
			return t.FlushError()
		case interface{ Unwrap() http.ResponseWriter }:
			rw = t.Unwrap()
		case http.Flusher:
			t.Flush()
			return nil
		default:
			return nil
		}
	}
}

// release 清掉写的时限。这条 TCP 连接在流结束之后可能被复用给下一个请求（keep-alive），
// net/http 在没配 WriteTimeout 时不会替我们重置，留着的话下一个请求会在几秒后莫名其妙地写失败。
func (e *eventWriter) release() {
	_ = e.rc.SetWriteDeadline(time.Time{})
}
