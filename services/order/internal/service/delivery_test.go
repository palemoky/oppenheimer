package service

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/palemoky/oppenheimer/api/eventx"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
)

// 本文件测下单时的配送范围校验（设计文档 10b 第 4 节、第 8 节的 order 部分）。

const (
	testStore = 7
	// 收货坐标特意取了不会和别的数字撞上的小数，日志里搜得到。
	testLat = 31.234567
	testLng = 121.456789
)

// fakeLocation 是假的 location：按 answer 作答，记下被问了几次。
type fakeLocation struct {
	mu     sync.Mutex
	calls  int
	last   *locationv1.CheckDeliveryRequest
	answer func(ctx context.Context) (*locationv1.CheckDeliveryResponse, error)
}

func (f *fakeLocation) CheckDelivery(ctx context.Context, in *locationv1.CheckDeliveryRequest, _ ...grpc.CallOption) (*locationv1.CheckDeliveryResponse, error) {
	f.mu.Lock()
	f.calls++
	f.last = in
	answer := f.answer
	f.mu.Unlock()
	return answer(ctx)
}

func (f *fakeLocation) set(answer func(ctx context.Context) (*locationv1.CheckDeliveryResponse, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answer = answer
}

func (f *fakeLocation) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// inRange 答“在范围内”，门店属于 merchant。
func inRange(merchant int64) func(context.Context) (*locationv1.CheckDeliveryResponse, error) {
	return func(context.Context) (*locationv1.CheckDeliveryResponse, error) {
		return &locationv1.CheckDeliveryResponse{Deliverable: true, ZoneVersion: 9, MerchantId: merchant}, nil
	}
}

func answerErr(err error) func(context.Context) (*locationv1.CheckDeliveryResponse, error) {
	return func(context.Context) (*locationv1.CheckDeliveryResponse, error) { return nil, err }
}

func newDeliveryEnv(t *testing.T) (*env, *fakeLocation) {
	t.Helper()
	loc := &fakeLocation{answer: inRange(fakeMerchant)}
	return newEnvWith(t, envOptions{location: loc}), loc
}

func deliveryReq(userID int64, key string) *orderv1.SubmitOrderRequest {
	req := submitReq(userID, key, items(skuA, 2))
	req.Delivery = &orderv1.Delivery{StoreId: testStore, Lat: testLat, Lng: testLng}
	return req
}

// submittedOf 解出受理时为 orderID 发出的 order.submit 消息。
func (e *env) submittedOf(t *testing.T, orderID int64) *eventv1.OrderSubmitted {
	t.Helper()
	m, err := eventx.UnmarshalOrderSubmitted(e.submitMessage(t, orderID).Value)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// paidEvent 返回 orderID 的 paid 事件。
func (e *env) paidEvent(t *testing.T, orderID int64) *eventv1.OrderPaid {
	t.Helper()
	for _, ev := range e.allEvents(t) {
		if ev.GetOrderId() == orderID && ev.GetPaid() != nil {
			return ev.GetPaid()
		}
	}
	t.Fatalf("no paid event for order %d", orderID)
	return nil
}

// 不带配送的订单不问 location，消息、订单库、paid 事件里都没有配送信息，请求哈希和以前一样。
// 这是设计文档 10b 第 1 节的约束：现有的压测、故障场景和评测集都是这样的订单。
func TestOrderWithoutDeliveryNeverAsksLocation(t *testing.T) {
	t.Parallel()
	loc := &fakeLocation{answer: answerErr(errors.New("location must not be called for an order without delivery"))}
	e := newEnvWith(t, envOptions{location: loc})

	o := e.mustPending(t, 1, "k")
	if _, err := e.pay(t, o.GetOrderId(), 501, o.GetTotal().GetAmount(), true); err != nil {
		t.Fatal(err)
	}
	if n := loc.callCount(); n != 0 {
		t.Errorf("location was called %d times, want 0", n)
	}
	sub := e.submittedOf(t, o.GetOrderId())
	if sub.GetDelivery() != nil {
		t.Errorf("order.submit carries delivery %v, want none", sub.GetDelivery())
	}
	sorted, err := validateSubmit(submitReq(1, "k", items(skuA, 2)))
	if err != nil {
		t.Fatal(err)
	}
	if want := requestHash(sorted); !bytes.Equal(sub.GetRequestHash(), want) {
		t.Error("request hash of an order without delivery changed")
	}
	if _, ok, err := e.store.GetDelivery(t.Context(), o.GetOrderId()); err != nil || ok {
		t.Errorf("GetDelivery = ok %v, err %v; want no row", ok, err)
	}
	if d := e.paidEvent(t, o.GetOrderId()).GetDelivery(); d != nil {
		t.Errorf("paid event carries delivery %v, want none", d)
	}
}

// 在范围内：受理、落库，配送信息跟到订单库和 paid 事件。
func TestDeliveryInRangeFollowsTheOrderToPaid(t *testing.T) {
	t.Parallel()
	e, loc := newDeliveryEnv(t)

	resp, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k"))
	if err != nil {
		t.Fatal(err)
	}
	id := resp.GetOrder().GetOrderId()
	if got := loc.last; got.GetStoreId() != testStore || got.GetDestination().GetLat() != testLat || got.GetDestination().GetLng() != testLng {
		t.Errorf("location was asked %v", got)
	}
	e.mustLand(t, id)
	stored := e.load(t, id)
	wantStatus(t, stored, orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)

	d, ok, err := e.store.GetDelivery(t.Context(), id)
	if err != nil || !ok {
		t.Fatalf("GetDelivery = ok %v, err %v", ok, err)
	}
	if d.StoreID != testStore || d.Lat != testLat || d.Lng != testLng || !d.Checked || d.ZoneVersion != 9 || d.StoreMerchantID != fakeMerchant {
		t.Errorf("stored delivery = %+v", d)
	}

	if _, err := e.pay(t, id, 501, stored.TotalAmount, true); err != nil {
		t.Fatal(err)
	}
	pd := e.paidEvent(t, id).GetDelivery()
	if pd.GetStoreId() != testStore || pd.GetLat() != testLat || pd.GetLng() != testLng {
		t.Errorf("paid event delivery = %v", pd)
	}

	// 重复投递落库消息：订单行已经在了，配送信息不重复写、不报错。
	e.mustLand(t, id)
	if n := e.count(t, "order_delivery", "order_id = ?", id); n != 1 {
		t.Errorf("order_delivery rows = %d, want 1", n)
	}
}

// location 明确的拒绝：不在范围内、门店不存在、参数不合法。都在 Hold 之前，闸门没有动、没有发消息。
func TestDeliveryRejectedBeforeHold(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		answer func(context.Context) (*locationv1.CheckDeliveryResponse, error)
		code   codes.Code
		reason string
	}{
		{"out of range", func(context.Context) (*locationv1.CheckDeliveryResponse, error) {
			return &locationv1.CheckDeliveryResponse{Deliverable: false, ZoneVersion: 9, MerchantId: fakeMerchant}, nil
		}, codes.FailedPrecondition, errx.ReasonOutOfDeliveryRange},
		{
			"store not found", answerErr(errx.New(codes.NotFound, errx.ReasonStoreNotFound, "store 7 has no delivery zone")),
			codes.NotFound, errx.ReasonStoreNotFound,
		},
		{
			"location rejects the argument", answerErr(errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument, "destination (31.234567, 121.456789) is bad")),
			codes.InvalidArgument, errx.ReasonInvalidArgument,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e, loc := newDeliveryEnv(t)
			loc.set(tt.answer)
			_, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k"))
			wantErr(t, err, tt.code, tt.reason)
			// location 的错误信息不透传：它可能带着坐标。
			if strings.Contains(err.Error(), "31.23") {
				t.Errorf("error message leaks the destination: %v", err)
			}
			if n := len(e.sender.records(testSubmitTopic)); n != 0 {
				t.Errorf("submit messages = %d, want 0", n)
			}
			// 什么都没发生：用同一个幂等键、location 改口之后可以正常下单，闸门里只有这一次的占用
			// （被拒的那次要是碰过闸门，这里会是重复的幂等键或者多扣的库存）。
			loc.set(inRange(fakeMerchant))
			if _, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k")); err != nil {
				t.Fatalf("retry after the rejection: %v", err)
			}
			e.wantGate(t, skuA, 998, 2)
			if n := len(e.sender.records(testSubmitTopic)); n != 1 {
				t.Errorf("submit messages after the retry = %d, want 1", n)
			}
		})
	}
}

// 请求本身不合法的配送信息不问 location。
func TestDeliveryValidation(t *testing.T) {
	t.Parallel()
	e, loc := newDeliveryEnv(t)
	nan := 0.0
	nan /= nan
	for name, d := range map[string]*orderv1.Delivery{
		"zero store":     {StoreId: 0, Lat: testLat, Lng: testLng},
		"negative store": {StoreId: -1, Lat: testLat, Lng: testLng},
		"lat too large":  {StoreId: testStore, Lat: 90.01, Lng: testLng},
		"lng too small":  {StoreId: testStore, Lat: testLat, Lng: -180.01},
		"nan":            {StoreId: testStore, Lat: nan, Lng: testLng},
	} {
		req := submitReq(1, "k-"+name, items(skuA, 1))
		req.Delivery = d
		_, err := e.svc.SubmitOrder(t.Context(), req)
		wantErr(t, err, codes.InvalidArgument, errx.ReasonInvalidArgument)
	}
	if n := loc.callCount(); n != 0 {
		t.Errorf("location was called %d times for invalid requests, want 0", n)
	}
}

// location 问不到（不可用、超时、被边车摘除、内部错误）：放行，订单上记着没有校验，照常落库、支付、带给派单。
func TestDeliveryUnreachableLocationIsAdmittedUnchecked(t *testing.T) {
	t.Parallel()
	for name, lerr := range map[string]error{
		"unavailable":       status.Error(codes.Unavailable, "no healthy upstream"),
		"hop deadline":      status.Error(codes.DeadlineExceeded, "context deadline exceeded"),
		"internal":          status.Error(codes.Internal, "boom"),
		"location degraded": errx.Degraded(errx.ReasonFeatureDisabled, "off"),
		"plain error":       errors.New("connection refused"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e, loc := newDeliveryEnv(t)
			loc.set(answerErr(lerr))
			resp, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k"))
			if err != nil {
				t.Fatalf("SubmitOrder with location failing: %v", err)
			}
			id := resp.GetOrder().GetOrderId()
			e.mustLand(t, id)
			stored := e.load(t, id)
			wantStatus(t, stored, orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
			d, ok, err := e.store.GetDelivery(t.Context(), id)
			if err != nil || !ok {
				t.Fatalf("GetDelivery = ok %v, err %v", ok, err)
			}
			if d.Checked || d.ZoneVersion != 0 || d.StoreMerchantID != 0 || d.StoreID != testStore {
				t.Errorf("stored delivery = %+v, want unchecked", d)
			}
			if _, err := e.pay(t, id, 501, stored.TotalAmount, true); err != nil {
				t.Fatal(err)
			}
			if pd := e.paidEvent(t, id).GetDelivery(); pd.GetStoreId() != testStore {
				t.Errorf("paid event delivery = %v", pd)
			}
		})
	}
}

// 开关关着、或者没有配置 location：不发起调用，放行并记下没有校验。打开之后恢复校验。
func TestDeliverySwitchOffSkipsTheCall(t *testing.T) {
	t.Parallel()
	loc := &fakeLocation{answer: func(context.Context) (*locationv1.CheckDeliveryResponse, error) {
		return &locationv1.CheckDeliveryResponse{Deliverable: false}, nil
	}}
	set := degrade.New("order", slog.New(slog.DiscardHandler))
	e := newEnvWith(t, envOptions{location: loc, degrade: set})
	if err := set.SetMode(SwitchDeliveryCheck, degrade.ModeOff); err != nil {
		t.Fatal(err)
	}
	resp, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k"))
	if err != nil {
		t.Fatalf("SubmitOrder with the switch off: %v", err)
	}
	if n := loc.callCount(); n != 0 {
		t.Errorf("location was called %d times with the switch off, want 0", n)
	}
	if d := e.submittedOf(t, resp.GetOrder().GetOrderId()).GetDelivery(); d == nil || d.GetChecked() {
		t.Errorf("order.submit delivery = %v, want unchecked", d)
	}
	// 开关只管“问不到”：打开之后，location 说不在范围里的照样拒绝。
	if err := set.SetMode(SwitchDeliveryCheck, degrade.ModeAuto); err != nil {
		t.Fatal(err)
	}
	_, err = e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k2"))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonOutOfDeliveryRange)

	// 没有配置 location 的服务：同样放行。
	bare := newEnv(t)
	resp, err = bare.svc.SubmitOrder(t.Context(), deliveryReq(1, "k"))
	if err != nil {
		t.Fatalf("SubmitOrder without location: %v", err)
	}
	if d := bare.submittedOf(t, resp.GetOrder().GetOrderId()).GetDelivery(); d == nil || d.GetChecked() {
		t.Errorf("order.submit delivery = %v, want unchecked", d)
	}
}

// 下单请求自己被取消时不放行：往下走也是失败，而且不该把“调用方走了”记成“location 问不到”。
func TestDeliveryCallerCancelledIsNotAdmitted(t *testing.T) {
	t.Parallel()
	e, loc := newDeliveryEnv(t)
	ctx, cancel := context.WithCancel(t.Context())
	loc.set(func(ctx context.Context) (*locationv1.CheckDeliveryResponse, error) {
		cancel()
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	})
	_, err := e.svc.SubmitOrder(ctx, deliveryReq(1, "k"))
	if status.Code(err) != codes.Canceled {
		t.Fatalf("err = %v, want Canceled", err)
	}
	if n := e.sender.sendCount(); n != 0 {
		t.Errorf("sends = %d, want 0", n)
	}
	// 闸门没有动过：之后用同一个幂等键下单，只有这一次的占用。
	loc.set(inRange(fakeMerchant))
	if _, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k")); err != nil {
		t.Fatal(err)
	}
	e.wantGate(t, skuA, 998, 2)
}

// 配送信息算在幂等键对应的请求内容里：同一个键换了门店、换了地址、加上或去掉配送，都是另一个请求。
// 原样重放拿回原来的订单。
func TestDeliveryIsPartOfTheIdempotentRequest(t *testing.T) {
	t.Parallel()
	e, _ := newDeliveryEnv(t)
	first, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k"))
	if err != nil {
		t.Fatal(err)
	}
	again, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k"))
	if err != nil {
		t.Fatal(err)
	}
	if again.GetOrder().GetOrderId() != first.GetOrder().GetOrderId() {
		t.Errorf("replay returned order %d, want %d", again.GetOrder().GetOrderId(), first.GetOrder().GetOrderId())
	}
	for name, mutate := range map[string]func(*orderv1.SubmitOrderRequest){
		"another store":   func(r *orderv1.SubmitOrderRequest) { r.Delivery.StoreId = testStore + 1 },
		"another address": func(r *orderv1.SubmitOrderRequest) { r.Delivery.Lat += 0.001 },
		"no delivery":     func(r *orderv1.SubmitOrderRequest) { r.Delivery = nil },
	} {
		req := deliveryReq(1, "k")
		mutate(req)
		_, err := e.svc.SubmitOrder(t.Context(), req)
		if !errx.Is(err, errx.ReasonIdempotencyKeyReused) {
			t.Errorf("%s: err = %v, want IDEMPOTENCY_KEY_REUSED", name, err)
		}
	}
	e.wantGate(t, skuA, 998, 2)
	if n := len(e.sender.records(testSubmitTopic)); n != 1 {
		t.Errorf("submit messages = %d, want 1", n)
	}
}

// 已知的行为（设计文档 10b 的 4.2）：校验排在 Hold 前面，重放时范围已经缩小的话，重放被拒绝；
// 原来的订单不受影响。
func TestDeliveryReplayAfterTheZoneShrankIsRejectedButTheOrderStays(t *testing.T) {
	t.Parallel()
	e, loc := newDeliveryEnv(t)
	first, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k"))
	if err != nil {
		t.Fatal(err)
	}
	id := first.GetOrder().GetOrderId()
	loc.set(func(context.Context) (*locationv1.CheckDeliveryResponse, error) {
		return &locationv1.CheckDeliveryResponse{Deliverable: false, ZoneVersion: 10}, nil
	})
	_, err = e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k"))
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonOutOfDeliveryRange)
	e.mustLand(t, id)
	wantStatus(t, e.load(t, id), orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
	e.wantGate(t, skuA, 998, 2)
}

// 门店不属于商品所在的商家：预占成功之后才看得出来，订单置为 FAILED，failed 事件让库存释放预占、归还占用。
// 重复投递不会把它推回去。
func TestDeliveryStoreOfAnotherMerchantFailsTheOrder(t *testing.T) {
	t.Parallel()
	e, loc := newDeliveryEnv(t)
	loc.set(inRange(fakeMerchant + 1))
	resp, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k"))
	if err != nil {
		t.Fatal(err)
	}
	id := resp.GetOrder().GetOrderId()
	e.mustLand(t, id)
	stored := e.load(t, id)
	wantStatus(t, stored, orderv1.OrderStatus_ORDER_STATUS_FAILED)
	if stored.FailReason != errx.ReasonStoreMerchantMismatch {
		t.Errorf("fail reason = %q, want %s", stored.FailReason, errx.ReasonStoreMerchantMismatch)
	}
	e.wantEvents(t, id, "failed")
	e.consumeEvents(t)
	e.wantGate(t, skuA, 1000, 0)
	e.wantBalanced(t, skuA)

	e.mustLand(t, id)
	wantStatus(t, e.load(t, id), orderv1.OrderStatus_ORDER_STATUS_FAILED)
	e.wantEvents(t, id, "failed")
}

// 放行的订单（没问到 location）不核对商家：没有可比的东西。location 不知道门店的商家（0）时也不核对。
func TestDeliveryMerchantIsNotCheckedWithoutAnAnswer(t *testing.T) {
	t.Parallel()
	for name, answer := range map[string]func(context.Context) (*locationv1.CheckDeliveryResponse, error){
		"unchecked":        answerErr(status.Error(codes.Unavailable, "down")),
		"merchant unknown": inRange(0),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e, loc := newDeliveryEnv(t)
			loc.set(answer)
			resp, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k"))
			if err != nil {
				t.Fatal(err)
			}
			e.mustLand(t, resp.GetOrder().GetOrderId())
			wantStatus(t, e.load(t, resp.GetOrder().GetOrderId()), orderv1.OrderStatus_ORDER_STATUS_PENDING_PAYMENT)
		})
	}
}

// 落库消息里的配送信息不合法（上游有缺陷）：重试也没用，进死信，不落库。
func TestLandRejectsBadDeliveryInTheMessage(t *testing.T) {
	t.Parallel()
	base := func() *eventv1.OrderSubmitted {
		e, _ := newDeliveryEnv(t)
		resp, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "k"))
		if err != nil {
			t.Fatal(err)
		}
		return e.submittedOf(t, resp.GetOrder().GetOrderId())
	}()
	for name, mutate := range map[string]func(*eventv1.SubmittedDelivery){
		"zero store": func(d *eventv1.SubmittedDelivery) { d.StoreId = 0 },
		"bad lat":    func(d *eventv1.SubmittedDelivery) { d.Lat = 91 },
		"bad lng":    func(d *eventv1.SubmittedDelivery) { d.Lng = 181 },
	} {
		m := proto.Clone(base).(*eventv1.OrderSubmitted)
		mutate(m.GetDelivery())
		if _, err := orderFromSubmitted(m); !errors.Is(err, ErrInvalidEvent) {
			t.Errorf("%s: err = %v, want ErrInvalidEvent", name, err)
		}
	}
}

// 收货坐标不进日志：受理、落库、支付、各种拒绝的日志里都搜不到它。
func TestDeliveryDestinationIsNeverLogged(t *testing.T) {
	t.Parallel()
	var buf syncBuffer
	loc := &fakeLocation{answer: inRange(fakeMerchant)}
	e := newEnvWith(t, envOptions{location: loc, logHandler: slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})})

	resp, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "ok"))
	if err != nil {
		t.Fatal(err)
	}
	id := resp.GetOrder().GetOrderId()
	e.mustLand(t, id)
	if _, err := e.pay(t, id, 501, e.load(t, id).TotalAmount, true); err != nil {
		t.Fatal(err)
	}
	loc.set(inRange(fakeMerchant + 1))
	resp, err = e.svc.SubmitOrder(t.Context(), deliveryReq(1, "mismatch"))
	if err != nil {
		t.Fatal(err)
	}
	e.mustLand(t, resp.GetOrder().GetOrderId())
	loc.set(answerErr(status.Error(codes.Unavailable, "down")))
	if _, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "unchecked")); err != nil {
		t.Fatal(err)
	}
	loc.set(func(context.Context) (*locationv1.CheckDeliveryResponse, error) {
		return &locationv1.CheckDeliveryResponse{}, nil
	})
	if _, err := e.svc.SubmitOrder(t.Context(), deliveryReq(1, "out")); err == nil {
		t.Fatal("out of range order was admitted")
	}

	logs := buf.String()
	if logs == "" {
		t.Fatal("nothing was logged, the check below would pass vacuously")
	}
	for _, needle := range []string{"31.234", "121.456"} {
		if strings.Contains(logs, needle) {
			t.Errorf("logs contain the destination (%s)", needle)
		}
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
