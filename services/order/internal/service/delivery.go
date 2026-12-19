package service

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/order/internal/store"
)

// 本文件是下单时的配送范围校验（设计文档 10b 第 4 节）。
//
// 只有请求里带了 delivery 的订单才走到这里；不带的订单不调 location、消息里不多字段、订单库里不多一行，
// 和加这个功能之前完全一样。
//
// 收货坐标是用户的住址：这里的日志、span、指标、错误信息里都不出现它。

// SwitchDeliveryCheck 是配送范围校验的降级开关的名字。
const SwitchDeliveryCheck = "delivery_check"

// DeliveryChecker 是 location 服务里这里用到的那一个方法，由 locationv1.LocationServiceClient 实现。
type DeliveryChecker interface {
	CheckDelivery(ctx context.Context, in *locationv1.CheckDeliveryRequest, opts ...grpc.CallOption) (*locationv1.CheckDeliveryResponse, error)
}

// 一次校验的结果（order.delivery_checks 的 result）。
const (
	deliveryDeliverable = "deliverable"
	deliveryOutOfRange  = "out_of_range"
	deliveryNoStore     = "store_not_found"
	// deliveryRejectedArg：location 说参数不合法。这里已经校验过坐标的范围，正常不会出现。
	deliveryRejectedArg = "invalid_argument"
	// deliveryUncheckedOff：没有问（开关关着，或者没有配置 location），放行。
	deliveryUncheckedOff = "unchecked_switch_off"
	// deliveryUncheckedUnavailable：问了，没问到（不可用、超时、被边车摘除），放行。
	deliveryUncheckedUnavailable = "unchecked_unavailable"
	// deliveryAborted：问的过程中这次下单请求自己被取消或者到了时限，没有受理。
	deliveryAborted = "aborted"
)

var (
	deliveryChecksCounter = otelx.Counter(meter, "order.delivery_checks", "Delivery range checks at admission, by result")
	deliveryCheckOpts     = optsByValue("result",
		deliveryDeliverable, deliveryOutOfRange, deliveryNoStore, deliveryRejectedArg,
		deliveryUncheckedOff, deliveryUncheckedUnavailable, deliveryAborted)
)

func deliveryChecked(ctx context.Context, result string) {
	if opt, ok := deliveryCheckOpts[result]; ok {
		deliveryChecksCounter.Add(ctx, 1, opt)
	}
}

// validateDelivery 校验请求里的配送信息。nil 是合法的：不带配送的订单。
func validateDelivery(d *orderv1.Delivery) error {
	if d == nil {
		return nil
	}
	if d.GetStoreId() <= 0 {
		return invalidArgument("delivery.store_id must be positive")
	}
	if !validCoordinate(d.GetLat(), d.GetLng()) {
		// 不把坐标的值写进错误信息。
		return invalidArgument("delivery destination is not a valid WGS84 coordinate: latitude must be in [-90, 90] and longitude in [-180, 180]")
	}
	return nil
}

// validCoordinate 写成“在范围内”的肯定形式：NaN 和任何数比较都是 false，落在不合法的一边。
func validCoordinate(lat, lng float64) bool {
	return lat >= -90 && lat <= 90 && lng >= -180 && lng <= 180
}

// checkDelivery 在受理之前问 location 收货地址在不在门店的配送范围里。在 Hold 之前调用：被拒绝时什么都还没有发生。
//
// d 为 nil（不带配送的订单）时什么都不做，返回 nil、nil。否则：
//   - 在范围内：返回 Checked 为 true 的配送信息，带着范围的版本和门店所属的商家。
//   - 不在范围内、门店不存在（或者没有配送范围）：返回错误，不受理。这两个是 location 明确的答复。
//   - 问不到（location 不可用、超时、被边车摘除），或者开关关着、没有配置 location：**放行**，返回 Checked 为 false
//     的配送信息。配送范围是“愿不愿意送”的业务规则，不是库存那样的硬约束；location 坏了的时候宁可接几单
//     范围外的，也不让所有配送订单都下不了。放行的订单在订单库里记着 checked = 0，事后查得出是哪些。
//   - 这次请求自己被取消或者到了时限：返回错误。往下走 Hold 也是同样的结果，这里先停。
//
// 开关只管“问不到”。问到了、答的是不在范围里，一律拒绝，没有开关能放行。
//
// 问不到的时候不逐条记日志：location 坏着的时候每个配送订单都会走到这里。次数在指标上
// （order.delivery_checks{result="unchecked_unavailable"}），location 自己的故障由它的指标和边车的统计发现。
func (s *Service) checkDelivery(ctx context.Context, d *orderv1.Delivery) (*store.Delivery, error) {
	if d == nil {
		return nil, nil
	}
	otelx.SetStore(ctx, d.GetStoreId())
	out := &store.Delivery{StoreID: d.GetStoreId(), Lat: d.GetLat(), Lng: d.GetLng()}
	if s.location == nil || s.swDelivery.Off() {
		deliveryChecked(ctx, deliveryUncheckedOff)
		return out, nil
	}
	resp, err := s.location.CheckDelivery(ctx, &locationv1.CheckDeliveryRequest{
		StoreId:     d.GetStoreId(),
		Destination: &locationv1.Point{Lat: d.GetLat(), Lng: d.GetLng()},
	})
	switch {
	case err == nil && resp.GetDeliverable():
		deliveryChecked(ctx, deliveryDeliverable)
		out.Checked = true
		out.ZoneVersion = resp.GetZoneVersion()
		out.StoreMerchantID = resp.GetMerchantId()
		return out, nil
	case err == nil:
		deliveryChecked(ctx, deliveryOutOfRange)
		return nil, errx.New(codes.FailedPrecondition, errx.ReasonOutOfDeliveryRange,
			"the destination is outside the delivery range of store %d", d.GetStoreId())
	case errx.Is(err, errx.ReasonStoreNotFound):
		deliveryChecked(ctx, deliveryNoStore)
		return nil, errx.New(codes.NotFound, errx.ReasonStoreNotFound, "store %d does not deliver", d.GetStoreId())
	case errx.Code(err) == codes.InvalidArgument:
		// 不透传 location 的错误信息：它是给 order 看的，而且以后可能带上参数的值。
		deliveryChecked(ctx, deliveryRejectedArg)
		return nil, invalidArgument("delivery was rejected by the location service")
	case ctx.Err() != nil:
		deliveryChecked(ctx, deliveryAborted)
		return nil, status.FromContextError(ctx.Err()).Err()
	default:
		deliveryChecked(ctx, deliveryUncheckedUnavailable)
		return out, nil
	}
}

// deliveryStatus 是配送范围校验当前的状态，给 GET /degrade 用。
func (s *Service) deliveryStatus() degrade.Status {
	if s.location == nil {
		return degrade.Status{Degraded: true, Detail: "location is not configured: delivery orders are admitted unchecked"}
	}
	return degrade.Status{}
}

// hashDelivery 把配送信息算进请求哈希：同一个幂等键换了门店或者收货地址是另一个请求。
// 前面的一个字节把它和商品明细（12 字节一组）分开；不带配送的请求不调用它，哈希和以前一样。
func hashDelivery(h interface{ Write([]byte) (int, error) }, d *store.Delivery) {
	var buf [1 + 8 + 8 + 8]byte
	buf[0] = 'D'
	binary.BigEndian.PutUint64(buf[1:9], uint64(d.StoreID)) //nolint:gosec // 已校验为正数
	binary.BigEndian.PutUint64(buf[9:17], math.Float64bits(d.Lat))
	binary.BigEndian.PutUint64(buf[17:25], math.Float64bits(d.Lng))
	_, _ = h.Write(buf[:])
}

// submitHash 是一个下单请求的哈希：商品明细，加上配送信息（有的话）和券号（有的话，从小到大）。
// 两样都没有时等于 requestHash(sorted)，和加这两个功能之前的哈希相同；只有一张券时和 8a 的相同，
// 升级前后同一个幂等键认得出同一个请求。
func submitHash(sorted []store.Item, d *store.Delivery, couponIDs []int64) []byte {
	if d == nil && len(couponIDs) == 0 {
		return requestHash(sorted)
	}
	h := sha256.New()
	hashItems(h, sorted)
	if d != nil {
		hashDelivery(h, d)
	}
	for _, id := range couponIDs {
		hashCoupon(h, id)
	}
	return h.Sum(nil)
}

// submittedDelivery 把配送信息放进 order.submit 的消息。
func submittedDelivery(d *store.Delivery) *eventv1.SubmittedDelivery {
	if d == nil {
		return nil
	}
	return &eventv1.SubmittedDelivery{
		StoreId: d.StoreID, Lat: d.Lat, Lng: d.Lng,
		Checked: d.Checked, ZoneVersion: d.ZoneVersion, StoreMerchantId: d.StoreMerchantID,
	}
}

// deliveryFromSubmitted 校验并取出消息里的配送信息。没有时返回 nil、nil。
func deliveryFromSubmitted(m *eventv1.SubmittedDelivery) (*store.Delivery, error) {
	if m == nil {
		return nil, nil
	}
	if m.GetStoreId() <= 0 || !validCoordinate(m.GetLat(), m.GetLng()) || m.GetZoneVersion() < 0 || m.GetStoreMerchantId() < 0 {
		return nil, fmt.Errorf("bad delivery (store %d)", m.GetStoreId())
	}
	return &store.Delivery{
		StoreID: m.GetStoreId(), Lat: m.GetLat(), Lng: m.GetLng(),
		Checked: m.GetChecked(), ZoneVersion: m.GetZoneVersion(), StoreMerchantID: m.GetStoreMerchantId(),
	}, nil
}

// expectedMerchant 返回这笔订单的商家应当是谁：受理时 location 说的门店所属的商家。
// 0 表示不核对：订单不带配送，或者受理时没有问到 location，或者 location 不知道这家门店的商家。
func expectedMerchant(d *store.Delivery) int64 {
	if d == nil || !d.Checked {
		return 0
	}
	return d.StoreMerchantID
}

// paidDelivery 把配送信息放进 paid 事件，带给派单。
func paidDelivery(d *store.Delivery) *eventv1.PaidDelivery {
	return &eventv1.PaidDelivery{StoreId: d.StoreID, Lat: d.Lat, Lng: d.Lng}
}
