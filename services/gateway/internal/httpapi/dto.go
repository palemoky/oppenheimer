// 本文件把下游的 proto 消息转换成对外的类型。
// 对外类型由 api/openapi/gateway.yaml 生成（oas 包），这里只保留转换逻辑。

package httpapi

import (
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/common/v1"
	inventoryv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/inventory/v1"
	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	orderindexv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/orderindex/v1"
	paymentv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/payment/v1"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi/oas"
)

// parseID 解析路径参数里的 ID，要求为正整数。
func parseID(s string) (int64, bool) {
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil && n > 0
}

func toMoney(m *commonv1.Money) oas.Money {
	return oas.Money{Amount: m.GetAmount(), Currency: m.GetCurrency()}
}

func toOrder(o *orderv1.Order) oas.Order {
	d := oas.Order{
		OrderId:    oas.ID(o.GetOrderId()),
		UserId:     oas.ID(o.GetUserId()),
		Status:     oas.OrderStatus(enumName(o.GetStatus().String(), "ORDER_STATUS_")),
		Total:      toMoney(o.GetTotal()),
		Items:      make([]oas.OrderItem, 0, len(o.GetItems())),
		CreateTime: utc(o.GetCreateTime()),
		ExpireTime: utc(o.GetExpireTime()),
	}
	for _, it := range o.GetItems() {
		d.Items = append(d.Items, oas.OrderItem{
			SkuId:     oas.ID(it.GetSkuId()),
			Quantity:  it.GetQuantity(),
			UnitPrice: toMoney(it.GetUnitPrice()),
			Discount:  optMoney(it.GetDiscount()),
		})
	}
	if o.GetPayTime() != nil {
		t := utc(o.GetPayTime())
		d.PayTime = &t
	}
	// 没有用券的订单和以前一样，没有这两个字段。
	d.UserCouponId = optID(o.GetUserCouponId())
	d.Discount = optMoney(o.GetDiscount())
	if cs := o.GetCoupons(); len(cs) > 0 {
		out := make([]oas.CouponDiscount, 0, len(cs))
		for _, oc := range cs {
			out = append(out, oas.CouponDiscount{UserCouponId: oas.ID(oc.GetUserCouponId()), Discount: toMoney(oc.GetDiscount())})
		}
		d.Coupons = &out
	}
	if r := o.GetFailReason(); r != "" {
		d.FailReason = &r
	}
	return d
}

// optMoney 把可以没有的金额转成对外的可选字段：下游没给时不出现。
func optMoney(m *commonv1.Money) *oas.Money {
	if m == nil {
		return nil
	}
	v := toMoney(m)
	return &v
}

// optID 把可以没有的 ID 转成对外的可选字段：0 表示没有。
func optID(id int64) *oas.ID {
	if id <= 0 {
		return nil
	}
	v := oas.ID(id)
	return &v
}

func toPayment(p *paymentv1.Payment) oas.Payment {
	return oas.Payment{
		PaymentId:  oas.ID(p.GetPaymentId()),
		OrderId:    oas.ID(p.GetOrderId()),
		UserId:     oas.ID(p.GetUserId()),
		Status:     oas.PaymentStatus(enumName(p.GetStatus().String(), "PAYMENT_STATUS_")),
		Amount:     toMoney(p.GetAmount()),
		CreateTime: utc(p.GetCreateTime()),
		Notified:   p.GetNotified(),
		// 没有退过款的支付单和以前一样，没有这个字段。
		RefundedAmount: optMoney(p.GetRefundedAmount()),
	}
}

func toRefund(r *orderv1.Refund) oas.Refund {
	d := oas.Refund{
		RefundId:   oas.ID(r.GetRefundId()),
		OrderId:    oas.ID(r.GetOrderId()),
		UserId:     oas.ID(r.GetUserId()),
		Status:     oas.RefundStatus(enumName(r.GetStatus().String(), "REFUND_STATUS_")),
		Amount:     toMoney(r.GetAmount()),
		Items:      make([]oas.RefundItem, 0, len(r.GetItems())),
		CreateTime: utc(r.GetCreateTime()),
	}
	for _, it := range r.GetItems() {
		d.Items = append(d.Items, oas.RefundItem{SkuId: oas.ID(it.GetSkuId()), Quantity: it.GetQuantity(), Amount: toMoney(it.GetAmount())})
	}
	if reason := r.GetFailReason(); reason != "" {
		d.FailReason = &reason
	}
	if r.GetCompleteTime() != nil {
		t := utc(r.GetCompleteTime())
		d.CompleteTime = &t
	}
	return d
}

func toStock(s *inventoryv1.GetStockResponse) oas.Stock {
	return oas.Stock{
		SkuId: oas.ID(s.GetSkuId()),
		// 展示给买家的可售数不为负。inventory 返回的是真实值，超卖时是负数（ADR-0018：
		// 闸门放行的数量超过了 MySQL 里有的，由后台任务发现）；买家应当看到的是“没货”。
		Available: max(s.GetAvailable(), 0),
		Reserved:  s.GetReserved(),
		Sold:      s.GetSold(),
		UnitPrice: toMoney(s.GetUnitPrice()),
		Stale:     staleFlag(s.GetStale()),
	}
}

func toPoint(p *locationv1.Point) oas.Point {
	return oas.Point{Lat: p.GetLat(), Lng: p.GetLng()}
}

func toNearbyStores(r *locationv1.NearbyStoresResponse) oas.NearbyStoreList {
	out := oas.NearbyStoreList{Stores: make([]oas.NearbyStore, 0, len(r.GetStores()))}
	for _, h := range r.GetStores() {
		out.Stores = append(out.Stores, oas.NearbyStore{
			StoreId:    oas.ID(h.GetStoreId()),
			MerchantId: oas.ID(h.GetMerchantId()),
			Position:   toPoint(h.GetPosition()),
			DistanceM:  h.GetDistanceM(),
		})
	}
	return out
}

func toDeliveryCheck(storeID int64, r *locationv1.CheckDeliveryResponse) oas.DeliveryCheck {
	return oas.DeliveryCheck{
		StoreId:     oas.ID(storeID),
		Deliverable: r.GetDeliverable(),
		ZoneVersion: r.GetZoneVersion(),
	}
}

// staleFlag 只在是旧数时带上这个字段（ADR-0059）；平时的响应和以前一样，没有它。
func staleFlag(stale bool) *bool {
	if !stale {
		return nil
	}
	return &stale
}

// enumName 把 proto 枚举名转成对外的小写形式：ORDER_STATUS_PAID -> paid。
func enumName(name, prefix string) string {
	return strings.ToLower(strings.TrimPrefix(name, prefix))
}

func utc(t *timestamppb.Timestamp) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.AsTime().UTC()
}

func toMerchantOrder(o *orderindexv1.MerchantOrder) oas.MerchantOrder {
	d := oas.MerchantOrder{
		OrderId:    oas.ID(o.GetOrderId()),
		UserId:     oas.ID(o.GetUserId()),
		Status:     oas.OrderStatus(enumName(o.GetStatus().String(), "ORDER_STATUS_")),
		Total:      toMoney(o.GetTotal()),
		CreateTime: utc(o.GetCreateTime()),
	}
	if o.GetPayTime() != nil {
		t := utc(o.GetPayTime())
		d.PayTime = &t
	}
	return d
}

func toOrderSummary(o *orderv1.OrderSummary) oas.OrderSummary {
	d := oas.OrderSummary{
		OrderId:    oas.ID(o.GetOrderId()),
		Status:     oas.OrderStatus(enumName(o.GetStatus().String(), "ORDER_STATUS_")),
		Total:      toMoney(o.GetTotal()),
		CreateTime: utc(o.GetCreateTime()),
		ExpireTime: utc(o.GetExpireTime()),
	}
	if o.GetPayTime() != nil {
		t := utc(o.GetPayTime())
		d.PayTime = &t
	}
	return d
}
