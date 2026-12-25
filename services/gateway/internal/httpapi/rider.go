package httpapi

// 本文件是配送的接口（设计文档 10b）：骑手上报位置、下线、查手里的单、接单、拒绝、送达，以及用户查订单的配送进展。
// 它们都由 location 服务回答：位置走 LocationService，派单走 DispatchService（同一个进程、同一条连接）。
//
// 坐标是隐私（收货地址是用户的住址，骑手的位置也是）：只在请求和响应体里出现，不进日志、span 属性、指标标签和错误信息。
// span 上只记骑手号、城市（identify 里记）和订单号。

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi/oas"
)

// dispatch 返回派单服务的客户端；没有配 LOCATION_ADDR 时已写出 503 FEATURE_DISABLED（同 location）。
func (s *server) dispatch(c *gin.Context) (locationv1.DispatchServiceClient, bool) {
	if s.deps.Dispatch == nil {
		writeDegraded(c, errx.ReasonFeatureDisabled, "this feature is not available yet, retry later")
		return nil, false
	}
	return s.deps.Dispatch, true
}

// riderLocationBody 是上报位置的请求体。字段和规范的 RiderLocationReport 一样，只是坐标用指针：
// 生成的类型里 position、lat、lng 是值，缺了就是 0，而 (0, 0) 是一个合法的坐标（几内亚湾），
// 骑手会被悄悄地放到那里。缺了的要答 400。TestReportRiderLocationRejectsBadBody 核对这一点。
type riderLocationBody struct {
	Position *struct {
		Lat *float64 `json:"lat"`
		Lng *float64 `json:"lng"`
	} `json:"position"`
	ReportedAtMs int64 `json:"reported_at_ms"`
}

// ReportRiderLocation 实现 POST /api/v1/rider/location。
// 坐标的范围、reported_at_ms 太靠后由 location 校验（INVALID_ARGUMENT → 400）；这里只拦缺字段和不是正数的时间。
func (s *server) ReportRiderLocation(c *gin.Context) {
	loc, ok := s.location(c)
	if !ok {
		return
	}
	var req riderLocationBody
	if !decodeBody(c, &req, false) {
		return
	}
	if req.Position == nil || req.Position.Lat == nil || req.Position.Lng == nil {
		badRequest(c, "position with lat and lng is required")
		return
	}
	if req.ReportedAtMs <= 0 {
		badRequest(c, "reported_at_ms must be a positive Unix time in milliseconds")
		return
	}
	resp, err := loc.ReportRiderLocation(c.Request.Context(), &locationv1.ReportRiderLocationRequest{
		RiderId:      riderID(c),
		CityId:       riderCity(c),
		Position:     &locationv1.Point{Lat: *req.Position.Lat, Lng: *req.Position.Lng},
		ReportedAtMs: req.ReportedAtMs,
	})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	writeJSON(c, http.StatusOK, oas.RiderLocationAck{Accepted: resp.GetAccepted(), HasDispatch: resp.GetHasDispatch()})
}

// SetRiderOffline 实现 POST /api/v1/rider/offline。
func (s *server) SetRiderOffline(c *gin.Context) {
	loc, ok := s.location(c)
	if !ok {
		return
	}
	if _, err := loc.SetRiderOffline(c.Request.Context(), &locationv1.SetRiderOfflineRequest{
		RiderId: riderID(c),
		CityId:  riderCity(c),
	}); err != nil {
		s.writeGRPCError(c, err)
		return
	}
	writeNoContent(c)
}

// GetRiderDispatch 实现 GET /api/v1/rider/dispatch。骑手空闲时 dispatch 是 null。
func (s *server) GetRiderDispatch(c *gin.Context) {
	dsp, ok := s.dispatch(c)
	if !ok {
		return
	}
	resp, err := dsp.GetRiderDispatch(c.Request.Context(), &locationv1.GetRiderDispatchRequest{RiderId: riderID(c)})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	out := oas.RiderDispatchResult{}
	if d := resp.GetDispatch(); d != nil {
		otelx.SetOrder(c.Request.Context(), d.GetOrderId(), 0)
		out.Dispatch = new(toRiderDispatch(d))
	}
	writeJSON(c, http.StatusOK, out)
}

// AcceptDispatch 实现 POST /api/v1/rider/dispatches/{order_id}/accept。
func (s *server) AcceptDispatch(c *gin.Context, rawOrderID oas.OrderId) {
	orderID, attempt, ok := s.dispatchAction(c, rawOrderID)
	if !ok {
		return
	}
	dsp, ok := s.dispatch(c)
	if !ok {
		return
	}
	if _, err := dsp.AcceptDispatch(c.Request.Context(), &locationv1.AcceptDispatchRequest{
		OrderId: orderID, RiderId: riderID(c), Attempt: attempt,
	}); err != nil {
		s.writeGRPCError(c, err)
		return
	}
	writeNoContent(c)
}

// RejectDispatch 实现 POST /api/v1/rider/dispatches/{order_id}/reject。
func (s *server) RejectDispatch(c *gin.Context, rawOrderID oas.OrderId) {
	orderID, attempt, ok := s.dispatchAction(c, rawOrderID)
	if !ok {
		return
	}
	dsp, ok := s.dispatch(c)
	if !ok {
		return
	}
	if _, err := dsp.RejectDispatch(c.Request.Context(), &locationv1.RejectDispatchRequest{
		OrderId: orderID, RiderId: riderID(c), Attempt: attempt,
	}); err != nil {
		s.writeGRPCError(c, err)
		return
	}
	writeNoContent(c)
}

// dispatchAction 解析接单、拒绝共用的参数：路径里的订单号（派单号就是订单号）和请求体里的轮次。失败时已写出 400。
func (s *server) dispatchAction(c *gin.Context, rawOrderID oas.OrderId) (orderID int64, attempt int32, ok bool) {
	orderID, ok = pathID(c, "order_id", rawOrderID)
	if !ok {
		return 0, 0, false
	}
	otelx.SetOrder(c.Request.Context(), orderID, 0)
	var req oas.DispatchAttempt
	if !decodeBody(c, &req, false) {
		return 0, 0, false
	}
	if req.Attempt < 1 {
		badRequest(c, "attempt must be a positive integer")
		return 0, 0, false
	}
	return orderID, req.Attempt, true
}

// CompleteDispatch 实现 POST /api/v1/rider/dispatches/{order_id}/complete。
func (s *server) CompleteDispatch(c *gin.Context, rawOrderID oas.OrderId) {
	orderID, ok := pathID(c, "order_id", rawOrderID)
	if !ok {
		return
	}
	otelx.SetOrder(c.Request.Context(), orderID, 0)
	dsp, ok := s.dispatch(c)
	if !ok {
		return
	}
	if _, err := dsp.CompleteDispatch(c.Request.Context(), &locationv1.CompleteDispatchRequest{
		OrderId: orderID, RiderId: riderID(c),
	}); err != nil {
		s.writeGRPCError(c, err)
		return
	}
	writeNoContent(c)
}

// GetDelivery 实现 GET /api/v1/orders/{order_id}/delivery。
// location 按 user_id 核对订单是不是这个用户的，不是的和没有这一单一样答 DISPATCH_NOT_FOUND。
func (s *server) GetDelivery(c *gin.Context, rawOrderID oas.OrderId) {
	orderID, ok := pathID(c, "order_id", rawOrderID)
	if !ok {
		return
	}
	otelx.SetOrder(c.Request.Context(), orderID, userID(c))
	dsp, ok := s.dispatch(c)
	if !ok {
		return
	}
	resp, err := dsp.GetDispatch(c.Request.Context(), &locationv1.GetDispatchRequest{OrderId: orderID, UserId: userID(c)})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	if resp.GetDispatch() == nil {
		s.writeEmptyResponse(c, "GetDispatch")
		return
	}
	writeJSON(c, http.StatusOK, toDelivery(resp))
}

// writeNoContent 写出没有响应体的 204。
func writeNoContent(c *gin.Context) {
	c.Status(http.StatusNoContent)
	c.Writer.WriteHeaderNow()
}

// toDelivery 是用户看的配送进展，带门店和收货地址的位置，骑手已接单时带他最新的位置（ADR-0086）。
// 这一单是不是这个用户的由 location 判断，能走到这里的都是下单的人自己。
//
// 骑手的位置只在 accepted 时发出去。location 本来就只在这个状态带它；这里再守一道，
// 万一下游在别的状态带上了也不会发给用户（还没接单的、已经送完的骑手在哪，都不该让用户知道）。
func toDelivery(resp *locationv1.GetDispatchResponse) oas.Delivery {
	d := resp.GetDispatch()
	out := oas.Delivery{
		OrderId:       oas.ID(d.GetOrderId()),
		StoreId:       oas.ID(d.GetStoreId()),
		Status:        oas.DispatchStatus(enumName(d.GetStatus().String(), "DISPATCH_STATUS_")),
		StorePosition: toPoint(d.GetStorePosition()),
		Destination:   toPoint(d.GetDestination()),
		CreateTime:    msTime(d.GetCreatedAtMs()),
		UpdateTime:    msTime(d.GetUpdatedAtMs()),
	}
	// 派给了骑手但他还没接（offered）时不给用户看骑手号：他可能拒绝，这一单会改派给别人。
	switch d.GetStatus() {
	case locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED:
		if d.GetRiderId() != 0 {
			out.RiderId = new(oas.ID(d.GetRiderId()))
		}
		if loc := resp.GetRiderLocation(); loc.GetPosition() != nil {
			out.RiderLocation = &oas.RiderLocation{Position: toPoint(loc.GetPosition()), ReportTime: msTime(loc.GetReportedAtMs())}
		}
	case locationv1.DispatchStatus_DISPATCH_STATUS_DELIVERED:
		if d.GetRiderId() != 0 {
			out.RiderId = new(oas.ID(d.GetRiderId()))
		}
	case locationv1.DispatchStatus_DISPATCH_STATUS_FAILED:
		if r := d.GetFailReason(); r != "" {
			out.FailReason = &r
		}
	case locationv1.DispatchStatus_DISPATCH_STATUS_UNSPECIFIED, locationv1.DispatchStatus_DISPATCH_STATUS_PENDING,
		locationv1.DispatchStatus_DISPATCH_STATUS_OFFERED:
		// 没有骑手（或者还不算数），也没有失败原因。
	}
	return out
}

// toRiderDispatch 是骑手看的那一单，带门店和收货地址的位置。
func toRiderDispatch(d *locationv1.Dispatch) oas.RiderDispatch {
	out := oas.RiderDispatch{
		OrderId:       oas.ID(d.GetOrderId()),
		StoreId:       oas.ID(d.GetStoreId()),
		Status:        oas.DispatchStatus(enumName(d.GetStatus().String(), "DISPATCH_STATUS_")),
		Attempt:       d.GetAttempt(),
		StorePosition: toPoint(d.GetStorePosition()),
		Destination:   toPoint(d.GetDestination()),
		CreateTime:    msTime(d.GetCreatedAtMs()),
		UpdateTime:    msTime(d.GetUpdatedAtMs()),
	}
	if ms := d.GetOfferExpireAtMs(); ms != 0 {
		out.OfferExpireTime = new(msTime(ms))
	}
	return out
}

// msTime 把毫秒时间戳换成 UTC 时间；0 是零值。
func msTime(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}
