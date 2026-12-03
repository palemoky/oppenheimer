package dispatch

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
)

// Server 实现 DispatchService：用户查配送的进展，骑手取单、接单、拒绝、送达。
//
// 这几个接口只碰 MySQL。位置索引（Redis）不可用时它们照常：已经派出去的单照样能接、能送达（设计文档 10b 的 5.5），
// 只是 rider:busy 的提示改不了，由对账补上。
type Server struct {
	locationv1.UnimplementedDispatchServiceServer
	e *Engine
}

// NewServer 创建 DispatchService 的实现。
func NewServer(e *Engine) *Server { return &Server{e: e} }

func invalid(format string, args ...any) error {
	return errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument, format, args...)
}

// notOffered 是骑手的动作晚了一步时的答复。它是正常的结果（超时改派和骑手的答复本来就在赛跑），不把 span 标成 Error。
func notOffered(ctx context.Context) error {
	otelx.SetReason(ctx, errx.ReasonDispatchNotOffered)
	return errx.New(codes.FailedPrecondition, errx.ReasonDispatchNotOffered,
		"the dispatch is no longer offered to this rider in this attempt")
}

func statusPB(s Status) locationv1.DispatchStatus {
	switch s {
	case StatusPending:
		return locationv1.DispatchStatus_DISPATCH_STATUS_PENDING
	case StatusOffered:
		return locationv1.DispatchStatus_DISPATCH_STATUS_OFFERED
	case StatusAccepted:
		return locationv1.DispatchStatus_DISPATCH_STATUS_ACCEPTED
	case StatusDelivered:
		return locationv1.DispatchStatus_DISPATCH_STATUS_DELIVERED
	case StatusFailed:
		return locationv1.DispatchStatus_DISPATCH_STATUS_FAILED
	default:
		return locationv1.DispatchStatus_DISPATCH_STATUS_UNSPECIFIED
	}
}

// toPB 转成对外的样子。withPositions 为 true 时带上门店和收货地址的位置（只给骑手）。
func toPB(d *Dispatch, withPositions bool) *locationv1.Dispatch {
	out := &locationv1.Dispatch{
		OrderId: d.OrderID, StoreId: d.StoreID, Status: statusPB(d.Status), Attempt: d.Attempt, RiderId: d.RiderID,
		FailReason: d.FailReason, CreatedAtMs: d.CreatedAt.UnixMilli(), UpdatedAtMs: d.UpdatedAt.UnixMilli(),
	}
	if d.Status == StatusOffered && !d.OfferExpireAt.IsZero() {
		out.OfferExpireAtMs = d.OfferExpireAt.UnixMilli()
	}
	if withPositions {
		out.StorePosition = &locationv1.Point{Lat: d.StoreLat, Lng: d.StoreLng}
		out.Destination = &locationv1.Point{Lat: d.DestLat, Lng: d.DestLng}
	}
	return out
}

// GetDispatch 实现 DispatchService。
func (s *Server) GetDispatch(ctx context.Context, req *locationv1.GetDispatchRequest) (*locationv1.GetDispatchResponse, error) {
	if req.GetOrderId() <= 0 || req.GetUserId() <= 0 {
		return nil, invalid("order_id and user_id must be positive")
	}
	otelx.SetOrder(ctx, req.GetOrderId(), req.GetUserId())
	d, err := s.e.st.Get(ctx, req.GetOrderId())
	// 别人的订单和没有这一单是同一个答案：不让人拿订单号试出“这一单存在”。
	if errors.Is(err, ErrNotFound) || (err == nil && d.UserID != req.GetUserId()) {
		otelx.SetReason(ctx, errx.ReasonDispatchNotFound)
		return nil, errx.New(codes.NotFound, errx.ReasonDispatchNotFound, "no dispatch for order %d", req.GetOrderId())
	}
	if err != nil {
		return nil, err
	}
	return &locationv1.GetDispatchResponse{Dispatch: toPB(d, false)}, nil
}

// GetRiderDispatch 实现 DispatchService。
func (s *Server) GetRiderDispatch(ctx context.Context, req *locationv1.GetRiderDispatchRequest) (*locationv1.GetRiderDispatchResponse, error) {
	if req.GetRiderId() <= 0 {
		return nil, invalid("rider_id must be positive, got %d", req.GetRiderId())
	}
	d, err := s.e.st.OfRider(ctx, req.GetRiderId())
	if errors.Is(err, ErrNotFound) {
		return &locationv1.GetRiderDispatchResponse{}, nil
	}
	if err != nil {
		return nil, err
	}
	otelx.SetRider(ctx, req.GetRiderId(), d.CityID)
	otelx.SetOrder(ctx, d.OrderID, d.UserID)
	return &locationv1.GetRiderDispatchResponse{Dispatch: toPB(d, true)}, nil
}

// AcceptDispatch 实现 DispatchService。
func (s *Server) AcceptDispatch(ctx context.Context, req *locationv1.AcceptDispatchRequest) (*locationv1.AcceptDispatchResponse, error) {
	if req.GetOrderId() <= 0 || req.GetRiderId() <= 0 || req.GetAttempt() <= 0 {
		return nil, invalid("order_id, rider_id and attempt must be positive")
	}
	now := s.e.now()
	changed, d, err := s.e.st.Accept(ctx, req.GetOrderId(), req.GetRiderId(), req.GetAttempt(), now)
	if errors.Is(err, ErrNotOffered) {
		return nil, notOffered(ctx)
	}
	if err != nil {
		return nil, err
	}
	otelx.SetRider(ctx, req.GetRiderId(), d.CityID)
	otelx.SetOrder(ctx, d.OrderID, d.UserID)
	if changed {
		transitions.Add(ctx, 1, trAccepted)
		acceptDelay.Record(ctx, max(now.Sub(d.PaidAt), 0).Seconds())
	}
	return &locationv1.AcceptDispatchResponse{}, nil
}

// RejectDispatch 实现 DispatchService。
func (s *Server) RejectDispatch(ctx context.Context, req *locationv1.RejectDispatchRequest) (*locationv1.RejectDispatchResponse, error) {
	if req.GetOrderId() <= 0 || req.GetRiderId() <= 0 || req.GetAttempt() <= 0 {
		return nil, invalid("order_id, rider_id and attempt must be positive")
	}
	changed, d, err := s.e.st.Reject(ctx, req.GetOrderId(), req.GetRiderId(), req.GetAttempt(), s.e.now())
	if errors.Is(err, ErrNotOffered) {
		return nil, notOffered(ctx)
	}
	if err != nil {
		return nil, err
	}
	otelx.SetRider(ctx, req.GetRiderId(), d.CityID)
	otelx.SetOrder(ctx, d.OrderID, d.UserID)
	if changed {
		transitions.Add(ctx, 1, trRejected)
		s.e.released(ctx, d.CityID, req.GetRiderId())
	}
	return &locationv1.RejectDispatchResponse{}, nil
}

// CompleteDispatch 实现 DispatchService。
func (s *Server) CompleteDispatch(ctx context.Context, req *locationv1.CompleteDispatchRequest) (*locationv1.CompleteDispatchResponse, error) {
	if req.GetOrderId() <= 0 || req.GetRiderId() <= 0 {
		return nil, invalid("order_id and rider_id must be positive")
	}
	changed, d, err := s.e.st.Complete(ctx, req.GetOrderId(), req.GetRiderId(), s.e.now())
	if errors.Is(err, ErrNotOffered) {
		return nil, notOffered(ctx)
	}
	if err != nil {
		return nil, err
	}
	otelx.SetRider(ctx, req.GetRiderId(), d.CityID)
	otelx.SetOrder(ctx, d.OrderID, d.UserID)
	if changed {
		transitions.Add(ctx, 1, trDelivered)
		s.e.released(ctx, d.CityID, req.GetRiderId())
	}
	return &locationv1.CompleteDispatchResponse{}, nil
}
