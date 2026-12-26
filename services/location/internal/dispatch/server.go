package dispatch

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

// maxWatchers 是 TrackDispatches 一次最多问多少项。一批是一条 IN 查询加每个城市一次 Redis 往返，
// 上限让一次调用的代价有界。
const maxWatchers = 200

// Server 实现 DispatchService：用户查配送的进展，骑手取单、接单、拒绝、送达。
//
// 事实都在 MySQL。位置索引（Redis）不可用时它们照常：已经派出去的单照样能接、能送达（设计文档 10b 的 5.5），
// 只是 rider:busy 的提示改不了，由对账补上；用户查进展时拿不到骑手的位置，进展本身照常答（ADR-0086）。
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

// toPB 转成对外的样子，带着门店和收货地址的位置。所以它只能用在已经确认“这一单是他的”之后：
// 骑手手里的那一单，或者下单的人查自己的订单。
func toPB(d *Dispatch) *locationv1.Dispatch {
	out := &locationv1.Dispatch{
		OrderId: d.OrderID, StoreId: d.StoreID, Status: statusPB(d.Status), Attempt: d.Attempt, RiderId: d.RiderID,
		FailReason: d.FailReason, CreatedAtMs: d.CreatedAt.UnixMilli(), UpdatedAtMs: d.UpdatedAt.UnixMilli(),
	}
	if d.Status == StatusOffered && !d.OfferExpireAt.IsZero() {
		out.OfferExpireAtMs = d.OfferExpireAt.UnixMilli()
	}
	out.StorePosition = &locationv1.Point{Lat: d.StoreLat, Lng: d.StoreLng}
	out.Destination = &locationv1.Point{Lat: d.DestLat, Lng: d.DestLng}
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
	// 到这里已经确认是下单的人在问。别人的订单在上面就返回了，不会在位置索引上产生任何读。
	out := &locationv1.GetDispatchResponse{Dispatch: toPB(d)}
	if riderVisible(d) {
		out.RiderLocation = s.riderLocation(ctx, d)
		// 调用方自己放弃了（取消，或者它的时限到了）：那时答什么都没有人收，也不该把“没读到”当成“骑手不在线”答回去。
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// TrackDispatches 实现 DispatchService：一批 GetDispatch，规则逐项相同，代价是一条 SQL 加每个城市一次 Redis 往返。
//
// 它是一批，不在 span 上记订单号和用户号。
func (s *Server) TrackDispatches(ctx context.Context, req *locationv1.TrackDispatchesRequest) (*locationv1.TrackDispatchesResponse, error) {
	watchers := req.GetWatchers()
	if len(watchers) == 0 || len(watchers) > maxWatchers {
		return nil, invalid("watchers must have 1 to %d entries, got %d", maxWatchers, len(watchers))
	}
	orderIDs := make([]int64, len(watchers))
	for i, w := range watchers {
		if w.GetOrderId() <= 0 || w.GetUserId() <= 0 {
			return nil, invalid("order_id and user_id must be positive")
		}
		orderIDs[i] = w.GetOrderId()
	}
	found, err := s.e.st.GetMany(ctx, orderIDs)
	if err != nil {
		return nil, err
	}
	byOrder := make(map[int64]*Dispatch, len(found))
	for _, d := range found {
		byOrder[d.OrderID] = d
	}

	out := &locationv1.TrackDispatchesResponse{Tracked: make([]*locationv1.TrackedDispatch, 0, len(found))}
	// 要读位置的那些，按城市分组：位置索引按城市分键，一个城市一次往返。
	type pending struct {
		riderID int64
		entry   *locationv1.TrackedDispatch
	}
	byCity := map[int32][]pending{}
	for _, w := range watchers {
		d := byOrder[w.GetOrderId()]
		// 没有这一单和别人的订单是同一个答案：结果里没有它。过不了这一关的不会在位置索引上产生任何读。
		if d == nil || d.UserID != w.GetUserId() {
			continue
		}
		// 一笔订单只有一个主人，同一项重复出现时只答一次，位置也只读一次、只计一次数。
		delete(byOrder, d.OrderID)
		entry := &locationv1.TrackedDispatch{UserId: d.UserID, Dispatch: toPB(d)}
		out.Tracked = append(out.Tracked, entry)
		if riderVisible(d) {
			byCity[d.CityID] = append(byCity[d.CityID], pending{d.RiderID, entry})
		}
	}

	for city, group := range byCity {
		riderIDs := make([]int64, len(group))
		for i, p := range group {
			riderIDs[i] = p.riderID
		}
		located, err := s.e.riders.LocateMany(ctx, city, riderIDs)
		// 同 GetDispatch：调用方放弃了就返回它的错误，不把“没读到”当成“骑手不在线”答回去，也不计数。
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if err != nil {
			// 这个城市的都不带位置，进展照常答。降级和失败在 service.Riders 里已经计数、记日志了。
			trackLocations.Add(ctx, int64(len(group)), trackUnavailable)
			continue
		}
		for _, p := range group {
			l, online := located[p.riderID]
			if !online {
				trackLocations.Add(ctx, 1, trackOffline)
				continue
			}
			trackLocations.Add(ctx, 1, trackShown)
			p.entry.RiderLocation = riderLocationPB(l.Pos, l.ReportedAt)
		}
	}
	return out, nil
}

// riderVisible 报告下单的人现在能不能看到骑手的位置：只在骑手接了单、还没送达的时候。
//
//   - OFFERED 时骑手还没接，可能拒绝或者超时改派，不把一个不一定来的人的行踪给用户；
//   - DELIVERED 之后这一单和骑手的关系结束了，他去了哪不关用户的事。
//
// “只在送这一单的时候可见”靠的是每次请求都重新读状态，不是发一个长期有效的凭证。
func riderVisible(d *Dispatch) bool { return d.Status == StatusAccepted && d.RiderID != 0 }

func riderLocationPB(pos geo.Point, at time.Time) *locationv1.RiderLocation {
	return &locationv1.RiderLocation{
		Position:     &locationv1.Point{Lat: pos.Lat, Lng: pos.Lng},
		ReportedAtMs: at.UnixMilli(),
	}
}

// riderLocation 读接了这一单的骑手最新的位置。只在 riderVisible 时调用。
//
// 位置是尽力而为的：位置索引降级、读失败、骑手不在线，都返回 nil（不带位置），不是错误。进展的事实在 MySQL，
// 不能因为一个可选的依赖坏了就查不了。
//
// 读状态和读位置不是一个快照：两次之间这一单可能刚好送达，这一次答的是“ACCEPTED 加一个位置”，
// 和请求早到一毫秒没有区别，下一次查询就对了。
func (s *Server) riderLocation(ctx context.Context, d *Dispatch) *locationv1.RiderLocation {
	pos, at, online, err := s.e.riders.Locate(ctx, d.CityID, d.RiderID)
	switch {
	case err != nil && ctx.Err() != nil:
		// 调用方放弃了，不是位置索引的问题，不计数。GetDispatch 会把 ctx 的错误返回去。
		return nil
	case err != nil:
		// 降级和失败在 service.Riders 里已经计数、记日志了，这里只记“没给出去”。
		trackLocations.Add(ctx, 1, trackUnavailable)
		return nil
	case !online:
		trackLocations.Add(ctx, 1, trackOffline)
		return nil
	}
	trackLocations.Add(ctx, 1, trackShown)
	return riderLocationPB(pos, at)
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
	return &locationv1.GetRiderDispatchResponse{Dispatch: toPB(d)}, nil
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
