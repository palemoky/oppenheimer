// Package service 实现 OrderIndexService：商家维度的订单列表（设计文档 1c 4.9）。
//
// 数据来自索引表，是订单库的最终一致副本，只用于展示（设计文档 1c 4.10）。
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/common/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	orderindexv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/orderindex/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/orderindex/internal/store"
)

// 每页条数的默认值和上限，见 proto 的注释。
const (
	DefaultPageSize = 20
	MaxPageSize     = 100
)

// Service 实现 orderindexv1.OrderIndexServiceServer。
type Service struct {
	orderindexv1.UnimplementedOrderIndexServiceServer

	store *store.Store
	// db 包住对索引库的查询：熔断器加时限（mysqlx.Guard，ADR-0047）。
	db *mysqlx.Guard
}

// dbTimeout 是一次查询的时限。要比调用方边车到 orderindex 的路由超时（3 秒，
// deploy/cluster/mesh/orderindex.yaml）短，TestDBTimeoutIsShorterThanRoutes 核对。
const dbTimeout = 2 * time.Second

// New 返回读 st 的 Service。
func New(st *store.Store) (*Service, error) {
	if st == nil {
		return nil, errors.New("service: nil store")
	}
	return &Service{store: st, db: mysqlx.NewGuard("orderindex-db", nil)}, nil
}

// ListMerchantOrders 按订单号倒序列出一个商家的订单。多查一条来判断有没有下一页。
func (s *Service) ListMerchantOrders(ctx context.Context, req *orderindexv1.ListMerchantOrdersRequest) (
	*orderindexv1.ListMerchantOrdersResponse, error,
) {
	if req.GetMerchantId() <= 0 {
		return nil, errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument, "merchant_id must be positive")
	}
	size := int(req.GetPageSize())
	switch {
	case size == 0:
		size = DefaultPageSize
	case size < 1 || size > MaxPageSize:
		return nil, errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument,
			"page_size must be in [1, %d], got %d", MaxPageSize, size)
	}
	if req.GetBeforeOrderId() < 0 {
		return nil, errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument, "before_order_id must not be negative")
	}
	status := req.GetStatus()
	if _, known := orderv1.OrderStatus_name[int32(status)]; !known {
		return nil, errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument, "unknown status %d", int32(status))
	}

	var rows []store.Row
	err := s.db.Do(ctx, dbTimeout, func(ctx context.Context) (err error) {
		rows, err = s.listRows(ctx, store.ListQuery{
			MerchantID:    req.GetMerchantId(),
			Status:        int32(status),
			BeforeOrderID: req.GetBeforeOrderId(),
			Limit:         size + 1,
		})
		return err
	})
	if err != nil {
		// 索引库用不了（熔断器没有放行、连不上、等到了 dbTimeout）：降级错误，不让调用方的边车把 orderindex 摘除（ADR-0047）。
		// 别的错误原样往上返回，由拦截器映射。
		if errors.Is(err, mysqlx.ErrUnavailable) {
			slog.WarnContext(ctx, "order index database unavailable, degrading", "merchant_id", req.GetMerchantId(), "error", err)
			otelx.SetReason(ctx, errx.ReasonOrderIndexUnavailable)
			return nil, errx.Degraded(errx.ReasonOrderIndexUnavailable, "merchant order list unavailable, retry later")
		}
		return nil, fmt.Errorf("list merchant orders: %w", err)
	}
	resp := &orderindexv1.ListMerchantOrdersResponse{}
	if len(rows) > size {
		rows = rows[:size]
		resp.NextBeforeOrderId = rows[size-1].OrderID
	}
	resp.Orders = make([]*orderindexv1.MerchantOrder, len(rows))
	for i, r := range rows {
		resp.Orders[i] = toProto(r)
	}
	return resp, nil
}

func toProto(r store.Row) *orderindexv1.MerchantOrder {
	o := &orderindexv1.MerchantOrder{
		OrderId:    r.OrderID,
		UserId:     r.UserID,
		Status:     orderv1.OrderStatus(r.Status),
		Total:      &commonv1.Money{Amount: r.TotalAmount, Currency: r.Currency},
		CreateTime: timestamppb.New(r.CreatedAt),
	}
	if !r.PaidAt.IsZero() {
		o.PayTime = timestamppb.New(r.PaidAt)
	}
	return o
}
