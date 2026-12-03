// Package service 实现 LocationService 的 gRPC 接口。
//
// 这一层只做三件事：校验参数、调用下面的实现、把结果和错误翻译成接口约定的样子。
// 空间索引在 internal/storeindex，配送范围的判断在 internal/zone。
package service

import (
	"context"
	"fmt"
	"log/slog"
	"math"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/storeindex"
)

// location 自己的原因码。pkg/errx 是所有服务共用的原因码登记处，这几个应该登记在那里；
// 10a 期间不改 pkg/（和 4b 并行），先放在这里，10b 接入 gateway 之前挪过去（gateway 要按原因码映射 HTTP 状态）。
const (
	// ReasonStoreNotFound 门店不存在，或者没有配送范围。
	ReasonStoreNotFound = "STORE_NOT_FOUND"
)

// ZoneChecker 判断坐标在不在门店的配送范围里，由 zone.Cache 实现。
type ZoneChecker interface {
	Check(storeID int64, p geo.Point) (deliverable bool, version int64, found bool)
}

// Service 实现 locationv1.LocationServiceServer。
//
// 三组接口各依赖一样东西，互不牵连：附近的门店查 MySQL，配送范围判断只用内存，骑手的三个接口（riders.go）用 Redis。
// Redis 坏了只有骑手的接口降级。
type Service struct {
	locationv1.UnimplementedLocationServiceServer

	stores storeindex.Index
	// storeIndexOpt 是候选数直方图上“索引的种类”那个标签，创建时建好。
	storeIndexOpt metric.MeasurementOption
	zones         ZoneChecker
	riders        *Riders
	logger        *slog.Logger
}

// New 创建服务。stores 是对外服务用的那一种门店索引（主实现是 GeoHash 前缀，ADR-0046）。
func New(stores storeindex.Index, zones ZoneChecker, riders *Riders, logger *slog.Logger) *Service {
	s := &Service{stores: stores, zones: zones, riders: riders, logger: logger}
	if stores != nil {
		s.storeIndexOpt = metric.WithAttributes(attribute.String("index", stores.Name()))
	}
	return s
}

// NearbyStores 实现 LocationService。
func (s *Service) NearbyStores(ctx context.Context, req *locationv1.NearbyStoresRequest) (*locationv1.NearbyStoresResponse, error) {
	center, err := pointOf("center", req.GetCenter())
	if err != nil {
		return nil, err
	}
	if err := checkRadiusAndLimit(req.GetRadiusM(), req.GetLimit()); err != nil {
		return nil, err
	}

	res, err := s.stores.Nearby(ctx, center, req.GetRadiusM(), int(req.GetLimit()))
	if err != nil {
		// 门店在自己的主库里，查不了就是服务自己的故障：照普通错误返回，由 grpcx 的拦截器记日志、对外答 INTERNAL。
		return nil, fmt.Errorf("nearby stores (%s): %w", s.stores.Name(), err)
	}
	storeCandidates.Record(ctx, int64(res.Candidates), s.storeIndexOpt)
	storeHits.Record(ctx, int64(len(res.Hits)))
	out := &locationv1.NearbyStoresResponse{Stores: make([]*locationv1.StoreHit, len(res.Hits))}
	for i, h := range res.Hits {
		out.Stores[i] = &locationv1.StoreHit{
			StoreId:    h.StoreID,
			MerchantId: h.MerchantID,
			Position:   &locationv1.Point{Lat: h.Pos.Lat, Lng: h.Pos.Lng},
			DistanceM:  h.DistanceM,
		}
	}
	return out, nil
}

// CheckDelivery 实现 LocationService。全程在内存里，不做 I/O。
func (s *Service) CheckDelivery(ctx context.Context, req *locationv1.CheckDeliveryRequest) (*locationv1.CheckDeliveryResponse, error) {
	if req.GetStoreId() <= 0 {
		return nil, invalid("store_id must be positive, got %d", req.GetStoreId())
	}
	dest, err := pointOf("destination", req.GetDestination())
	if err != nil {
		return nil, err
	}
	// 门店号记在 span 上。收货地址的坐标不记：它是用户的住址，链路数据的保存和查看比订单库宽松得多。
	setSpanInt(ctx, spanStoreID, req.GetStoreId())
	deliverable, version, found := s.zones.Check(req.GetStoreId(), dest)
	switch {
	case !found:
		deliveryChecks.Add(ctx, 1, checkNotFound)
		// 业务上的结果，不是故障：记原因码，不把 span 标成 Error。
		otelx.SetReason(ctx, ReasonStoreNotFound)
		return nil, errx.New(codes.NotFound, ReasonStoreNotFound, "store %d has no delivery zone", req.GetStoreId())
	case deliverable:
		deliveryChecks.Add(ctx, 1, checkDeliverable)
	default:
		deliveryChecks.Add(ctx, 1, checkOutOfZone)
	}
	return &locationv1.CheckDeliveryResponse{Deliverable: deliverable, ZoneVersion: version}, nil
}

// pointOf 校验并转换请求里的坐标。field 是字段名，写进错误信息。
func pointOf(field string, p *locationv1.Point) (geo.Point, error) {
	if p == nil {
		return geo.Point{}, invalid("%s is required", field)
	}
	pt := geo.Point{Lat: p.GetLat(), Lng: p.GetLng()}
	if !pt.Valid() {
		return geo.Point{}, invalid("%s (%v, %v) is not a valid WGS84 coordinate", field, p.GetLat(), p.GetLng())
	}
	return pt, nil
}

// checkRadiusAndLimit 校验半径查询的两个参数（设计文档 10a 第 2 节）。
//
// 上限不是为了省事：没有上限的半径就是全表扫描，没有上限的 limit 就是把全表发回去。
// 调用方真的需要更大的范围时，那是另一个接口（按城市分页列出门店），不是把这个接口的上限调大。
func checkRadiusAndLimit(radiusM float64, limit int32) error {
	// 写成“不在范围内”的否定形式：NaN 和任何数比较都是 false，这样它落在被拒绝的一边。
	if !(radiusM > 0 && radiusM <= storeindex.MaxRadiusM) || math.IsInf(radiusM, 0) {
		return invalid("radius_m must be in (0, %d], got %v", storeindex.MaxRadiusM, radiusM)
	}
	if limit < 1 || limit > storeindex.MaxLimit {
		return invalid("limit must be in [1, %d], got %d", storeindex.MaxLimit, limit)
	}
	return nil
}

func invalid(format string, args ...any) error {
	return errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument, format, args...)
}
