package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/grpc/codes"

	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/pkg/worker"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
)

const (
	// ReasonCityNotFound city_id 不是已知的城市。
	ReasonCityNotFound = "CITY_NOT_FOUND"

	// ReasonRiderLocationUnavailable 是降级的原因码：骑手的位置索引（Redis）不可用，或者这个功能被人关掉了。
	//
	// **它还没有登记进 pkg/errx 的降级原因码表**（10a 不改 pkg/）。在那之前 errx.IsDegraded 不认识它，
	// gateway 也不会把它映射成 503。10a 里没有服务调用 location，不受影响；10b 接入之前必须先登记。
	ReasonRiderLocationUnavailable = "RIDER_LOCATION_UNAVAILABLE"

	// SwitchRiderLocation 是骑手位置索引的降级开关的名字（DEGRADE 环境变量和 /degrade 接口里用）。
	SwitchRiderLocation = "rider_location"

	// DefaultRiderTimeout 是一次位置索引操作的时限。
	//
	// 上报是每秒上万次的路径，Redis 挂住的时候不能让每个请求等满客户端的读超时（1 秒）：熔断器要数到连续几次失败
	// 才打开，在那之前在途的请求会堆到几千个。正常时一次脚本是亚毫秒的，200 毫秒已经是出了问题。
	DefaultRiderTimeout = 200 * time.Millisecond
)

// RiderIndex 是骑手的位置索引，由 rider.Index 实现。
type RiderIndex interface {
	Report(ctx context.Context, cityID int32, riderID int64, pos geo.Point, reportedAt time.Time) (bool, error)
	SetOffline(ctx context.Context, cityID int32, riderID int64) error
	Nearby(ctx context.Context, cityID int32, center geo.Point, radiusM float64, limit int) ([]rider.Hit, error)
	Sweep(ctx context.Context, cityID int32) (int, error)
}

// Riders 把位置索引包上降级的三样东西：人工开关、熔断器、每次调用的时限。
//
// Redis 是边车看不到的依赖，所以熔断在进程里做（pkg/breaker）。开关关着和熔断器打开走的是同一条路：
// 都不碰 Redis，直接答降级错误。这样降级的那条路平时就能用开关触发来验证。
type Riders struct {
	index   RiderIndex
	cities  map[int32]bool
	breaker *breaker.Breaker
	off     *degrade.Switch
	timeout time.Duration
	logger  *slog.Logger
}

// RidersConfig 是 NewRiders 的参数。
type RidersConfig struct {
	Index RiderIndex
	// Cities 是已知的城市。位置索引按城市分键，不认识的城市号直接拒绝，免得随便一个数就建出一组键来。
	Cities []int32
	// Switches 是服务的开关集合，这里往里登记 SwitchRiderLocation。
	Switches *degrade.Set
	// Timeout 默认 DefaultRiderTimeout。
	Timeout time.Duration
	// Breaker 默认是一个名叫 rider_location 的熔断器。测试用它传进配好时钟的熔断器。
	Breaker *breaker.Breaker
	Logger  *slog.Logger
}

// NewRiders 创建带降级保护的位置索引，并登记降级开关。
func NewRiders(cfg RidersConfig) *Riders {
	r := &Riders{
		index:   cfg.Index,
		cities:  make(map[int32]bool, len(cfg.Cities)),
		breaker: cfg.Breaker,
		timeout: cfg.Timeout,
		logger:  cfg.Logger,
	}
	for _, c := range cfg.Cities {
		r.cities[c] = true
	}
	if r.timeout <= 0 {
		r.timeout = DefaultRiderTimeout
	}
	if r.logger == nil {
		r.logger = slog.Default()
	}
	if r.breaker == nil {
		r.breaker = breaker.New(breaker.Config{
			Name: SwitchRiderLocation,
			OnChange: func(name string, from, to breaker.State) {
				r.logger.Warn("rider location breaker changed state", "breaker", name, "from", from.String(), "to", to.String())
			},
		})
	}
	r.off = cfg.Switches.Switch(SwitchRiderLocation,
		"骑手的位置索引（Redis）。关掉后位置上报、骑手下线、查附近的骑手都答降级错误，附近的门店和配送范围判断不受影响。")
	r.off.Watch(func() degrade.Status {
		state := r.breaker.State()
		return degrade.Status{Degraded: state != breaker.Closed, Detail: "breaker " + state.String()}
	})
	return r
}

// errDegraded 是开关关着或者熔断器打开时的内部标记，do 的调用方把它翻译成降级错误。
var errDegraded = errors.New("rider location index is degraded")

// do 在开关、熔断器、时限的保护下执行一次位置索引的操作。op 是操作的名字，只用在指标的标签上。
func (r *Riders) do(ctx context.Context, op string, fn func(ctx context.Context) error) error {
	if r.off.Off() {
		countDegraded(ctx, op, causeSwitchOff)
		return errDegraded
	}
	done, err := r.breaker.Allow()
	if err != nil {
		countDegraded(ctx, op, causeBreakerOpen)
		return errDegraded
	}
	cctx, cancel := context.WithTimeout(ctx, r.timeout)
	err = fn(cctx)
	cancel()
	switch {
	case err == nil:
		done(breaker.Success)
		return nil
	case errors.Is(err, rider.ErrFutureTimestamp), errors.Is(err, rider.ErrUnsupportedLatitude):
		// 参数的问题，在碰 Redis 之前就返回了，说明不了 Redis 的状态。
		done(breaker.Ignored)
		return err
	case ctx.Err() != nil:
		// 调用方自己取消或者它的时限到了，同样说明不了什么。注意看的是外面的 ctx：
		// 里面那个带 200 毫秒时限的 cctx 到期，正是 Redis 慢了的表现，要算失败。
		done(breaker.Ignored)
		return ctx.Err()
	default:
		done(breaker.Failure)
		countDegraded(ctx, op, causeFailed)
		r.logger.WarnContext(ctx, "rider location index call failed", "op", op, "error", err)
		return errDegraded
	}
}

// translate 把 do 返回的错误翻译成接口约定的错误。
func (r *Riders) translate(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, errDegraded):
		// 降级是正常的结果，记原因码，不把 span 标成 Error。
		otelx.SetReason(ctx, ReasonRiderLocationUnavailable)
		// FAILED_PRECONDITION 而不是 UNAVAILABLE：location 自己是好的，坏的是它的一个依赖。
		// 答 UNAVAILABLE 的话调用方的边车会把整个 location 摘掉，附近的门店和配送范围判断也跟着不可用。
		return errx.Degraded(ReasonRiderLocationUnavailable, "rider location is temporarily unavailable")
	case errors.Is(err, rider.ErrFutureTimestamp):
		return invalid("reported_at_ms is too far in the future")
	case errors.Is(err, rider.ErrUnsupportedLatitude):
		return invalid("latitude must be within ±%v for rider locations", rider.MaxAbsLat)
	default:
		return err
	}
}

func (r *Riders) checkCity(ctx context.Context, cityID int32) error {
	if !r.cities[cityID] {
		otelx.SetReason(ctx, ReasonCityNotFound)
		return errx.New(codes.NotFound, ReasonCityNotFound, "city %d is not known", cityID)
	}
	return nil
}

// SweepLoop 返回定时清理过期骑手的后台任务。每个实例各跑一个（见 rider.Index.Sweep）。
//
// 清理也走开关和熔断器：Redis 坏着的时候它不去添乱，也不每 10 秒记一条错误日志。
func (r *Riders) SweepLoop(interval time.Duration) (*worker.Loop, error) {
	return worker.New(worker.Config{
		Name:     "rider-sweep",
		Interval: interval,
		Logger:   r.logger,
	}, func(ctx context.Context) error {
		for city := range r.cities {
			err := r.do(ctx, opSweep, func(ctx context.Context) error {
				n, err := r.index.Sweep(ctx, city)
				if n > 0 {
					riderSwept.Add(ctx, int64(n))
				}
				return err
			})
			if err != nil && !errors.Is(err, errDegraded) {
				return fmt.Errorf("sweep city %d: %w", city, err)
			}
		}
		return nil
	})
}

// ReportRiderLocation 实现 LocationService。
func (s *Service) ReportRiderLocation(ctx context.Context, req *locationv1.ReportRiderLocationRequest) (*locationv1.ReportRiderLocationResponse, error) {
	if req.GetRiderId() <= 0 {
		return nil, invalid("rider_id must be positive, got %d", req.GetRiderId())
	}
	pos, err := pointOf("position", req.GetPosition())
	if err != nil {
		return nil, err
	}
	if req.GetReportedAtMs() <= 0 {
		return nil, invalid("reported_at_ms must be positive, got %d", req.GetReportedAtMs())
	}
	if err := s.riders.checkCity(ctx, req.GetCityId()); err != nil {
		return nil, err
	}
	setSpanInt(ctx, spanRiderID, req.GetRiderId())
	setSpanInt(ctx, spanCityID, int64(req.GetCityId()))
	var accepted bool
	err = s.riders.do(ctx, opReport, func(ctx context.Context) error {
		var err error
		accepted, err = s.riders.index.Report(ctx, req.GetCityId(), req.GetRiderId(), pos, time.UnixMilli(req.GetReportedAtMs()))
		return err
	})
	if err != nil {
		return nil, s.riders.translate(ctx, err)
	}
	if accepted {
		riderReports.Add(ctx, 1, reportAccepted)
	} else {
		riderReports.Add(ctx, 1, reportDropped)
	}
	return &locationv1.ReportRiderLocationResponse{Accepted: accepted}, nil
}

// SetRiderOffline 实现 LocationService。
func (s *Service) SetRiderOffline(ctx context.Context, req *locationv1.SetRiderOfflineRequest) (*locationv1.SetRiderOfflineResponse, error) {
	if req.GetRiderId() <= 0 {
		return nil, invalid("rider_id must be positive, got %d", req.GetRiderId())
	}
	if err := s.riders.checkCity(ctx, req.GetCityId()); err != nil {
		return nil, err
	}
	setSpanInt(ctx, spanRiderID, req.GetRiderId())
	setSpanInt(ctx, spanCityID, int64(req.GetCityId()))
	err := s.riders.do(ctx, opOffline, func(ctx context.Context) error {
		return s.riders.index.SetOffline(ctx, req.GetCityId(), req.GetRiderId())
	})
	if err != nil {
		return nil, s.riders.translate(ctx, err)
	}
	return &locationv1.SetRiderOfflineResponse{}, nil
}

// NearbyRiders 实现 LocationService。
func (s *Service) NearbyRiders(ctx context.Context, req *locationv1.NearbyRidersRequest) (*locationv1.NearbyRidersResponse, error) {
	center, err := pointOf("center", req.GetCenter())
	if err != nil {
		return nil, err
	}
	if err := checkRadiusAndLimit(req.GetRadiusM(), req.GetLimit()); err != nil {
		return nil, err
	}
	if err := s.riders.checkCity(ctx, req.GetCityId()); err != nil {
		return nil, err
	}
	setSpanInt(ctx, spanCityID, int64(req.GetCityId()))
	var hits []rider.Hit
	err = s.riders.do(ctx, opNearby, func(ctx context.Context) error {
		var err error
		hits, err = s.riders.index.Nearby(ctx, req.GetCityId(), center, req.GetRadiusM(), int(req.GetLimit()))
		return err
	})
	if err != nil {
		return nil, s.riders.translate(ctx, err)
	}
	out := &locationv1.NearbyRidersResponse{Riders: make([]*locationv1.RiderHit, len(hits))}
	for i, h := range hits {
		out.Riders[i] = &locationv1.RiderHit{
			RiderId:      h.RiderID,
			Position:     &locationv1.Point{Lat: h.Pos.Lat, Lng: h.Pos.Lng},
			DistanceM:    h.DistanceM,
			ReportedAtMs: h.ReportedAt.UnixMilli(),
		}
	}
	return out, nil
}
