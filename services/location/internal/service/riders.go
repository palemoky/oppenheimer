package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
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
	// SwitchRiderLocation 是骑手位置索引的降级开关的名字（DEGRADE 环境变量和 /degrade 接口里用）。
	SwitchRiderLocation = "rider_location"

	// DefaultRiderTimeout 是一次位置索引操作的时限。
	//
	// 上报是每秒上万次的路径，Redis 挂住的时候不能让每个请求等满客户端的读超时（1 秒）：熔断器要数到连续几次失败
	// 才打开，在那之前在途的请求会堆到几千个。正常时一次脚本是亚毫秒的，200 毫秒已经是出了问题。
	DefaultRiderTimeout = 200 * time.Millisecond

	// DefaultViewTimeout 是运维地图读一次位置索引的时限（View、Extent、PeekMany）。它不在请求的路径上，
	// 一次要数几百个格子，给得比 DefaultRiderTimeout 宽；等于 Redis 客户端的读超时。
	DefaultViewTimeout = time.Second
)

// ErrUnknownCity 表示运维地图问的城市不在已知的城市里。
var ErrUnknownCity = errors.New("city is not known")

// RiderIndex 是骑手的位置索引，由 rider.Index 实现。
type RiderIndex interface {
	Report(ctx context.Context, cityID int32, riderID int64, pos geo.Point, reportedAt time.Time) (rider.Reported, error)
	SetOffline(ctx context.Context, cityID int32, riderID int64) error
	Nearby(ctx context.Context, cityID int32, center geo.Point, radiusM float64, limit int) ([]rider.Hit, error)
	Sweep(ctx context.Context, cityID int32) (int, error)
	SetBusy(ctx context.Context, cityID int32, riderID int64, atMs int64) error
	ClearBusy(ctx context.Context, cityID int32, riderID int64) error
	ReconcileBusy(ctx context.Context, cityID int32, busy []int64, nowMs, graceCutoffMs int64) (added, removed int, err error)
	View(ctx context.Context, cityID int32, box geo.Box, maxCells, maxPoints int) (rider.View, error)
	Extent(ctx context.Context, cityID int32) (geo.Box, bool, error)
	Locate(ctx context.Context, cityID int32, riderID int64) (geo.Point, time.Time, bool, error)
	LocateMany(ctx context.Context, cityID int32, riderIDs []int64) (map[int64]rider.Located, error)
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
		otelx.SetReason(ctx, errx.ReasonRiderLocationUnavailable)
		// FAILED_PRECONDITION 而不是 UNAVAILABLE：location 自己是好的，坏的是它的一个依赖。
		// 答 UNAVAILABLE 的话调用方的边车会把整个 location 摘掉，附近的门店和配送范围判断也跟着不可用。
		return errx.Degraded(errx.ReasonRiderLocationUnavailable, "rider location is temporarily unavailable")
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
		otelx.SetReason(ctx, errx.ReasonCityNotFound)
		return errx.New(codes.NotFound, errx.ReasonCityNotFound, "city %d is not known", cityID)
	}
	return nil
}

// 下面这些方法是给派单用的（dispatch.Riders），和对外的接口走同一套开关、熔断器、时限。
// 降级时返回的错误不带原因码：派单是后台的流程，没有调用方要看它，它只需要知道“这一次做不了”。

// ErrDegraded 报告 err 是不是“位置索引降级了（开关关着、熔断器开着、或者这一次调用失败了）”。
func ErrDegraded(err error) bool { return errors.Is(err, errDegraded) }

// Cities 返回已知的城市。
func (r *Riders) Cities() []int32 { return slices.Sorted(maps.Keys(r.cities)) }

// Nearby 查附近在线、空闲的骑手。
func (r *Riders) Nearby(ctx context.Context, cityID int32, center geo.Point, radiusM float64, limit int) ([]rider.Hit, error) {
	var hits []rider.Hit
	err := r.do(ctx, opNearby, func(ctx context.Context) error {
		var err error
		hits, err = r.index.Nearby(ctx, cityID, center, radiusM, limit)
		return err
	})
	return hits, err
}

// SetBusy 在位置索引里记下骑手被占上了。
func (r *Riders) SetBusy(ctx context.Context, cityID int32, riderID int64, atMs int64) error {
	return r.do(ctx, opBusy, func(ctx context.Context) error { return r.index.SetBusy(ctx, cityID, riderID, atMs) })
}

// ClearBusy 在位置索引里记下骑手空闲了。
func (r *Riders) ClearBusy(ctx context.Context, cityID int32, riderID int64) error {
	return r.do(ctx, opBusy, func(ctx context.Context) error { return r.index.ClearBusy(ctx, cityID, riderID) })
}

// ReconcileBusy 以 busy（MySQL 里被占着的骑手）为准改位置索引里的提示，见 rider.Index.ReconcileBusy。
func (r *Riders) ReconcileBusy(ctx context.Context, cityID int32, busy []int64, nowMs, graceCutoffMs int64) (added, removed int, err error) {
	err = r.do(ctx, opReconcile, func(ctx context.Context) error {
		var err error
		added, removed, err = r.index.ReconcileBusy(ctx, cityID, busy, nowMs, graceCutoffMs)
		return err
	})
	return added, removed, err
}

// Locate 返回一名骑手最新的位置和上报时间，online 为 false 表示他不在线。给用户看自己这一单的骑手在哪用（ADR-0086）。
//
// 它走 do，参与熔断，和运维地图的两个读（peek）不一样：这是请求路径上的一次轻读（两条 O(log N) 的命令），
// 它失败说明的就是 Redis 有问题；而且用户的轮询是持续的流量，Redis 坏着的时候要靠熔断器把它挡在外面。
func (r *Riders) Locate(ctx context.Context, cityID int32, riderID int64) (pos geo.Point, reportedAt time.Time, online bool, err error) {
	err = r.do(ctx, opLocate, func(ctx context.Context) error {
		var err error
		pos, reportedAt, online, err = r.index.Locate(ctx, cityID, riderID)
		return err
	})
	return pos, reportedAt, online, err
}

// LocateMany 一次读同一个城市里一批骑手的位置，不在结果里的不在线，见 rider.Index.LocateMany。给 gateway 的推送用（ADR-0087）。
//
// 和 Locate 一样走 do、参与熔断。一批是一次往返，在熔断器那里算一次成败，不按骑手数算。
func (r *Riders) LocateMany(ctx context.Context, cityID int32, riderIDs []int64) (map[int64]rider.Located, error) {
	var found map[int64]rider.Located
	err := r.do(ctx, opLocateMany, func(ctx context.Context) error {
		var err error
		found, err = r.index.LocateMany(ctx, cityID, riderIDs)
		return err
	})
	return found, err
}

// 下面几个方法是给运维地图用的（internal/opsmap，ADR-0085）。

// peek 执行一次给人看的只读操作。它看开关和熔断器，但不参与熔断：
//
//   - 开关关着或者熔断器不是闭合的时候不碰 Redis：Redis 坏着的时候，一个每几秒刷新一次的页面不该去添乱。
//     半开的时候也不碰，那一个探测的名额留给真正的请求。
//   - 成败不报给熔断器。地图一次要数几百个格子，比一次上报慢得多；它超时了说明的是“这个查询重”，
//     不是“Redis 坏了”。报上去的话，开着地图拖几下就可能把熔断器拖开，上报和派单跟着全部降级。
//
// 所以它不走 do。
func (r *Riders) peek(ctx context.Context, cityID int32, fn func(ctx context.Context) error) error {
	if !r.cities[cityID] {
		return fmt.Errorf("%w: %d", ErrUnknownCity, cityID)
	}
	if r.off.Off() || r.breaker.State() != breaker.Closed {
		return errDegraded
	}
	ctx, cancel := context.WithTimeout(ctx, DefaultViewTimeout)
	defer cancel()
	return fn(ctx)
}

// View 返回一个城市在矩形里的骑手，见 rider.Index.View。降级时返回的错误用 ErrDegraded 判断。
func (r *Riders) View(ctx context.Context, cityID int32, box geo.Box, maxCells, maxPoints int) (rider.View, error) {
	var v rider.View
	err := r.peek(ctx, cityID, func(ctx context.Context) error {
		var err error
		v, err = r.index.View(ctx, cityID, box, maxCells, maxPoints)
		return err
	})
	return v, err
}

// Extent 返回包住一个城市全部骑手的矩形，见 rider.Index.Extent。
func (r *Riders) Extent(ctx context.Context, cityID int32) (box geo.Box, ok bool, err error) {
	err = r.peek(ctx, cityID, func(ctx context.Context) error {
		var err error
		box, ok, err = r.index.Extent(ctx, cityID)
		return err
	})
	return box, ok, err
}

// PeekMany 和 LocateMany 读的是同一样东西，但是给运维地图画派单的连线用：看开关和熔断器，不参与熔断（见 peek）。
func (r *Riders) PeekMany(ctx context.Context, cityID int32, riderIDs []int64) (map[int64]rider.Located, error) {
	var found map[int64]rider.Located
	err := r.peek(ctx, cityID, func(ctx context.Context) error {
		var err error
		found, err = r.index.LocateMany(ctx, cityID, riderIDs)
		return err
	})
	return found, err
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
	otelx.SetRider(ctx, req.GetRiderId(), req.GetCityId())
	var res rider.Reported
	err = s.riders.do(ctx, opReport, func(ctx context.Context) error {
		var err error
		res, err = s.riders.index.Report(ctx, req.GetCityId(), req.GetRiderId(), pos, time.UnixMilli(req.GetReportedAtMs()))
		return err
	})
	if err != nil {
		return nil, s.riders.translate(ctx, err)
	}
	if res.Accepted {
		riderReports.Add(ctx, 1, reportAccepted)
	} else {
		riderReports.Add(ctx, 1, reportDropped)
	}
	return &locationv1.ReportRiderLocationResponse{Accepted: res.Accepted, HasDispatch: res.Busy}, nil
}

// SetRiderOffline 实现 LocationService。
func (s *Service) SetRiderOffline(ctx context.Context, req *locationv1.SetRiderOfflineRequest) (*locationv1.SetRiderOfflineResponse, error) {
	if req.GetRiderId() <= 0 {
		return nil, invalid("rider_id must be positive, got %d", req.GetRiderId())
	}
	if err := s.riders.checkCity(ctx, req.GetCityId()); err != nil {
		return nil, err
	}
	otelx.SetRider(ctx, req.GetRiderId(), req.GetCityId())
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
	otelx.SetRider(ctx, 0, req.GetCityId())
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
