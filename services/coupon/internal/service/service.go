// Package service 实现 coupon 的 gRPC 接口与券的业务规则：领券（防超发、每人限领），
// 一笔订单对券的锁定、核销、释放，以及下单之前的试算。设计见 docs/design/8a-coupon.md、8b-coupon-stacking.md。
//
// 用户的券按用户分片（8b-coupon-sharding.md，ADR-0070）：每个请求先算出它在哪个 slot，事务绑定在那个 slot 上。
// 只有领券要碰全局库（批次的配额），见 claim.go。
package service

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/common/v1"
	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/pkg/retry"
	"github.com/palemoky/oppenheimer/pkg/stockgate"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// 事务遇到死锁时的重试参数，和 inventory 的一样（理由见那边的 defaultTxRetry）。
//
// 加锁的次序是固定的（领券：用户的计数行，再批次行；锁定、核销、释放：订单的锁定记录，再券），
// 剩下的死锁只有一种：一笔订单的 Lock 回滚（券不能用）时，排队等它的重复请求继承了同一个间隙锁又都要插入。
// 五个操作都幂等，整个事务重来是安全的。只重试死锁，其他错误原样返回。
var defaultTxRetry = retry.Policy{
	MaxAttempts: 5,
	Initial:     2 * time.Millisecond,
	Max:         50 * time.Millisecond,
	Jitter:      1,
	Retryable:   mysqlx.IsDeadlock,
}

// dbTimeout 是请求路径上访问库的时限（mysqlx.Guard，ADR-0047）。要比调用方边车那条路由的超时短：
// gateway 和 order 到 coupon 的路由都是 3 秒。
const dbTimeout = 2 * time.Second

// errCorrupt 标记“券的数据本身不对”（锁定记录说锁着，券却不在锁定状态）。重试多少次结果都一样，
// 处理订单事件时遇到它直接进死信（见 HandleOrderEvent）。
var errCorrupt = errors.New("corrupt coupon data")

// IDGenerator 生成带分片基因的 ID。券号和订单号用同一个生成器（pkg/idgen），基因来自用户号：
// 以后 user_coupon 按用户分片时，从券号就能算出它在哪个分片。
type IDGenerator interface {
	Next(shardKey int64) (int64, error)
}

// Service 实现 couponv1.CouponServiceServer。
type Service struct {
	couponv1.UnimplementedCouponServiceServer

	store  *store.Store
	ids    IDGenerator
	logger *slog.Logger
	now    func() time.Time
	// txRetry 的 MaxAttempts 只在测试中调为 1，用来证明某些场景根本不会死锁，而不是靠重试掩盖。
	txRetry retry.Policy
	// globalDB、shardDBs 包住请求路径上对库的访问：熔断器加时限（见 globalCall、shardCall）。
	// 每个库一个熔断器：一个分片库坏了，不该把另一个库上的用户也挡在外面。
	globalDB *mysqlx.Guard
	shardDBs []*mysqlx.Guard // 下标是分片库的序号

	// grantLimit 是一份配额最多多少张（store.GrantSize）。
	// refills 让同一个（批次, slot）同时只有一个请求在“要配额再领”的那条路上；primed 记着这个进程见过哪些
	// （批次, slot）手里有配额，见过的才直接做领券的事务（claim.go 的 claimSlow）。
	grantLimit int64
	refills    sync.Map // slotBatch -> chan struct{}（容量 1，当锁用，等的时候可以被 ctx 取消）
	primed     sync.Map // slotBatch -> struct{}

	// 到期提醒（remind.go）。remindLead 是提前多久提醒；eventTopic 为空表示不发提醒（没有配 Kafka 的测试和命令行）；
	// kick 在提醒的事务提交之后调用，让事务所在的那个分片库的 outbox 中继马上发。
	remindLead time.Duration
	eventTopic string
	kick       func(db int)

	// templates、batches 缓存模板和批次里不会变的部分（规则、总量、限领、领取时间），键是 ID。
	// 模板建好之后不改；批次只有 allocated 会变，缓存里的那个数不可信。所以不用过期，也不用失效。
	templates sync.Map // int64 -> store.Template
	batches   sync.Map // int64 -> store.Batch（Allocated 字段不可信）
	// soldOut 记着在哪个 slot 上已经领完的批次：这个 slot 的配额用完了，全局也分完了。
	// 两个数都只增不减，领完是不可逆的：记下之后这个 slot 上这个批次的请求不再进事务。
	// 按 slot 记而不是按批次：全局分完时别的 slot 手里可能还有没领的配额（设计文档 8b（四）的 4.4）。
	soldOut sync.Map // slotBatch -> struct{}

	// 领券第二版（gated.go、land.go）。gate 为 nil 时 gated 的批次不受理。
	gate    *stockgate.Gate
	sender  kafkax.Sender
	gateCfg GateConfig
	// gateBreaker 包住对闸门的每一次调用；gateRecoveredAt 是它最近一次从打开回到关闭的时刻（纳秒，0 表示没有过）。
	gateBreaker     *breaker.Breaker
	gateRecoveredAt atomic.Int64
	// behindMarkedAt 是这个进程最近一次在闸门里记下“落库跟不上”的时刻（纳秒），只用来不让记号写得太密（noteLandingBehind）。
	behindMarkedAt atomic.Int64
	loads          sync.Map // 批次号 -> chan struct{}（容量 1，装载时当锁用）
	// unknown 是在等着核对的“结果不明的受理”（finishUnknownAdmission）；unknownSlots 限制同时在等的个数；
	// unknownDelay 是等多久再去看（给那一次还在路上的调用留出执行的时间）。
	// gateMem 是 GateMemoryWatcher 存下的最近一次采样；gateMemProbe 是采样用的函数（Gate.Memory，测试里换掉）。
	gateMem      atomic.Pointer[gateMemorySample]
	gateMemProbe func(ctx context.Context) (used, limit int64, err error)
	unknown      sync.WaitGroup
	unknownSlots chan struct{}
	unknownDelay time.Duration
}

// slotBatch 是“一个批次在一个 slot 上”。
type slotBatch struct {
	batchID int64
	slot    int
}

// DefaultGrantLimit 是一份配额最多多少张。
const DefaultGrantLimit = 500

// Option 是 New 的可选配置。
type Option func(*Service)

// WithClock 换掉时钟，测试用。
func WithClock(now func() time.Time) Option {
	return func(s *Service) { s.now = now }
}

// WithTxRetry 换掉事务的死锁重试策略，测试用。
func WithTxRetry(p retry.Policy) Option {
	return func(s *Service) { s.txRetry = p }
}

// WithReminders 打开到期提醒：事件写进本地消息表，发往 topic。kick 在事务提交之后调用，参数是事务所在的分片库的序号
// （每个库一个 outbox.Relay），可以是 nil。
func WithReminders(topic string, kick func(db int)) Option {
	return func(s *Service) { s.eventTopic, s.kick = topic, kick }
}

// WithGrantLimit 设置一份配额最多多少张。1 表示每张券都向全局库要一份，相当于没有配额（压测的对照）。
func WithGrantLimit(n int64) Option {
	return func(s *Service) { s.grantLimit = max(n, 1) }
}

// New 返回使用 st 的 Service，券号由 ids 生成。
func New(st *store.Store, ids IDGenerator, logger *slog.Logger, opts ...Option) *Service {
	s := &Service{
		store: st, ids: ids, logger: logger, now: time.Now, txRetry: defaultTxRetry,
		remindLead: DefaultRemindLead, grantLimit: DefaultGrantLimit,
		unknownSlots: make(chan struct{}, maxUnknownAdmissions), unknownDelay: unknownAdmissionDelay,
	}
	for _, opt := range opts {
		opt(s)
	}
	s.gateBreaker = breaker.New(breaker.Config{
		Name: "coupon-gate", MinFailureSpan: cmp.Or(s.gateCfg.FailureSpan, DefaultGateFailureSpan), Now: func() time.Time { return s.now() },
		OnChange: func(name string, from, to breaker.State) {
			logger.Warn("coupon gate breaker changed", "breaker", name, "from", from.String(), "to", to.String())
			if to == breaker.Closed {
				s.gateRecoveredAt.Store(s.now().UnixNano())
			}
		},
	})
	s.globalDB = mysqlx.NewGuard("coupon-db", logger)
	s.shardDBs = make([]*mysqlx.Guard, st.DBs())
	for i := range s.shardDBs {
		s.shardDBs[i] = mysqlx.NewGuard("coupon-db-"+strconv.Itoa(i), logger)
	}
	return s
}

// globalCall 是请求路径上对全局库的一次访问，经过熔断器和时限。
func (s *Service) globalCall(ctx context.Context, fn func(context.Context) error) error {
	return s.globalDB.Do(ctx, dbTimeout, fn)
}

// shardCall 是请求路径上对 slot 所在的分片库的一次访问（一次读，或者一个事务连同它的死锁重试），经过那个库的熔断器和时限。
func (s *Service) shardCall(ctx context.Context, slot int, fn func(context.Context) error) error {
	return s.shardDBs[s.store.DBOf(slot)].Do(ctx, dbTimeout, fn)
}

// inTx 在 slot 上跑一个事务，死锁时重试。
func (s *Service) inTx(ctx context.Context, slot int, fn func(*store.Tx) error) error {
	return s.shardCall(ctx, slot, func(ctx context.Context) error {
		return retry.Do(ctx, s.txRetry, func(ctx context.Context, attempt int) error {
			if attempt > 1 {
				s.logger.WarnContext(ctx, "transaction deadlocked, retrying", "attempt", attempt)
			}
			return s.store.InSlotTx(ctx, slot, fn)
		})
	})
}

// inTxValue 和 inTx 一样，fn 的结果作为返回值交出来。事务没有提交（出错，或者死锁之后的重做也没成）时
// 返回零值：一次被回滚的尝试里算出来的东西带不出去，调用方不用在 fn 开头把外面的变量清掉。
func (s *Service) inTxValue[T any](ctx context.Context, slot int, fn func(*store.Tx) (T, error)) (T, error) {
	var out T
	err := s.inTx(ctx, slot, func(tx *store.Tx) (err error) {
		out, err = fn(tx)
		return err
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

// template 返回一个模板，先看缓存。不存在时 found 为 false。
func (s *Service) template(ctx context.Context, id int64) (t store.Template, found bool, err error) {
	if v, ok := s.templates.Load(id); ok {
		return v.(store.Template), true, nil
	}
	err = s.globalCall(ctx, func(ctx context.Context) error {
		t, found, err = s.store.GetTemplate(ctx, id)
		return err
	})
	if err != nil || !found {
		return store.Template{}, false, err
	}
	s.templates.Store(id, t)
	return t, true, nil
}

// batch 返回一个批次里不会变的部分，先看缓存。不存在时 found 为 false。返回值的 Allocated 不可信。
func (s *Service) batch(ctx context.Context, id int64) (b store.Batch, found bool, err error) {
	if v, ok := s.batches.Load(id); ok {
		return v.(store.Batch), true, nil
	}
	err = s.globalCall(ctx, func(ctx context.Context) error {
		b, found, err = s.store.GetBatch(ctx, id)
		return err
	})
	if err != nil || !found {
		return store.Batch{}, false, err
	}
	s.batches.Store(id, b)
	return b, true, nil
}

// toStatus 把 handler 的错误转换为返回给调用方的 gRPC 错误。
// 业务错误原样返回；库用不了是降级错误；其他错误在这里记录细节，对外只给出不含内部信息的 Internal。
func (s *Service) toStatus(ctx context.Context, op string, err error, attrs ...any) error {
	if reason := errx.Reason(err); reason != "" {
		otelx.SetReason(ctx, reason)
		return err
	}
	switch {
	case errors.Is(err, mysqlx.ErrUnavailable), mysqlx.Unavailable(err):
		// 库用不了：降级错误，不让调用方的边车把 coupon 摘除（理由见 errx.Degraded）。
		// 排在取消、超时之前：ErrUnavailable 里包着的超时是 dbCall 自己的时限，调用方还在等。
		// “什么都没有发生”不一定成立（提交的应答丢了时事务可能已经提交）；五个操作都幂等，调用方带同样的键重试。
		s.logger.WarnContext(ctx, "coupon database unavailable, degrading", append([]any{"op", op, "error", err.Error()}, attrs...)...)
		otelx.SetReason(ctx, errx.ReasonCouponUnavailable)
		return errx.Degraded(errx.ReasonCouponUnavailable, "coupon service unavailable, retry later")
	case errors.Is(err, errGateUnavailable):
		// 闸门（Redis）用不了：gated 的批次这时不受理，也不改走第一版（ADR-0072 第 7 条）。
		s.logger.WarnContext(ctx, "coupon gate unavailable, degrading", append([]any{"op", op, "error", err.Error()}, attrs...)...)
		otelx.SetReason(ctx, errx.ReasonCouponUnavailable)
		return errx.Degraded(errx.ReasonCouponUnavailable, "coupon service unavailable, retry later")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	}
	s.logger.ErrorContext(ctx, "coupon operation failed", append([]any{"op", op, "error", err.Error()}, attrs...)...)
	return status.Error(codes.Internal, "internal error")
}

func invalidArgument(format string, args ...any) error {
	return errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument, format, args...)
}

// effectiveStatus 是一张券现在对用户来说的状态：还标着可用、但已经过了有效期的，算过期。
// 批量把它们改成 EXPIRED 的任务在 8b；在那之前（和任务两次运行之间）读的时候这样判断。
func effectiveStatus(c store.UserCoupon, now time.Time) store.CouponStatus {
	if c.Status == store.CouponAvailable && !now.Before(c.ValidUntil) {
		return store.CouponExpired
	}
	return c.Status
}

func toProtoCoupon(c store.UserCoupon, t store.Template, now time.Time) *couponv1.UserCoupon {
	return &couponv1.UserCoupon{
		UserCouponId: c.ID,
		UserId:       c.UserID,
		BatchId:      c.BatchID,
		TemplateId:   c.TemplateID,
		Title:        t.Title,
		//nolint:gosec // 状态只有 1 到 4
		Status:     couponv1.UserCouponStatus(effectiveStatus(c, now)),
		Rule:       toProtoRule(t),
		ValidFrom:  timestamppb.New(c.ValidFrom),
		ValidUntil: timestamppb.New(c.ValidUntil),
		ClaimTime:  timestamppb.New(c.ClaimedAt),
		OrderId:    c.OrderID,
	}
}

func toProtoRule(t store.Template) *couponv1.CouponRule {
	r := t.Rule
	money := func(amount int64) *commonv1.Money { return &commonv1.Money{Amount: amount, Currency: r.Currency} }
	out := &couponv1.CouponRule{
		Kind:       couponv1.CouponKind(r.Kind),
		Threshold:  money(r.Threshold),
		PayRateBps: r.PayRateBps,
		Scope:      couponv1.CouponScope(r.Scope),
		MerchantId: r.MerchantID,
		SkuIds:     r.SKUIDs,
		Layer:      couponv1.CouponLayer(t.Layer),
		Exclusive:  t.Exclusive,
	}
	if r.FaceValue > 0 {
		out.FaceValue = money(r.FaceValue)
	}
	if r.MaxDiscount > 0 {
		out.MaxDiscount = money(r.MaxDiscount)
	}
	return out
}
