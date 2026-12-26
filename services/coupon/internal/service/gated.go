package service

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/metric"

	"google.golang.org/grpc/codes"

	"github.com/palemoky/oppenheimer/api/eventx"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
	"github.com/palemoky/oppenheimer/pkg/stockgate"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// 本文件是领券第二版的受理（设计文档 8b（五）第 3 节，ADR-0072）：批次是 gated 时 Claim 走这里。
//
// 请求路径上没有 MySQL 的事务：闸门（Redis 里的一段 Lua）当场决定放不放，放行的写一条消息到 coupon.claims，
// 发出去就答 200。券写进库里是 land.go 的事，按批做。券的内容在放行的那一刻就全定了
// （券号、模板、领取时间），所以受理时答的和落库时写的是同一张券，不用等落库。
//
// 闸门用的是下单那一套（pkg/stockgate）：批次当 SKU，数量恒为 1，每人限领当限购，券号当订单号，
// 用户的 slot 当队列名。

// GateConfig 是领券第二版的配置。
type GateConfig struct {
	// Topic 是放行之后等着落库的消息发到哪里（eventx.TopicCouponClaims）。分区数要等于 slot 数。
	Topic string
	// Backlog 是受理的背压，按队列（slot）计数：MaxQueue 取“一个 slot 的落库吞吐 × 允许的等待”。
	Backlog stockgate.BacklogLimit
	// FailureSpan 是闸门的熔断器打开之前连续失败至少要持续的时间，0 用 DefaultGateFailureSpan。
	FailureSpan time.Duration
	// Timeout 是请求路径上对闸门一次调用的时限，0 用 gateTimeout（300 毫秒，理由见它的注释）。
	// 生产不设；测试里放长，不验证时限的用例就不会因为机器忙而碰到它。
	Timeout time.Duration
	// Off 可选：返回 true 时 gated 的批次不受理（人工开关，pkg/degrade）。
	Off func() bool
	// MemoryWatermarkPercent 是闸门已用内存占上限的百分比到多少就停止受理（gatememory.go），取值 0 到 99。
	// 零值表示不检查（测试用；cmd/coupon 给 DefaultGateMemoryWatermarkPercent）。
	// 它只读 GateMemoryWatcher 存下的采样，没有启动那个组件时等于不检查。
	MemoryWatermarkPercent int
}

const (
	// gateTimeout 是请求路径上对闸门一次调用的默认时限（GateConfig.Timeout）。理由同 order 的 gateTimeout：脚本是几十微秒的事，
	// 300 毫秒容得下一次 TCP 重传，再长就是 Redis 卡住了，不如快点答“暂时不可用”。
	gateTimeout = 300 * time.Millisecond
	// landGateTimeout 是落库和回收任务对闸门一次调用的时限。没有人在等，可以宽一些。
	// 但不要超过 Redis 客户端的读超时（redisx 默认 1 秒）：超过之后，回复超时的调用会被 go-redis 原样再发一遍，
	// Reject 第二遍答的是“没有结束”，“闸门放了、库拒了”的那一笔就不计数也不打日志（ADR-0088）。
	landGateTimeout = time.Second
	// sendTimeout 是受理时发消息的时限。发不出去就撤销这次受理（见 undoAdmission）。
	sendTimeout = time.Second
	// idempotencyGrace 是幂等键在批次的领取结束之后再保留多久。领取期间键一直在，
	// 所以领取期间的重放只要一次 Redis 往返；结束之后的重放先看键、再按幂等键读库。
	idempotencyGrace = time.Hour
	// unknownAdmissionDelay 是受理时闸门调用出错之后，等多久再去核对那笔占用在不在（finishUnknownAdmission）。
	// 要比一次调用从发出到在 Redis 里执行长得多，又要比背压里“排队超过多久算超时”（默认是回收宽限期的一半，30 秒）短得多。
	unknownAdmissionDelay = time.Second
	// maxUnknownAdmissions 是同时在等着核对的受理的上限。C1 那一轮每秒约 23 到几百个超时，等 1 秒，这个数留了几倍的余量。
	maxUnknownAdmissions = 2048
	// DefaultGateFailureSpan 同 order 的同名常量：把几百毫秒的停顿和“Redis 真的不可用”分开。
	DefaultGateFailureSpan = time.Second
)

// errGateUnavailable 标记“闸门（Redis）用不了”：熔断器没放行，或者调用出错、超时。toStatus 把它答成降级错误。
var errGateUnavailable = errors.New("coupon gate unavailable")

// WithGate 打开领券第二版：gated 的批次经过 gate 受理，放行的发给 sender。不给这个选项时 gated 的批次答“暂时不可用”。
func WithGate(gate *stockgate.Gate, sender kafkax.Sender, cfg GateConfig) Option {
	return func(s *Service) {
		s.gate, s.sender, s.gateCfg = gate, sender, cfg
		s.gateMemProbe = gate.Memory
	}
}

// gateCallWithin 是对闸门的一次调用：时限 d，经过闸门的熔断器。闸门的方法把业务结果放在返回值里，
// 返回错误就是 Redis 或脚本出了问题，所以除了调用方自己取消之外的错误都算失败。
func (s *Service) gateCallWithin(ctx context.Context, d time.Duration, fn func(context.Context) error) error {
	done, err := s.gateBreaker.Allow()
	if err != nil {
		return fmt.Errorf("%w: %w", errGateUnavailable, err)
	}
	hctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	err = fn(hctx)
	switch {
	case err == nil:
		done(breaker.Success)
		return nil
	case ctx.Err() != nil:
		// 调用方自己取消或者到了截止时间：说明不了闸门的状态。把 ctx 的错误带上，
		// 客户端库这时返回的可能是网络层的超时，toStatus 靠 ctx 的错误才认得出这不是内部错误。
		done(breaker.Ignored)
		return fmt.Errorf("%w: %w", ctx.Err(), err)
	}
	done(breaker.Failure)
	return fmt.Errorf("%w: %w", errGateUnavailable, err)
}

func (s *Service) gateCall(ctx context.Context, fn func(context.Context) error) error {
	return s.gateCallWithin(ctx, cmp.Or(s.gateCfg.Timeout, gateTimeout), fn)
}

// gateRecoveredWithin 报告闸门的熔断器是不是在最近 d 之内才恢复。回收任务据此先不回收（见 GateReaper.RunOnce）。
func (s *Service) gateRecoveredWithin(d time.Duration) bool {
	at := s.gateRecoveredAt.Load()
	return at != 0 && s.now().Sub(time.Unix(0, at)) < d
}

// batchHash 是领券请求的“内容”：同一个幂等键用在另一个批次上，闸门靠它认出来。
func batchHash(batchID int64) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(batchID)) //nolint:gosec // 批次号是正数
}

// mint 算出一张在 at 领到的券。受理时作答、重放时作答、落库时写入用的都是它：同样的输入得到同一张券。
// at 只精确到毫秒（闸门的占用和消息里记的都是毫秒）。
func (s *Service) mint(b store.Batch, t store.Template, userID, id int64, key string, at time.Time) store.UserCoupon {
	c := store.UserCoupon{
		ID: id, UserID: userID, BatchID: b.ID, TemplateID: t.ID, Status: store.CouponAvailable,
		ClaimKey: key, ClaimedAt: at,
	}
	c.ValidFrom, c.ValidUntil = validity(t, at)
	c.RemindAt = remindAt(c.ValidFrom, c.ValidUntil, at, s.remindLead)
	return c
}

// claimGated 是 gated 的批次的领券。返回的券可能还没有写进库里。
//
// 能答 200 的只有三种情形，每一种都有东西保证这张券会落库：
//
//   - 这一次放行了，并且消息发出去了。
//   - 重放，占用还在：已经被落库认领的，落库正在做；没被认领的把消息再发一遍才答
//     （上一次可能在放行之后、发消息之前崩溃了，那笔占用没有消息，到了宽限期会被回收）。
//   - 重放，占用不在了：券在库里，读出来。
func (s *Service) claimGated(ctx context.Context, b store.Batch, t store.Template, userID int64, key string) (store.UserCoupon, store.Template, error) {
	var none store.UserCoupon
	if s.gate == nil || (s.gateCfg.Off != nil && s.gateCfg.Off()) {
		return none, t, errx.Degraded(errx.ReasonCouponUnavailable, "coupon batch %d: claiming through the gate is off", b.ID)
	}
	now := s.now().Truncate(time.Millisecond)
	slot := s.store.SlotOfUser(userID)
	hash := batchHash(b.ID)

	_, validUntil := validity(t, now)
	if now.Before(b.ClaimFrom) || !now.Before(b.ClaimUntil) || !now.Before(validUntil) {
		// 不在领取时间里：不能再放行，但以前用这个键领到过的要照旧作答（和第一版一样，重放先于时间的判断）。
		return s.replayClosed(ctx, b, t, userID, key, hash)
	}

	// 闸门内存到水位：不再放行新的。放在重放（上面的 replayClosed）之后、Hold 之前，什么都还没发生。
	// 领取期间带旧键的重放也会被拒绝（它本来不写任何东西）：要分开就得先读一次幂等键，热路径上多一次往返，不值得。
	if s.gateMemoryFull() {
		claimsGateFull.Add(ctx, 1)
		return none, t, errGateFull
	}
	id, err := s.nextID(ctx, userID)
	if err != nil {
		return none, t, err
	}
	req := stockgate.HoldRequest{
		OrderID: id, UserID: userID, IdempotencyKey: key, RequestHash: hash,
		Items: []stockgate.Item{{SKUID: b.ID, Quantity: 1}},
		Now:   now, IdempotencyTTL: b.ClaimUntil.Sub(now) + idempotencyGrace,
		Backlog: s.gateCfg.Backlog, Queue: strconv.Itoa(slot),
	}
	res, err := s.hold(ctx, req)
	if err != nil {
		s.finishUnknownAdmission(ctx, s.mint(b, t, userID, id, key, now))
		return none, t, err
	}
	if res.Outcome == stockgate.NotLoaded {
		if err = s.loadBatch(ctx, b); err != nil {
			return none, t, err
		}
		if res, err = s.hold(ctx, req); err != nil {
			s.finishUnknownAdmission(ctx, s.mint(b, t, userID, id, key, now))
			return none, t, err
		}
	}

	switch res.Outcome {
	case stockgate.Held:
		fresh := s.mint(b, t, userID, id, key, now)
		if err := s.sendClaim(ctx, fresh); err != nil {
			if !s.undoAdmission(ctx, fresh, err) {
				return none, t, errx.Degraded(errx.ReasonCouponUnavailable, "coupon batch %d: claim could not be queued, retry later", b.ID)
			}
		}
		claimsAdmitted.Add(ctx, 1)
		return fresh, t, nil
	case stockgate.Duplicate:
		return s.replayGated(ctx, b, t, userID, res.OrderID, key)
	case stockgate.KeyReused:
		return none, t, errx.New(codes.AlreadyExists, errx.ReasonIdempotencyKeyReused, "idempotency key was used to claim from another batch")
	case stockgate.Insufficient:
		return none, t, errx.New(codes.FailedPrecondition, errx.ReasonCouponSoldOut, "coupon batch %d is sold out", b.ID)
	case stockgate.LimitExceeded:
		return none, t, errx.New(codes.FailedPrecondition, errx.ReasonCouponClaimLimitReached,
			"user has claimed %d coupons from batch %d, the limit", b.PerUserLimit, b.ID)
	case stockgate.Backlogged:
		if opt, ok := backlogOpts[res.Rule]; ok {
			claimsBacklogged.Add(ctx, 1, opt)
		}
		return none, t, errx.New(codes.ResourceExhausted, errx.ReasonBacklogged, "too many claims are waiting, retry later")
	case stockgate.NotLoaded:
		// 刚装载过又没有了：Redis 正在丢数据或者被清空。
		return none, t, errx.Degraded(errx.ReasonCouponUnavailable, "coupon batch %d is not loaded into the gate", b.ID)
	}
	return none, t, fmt.Errorf("coupon gate returned unknown outcome %d", res.Outcome)
}

func (s *Service) hold(ctx context.Context, req stockgate.HoldRequest) (res stockgate.HoldResult, err error) {
	err = s.gateCall(ctx, func(ctx context.Context) (err error) {
		res, err = s.gate.Hold(ctx, req)
		return err
	})
	return res, err
}

// finishUnknownAdmission 在受理的那一次闸门调用出错（多半是超时）之后，过一会儿去看它到底放行了没有，放行了就把消息补发出去。
//
// 调闸门超时不等于没执行：命令可能已经到了 Redis，占用登记了，只是回复没有在时限里读到。这一头答的是“暂时不可用”，
// 也没有发消息，那笔占用就没有人认领，要等回收任务过了宽限期才还。平时这样的占用很少，无所谓；过载时每秒几十个，
// 半分钟之后“排队超时的占用太多”那条背压（stale）被它们触发，几乎所有人被拒，而被拒的请求照样要跑一次受理的脚本，
// 负载不降，超时继续：2026-12-21 的 C1 那一轮里放行从每秒 2000 掉到 600 并且不恢复（阶段计划 8b）。
//
// 为什么是补发而不是归还：客户端收到“暂时不可用”会带同一个键重试，重试在闸门里是重放，重放看到占用还在、
// 没被认领，会自己把消息发出去并且答 200（replayGated）。这时再把占用还掉，那条消息落库时认领不到，
// 一个得到过 200 的人就没有券了。补发和重放做的是同一件事，做两遍无害（同一批里的重复落库认得出来）；
// 归还和重放是相反的两件事，谁先谁后要在 Redis 里另加一把锁才分得清。
// 代价是没有重试的人也领到了一张：超时的含义本来就是“不知道成没成”，这里把它定成“成了”，和第一版提交超时的情形一样。
//
// 尽力而为：等的时候进程退出了、那时闸门还不通、消息发不出去，都不再管，占用留给回收任务。
// 同时在等的个数有上限，满了就不排（闸门整个不可用时每个请求都会走到这里，那时占用也并没有登记上）。
func (s *Service) finishUnknownAdmission(ctx context.Context, c store.UserCoupon) {
	select {
	case s.unknownSlots <- struct{}{}:
	default:
		unknownAdmissions.Add(ctx, 1, unknownDropped)
		return
	}
	ctx = context.WithoutCancel(ctx)
	s.unknown.Go(func() {
		defer func() { <-s.unknownSlots }()
		if s.unknownDelay > 0 {
			time.Sleep(s.unknownDelay)
		}
		unknownAdmissions.Add(ctx, 1, s.resolveUnknownAdmission(ctx, c))
	})
}

// resolveUnknownAdmission 看一笔结果不明的受理：占用在、没被认领就补发消息。返回值是记到指标上的结果。
func (s *Service) resolveUnknownAdmission(ctx context.Context, c store.UserCoupon) metric.AddOption {
	var (
		info  stockgate.HoldInfo
		found bool
	)
	err := s.gateCallWithin(ctx, landGateTimeout, func(ctx context.Context) (err error) {
		info, found, err = s.gate.Get(ctx, c.ID)
		return err
	})
	switch {
	case err != nil:
		return unknownFailed
	case !found:
		return unknownAbsent // 那一次调用确实没有执行；或者已经落库结清、被回收了
	case info.Claimed:
		return unknownClaimed // 重放已经把消息发了，落库正在做
	}
	if err := s.sendClaim(ctx, c); err != nil {
		s.logger.WarnContext(ctx, "hold of a timed-out admission found but its claim could not be queued, leaving it to the reaper",
			"user_coupon_id", c.ID, "user_id", c.UserID, "batch_id", c.BatchID, "error", err.Error())
		return unknownFailed
	}
	return unknownSent
}

// sendClaim 把一张放行的券发到 coupon.claims，分区是用户的 slot。
func (s *Service) sendClaim(ctx context.Context, c store.UserCoupon) error {
	key, value, err := eventx.MarshalCouponClaim(&eventv1.CouponClaim{
		UserCouponId: c.ID, UserId: c.UserID, BatchId: c.BatchID, IdempotencyKey: c.ClaimKey,
		ClaimTimeMs: c.ClaimedAt.UnixMilli(),
	})
	if err != nil {
		return err
	}
	sctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	//nolint:gosec // slot 数不超过 sharding.CouponSlots
	_, err = s.sender.Send(sctx, kafkax.Record{
		Topic: s.gateCfg.Topic, Key: key, Value: value, PinPartition: true, Partition: int32(s.store.SlotOfUser(c.UserID)),
	})
	return err
}

// undoAdmission 在消息发送失败之后撤销这次受理。返回 true 表示这张券其实会落库（或者已经落库），照常答 200。
//
// 发送失败不代表消息没到（应答可能丢在路上），所以不能直接把占用还掉：落库的一方可能已经认领了它。
// ReturnIfUnclaimed 和认领在 Redis 里互斥，三种结果：
//
//   - 还掉了：消息即使到了，落库也认领不到，会丢弃它。答“暂时不可用”，客户端带同一个键重试，是一次全新的受理。
//   - 已被认领：消息到了，落库正在做。按成功答。
//   - 占用不在了：落库做完并结清了（券在库里），或者被回收了。读一次库来分辨。
//
// 撤销本身失败（Redis 也坏了）时不知道是哪一种，答“暂时不可用”：占用留在那里，消息到了就落库，没到就等回收；
// 客户端带同一个键重试会走到重放。调用方可能已经走了，所以这里不用请求的 ctx。
func (s *Service) undoAdmission(ctx context.Context, c store.UserCoupon, sendErr error) (landing bool) {
	ctx = context.WithoutCancel(ctx)
	var res stockgate.ReapResult
	err := s.gateCall(ctx, func(ctx context.Context) (err error) {
		res, err = s.gate.ReturnIfUnclaimed(ctx, c.ID)
		return err
	})
	if err != nil {
		s.logger.ErrorContext(ctx, "claim not sent and its hold could not be returned",
			"user_coupon_id", c.ID, "user_id", c.UserID, "batch_id", c.BatchID, "send_error", sendErr.Error(), "error", err.Error())
		return false
	}
	switch res {
	case stockgate.ReapClaimed:
		return true
	case stockgate.ReapMissing:
		_, found, err := s.couponByID(ctx, c.UserID, c.ID)
		return err == nil && found
	case stockgate.ReapReturned:
		s.logger.WarnContext(ctx, "claim not sent, hold returned",
			"user_coupon_id", c.ID, "user_id", c.UserID, "batch_id", c.BatchID, "error", sendErr.Error())
	}
	return false
}

func (s *Service) couponByID(ctx context.Context, userID, id int64) (c store.UserCoupon, found bool, err error) {
	err = s.shardCall(ctx, s.store.SlotOfUser(userID), func(ctx context.Context) (err error) {
		c, found, err = s.store.GetUserCoupon(ctx, userID, id)
		return err
	})
	return c, found, err
}

// replayGated 答一次幂等重放：这个键以前放行过，券号是 id。见 claimGated 开头的三种情形。
func (s *Service) replayGated(ctx context.Context, b store.Batch, t store.Template, userID, id int64, key string) (store.UserCoupon, store.Template, error) {
	var (
		none store.UserCoupon
		hold stockgate.HoldInfo
		held bool
	)
	err := s.gateCall(ctx, func(ctx context.Context) (err error) {
		hold, held, err = s.gate.Get(ctx, id)
		return err
	})
	if err != nil {
		return none, t, err
	}
	if held {
		if hold.UserID != userID || len(hold.Items) != 1 || hold.Items[0].SKUID != b.ID {
			return none, t, fmt.Errorf("hold %d does not match the claim it was found for", id)
		}
		c := s.mint(b, t, userID, id, key, hold.At)
		if !hold.Claimed {
			if err := s.sendClaim(ctx, c); err != nil {
				// 不撤销：占用是上一次请求的，它的消息可能就在路上。
				s.logger.WarnContext(ctx, "replayed claim not sent", "user_coupon_id", id, "user_id", userID, "error", err.Error())
				return none, t, errx.Degraded(errx.ReasonCouponUnavailable, "coupon batch %d: claim could not be queued, retry later", b.ID)
			}
		}
		return c, t, nil
	}
	c, found, err := s.couponByID(ctx, userID, id)
	if err != nil {
		return none, t, err
	}
	if !found {
		// 键指着一张券，占用和券却都不在：读键和读占用之间它刚被撤销或者被落库拒绝了，或者 Redis 丢了一部分数据。
		// 重试时键多半已经没有了，会是一次全新的受理。
		return none, t, errx.Degraded(errx.ReasonCouponUnavailable, "coupon batch %d: claim is being settled, retry later", b.ID)
	}
	c, t, _, err = s.replay(ctx, c, b.ID)
	return c, t, err
}

// replayClosed 是不在领取时间里的请求：只答重放。先看闸门里的幂等键（领取结束后还留一小时，券可能还没落库），
// 再按幂等键读库；都没有就是“不在领取时间”。
func (s *Service) replayClosed(ctx context.Context, b store.Batch, t store.Template, userID int64, key string, hash []byte) (store.UserCoupon, store.Template, error) {
	var (
		none  store.UserCoupon
		id    int64
		same  bool
		found bool
	)
	err := s.gateCall(ctx, func(ctx context.Context) (err error) {
		id, same, found, err = s.gate.Idempotency(ctx, userID, key, hash)
		return err
	})
	switch {
	case err != nil && ctx.Err() != nil:
		return none, t, err
	case err != nil:
		// 闸门用不了时还可以按幂等键读库：领取早就结束的批次，重放不该因为 Redis 坏了而失败。
		found = false
	case found && !same:
		return none, t, errx.New(codes.AlreadyExists, errx.ReasonIdempotencyKeyReused, "idempotency key was used to claim from another batch")
	case found:
		return s.replayGated(ctx, b, t, userID, id, key)
	}
	var prev store.UserCoupon
	err = s.shardCall(ctx, s.store.SlotOfUser(userID), func(ctx context.Context) (err error) {
		prev, found, err = s.store.GetUserCouponByClaimKey(ctx, userID, key)
		return err
	})
	if err != nil {
		return none, t, err
	}
	if !found {
		return none, t, errx.New(codes.FailedPrecondition, errx.ReasonCouponBatchNotOpen, "coupon batch %d is not open for claiming", b.ID)
	}
	prev, t, _, err = s.replay(ctx, prev, b.ID)
	return prev, t, err
}

// loadBatch 把一个批次装载进闸门：可放行的数量取“总量减去库里已经领走的张数”，限购取每人限领。
// 闸门里已经有这个批次时什么都不改（stockgate.Load），所以重复、并发调用都没有关系；
// 这里排队只是为了不让一群同时到的请求各读一遍八个 slot。
//
// 两种时候会走到这里：批次第一次有人领（库里是 0 张，装进去的就是总量）；Redis 的数据没了。
// 后一种装进去的数是偏大的：已经放行、还没落库的那些没有算进去，每个人的已领数也没有了。
// 多放进来的人在落库时被库拒绝（land.go），不为它停下来等队列排空（设计文档第 5 节）。
func (s *Service) loadBatch(ctx context.Context, b store.Batch) error {
	v, _ := s.loads.LoadOrStore(b.ID, make(chan struct{}, 1))
	lock := v.(chan struct{})
	select {
	case lock <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-lock }()

	var claimed int64
	for slot := range s.store.Slots() {
		err := s.shardCall(ctx, slot, func(ctx context.Context) error {
			q, _, err := s.store.GetSlotQuota(ctx, slot, b.ID)
			claimed += q.Claimed
			return err
		})
		if err != nil {
			return err
		}
	}
	var loaded bool
	err := s.gateCall(ctx, func(ctx context.Context) (err error) {
		loaded, err = s.gate.Load(ctx, b.ID, max(b.Total-claimed, 0), int64(b.PerUserLimit))
		return err
	})
	if err != nil {
		return err
	}
	if loaded {
		s.logger.InfoContext(ctx, "coupon batch loaded into the gate", "batch_id", b.ID, "total", b.Total, "claimed", claimed)
	}
	return nil
}
