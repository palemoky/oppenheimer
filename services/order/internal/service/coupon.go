package service

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/breaker"
	"github.com/palemoky/oppenheimer/pkg/degrade"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/order/internal/store"
)

// 本文件是下单用券（设计文档 8a 第 5 节）。
//
// 券是订单、库存之外的第三种资源，接进来的方式和库存一样：落库时同步“占”（Reserve 之后接着 Lock），
// 之后靠订单事件“确认”或“释放”。order 只做第一步；核销和释放是券服务消费 order.events 自己做的，
// 所以 order 要保证的只有两件事：
//
//  1. 带券的订单只有 Lock 成功才能走到待支付，写进订单的应付金额是减过优惠的。
//  2. 带券的订单的每一条事件都带着券号，而且订单走到任何一个终态都有事件。第 2 条本来就成立（outbox），
//     这里只是让事件多带一个字段（transition 和 HandlePaymentEvent）。
//
// 有了这两条，order 这一侧就不需要任何“撤销 Lock”的代码：凡是 Lock 可能成功了、而订单没有走到待支付的情况
// （超时、order 崩溃、订单被创建超时置为失败），订单最终都是 FAILED，failed 事件带着券号，券服务据此释放；
// Lock 还在路上的，释放留下的标记会挡住它。
//
// 只有请求里带了 user_coupon_id 的订单才走到这里；不带的订单不调券服务，和加这个功能之前完全一样。

// SwitchCoupon 是下单用券的降级开关的名字。关掉之后带券的下单请求在受理时被拒绝（503），不带券的照常。
const SwitchCoupon = "coupon"

// couponBreakerName 是券服务熔断器的名字。
const couponBreakerName = "coupon"

// CouponLocker 是券服务里这里用到的那一个方法，由 couponv1.CouponServiceClient 实现。
type CouponLocker interface {
	Lock(ctx context.Context, in *couponv1.LockRequest, opts ...grpc.CallOption) (*couponv1.LockResponse, error)
}

// errCouponUnknown 表示 Lock 的结果未知（超时、不可达、券服务自己的库不可用），券可能锁上了也可能没有。
// 订单保持 CREATING，原地重试即可：Lock 以 order_id 幂等。它不算落库的失败，见 lockCoupon。
var errCouponUnknown = errors.New("coupon lock outcome unknown")

// 受理时拒绝带券订单的两个错误（errx.Degraded，网关映射成 503）。都是“什么都没有发生”：
// 不带券重新下单，或者稍后用同一个幂等键重试。
var (
	errCouponOff = errx.Degraded(errx.ReasonFeatureDisabled,
		"coupons cannot be used right now; order without the coupon or retry later")
	errCouponUnavailable = errx.Degraded(errx.ReasonCouponUnavailable,
		"the coupon service is unavailable; order without the coupon or retry with the same idempotency key")
)

// 一次锁券的结局（order.coupon_locks 的 result）。
const (
	couponLocked = "locked"
	// couponRejected：券服务明确说这张券不能用，订单置为失败。
	couponRejected = "rejected"
	// couponUnknown：结果未知，订单留在 CREATING 等重试。
	couponUnknown = "unknown"
	// couponGivenUp：熔断器打开（或者没有配置券服务），没有调用，订单置为失败。
	couponGivenUp = "given_up"
	// couponInvalid：券服务答了，但答的内容不合法或者和这笔订单对不上，进死信。
	couponInvalid = "invalid"
)

var (
	couponLocksCounter = otelx.Counter(meter, "order.coupon_locks", "Coupon locks attempted while landing an order, by result")
	couponLockOpts     = optsByValue("result", couponLocked, couponRejected, couponUnknown, couponGivenUp, couponInvalid)
)

func couponLockDone(ctx context.Context, result string) {
	if opt, ok := couponLockOpts[result]; ok {
		couponLocksCounter.Add(ctx, 1, opt)
	}
}

// isCouponReason 判断一个 fail_reason 是不是因为券（券不能用，或者券服务不可用）。
func isCouponReason(reason string) bool { return strings.HasPrefix(reason, "COUPON_") }

// admitCoupon 在受理之前检查带券的订单现在能不能用券。在 Hold 之前调用：被拒绝时什么都没有发生。
//
// 这里不查券本身（受理不碰 MySQL，也还没有价格，设计文档 8a 第 5 节）。只挡“明知道这一单落库时一定失败”的两种：
// 用券被关掉或者没有配置券服务；券服务的熔断器开着。不挡的话用户先拿到 202，随后订单变成 FAILED，
// 和 admitLanding 要避免的是同一件事。
//
// 熔断器是每个实例自己的：它由落库那一侧的 Lock 喂，没有分到分区的实例看不到失败、不会拒绝，
// 那些订单落库时由 lockCoupon 置为失败。
//
// 这里只是问熔断器“现在放不放行”，自己不调用券服务，所以拿到名额立刻按 Ignored 还回去：
// 冷却时间到了之后（半开）受理放行，真正的探测是这笔订单落库时的那一次 Lock。
// 不能直接读 State()：熔断器是在有人申请调用时才从打开走到半开的，只读状态的话它永远停在打开。
// 半开时有一个很小的窗口：受理刚好拿着探测的名额、还没还回去，落库的 Lock 这时来申请会被拒绝，
// 那笔订单被置为失败。只在半开时出现，后果和熔断器还没恢复一样。
func (s *Service) admitCoupon(couponID int64) error {
	if couponID == 0 {
		return nil
	}
	if s.coupon == nil || s.swCoupon.Off() {
		return errCouponOff
	}
	done, err := s.couponBreaker.Allow()
	if err != nil {
		return errCouponUnavailable
	}
	done(breaker.Ignored)
	return nil
}

// lockCoupon 为一笔预占成功的带券订单锁券。priced 是按预占结果定好价的各行，goods 是它们的金额之和。
// 四种结局：
//
//   - 锁上了：返回总优惠和带着分摊的各行（顺序同 priced），reason 为空。
//   - 券不能用（reason 非空，err 为 nil）：调用方把订单置为 FAILED，原因就是 reason。券服务给的四个业务原因
//     原样用；券服务不可用而又不再等的时候是 COUPON_UNAVAILABLE。
//   - 结果未知（errCouponUnknown）：订单留在 CREATING，由消费者原地重试。
//   - 答复不可用（ErrUnrecoverable）：重试也一样，进死信；订单由创建超时置为 FAILED。
//
// 结果未知的时候为什么不一直重试下去：落库的消费者对普通错误没有重试上限（ADR-0021），消息原地重试时
// 它所在的分区是停住的。库存不可用时停住是对的，每一笔订单都要库存；券只有带券的订单才用，券服务坏了
// 不应该让同一个分区里不带券的订单也排在后面等。所以券服务有一个熔断器：
//
//   - 关着：结果未知就重试。抖一下（一次超时）的订单重试一两次就过去了，用户感觉不到。
//   - 开了（连续失败了几次）：不再调用，带券的订单直接置为 FAILED（COUPON_UNAVAILABLE），分区继续往下走；
//     受理那一侧同时开始拒绝带券的请求（admitCoupon）。
//
// 熔断器打开时把订单置为失败是安全的，即使这笔订单前一次的 Lock 其实已经成功了：failed 事件带着券号，
// 券服务据此释放；没有锁定记录时它留下“已释放”的标记，挡住还在路上的 Lock。
//
// 同样的理由，结果未知不报告给落库健康（HandleOrderSubmitted）：那个熔断器打开会拒绝所有下单。
func (s *Service) lockCoupon(ctx context.Context, o *store.Order, merchantID int64, currency string,
	goods int64, priced []store.Item,
) (discount int64, items []store.Item, reason string, err error) {
	if s.coupon == nil {
		// 受理的实例配了券服务、落库的实例没有配（配置不一致，或者滚动更新的中途）。
		couponLockDone(ctx, couponGivenUp)
		return 0, nil, errx.ReasonCouponUnavailable, nil
	}
	req := &couponv1.LockRequest{
		OrderId: o.OrderID, UserId: o.UserID, UserCouponId: o.UserCouponID,
		MerchantId: merchantID, Currency: currency,
		Lines: make([]*couponv1.LockLine, 0, len(priced)),
	}
	for _, it := range priced {
		// priceItems 已经算过同一个乘积并检查过溢出。
		req.Lines = append(req.Lines, &couponv1.LockLine{SkuId: it.SKUID, Amount: it.UnitPrice * int64(it.Quantity)})
	}

	done, berr := s.couponBreaker.Allow()
	if berr != nil {
		// 熔断器没有放行不是这次推进的错误：它的意思是“不等券服务了”，订单按券不可用置为失败（见上面的说明）。
		couponLockDone(ctx, couponGivenUp)
		return 0, nil, errx.ReasonCouponUnavailable, nil //nolint:nilerr // 有意的：不放行按“券不可用”作答
	}
	resp, lerr := s.coupon.Lock(ctx, req)
	if lerr == nil {
		done(breaker.Success)
		items, discount, err = checkLocked(req, resp, goods, priced)
		if err != nil {
			couponLockDone(ctx, couponInvalid)
			return 0, nil, "", fmt.Errorf("%w: invalid coupon lock response for order %d: %w", ErrUnrecoverable, o.OrderID, err)
		}
		couponLockDone(ctx, couponLocked)
		return discount, items, "", nil
	}
	switch r := errx.Reason(lerr); {
	case r == errx.ReasonCouponNotFound, r == errx.ReasonCouponAlreadyUsed,
		r == errx.ReasonCouponExpired, r == errx.ReasonCouponNotApplicable,
		// 这笔订单的锁定已经被释放：只有订单走到终态（或对账修复）才会释放，订单不会再往前走了。
		// 和库存的 RESERVATION_RELEASED 一样处理；订单已经是终态时 failAdvance 什么都不改。
		r == errx.ReasonCouponLockReleased:
		done(breaker.Success)
		couponLockDone(ctx, couponRejected)
		return 0, nil, r, nil
	case r == errx.ReasonCouponLockMismatch, errx.Code(lerr) == codes.InvalidArgument:
		// 每次推进发出的请求都来自同一份落库数据和同一次预占的结果，不可能和上一次不同；
		// 参数不合法也是重试多少次都一样。不自作主张修复。
		done(breaker.Success)
		couponLockDone(ctx, couponInvalid)
		return 0, nil, "", fmt.Errorf("%w: coupon lock of order %d: %w", ErrUnrecoverable, o.OrderID, lerr)
	default:
		// 超时、不可达、被边车摘除、券服务自己的库不可用（COUPON_UNAVAILABLE）：券可能锁上了也可能没有。
		done(depOutcome(ctx, lerr))
		couponLockDone(ctx, couponUnknown)
		return 0, nil, "", fmt.Errorf("order %d: %w: %w", o.OrderID, errCouponUnknown, lerr)
	}
}

// checkLocked 核对券服务的答复，返回带着分摊的各行（顺序同 priced）和总优惠。
//
// 优惠是券服务算的（规则在它手里，算两遍迟早不一致），order 不重算，只核对答复自洽、和这笔订单对得上：
// 答的是这张券、这个币种；总优惠大于 0、严格小于商品金额（不产生 0 元订单）；每一行都有分摊、不为负、
// 不超过这一行的金额；分摊加起来等于总优惠。任何一项不满足都不写进订单：这些数随后就是用户要付的钱。
func checkLocked(req *couponv1.LockRequest, resp *couponv1.LockResponse, goods int64, priced []store.Item) ([]store.Item, int64, error) {
	if got := resp.GetUserCouponId(); got != req.GetUserCouponId() {
		return nil, 0, fmt.Errorf("response is for coupon %d, want %d", got, req.GetUserCouponId())
	}
	d := resp.GetDiscount()
	if d == nil || d.GetCurrency() != req.GetCurrency() {
		return nil, 0, fmt.Errorf("discount currency %q, order currency %q", d.GetCurrency(), req.GetCurrency())
	}
	discount := d.GetAmount()
	if discount <= 0 || discount >= goods {
		return nil, 0, fmt.Errorf("discount %d is not within (0, %d)", discount, goods)
	}
	if len(resp.GetLines()) != len(priced) {
		return nil, 0, fmt.Errorf("response has %d lines, want %d", len(resp.GetLines()), len(priced))
	}
	bySKU := make(map[int64]int64, len(priced))
	for _, l := range resp.GetLines() {
		if _, dup := bySKU[l.GetSkuId()]; dup {
			return nil, 0, fmt.Errorf("duplicate line for sku %d", l.GetSkuId())
		}
		bySKU[l.GetSkuId()] = l.GetDiscount()
	}
	out := make([]store.Item, len(priced))
	var sum int64
	for i, it := range priced {
		share, ok := bySKU[it.SKUID]
		if !ok {
			return nil, 0, fmt.Errorf("no line for sku %d", it.SKUID)
		}
		// 每一行不超过自己的金额，各行金额之和是 goods（没有溢出），所以 sum 不会溢出。
		if amount := it.UnitPrice * int64(it.Quantity); share < 0 || share > amount {
			return nil, 0, fmt.Errorf("line discount %d of sku %d is not within [0, %d]", share, it.SKUID, amount)
		}
		sum += share
		out[i] = it
		out[i].Discount = share
	}
	if sum != discount {
		return nil, 0, fmt.Errorf("line discounts add up to %d, discount is %d", sum, discount)
	}
	return out, discount, nil
}

// couponStatus 是下单用券当前的状态，给 GET /degrade 用。
func (s *Service) couponStatus() degrade.Status {
	if s.coupon == nil {
		return degrade.Status{Degraded: true, Detail: "the coupon service is not configured: orders with a coupon are rejected"}
	}
	st := s.couponBreaker.Stats()
	return degrade.Status{
		Degraded: st.State != breaker.Closed,
		Detail:   fmt.Sprintf("%s=%s(opens=%d,rejected=%d)", couponBreakerName, st.State, st.Opens, st.Rejected),
	}
}

// hashCoupon 把券号算进请求哈希：同一个幂等键换了券是另一个请求。前面的一个字节把它和别的段分开
// （商品明细 12 字节一组，配送 25 字节，券 9 字节，任意组合的总长度都不相同）；不带券的请求不调用它，哈希和以前一样。
func hashCoupon(h interface{ Write([]byte) (int, error) }, couponID int64) {
	var buf [1 + 8]byte
	buf[0] = 'C'
	binary.BigEndian.PutUint64(buf[1:], uint64(couponID)) //nolint:gosec // 已校验为正数
	_, _ = h.Write(buf[:])
}
