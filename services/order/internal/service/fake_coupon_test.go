package service

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	commonv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/common/v1"
	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
)

type couponState int

const (
	couponAvailable couponState = iota + 1
	couponHeld
	couponRedeemed
	couponExpired
)

type fakeUserCoupon struct {
	userID int64
	// face 是面额，threshold 是门槛（商品金额不低于它才能用，0 表示没有）。
	face, threshold int64
	state           couponState
	orderID         int64 // 占着或核销了它的订单
}

type lockState int

const (
	lockHeld lockState = iota + 1
	lockRedeemed
	lockReleased
)

type fakeLock struct {
	couponID int64
	state    lockState
	resp     *couponv1.LockResponse
}

// fakeCoupon 是按 coupon.proto 契约实现的内存版券服务：Lock 以 order_id 幂等，释放过的订单不能再锁
// （包括先于 Lock 到达的释放留下的标记）。只有一种券：固定面额、可以带门槛、全场可用，
// 优惠不超过“商品金额减 1 分”，按各行金额的比例分摊、余数给前面的行。
//
// consume 扮演券服务的订单事件消费者：paid 核销，cancelled、closed、failed 释放。
// 能对 Lock 按调用顺序注入故障（和 fakeInventory 用同一个 fault），也能改掉下一次成功的答复。
type fakeCoupon struct {
	mu      sync.Mutex
	coupons map[int64]*fakeUserCoupon
	locks   map[int64]*fakeLock // 按订单号
	faults  []fault
	// tamper 非空时用来改下一次成功的答复，用完即清。
	tamper  func(*couponv1.LockResponse)
	calls   int
	applied int // 真的把券从可用改成锁定的次数
	// impossible 记下 consume 遇到的不可能的组合（已支付的订单没有锁定、要释放的券已经核销）。
	impossible []string
}

func newFakeCoupon() *fakeCoupon {
	return &fakeCoupon{coupons: map[int64]*fakeUserCoupon{}, locks: map[int64]*fakeLock{}}
}

// add 给 userID 发一张券。
func (f *fakeCoupon) add(id, userID, face, threshold int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.coupons[id] = &fakeUserCoupon{userID: userID, face: face, threshold: threshold, state: couponAvailable}
}

func (f *fakeCoupon) expire(id int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.coupons[id].state = couponExpired
}

func (f *fakeCoupon) inject(fs ...fault) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.faults = append(f.faults, fs...)
}

func (f *fakeCoupon) tamperNext(fn func(*couponv1.LockResponse)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tamper = fn
}

func (f *fakeCoupon) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeCoupon) appliedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.applied
}

// coupon 返回一张券现在的状态和占着它的订单。
func (f *fakeCoupon) coupon(id int64) (couponState, int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.coupons[id]
	return c.state, c.orderID
}

func (f *fakeCoupon) impossibles() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.impossible...)
}

func (f *fakeCoupon) Lock(_ context.Context, in *couponv1.LockRequest, _ ...grpc.CallOption) (*couponv1.LockResponse, error) {
	f.mu.Lock()
	f.calls++
	var ft fault
	if len(f.faults) > 0 {
		ft, f.faults = f.faults[0], f.faults[1:]
	}
	f.mu.Unlock()
	if ft.before != nil {
		ft.before(in.GetOrderId())
	}
	if ft.err != nil {
		return nil, ft.err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	resp, err := f.lockLocked(in)
	if err != nil {
		return nil, err
	}
	if ft.errAfterApply != nil {
		return nil, ft.errAfterApply
	}
	// 返回副本：调用方和 tamper 改不到存下来的那一份。
	out := &couponv1.LockResponse{
		UserCouponId: resp.GetUserCouponId(),
		Discount:     &commonv1.Money{Amount: resp.GetDiscount().GetAmount(), Currency: resp.GetDiscount().GetCurrency()},
	}
	for _, l := range resp.GetLines() {
		out.Lines = append(out.Lines, &couponv1.LockedLine{SkuId: l.GetSkuId(), Discount: l.GetDiscount()})
	}
	if f.tamper != nil {
		f.tamper(out)
		f.tamper = nil
	}
	return out, nil
}

func (f *fakeCoupon) lockLocked(in *couponv1.LockRequest) (*couponv1.LockResponse, error) {
	if in.GetOrderId() <= 0 || in.GetUserId() <= 0 || in.GetUserCouponId() <= 0 || in.GetMerchantId() <= 0 ||
		len(in.GetCurrency()) != 3 || len(in.GetLines()) == 0 {
		return nil, errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument, "fake: bad lock request")
	}
	if l, ok := f.locks[in.GetOrderId()]; ok {
		switch {
		case l.state == lockReleased:
			return nil, errx.New(codes.FailedPrecondition, errx.ReasonCouponLockReleased, "fake: lock of order %d was released", in.GetOrderId())
		case l.couponID != in.GetUserCouponId():
			return nil, errx.New(codes.AlreadyExists, errx.ReasonCouponLockMismatch, "fake: order %d locked another coupon", in.GetOrderId())
		default:
			return l.resp, nil
		}
	}
	c, ok := f.coupons[in.GetUserCouponId()]
	if !ok || c.userID != in.GetUserId() {
		return nil, errx.New(codes.NotFound, errx.ReasonCouponNotFound, "fake: coupon %d not found", in.GetUserCouponId())
	}
	switch c.state {
	case couponAvailable:
	case couponExpired:
		return nil, errx.New(codes.FailedPrecondition, errx.ReasonCouponExpired, "fake: coupon expired")
	default:
		return nil, errx.New(codes.FailedPrecondition, errx.ReasonCouponAlreadyUsed, "fake: coupon in use")
	}
	var goods int64
	for _, l := range in.GetLines() {
		goods += l.GetAmount()
	}
	discount := min(c.face, goods-1)
	if goods < c.threshold || discount <= 0 {
		return nil, errx.New(codes.FailedPrecondition, errx.ReasonCouponNotApplicable, "fake: order does not qualify")
	}
	resp := &couponv1.LockResponse{
		UserCouponId: in.GetUserCouponId(),
		Discount:     &commonv1.Money{Amount: discount, Currency: in.GetCurrency()},
	}
	var given int64
	for _, l := range in.GetLines() {
		share := discount * l.GetAmount() / goods
		given += share
		resp.Lines = append(resp.Lines, &couponv1.LockedLine{SkuId: l.GetSkuId(), Discount: share})
	}
	for i := 0; given < discount; i = (i + 1) % len(resp.GetLines()) {
		if resp.GetLines()[i].GetDiscount() < in.GetLines()[i].GetAmount() {
			resp.Lines[i].Discount++
			given++
		}
	}
	c.state, c.orderID = couponHeld, in.GetOrderId()
	f.locks[in.GetOrderId()] = &fakeLock{couponID: in.GetUserCouponId(), state: lockHeld, resp: resp}
	f.applied++
	return resp, nil
}

// consume 按券服务的规则处理订单事件，可以重复处理同一批事件（两个动作都幂等）。
// 不带券号的事件跳过，和真的券服务一样：order 漏带券号的话，券就一直锁着，测试会看到。
func (f *fakeCoupon) consume(evs []*eventv1.OrderEvent) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, ev := range evs {
		if ev.GetUserCouponId() == 0 {
			continue
		}
		l := f.locks[ev.GetOrderId()]
		switch ev.GetBody().(type) {
		case *eventv1.OrderEvent_Paid:
			switch {
			case l == nil || l.state == lockReleased:
				f.impossible = append(f.impossible, "paid order without a held coupon")
			case l.state == lockHeld:
				l.state = lockRedeemed
				f.coupons[l.couponID].state = couponRedeemed
			}
		case *eventv1.OrderEvent_Cancelled, *eventv1.OrderEvent_Closed, *eventv1.OrderEvent_Failed:
			switch {
			case l == nil:
				// 空回滚：留下标记，挡住迟到的 Lock。
				f.locks[ev.GetOrderId()] = &fakeLock{couponID: ev.GetUserCouponId(), state: lockReleased}
			case l.state == lockRedeemed:
				f.impossible = append(f.impossible, "release of a redeemed coupon")
			case l.state == lockHeld:
				l.state = lockReleased
				c := f.coupons[l.couponID]
				c.state, c.orderID = couponAvailable, 0
			}
		}
	}
}
