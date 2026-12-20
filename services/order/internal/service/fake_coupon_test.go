package service

import (
	"context"
	"slices"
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
	shop            bool  // 店铺券（先算）；否则是平台券
}

type lockState int

const (
	lockHeld lockState = iota + 1
	lockRedeemed
	lockReleased
)

type fakeLock struct {
	couponIDs []int64 // 从小到大
	state     lockState
	resp      *couponv1.LockResponse
}

// fakeCoupon 是按 coupon.proto 契约实现的内存版券服务：Lock 以 order_id 幂等，释放过的订单不能再锁
// （包括先于 Lock 到达的释放留下的标记）。只有一种券：固定面额、可以带门槛、全场可用，
// 优惠不超过“商品金额减 1 分”，按各行金额的比例分摊、余数给前面的行。
// 一笔订单可以用两张：一张店铺券、一张平台券，店铺券先算，平台券按减过之后的金额算；
// 同一层的两张不能同用。有一张不能用就一张都不锁。
//
// consume 扮演券服务的订单事件消费者：paid 核销，cancelled、closed、failed 释放。
// 能对 Lock 按调用顺序注入故障（和 fakeInventory 用同一个 fault），也能改掉下一次成功的答复。
type fakeCoupon struct {
	mu      sync.Mutex
	coupons map[int64]*fakeUserCoupon
	locks   map[int64]*fakeLock // 按订单号
	faults  []fault
	// tamper 非空时用来改下一次成功的答复，用完即清。
	tamper func(*couponv1.LockResponse)
	// legacy 为真时答复里没有按券的明细，像还没升级的券服务。
	legacy  bool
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

// addShop 给 userID 发一张店铺券。
func (f *fakeCoupon) addShop(id, userID, face, threshold int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.coupons[id] = &fakeUserCoupon{userID: userID, face: face, threshold: threshold, state: couponAvailable, shop: true}
}

func (f *fakeCoupon) setLegacy(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.legacy = on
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
	if !f.legacy {
		for _, c := range resp.GetCoupons() {
			out.Coupons = append(out.Coupons, &couponv1.LockedCoupon{UserCouponId: c.GetUserCouponId(), Discount: c.GetDiscount()})
		}
	}
	if f.tamper != nil {
		f.tamper(out)
		f.tamper = nil
	}
	return out, nil
}

func (f *fakeCoupon) lockLocked(in *couponv1.LockRequest) (*couponv1.LockResponse, error) {
	ids := slices.Sorted(slices.Values(in.GetUserCouponIds()))
	if one := in.GetUserCouponId(); one != 0 {
		if len(ids) > 0 {
			return nil, errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument, "fake: both coupon fields are set")
		}
		ids = []int64{one}
	}
	if in.GetOrderId() <= 0 || in.GetUserId() <= 0 || len(ids) < 1 || len(ids) > 2 || ids[0] <= 0 || in.GetMerchantId() <= 0 ||
		len(in.GetCurrency()) != 3 || len(in.GetLines()) == 0 || (len(ids) == 2 && ids[0] == ids[1]) {
		return nil, errx.New(codes.InvalidArgument, errx.ReasonInvalidArgument, "fake: bad lock request")
	}
	if l, ok := f.locks[in.GetOrderId()]; ok {
		switch {
		case l.state == lockReleased:
			return nil, errx.New(codes.FailedPrecondition, errx.ReasonCouponLockReleased, "fake: lock of order %d was released", in.GetOrderId())
		case !slices.Equal(l.couponIDs, ids):
			return nil, errx.New(codes.AlreadyExists, errx.ReasonCouponLockMismatch, "fake: order %d locked other coupons", in.GetOrderId())
		default:
			return l.resp, nil
		}
	}
	coupons := make([]*fakeUserCoupon, len(ids))
	for i, id := range ids {
		c, ok := f.coupons[id]
		if !ok || c.userID != in.GetUserId() {
			return nil, errx.New(codes.NotFound, errx.ReasonCouponNotFound, "fake: coupon %d not found", id)
		}
		switch c.state {
		case couponAvailable:
		case couponExpired:
			return nil, errx.New(codes.FailedPrecondition, errx.ReasonCouponExpired, "fake: coupon expired")
		default:
			return nil, errx.New(codes.FailedPrecondition, errx.ReasonCouponAlreadyUsed, "fake: coupon in use")
		}
		coupons[i] = c
	}
	// 计算的先后：店铺券在前。
	order := []int{0}
	if len(ids) == 2 {
		if coupons[0].shop == coupons[1].shop {
			return nil, errx.New(codes.FailedPrecondition, errx.ReasonCouponNotStackable, "fake: two coupons of one layer")
		}
		order = []int{0, 1}
		if coupons[1].shop {
			order = []int{1, 0}
		}
	}
	resp := &couponv1.LockResponse{
		UserCouponId: ids[0],
		Discount:     &commonv1.Money{Currency: in.GetCurrency()},
	}
	left := make([]int64, len(in.GetLines())) // 每一行还剩多少
	for i, l := range in.GetLines() {
		left[i] = l.GetAmount()
		resp.Lines = append(resp.Lines, &couponv1.LockedLine{SkuId: l.GetSkuId()})
	}
	for _, k := range order {
		c := coupons[k]
		var goods int64
		for _, a := range left {
			goods += a
		}
		discount := min(c.face, goods-1)
		if goods < c.threshold || discount <= 0 {
			return nil, errx.New(codes.FailedPrecondition, errx.ReasonCouponNotApplicable, "fake: order does not qualify")
		}
		shares := make([]int64, len(left))
		var given int64
		for i, a := range left {
			shares[i] = discount * a / goods
			given += shares[i]
		}
		for i := 0; given < discount; i = (i + 1) % len(left) {
			if shares[i] < left[i] {
				shares[i]++
				given++
			}
		}
		for i := range left {
			left[i] -= shares[i]
			resp.Lines[i].Discount += shares[i]
		}
		resp.Discount.Amount += discount
		resp.Coupons = append(resp.Coupons, &couponv1.LockedCoupon{UserCouponId: ids[k], Discount: discount})
	}
	for _, c := range coupons {
		c.state, c.orderID = couponHeld, in.GetOrderId()
	}
	f.locks[in.GetOrderId()] = &fakeLock{couponIDs: ids, state: lockHeld, resp: resp}
	f.applied += len(ids)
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
				for _, id := range l.couponIDs {
					f.coupons[id].state = couponRedeemed
				}
			}
		case *eventv1.OrderEvent_Cancelled, *eventv1.OrderEvent_Closed, *eventv1.OrderEvent_Failed:
			switch {
			case l == nil:
				// 空回滚：留下标记，挡住迟到的 Lock。
				f.locks[ev.GetOrderId()] = &fakeLock{couponIDs: []int64{ev.GetUserCouponId()}, state: lockReleased}
			case l.state == lockRedeemed:
				f.impossible = append(f.impossible, "release of a redeemed coupon")
			case l.state == lockHeld:
				l.state = lockReleased
				for _, id := range l.couponIDs {
					c := f.coupons[id]
					c.state, c.orderID = couponAvailable, 0
				}
			}
		}
	}
}
