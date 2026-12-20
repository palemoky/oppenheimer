package rule

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"time"
)

// 多张券用在一笔订单上：能不能一起用（CheckStack）、一起减多少（ApplyStack）、手里的券怎么选最划算（Best）。
// 仍然只有纯计算。设计见 docs/design/8b-coupon-stacking.md，取舍见 ADR-0067。

// Layer 是券的层。它决定计算的先后（小的在前），也决定互斥：同一层的两张券不能同用。
// 取值和表里的 layer 列一致。层和适用范围是两回事：范围说减在哪些商品上，层说谁出钱、先后怎么排。
type Layer uint8

const (
	// LayerShop 店铺券，先算。
	LayerShop Layer = 1
	// LayerPlatform 平台券，在店铺券减过之后的金额上算。
	LayerPlatform Layer = 2
)

// Valid 报告 l 是不是认识的层。
func (l Layer) Valid() bool { return l == LayerShop || l == LayerPlatform }

const (
	// MaxStack 是一笔订单最多能用的券的张数：每层一张。
	MaxStack = 2
	// MaxCandidates 是选最优组合时最多看多少张券。调用方取用户最先到期的这么多张。
	MaxCandidates = 100
)

// Coupon 是参加叠加计算的一张券。
type Coupon struct {
	// ID 是用户券的号（user_coupon_id），大于 0。
	ID   int64
	Rule Rule
	// Layer 来自模板。
	Layer Layer
	// Exclusive 为真时这张券只能单独用。
	Exclusive bool
	// ValidUntil 是这张券的到期时间。只在 Best 里用来打破平局（先到期的先用），不参与金额的计算。
	ValidUntil time.Time
}

var (
	// ErrInvalidStack 表示这一组券本身不成立：一张都没有、超过 MaxStack 张、券号重复或不是正数、层不认识。是调用方的错误。
	ErrInvalidStack = errors.New("invalid coupon stack")
	// ErrNotStackable 表示这几张券各自都可能能用，但不能一起用：两张在同一层，或者其中有只能单独用的。
	ErrNotStackable = errors.New("coupons cannot be used together")
)

// NotApplicableError 指出一组券里是哪一张用不到订单上。errors.Is(err, ErrNotApplicable) 为真。
type NotApplicableError struct {
	// ID 是那张券的号。
	ID  int64
	Err error
}

func (e *NotApplicableError) Error() string { return fmt.Sprintf("coupon %d: %v", e.ID, e.Err) }
func (e *NotApplicableError) Unwrap() error { return e.Err }

// CheckStack 检查一组券能不能一起用。不看订单：只看张数、券号和各自的层、是否只能单独用。
func CheckStack(cs []Coupon) error {
	if len(cs) == 0 || len(cs) > MaxStack {
		return fmt.Errorf("%w: %d coupons, want 1 to %d", ErrInvalidStack, len(cs), MaxStack)
	}
	for i, c := range cs {
		if c.ID <= 0 {
			return fmt.Errorf("%w: coupon id %d", ErrInvalidStack, c.ID)
		}
		if !c.Layer.Valid() {
			return fmt.Errorf("%w: coupon %d has unknown layer %d", ErrInvalidStack, c.ID, c.Layer)
		}
		for _, d := range cs[:i] {
			if d.ID == c.ID {
				return fmt.Errorf("%w: coupon %d appears twice", ErrInvalidStack, c.ID)
			}
		}
	}
	// 先查完“请求本身不对”的，再查“不能一起用”的：两种都有时报前一种。
	for i, c := range cs {
		if c.Exclusive && len(cs) > 1 {
			return fmt.Errorf("%w: coupon %d can only be used alone", ErrNotStackable, c.ID)
		}
		for _, d := range cs[:i] {
			if d.Layer == c.Layer {
				return fmt.Errorf("%w: coupons %d and %d are in the same layer", ErrNotStackable, d.ID, c.ID)
			}
		}
	}
	return nil
}

// CouponResult 是一组券里的一张在这笔订单上减掉的钱。
type CouponResult struct {
	ID int64
	// Discount 是这张券的优惠，大于 0。
	Discount int64
	// Lines 是这张券在每一行上的分摊，和 Order.Lines 一一对应，加起来等于 Discount。
	Lines []int64
}

// StackResult 是一组券在一笔订单上的优惠。
type StackResult struct {
	// Discount 是总优惠，等于各张券的优惠之和，大于 0，严格小于各行金额之和。
	Discount int64
	// Lines 是每一行的总分摊（各张券在这一行上的分摊之和），不超过这一行的金额。
	Lines []int64
	// Coupons 按计算的先后排列（层小的在前），和传入的次序无关。
	Coupons []CouponResult
}

// ApplyStack 算一组券在 o 上的优惠。
//
// 逐层计算：按层从小到大，每一张券看到的是前面的券减过之后的订单（各行的金额换成还剩的金额），
// 门槛和折扣都按减过之后的数算。每一张用的就是 Apply，所以只有一张券时结果和 Apply 相同。
//
// 总优惠严格小于整单金额这一条不用另外保证：Apply 每次都把优惠压在“还剩的整单金额减 1 分”以内，每一层之后至少还剩 1 分。
//
// 任何一张用不上，整组都不算数，返回 *NotApplicableError 指出是哪一张：不会悄悄去掉一张按剩下的算。
// 这一组不能一起用时返回 ErrNotStackable 或 ErrInvalidStack（见 CheckStack）。
func ApplyStack(cs []Coupon, o Order) (StackResult, error) {
	if err := CheckStack(cs); err != nil {
		return StackResult{}, err
	}
	ordered := slices.Clone(cs)
	// CheckStack 保证了各张的层互不相同，次序是唯一的。
	slices.SortFunc(ordered, func(a, b Coupon) int { return cmp.Compare(a.Layer, b.Layer) })

	// rest 是各行还剩的金额：每算完一张就减掉它的分摊。
	rest := Order{MerchantID: o.MerchantID, Currency: o.Currency, Lines: slices.Clone(o.Lines)}
	out := StackResult{Lines: make([]int64, len(o.Lines)), Coupons: make([]CouponResult, 0, len(ordered))}
	for _, c := range ordered {
		res, err := Apply(c.Rule, rest)
		if err != nil {
			if errors.Is(err, ErrNotApplicable) {
				return StackResult{}, &NotApplicableError{ID: c.ID, Err: err}
			}
			return StackResult{}, err
		}
		for i, d := range res.Lines {
			rest.Lines[i].Amount -= d // Apply 保证 d 不超过这一行还剩的金额
			out.Lines[i] += d
		}
		out.Discount += res.Discount // 不会溢出：总和小于整单金额
		out.Coupons = append(out.Coupons, CouponResult{ID: c.ID, Discount: res.Discount, Lines: res.Lines})
	}
	return out, nil
}

// Best 从 candidates 里选出在 o 上减得最多的一组券。ok 为 false 表示没有一张能用。
//
// candidates 是用户此刻能用的券（状态和有效期由调用方筛过），券号互不相同，最多 MaxCandidates 张。
// 订单本身不合法、或者候选里有不成立的券时返回错误。
//
// 做法是枚举，不是每层各取最优：逐层计算下，前一层减得越多，后一层的门槛越难满足。110 元的订单，
// 店铺券满 100 减 20、平台券满 100 减 30：店铺层的最优是减 20，但用了它平台券就不能用了，最优是只用平台券。
// 每层最多一张，所以要看的组合只有：每张券单独用，加上一张店铺券配一张平台券。
//
// 一样多的时候：张数少的优先（少花一张券）；再一样，先到期的优先；再一样，券号小的优先。
// 结果只取决于候选的集合，和它们的次序无关。
func Best(candidates []Coupon, o Order) (best StackResult, ok bool, err error) {
	if len(candidates) > MaxCandidates {
		return StackResult{}, false, fmt.Errorf("%w: %d candidates, at most %d", ErrInvalidStack, len(candidates), MaxCandidates)
	}
	var shop, platform []Coupon
	var bestSet []Coupon
	// try 算一组券，比现在最好的更好就换上。组合不能用不是错误，跳过。
	try := func(set ...Coupon) (usable bool, err error) {
		res, err := ApplyStack(set, o)
		switch {
		case errors.Is(err, ErrNotApplicable):
			return false, nil
		case err != nil:
			return false, err
		}
		if !ok || better(res, set, best, bestSet) {
			best, bestSet, ok = res, slices.Clone(set), true
		}
		return true, nil
	}
	for _, c := range candidates {
		usable, err := try(c)
		if err != nil {
			return StackResult{}, false, err
		}
		// 只能单独用的券到此为止。单独用不上的券也不参加组合：
		// 店铺券在组合里先算，看到的就是原价；平台券在组合里看到的各行金额只会更少，门槛更难满足、能减的更少。
		if c.Exclusive || !usable {
			continue
		}
		switch c.Layer {
		case LayerShop:
			shop = append(shop, c)
		case LayerPlatform:
			platform = append(platform, c)
		}
	}
	for _, s := range shop {
		for _, p := range platform {
			if _, err := try(s, p); err != nil {
				return StackResult{}, false, err
			}
		}
	}
	return best, ok, nil
}

// better 报告组合 a 是不是比 b 更该被推荐。
func better(a StackResult, as []Coupon, b StackResult, bs []Coupon) bool {
	if a.Discount != b.Discount {
		return a.Discount > b.Discount
	}
	if len(as) != len(bs) {
		return len(as) < len(bs)
	}
	if c := slices.CompareFunc(expiries(as), expiries(bs), time.Time.Compare); c != 0 {
		return c < 0
	}
	return slices.Compare(ids(as), ids(bs)) < 0
}

// expiries 返回一组券的到期时间，从早到晚。
func expiries(cs []Coupon) []time.Time {
	out := make([]time.Time, len(cs))
	for i, c := range cs {
		out[i] = c.ValidUntil
	}
	slices.SortFunc(out, time.Time.Compare)
	return out
}

// ids 返回一组券的券号，从小到大。
func ids(cs []Coupon) []int64 {
	out := make([]int64, len(cs))
	for i, c := range cs {
		out[i] = c.ID
	}
	slices.Sort(out)
	return out
}
