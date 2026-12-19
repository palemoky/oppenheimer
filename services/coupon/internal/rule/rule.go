// Package rule 算一张券在一笔订单上减多少钱、每一行商品分摊多少。
//
// 只有纯计算，不碰数据库：规则和订单进来，优惠和分摊出去。金额都是最小货币单位的整数（ADR-0006），
// 中间的乘法用 128 位，不会溢出，也不经过浮点。设计见 docs/design/8a-coupon.md 第 6 节。
package rule

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
)

// Kind 是券的类型。取值和 coupon.v1.CouponKind、表里的 kind 列一致。
type Kind uint8

const (
	// KindThreshold 满减：适用商品的金额达到门槛，减固定面额。
	KindThreshold Kind = 1
	// KindPercent 折扣：按比例减，可以封顶，也可以带门槛。
	KindPercent Kind = 2
	// KindFixed 无门槛：减固定面额。
	KindFixed Kind = 3
)

// Scope 是适用范围。取值和 coupon.v1.CouponScope、表里的 scope 列一致。
type Scope uint8

const (
	// ScopeAll 全场。
	ScopeAll Scope = 1
	// ScopeMerchant 只限一个商家的订单。
	ScopeMerchant Scope = 2
	// ScopeSKUs 只限列出的 SKU：门槛和折扣都只按订单里这些 SKU 的金额算。
	ScopeSKUs Scope = 3
)

const (
	// bpsBase 是万分比的分母。
	bpsBase = 10000
	// MaxSKUs 是一张券最多能列的 SKU 数。清单随每张券返回给客户端，不能无限长。
	MaxSKUs = 200
)

// Rule 是一张券的规则。
type Rule struct {
	Kind     Kind
	Currency string
	// Threshold 是门槛：适用商品的金额不低于它才能用。0 表示没有门槛。
	Threshold int64
	// FaceValue 是面额，满减和无门槛券用。
	FaceValue int64
	// PayRateBps 是折扣券付的比例，万分比：8000 表示打八折。
	PayRateBps int32
	// MaxDiscount 是折扣券的优惠封顶，0 表示不封顶。
	MaxDiscount int64
	Scope       Scope
	// MerchantID 在 ScopeMerchant 时有值。
	MerchantID int64
	// SKUIDs 在 ScopeSKUs 时有值。
	SKUIDs []int64
}

// Validate 检查规则本身是否自洽。建模板时调用；Apply 不重复检查，拿到的规则都是通过了它的。
func (r Rule) Validate() error {
	if len(r.Currency) != 3 {
		return fmt.Errorf("currency %q is not a 3-letter code", r.Currency)
	}
	if r.Threshold < 0 || r.FaceValue < 0 || r.MaxDiscount < 0 {
		return errors.New("amounts must not be negative")
	}
	switch r.Kind {
	case KindThreshold:
		if r.FaceValue <= 0 || r.PayRateBps != 0 || r.MaxDiscount != 0 {
			return errors.New("a threshold coupon needs a face value and nothing else")
		}
		// 门槛不高于面额的满减券会把订单减到 0 甚至更低。
		if r.Threshold <= r.FaceValue {
			return errors.New("the threshold must be greater than the face value")
		}
	case KindFixed:
		if r.FaceValue <= 0 || r.Threshold != 0 || r.PayRateBps != 0 || r.MaxDiscount != 0 {
			return errors.New("a fixed coupon needs a face value and nothing else")
		}
	case KindPercent:
		if r.PayRateBps < 1 || r.PayRateBps >= bpsBase || r.FaceValue != 0 {
			return errors.New("a percent coupon needs a pay rate between 1 and 9999 and no face value")
		}
	default:
		return fmt.Errorf("unknown kind %d", r.Kind)
	}
	switch r.Scope {
	case ScopeAll:
		if r.MerchantID != 0 || len(r.SKUIDs) != 0 {
			return errors.New("an all-scope coupon has no merchant and no SKUs")
		}
	case ScopeMerchant:
		if r.MerchantID <= 0 || len(r.SKUIDs) != 0 {
			return errors.New("a merchant-scope coupon needs a merchant and no SKUs")
		}
	case ScopeSKUs:
		if r.MerchantID != 0 || len(r.SKUIDs) == 0 || len(r.SKUIDs) > MaxSKUs {
			return fmt.Errorf("a SKU-scope coupon needs 1 to %d SKUs and no merchant", MaxSKUs)
		}
		seen := make(map[int64]struct{}, len(r.SKUIDs))
		for _, id := range r.SKUIDs {
			if id <= 0 {
				return errors.New("SKU ids must be positive")
			}
			if _, dup := seen[id]; dup {
				return fmt.Errorf("SKU %d is listed twice", id)
			}
			seen[id] = struct{}{}
		}
	default:
		return fmt.Errorf("unknown scope %d", r.Scope)
	}
	return nil
}

// Line 是订单里的一行商品。
type Line struct {
	SKUID int64
	// Amount 是这一行的金额（单价乘数量）。
	Amount int64
}

// Order 是算优惠时要知道的订单内容。
type Order struct {
	MerchantID int64
	Currency   string
	Lines      []Line
}

// Result 是一张券在一笔订单上的优惠。
type Result struct {
	// Discount 是总优惠，大于 0，严格小于各行金额之和。
	Discount int64
	// Lines 是每一行分摊到的优惠，和 Order.Lines 一一对应，加起来等于 Discount。
	// 每一行的分摊不超过这一行的金额；不在适用范围里的行是 0。
	Lines []int64
}

var (
	// ErrInvalidOrder 表示订单内容本身不对（没有行、金额为负、SKU 重复、总额溢出）。是调用方的错误，不是券的问题。
	ErrInvalidOrder = errors.New("invalid order")
	// ErrNotApplicable 表示这张券用不到这笔订单上：币种或范围不对、没到门槛，或者减不出钱。
	ErrNotApplicable = errors.New("coupon not applicable")
)

// Apply 算 r 在 o 上的优惠和分摊。
//
// 三个上限按顺序取最小：规则给的优惠（面额，或者按比例算出来再封顶）；适用商品的金额（优惠只落在这些行上）；
// 整单金额减 1 分（不产生 0 元订单：应付为 0 的订单要绕过支付，8a 不做）。结果不大于 0 时算作不适用。
//
// 折扣券向下取整：零头归平台，用户不会多得。
func Apply(r Rule, o Order) (Result, error) {
	if len(o.Lines) == 0 {
		return Result{}, fmt.Errorf("%w: no lines", ErrInvalidOrder)
	}
	if o.Currency != r.Currency {
		return Result{}, fmt.Errorf("%w: order is in %s, coupon in %s", ErrNotApplicable, o.Currency, r.Currency)
	}
	if r.Scope == ScopeMerchant && o.MerchantID != r.MerchantID {
		return Result{}, fmt.Errorf("%w: order belongs to another merchant", ErrNotApplicable)
	}

	// eligible[i] 是第 i 行算不算在适用范围里；total 是整单金额，base 是适用商品的金额。
	eligible := make([]bool, len(o.Lines))
	seen := make(map[int64]struct{}, len(o.Lines))
	var total, base int64
	for i, l := range o.Lines {
		if l.SKUID <= 0 || l.Amount < 0 {
			return Result{}, fmt.Errorf("%w: line %d has sku %d, amount %d", ErrInvalidOrder, i, l.SKUID, l.Amount)
		}
		if _, dup := seen[l.SKUID]; dup {
			return Result{}, fmt.Errorf("%w: sku %d appears twice", ErrInvalidOrder, l.SKUID)
		}
		seen[l.SKUID] = struct{}{}
		if l.Amount > math.MaxInt64-total {
			return Result{}, fmt.Errorf("%w: total amount overflows", ErrInvalidOrder)
		}
		total += l.Amount
		eligible[i] = r.Scope != ScopeSKUs || slices.Contains(r.SKUIDs, l.SKUID)
		if eligible[i] {
			base += l.Amount // 不会溢出：base 不超过 total
		}
	}
	if base == 0 {
		return Result{}, fmt.Errorf("%w: nothing in the order is covered", ErrNotApplicable)
	}
	if base < r.Threshold {
		return Result{}, fmt.Errorf("%w: covered amount %d is below the threshold %d", ErrNotApplicable, base, r.Threshold)
	}

	var discount int64
	switch r.Kind {
	case KindThreshold, KindFixed:
		discount = r.FaceValue
	case KindPercent:
		// base 乘（1 - 付的比例），向下取整。
		discount = mulDiv(base, bpsBase-int64(r.PayRateBps), bpsBase)
		if r.MaxDiscount > 0 {
			discount = min(discount, r.MaxDiscount)
		}
	default:
		return Result{}, fmt.Errorf("%w: unknown kind %d", ErrNotApplicable, r.Kind)
	}
	discount = min(discount, base, total-1)
	if discount <= 0 {
		return Result{}, fmt.Errorf("%w: the discount would be zero", ErrNotApplicable)
	}
	return Result{Discount: discount, Lines: allocate(discount, base, o.Lines, eligible)}, nil
}

// allocate 把 discount 按各行的金额比例摊到适用的行上，用最大余数法：先各自向下取整，
// 剩下的几分按余数从大到小各补 1 分，余数相同的排在前面的行先得。加起来一分不差。
//
// 为什么不各自四舍五入：加起来可能比总优惠多几分或少几分，这几分在部分退款时就是对不上的账。
//
// 调用方保证 0 < discount <= base，base 是适用行的金额之和。于是每一行的份额 discount*amount/base 不超过它的金额；
// 补的 1 分只给余数不为 0 的行，这样的行份额不是整数，向下取整后至少比金额小 1，补了也不会超。
func allocate(discount, base int64, lines []Line, eligible []bool) []int64 {
	out := make([]int64, len(lines))
	rems := make([]uint64, len(lines))
	left := discount
	for i, l := range lines {
		if !eligible[i] || l.Amount == 0 {
			continue
		}
		// 乘积最多是 base 的平方，要 128 位；商不超过 l.Amount，放得进 int64。
		hi, lo := bits.Mul64(uint64(discount), uint64(l.Amount)) //nolint:gosec // 三个数都不为负（Apply 检查过）
		q, rem := bits.Div64(hi, lo, uint64(base))               //nolint:gosec // 同上
		out[i] = int64(q)                                        //nolint:gosec // 商不超过 l.Amount
		rems[i] = rem
		left -= out[i]
	}
	if left == 0 {
		return out
	}
	// left 等于各行余数之和除以 base，所以它小于余数不为 0 的行数：下面取前 left 个一定都是余数不为 0 的行。
	order := make([]int, 0, len(lines))
	for i := range lines {
		if rems[i] > 0 {
			order = append(order, i)
		}
	}
	slices.SortStableFunc(order, func(a, b int) int {
		switch {
		case rems[a] > rems[b]:
			return -1
		case rems[a] < rems[b]:
			return 1
		}
		return 0
	})
	for _, i := range order[:left] {
		out[i]++
	}
	return out
}

// mulDiv 返回 a*b/c 向下取整，中间结果用 128 位。要求 a、b 不为负，c 大于 0，且 b <= c（所以结果不超过 a）。
func mulDiv(a, b, c int64) int64 {
	hi, lo := bits.Mul64(uint64(a), uint64(b)) //nolint:gosec // 调用方保证不为负
	q, _ := bits.Div64(hi, lo, uint64(c))      //nolint:gosec // 同上
	return int64(q)                            //nolint:gosec // 商不超过 a
}
