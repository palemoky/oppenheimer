package rule

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func lines(amounts ...int64) []Line {
	out := make([]Line, len(amounts))
	for i, a := range amounts {
		out[i] = Line{SKUID: int64(i + 1), Amount: a}
	}
	return out
}

func cny(ls []Line) Order { return Order{MerchantID: 7, Currency: "CNY", Lines: ls} }

var (
	fixed20     = Rule{Kind: KindFixed, Currency: "CNY", FaceValue: 2000, Scope: ScopeAll}
	over100By20 = Rule{Kind: KindThreshold, Currency: "CNY", Threshold: 10000, FaceValue: 2000, Scope: ScopeAll}
	pct80       = Rule{Kind: KindPercent, Currency: "CNY", PayRateBps: 8000, Scope: ScopeAll}
)

func with(r Rule, f func(*Rule)) Rule {
	f(&r)
	return r
}

func TestApply(t *testing.T) {
	skus13 := func(r *Rule) { r.Scope, r.SKUIDs = ScopeSKUs, []int64{1, 3} }
	tests := []struct {
		name     string
		rule     Rule
		order    Order
		discount int64
		lines    []int64
	}{
		// 无门槛
		{"fixed, one line", fixed20, cny(lines(5000)), 2000, []int64{2000}},
		{"fixed, even split", fixed20, cny(lines(5000, 5000)), 2000, []int64{1000, 1000}},
		{"fixed, proportional split", fixed20, cny(lines(7500, 2500)), 2000, []int64{1500, 500}},
		{"fixed, larger than the order: capped at total minus one", fixed20, cny(lines(1500)), 1499, []int64{1499}},
		{"fixed, equal to the order: capped at total minus one", fixed20, cny(lines(2000)), 1999, []int64{1999}},
		{"fixed, one cent above the order's floor", fixed20, cny(lines(2001)), 2000, []int64{2000}},
		{"fixed, two-cent order", fixed20, cny(lines(2)), 1, []int64{1}},
		{"fixed, zero-amount line gets nothing", fixed20, cny(lines(0, 5000)), 2000, []int64{0, 2000}},

		// 满减：门槛的边界
		{"threshold, exactly at the threshold", over100By20, cny(lines(10000)), 2000, []int64{2000}},
		{"threshold, reached by several lines together", over100By20, cny(lines(4000, 6000)), 2000, []int64{800, 1200}},
		{"threshold, well above", over100By20, cny(lines(30000)), 2000, []int64{2000}},

		// 折扣：取整和封顶
		{"percent, exact", pct80, cny(lines(10000)), 2000, []int64{2000}},
		{"percent, rounds down", pct80, cny(lines(999)), 199, []int64{199}}, // 199.8
		{"percent, rounds down to one cent", pct80, cny(lines(5)), 1, []int64{1}},
		{"percent, cap not reached", with(pct80, func(r *Rule) { r.MaxDiscount = 5000 }), cny(lines(20000)), 4000, []int64{4000}},
		{"percent, exactly at the cap", with(pct80, func(r *Rule) { r.MaxDiscount = 5000 }), cny(lines(25000)), 5000, []int64{5000}},
		{"percent, capped", with(pct80, func(r *Rule) { r.MaxDiscount = 5000 }), cny(lines(100000)), 5000, []int64{5000}},
		{"percent, with a threshold", with(pct80, func(r *Rule) { r.Threshold = 10000 }), cny(lines(10000)), 2000, []int64{2000}},
		{"percent, 99.99% off still leaves a cent", with(pct80, func(r *Rule) { r.PayRateBps = 1 }), cny(lines(10000)), 9999, []int64{9999}},
		{"percent, pay 99.99%", with(pct80, func(r *Rule) { r.PayRateBps = 9999 }), cny(lines(10000)), 1, []int64{1}},
		{"percent, huge amount without overflow", pct80, cny(lines(math.MaxInt64)), math.MaxInt64 / 5, []int64{math.MaxInt64 / 5}},

		// 分摊的余数：最大余数法
		{
			"split, thirds: the leftover cent goes to the first line", with(fixed20, func(r *Rule) { r.FaceValue = 100 }),
			cny(lines(1000, 1000, 1000)), 100,
			[]int64{34, 33, 33},
		},
		{
			"split, two leftover cents", with(fixed20, func(r *Rule) { r.FaceValue = 200 }),
			cny(lines(1000, 1000, 1000)), 200,
			[]int64{67, 67, 66},
		},
		{
			"split, largest remainder wins over position", with(fixed20, func(r *Rule) { r.FaceValue = 10 }),
			cny(lines(100, 250, 650)), 10,
			[]int64{1, 3, 6},
		}, // 1.0、2.5、6.5：余数相同，前面的先得
		{
			"split, remainder order", with(fixed20, func(r *Rule) { r.FaceValue = 10 }),
			cny(lines(190, 160, 650)), 10,
			[]int64{2, 2, 6},
		}, // 1.9、1.6、6.5：两分给 1.9 和 1.6
		{
			"split, tiny line gets nothing", with(fixed20, func(r *Rule) { r.FaceValue = 3 }),
			cny(lines(1, 9999)), 3,
			[]int64{0, 3},
		},
		{"split, capped discount never exceeds a line", fixed20, cny(lines(1, 1, 1)), 2, []int64{1, 1, 0}},

		// 适用范围
		{
			"merchant scope, same merchant", with(fixed20, func(r *Rule) { r.Scope, r.MerchantID = ScopeMerchant, 7 }),
			cny(lines(5000)), 2000,
			[]int64{2000},
		},
		{
			"sku scope, only covered lines share the discount", with(fixed20, skus13),
			cny(lines(3000, 9000, 1000)), 2000,
			[]int64{1500, 0, 500},
		},
		{
			"sku scope, threshold counts covered lines only", with(over100By20, skus13),
			cny(lines(6000, 90000, 4000)), 2000,
			[]int64{1200, 0, 800},
		},
		{
			"sku scope, percent counts covered lines only", with(pct80, skus13),
			cny(lines(1000, 50000, 0)), 200,
			[]int64{200, 0, 0},
		},
		{
			"sku scope, discount capped at the covered amount", with(fixed20, skus13),
			cny(lines(300, 9000)), 300,
			[]int64{300, 0},
		},
		{
			"sku scope, covered lines are the whole order: total minus one", with(fixed20, skus13),
			cny(lines(300)), 299,
			[]int64{299},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.rule.Validate(); err != nil {
				t.Fatalf("the rule in this case is itself invalid: %v", err)
			}
			got, err := Apply(tt.rule, tt.order)
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if got.Discount != tt.discount || !slices.Equal(got.Lines, tt.lines) {
				t.Errorf("got %d %v, want %d %v", got.Discount, got.Lines, tt.discount, tt.lines)
			}
			checkInvariants(t, tt.rule, tt.order, got)
		})
	}
}

func TestApplyNotApplicable(t *testing.T) {
	skus13 := func(r *Rule) { r.Scope, r.SKUIDs = ScopeSKUs, []int64{1, 3} }
	tests := []struct {
		name  string
		rule  Rule
		order Order
	}{
		{"other currency", fixed20, Order{MerchantID: 7, Currency: "USD", Lines: lines(5000)}},
		{"other merchant", with(fixed20, func(r *Rule) { r.Scope, r.MerchantID = ScopeMerchant, 8 }), cny(lines(5000))},
		{"one cent below the threshold", over100By20, cny(lines(9999))},
		{"threshold not reached by covered lines", with(over100By20, skus13), cny(lines(5000, 90000, 4999))},
		{"no covered sku in the order", with(fixed20, func(r *Rule) { r.Scope, r.SKUIDs = ScopeSKUs, []int64{9} }), cny(lines(5000))},
		{"covered lines are all free", with(fixed20, skus13), cny(lines(0, 5000))},
		{"one-cent order cannot be discounted", fixed20, cny(lines(1))},
		{"free order", fixed20, cny(lines(0))},
		{"percent rounds down to zero", pct80, cny(lines(4))}, // 0.8 分
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Apply(tt.rule, tt.order)
			if !errors.Is(err, ErrNotApplicable) {
				t.Errorf("got %+v, %v; want ErrNotApplicable", got, err)
			}
		})
	}
}

func TestApplyInvalidOrder(t *testing.T) {
	tests := []struct {
		name  string
		order Order
	}{
		{"no lines", cny(nil)},
		{"negative amount", cny(lines(5000, -1))},
		{"zero sku", cny([]Line{{SKUID: 0, Amount: 5000}})},
		{"duplicate sku", cny([]Line{{SKUID: 1, Amount: 5000}, {SKUID: 1, Amount: 1}})},
		{"total overflows", cny(lines(math.MaxInt64, 1))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Apply(fixed20, tt.order)
			if !errors.Is(err, ErrInvalidOrder) {
				t.Errorf("got %+v, %v; want ErrInvalidOrder", got, err)
			}
		})
	}
}

func TestValidate(t *testing.T) {
	ok := []Rule{
		fixed20, over100By20, pct80,
		with(pct80, func(r *Rule) { r.MaxDiscount, r.Threshold = 5000, 100 }),
		with(pct80, func(r *Rule) { r.PayRateBps = 1 }),
		with(pct80, func(r *Rule) { r.PayRateBps = 9999 }),
		with(fixed20, func(r *Rule) { r.Scope, r.MerchantID = ScopeMerchant, 7 }),
		with(fixed20, func(r *Rule) { r.Scope, r.SKUIDs = ScopeSKUs, []int64{1, 2} }),
	}
	for i, r := range ok {
		if err := r.Validate(); err != nil {
			t.Errorf("valid rule %d rejected: %v", i, err)
		}
	}
	tooMany := make([]int64, MaxSKUs+1)
	for i := range tooMany {
		tooMany[i] = int64(i + 1)
	}
	bad := map[string]Rule{
		"no kind":                       with(fixed20, func(r *Rule) { r.Kind = 0 }),
		"bad currency":                  with(fixed20, func(r *Rule) { r.Currency = "RMB¥" }),
		"fixed without face value":      with(fixed20, func(r *Rule) { r.FaceValue = 0 }),
		"fixed with threshold":          with(fixed20, func(r *Rule) { r.Threshold = 1 }),
		"fixed with pay rate":           with(fixed20, func(r *Rule) { r.PayRateBps = 8000 }),
		"negative face value":           with(fixed20, func(r *Rule) { r.FaceValue = -1 }),
		"threshold equal to face value": with(over100By20, func(r *Rule) { r.Threshold = 2000 }),
		"threshold below face value":    with(over100By20, func(r *Rule) { r.Threshold = 1999 }),
		"threshold coupon with cap":     with(over100By20, func(r *Rule) { r.MaxDiscount = 1 }),
		"percent with face value":       with(pct80, func(r *Rule) { r.FaceValue = 1 }),
		"percent pays nothing":          with(pct80, func(r *Rule) { r.PayRateBps = 0 }),
		"percent pays everything":       with(pct80, func(r *Rule) { r.PayRateBps = 10000 }),
		"negative cap":                  with(pct80, func(r *Rule) { r.MaxDiscount = -1 }),
		"no scope":                      with(fixed20, func(r *Rule) { r.Scope = 0 }),
		"all scope with merchant":       with(fixed20, func(r *Rule) { r.MerchantID = 7 }),
		"all scope with skus":           with(fixed20, func(r *Rule) { r.SKUIDs = []int64{1} }),
		"merchant scope without one":    with(fixed20, func(r *Rule) { r.Scope = ScopeMerchant }),
		"sku scope without skus":        with(fixed20, func(r *Rule) { r.Scope = ScopeSKUs }),
		"sku scope with a merchant":     with(fixed20, func(r *Rule) { r.Scope, r.SKUIDs, r.MerchantID = ScopeSKUs, []int64{1}, 7 }),
		"sku scope with a duplicate":    with(fixed20, func(r *Rule) { r.Scope, r.SKUIDs = ScopeSKUs, []int64{1, 1} }),
		"sku scope with a non-positive": with(fixed20, func(r *Rule) { r.Scope, r.SKUIDs = ScopeSKUs, []int64{0} }),
		"sku scope with too many":       with(fixed20, func(r *Rule) { r.Scope, r.SKUIDs = ScopeSKUs, tooMany }),
	}
	for name, r := range bad {
		if err := r.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// checkInvariants 核对任何一次成功的 Apply 都必须成立的几条：这些就是“钱对得上”的定义。
func checkInvariants(t *testing.T, r Rule, o Order, got Result) {
	t.Helper()
	if len(got.Lines) != len(o.Lines) {
		t.Fatalf("%d line discounts for %d lines", len(got.Lines), len(o.Lines))
	}
	var total, sum, base int64
	for i, l := range o.Lines {
		total += l.Amount
		sum += got.Lines[i]
		covered := r.Scope != ScopeSKUs || slices.Contains(r.SKUIDs, l.SKUID)
		if covered {
			base += l.Amount
		}
		if got.Lines[i] < 0 || got.Lines[i] > l.Amount {
			t.Errorf("line %d: discount %d outside [0, %d]", i, got.Lines[i], l.Amount)
		}
		if !covered && got.Lines[i] != 0 {
			t.Errorf("line %d is not covered but got %d", i, got.Lines[i])
		}
	}
	if sum != got.Discount {
		t.Errorf("line discounts add up to %d, total discount is %d", sum, got.Discount)
	}
	if got.Discount <= 0 || got.Discount >= total {
		t.Errorf("discount %d is not in (0, %d)", got.Discount, total)
	}
	if got.Discount > base {
		t.Errorf("discount %d exceeds the covered amount %d", got.Discount, base)
	}
	if base < r.Threshold {
		t.Errorf("applied below the threshold: %d < %d", base, r.Threshold)
	}
}

// TestApplyRandom 用随机的规则和订单反复核对上面几条。种子固定，失败能重现。
func TestApplyRandom(t *testing.T) {
	rng := rand.New(rand.NewPCG(8, 2026))
	// 金额的量级混着来：几分、几十元、接近 int64 上限（行数少时不溢出）。
	amount := func() int64 {
		switch rng.IntN(4) {
		case 0:
			return rng.Int64N(10)
		case 1:
			return rng.Int64N(100000)
		case 2:
			return rng.Int64N(math.MaxInt64 / 16)
		default:
			return 0
		}
	}
	applied := 0
	for range 20000 {
		n := 1 + rng.IntN(8)
		ls := make([]Line, n)
		for i := range ls {
			ls[i] = Line{SKUID: int64(i + 1), Amount: amount()}
		}
		r := Rule{Currency: "CNY", Scope: ScopeAll}
		switch rng.IntN(3) {
		case 0:
			r.Kind, r.FaceValue = KindFixed, 1+amount()
		case 1:
			r.Kind, r.FaceValue = KindThreshold, 1+rng.Int64N(5000)
			r.Threshold = r.FaceValue + 1 + rng.Int64N(100000)
		default:
			r.Kind, r.PayRateBps = KindPercent, int32(1+rng.IntN(9999))
			if rng.IntN(2) == 0 {
				r.MaxDiscount = 1 + rng.Int64N(100000)
			}
		}
		if rng.IntN(3) == 0 {
			r.Scope = ScopeSKUs
			for id := 1; id <= n+1; id++ {
				if rng.IntN(2) == 0 {
					r.SKUIDs = append(r.SKUIDs, int64(id))
				}
			}
			if len(r.SKUIDs) == 0 {
				r.SKUIDs = []int64{1}
			}
		}
		if err := r.Validate(); err != nil {
			t.Fatalf("generated an invalid rule %+v: %v", r, err)
		}
		o := cny(ls)
		got, err := Apply(r, o)
		if errors.Is(err, ErrNotApplicable) {
			continue
		}
		if err != nil {
			t.Fatalf("Apply(%+v, %+v): %v", r, o, err)
		}
		applied++
		checkInvariants(t, r, o, got)
		// 同样的输入再算一遍，结果一样：Lock 的重试要拿到同一个数。
		again, _ := Apply(r, o)
		if again.Discount != got.Discount || !slices.Equal(again.Lines, got.Lines) {
			t.Fatalf("not deterministic: %+v then %+v", got, again)
		}
		if t.Failed() {
			t.Fatalf("failed on rule %+v, order %+v, result %+v", r, o, got)
		}
	}
	// 随机出来的大多数组合应当是适用的，否则上面什么都没验到。
	if applied < 5000 {
		t.Errorf("only %d of 20000 random cases applied", applied)
	}
}

func BenchmarkApply(b *testing.B) {
	o := cny(lines(1999, 4500, 12000, 800, 99))
	r := with(pct80, func(r *Rule) { r.MaxDiscount = 5000 })
	for b.Loop() {
		if _, err := Apply(r, o); err != nil {
			b.Fatal(err)
		}
	}
}
