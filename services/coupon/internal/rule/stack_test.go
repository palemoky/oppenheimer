package rule

import (
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

var day = time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)

func shop(id int64, r Rule) Coupon {
	return Coupon{ID: id, Rule: r, Layer: LayerShop, ValidUntil: day}
}

func platform(id int64, r Rule) Coupon {
	return Coupon{ID: id, Rule: r, Layer: LayerPlatform, ValidUntil: day}
}

func alone(c Coupon) Coupon { c.Exclusive = true; return c }

func until(c Coupon, t time.Time) Coupon { c.ValidUntil = t; return c }

var over100By30 = Rule{Kind: KindThreshold, Currency: "CNY", Threshold: 10000, FaceValue: 3000, Scope: ScopeAll}

func TestCheckStack(t *testing.T) {
	a, b := shop(1, fixed20), platform(2, fixed20)
	tests := []struct {
		name string
		cs   []Coupon
		want error
	}{
		{"one", []Coupon{a}, nil},
		{"one exclusive", []Coupon{alone(a)}, nil},
		{"shop and platform", []Coupon{a, b}, nil},
		{"platform and shop", []Coupon{b, a}, nil},
		{"none", nil, ErrInvalidStack},
		{"three", []Coupon{a, b, platform(3, fixed20)}, ErrInvalidStack},
		{"same coupon twice", []Coupon{a, a}, ErrInvalidStack},
		{"zero id", []Coupon{shop(0, fixed20)}, ErrInvalidStack},
		{"negative id", []Coupon{a, platform(-2, fixed20)}, ErrInvalidStack},
		{"unknown layer", []Coupon{{ID: 1, Rule: fixed20, Layer: 3}}, ErrInvalidStack},
		{"no layer", []Coupon{{ID: 1, Rule: fixed20}}, ErrInvalidStack},
		{"two shop", []Coupon{a, shop(3, fixed20)}, ErrNotStackable},
		{"two platform", []Coupon{b, platform(3, fixed20)}, ErrNotStackable},
		{"exclusive with another layer", []Coupon{alone(a), b}, ErrNotStackable},
		{"another layer with exclusive", []Coupon{a, alone(b)}, ErrNotStackable},
		// 两种都有时报“请求本身不对”。
		{"same layer and a bad id", []Coupon{a, shop(0, fixed20)}, ErrInvalidStack},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := CheckStack(tt.cs); !errors.Is(err, tt.want) {
				t.Errorf("CheckStack = %v, want %v", err, tt.want)
			}
			// ApplyStack 不能绕过这个检查。
			if tt.want != nil {
				if _, err := ApplyStack(tt.cs, cny(lines(50000))); !errors.Is(err, tt.want) {
					t.Errorf("ApplyStack = %v, want %v", err, tt.want)
				}
			}
		})
	}
}

func TestApplyStack(t *testing.T) {
	skus := func(r Rule, ids ...int64) Rule {
		return with(r, func(r *Rule) { r.Scope, r.SKUIDs = ScopeSKUs, ids })
	}
	type per struct {
		id       int64
		discount int64
		lines    []int64
	}
	tests := []struct {
		name     string
		cs       []Coupon
		order    Order
		discount int64
		lines    []int64
		coupons  []per
	}{
		{
			name: "one coupon is Apply", cs: []Coupon{platform(9, over100By20)}, order: cny(lines(7000, 5000)),
			discount: 2000, lines: []int64{1167, 833},
			coupons: []per{{9, 2000, []int64{1167, 833}}},
		},
		{
			// 平台券在店铺券减过之后的 18000 上算：门槛仍然满足。
			name: "shop then platform", cs: []Coupon{shop(1, over100By20), platform(2, over100By30)}, order: cny(lines(20000)),
			discount: 5000, lines: []int64{5000},
			coupons: []per{{1, 2000, []int64{2000}}, {2, 3000, []int64{3000}}},
		},
		{
			// 传入的次序不影响计算的先后。
			name: "given platform first", cs: []Coupon{platform(2, over100By30), shop(1, over100By20)}, order: cny(lines(20000)),
			discount: 5000, lines: []int64{5000},
			coupons: []per{{1, 2000, []int64{2000}}, {2, 3000, []int64{3000}}},
		},
		{
			// 八折算在减过 20 元之后的 18000 上：3600，不是原价的 4000。
			name: "percent on what is left", cs: []Coupon{shop(1, fixed20), platform(2, pct80)}, order: cny(lines(20000)),
			discount: 5600, lines: []int64{5600},
			coupons: []per{{1, 2000, []int64{2000}}, {2, 3600, []int64{3600}}},
		},
		{
			// 店铺券八折在前：先减 4000，平台券的 20 元摊在剩下的 16000 上。
			name: "percent first", cs: []Coupon{shop(1, pct80), platform(2, fixed20)}, order: cny(lines(20000)),
			discount: 6000, lines: []int64{6000},
			coupons: []per{{1, 4000, []int64{4000}}, {2, 2000, []int64{2000}}},
		},
		{
			// 各层各自分摊：店铺券只减在 SKU 1 上，平台券按减过之后的 4000、6000 摊 2000，是 800 和 1200。
			name: "each layer allocates on its own", order: cny(lines(6000, 6000)),
			cs:       []Coupon{shop(1, skus(fixed20, 1)), platform(2, fixed20)},
			discount: 4000, lines: []int64{2800, 1200},
			coupons: []per{{1, 2000, []int64{2000, 0}}, {2, 2000, []int64{800, 1200}}},
		},
		{
			// 两张券限的是不同的 SKU：互不影响。
			name: "disjoint SKUs", order: cny(lines(6000, 6000, 3000)),
			cs:       []Coupon{shop(1, skus(fixed20, 1)), platform(2, skus(pct80, 2, 3))},
			discount: 3800, lines: []int64{2000, 1200, 600},
			coupons: []per{{1, 2000, []int64{2000, 0, 0}}, {2, 1800, []int64{0, 1200, 600}}},
		},
		{
			// 店铺券把 SKU 1 减到 0（整单还剩 SKU 2 的 5000），平台券只能落在 SKU 2 上。
			name: "a line reduced to zero", order: cny(lines(2000, 5000)),
			cs:       []Coupon{shop(1, skus(fixed20, 1)), platform(2, fixed20)},
			discount: 4000, lines: []int64{2000, 2000},
			coupons: []per{{1, 2000, []int64{2000, 0}}, {2, 2000, []int64{0, 2000}}},
		},
		{
			// 不产生 0 元订单：2500 的订单先减 2000 剩 500，第二张最多减到剩 1 分。
			name: "never down to zero", cs: []Coupon{shop(1, fixed20), platform(2, fixed20)}, order: cny(lines(2500)),
			discount: 2499, lines: []int64{2499},
			coupons: []per{{1, 2000, []int64{2000}}, {2, 499, []int64{499}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			orig := slices.Clone(tt.order.Lines)
			got, err := ApplyStack(tt.cs, tt.order)
			if err != nil {
				t.Fatal(err)
			}
			if got.Discount != tt.discount || !slices.Equal(got.Lines, tt.lines) {
				t.Errorf("total = %d %v, want %d %v", got.Discount, got.Lines, tt.discount, tt.lines)
			}
			if len(got.Coupons) != len(tt.coupons) {
				t.Fatalf("%d coupon results, want %d", len(got.Coupons), len(tt.coupons))
			}
			for i, w := range tt.coupons {
				g := got.Coupons[i]
				if g.ID != w.id || g.Discount != w.discount || !slices.Equal(g.Lines, w.lines) {
					t.Errorf("coupon %d = %+v, want %+v", i, g, w)
				}
			}
			if !slices.Equal(tt.order.Lines, orig) {
				t.Error("ApplyStack changed the caller's order")
			}
		})
	}
}

func TestApplyStackNotApplicable(t *testing.T) {
	tests := []struct {
		name  string
		cs    []Coupon
		order Order
		id    int64
	}{
		// 设计里的例子：110 元，店铺券减 20 之后剩 90，平台券满 100 的门槛不满足了。
		{"the later threshold is no longer met", []Coupon{shop(1, over100By20), platform(2, over100By30)}, cny(lines(11000)), 2},
		{"the first one is not met", []Coupon{shop(1, over100By20), platform(2, fixed20)}, cny(lines(9000)), 1},
		{"nothing left to take", []Coupon{shop(1, fixed20), platform(2, fixed20)}, cny(lines(2001)), 2},
		{"single", []Coupon{platform(5, over100By20)}, cny(lines(9999)), 5},
		// 店铺券把平台券限的那个 SKU 减到了 0。
		{
			"the covered line is already zero",
			[]Coupon{
				shop(1, with(fixed20, func(r *Rule) { r.Scope, r.SKUIDs = ScopeSKUs, []int64{1} })),
				platform(2, with(fixed20, func(r *Rule) { r.Scope, r.SKUIDs = ScopeSKUs, []int64{1} })),
			},
			cny(lines(2000, 5000)), 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ApplyStack(tt.cs, tt.order)
			var na *NotApplicableError
			if !errors.Is(err, ErrNotApplicable) || !errors.As(err, &na) || na.ID != tt.id {
				t.Fatalf("err = %v, want not applicable for coupon %d", err, tt.id)
			}
		})
	}
	// 订单本身不对不是哪一张券的问题。
	if _, err := ApplyStack([]Coupon{shop(1, fixed20)}, cny(nil)); !errors.Is(err, ErrInvalidOrder) || errors.Is(err, ErrNotApplicable) {
		t.Errorf("empty order: err = %v, want ErrInvalidOrder", err)
	}
}

func bestIDs(t *testing.T, cands []Coupon, o Order) (ids []int64, discount int64) {
	t.Helper()
	res, ok, err := Best(cands, o)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		return nil, 0
	}
	for _, c := range res.Coupons {
		ids = append(ids, c.ID)
	}
	return ids, res.Discount
}

func TestBest(t *testing.T) {
	soon, later := day, day.Add(24*time.Hour)
	tests := []struct {
		name     string
		cands    []Coupon
		order    Order
		ids      []int64
		discount int64
	}{
		{"no coupons", nil, cny(lines(20000)), nil, 0},
		{"none usable", []Coupon{shop(1, over100By20), platform(2, over100By30)}, cny(lines(9000)), nil, 0},
		{"both layers", []Coupon{shop(1, over100By20), platform(2, over100By30)}, cny(lines(20000)), []int64{1, 2}, 5000},
		// 每层各取最优是错的：店铺层最优是减 20，用了它平台券就不能用；最优是只用平台券。
		{"greedy per layer is wrong", []Coupon{shop(1, over100By20), platform(2, over100By30)}, cny(lines(11000)), []int64{2}, 3000},
		// 店铺层单独看减得多的那张（八折，2400）会让平台券失效；配减得少的那张（5 元）才是最优：500 加 3000。
		{
			"the smaller shop coupon wins",
			[]Coupon{shop(1, pct80), shop(3, with(fixed20, func(r *Rule) { r.FaceValue = 500 })), platform(2, over100By30)},
			cny(lines(12000)),
			[]int64{3, 2},
			3500,
		},
		{"best within a layer", []Coupon{platform(1, fixed20), platform(2, over100By30), platform(3, pct80)}, cny(lines(20000)), []int64{3}, 4000},
		// 只能单独用的券不进组合：它 4000，另外两张合起来 5000。
		{
			"exclusive loses to a pair",
			[]Coupon{alone(platform(1, pct80)), shop(2, over100By20), platform(3, over100By30)},
			cny(lines(20000)),
			[]int64{2, 3},
			5000,
		},
		{
			"exclusive wins alone",
			[]Coupon{alone(shop(1, with(pct80, func(r *Rule) { r.PayRateBps = 5000 }))), shop(2, over100By20), platform(3, over100By30)},
			cny(lines(20000)),
			[]int64{1},
			10000,
		},
		// 一样多：张数少的优先。2500 的订单，一张 2499（封在整单减 1 分）和两张合起来 2499。
		{
			"tie: fewer coupons",
			[]Coupon{shop(1, fixed20), platform(2, fixed20), platform(3, with(fixed20, func(r *Rule) { r.FaceValue = 9000 }))},
			cny(lines(2500)),
			[]int64{3},
			2499,
		},
		{"tie: expiring sooner", []Coupon{until(platform(1, fixed20), later), until(platform(2, fixed20), soon)}, cny(lines(20000)), []int64{2}, 2000},
		{"tie: smaller id", []Coupon{platform(8, fixed20), platform(5, fixed20), platform(7, fixed20)}, cny(lines(20000)), []int64{5}, 2000},
		// 两张的组合之间：先比最早到期的那张，再比另一张。
		{
			"tie between pairs: expiries",
			[]Coupon{until(shop(1, fixed20), later), until(shop(2, fixed20), soon), until(platform(3, fixed20), later), until(platform(4, fixed20), later)},
			cny(lines(20000)),
			[]int64{2, 3},
			4000,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ids, discount := bestIDs(t, tt.cands, tt.order)
			if !slices.Equal(ids, tt.ids) || discount != tt.discount {
				t.Errorf("Best = %v %d, want %v %d", ids, discount, tt.ids, tt.discount)
			}
			// 和候选的次序无关。
			rev := slices.Clone(tt.cands)
			slices.Reverse(rev)
			if ids2, d2 := bestIDs(t, rev, tt.order); !slices.Equal(ids2, ids) || d2 != discount {
				t.Errorf("reversed candidates: Best = %v %d, want %v %d", ids2, d2, ids, discount)
			}
		})
	}
}

func TestBestErrors(t *testing.T) {
	if _, _, err := Best([]Coupon{shop(1, fixed20)}, cny(nil)); !errors.Is(err, ErrInvalidOrder) {
		t.Errorf("empty order: %v, want ErrInvalidOrder", err)
	}
	if _, _, err := Best([]Coupon{{ID: 1, Rule: fixed20}}, cny(lines(5000))); !errors.Is(err, ErrInvalidStack) {
		t.Errorf("coupon without a layer: %v, want ErrInvalidStack", err)
	}
	many := make([]Coupon, MaxCandidates+1)
	for i := range many {
		many[i] = platform(int64(i+1), fixed20)
	}
	if _, _, err := Best(many, cny(lines(5000))); !errors.Is(err, ErrInvalidStack) {
		t.Errorf("too many candidates: %v, want ErrInvalidStack", err)
	}
	if _, ok, err := Best(many[:MaxCandidates], cny(lines(5000))); err != nil || !ok {
		t.Errorf("%d candidates: ok=%v err=%v", MaxCandidates, ok, err)
	}
}

// randomCoupon 造一张规则自洽的券。金额都不大，门槛和面额落在订单金额附近，各种“用不上”才会经常出现。
func randomCoupon(rng *rand.Rand, id int64, nSKU int) Coupon {
	r := Rule{Currency: "CNY", Scope: ScopeAll}
	switch rng.IntN(3) {
	case 0:
		r.Kind, r.FaceValue = KindThreshold, 1+rng.Int64N(3000)
		r.Threshold = r.FaceValue + 1 + rng.Int64N(12000)
	case 1:
		r.Kind, r.FaceValue = KindFixed, 1+rng.Int64N(3000)
	default:
		r.Kind, r.PayRateBps = KindPercent, int32(1+rng.IntN(9999)) //nolint:gosec // 1 到 9999
		if rng.IntN(2) == 0 {
			r.MaxDiscount = 1 + rng.Int64N(3000)
		}
		if rng.IntN(2) == 0 {
			r.Threshold = rng.Int64N(12000)
		}
	}
	if rng.IntN(3) == 0 {
		r.Scope = ScopeSKUs
		for sku := int64(1); sku <= int64(nSKU)+1; sku++ {
			if rng.IntN(2) == 0 {
				r.SKUIDs = append(r.SKUIDs, sku)
			}
		}
		if len(r.SKUIDs) == 0 {
			r.SKUIDs = []int64{1}
		}
	}
	return Coupon{
		ID: id, Rule: r, Layer: Layer(1 + rng.IntN(2)), Exclusive: rng.IntN(6) == 0, //nolint:gosec // 1 或 2
		ValidUntil: day.Add(time.Duration(rng.IntN(3)) * time.Hour),
	}
}

func randomOrder(rng *rand.Rand) Order {
	n := 1 + rng.IntN(4)
	ls := make([]Line, n)
	for i := range ls {
		ls[i] = Line{SKUID: int64(i + 1), Amount: rng.Int64N(8000)}
	}
	return cny(ls)
}

// TestApplyStackInvariants 用随机的券和订单核对设计第 4 节的恒等式。
func TestApplyStackInvariants(t *testing.T) {
	rng := rand.New(rand.NewPCG(8, 67))
	applied := 0
	for range 20000 {
		o := randomOrder(rng)
		cs := []Coupon{randomCoupon(rng, 1, len(o.Lines))}
		if rng.IntN(3) > 0 {
			cs = append(cs, randomCoupon(rng, 2, len(o.Lines)))
		}
		for _, c := range cs {
			if err := c.Rule.Validate(); err != nil {
				t.Fatalf("generator made an invalid rule %+v: %v", c.Rule, err)
			}
		}
		res, err := ApplyStack(cs, o)
		if err != nil {
			if !errors.Is(err, ErrNotApplicable) && !errors.Is(err, ErrNotStackable) {
				t.Fatalf("unexpected error %v for %+v on %+v", err, cs, o)
			}
			continue
		}
		applied++
		var total, sumCoupons int64
		sumLines := make([]int64, len(o.Lines))
		for _, l := range o.Lines {
			total += l.Amount
		}
		if len(res.Coupons) != len(cs) {
			t.Fatalf("%d coupon results for %d coupons", len(res.Coupons), len(cs))
		}
		for _, c := range res.Coupons {
			var s int64
			for i, d := range c.Lines {
				if d < 0 {
					t.Fatalf("negative share %d: %+v", d, res)
				}
				s += d
				sumLines[i] += d
			}
			if s != c.Discount || c.Discount <= 0 {
				t.Fatalf("coupon %d: shares add up to %d, discount %d", c.ID, s, c.Discount)
			}
			sumCoupons += c.Discount
		}
		if sumCoupons != res.Discount || !slices.Equal(sumLines, res.Lines) {
			t.Fatalf("totals do not add up: %+v", res)
		}
		for i, d := range res.Lines {
			if d > o.Lines[i].Amount {
				t.Fatalf("line %d: discount %d over amount %d", i, d, o.Lines[i].Amount)
			}
		}
		if res.Discount <= 0 || res.Discount >= total {
			t.Fatalf("discount %d out of (0, %d)", res.Discount, total)
		}
		if len(cs) == 1 {
			single, err := Apply(cs[0].Rule, o)
			if err != nil || single.Discount != res.Discount || !slices.Equal(single.Lines, res.Lines) {
				t.Fatalf("one coupon: ApplyStack %+v, Apply %+v %v", res, single, err)
			}
		} else {
			// 传入的次序不影响结果。
			swapped, err := ApplyStack([]Coupon{cs[1], cs[0]}, o)
			if err != nil || swapped.Discount != res.Discount || !slices.Equal(swapped.Lines, res.Lines) {
				t.Fatalf("order of arguments matters: %+v vs %+v %v", res, swapped, err)
			}
		}
	}
	if applied < 3000 {
		t.Fatalf("only %d stacks applied; the generator is not exercising the code", applied)
	}
}

// TestBestMatchesBruteForce 对着穷举核对 Best：穷举不剪枝，把每一个一张和两张的组合都交给 ApplyStack，
// 用独立写的比较挑出最好的。Best 的剪枝（单独用不上的券不进组合）如果不成立，这里会不一致。
func TestBestMatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewPCG(67, 8))
	found, pairs := 0, 0
	for range 4000 {
		o := randomOrder(rng)
		cands := make([]Coupon, rng.IntN(7))
		for i := range cands {
			cands[i] = randomCoupon(rng, int64(i+1), len(o.Lines))
		}

		type choice struct {
			discount int64
			n        int
			exp      []time.Time
			ids      []int64
		}
		var want *choice
		consider := func(set []Coupon) {
			res, err := ApplyStack(set, o)
			if err != nil {
				return
			}
			c := &choice{discount: res.Discount, n: len(set)}
			for _, x := range set {
				c.exp = append(c.exp, x.ValidUntil)
				c.ids = append(c.ids, x.ID)
			}
			slices.SortFunc(c.exp, time.Time.Compare)
			slices.Sort(c.ids)
			switch {
			case want == nil, c.discount > want.discount:
			case c.discount < want.discount:
				return
			case c.n != want.n:
				if c.n > want.n {
					return
				}
			default:
				if e := slices.CompareFunc(c.exp, want.exp, time.Time.Compare); e > 0 || e == 0 && slices.Compare(c.ids, want.ids) >= 0 {
					return
				}
			}
			want = c
		}
		for i := range cands {
			consider(cands[i : i+1])
			for j := i + 1; j < len(cands); j++ {
				consider([]Coupon{cands[i], cands[j]})
			}
		}

		got, ok, err := Best(cands, o)
		if err != nil {
			t.Fatal(err)
		}
		if ok != (want != nil) {
			t.Fatalf("Best ok=%v, brute force found=%v; cands %+v order %+v", ok, want != nil, cands, o)
		}
		if !ok {
			continue
		}
		found++
		gotIDs := make([]int64, 0, len(got.Coupons))
		for _, c := range got.Coupons {
			gotIDs = append(gotIDs, c.ID)
		}
		slices.Sort(gotIDs)
		if len(gotIDs) == 2 {
			pairs++
		}
		if got.Discount != want.discount || !slices.Equal(gotIDs, want.ids) {
			t.Fatalf("Best = %v %d, brute force = %v %d; cands %+v order %+v", gotIDs, got.Discount, want.ids, want.discount, cands, o)
		}
	}
	if found < 1500 || pairs < 200 {
		t.Fatalf("found %d, pairs %d: the generator is not exercising the code", found, pairs)
	}
}

func BenchmarkBest(b *testing.B) {
	// 两层各 50 张都能用的券：2500 个组合，最坏的情形。
	cands := make([]Coupon, 0, MaxCandidates)
	for i := range int64(50) {
		cands = append(cands, shop(i+1, with(fixed20, func(r *Rule) { r.FaceValue = 100 + i })))
		cands = append(cands, platform(i+51, with(pct80, func(r *Rule) { r.PayRateBps = 9000 + int32(i) }))) //nolint:gosec // 小数
	}
	o := cny(lines(30000, 20000, 10000))
	for b.Loop() {
		if _, ok, err := Best(cands, o); err != nil || !ok {
			b.Fatal(ok, err)
		}
	}
}
