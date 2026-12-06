package evalstat

import (
	"math"
	"slices"
	"testing"
)

func near(a, b float64) bool { return math.Abs(a-b) < 5e-4 }

func TestWilson(t *testing.T) {
	// 参照值是按公式手算的：p̂=0.5、n=60 时中心 0.5，半宽 1.96*sqrt(0.25/60+3.8415/14400)/(1+3.8415/60)。
	cases := []struct {
		k, n   int
		lo, hi float64
	}{
		{30, 60, 0.3773, 0.6227},
		{20, 20, 0.8389, 1},
		{0, 20, 0, 0.1611},
		{1, 3, 0.0615, 0.7923},
	}
	for _, c := range cases {
		lo, hi := Wilson(c.k, c.n)
		if !near(lo, c.lo) || !near(hi, c.hi) {
			t.Errorf("Wilson(%d, %d) = (%.4f, %.4f), want (%.4f, %.4f)", c.k, c.n, lo, hi, c.lo, c.hi)
		}
	}
	if lo, hi := Wilson(0, 0); lo != 0 || hi != 1 {
		t.Errorf("Wilson(0, 0) = (%v, %v), want (0, 1)", lo, hi)
	}
}

func TestSignTest(t *testing.T) {
	cases := []struct {
		wins, losses int
		p            float64
	}{
		{0, 0, 1},
		{5, 0, 0.0625},   // 2 * (1/32)
		{6, 0, 0.03125},  // 2 * (1/64)
		{0, 6, 0.03125},  // 对称
		{8, 2, 0.109375}, // 2 * (1+10+45)/1024
		{5, 5, 1},
	}
	for _, c := range cases {
		if got := SignTest(c.wins, c.losses); math.Abs(got-c.p) > 1e-12 {
			t.Errorf("SignTest(%d, %d) = %v, want %v", c.wins, c.losses, got, c.p)
		}
	}
}

func TestPairedPermutationExact(t *testing.T) {
	cases := []struct {
		name  string
		diffs []int
		p     float64
	}{
		// 全是 0：没有可翻的符号，观测到的 0 就是唯一的结果。
		{"all zero", []int{0, 0, 0}, 1},
		{"empty", nil, 1},
		// 6 个 +1，观测和 6：64 种符号里只有全正（6）和全负（-6）的 |和| ≥ 6，p = 2/64。
		// 和 SignTest(6, 0) 一样：差值都是 1 时两个检验是同一回事。
		{"six ones", []int{1, 1, 1, 1, 1, 1}, 2.0 / 64},
		// {2, 0, -1, 1}：0 不算，剩 ±2 ±1 ±1 共 8 种，观测和 |2-1+1| = 2。
		// +2 的四种：2+1+1=4, 2+1-1=2, 2-1+1=2, 2-1-1=0；-2 的四种对称：-4, -2, -2, 0。
		// |和| ≥ 2 的有 4, 2, 2, -4, -2, -2 六种，p = 6/8。
		{"mixed with a zero", []int{2, 0, -1, 1}, 6.0 / 8},
		// {3, 1, 1, -1}：观测和 4，共 16 种。+3 时剩下三个 ±1 的和取 3, 1, 1, 1, -1, -1, -1, -3，
		// 总和 6, 4, 4, 4, 2, 2, 2, 0，≥ 4 的 4 种；-3 时对称也是 4 种。p = 8/16。
		// 同一组数据符号检验是 3 胜 1 负，p = 2*(1+4)/16 = 0.625：这里把“3 比 0”的那一场算得更重。
		{"mixed", []int{3, 1, 1, -1}, 8.0 / 16},
	}
	for _, c := range cases {
		p, exact := PairedPermutation(c.diffs)
		if !exact || math.Abs(p-c.p) > 1e-12 {
			t.Errorf("%s: PairedPermutation(%v) = %v (exact %v), want %v exact", c.name, c.diffs, p, exact, c.p)
		}
	}
	if p := SignTest(3, 1); math.Abs(p-0.625) > 1e-12 {
		t.Errorf("SignTest(3, 1) = %v, want 0.625", p)
	}
}

func TestPairedPermutationMonteCarlo(t *testing.T) {
	// 22 个差值，+1、-1 各一半：观测和 0，任何组合的 |和| 都 ≥ 0，p = (N+1)/(N+1) = 1。
	var balanced []int
	for i := range 22 {
		balanced = append(balanced, 1-2*(i%2))
	}
	if p, exact := PairedPermutation(balanced); exact || p != 1 {
		t.Errorf("balanced: p = %v exact %v, want 1 from Monte Carlo", p, exact)
	}
	// 25 个 +1：精确的 p 是 2/2^25，抽 20 万次几乎抽不到，结果是 (0..+1)/(N+1) 量级，而且每次一样。
	var ones []int
	for range 25 {
		ones = append(ones, 1)
	}
	p1, _ := PairedPermutation(ones)
	p2, _ := PairedPermutation(ones)
	if p1 != p2 || p1 > 5.0/monteCarloDraws {
		t.Errorf("all ones: p = %v then %v, want the same tiny value", p1, p2)
	}
	// 21 个差值，蒙特卡洛和精确值（按二项分布算）应该很接近：20 个 +1、1 个 -1，观测和 18。
	// |和| ≥ 18 要求负号不超过 1 个或不少于 20 个：2*(1+21)/2^21。
	mixed := append(slices.Repeat([]int{1}, 20), -1)
	want := 2 * 22 / math.Pow(2, 21)
	if p, _ := PairedPermutation(mixed); math.Abs(p-want) > 1e-4 {
		t.Errorf("21 values: p = %v, want about %v", p, want)
	}
}
