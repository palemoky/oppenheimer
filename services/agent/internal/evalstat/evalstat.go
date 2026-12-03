// Package evalstat 是评测汇总用的两个小统计：比例的区间，和两个变体按场景成对比的符号检验。
// 设计见 docs/design/6a-agent-eval.md 的 3.4。
//
// 评测集只有二十来个场景、每个变体每个场景跑三遍。这个量级上最容易犯的错是把噪声读成差别，
// 所以汇总表里每个比例都带区间，变体之间的比较都带 p 值；这里不做更复杂的事。
package evalstat

import "math"

// z95 是正态分布 97.5% 分位数，对应双侧 95% 的区间。
const z95 = 1.959963984540054

// Wilson 返回“n 次里成功 k 次”的比例的 95% Wilson 区间。n 为 0 时返回 (0, 1)：什么都不知道。
//
// 不用最常见的 p ± 1.96·sqrt(p(1-p)/n)（Wald 区间）：n 小、p 靠近 0 或 1 时它会给出宽度为 0 的区间
// （20 次全中时说“命中率 100% ± 0”），甚至跑出 [0, 1] 之外。Wilson 区间在这些地方仍然是对的。
//
// 注意它假设 n 次是独立的。同一个场景跑的三遍并不独立（场景难，三遍都容易错），
// 所以按“运行数”算出来的区间是偏窄的；汇总表里另外按“场景数”给一个。
func Wilson(k, n int) (lo, hi float64) {
	if n <= 0 {
		return 0, 1
	}
	p := float64(k) / float64(n)
	nf := float64(n)
	z2 := z95 * z95
	center := (p + z2/(2*nf)) / (1 + z2/nf)
	half := z95 * math.Sqrt(p*(1-p)/nf+z2/(4*nf*nf)) / (1 + z2/nf)
	return math.Max(0, center-half), math.Min(1, center+half)
}

// SignTest 是双侧的精确符号检验：两个变体在 wins+losses 个场景上分出了高下（打平的场景不算），
// 其中 wins 个是甲好。返回“两个变体其实一样好”时，出现至少这么悬殊的结果的概率。
//
// 为什么按场景成对比、不直接比两个命中率：两个变体是在同一批场景、同一次注入里跑的，
// 场景本身的难易是两边共有的，成对之后它被消掉，剩下的才是变体的差别。
// 只看方向不看差多少，是因为每个场景只有三遍，“3 比 0”和“2 比 1”都当成一票更稳妥。
//
// 分出高下的场景不到 6 个时，p 值不可能小于 0.05（5 比 0 是 0.0625）：那时结论只能是“看不出差别”。
func SignTest(wins, losses int) float64 {
	n := wins + losses
	if n == 0 {
		return 1
	}
	k := min(wins, losses)
	// P(X <= k)，X ~ Binomial(n, 1/2)，再乘 2（双侧），封顶 1。
	var tail float64
	for i := range k + 1 {
		tail += binom(n, i)
	}
	return math.Min(1, 2*tail*math.Pow(0.5, float64(n)))
}

// binom 返回组合数 C(n, k)。n 是场景数（几十），用浮点足够精确。
func binom(n, k int) float64 {
	c := 1.0
	for i := range k {
		c = c * float64(n-i) / float64(i+1)
	}
	return c
}
