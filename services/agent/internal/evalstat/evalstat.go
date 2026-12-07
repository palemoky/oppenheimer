// Package evalstat 是评测汇总用的几个小统计：比例的区间，和两个变体按场景成对比的符号检验、置换检验。
// 设计见 docs/design/6a-agent-eval.md 的 3.4。
//
// 评测集只有二十来个场景、每个变体每个场景跑三遍。这个量级上最容易犯的错是把噪声读成差别，
// 所以汇总表里每个比例都带区间，变体之间的比较都带 p 值；这里不做更复杂的事。
package evalstat

import (
	"math"
	"math/bits"
	"math/rand/v2"
)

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

const (
	// maxExactFlips 是精确枚举的上限：非零的差值不超过这么多个时枚举全部 2^n 种符号（20 个是一百万种，一眨眼的事）。
	maxExactFlips = 20
	// monteCarloDraws 是超过上限时随机抽的符号组合数。p 在 0.05 附近时标准误约 0.0005，够分清“显著不显著”。
	monteCarloDraws = 200_000
	// monteCarloSeed 固定种子：同一份数据每次汇总给出同一个 p，表格可以拿来对比。
	monteCarloSeed = 0x6b_0e_7a_15
)

// PairedPermutation 是双侧的成对置换检验（sign-flip）：diffs 是每个场景上甲比乙多命中的遍数，
// 检验统计量是 |sum(diffs)|。零假设“两个变体一样好”下，每个场景的差值正负号可以互换（谁是甲谁是乙无所谓），
// 所以把每个差值的符号独立地等概率翻转，看有多大比例的组合 |和| 不小于观测到的。
// 差值为 0 的场景翻不翻都一样，不影响结果。
//
// 和 SignTest 的区别：符号检验只看每个场景谁赢，“3 比 0”和“2 比 1”都是一票；这里看赢了多少，
// 大比分的场景分量更重。代价是它更容易被一两个大比分的场景带动，所以两个都给。
//
// 非零的差值不超过 maxExactFlips 个时精确枚举，exact 为 true；更多时用固定种子的蒙特卡洛，exact 为 false，
// p 按 (超过的次数+1)/(抽样数+1) 算（把观测到的那一组也算进去，抽样的 p 不会是 0）。
func PairedPermutation(diffs []int) (p float64, exact bool) {
	var nz []int
	obs := 0
	for _, d := range diffs {
		if d != 0 {
			nz = append(nz, absInt(d))
			obs += d
		}
	}
	obs = absInt(obs)
	n := len(nz)
	if n == 0 {
		return 1, true
	}
	total := 0
	for _, d := range nz {
		total += d
	}
	if n <= maxExactFlips {
		// mask 的第 i 位为 1 表示第 i 个差值取负：和 = total - 2*(取负的那些之和)。
		extreme := 0
		for mask := range uint32(1) << n {
			neg := 0
			for m := mask; m != 0; m &= m - 1 {
				neg += nz[bits.TrailingZeros32(m)]
			}
			if absInt(total-2*neg) >= obs {
				extreme++
			}
		}
		return float64(extreme) / float64(uint32(1)<<n), true
	}
	rng := rand.New(rand.NewPCG(monteCarloSeed, 0)) //nolint:gosec // 统计抽样要的是可复现，不是不可预测
	extreme := 0
	for range monteCarloDraws {
		sum := 0
		for _, d := range nz {
			if rng.Uint64()&1 == 0 {
				sum += d
			} else {
				sum -= d
			}
		}
		if absInt(sum) >= obs {
			extreme++
		}
	}
	return float64(extreme+1) / float64(monteCarloDraws+1), false
}

func absInt(x int) int {
	if x < 0 {
		return -x
	}
	return x
}
