// Package prorate 按件数把一笔钱分次退回：一行商品有 quantity 件，一方在这一行上有 amount 分
// （用户付的，或者某一张券减的），每次退掉其中几件时这一方该退多少。
//
// 设计见 docs/design/8b-coupon-refund.md 第 4 节，取舍见 ADR-0068。order 用它算退给用户的现金，
// coupon 用它算每张券退回的补贴：同一条规则，输入各取各的。
package prorate

import (
	"errors"
	"fmt"
	"math/bits"
)

// ErrInvalid 表示参数不自洽（负数、累计件数超过总件数、已经记下的超过这一方的钱）。
// 这些数都来自调用方自己的库，出现就是数据或代码错了，不是用户的输入不对。
var ErrInvalid = errors.New("prorate: invalid argument")

// Due 返回这一次该退多少：
//
//	⌊amount × cumulative ÷ quantity⌋ − recorded，小于 0 时取 0
//
// amount 是这一方在这一行上的钱；quantity 是这一行的件数；cumulative 是算上这一次之后累计退的件数；
// recorded 是这一方在这一行上已经记下的退款之和（成功的和在处理的，不含失败的，也不含这一次）。
//
// 调用方每次把 Due 的结果记下来、下一次把它算进 recorded，就有：
//
//   - 不多退：recorded 加上返回值不超过 amount；
//   - 退完时一分不差：cumulative 等于 quantity 时，recorded 加上返回值正好是 amount；
//   - 和次序无关：没有失败的退款时，记下的总和只取决于累计件数，是 ⌊amount × cumulative ÷ quantity⌋；
//   - 失败的退款不留坑：减的是“已经记下的”而不是“按件数该有的”，中间有一笔失败、它的件数放回来之后，
//     后面的退款会把它补齐。这时 recorded 可能暂时比按件数算的多（失败的那一笔拿走的零头少），所以要取 0。
//
// 为什么不直接算 amount × 这次的件数 ÷ quantity：3 件 100 分，每次退 1 件都是 33，退完只有 99。
func Due(amount, quantity, cumulative, recorded int64) (int64, error) {
	if amount < 0 || quantity <= 0 || cumulative < 0 || cumulative > quantity || recorded < 0 || recorded > amount {
		return 0, fmt.Errorf("%w: amount=%d quantity=%d cumulative=%d recorded=%d",
			ErrInvalid, amount, quantity, cumulative, recorded)
	}
	// 乘积可能超过 64 位；cumulative <= quantity，所以商不超过 amount，放得进 int64。
	hi, lo := bits.Mul64(uint64(amount), uint64(cumulative)) //nolint:gosec // 上面检查过不为负
	target, _ := bits.Div64(hi, lo, uint64(quantity))        //nolint:gosec // 同上
	return max(0, int64(target)-recorded), nil               //nolint:gosec // 商不超过 amount
}
