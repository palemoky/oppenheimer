package judge

import "fmt"

// Pair 是同一份报告的两个判法：参照标注和判分器的。
type Pair struct {
	Reference string
	Judged    string
}

// Agreement 是判分器和参照标注的一致程度。
type Agreement struct {
	N int
	// Exact 是四选一完全相同的份数。
	Exact int
	// Binary 是“命中 / 不是命中”这个二分相同的份数：成绩的头条数字是命中率，所以放行的门槛看它。
	Binary int
	// Kappa 是四选一上的 Cohen's kappa：扣掉“两边都按各自的比例瞎选”也能碰上的那一部分之后的一致率。
	// 类别很不均衡时（比如九成都是没中），一致率本身会虚高，kappa 不会。
	Kappa float64
	// Matrix[参照][判分器] 是份数。
	Matrix map[string]map[string]int
	// Lenient 是判分器比参照标注判得松的份数（按 Classes 的顺序更靠前），Strict 是更严的。
	// 判分器和被评的 Agent 是同一个模型时要盯的就是 Lenient 偏多。
	Lenient, Strict int
}

// Agree 算一致程度。判法不在 Classes 里的是调用方的错误。
func Agree(pairs []Pair) (Agreement, error) {
	rank := make(map[string]int, len(Classes))
	a := Agreement{Matrix: make(map[string]map[string]int, len(Classes))}
	for i, c := range Classes {
		rank[c] = i
		a.Matrix[c] = make(map[string]int, len(Classes))
	}
	refTotal := make(map[string]int, len(Classes))
	judgedTotal := make(map[string]int, len(Classes))
	for i, p := range pairs {
		r, ok1 := rank[p.Reference]
		j, ok2 := rank[p.Judged]
		if !ok1 || !ok2 {
			return a, fmt.Errorf("pair %d: unknown class in (%q, %q)", i, p.Reference, p.Judged)
		}
		a.N++
		a.Matrix[p.Reference][p.Judged]++
		refTotal[p.Reference]++
		judgedTotal[p.Judged]++
		switch {
		case r == j:
			a.Exact++
		case j < r:
			a.Lenient++
		default:
			a.Strict++
		}
		if (p.Reference == Hit) == (p.Judged == Hit) {
			a.Binary++
		}
	}
	if a.N == 0 {
		return a, nil
	}
	n := float64(a.N)
	observed := float64(a.Exact) / n
	var expected float64
	for _, c := range Classes {
		expected += float64(refTotal[c]) / n * float64(judgedTotal[c]) / n
	}
	// 两边都只用了同一个类别时 expected 是 1，kappa 没有定义；完全一致就当 1。
	if expected < 1 {
		a.Kappa = (observed - expected) / (1 - expected)
	} else {
		a.Kappa = 1
	}
	return a, nil
}
