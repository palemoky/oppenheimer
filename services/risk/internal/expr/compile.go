package expr

import (
	"fmt"
	"maps"
	"slices"
)

// Program 是编译好的表达式。不可变，可以被多个 goroutine 同时求值。
type Program struct {
	src    string
	schema *Schema
	root   boolFn
	deps   []int
}

// 闭包按结果类型分成三种，求值路径上没有 any，也就没有装箱和类型断言。
// 错误值都在编译时建好（缺哪个特征、哪个位置除以零），求值出错时也不分配内存。
type (
	intFn  func(*Values) (int64, error)
	strFn  func(*Values) (string, error)
	boolFn func(*Values) (bool, error)
)

// smallList 以内的 in 列表线性比较，更长的建哈希表。几个元素时逐个比较比算哈希快，
// 风控规则里的列表大多是几个国家、几个渠道这种短列表。
const smallList = 8

// Compile 按 Schema 编译一条表达式。源码里引用的特征必须都在 Schema 里，整个表达式的类型必须是 bool。
// 编译错误是 *Error，带出错位置。
func Compile(src string, s *Schema) (*Program, error) {
	if len(src) > MaxSourceLen {
		return nil, errorf(MaxSourceLen, "expression longer than %d bytes", MaxSourceLen)
	}
	toks, err := lex(src)
	if err != nil {
		return nil, err
	}
	if toks[0].kind == tokEOF {
		return nil, errorf(0, "empty expression")
	}
	ps := &parser{toks: toks, schema: s}
	n, err := ps.parseExpr(0)
	if err != nil {
		return nil, err
	}
	if t := ps.peek(); t.kind != tokEOF {
		return nil, unexpected(t)
	}
	if n.typ != TypeBool {
		return nil, errorf(0, "expression has type %v, want bool", n.typ)
	}
	c := &compiler{missing: map[int]error{}}
	deps := map[int]struct{}{}
	collectDeps(n, deps)
	return &Program{
		src:    src,
		schema: s,
		root:   c.boolean(n),
		deps:   slices.Sorted(maps.Keys(deps)),
	}, nil
}

// Eval 对一个请求的特征求值。读到未设置的特征返回 ErrMissing，算术出错返回 ErrEval。
// && 和 || 短路：没走到的一边缺特征或者会出错，都不影响结果。
func (p *Program) Eval(v *Values) (bool, error) {
	if v.schema != p.schema {
		return false, errSchemaMismatch
	}
	return p.root(v)
}

// Deps 是表达式会读的槽位，升序、不重复。常量折叠掉的分支不算（false && x 里的 x）。
// 返回的是内部的切片，调用方不能修改：它在每个请求的热路径上被用来判断特征齐不齐，复制一份就要分配。
func (p *Program) Deps() []int { return p.deps }

// Source 是编译时的源码。
func (p *Program) Source() string { return p.src }

func collectDeps(n *node, deps map[int]struct{}) {
	if n.op == opFeature {
		deps[n.slot] = struct{}{}
	}
	for _, k := range n.kids {
		collectDeps(k, deps)
	}
}

type compiler struct {
	// missing 让同一个特征的 ErrMissing 只建一次。
	missing map[int]error
}

func (c *compiler) miss(n *node) error {
	if err, ok := c.missing[n.slot]; ok {
		return err
	}
	err := fmt.Errorf("%w %q", ErrMissing, n.name)
	c.missing[n.slot] = err
	return err
}

func evalErr(pos int, k evalKind) error {
	return fmt.Errorf("%w: %d: %s", ErrEval, pos, k)
}

func (c *compiler) integer(n *node) intFn {
	switch n.op {
	case opConst:
		x := n.i
		return func(*Values) (int64, error) { return x, nil }
	case opFeature:
		slot, miss := n.slot, c.miss(n)
		return func(v *Values) (int64, error) {
			if !v.has(slot) {
				return 0, miss
			}
			return v.ints[slot], nil
		}
	case opNeg:
		x, ovf := c.integer(n.kids[0]), evalErr(n.pos, evalOverflow)
		return func(v *Values) (int64, error) {
			a, err := x(v)
			if err != nil {
				return 0, err
			}
			r, ek := neg(a)
			if ek != evalOK {
				return 0, ovf
			}
			return r, nil
		}
	default:
		op := n.op
		l, r := c.integer(n.kids[0]), c.integer(n.kids[1])
		divZero, ovf := evalErr(n.pos, evalDivZero), evalErr(n.pos, evalOverflow)
		// 右边是常量的算术（qty * 100、cnt / 2）最常见，省掉一次闭包调用。
		if rk := n.kids[1]; rk.isConst() {
			b := rk.i
			return func(v *Values) (int64, error) {
				a, err := l(v)
				if err != nil {
					return 0, err
				}
				return arithErr(op, a, b, divZero, ovf)
			}
		}
		return func(v *Values) (int64, error) {
			a, err := l(v)
			if err != nil {
				return 0, err
			}
			b, err := r(v)
			if err != nil {
				return 0, err
			}
			return arithErr(op, a, b, divZero, ovf)
		}
	}
}

func arithErr(op opKind, a, b int64, divZero, ovf error) (int64, error) {
	x, ek := arith(op, a, b)
	switch ek {
	case evalDivZero:
		return 0, divZero
	case evalOverflow:
		return 0, ovf
	default:
		return x, nil
	}
}

func (c *compiler) str(n *node) strFn {
	switch n.op {
	case opConst:
		x := n.s
		return func(*Values) (string, error) { return x, nil }
	case opFeature:
		slot, miss := n.slot, c.miss(n)
		return func(v *Values) (string, error) {
			if !v.has(slot) {
				return "", miss
			}
			return v.strs[slot], nil
		}
	default:
		panic(fmt.Sprintf("expr: no string op %d", n.op))
	}
}

func (c *compiler) boolean(n *node) boolFn {
	switch n.op {
	case opConst:
		x := n.b
		return func(*Values) (bool, error) { return x, nil }
	case opFeature:
		slot, miss := n.slot, c.miss(n)
		return func(v *Values) (bool, error) {
			if !v.has(slot) {
				return false, miss
			}
			return v.bools[slot], nil
		}
	case opNot:
		if k := n.kids[0]; k.op == opFeature {
			slot, miss := k.slot, c.miss(k)
			return func(v *Values) (bool, error) {
				if !v.has(slot) {
					return false, miss
				}
				return !v.bools[slot], nil
			}
		}
		x := c.boolean(n.kids[0])
		return func(v *Values) (bool, error) {
			b, err := x(v)
			return !b && err == nil, err
		}
	case opAnd, opOr:
		return c.logical(n)
	case opIn, opNotIn:
		return c.in(n)
	case opLt, opLe, opGt, opGe, opEq, opNe:
		switch n.kids[0].typ {
		case TypeInt:
			return c.cmpInt(n)
		case TypeString:
			return c.eqStr(n)
		default:
			return c.eqBool(n)
		}
	default:
		panic(fmt.Sprintf("expr: no bool op %d", n.op))
	}
}

func (c *compiler) logical(n *node) boolFn {
	// || 遇到 true 就停，&& 遇到 false 就停；停下时的结果就是那个值。
	stop := n.op == opOr
	kids := make([]boolFn, len(n.kids))
	for i, k := range n.kids {
		kids[i] = c.boolean(k)
	}
	if len(kids) == 2 {
		a, b := kids[0], kids[1]
		return func(v *Values) (bool, error) {
			x, err := a(v)
			if err != nil || x == stop {
				return x, err
			}
			return b(v)
		}
	}
	return func(v *Values) (bool, error) {
		for _, k := range kids {
			x, err := k(v)
			if err != nil || x == stop {
				return x, err
			}
		}
		return !stop, nil
	}
}

// flip 是交换两边之后等价的比较运算：5 < x 等于 x > 5。
func flip(op opKind) opKind {
	switch op {
	case opLt:
		return opGt
	case opLe:
		return opGe
	case opGt:
		return opLt
	case opGe:
		return opLe
	default:
		return op
	}
}

func (c *compiler) cmpInt(n *node) boolFn {
	op, l, r := n.op, n.kids[0], n.kids[1]
	// 常量放到右边。常量求值不会出错，交换不影响“从左到右，先报先遇到的错”的顺序。
	if l.isConst() {
		op, l, r = flip(op), r, l
	}
	// 特征和常量比较是规则里最多的形状（cnt > 5），直接读槽位，不经过子闭包。
	if l.op == opFeature && r.isConst() {
		slot, miss, b := l.slot, c.miss(l), r.i
		return func(v *Values) (bool, error) {
			if !v.has(slot) {
				return false, miss
			}
			return cmpInt(op, v.ints[slot], b), nil
		}
	}
	lf := c.integer(l)
	if r.isConst() {
		b := r.i
		return func(v *Values) (bool, error) {
			a, err := lf(v)
			if err != nil {
				return false, err
			}
			return cmpInt(op, a, b), nil
		}
	}
	rf := c.integer(r)
	return func(v *Values) (bool, error) {
		a, err := lf(v)
		if err != nil {
			return false, err
		}
		b, err := rf(v)
		if err != nil {
			return false, err
		}
		return cmpInt(op, a, b), nil
	}
}

func (c *compiler) eqStr(n *node) boolFn {
	want := n.op == opEq
	l, r := n.kids[0], n.kids[1]
	if l.isConst() {
		l, r = r, l
	}
	if l.op == opFeature && r.isConst() {
		slot, miss, b := l.slot, c.miss(l), r.s
		return func(v *Values) (bool, error) {
			if !v.has(slot) {
				return false, miss
			}
			return (v.strs[slot] == b) == want, nil
		}
	}
	lf, rf := c.str(l), c.str(r)
	return func(v *Values) (bool, error) {
		a, err := lf(v)
		if err != nil {
			return false, err
		}
		b, err := rf(v)
		if err != nil {
			return false, err
		}
		return (a == b) == want, nil
	}
}

func (c *compiler) eqBool(n *node) boolFn {
	want := n.op == opEq
	lf, rf := c.boolean(n.kids[0]), c.boolean(n.kids[1])
	return func(v *Values) (bool, error) {
		a, err := lf(v)
		if err != nil {
			return false, err
		}
		b, err := rf(v)
		if err != nil {
			return false, err
		}
		return (a == b) == want, nil
	}
}

func (c *compiler) in(n *node) boolFn {
	want := n.op == opIn
	x := n.kids[0]
	if x.typ == TypeInt {
		return inList(want, c.integer(x), n.ints)
	}
	return inList(want, c.str(x), n.strs)
}

func inList[T int64 | string](want bool, x func(*Values) (T, error), list []T) boolFn {
	if len(list) <= smallList {
		list = slices.Clone(list)
		return func(v *Values) (bool, error) {
			a, err := x(v)
			if err != nil {
				return false, err
			}
			return slices.Contains(list, a) == want, nil
		}
	}
	set := make(map[T]struct{}, len(list))
	for _, e := range list {
		set[e] = struct{}{}
	}
	return func(v *Values) (bool, error) {
		a, err := x(v)
		if err != nil {
			return false, err
		}
		_, ok := set[a]
		return ok == want, nil
	}
}
