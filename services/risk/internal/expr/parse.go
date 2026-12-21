package expr

import (
	"fmt"
	"math"
)

type opKind uint8

const (
	opConst opKind = iota
	opFeature
	opNeg
	opNot
	opAdd
	opSub
	opMul
	opDiv
	opMod
	opLt
	opLe
	opGt
	opGe
	opEq
	opNe
	opIn
	opNotIn
	opAnd
	opOr
)

var opNames = [...]string{
	opNeg: "-", opNot: "!", opAdd: "+", opSub: "-", opMul: "*", opDiv: "/", opMod: "%",
	opLt: "<", opLe: "<=", opGt: ">", opGe: ">=", opEq: "==", opNe: "!=",
	opIn: "in", opNotIn: "not in", opAnd: "&&", opOr: "||",
}

// node 是带类型的语法树。类型检查和常量折叠在建节点的时候就做完，所以拿到的每个节点都是合法的。
type node struct {
	op  opKind
	typ Type
	// pos 是运算符（叶子是字面量或特征名）在源码里的偏移，编译错误和求值错误都报它。
	pos int

	// opConst 的值，按 typ 取其中一个。
	i int64
	s string
	b bool

	// opFeature 的槽位和名字。
	slot int
	name string

	// 一元运算一个，二元运算两个，in 一个（左边）；&& 和 || 拍平成多个，连写的 a || b || c 求值时是一个循环，不是一层层的调用。
	kids []*node

	// in 的列表，按左边的类型取其中一个。
	ints []int64
	strs []string
}

func (n *node) isConst() bool { return n.op == opConst }

// 优先级，从低到高。比较的两层不能连写。
const (
	precOr = iota + 1
	precAnd
	precEq
	precCmp
	precAdd
	precMul
)

type parser struct {
	toks   []token
	p      int
	schema *Schema
	depth  int
}

func (ps *parser) peek() token { return ps.toks[ps.p] }

func (ps *parser) next() token {
	t := ps.toks[ps.p]
	if t.kind != tokEOF {
		ps.p++
	}
	return t
}

// enter 记一层嵌套。递归下降的栈深和嵌套层数成正比，限住层数就不会被 ((((… 或者 !!!!… 打爆栈。
func (ps *parser) enter(pos int) error {
	ps.depth++
	if ps.depth > MaxDepth {
		return errorf(pos, "expression nested too deeply (max %d)", MaxDepth)
	}
	return nil
}

func (ps *parser) leave() { ps.depth-- }

func unexpected(t token) *Error {
	switch t.kind {
	case tokEOF:
		return errorf(t.pos, "unexpected end of expression")
	case tokIdent:
		return errorf(t.pos, "unexpected feature %q", t.text)
	case tokInt, tokString:
		return errorf(t.pos, "unexpected %v literal", t.kind)
	case tokNot:
		return errorf(t.pos, "unexpected 'not'; use '!' for negation, 'not' only appears in 'not in'")
	default:
		return errorf(t.pos, "unexpected %q", t.kind.String())
	}
}

// infix 返回记号作为二元运算符时的优先级。not 只有和后面的 in 连在一起才是运算符。
func (ps *parser) infix() (prec int, op opKind, width int) {
	switch ps.peek().kind {
	case tokOr:
		return precOr, opOr, 1
	case tokAnd:
		return precAnd, opAnd, 1
	case tokEq:
		return precEq, opEq, 1
	case tokNe:
		return precEq, opNe, 1
	case tokIn:
		return precEq, opIn, 1
	case tokNot:
		if ps.toks[ps.p+1].kind == tokIn {
			return precEq, opNotIn, 2
		}
	case tokLt:
		return precCmp, opLt, 1
	case tokLe:
		return precCmp, opLe, 1
	case tokGt:
		return precCmp, opGt, 1
	case tokGe:
		return precCmp, opGe, 1
	case tokAdd:
		return precAdd, opAdd, 1
	case tokSub:
		return precAdd, opSub, 1
	case tokMul:
		return precMul, opMul, 1
	case tokDiv:
		return precMul, opDiv, 1
	case tokMod:
		return precMul, opMod, 1
	default:
	}
	return 0, 0, 0
}

// parseExpr 是优先级爬升：左结合的同级运算在循环里接着吃，只有更高一级的右操作数才递归，
// 所以 a || b || … 再长也不加深递归。
func (ps *parser) parseExpr(minPrec int) (*node, error) {
	left, err := ps.parseUnary()
	if err != nil {
		return nil, err
	}
	for {
		prec, op, width := ps.infix()
		if width == 0 || prec < minPrec {
			return left, nil
		}
		pos := ps.peek().pos
		ps.p += width
		if op == opIn || op == opNotIn {
			left, err = ps.parseIn(op, pos, left)
		} else {
			var right *node
			right, err = ps.parseExpr(prec + 1)
			if err != nil {
				return nil, err
			}
			left, err = binary(op, pos, left, right)
		}
		if err != nil {
			return nil, err
		}
		// 比较不能连写：a < b < c 在别的语言里要么是 (a < b) < c 要么是区间判断，两种读法都有人写错，干脆不允许。
		if prec == precEq || prec == precCmp {
			if p2, op2, w2 := ps.infix(); w2 != 0 && p2 == prec {
				return nil, errorf(ps.peek().pos, "%s cannot follow %s without parentheses", opNames[op2], opNames[op])
			}
		}
	}
}

func (ps *parser) parseUnary() (*node, error) {
	t := ps.next()
	switch t.kind {
	case tokBang, tokSub:
		// 负号直接跟整数字面量时当成一个负数字面量，这样 -9223372036854775808 才写得出来。
		if t.kind == tokSub && ps.peek().kind == tokInt {
			lit := ps.next()
			return &node{op: opConst, typ: TypeInt, pos: t.pos, i: negLiteral(lit.num)}, nil
		}
		if err := ps.enter(t.pos); err != nil {
			return nil, err
		}
		x, err := ps.parseUnary()
		ps.leave()
		if err != nil {
			return nil, err
		}
		if t.kind == tokBang {
			return unary(opNot, t.pos, x)
		}
		return unary(opNeg, t.pos, x)
	case tokLParen:
		if err := ps.enter(t.pos); err != nil {
			return nil, err
		}
		x, err := ps.parseExpr(0)
		ps.leave()
		if err != nil {
			return nil, err
		}
		if r := ps.next(); r.kind != tokRParen {
			if r.kind == tokEOF {
				return nil, errorf(t.pos, "unclosed '('")
			}
			return nil, unexpected(r)
		}
		return x, nil
	case tokInt:
		if t.num > math.MaxInt64 {
			return nil, errorf(t.pos, "integer literal out of range")
		}
		return &node{op: opConst, typ: TypeInt, pos: t.pos, i: int64(t.num)}, nil
	case tokString:
		return &node{op: opConst, typ: TypeString, pos: t.pos, s: t.text}, nil
	case tokTrue, tokFalse:
		return &node{op: opConst, typ: TypeBool, pos: t.pos, b: t.kind == tokTrue}, nil
	case tokIdent:
		slot, typ, ok := ps.schema.Lookup(t.text)
		if !ok {
			return nil, errorf(t.pos, "unknown feature %q", t.text)
		}
		return &node{op: opFeature, typ: typ, pos: t.pos, slot: slot, name: t.text}, nil
	default:
		return nil, unexpected(t)
	}
}

// negLiteral 给紧跟负号的字面量取负。词法分析已经保证 num <= 2^63。
func negLiteral(num uint64) int64 {
	if num > math.MaxInt64 { // 只可能是 2^63
		return math.MinInt64
	}
	return -int64(num)
}

// parseIn 读 in 后面的字面量列表。列表只收字面量：规则作者在列表里写表达式多半是写错了，
// 而且全是常量才能在编译时建好查找表。
func (ps *parser) parseIn(op opKind, pos int, lhs *node) (*node, error) {
	if lhs.typ != TypeInt && lhs.typ != TypeString {
		return nil, errorf(pos, "%s needs an int or string on the left, got %v", opNames[op], lhs.typ)
	}
	if t := ps.next(); t.kind != tokLBrack {
		return nil, errorf(t.pos, "%s must be followed by a list like [1, 2]", opNames[op])
	}
	n := &node{op: op, typ: TypeBool, pos: pos, kids: []*node{lhs}}
	for {
		t := ps.next()
		if t.kind == tokRBrack && len(n.ints)+len(n.strs) == 0 {
			return nil, errorf(t.pos, "empty list")
		}
		if len(n.ints)+len(n.strs) >= MaxListLen {
			return nil, errorf(t.pos, "list longer than %d elements", MaxListLen)
		}
		switch {
		case t.kind == tokString && lhs.typ == TypeString:
			n.strs = append(n.strs, t.text)
		case t.kind == tokInt && lhs.typ == TypeInt:
			if t.num > math.MaxInt64 {
				return nil, errorf(t.pos, "integer literal out of range")
			}
			n.ints = append(n.ints, int64(t.num))
		case t.kind == tokSub && ps.peek().kind == tokInt && lhs.typ == TypeInt:
			n.ints = append(n.ints, negLiteral(ps.next().num))
		case t.kind == tokString || t.kind == tokInt || t.kind == tokSub:
			return nil, errorf(t.pos, "list element must be a %v literal like the left side", lhs.typ)
		default:
			if t.kind == tokEOF {
				return nil, unexpected(t)
			}
			return nil, errorf(t.pos, "list elements must be literals")
		}
		switch t := ps.next(); t.kind {
		case tokComma:
		case tokRBrack:
			return foldIn(n), nil
		default:
			return nil, errorf(t.pos, "expected ',' or ']' in list")
		}
	}
}

func unary(op opKind, pos int, x *node) (*node, error) {
	want := TypeInt
	if op == opNot {
		want = TypeBool
	}
	if x.typ != want {
		return nil, errorf(pos, "operator %s needs %v, got %v", opNames[op], want, x.typ)
	}
	if !x.isConst() {
		return &node{op: op, typ: want, pos: pos, kids: []*node{x}}, nil
	}
	if op == opNot {
		return &node{op: opConst, typ: TypeBool, pos: pos, b: !x.b}, nil
	}
	r, ek := neg(x.i)
	if ek != evalOK {
		return nil, errorf(pos, "constant expression: %s", ek)
	}
	return &node{op: opConst, typ: TypeInt, pos: pos, i: r}, nil
}

func binary(op opKind, pos int, l, r *node) (*node, error) {
	switch op {
	case opAdd, opSub, opMul, opDiv, opMod, opLt, opLe, opGt, opGe:
		if l.typ != TypeInt || r.typ != TypeInt {
			return nil, errorf(pos, "operator %s needs int operands, got %v and %v", opNames[op], l.typ, r.typ)
		}
	case opEq, opNe:
		if l.typ != r.typ {
			return nil, errorf(pos, "operator %s needs operands of the same type, got %v and %v", opNames[op], l.typ, r.typ)
		}
	case opAnd, opOr:
		if l.typ != TypeBool || r.typ != TypeBool {
			return nil, errorf(pos, "operator %s needs bool operands, got %v and %v", opNames[op], l.typ, r.typ)
		}
		return logical(op, pos, l, r), nil
	default:
		panic(fmt.Sprintf("expr: binary: unexpected op %d", op))
	}

	typ := TypeBool
	if op <= opMod {
		typ = TypeInt
	}
	if !l.isConst() || !r.isConst() {
		// 除数是常量 0 时，这一步只要被求值就一定出错，和 1 / 0 一样在编译时拒绝。
		if (op == opDiv || op == opMod) && r.isConst() && r.i == 0 {
			return nil, errorf(pos, "division by constant zero")
		}
		return &node{op: op, typ: typ, pos: pos, kids: []*node{l, r}}, nil
	}
	if typ == TypeInt {
		v, ek := arith(op, l.i, r.i)
		if ek != evalOK {
			return nil, errorf(pos, "constant expression: %s", ek)
		}
		return &node{op: opConst, typ: TypeInt, pos: pos, i: v}, nil
	}
	var b bool
	switch l.typ {
	case TypeInt:
		b = cmpInt(op, l.i, r.i)
	case TypeString:
		b = (l.s == r.s) == (op == opEq)
	default:
		b = (l.b == r.b) == (op == opEq)
	}
	return &node{op: opConst, typ: TypeBool, pos: pos, b: b}, nil
}

// logical 建 && 或 || 节点：把同种运算拍平成一层，再按短路的语义去掉常量。
// 对 &&：常量 true 去掉；遇到常量 false，后面的操作数永远不会被求值，截掉。
// 常量 false 前面的操作数要留着：它们求值时可能缺特征或者算术出错，折叠掉就会把错误变成一个结论。
func logical(op opKind, pos int, l, r *node) *node {
	absorb := op == opOr // || 遇到 true 就定了，&& 遇到 false 就定了。
	var kids []*node
	for _, x := range []*node{l, r} {
		if x.op == op {
			kids = append(kids, x.kids...)
		} else {
			kids = append(kids, x)
		}
	}
	out := kids[:0]
	for _, k := range kids {
		if k.isConst() {
			if k.b != absorb {
				continue
			}
			out = append(out, k)
			break
		}
		out = append(out, k)
	}
	switch {
	case len(out) == 0:
		return &node{op: opConst, typ: TypeBool, pos: pos, b: !absorb}
	case len(out) == 1:
		return out[0]
	case out[0].isConst():
		return out[0]
	}
	return &node{op: op, typ: TypeBool, pos: pos, kids: out}
}

func foldIn(n *node) *node {
	x := n.kids[0]
	if !x.isConst() {
		return n
	}
	var found bool
	if x.typ == TypeInt {
		for _, e := range n.ints {
			found = found || e == x.i
		}
	} else {
		for _, e := range n.strs {
			found = found || e == x.s
		}
	}
	return &node{op: opConst, typ: TypeBool, pos: n.pos, b: found == (n.op == opIn)}
}

// evalKind 是算术错误的种类。编译期折叠和运行时求值共用同一套算术函数，两边的语义不会分叉。
type evalKind uint8

const (
	evalOK evalKind = iota
	evalDivZero
	evalOverflow
)

func (k evalKind) String() string {
	switch k {
	case evalDivZero:
		return "division by zero"
	case evalOverflow:
		return "integer overflow"
	default:
		return "ok"
	}
}

func neg(a int64) (int64, evalKind) {
	if a == math.MinInt64 {
		return 0, evalOverflow
	}
	return -a, evalOK
}

// arith 是带溢出检查的整数运算。除法和取模向零截断（和 Go 一样），所以 -7 / 2 == -3，-7 % 2 == -1。
func arith(op opKind, a, b int64) (int64, evalKind) {
	switch op {
	case opAdd:
		s := a + b
		if (a^s)&(b^s) < 0 {
			return 0, evalOverflow
		}
		return s, evalOK
	case opSub:
		s := a - b
		if (a^b)&(a^s) < 0 {
			return 0, evalOverflow
		}
		return s, evalOK
	case opMul:
		if a == 0 || b == 0 {
			return 0, evalOK
		}
		s := a * b
		if s/b != a || (a == -1 && b == math.MinInt64) || (b == -1 && a == math.MinInt64) {
			return 0, evalOverflow
		}
		return s, evalOK
	case opDiv:
		if b == 0 {
			return 0, evalDivZero
		}
		if a == math.MinInt64 && b == -1 {
			return 0, evalOverflow
		}
		return a / b, evalOK
	case opMod:
		if b == 0 {
			return 0, evalDivZero
		}
		if b == -1 {
			return 0, evalOK // MinInt64 % -1 在数学上就是 0，Go 也不会 panic；单独写出来是为了不依赖这个细节。
		}
		return a % b, evalOK
	default:
		panic(fmt.Sprintf("expr: arith: unexpected op %d", op))
	}
}

func cmpInt(op opKind, a, b int64) bool {
	switch op {
	case opLt:
		return a < b
	case opLe:
		return a <= b
	case opGt:
		return a > b
	case opGe:
		return a >= b
	case opEq:
		return a == b
	default:
		return a != b
	}
}
