package expr

import (
	"errors"
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// 这个文件是差分测试：随机生成类型正确的语法树，打印成源码交给 Compile，
// 再拿结果和一个直接遍历语法树的参考解释器比。参考解释器故意写得最笨：
// 不折叠常量、不拍平 &&、算术用 math/big 算完再看装不装得进 int64，和被测实现不共用任何代码。

type rnode struct {
	op   string // lit feat neg ! + - * / % < <= > >= == != in "not in" && ||
	typ  Type
	i    int64
	s    string
	b    bool
	name string
	kids []*rnode
	ints []int64
	strs []string
}

type refClass int

const (
	refOK refClass = iota
	refMissing
	refEval
)

type rval struct {
	i int64
	s string
	b bool
}

var (
	bigMin = big.NewInt(math.MinInt64)
	bigMax = big.NewInt(math.MaxInt64)
)

func refEvalNode(n *rnode, s *Schema, v *Values) (rval, refClass) {
	switch n.op {
	case "lit":
		return rval{i: n.i, s: n.s, b: n.b}, refOK
	case "feat":
		slot, _, _ := s.Lookup(n.name)
		if v == nil || !v.Has(slot) {
			return rval{}, refMissing
		}
		switch n.typ {
		case TypeInt:
			x, _ := v.GetInt(slot)
			return rval{i: x}, refOK
		case TypeString:
			x, _ := v.GetString(slot)
			return rval{s: x}, refOK
		default:
			x, _ := v.GetBool(slot)
			return rval{b: x}, refOK
		}
	case "&&", "||":
		a, c := refEvalNode(n.kids[0], s, v)
		if c != refOK {
			return rval{}, c
		}
		if a.b == (n.op == "||") {
			return a, refOK
		}
		return refEvalNode(n.kids[1], s, v)
	case "!":
		a, c := refEvalNode(n.kids[0], s, v)
		return rval{b: !a.b}, c
	case "neg":
		a, c := refEvalNode(n.kids[0], s, v)
		if c != refOK {
			return rval{}, c
		}
		return refBig(new(big.Int).Neg(big.NewInt(a.i)))
	case "in", "not in":
		a, c := refEvalNode(n.kids[0], s, v)
		if c != refOK {
			return rval{}, c
		}
		var found bool
		if n.kids[0].typ == TypeInt {
			found = slices.Contains(n.ints, a.i)
		} else {
			found = slices.Contains(n.strs, a.s)
		}
		return rval{b: found == (n.op == "in")}, refOK
	}
	a, c := refEvalNode(n.kids[0], s, v)
	if c != refOK {
		return rval{}, c
	}
	b, c := refEvalNode(n.kids[1], s, v)
	if c != refOK {
		return rval{}, c
	}
	x, y := big.NewInt(a.i), big.NewInt(b.i)
	switch n.op {
	case "+":
		return refBig(x.Add(x, y))
	case "-":
		return refBig(x.Sub(x, y))
	case "*":
		return refBig(x.Mul(x, y))
	case "/":
		if b.i == 0 {
			return rval{}, refEval
		}
		return refBig(x.Quo(x, y))
	case "%":
		if b.i == 0 {
			return rval{}, refEval
		}
		return refBig(x.Rem(x, y))
	case "<":
		return rval{b: a.i < b.i}, refOK
	case "<=":
		return rval{b: a.i <= b.i}, refOK
	case ">":
		return rval{b: a.i > b.i}, refOK
	case ">=":
		return rval{b: a.i >= b.i}, refOK
	case "==", "!=":
		eq := a == b
		return rval{b: eq == (n.op == "==")}, refOK
	}
	panic("refEval: unknown op " + n.op)
}

func refBig(x *big.Int) (rval, refClass) {
	if x.Cmp(bigMin) < 0 || x.Cmp(bigMax) > 0 {
		return rval{}, refEval
	}
	return rval{i: x.Int64()}, refOK
}

func refHasFeature(n *rnode) bool {
	if n.op == "feat" {
		return true
	}
	return slices.ContainsFunc(n.kids, refHasFeature)
}

// refConstError 判断 Compile 应不应该报常量错误：有一棵不含特征的子树求值出错，
// 或者除数是一棵不含特征、值为 0 的子树。不看短路：false && 1/0 == 0 也是编译错误。
func refConstError(n *rnode, s *Schema) bool {
	if slices.ContainsFunc(n.kids, func(k *rnode) bool { return refConstError(k, s) }) {
		return true
	}
	if !refHasFeature(n) {
		_, c := refEvalNode(n, s, nil)
		return c != refOK
	}
	if n.op == "/" || n.op == "%" {
		if r := n.kids[1]; !refHasFeature(r) {
			x, _ := refEvalNode(r, s, nil)
			return x.i == 0
		}
	}
	return false
}

// 打印：按优先级只加必要的括号，再随机多加一些，这样语法分析的优先级和结合性也被差分到了。

func refPrec(n *rnode) int {
	switch n.op {
	case "lit", "feat":
		return 100
	case "neg", "!":
		return 7
	case "||":
		return precOr
	case "&&":
		return precAnd
	case "==", "!=", "in", "not in":
		return precEq
	case "<", "<=", ">", ">=":
		return precCmp
	case "+", "-":
		return precAdd
	default:
		return precMul
	}
}

func quote(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`, "\t", `\t`)
	return `"` + r.Replace(s) + `"`
}

func litString(n *rnode) string {
	switch n.typ {
	case TypeInt:
		return strconv.FormatInt(n.i, 10)
	case TypeString:
		return quote(n.s)
	default:
		return strconv.FormatBool(n.b)
	}
}

func refPrint(b *strings.Builder, n *rnode, rng *rand.Rand) {
	child := func(k *rnode, paren bool) {
		if paren || rng.IntN(10) == 0 {
			b.WriteByte('(')
			refPrint(b, k, rng)
			b.WriteByte(')')
			return
		}
		refPrint(b, k, rng)
	}
	switch n.op {
	case "lit":
		b.WriteString(litString(n))
	case "feat":
		b.WriteString(n.name)
	case "neg", "!":
		if n.op == "neg" {
			b.WriteByte('-')
		} else {
			b.WriteByte('!')
		}
		child(n.kids[0], refPrec(n.kids[0]) < 7)
	case "in", "not in":
		child(n.kids[0], refPrec(n.kids[0]) <= precEq)
		b.WriteString(" " + n.op + " [")
		if n.kids[0].typ == TypeInt {
			for i, x := range n.ints {
				if i > 0 {
					b.WriteString(", ")
				}
				b.WriteString(strconv.FormatInt(x, 10))
			}
		} else {
			for i, x := range n.strs {
				if i > 0 {
					b.WriteString(", ")
				}
				b.WriteString(quote(x))
			}
		}
		b.WriteByte(']')
	default:
		p := refPrec(n)
		nonAssoc := p == precEq || p == precCmp
		lp := refPrec(n.kids[0])
		child(n.kids[0], lp < p || lp == p && nonAssoc)
		b.WriteString(" " + n.op + " ")
		child(n.kids[1], refPrec(n.kids[1]) <= p)
	}
}

// 生成器。

var (
	interestingInts = []int64{
		0, 1, -1, 2, -2, 3, 7, -7, 100, 1 << 31, 1 << 32, -(1 << 32), 3037000499, 3037000500,
		math.MaxInt64, math.MaxInt64 - 1, math.MinInt64, math.MinInt64 + 1, math.MaxInt64 / 2,
	}
	interestingStrs = []string{"", "a", "b", "ab", `x"y`, `\`, "\n\t", "中文"}
	genSchemaFields = []Field{
		{"i0", TypeInt},
		{"u.i1", TypeInt},
		{"u.i2", TypeInt},
		{"d.i3", TypeInt},
		{"s0", TypeString},
		{"u.s1", TypeString},
		{"d.s2", TypeString},
		{"b0", TypeBool},
		{"u.b1", TypeBool},
		{"d.b2", TypeBool},
	}
)

func genInt64(rng *rand.Rand) int64 {
	if rng.IntN(4) == 0 {
		return rng.Int64N(2001) - 1000
	}
	return interestingInts[rng.IntN(len(interestingInts))]
}

func genFeat(rng *rand.Rand, t Type) *rnode {
	var names []string
	for _, f := range genSchemaFields {
		if f.Type == t {
			names = append(names, f.Name)
		}
	}
	return &rnode{op: "feat", typ: t, name: names[rng.IntN(len(names))]}
}

func genLit(rng *rand.Rand, t Type) *rnode {
	switch t {
	case TypeInt:
		return &rnode{op: "lit", typ: t, i: genInt64(rng)}
	case TypeString:
		return &rnode{op: "lit", typ: t, s: interestingStrs[rng.IntN(len(interestingStrs))]}
	default:
		return &rnode{op: "lit", typ: t, b: rng.IntN(2) == 0}
	}
}

func genLeaf(rng *rand.Rand, t Type) *rnode {
	if rng.IntN(3) == 0 {
		return genLit(rng, t)
	}
	return genFeat(rng, t)
}

func genNode(rng *rand.Rand, t Type, depth int) *rnode {
	if depth <= 0 || rng.IntN(5) == 0 {
		return genLeaf(rng, t)
	}
	d := depth - 1
	bin := func(op string, kt Type) *rnode {
		return &rnode{op: op, typ: t, kids: []*rnode{genNode(rng, kt, d), genNode(rng, kt, d)}}
	}
	switch t {
	case TypeInt:
		switch rng.IntN(6) {
		case 0:
			return &rnode{op: "neg", typ: t, kids: []*rnode{genNode(rng, TypeInt, d)}}
		default:
			return bin([]string{"+", "-", "*", "/", "%"}[rng.IntN(5)], TypeInt)
		}
	case TypeString:
		return genLeaf(rng, t)
	default:
		switch rng.IntN(9) {
		case 0:
			return &rnode{op: "!", typ: t, kids: []*rnode{genNode(rng, TypeBool, d)}}
		case 1, 2:
			return bin([]string{"&&", "||"}[rng.IntN(2)], TypeBool)
		case 3, 4:
			return bin([]string{"<", "<=", ">", ">=", "==", "!="}[rng.IntN(6)], TypeInt)
		case 5:
			return bin([]string{"==", "!="}[rng.IntN(2)], TypeString)
		case 6:
			return bin([]string{"==", "!="}[rng.IntN(2)], TypeBool)
		default:
			n := &rnode{op: []string{"in", "not in"}[rng.IntN(2)], typ: t}
			size := 1 + rng.IntN(20) // 跨过线性查找和哈希表的分界
			if rng.IntN(2) == 0 {
				n.kids = []*rnode{genNode(rng, TypeInt, d)}
				for range size {
					n.ints = append(n.ints, genInt64(rng))
				}
			} else {
				n.kids = []*rnode{genNode(rng, TypeString, d)}
				for range size {
					n.strs = append(n.strs, interestingStrs[rng.IntN(len(interestingStrs))])
				}
			}
			return n
		}
	}
}

func genValues(rng *rand.Rand, s *Schema) *Values {
	v := NewValues(s)
	for slot := range s.Len() {
		if rng.IntN(8) == 0 {
			continue // 留空，测缺特征
		}
		switch s.Field(slot).Type {
		case TypeInt:
			v.SetInt(slot, genInt64(rng))
		case TypeString:
			v.SetString(slot, interestingStrs[rng.IntN(len(interestingStrs))])
		default:
			v.SetBool(slot, rng.IntN(2) == 0)
		}
	}
	return v
}

func classOf(err error) refClass {
	switch {
	case err == nil:
		return refOK
	case errors.Is(err, ErrMissing):
		return refMissing
	case errors.Is(err, ErrEval):
		return refEval
	default:
		return -1
	}
}

func TestDifferential(t *testing.T) {
	s, err := NewSchema(genSchemaFields)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(1, 2))
	iters := 20000
	if testing.Short() {
		iters = 2000
	}
	var compiled, constErrs, evalErrs, missing int
	for range iters {
		tree := genNode(rng, TypeBool, 1+rng.IntN(6))
		var b strings.Builder
		refPrint(&b, tree, rng)
		src := b.String()

		p, err := Compile(src, s)
		wantConstErr := refConstError(tree, s)
		if err != nil {
			var ce *Error
			if !errors.As(err, &ce) {
				t.Fatalf("%s: error %v is not *Error", src, err)
			}
			if strings.Contains(ce.Msg, "longer than") || strings.Contains(ce.Msg, "nested too deeply") {
				continue
			}
			if !wantConstErr {
				t.Fatalf("%s: unexpected compile error %v", src, err)
			}
			constErrs++
			continue
		}
		if wantConstErr {
			t.Fatalf("%s: compiled, but a constant subexpression fails", src)
		}
		compiled++

		for range 4 {
			v := genValues(rng, s)
			got, err := p.Eval(v)
			want, wc := refEvalNode(tree, s, v)
			if gc := classOf(err); gc != wc || (wc == refOK && got != want.b) || (err != nil && got) {
				t.Fatalf("%s\n  values %s\n  got %v, %v\n  want %v, class %d", src, dumpValues(s, v), got, err, want.b, wc)
			}
			switch wc {
			case refEval:
				evalErrs++
			case refMissing:
				missing++
			default:
			}

			// Deps 之外的特征不影响结果：把它们全清掉再算一次。
			only := NewValues(s)
			for _, slot := range p.Deps() {
				copySlot(s, v, only, slot)
			}
			got2, err2 := p.Eval(only)
			if got2 != got || classOf(err2) != classOf(err) {
				t.Fatalf("%s: result changed after keeping only Deps %v: %v,%v -> %v,%v", src, p.Deps(), got, err, got2, err2)
			}
		}
	}
	t.Logf("compiled %d, constant errors %d, eval errors %d, missing %d", compiled, constErrs, evalErrs, missing)
}

func copySlot(s *Schema, from, to *Values, slot int) {
	switch s.Field(slot).Type {
	case TypeInt:
		if x, ok := from.GetInt(slot); ok {
			to.SetInt(slot, x)
		}
	case TypeString:
		if x, ok := from.GetString(slot); ok {
			to.SetString(slot, x)
		}
	default:
		if x, ok := from.GetBool(slot); ok {
			to.SetBool(slot, x)
		}
	}
}

func dumpValues(s *Schema, v *Values) string {
	var parts []string
	for slot := range s.Len() {
		name := s.Field(slot).Name
		switch s.Field(slot).Type {
		case TypeInt:
			if x, ok := v.GetInt(slot); ok {
				parts = append(parts, name+"="+strconv.FormatInt(x, 10))
			}
		case TypeString:
			if x, ok := v.GetString(slot); ok {
				parts = append(parts, name+"="+quote(x))
			}
		default:
			if x, ok := v.GetBool(slot); ok {
				parts = append(parts, name+"="+strconv.FormatBool(x))
			}
		}
	}
	return strings.Join(parts, " ")
}

// FuzzCompile 把任意字符串交给 Compile：不能 panic、不能卡住；编译出来的程序求值也不能 panic。
func FuzzCompile(f *testing.F) {
	for _, seed := range []string{
		"i.a > 5 && !b.f",
		`s.a in ["x", "y"] || i.b not in [1, -2, 3]`,
		"-9223372036854775808 < i.a",
		"i.a / i.zero > 0",
		"((((((((b.t))))))))",
		"!!!!!!!!b.t",
		"--------i.a > 0",
		`"a\"b\\c\n" == s.a`,
		"i.a < i.b < 3",
		"i.a in [",
		"not in",
		"1_000 * i.a % 7 >= -i.b",
		"b.t == (i.a > 3) != b.f",
		"",
		"\xff",
		"m.bool || m.int / 0 > 1",
	} {
		f.Add(seed)
	}
	s, v := testSchema(f)
	f.Fuzz(func(t *testing.T, src string) {
		p, err := Compile(src, s)
		if err != nil {
			var ce *Error
			if !errors.As(err, &ce) {
				t.Fatalf("error %v is %T, want *Error", err, err)
			}
			if ce.Pos < 0 || ce.Pos > max(len(src), MaxSourceLen) {
				t.Fatalf("error position %d out of range for %d bytes", ce.Pos, len(src))
			}
			return
		}
		if !slices.IsSorted(p.Deps()) {
			t.Fatalf("Deps not sorted: %v", p.Deps())
		}
		got, err := p.Eval(v)
		if err != nil && got {
			t.Fatalf("Eval returned true with error %v", err)
		}
		if err != nil && classOf(err) < 0 {
			t.Fatalf("Eval returned an unclassified error %v", err)
		}
		_, _ = p.Eval(NewValues(s))
	})
}
