package expr

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// testSchema 是表驱动用例的特征。m. 开头的三个永远不设置，用来测缺特征。
func testSchema(t testing.TB) (*Schema, *Values) {
	t.Helper()
	s, err := NewSchema([]Field{
		{"i.a", TypeInt},
		{"i.b", TypeInt},
		{"i.max", TypeInt},
		{"i.min", TypeInt},
		{"i.zero", TypeInt},
		{"i.one", TypeInt},
		{"i.neg1", TypeInt},
		{"s.a", TypeString},
		{"s.b", TypeString},
		{"s.empty", TypeString},
		{"b.t", TypeBool},
		{"b.f", TypeBool},
		{"m.int", TypeInt},
		{"m.str", TypeString},
		{"m.bool", TypeBool},
		{"user.in", TypeInt},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s, testValues(s)
}

func testValues(s *Schema) *Values {
	v := NewValues(s)
	setInt := func(name string, x int64) {
		slot, _, _ := s.Lookup(name)
		v.SetInt(slot, x)
	}
	setInt("i.a", 7)
	setInt("i.b", -3)
	setInt("i.max", math.MaxInt64)
	setInt("i.min", math.MinInt64)
	setInt("i.zero", 0)
	setInt("i.one", 1)
	setInt("i.neg1", -1)
	setInt("user.in", 4)
	for name, x := range map[string]string{"s.a": "foo", "s.b": "bar", "s.empty": ""} {
		slot, _, _ := s.Lookup(name)
		v.SetString(slot, x)
	}
	slot, _, _ := s.Lookup("b.t")
	v.SetBool(slot, true)
	slot, _, _ = s.Lookup("b.f")
	v.SetBool(slot, false)
	return v
}

func TestEval(t *testing.T) {
	s, v := testSchema(t)
	tests := []struct {
		src  string
		want bool
		err  error
	}{
		// 字面量和特征
		{"true", true, nil},
		{"false", false, nil},
		{"b.t", true, nil},
		{"b.f", false, nil},
		{"user.in == 4", true, nil},
		{"10_000 == 10000", true, nil},
		{"1_2_3 == 123", true, nil},
		{"0 == 0", true, nil},
		{`s.a == "foo"`, true, nil},
		{`"a\"b\\c\nd\te" != ""`, true, nil},
		{`s.empty == ""`, true, nil},

		// 算术
		{"i.a + i.b == 4", true, nil},
		{"i.a - i.b == 10", true, nil},
		{"i.a * i.b == -21", true, nil},
		{"i.a / 2 == 3", true, nil},
		{"-i.a / 2 == -3", true, nil}, // 向零截断
		{"i.a % 3 == 1", true, nil},
		{"-i.a % 3 == -1", true, nil}, // 余数和被除数同号
		{"i.a % -3 == 1", true, nil},
		{"-i.a == -7", true, nil},
		{"- -i.a == 7", true, nil},
		{"--i.a == 7", true, nil},
		{"i.min % i.neg1 == 0", true, nil},

		// 比较
		{"i.a < 8", true, nil},
		{"i.a < 7", false, nil},
		{"i.a <= 7", true, nil},
		{"i.a > 7", false, nil},
		{"i.a >= 7", true, nil},
		{"8 > i.a", true, nil}, // 常量在左边
		{"7 >= i.a", true, nil},
		{"i.a == i.a", true, nil},
		{"i.a != i.b", true, nil},
		{"i.a + 1 > i.b * 2", true, nil},
		{"s.a == s.b", false, nil},
		{`"foo" == s.a`, true, nil},
		{"s.a != s.b", true, nil},
		{"b.t == b.f", false, nil},
		{"b.t != b.f", true, nil},
		{"b.t == true", true, nil},

		// 逻辑
		{"b.t && b.t", true, nil},
		{"b.t && b.f", false, nil},
		{"b.f || b.t", true, nil},
		{"b.f || b.f", false, nil},
		{"!b.f", true, nil},
		{"!!b.t", true, nil},
		{"!(i.a > 3)", false, nil},
		{"b.f || b.f || b.f || b.t", true, nil},
		{"b.t && b.t && b.t && b.f", false, nil},

		// 优先级和结合性
		{"1 + 2 * 3 == 7", true, nil},
		{"(1 + 2) * 3 == 9", true, nil},
		{"10 - 3 - 2 == 5", true, nil}, // 左结合
		{"100 / 10 / 5 == 2", true, nil},
		{"2 * 3 % 4 == 2", true, nil},
		{"-2 * 3 == -6", true, nil},
		{"b.t || b.f && b.f", true, nil}, // && 比 || 紧
		{"(b.t || b.f) && b.f", false, nil},
		{"i.a < 8 == true", true, nil}, // < 比 == 紧
		{"i.a > 1 == i.b > 1", false, nil},
		{"!b.t || b.t", true, nil}, // ! 比 || 紧
		{"!b.f && b.f", false, nil},
		{"i.a + 1 in [8, 9]", true, nil}, // + 比 in 紧
		{"i.a in [7] && b.f", false, nil},
		{"-i.a in [-7]", true, nil},

		// in
		{"i.a in [1, 7, 9]", true, nil},
		{"i.a in [1, 2]", false, nil},
		{"i.a not in [1, 2]", true, nil},
		{"i.a not in [7]", false, nil},
		{"i.b in [-3]", true, nil},
		{"i.min in [-9223372036854775808]", true, nil},
		{`s.a in ["bar", "foo"]`, true, nil},
		{`s.a not in ["bar", "foo"]`, false, nil},
		{`s.a in ["x"]`, false, nil},
		{"i.a in [" + intList(1, 100) + "]", true, nil},
		{"i.a in [" + intList(8, 100) + "]", false, nil},
		{"i.a not in [" + intList(8, 100) + "]", true, nil},
		{"i.a in [" + intList(1, 9) + "]", true, nil}, // 刚过线性查找的阈值
		{`s.a in [` + strList(200) + `, "foo"]`, true, nil},
		{`s.a not in [` + strList(200) + `]`, true, nil},

		// 边界
		{"i.max == 9223372036854775807", true, nil},
		{"i.min == -9223372036854775808", true, nil},
		{"i.max + 0 == i.max", true, nil},
		{"i.max - 1 + 1 == i.max", true, nil},
		{"i.min + 1 - 1 == i.min", true, nil},
		{"i.max * -1 == -i.max", true, nil},
		{"i.min / 1 == i.min", true, nil},
		{"i.min * 1 == i.min", true, nil},
		{"i.min + i.max == -1", true, nil},

		// 运行时错误
		{"i.a / i.zero == 0", false, ErrEval},
		{"i.a % i.zero == 0", false, ErrEval},
		{"i.max + 1 > 0", false, ErrEval},
		{"i.max + i.one > 0", false, ErrEval},
		{"i.min - 1 < 0", false, ErrEval},
		{"i.max * 2 > 0", false, ErrEval},
		{"i.min * i.neg1 > 0", false, ErrEval},
		{"i.neg1 * i.min > 0", false, ErrEval},
		{"-i.min > 0", false, ErrEval},
		{"i.min / i.neg1 > 0", false, ErrEval},
		{"i.min / -1 > 0", false, ErrEval},
		{"(i.max + 1) / i.zero > 0", false, ErrEval},

		// 缺特征
		{"m.int > 0", false, ErrMissing},
		{"0 < m.int", false, ErrMissing},
		{"m.int + 1 > 0", false, ErrMissing},
		{"m.bool", false, ErrMissing},
		{"!m.bool", false, ErrMissing},
		{`m.str == "x"`, false, ErrMissing},
		{`m.str in ["x"]`, false, ErrMissing},
		{"m.int in [" + intList(1, 20) + "]", false, ErrMissing},
		{"b.t && m.bool", false, ErrMissing},
		{"b.f || m.bool", false, ErrMissing},
		{"m.bool == b.t", false, ErrMissing},
		{"b.t == m.bool", false, ErrMissing},
		{"m.bool && false", false, ErrMissing}, // 常量 false 前面的操作数照样要求值
		{"m.bool || true", false, ErrMissing},
		// 从左到右，先遇到的错先报
		{"m.int / i.zero > 0", false, ErrMissing},
		{"i.a / i.zero > m.int", false, ErrEval},

		// 短路：没走到的一边缺特征或者会出错，都不影响结果
		{"b.f && m.bool", false, nil},
		{"b.t || m.bool", true, nil},
		{"b.f && i.a / i.zero > 0", false, nil},
		{"b.t || i.max + 1 > 0", true, nil},
		{"b.f && m.bool && m.int > 0", false, nil},
		{"b.f || b.f || b.t || m.bool", true, nil},
		{"(b.f && m.bool) || b.t", true, nil},
		{"false && m.bool", false, nil},
		{"true || m.bool", true, nil},
		{"true && b.t", true, nil},
		{"false || b.f", false, nil},
	}
	for _, tt := range tests {
		t.Run(tt.src[:min(len(tt.src), 60)], func(t *testing.T) {
			p, err := Compile(tt.src, s)
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			got, err := p.Eval(v)
			if tt.err != nil {
				if !errors.Is(err, tt.err) {
					t.Fatalf("Eval = %v, %v; want error %v", got, err, tt.err)
				}
				if got {
					t.Fatalf("Eval returned true along with error %v", err)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("Eval = %v, %v; want %v", got, err, tt.want)
			}
		})
	}
}

func intList(from, n int) string {
	var b strings.Builder
	for i := range n {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(strconv.Itoa(from + i))
	}
	return b.String()
}

func strList(n int) string {
	var b strings.Builder
	for i := range n {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(strconv.Quote("v" + strconv.Itoa(i)))
	}
	return b.String()
}

func TestEvalErrorMessages(t *testing.T) {
	s, v := testSchema(t)
	tests := []struct{ src, want string }{
		{"m.int > 0", `expr: missing feature "m.int"`},
		{"i.a / i.zero > 0", "expr: evaluation error: 4: division by zero"},
		{"i.max + 1 > 0", "expr: evaluation error: 6: integer overflow"},
		{"-i.min > 0", "expr: evaluation error: 0: integer overflow"},
	}
	for _, tt := range tests {
		p, err := Compile(tt.src, s)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Eval(v); err == nil || err.Error() != tt.want {
			t.Errorf("%s: error %v, want %q", tt.src, err, tt.want)
		}
	}
}

func TestCompileErrors(t *testing.T) {
	s, _ := testSchema(t)
	deep := func(open, x, closing string, n int) string {
		return strings.Repeat(open, n) + x + strings.Repeat(closing, n)
	}
	tests := []struct {
		src string
		pos int
		msg string
	}{
		// 词法
		{"", 0, "empty expression"},
		{"   ", 0, "empty expression"},
		{"i.a > 1_", 7, "'_' must separate digits"},
		{"i.a > 1__0", 7, "'_' must separate digits"},
		{"i.a > 007", 6, "leading zeros"},
		{"i.a > 12abc", 8, "invalid character"},
		{"i.a > 9223372036854775808", 6, "out of range"},
		{"i.a > 99999999999999999999999", 6, "out of range"},
		{"i.a > --9223372036854775808", 6, "integer overflow"},
		{`s.a == "abc`, 7, "unterminated string"},
		{`s.a == "abc\`, 7, "unterminated string"},
		{`s.a == "a\x"`, 9, `unknown escape \x`},
		{"s.a == \"a\nb\"", 9, "control character"},
		{"s.a == 'x'", 7, "double quotes"},
		{"i.a = 1", 4, "did you mean '=='"},
		{"b.t & b.f", 4, "did you mean '&&'"},
		{"b.t | b.f", 4, "did you mean '||'"},
		{"User.x", 0, "lowercase"},
		{"user.X", 5, "lowercase"},
		{"user.1x > 0", 5, "segment must start"},
		{"user. > 0", 5, "segment must start"},
		{"i.a > 1 # x", 8, "unexpected character"},
		{"i.a > 1 \xff", 8, "invalid UTF-8"},

		// 语法
		{"i.a >", 5, "unexpected end"},
		{"(b.t", 0, "unclosed '('"},
		{"b.t)", 3, `unexpected ")"`},
		{"b.t b.f", 4, `unexpected feature "b.f"`},
		{"i.a > 1 2", 8, "unexpected integer literal"},
		{"not b.t", 0, "use '!'"},
		{"i.a not 1", 4, "use '!'"},
		{"i.a in 1", 7, "must be followed by a list"},
		{"i.a in []", 8, "empty list"},
		{"i.a in [1,]", 10, "list elements must be literals"},
		{"i.a in [1 2]", 10, "expected ',' or ']'"},
		{"i.a in [i.b]", 8, "list elements must be literals"},
		{"i.a in [1", 9, "expected ',' or ']'"},
		{`i.a in [1, "x"]`, 11, "must be a int literal"},
		{`s.a in ["x", 1]`, 13, "must be a string literal"},
		{"i.a in [9223372036854775808]", 8, "out of range"},
		{"i.a in [" + strings.Repeat("1,", MaxListLen) + "1]", 8 + 2*MaxListLen, "list longer than 1024"},

		// 比较不能连写
		{"i.a < i.b < 3", 10, "< cannot follow <"},
		{"i.a == 1 == b.t", 9, "== cannot follow =="},
		{"b.t == b.f != b.t", 11, "!= cannot follow =="},
		{"i.a in [1] == b.t", 11, "== cannot follow in"},
		{"b.t == i.a not in [1]", 11, ""}, // == 的右边先吃掉 i.a，再遇到 not in：两种报法都行，只要报错

		// 名字
		{"user.foo > 0", 0, `unknown feature "user.foo"`},
		{"b.t && x", 7, `unknown feature "x"`},

		// 类型
		{"i.a", 0, "expression has type int, want bool"},
		{`"x"`, 0, "expression has type string, want bool"},
		{"i.a + s.a > 0", 4, "operator + needs int operands, got int and string"},
		{"b.t + 1 > 0", 4, "operator + needs int operands"},
		{`s.a < "b"`, 4, "operator < needs int operands"},
		{"b.t < b.f", 4, "operator < needs int operands"},
		{"i.a == s.a", 4, "same type, got int and string"},
		{"i.a == b.t", 4, "same type"},
		{"i.a && b.t", 4, "operator && needs bool operands"},
		{"b.t || 1", 4, "operator || needs bool operands"},
		{"!i.a", 0, "operator ! needs bool, got int"},
		{"-b.t", 0, "operator - needs int, got bool"},
		{`-"x" == 1`, 0, "operator - needs int, got string"},
		{"b.t in [1]", 4, "in needs an int or string on the left, got bool"},
		{"i.a in [1] in [1]", 11, ""},

		// 常量折叠出的运行时错误是编译错误
		{"1 / 0 == 0", 2, "constant expression: division by zero"},
		{"1 % 0 == 0", 2, "constant expression: division by zero"},
		{"9223372036854775807 + 1 > 0", 20, "constant expression: integer overflow"},
		{"-9223372036854775808 - 1 < 0", 21, "constant expression: integer overflow"},
		{"-9223372036854775808 / -1 < 0", 21, "constant expression: integer overflow"},
		{"-(-9223372036854775808) > 0", 0, "constant expression: integer overflow"},
		{"4611686018427387904 * 2 > 0", 20, "constant expression: integer overflow"},
		{"false && 1 / 0 == 0", 11, "division by zero"}, // 常量子表达式不看它在不在短路的那一边
		{"b.t || i.a / (2 - 2) > 0", 11, "division by constant zero"},
		{"i.a % 0 == 0", 4, "division by constant zero"},

		// 限制
		{strings.Repeat(" ", MaxSourceLen-3) + "b.t1", MaxSourceLen, "longer than 4096 bytes"},
		{deep("(", "b.t", ")", MaxDepth+1), MaxDepth, "nested too deeply"},
		{strings.Repeat("!", MaxDepth+1) + "b.t", MaxDepth, "nested too deeply"},
		{strings.Repeat("-", MaxDepth+1) + "i.a > 0", MaxDepth, "nested too deeply"},
		{strings.Repeat("(!", MaxDepth) + "b.t" + strings.Repeat(")", MaxDepth), MaxDepth, "nested too deeply"},
		{deep("(", "b.t", ")", 100000), MaxDepth, "longer than"},
	}
	for _, tt := range tests {
		name := tt.src[:min(len(tt.src), 50)]
		t.Run(name, func(t *testing.T) {
			p, err := Compile(tt.src, s)
			if err == nil {
				t.Fatalf("Compile succeeded: %v", p.Source())
			}
			var ce *Error
			if !errors.As(err, &ce) {
				t.Fatalf("error %v is %T, want *Error", err, err)
			}
			if tt.msg == "" {
				return
			}
			if strings.Contains(tt.msg, "longer than 4096") || tt.msg == "longer than" {
				if ce.Pos != MaxSourceLen {
					t.Errorf("pos %d, want %d", ce.Pos, MaxSourceLen)
				}
				return
			}
			if !strings.Contains(ce.Msg, tt.msg) {
				t.Errorf("message %q, want it to contain %q", ce.Msg, tt.msg)
			}
			if ce.Pos != tt.pos && !strings.Contains(tt.msg, "nested too deeply") {
				t.Errorf("pos %d, want %d (%v)", ce.Pos, tt.pos, err)
			}
			if !strings.HasPrefix(err.Error(), "expr: "+strconv.Itoa(ce.Pos)+": ") {
				t.Errorf("Error() = %q, want the expr: <pos>: prefix", err.Error())
			}
		})
	}
}

func TestLimitsAccepted(t *testing.T) {
	s, v := testSchema(t)
	ok := []string{
		strings.Repeat("(", MaxDepth) + "b.t" + strings.Repeat(")", MaxDepth),
		strings.Repeat("!", MaxDepth) + "b.t",
		strings.Repeat("-", MaxDepth) + "i.a > 0",
		"i.a in [" + strings.Repeat("1,", MaxListLen-1) + "1]", // 4096 字节装不下 1024 个不同的数，只能重复

		strings.Repeat(" ", MaxSourceLen-3) + "b.t",
		// 左结合的长链不加深递归，不受嵌套层数限制。
		strings.Repeat("b.f || ", 500) + "b.t",
		"i.a" + strings.Repeat(" + 1", 500) + " > 0",
	}
	for _, src := range ok {
		p, err := Compile(src, s)
		if err != nil {
			t.Errorf("%.40s…: %v", src, err)
			continue
		}
		if _, err := p.Eval(v); err != nil {
			t.Errorf("%.40s…: Eval: %v", src, err)
		}
	}
}

func TestFolding(t *testing.T) {
	s, _ := testSchema(t)
	tests := []struct {
		src  string
		deps []string
	}{
		{"1 + 2 * 3 == 7", nil},
		{"false && b.t", nil},
		{"true || m.bool", nil},
		{"b.f && false && m.bool", []string{"b.f"}}, // false 后面的截掉，前面的留着
		{"m.bool || true || b.t", []string{"m.bool"}},
		{"true && b.t", []string{"b.t"}},
		{"i.a > 0 && i.a < 10 || i.b in [1, 2]", []string{"i.a", "i.b"}},
		{`"x" in ["x", "y"] || b.t`, nil},
		{"-9223372036854775808 < 0", nil},
	}
	for _, tt := range tests {
		p, err := Compile(tt.src, s)
		if err != nil {
			t.Fatalf("%s: %v", tt.src, err)
		}
		var names []string
		for _, slot := range p.Deps() {
			names = append(names, s.Field(slot).Name)
		}
		if strings.Join(names, ",") != strings.Join(tt.deps, ",") {
			t.Errorf("%s: deps %v, want %v", tt.src, names, tt.deps)
		}
		if p.Source() != tt.src {
			t.Errorf("Source() = %q", p.Source())
		}
	}
}

func TestSchema(t *testing.T) {
	bad := [][]Field{
		{{"a", TypeInt}, {"a", TypeBool}},
		{{"A", TypeInt}},
		{{"a.", TypeInt}},
		{{".a", TypeInt}},
		{{"a..b", TypeInt}},
		{{"1a", TypeInt}},
		{{"a.1b", TypeInt}},
		{{"a-b", TypeInt}},
		{{"", TypeInt}},
		{{"in", TypeInt}},
		{{"not", TypeBool}},
		{{"true", TypeBool}},
		{{"a", 0}},
		{{"a", 9}},
	}
	for _, fields := range bad {
		if _, err := NewSchema(fields); err == nil {
			t.Errorf("NewSchema(%v) succeeded", fields)
		}
	}
	s, err := NewSchema([]Field{{"a", TypeInt}, {"_x.y_1.z", TypeString}, {"user.in", TypeBool}})
	if err != nil {
		t.Fatal(err)
	}
	if s.Len() != 3 || s.Field(1).Name != "_x.y_1.z" {
		t.Fatalf("Len %d, Field(1) %v", s.Len(), s.Field(1))
	}
	if slot, typ, ok := s.Lookup("user.in"); !ok || slot != 2 || typ != TypeBool {
		t.Fatalf("Lookup = %d %v %v", slot, typ, ok)
	}
	if _, _, ok := s.Lookup("nope"); ok {
		t.Fatal("Lookup found an unknown name")
	}
	for typ, want := range map[Type]string{TypeInt: "int", TypeString: "string", TypeBool: "bool", 7: "Type(7)"} {
		if typ.String() != want {
			t.Errorf("%d.String() = %q", typ, typ.String())
		}
	}
}

func TestValues(t *testing.T) {
	fields := make([]Field, 70) // 跨过一个位图字
	for i := range fields {
		fields[i] = Field{"f" + strconv.Itoa(i), []Type{TypeInt, TypeString, TypeBool}[i%3]}
	}
	s, err := NewSchema(fields)
	if err != nil {
		t.Fatal(err)
	}
	v := NewValues(s)
	if v.Schema() != s {
		t.Fatal("Schema()")
	}
	v.SetInt(66, 5)
	v.SetString(67, "x")
	v.SetBool(68, true)
	if x, ok := v.GetInt(66); !ok || x != 5 {
		t.Errorf("GetInt = %v %v", x, ok)
	}
	if x, ok := v.GetString(67); !ok || x != "x" {
		t.Errorf("GetString = %v %v", x, ok)
	}
	if x, ok := v.GetBool(68); !ok || !x {
		t.Errorf("GetBool = %v %v", x, ok)
	}
	if v.Has(0) || v.Has(65) || !v.Has(66) {
		t.Error("Has")
	}
	v.Reset()
	for i := range s.Len() {
		if v.Has(i) {
			t.Errorf("slot %d still set after Reset", i)
		}
	}
	mustPanic := func(name string, f func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s did not panic", name)
			}
		}()
		f()
	}
	mustPanic("wrong type", func() { v.SetString(0, "x") })
	mustPanic("out of range", func() { v.SetInt(70, 1) })
}

func TestSchemaMismatch(t *testing.T) {
	s, _ := testSchema(t)
	other, _ := testSchema(t)
	p, err := Compile("b.t", s)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Eval(NewValues(other)); err == nil {
		t.Fatal("Eval with values of another schema succeeded")
	}
}

func TestConcurrentEval(t *testing.T) {
	s, _ := testSchema(t)
	p, err := Compile("i.a > 5 && s.a in ["+strList(20)+`, "foo"] || m.bool`, s)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			v := testValues(s)
			for range 1000 {
				if got, err := p.Eval(v); err != nil || !got {
					t.Errorf("Eval = %v, %v", got, err)
					return
				}
			}
		})
	}
	wg.Wait()
}

func TestEvalAllocs(t *testing.T) {
	s, v := testSchema(t)
	srcs := []string{
		`i.a * 100 > 500 && s.a in ["x", "foo"] && !b.f || i.b in [` + intList(0, 50) + `]`,
		"m.int > 0",        // ErrMissing 的路径
		"i.a / i.zero > 0", // ErrEval 的路径
	}
	for _, src := range srcs {
		p, err := Compile(src, s)
		if err != nil {
			t.Fatal(err)
		}
		if n := testing.AllocsPerRun(1000, func() { _, _ = p.Eval(v) }); n != 0 {
			t.Errorf("%s: %v allocs per Eval, want 0", src, n)
		}
	}
}
