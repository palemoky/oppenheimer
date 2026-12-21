// Package expr 是风控规则的条件表达式：规则集加载时编译一次，每个请求上求值一次。
//
// 一次决策要过几十条规则、总预算几百微秒，所以表达式在加载时做完所有能做的事：
// 特征名在编译时按 Schema 解析成槽位号，类型在编译时检查，常量子表达式在编译时折叠，
// 最后编成一棵按类型分开的闭包树。求值时只剩按槽位取值和算术，不分配内存、不做类型断言。
//
// 编译时就拒绝未知特征和类型错误，是热加载规则安全的前提：写错的规则在加载时报错、
// 整个规则集不生效，而不是上线后在请求里报错或者悄悄算出 false。
//
// 语言只有 int（int64）、string、bool 三种类型，没有隐式转换。运算符从低到高：
// ||；&&；== != in、not in；< <= > >=；+ -；* / %；一元 ! -。比较运算不能连写（a < b < c 是编译错误）。
// 整数运算溢出、除以零是求值错误（ErrEval），不会回绕成一个错的数，也不会 panic。
package expr

import (
	"errors"
	"fmt"
	"strings"
)

// Type 是表达式和特征的类型。
type Type uint8

const (
	// TypeInt 是 64 位有符号整数。金额按分、计数按个，都是整数，语言里没有浮点。
	TypeInt Type = iota + 1
	// TypeString 是字符串，只能比较相等和查列表。
	TypeString
	// TypeBool 是布尔值，整个表达式的类型必须是它。
	TypeBool
)

func (t Type) String() string {
	switch t {
	case TypeInt:
		return "int"
	case TypeString:
		return "string"
	case TypeBool:
		return "bool"
	default:
		return fmt.Sprintf("Type(%d)", uint8(t))
	}
}

// 限制都是为了让一条写坏的（或者恶意的）规则不能拖垮加载它的进程：
// 源码长度限住编译的开销，嵌套深度限住递归的栈，列表长度限住单条规则的内存。
const (
	// MaxSourceLen 是源码的最大字节数。
	MaxSourceLen = 4096
	// MaxDepth 是括号和一元运算的最大嵌套层数。
	MaxDepth = 64
	// MaxListLen 是 in 列表的最大元素数。
	MaxListLen = 1024
)

var (
	// ErrMissing 表示求值时读到了一个没有设置的特征。错误信息里带特征名。
	// 调用方通常先用 Deps 和 Has 判断，缺特征的规则直接跳过；这里兜底，保证不会拿零值算出一个错的结论。
	ErrMissing = errors.New("expr: missing feature")
	// ErrEval 表示求值时的算术错误：除以零、整数溢出。错误信息里带出错的位置。
	ErrEval = errors.New("expr: evaluation error")
)

// errSchemaMismatch 是拿另一个 Schema 的 Values 去求值。这是调用方的编程错误，
// 但槽位号在两个 Schema 之间没有意义，继续算只会越界或者读错特征，所以报错而不是 panic。
var errSchemaMismatch = errors.New("expr: values belong to a different schema")

// Error 是编译错误，Pos 是源码里的字节偏移，调用方可以用它在规则编辑界面上标出位置。
type Error struct {
	Pos int
	Msg string
}

func (e *Error) Error() string {
	return fmt.Sprintf("expr: %d: %s", e.Pos, e.Msg)
}

func errorf(pos int, format string, args ...any) *Error {
	return &Error{Pos: pos, Msg: fmt.Sprintf(format, args...)}
}

// Field 是 Schema 里的一个特征。
type Field struct {
	Name string
	Type Type
}

// Schema 是一组特征的名字、类型和槽位号，创建之后不再改变。
// 槽位号就是特征在 NewSchema 参数里的下标，编译好的规则和 Values 都按槽位号存取，不再查名字。
type Schema struct {
	fields []Field
	index  map[string]int
}

// NewSchema 创建 Schema。名字重复、不合法，或者类型不认识，都返回错误。
func NewSchema(fields []Field) (*Schema, error) {
	s := &Schema{
		fields: make([]Field, len(fields)),
		index:  make(map[string]int, len(fields)),
	}
	copy(s.fields, fields)
	for i, f := range fields {
		if !validName(f.Name) {
			return nil, fmt.Errorf("expr: invalid feature name %q", f.Name)
		}
		if f.Type < TypeInt || f.Type > TypeBool {
			return nil, fmt.Errorf("expr: feature %q has invalid type %v", f.Name, f.Type)
		}
		if _, dup := s.index[f.Name]; dup {
			return nil, fmt.Errorf("expr: duplicate feature %q", f.Name)
		}
		s.index[f.Name] = i
	}
	return s, nil
}

// validName 检查特征名：小写字母、数字、下划线组成的段，用点连起来，每段不以数字开头。
// 单独一段的关键字（in、not、true、false）不能做特征名，否则词法分析分不清；带点的可以，比如 user.in。
func validName(name string) bool {
	if isKeyword(name) {
		return false
	}
	for seg := range strings.SplitSeq(name, ".") {
		if seg == "" || isDigit(seg[0]) {
			return false
		}
		for i := range len(seg) {
			if !isIdentByte(seg[i]) {
				return false
			}
		}
	}
	return true
}

// Lookup 按名字查特征的槽位号和类型。
func (s *Schema) Lookup(name string) (slot int, t Type, ok bool) {
	slot, ok = s.index[name]
	if !ok {
		return 0, 0, false
	}
	return slot, s.fields[slot].Type, true
}

// Len 是特征的个数，槽位号的范围是 [0, Len)。
func (s *Schema) Len() int { return len(s.fields) }

// Field 返回一个槽位的特征。
func (s *Schema) Field(slot int) Field { return s.fields[slot] }

// Values 是一个请求的特征向量。不能并发使用；调用方放进池子复用，复用前 Reset。
//
// 三种类型各一个按槽位下标的数组，加一个“设置过没有”的位图。数组按全部槽位分配，
// 有一半空着，但换来的是求值时一次下标取值，不用再映射一次。
type Values struct {
	schema *Schema
	set    []uint64
	ints   []int64
	strs   []string
	bools  []bool
}

// NewValues 为一个 Schema 分配特征向量，所有槽位都是未设置。
func NewValues(s *Schema) *Values {
	n := s.Len()
	return &Values{
		schema: s,
		set:    make([]uint64, (n+63)/64),
		ints:   make([]int64, n),
		strs:   make([]string, n),
		bools:  make([]bool, n),
	}
}

// Schema 返回这个特征向量所属的 Schema。
func (v *Values) Schema() *Schema { return v.schema }

// Reset 把所有槽位恢复成未设置。字符串一起清掉，免得池子里的 Values 拖住上一个请求的字符串。
func (v *Values) Reset() {
	clear(v.set)
	clear(v.strs)
}

func (v *Values) has(slot int) bool {
	return v.set[slot>>6]&(1<<(uint(slot)&63)) != 0
}

func (v *Values) mark(slot int, t Type) {
	if got := v.schema.fields[slot].Type; got != t {
		panic(fmt.Sprintf("expr: feature %q is %v, not %v", v.schema.fields[slot].Name, got, t))
	}
	v.set[slot>>6] |= 1 << (uint(slot) & 63)
}

// SetInt 设置一个 int 特征。槽位越界或者类型不对会 panic：那是调用方的编程错误，不是数据问题。
func (v *Values) SetInt(slot int, x int64) {
	v.mark(slot, TypeInt)
	v.ints[slot] = x
}

// SetString 设置一个 string 特征。槽位越界或者类型不对会 panic。
func (v *Values) SetString(slot int, x string) {
	v.mark(slot, TypeString)
	v.strs[slot] = x
}

// SetBool 设置一个 bool 特征。槽位越界或者类型不对会 panic。
func (v *Values) SetBool(slot int, x bool) {
	v.mark(slot, TypeBool)
	v.bools[slot] = x
}

// Has 报告一个槽位设置过没有。
func (v *Values) Has(slot int) bool { return v.has(slot) }

// GetInt 读一个 int 特征，ok 表示设置过。用于把命中时的特征快照写进日志。
func (v *Values) GetInt(slot int) (x int64, ok bool) {
	return v.ints[slot], v.has(slot)
}

// GetString 读一个 string 特征，ok 表示设置过。
func (v *Values) GetString(slot int) (x string, ok bool) {
	return v.strs[slot], v.has(slot)
}

// GetBool 读一个 bool 特征，ok 表示设置过。
func (v *Values) GetBool(slot int) (x, ok bool) {
	return v.bools[slot], v.has(slot)
}
