package expr

import (
	"math"
	"strings"
	"unicode/utf8"
)

type tokKind uint8

const (
	tokEOF tokKind = iota
	tokInt
	tokString
	tokIdent
	tokTrue
	tokFalse
	tokIn
	tokNot
	tokOr     // ||
	tokAnd    // &&
	tokEq     // ==
	tokNe     // !=
	tokLt     // <
	tokLe     // <=
	tokGt     // >
	tokGe     // >=
	tokAdd    // +
	tokSub    // -
	tokMul    // *
	tokDiv    // /
	tokMod    // %
	tokBang   // !
	tokLParen // (
	tokRParen // )
	tokLBrack // [
	tokRBrack // ]
	tokComma  // ,
)

var tokNames = [...]string{
	tokEOF: "end of expression", tokInt: "integer", tokString: "string", tokIdent: "identifier",
	tokTrue: "true", tokFalse: "false", tokIn: "in", tokNot: "not",
	tokOr: "||", tokAnd: "&&", tokEq: "==", tokNe: "!=", tokLt: "<", tokLe: "<=", tokGt: ">", tokGe: ">=",
	tokAdd: "+", tokSub: "-", tokMul: "*", tokDiv: "/", tokMod: "%", tokBang: "!",
	tokLParen: "(", tokRParen: ")", tokLBrack: "[", tokRBrack: "]", tokComma: ",",
}

func (k tokKind) String() string { return tokNames[k] }

type token struct {
	kind tokKind
	pos  int
	// text 是标识符的名字或字符串字面量解码后的值。
	text string
	// num 是整数字面量的值。用 uint64 存，是为了 -9223372036854775808 能写出来：
	// 字面量本身 2^63 超出 int64，只有紧跟在一元负号后面才合法，由语法分析判断。
	num uint64
}

func isDigit(c byte) bool      { return '0' <= c && c <= '9' }
func isIdentStart(c byte) bool { return 'a' <= c && c <= 'z' || c == '_' }
func isIdentByte(c byte) bool  { return isIdentStart(c) || isDigit(c) }

func isKeyword(s string) bool {
	switch s {
	case "true", "false", "in", "not":
		return true
	}
	return false
}

// lex 一次把源码切成记号。源码最长 4096 字节，记号数有上限，一次切完让语法分析可以随意向前看。
func lex(src string) ([]token, error) {
	if !utf8.ValidString(src) {
		for i, r := range src {
			if r == utf8.RuneError {
				return nil, errorf(i, "invalid UTF-8")
			}
		}
	}
	var toks []token
	i := 0
	for {
		for i < len(src) && (src[i] == ' ' || src[i] == '\t' || src[i] == '\n' || src[i] == '\r') {
			i++
		}
		if i >= len(src) {
			return append(toks, token{kind: tokEOF, pos: i}), nil
		}
		start := i
		c := src[i]
		switch {
		case isDigit(c):
			n, end, err := lexInt(src, i)
			if err != nil {
				return nil, err
			}
			toks = append(toks, token{kind: tokInt, pos: start, num: n})
			i = end
		case isIdentStart(c):
			end, err := lexIdent(src, i)
			if err != nil {
				return nil, err
			}
			name := src[start:end]
			kind := tokIdent
			switch name {
			case "true":
				kind = tokTrue
			case "false":
				kind = tokFalse
			case "in":
				kind = tokIn
			case "not":
				kind = tokNot
			}
			toks = append(toks, token{kind: kind, pos: start, text: name})
			i = end
		case c == '"':
			s, end, err := lexString(src, i)
			if err != nil {
				return nil, err
			}
			toks = append(toks, token{kind: tokString, pos: start, text: s})
			i = end
		default:
			kind, n, err := lexOp(src, i)
			if err != nil {
				return nil, err
			}
			toks = append(toks, token{kind: kind, pos: start})
			i += n
		}
	}
}

// lexInt 读十进制整数。下划线只能夹在两个数字之间（10_000），多位数不能以 0 开头：
// 写 0755 的人多半以为是八进制，与其按十进制悄悄算成 755，不如直接报错。
func lexInt(src string, i int) (uint64, int, error) {
	start := i
	var n uint64
	overflow := false
	for i < len(src) && (isDigit(src[i]) || src[i] == '_') {
		if src[i] == '_' {
			if !isDigit(src[i-1]) || i+1 >= len(src) || !isDigit(src[i+1]) {
				return 0, 0, errorf(i, "'_' must separate digits")
			}
			i++
			continue
		}
		d := uint64(src[i] - '0')
		if n > (math.MaxUint64-d)/10 {
			overflow = true
		} else {
			n = n*10 + d
		}
		i++
	}
	if i < len(src) && (isIdentStart(src[i]) || src[i] == '.') {
		return 0, 0, errorf(i, "invalid character %q in number", src[i])
	}
	if src[start] == '0' && i-start > 1 {
		return 0, 0, errorf(start, "integer literal must not have leading zeros")
	}
	if overflow || n > 1<<63 {
		return 0, 0, errorf(start, "integer literal %s out of range", src[start:i])
	}
	return n, i, nil
}

func lexIdent(src string, i int) (int, error) {
	for {
		for i < len(src) && isIdentByte(src[i]) {
			i++
		}
		if i >= len(src) || src[i] != '.' {
			break
		}
		i++
		if i >= len(src) || !isIdentStart(src[i]) {
			return 0, errorf(i, "feature name segment must start with a lowercase letter or '_'")
		}
	}
	if i < len(src) && src[i] >= 'A' && src[i] <= 'Z' {
		return 0, errorf(i, "feature names are lowercase")
	}
	return i, nil
}

// lexString 读双引号字符串，只认 \" \\ \n \t 四种转义。不认识的转义和裸的控制字符都报错，
// 免得规则里有一个看不见的字符，和请求里的值怎么比都不相等。
func lexString(src string, i int) (string, int, error) {
	start := i
	i++
	var b strings.Builder
	for {
		if i >= len(src) {
			return "", 0, errorf(start, "unterminated string")
		}
		c := src[i]
		switch {
		case c == '"':
			return b.String(), i + 1, nil
		case c == '\\':
			if i+1 >= len(src) {
				return "", 0, errorf(start, "unterminated string")
			}
			switch src[i+1] {
			case '"':
				b.WriteByte('"')
			case '\\':
				b.WriteByte('\\')
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			default:
				return "", 0, errorf(i, "unknown escape \\%c", src[i+1])
			}
			i += 2
		case c < 0x20 || c == 0x7f:
			return "", 0, errorf(i, "control character in string; use \\n or \\t")
		default:
			b.WriteByte(c)
			i++
		}
	}
}

func lexOp(src string, i int) (tokKind, int, error) {
	c := src[i]
	var next byte
	if i+1 < len(src) {
		next = src[i+1]
	}
	switch c {
	case '|':
		if next == '|' {
			return tokOr, 2, nil
		}
		return 0, 0, errorf(i, "unexpected '|'; did you mean '||'")
	case '&':
		if next == '&' {
			return tokAnd, 2, nil
		}
		return 0, 0, errorf(i, "unexpected '&'; did you mean '&&'")
	case '=':
		if next == '=' {
			return tokEq, 2, nil
		}
		return 0, 0, errorf(i, "unexpected '='; did you mean '=='")
	case '!':
		if next == '=' {
			return tokNe, 2, nil
		}
		return tokBang, 1, nil
	case '<':
		if next == '=' {
			return tokLe, 2, nil
		}
		return tokLt, 1, nil
	case '>':
		if next == '=' {
			return tokGe, 2, nil
		}
		return tokGt, 1, nil
	case '+':
		return tokAdd, 1, nil
	case '-':
		return tokSub, 1, nil
	case '*':
		return tokMul, 1, nil
	case '/':
		return tokDiv, 1, nil
	case '%':
		return tokMod, 1, nil
	case '(':
		return tokLParen, 1, nil
	case ')':
		return tokRParen, 1, nil
	case '[':
		return tokLBrack, 1, nil
	case ']':
		return tokRBrack, 1, nil
	case ',':
		return tokComma, 1, nil
	}
	if c >= 'A' && c <= 'Z' {
		return 0, 0, errorf(i, "feature names are lowercase")
	}
	if c == '\'' {
		return 0, 0, errorf(i, "strings use double quotes")
	}
	r, _ := utf8.DecodeRuneInString(src[i:])
	return 0, 0, errorf(i, "unexpected character %q", r)
}
