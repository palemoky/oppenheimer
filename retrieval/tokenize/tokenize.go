// Package tokenize 是关键词检索用的分词（设计文档 6b 检索 6.1 节）。入库和查询用同一个函数，
// Postgres 的全文检索和进程内的 BM25 也用同一个函数：两边切出来的词不一样，比的就不是同一样东西。
//
// 规则：
//   - 连续的中文按相邻两个字切（`连接数顶满` → 连接、接数、数顶、顶满）。不需要词典，召回高，
//     代价是有噪声（接数不是词），靠排名压下去。只有一个字的中文就是那个字。
//   - 连续的字母、数字、下划线是一个词，转小写。标识符另外再按下划线和驼峰拆一份：
//     `MySQLConnectionsHigh` 既有整体，也有 mysql、connections、high。runbook 里大量是告警名、
//     指标名、错误号，用户查的时候往往只记得其中一段。
//   - 数字保留（1203、503）。字母和数字的交界也拆（p99 → p99、99），拆出来的单个字母丢掉。
//   - 其余的字符（空白、标点、全角标点、连字符、点）都是分隔。
package tokenize

import (
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxTokenRunes 是一个词最长的字符数，更长的词丢掉。Postgres 的 tsvector 里一个词最长 2047 字节，
// 超了整条写入报错；这么长的“词”只会是哈希、base64 之类，没人会拿它来搜。
const MaxTokenRunes = 100

// atoms 是驼峰拆分时不拆开的写法。按驼峰的规则 MySQL 会拆成 my、sql，没有人这样搜，
// 告警名里又到处是它。只收大小写混排、按规则必然拆错的几个，不当成词典用。
var atoms = []string{"PostgreSQL", "MySQL", "gRPC"}

// Tokens 把文字切成词，按出现的先后。重复的词保留：词频是 BM25 和 ts_rank_cd 的输入。
// 空白或者没有可切的字符时返回 nil。
func Tokens(s string) []string {
	var out []string
	for run, han := range runs(s) {
		if han {
			out = appendHan(out, run)
		} else {
			out = appendWord(out, run)
		}
	}
	return out
}

// Unique 返回去掉重复之后的词，保留第一次出现的先后。查询用：查询里一个词出现两次不该加倍。
func Unique(tokens []string) []string {
	seen := make(map[string]struct{}, len(tokens))
	out := make([]string, 0, len(tokens))
	for _, t := range tokens {
		if _, ok := seen[t]; ok {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	return out
}

// runs 依次给出连续的中文（han 为 true）和连续的字母数字下划线，分隔符不给出。
func runs(s string) func(yield func(string, bool) bool) {
	return func(yield func(string, bool) bool) {
		start, startHan := -1, false
		for i, r := range s {
			var han, word bool
			switch {
			case unicode.Is(unicode.Han, r):
				han = true
			case r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r):
				word = true
			}
			if start >= 0 && (!han && !word || han != startHan) {
				if !yield(s[start:i], startHan) {
					return
				}
				start = -1
			}
			if start < 0 && (han || word) {
				start, startHan = i, han
			}
		}
		if start >= 0 {
			yield(s[start:], startHan)
		}
	}
}

func appendHan(out []string, run string) []string {
	rs := []rune(run)
	if len(rs) == 1 {
		return append(out, run)
	}
	for i := range len(rs) - 1 {
		out = append(out, string(rs[i:i+2]))
	}
	return out
}

func appendWord(out []string, run string) []string {
	run = strings.Trim(run, "_")
	if run == "" || utf8.RuneCountInString(run) > MaxTokenRunes {
		return out
	}
	whole := strings.ToLower(run)
	out = append(out, whole)

	var parts []string
	for piece := range strings.SplitSeq(run, "_") {
		parts = appendCamel(parts, piece)
	}
	if len(parts) <= 1 {
		return out
	}
	for _, p := range parts {
		p = strings.ToLower(p)
		if utf8.RuneCountInString(p) == 1 && !isDigit(p) {
			continue
		}
		out = append(out, p)
	}
	return out
}

// appendCamel 按驼峰和字母数字的交界拆 piece（里面没有下划线），atoms 里的写法整体保留。
func appendCamel(out []string, piece string) []string {
	for piece != "" {
		at, atom := -1, ""
		for _, a := range atoms {
			if i := strings.Index(piece, a); i >= 0 && (at < 0 || i < at) {
				at, atom = i, a
			}
		}
		if at < 0 {
			return splitCamel(out, piece)
		}
		out = splitCamel(out, piece[:at])
		out = append(out, atom)
		piece = piece[at+len(atom):]
	}
	return out
}

func splitCamel(out []string, s string) []string {
	rs := []rune(s)
	start := 0
	for i := 1; i < len(rs); i++ {
		prev, cur := rs[i-1], rs[i]
		boundary := unicode.IsLower(prev) && unicode.IsUpper(cur) ||
			// SQLConnections：一串大写后面跟着小写时，最后一个大写属于后一个词。
			unicode.IsUpper(prev) && unicode.IsUpper(cur) && i+1 < len(rs) && unicode.IsLower(rs[i+1]) ||
			unicode.IsDigit(prev) != unicode.IsDigit(cur)
		if boundary {
			out = append(out, string(rs[start:i]))
			start = i
		}
	}
	if start < len(rs) {
		out = append(out, string(rs[start:]))
	}
	return out
}

func isDigit(s string) bool {
	return s != "" && !slices.ContainsFunc([]rune(s), func(r rune) bool { return !unicode.IsDigit(r) })
}
