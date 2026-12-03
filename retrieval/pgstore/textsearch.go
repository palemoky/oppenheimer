package pgstore

import (
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/palemoky/oppenheimer/retrieval/tokenize"
)

// 分好的词怎么写进 tsvector 和 tsquery。
//
// 不用 to_tsvector、to_tsquery：它们会按文本搜索配置再切一遍、做词干，把应用分好的词又改掉了。
// 也不用 array_to_tsvector：它生成的词没有位置，ts_rank_cd 按“词之间离得多近”打分，没有位置时一律是 0。
// 所以拼成 tsvector 和 tsquery 的文本形式，作为参数传进去（`$1::text::tsvector`），由 Postgres 解析。
// 作为参数传，SQL 层面没有注入的问题；要处理的只是这两种文本格式自己的语法：
// 每个词用单引号括起来，词里的单引号和反斜杠写两遍（Postgres 文档 8.11.1、8.11.2）。
// tokenize 现在只切出字母、数字、下划线和汉字，用不到转义，但它的规则会改，这里不依赖它。

// maxPosition 是 tsvector 里位置的上限，更大的位置 Postgres 会悄悄当成它。
const maxPosition = 16383

// quoteLexeme 把一个词写成 tsvector、tsquery 文本里的一个带引号的词。
func quoteLexeme(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('\'')
	for _, r := range s {
		switch r {
		case '\'':
			b.WriteString("''")
		case '\\':
			b.WriteString(`\\`)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('\'')
	return b.String()
}

// tsvectorText 把按先后排好的词写成 tsvector 的文本，每个词带上它出现的位置（从 1 起）。
func tsvectorText(tokens []string) string {
	positions := make(map[string][]int)
	for i, t := range tokens {
		if t == "" {
			continue
		}
		positions[t] = append(positions[t], min(i+1, maxPosition))
	}
	var b strings.Builder
	for i, t := range slices.Sorted(maps.Keys(positions)) {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(quoteLexeme(t))
		b.WriteByte(':')
		for j, p := range slices.Compact(positions[t]) {
			if j > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strconv.Itoa(p))
		}
	}
	return b.String()
}

// tsqueryText 把查询的词写成“或”连起来的 tsquery 文本。没有词时返回空串，调用方不要拿它去查。
func tsqueryText(tokens []string) string {
	var parts []string
	for _, t := range tokenize.Unique(tokens) {
		if t != "" {
			parts = append(parts, quoteLexeme(t))
		}
	}
	return strings.Join(parts, " | ")
}
