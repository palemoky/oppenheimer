// Package chunk 把一个 Markdown 文件变成 retrieval.Document：按二级标题分块，一节一块
// （设计文档 6b 检索 6.2 节）。
//
// 一节一块而不是按固定长度切：runbook 每份固定七节，一节就是一件完整的事（“先看什么”“怎么确认恢复了”），
// 按长度切会把一条处理步骤切成两半；节名还是评测时过滤泄题内容的依据（设计第 3 节）。
// 只有一节长到向量模型吃不下时才按段落再切（Parse 的 maxChars）。
package chunk

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/palemoky/oppenheimer/retrieval"
)

// 这两行的写法是 docs/runbooks 和 docs/postmortems 的模板定的。
const (
	alertsPrefix = "覆盖的告警"
	runPrefix    = "实验编号"
)

// Meta 的键。
const (
	// MetaAlerts 是 runbook 覆盖的告警名，逗号分隔。
	MetaAlerts = "alerts"
	// MetaRun 是复盘的实验编号（s002）。评测某个场景时按它排除这个场景自己的复盘。
	MetaRun = "run"
	// MetaRunID 是复盘对应的那一次运行（r20261124-105613-f5f7），同一个实验可以跑多次。
	MetaRunID = "run_id"
)

// DefaultMinBodyChars 是入库时一块正文最少的字符数（Options.MinBodyChars），不到的不成块。
//
// 几乎是空的节（“历史”一节只有一句“（还没有真的响过）”、复盘里没填的节）建索引用的文字差不多全是
// 文档标题和告警那一行，和“这份 runbook 讲什么”的查询最像，向量检索会把它排到第一名，BM25 的长度归一化
// 也偏爱短块；可是取回来没有可看的东西（实测查“支付成功了但订单一直是待支付”，向量检索的第一名是
// payment-backlog.md 的“历史”，docs/notes/6b-retrieval.md）。30 是看着现有语料定的：不到 30 个字符的全是这一类。
const DefaultMinBodyChars = 30

// ErrNoTitle 表示文件里没有一级标题。
var ErrNoTitle = errors.New("chunk: no level-1 heading")

var (
	backticked = regexp.MustCompile("`([^`]+)`")
	runIDRe    = regexp.MustCompile(`\br\d{8}-\d{6}-[0-9a-f]+\b`)
)

// Parse 把 md 分成块。
//
// 一级标题是 Title；每个二级标题（`## `，代码块里的不算）开始一块；第一个二级标题之前的正文非空时也是一块，
// Heading 为空。没有正文的节不成块：只有标题的块搜出来也没有可看的东西（复盘模板里没填的节就是这样）。
//
// runbook 的“覆盖的告警：…”一行解析进 Meta["alerts"]，并且和标题一起作为每一块的 Context：
// “先看什么”这一节自己不知道是哪条告警的。复盘的“实验编号：…”解析进 Meta["run"] 和 Meta["run_id"]。
//
// maxChars 大于 0 时，IndexText 超过它的块按段落（空行，代码块里的不算）再切，切出来的各块 Heading 相同；
// 一段本身就超长时按行切。长度按字符（rune）算。
func Parse(kind retrieval.Kind, source string, md []byte, maxChars int) (retrieval.Document, error) {
	return ParseWith(kind, source, md, Options{MaxChars: maxChars})
}

// Options 调整分块。
type Options struct {
	// MaxChars 见 Parse 的 maxChars。
	MaxChars int
	// MinBodyChars 大于 0 时，正文不到这么多字符的节不成块（见 DefaultMinBodyChars）；
	// 第一个二级标题之前的那一块先去掉“覆盖的告警”那一行再算：这一行已经在每一块的 Context 里了，
	// 只剩它的一块和几乎空的节是同一个问题。
	MinBodyChars int
}

// ParseWith 和 Parse 一样，多几个选项。
func ParseWith(kind retrieval.Kind, source string, md []byte, opts Options) (retrieval.Document, error) {
	maxChars := opts.MaxChars
	doc := retrieval.Document{Kind: kind, Source: source, Meta: map[string]string{}}

	type section struct {
		heading string
		lines   []string
	}
	var (
		sections = []section{{}} // 第一个是二级标题之前的正文
		fence    string
		alerts   string
	)
	for line := range strings.Lines(string(md)) {
		line = strings.TrimRight(line, "\r\n")
		cur := &sections[len(sections)-1]
		if marker := fenceMarker(line); marker != "" {
			switch fence {
			case "":
				fence = marker
			case marker:
				fence = ""
			}
			cur.lines = append(cur.lines, line)
			continue
		}
		if fence != "" {
			cur.lines = append(cur.lines, line)
			continue
		}
		if h, ok := strings.CutPrefix(line, "# "); ok && doc.Title == "" && len(sections) == 1 {
			doc.Title = strings.TrimSpace(h)
			continue
		}
		if h, ok := strings.CutPrefix(line, "## "); ok {
			sections = append(sections, section{heading: strings.TrimSpace(h)})
			continue
		}
		if len(sections) == 1 {
			if v, ok := field(line, alertsPrefix); ok && alerts == "" {
				alerts = line
				doc.Meta[MetaAlerts] = parseAlerts(v)
			}
			if v, ok := field(line, runPrefix); ok && v != "" {
				doc.Meta[MetaRun], doc.Meta[MetaRunID] = parseRun(v)
			}
		}
		cur.lines = append(cur.lines, line)
	}
	if doc.Title == "" {
		return retrieval.Document{}, fmt.Errorf("%s: %w", source, ErrNoTitle)
	}
	for k, v := range doc.Meta {
		if v == "" {
			delete(doc.Meta, k)
		}
	}

	context := doc.Title
	if alerts != "" {
		context += "\n" + alerts
	}
	for _, s := range sections {
		body := strings.Trim(strings.Join(s.lines, "\n"), "\n")
		if opts.MinBodyChars > 0 && s.heading == "" && alerts != "" {
			body = strings.Trim(strings.Replace(body, alerts, "", 1), "\n")
		}
		if strings.TrimSpace(body) == "" || utf8.RuneCountInString(strings.TrimSpace(body)) < opts.MinBodyChars {
			continue
		}
		c := retrieval.Chunk{Heading: s.heading, Context: context, Body: body}
		for _, piece := range split(c, maxChars) {
			piece.Ord = len(doc.Chunks)
			doc.Chunks = append(doc.Chunks, piece)
		}
	}
	return doc, nil
}

// fenceMarker 返回围栏代码块的标记（``` 或 ~~~），不是围栏的行返回空。
// runbook 里的代码块常在列表项下面缩进，所以先去掉行首的空白。
func fenceMarker(line string) string {
	s := strings.TrimLeft(line, " \t")
	for _, m := range []string{"```", "~~~"} {
		if strings.HasPrefix(s, m) {
			return m
		}
	}
	return ""
}

// field 认 `名字：值` 和 `- 名字：值`（复盘的模板是列表），冒号全角半角都认。
func field(line, name string) (string, bool) {
	s := strings.TrimPrefix(strings.TrimSpace(line), "- ")
	rest, ok := strings.CutPrefix(s, name)
	if !ok {
		return "", false
	}
	for _, colon := range []string{"：", ":"} {
		if v, ok := strings.CutPrefix(rest, colon); ok {
			return strings.TrimSpace(v), true
		}
	}
	return "", false
}

// parseAlerts 取第一句（第一个句号之前）里反引号括起来的名字。一句之后的是说明，
// 会提到别的告警（order-gate-memory.md：“同一件事的提前量告警 `RedisGateMemoryHigh` 在……”），不算覆盖的。
func parseAlerts(v string) string {
	first, _, _ := strings.Cut(v, "。")
	var names []string
	for _, m := range backticked.FindAllStringSubmatch(first, -1) {
		names = append(names, m[1])
	}
	return strings.Join(names, ",")
}

// parseRun 把“s002（运行 r20261124-105613-f5f7）”拆成实验编号和运行编号。
func parseRun(v string) (run, runID string) {
	run = v
	if i := strings.IndexAny(v, "（( "); i >= 0 {
		run = v[:i]
	}
	return strings.TrimSpace(run), runIDRe.FindString(v)
}

// split 在 c 超长时把正文按段落切成几块，各块的 Heading、Context 和 c 相同。
func split(c retrieval.Chunk, maxChars int) []retrieval.Chunk {
	if maxChars <= 0 || utf8.RuneCountInString(c.IndexText()) <= maxChars {
		return []retrieval.Chunk{c}
	}
	empty := c
	empty.Body = ""
	budget := max(maxChars-utf8.RuneCountInString(empty.IndexText()), 1)

	// 一段本身超长时按行切；同一段里切出来的行之间仍用一个换行接回去，不改原文的样子。
	type unit struct {
		text    string
		newPara bool
	}
	var units []unit
	for _, p := range paragraphs(c.Body) {
		if utf8.RuneCountInString(p) <= budget {
			units = append(units, unit{p, true})
			continue
		}
		for i, line := range strings.Split(p, "\n") {
			units = append(units, unit{line, i == 0})
		}
	}

	var (
		out []retrieval.Chunk
		cur strings.Builder
		n   int
	)
	flush := func() {
		if n == 0 {
			return
		}
		piece := c
		piece.Body = cur.String()
		out = append(out, piece)
		cur.Reset()
		n = 0
	}
	for _, u := range units {
		sep := "\n"
		if u.newPara {
			sep = "\n\n"
		}
		size := utf8.RuneCountInString(u.text)
		if n > 0 && n+len(sep)+size > budget {
			flush()
		}
		if n > 0 {
			cur.WriteString(sep)
			n += len(sep)
		}
		cur.WriteString(u.text)
		n += max(size, 1)
	}
	flush()
	return out
}

// paragraphs 按空行切，代码块里的空行不算。
func paragraphs(body string) []string {
	var (
		out   []string
		cur   []string
		fence string
	)
	for line := range strings.SplitSeq(body, "\n") {
		if marker := fenceMarker(line); marker != "" {
			switch fence {
			case "":
				fence = marker
			case marker:
				fence = ""
			}
		}
		if fence == "" && strings.TrimSpace(line) == "" {
			if len(cur) > 0 {
				out = append(out, strings.Join(cur, "\n"))
				cur = nil
			}
			continue
		}
		cur = append(cur, line)
	}
	if len(cur) > 0 {
		out = append(out, strings.Join(cur, "\n"))
	}
	return out
}
