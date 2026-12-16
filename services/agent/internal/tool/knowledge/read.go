package knowledge

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	"fmt"
	"net/url"
	"path"
	"slices"
	"strings"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

const readDescription = `Read one whole document (a runbook, postmortem or ADR) by its path, e.g. docs/runbooks/<name>.md, ` +
	`as returned by ` + SearchName + `. An alert's runbook_url can be passed as it is. ` +
	`The text is in Chinese and is returned as written. Very long documents are cut at a section boundary and the sections not shown are listed. ` +
	`This is documentation, not the current state of the system.`

// metaAlerts 是 Document.Meta 里覆盖的告警的键（chunk.MetaAlerts；这个包不引用 chunk）。
const metaAlerts = "alerts"

// maxSuggestions 是找不到时最多列几份名字接近的。
const maxSuggestions = 5

type readTool struct{ lib *library }

func (t *readTool) Def() llm.ToolDef {
	return llm.ToolDef{
		Name:        ReadName,
		Description: readDescription,
		Schema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"source": map[string]any{"type": "string", "description": "The document path (docs/runbooks/<name>.md) or a URL ending with it."},
			},
			"required":             []string{"source"},
			"additionalProperties": false,
		},
	}
}

type readArgs struct {
	Source string `json:"source"`
}

func (t *readTool) Call(_ context.Context, input jsontext.Value) (tool.Result, error) {
	var args readArgs
	if err := tool.Decode(input, &args); err != nil {
		return tool.Result{}, err
	}
	want := normalize(args.Source)
	if want == "" {
		return tool.Result{}, fmt.Errorf("source is required, for example %s", t.lib.sources[0])
	}
	doc, ok := t.lib.find(want)
	if !ok {
		return tool.Result{}, fmt.Errorf("no loaded document matches %q; the closest are: %s",
			args.Source, strings.Join(t.lib.closest(want), ", "))
	}
	return tool.Result{Text: render(doc, t.lib.maxBytes), Reference: true}, nil
}

// normalize 去掉 URL 的锚点和查询串、转义和首尾的斜杠：告警里的 runbook_url 是 GitHub 上的地址，
// 模型也常把搜索结果里的路径加上 ./ 或 / 写回来。
func normalize(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexAny(s, "#?"); i >= 0 {
		s = s[:i]
	}
	if u, err := url.PathUnescape(s); err == nil {
		s = u
	}
	s = strings.TrimPrefix(s, "./")
	return strings.Trim(s, "/")
}

// find 按路径找：先找完全相同的，再找 want 以“/路径”结尾的（URL）。只在载入的文档里找，不碰文件系统。
func (l *library) find(want string) (retrieval.Document, bool) {
	if d, ok := l.docs[want]; ok {
		return d, true
	}
	for _, src := range l.sources {
		if strings.HasSuffix(want, "/"+src) {
			return l.docs[src], true
		}
	}
	return retrieval.Document{}, false
}

// closest 按文件名（去掉目录和扩展名）的编辑距离，返回最接近的几份。
func (l *library) closest(want string) []string {
	name := strings.TrimSuffix(path.Base(want), ".md")
	type cand struct {
		src  string
		dist int
	}
	cands := make([]cand, 0, len(l.sources))
	for _, src := range l.sources {
		cands = append(cands, cand{src, distance(name, strings.TrimSuffix(path.Base(src), ".md"))})
	}
	slices.SortFunc(cands, func(a, b cand) int { return cmp.Or(cmp.Compare(a.dist, b.dist), cmp.Compare(a.src, b.src)) })
	out := make([]string, 0, maxSuggestions)
	for _, c := range cands[:min(len(cands), maxSuggestions)] {
		out = append(out, c.src)
	}
	return out
}

// distance 是按字符（rune）算的编辑距离。
func distance(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	prev := make([]int, len(rb)+1)
	cur := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := range ra {
		cur[0] = i + 1
		for j := range rb {
			cost := 1
			if ra[i] == rb[j] {
				cost = 0
			}
			cur[j+1] = min(prev[j+1]+1, cur[j]+1, prev[j]+cost)
		}
		prev, cur = cur, prev
	}
	return prev[len(rb)]
}

// render 把各块按节拼回整篇，超过 maxBytes 时在块的边界截断，末尾列出没显示的节。
//
// 截断的单位是块不是节：一节被再切过时可能很长，以节为单位可能一节都放不下。一块最多两千多个字符，
// 总放得下第一块。末尾的说明也算在 maxBytes 里，返回的文字不会再被 tool.Cap 截。
func render(doc retrieval.Document, maxBytes int) string {
	head := fmt.Sprintf("%s\nsource: %s\n", referenceNote, doc.Source)
	// “覆盖的告警”那一行在正文开头，但只剩这一行的开头一块入库时被去掉了（chunk.DefaultMinBodyChars），从 Meta 补回来。
	if alerts := doc.Meta[metaAlerts]; alerts != "" {
		head += "alerts covered: " + strings.ReplaceAll(alerts, ",", ", ") + "\n"
	}
	head += "\n# " + doc.Title + "\n"
	parts := make([]string, len(doc.Chunks))
	for i, c := range doc.Chunks {
		var b strings.Builder
		// 同一节被切成几块的只写一次节标题。
		if c.Heading != "" && (i == 0 || doc.Chunks[i-1].Heading != c.Heading) {
			b.WriteString("\n## " + c.Heading + "\n")
		}
		b.WriteString("\n" + c.Body + "\n")
		parts[i] = b.String()
	}

	build := func(n int) string {
		var b strings.Builder
		b.WriteString(head)
		for _, p := range parts[:n] {
			b.WriteString(p)
		}
		if n < len(parts) {
			b.WriteString(footer(doc.Chunks, n))
		}
		return b.String()
	}
	for n := len(parts); n > 0; n-- {
		if s := build(n); len(s) <= maxBytes {
			return s
		}
	}
	// 一块都放不下只在 maxBytes 小得不合理时出现，这时仍不超过单次结果的上限。
	return tool.Cap(build(0))
}

// footer 列出从第 from 块起没显示的节。第 from 块和前一块同节时，这一节显示了一部分。
func footer(chunks []retrieval.Chunk, from int) string {
	var names []string
	for i := from; i < len(chunks); i++ {
		h := chunks[i].Heading
		if i > from && chunks[i-1].Heading == h {
			continue
		}
		name := sectionName(h)
		if i == from && i > 0 && chunks[i-1].Heading == h {
			name += " (the rest of it)"
		}
		names = append(names, name)
	}
	return fmt.Sprintf("\n[truncated: the document is too long; %d sections not shown: %s. Search for them with %s to get a section by itself.]\n",
		len(names), strings.Join(names, "; "), SearchName)
}
