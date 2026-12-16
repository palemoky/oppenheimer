package knowledge

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

const (
	defaultLimit = 3
	maxLimit     = 5
	// bodyBudget 是一次检索结果里正文合计的上限。一块不切断：切掉后半截的“处理步骤”比不给更容易误导；
	// 放不下的只列路径和节名，要看就用 knowledge_read。
	bodyBudget = 12 << 10
)

// 说明里的例子特意用最普通的情况（磁盘快满），不像任何一个评测场景。
const searchDescription = `Search the team's operational documentation: runbooks (what to check first and how to handle each alert), ` +
	`and, when available, postmortems and ADRs (why the system is designed the way it is). Uses keyword (BM25) ranking, one kind per call. ` +
	`The documents are written in Chinese: put Chinese keywords in the query, and write alert names, metric names and error codes ` +
	`exactly as they appear (they are not translated). Example: for a disk filling up, query "磁盘 使用率 DiskAlmostFull" rather than "disk full". ` +
	`Returns the best-matching sections with their document path, title, section name and covered alerts; ` +
	`read a whole document with ` + ReadName + `. ` +
	`This is documentation, not the current state of the system: it tells you where to look, and only the other tools show what is happening now.`

type searchTool struct{ lib *library }

func (t *searchTool) Def() llm.ToolDef {
	return llm.ToolDef{
		Name:        SearchName,
		Description: searchDescription,
		Schema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"query": map[string]any{"type": "string", "description": "Keywords, in Chinese, with alert, metric and error names as written."},
				"kind": map[string]any{
					"type": "string", "enum": t.lib.kinds,
					"description": "Which kind of document to search (default " + t.lib.defKind + ").",
				},
				"limit": map[string]any{
					"type": "integer", "minimum": 1, "maximum": maxLimit,
					"description": fmt.Sprintf("How many sections to return (default %d, at most %d).", defaultLimit, maxLimit),
				},
			},
			"required":             []string{"query"},
			"additionalProperties": false,
		},
	}
}

type searchArgs struct {
	Query string `json:"query"`
	Kind  string `json:"kind"`
	Limit int    `json:"limit"`
}

// rawHit 是落盘的一条结果：排名和分数，正文不重复存（文档本身在仓库里）。
type rawHit struct {
	Source  string  `json:"source"`
	Ord     int     `json:"ord"`
	Heading string  `json:"heading"`
	Score   float64 `json:"score"`
	Shown   bool    `json:"shown"`
}

type rawSearch struct {
	Query string   `json:"query"`
	Kind  string   `json:"kind"`
	Limit int      `json:"limit"`
	Hits  []rawHit `json:"hits"`
}

func (t *searchTool) Call(ctx context.Context, input jsontext.Value) (tool.Result, error) {
	var args searchArgs
	if err := tool.Decode(input, &args); err != nil {
		return tool.Result{}, err
	}
	query := strings.TrimSpace(args.Query)
	if query == "" {
		return tool.Result{}, errors.New("query is required: Chinese keywords, with alert and metric names as written")
	}
	kind := args.Kind
	if kind == "" {
		kind = t.lib.defKind
	}
	if !slices.Contains(t.lib.kinds, kind) {
		return tool.Result{}, fmt.Errorf("unknown kind %q; the kinds are: %s", args.Kind, strings.Join(t.lib.kinds, ", "))
	}
	limit := args.Limit
	switch {
	case limit == 0:
		limit = defaultLimit
	case limit < 0 || limit > maxLimit:
		return tool.Result{}, fmt.Errorf("limit %d: use 1 to %d", limit, maxLimit)
	}

	hits, err := t.lib.idx.Retrieve(ctx, retrieval.Query{Text: query, Kinds: []retrieval.Kind{retrieval.Kind(kind)}, Limit: limit})
	if err != nil {
		return tool.Result{}, fmt.Errorf("search failed: %w", err)
	}
	text, shown := formatHits(kind, query, hits)
	raw := rawSearch{Query: query, Kind: kind, Limit: limit, Hits: make([]rawHit, 0, len(hits))}
	for i, h := range hits {
		raw.Hits = append(raw.Hits, rawHit{Source: h.Source, Ord: h.Ord, Heading: h.Heading, Score: h.Score, Shown: i < shown})
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return tool.Result{}, fmt.Errorf("encode the raw result: %w", err)
	}
	return tool.Result{Text: text, Raw: b, Reference: true}, nil
}

// formatHits 写给模型看的结果，返回文字和给了正文的块数（排在前面的那么多块）。
// 正文按名次放，放到第一块放不下为止：后面更短的块也不再补进来，免得名次看起来是乱的。
func formatHits(kind, query string, hits []retrieval.Hit) (string, int) {
	var b strings.Builder
	b.WriteString(referenceNote + "\n")
	if len(hits) == 0 {
		fmt.Fprintf(&b, "No %s matched %q. The documents are in Chinese: retry with Chinese keywords "+
			"(for example 磁盘 使用率 instead of disk usage), and keep alert names, metric names and error codes exactly as written.\n", kind, query)
		return b.String(), 0
	}
	fmt.Fprintf(&b, "%d %s sections for %q, most relevant first.\n", len(hits), kind, query)

	shown, used := 0, 0
	for i, h := range hits {
		// 第一块本身超长时也整块给：什么正文都不给就白搜了一次。
		if i > 0 && used+len(h.Body) > bodyBudget {
			break
		}
		used += len(h.Body)
		shown++
		fmt.Fprintf(&b, "\n[%d] %s\ntitle: %s\nsection: %s\n", i+1, h.Source, h.Title, sectionName(h.Heading))
		if alerts := h.Meta[metaAlerts]; alerts != "" {
			fmt.Fprintf(&b, "alerts covered: %s\n", strings.ReplaceAll(alerts, ",", ", "))
		}
		b.WriteString("\n" + h.Body + "\n")
	}
	if shown < len(hits) {
		fmt.Fprintf(&b, "\nOver the %d KB budget, not shown (read them with %s):\n", bodyBudget>>10, ReadName)
		for i, h := range hits[shown:] {
			fmt.Fprintf(&b, "[%d] %s, section: %s\n", shown+i+1, h.Source, sectionName(h.Heading))
		}
	}
	return b.String(), shown
}

// sectionName 是块所在的节；第一个二级标题之前的那一块没有节名。
func sectionName(heading string) string {
	if heading == "" {
		return "(introduction)"
	}
	return heading
}
