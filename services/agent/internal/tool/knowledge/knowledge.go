// Package knowledge 是两个查文档的工具：knowledge_search 在 runbook、复盘、ADR 里检索，
// knowledge_read 读一整篇（设计文档 6b 知识工具第 4 节）。
//
// 语料在启动时载入进程（retrieval/corpus），建好之后只读：工具不碰文件系统，也不连 Postgres，
// 所以只引用 retrieval 和 retrieval/bm25，Postgres 的驱动不会编进二进制。
//
// 文档不是证据：每次结果的第一行都写明这一点，Result.Reference 为真，报告校验靠它打回只引用文档的证据。
package knowledge

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/bm25"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

// 工具名。
const (
	SearchName = "knowledge_search"
	ReadName   = "knowledge_read"
)

// referenceNote 是两个工具每次成功结果的第一行。模型读到“常见的原因是 X”容易直接把 X 写成结论，
// 这一行和报告校验是两道防线（设计第 4 节“文档不是证据”）。
const referenceNote = "Documentation, not an observation: it describes the general case, not the current state of this system. " +
	"Verify anything it suggests with the other tools; it cannot be the only evidence for a finding."

// kindOrder 是可选的类在 enum 里的次序，默认的 runbook 在最前面。
var kindOrder = []retrieval.Kind{retrieval.KindRunbook, retrieval.KindPostmortem, retrieval.KindADR}

// library 是载入的语料，两个工具共用。建好之后只读，可以并发使用。
type library struct {
	idx      *bm25.Index
	docs     map[string]retrieval.Document // 按 Source
	sources  []string                      // 排好序，找不到时给建议用
	kinds    []string                      // 语料里真的有的类
	defKind  string
	maxBytes int // knowledge_read 的上限，测试里调小
}

// New 用 docs 建两个工具。docs 为空、或者同一个 Source 出现两次是错误。
func New(docs []retrieval.Document) ([]tool.Tool, error) {
	if len(docs) == 0 {
		return nil, errors.New("knowledge: no documents")
	}
	lib := &library{idx: bm25.New(docs), docs: make(map[string]retrieval.Document, len(docs)), maxBytes: tool.MaxResultBytes}
	present := map[retrieval.Kind]bool{}
	for _, d := range docs {
		if _, dup := lib.docs[d.Source]; dup {
			return nil, fmt.Errorf("knowledge: duplicate document %s", d.Source)
		}
		lib.docs[d.Source] = d
		present[d.Kind] = true
	}
	lib.sources = slices.Sorted(maps.Keys(lib.docs))
	known := slices.Collect(maps.Keys(present))
	slices.SortFunc(known, func(a, b retrieval.Kind) int {
		ia, ib := slices.Index(kindOrder, a), slices.Index(kindOrder, b)
		if ia < 0 {
			ia = len(kindOrder)
		}
		if ib < 0 {
			ib = len(kindOrder)
		}
		return cmp.Or(cmp.Compare(ia, ib), cmp.Compare(a, b))
	})
	for _, k := range known {
		lib.kinds = append(lib.kinds, string(k))
	}
	// 默认 runbook；快照里没有 runbook 时用第一个有的，默认值必须在 enum 里。
	lib.defKind = lib.kinds[0]
	return []tool.Tool{&searchTool{lib}, &readTool{lib}}, nil
}
