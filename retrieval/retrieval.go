// Package retrieval 是检索的公共层：把内容分成块、建索引、按查询取回最相关的几块。
//
// 第一个使用者是诊断 Agent 的 runbook 和复盘检索，之后是阶段 7 的推荐召回。为了能给别的内容用，
// 三样东西是可以换的（设计文档 6b 检索第 4 节、ADR-0063）：
//   - 内容的类型：库里的一行是“某一类（Kind）内容的一块”，检索时指定类。
//   - 向量的来源：Embedder。
//   - 索引的实现：Retriever。Postgres 的全文检索、向量检索、进程内的 BM25、融合之后的结果都是它的
//     实现，评测只认这个接口。
//
// 这个包只有类型和接口，不依赖任何后端。
package retrieval

import (
	"context"
	"errors"
)

// ErrBadLimit 表示 Query.Limit 不大于 0。各个 Retriever 都返回（包装）它，调用方用 errors.Is 认一种错误就够了，
// 不用知道背后是哪一个实现。
var ErrBadLimit = errors.New("retrieval: query limit must be positive")

// Kind 是内容的类型。
type Kind string

const (
	// KindRunbook 是 docs/runbooks 下的一份 runbook。
	KindRunbook Kind = "runbook"
	// KindPostmortem 是 docs/postmortems 下的一篇复盘。
	KindPostmortem Kind = "postmortem"
	// KindADR 是 docs/adr 下的一篇架构决策记录。“这里为什么这么设计、为什么不用别的”的答案在这里，
	// runbook 里没有（手写的 15 条查询里有两条是这一类，docs/notes/6b-retrieval.md）。
	KindADR Kind = "adr"
)

// Document 是入库的一篇内容。(Kind, Source) 唯一。
type Document struct {
	Kind Kind
	// Source 是它的来历，对文件来说是仓库里的相对路径（docs/runbooks/mysql-down.md）。
	Source string
	Title  string
	// Meta 是这一类内容自己的属性，例如 runbook 的 alerts（覆盖的告警）、复盘的 run（实验编号）。
	Meta   map[string]string
	Chunks []Chunk
}

// Chunk 是一篇内容里的一块，检索的单位。
type Chunk struct {
	// Ord 是它在文档里的次序，从 0 起。
	Ord int
	// Heading 是它所属的那一节的标题，没有的为空。评测时按它过滤（设计第 3 节：有的节会泄题）。
	Heading string
	// Context 是拼在正文前面、让这一块脱离文档也能看懂的几行（文档标题、覆盖的告警）。
	Context string
	// Body 是原文，返回给调用方的是它。
	Body string
}

// IndexText 是建索引用的文字：Context、Heading、Body 依次拼起来。
// 关键词索引和向量用的是同一段文字，两路才是在比同一样东西。
func (c Chunk) IndexText() string {
	s := c.Body
	if c.Heading != "" {
		s = c.Heading + "\n" + s
	}
	if c.Context != "" {
		s = c.Context + "\n" + s
	}
	return s
}

// Query 是一次检索。
type Query struct {
	Text string
	// Kinds 限定内容的类型，空的是全部。
	Kinds []Kind
	// Limit 是最多返回几块，必须大于 0，否则返回 ErrBadLimit。
	Limit int
	// ExcludeHeadings 里的节不参与检索，ExcludeSources 里的文档不参与检索。
	ExcludeHeadings []string
	ExcludeSources  []string
}

// Hit 是取回的一块。
type Hit struct {
	// ChunkID 是库里的块编号，进程内的实现（BM25）没有它，是 0。
	// 跨实现认同一块用 (Kind, Source, Ord)，融合就是按它合并的。
	ChunkID int64
	Kind    Kind
	Source  string
	Title   string
	Heading string
	Ord     int
	Body    string
	// Meta 是这块所在文档的属性（Document.Meta），例如 runbook 覆盖的告警。只读：
	// 进程内的实现（BM25）返回的是和索引共用的同一个 map，改了它就改了索引里所有同一篇文档的块。
	Meta map[string]string
	// Score 越大越相关。它的含义由 Retriever 定，只能在同一次结果里比大小，
	// 不同 Retriever 的分数不能直接比，也不能直接相加（所以融合按名次做）。
	Score float64
}

// Retriever 按查询取回最相关的几块，最相关的在前。实现必须可以并发调用。
type Retriever interface {
	// Name 是它在评测的对比表里的名字。
	Name() string
	Retrieve(ctx context.Context, q Query) ([]Hit, error)
}

// Embedder 把文字变成向量。实现必须可以并发调用。
type Embedder interface {
	// Model 标识模型的具体版本（例如 bge-m3@de994c00338d）。库里的每个向量记着它；
	// 查询时的 Model 和行里的不一样就是错误：不同模型的向量之间算距离没有意义，而且不会有任何提示。
	Model() string
	// Dim 是向量的维数。
	Dim() int
	// Embed 返回和 texts 一一对应的向量。任何一段超过模型的长度上限时返回错误，不截断：
	// 只嵌了前半截的向量不会报错，只会让后半截的内容永远搜不到。
	Embed(ctx context.Context, texts []string) ([][]float32, error)
}

// Reranker 把取回的一批结果重新排序。第一轮没有实现（设计第 6.3 节），留着接口。
type Reranker interface {
	Rerank(ctx context.Context, query string, hits []Hit) ([]Hit, error)
}
