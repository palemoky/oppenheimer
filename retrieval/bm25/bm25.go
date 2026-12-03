// Package bm25 是进程内的 BM25，只做对比（设计文档 6b 检索 6.1 节）。
//
// Postgres 的 ts_rank_cd 不看一个词在多少块里出现过：“告警”这种每块都有的词和“1203”这种只有两块有的词
// 一样重。BM25 的 IDF 正好管这件事。三百多块放在内存里算，不需要索引结构以外的东西。
// 分词用 tokenize 包，和 Postgres 那一路切出来的词完全一样，两者的差别只在打分。
package bm25

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/tokenize"
)

// 常见的默认值（Robertson 等人的建议，Lucene、Elasticsearch 也用它们）。
const (
	DefaultK1 = 1.2
	DefaultB  = 0.75
)

// ErrBadLimit 表示 Query.Limit 不大于 0。
var ErrBadLimit = errors.New("bm25: query limit must be positive")

// Option 改打分的常数。
type Option func(*Index)

// WithK1 设 k1，它控制词频的饱和：一个词出现第十次比第一次多加的分很少。
func WithK1(k1 float64) Option { return func(idx *Index) { idx.k1 = k1 } }

// WithB 设 b，它控制按长度归一化的程度：0 是不看长度，1 是完全按长度。
func WithB(b float64) Option { return func(idx *Index) { idx.b = b } }

type entry struct {
	hit    retrieval.Hit
	tf     map[string]int
	length int
}

// Index 实现 retrieval.Retriever。建好之后只读，可以并发调用。
type Index struct {
	k1, b   float64
	entries []entry
	df      map[string]int
	avgLen  float64
}

// New 从 docs 的全部分块建索引。分块的文字是 IndexText，和 Postgres 两路索引的一样。
//
// Hit 的 ChunkID 是 0：这里没有库里的编号。融合时按 (Kind, Source, Ord) 对上库里的那几路（fusion 包）。
func New(docs []retrieval.Document, opts ...Option) *Index {
	idx := &Index{k1: DefaultK1, b: DefaultB, df: map[string]int{}}
	for _, o := range opts {
		o(idx)
	}
	var total int
	for _, d := range docs {
		for _, c := range d.Chunks {
			tokens := tokenize.Tokens(c.IndexText())
			tf := make(map[string]int)
			for _, t := range tokens {
				tf[t]++
			}
			for t := range tf {
				idx.df[t]++
			}
			idx.entries = append(idx.entries, entry{
				hit: retrieval.Hit{
					Kind: d.Kind, Source: d.Source, Title: d.Title,
					Heading: c.Heading, Ord: c.Ord, Body: c.Body,
				},
				tf:     tf,
				length: len(tokens),
			})
			total += len(tokens)
		}
	}
	if len(idx.entries) > 0 {
		idx.avgLen = float64(total) / float64(len(idx.entries))
	}
	return idx
}

// Name 实现 retrieval.Retriever。
func (idx *Index) Name() string { return "bm25" }

// Len 是索引里的分块数。
func (idx *Index) Len() int { return len(idx.entries) }

// idf 用 Lucene 的写法 ln(1 + (N - n + 0.5) / (n + 0.5))：原始公式在一个词出现在一半以上的块里时是负数，
// 加 1 之后恒为正，常见的词只是分很少，不会倒扣。
func (idx *Index) idf(term string) float64 {
	n := float64(idx.df[term])
	N := float64(len(idx.entries))
	return math.Log(1 + (N-n+0.5)/(n+0.5))
}

// Retrieve 实现 retrieval.Retriever。查询里重复的词只算一次。被过滤掉的块不参与排名，
// 但 IDF 和平均长度仍按全部的块算：过滤是“这次不看”，不是“语料变了”。
func (idx *Index) Retrieve(ctx context.Context, q retrieval.Query) ([]retrieval.Hit, error) {
	if q.Limit <= 0 {
		return nil, ErrBadLimit
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	terms := tokenize.Unique(tokenize.Tokens(q.Text))
	if len(terms) == 0 {
		return nil, nil
	}
	idfs := make([]float64, len(terms))
	for i, t := range terms {
		idfs[i] = idx.idf(t)
	}

	var hits []retrieval.Hit
	for _, e := range idx.entries {
		if !keep(e.hit, q) {
			continue
		}
		var score float64
		norm := idx.k1 * (1 - idx.b + idx.b*float64(e.length)/idx.avgLen)
		for i, t := range terms {
			tf := float64(e.tf[t])
			if tf == 0 {
				continue
			}
			score += idfs[i] * tf * (idx.k1 + 1) / (tf + norm)
		}
		if score > 0 {
			h := e.hit
			h.Score = score
			hits = append(hits, h)
		}
	}
	slices.SortFunc(hits, func(a, b retrieval.Hit) int {
		return cmp.Or(
			cmp.Compare(b.Score, a.Score),
			cmp.Compare(a.Source, b.Source),
			cmp.Compare(a.Ord, b.Ord),
		)
	})
	return hits[:min(len(hits), q.Limit)], nil
}

func keep(h retrieval.Hit, q retrieval.Query) bool {
	if len(q.Kinds) > 0 && !slices.Contains(q.Kinds, h.Kind) {
		return false
	}
	return !slices.Contains(q.ExcludeHeadings, h.Heading) && !slices.Contains(q.ExcludeSources, h.Source)
}
