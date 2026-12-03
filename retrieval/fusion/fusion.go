// Package fusion 用倒数排名融合（RRF）把几路检索合成一路（设计文档 6b 检索 6.3 节）。
//
// 一块的分数是它在每一路里 1 / (K + 名次) 的和，名次从 1 起，某一路里没有它就不加。
// 不用分数加权：ts_rank_cd、BM25 和余弦相似度不在一个量纲上，加权之前要先归一化，归一化又是一个要调的东西。
// 按名次融合只有 K 这一个常数。
package fusion

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/palemoky/oppenheimer/retrieval"
)

// 默认的常数。K=60 是提出 RRF 的论文（Cormack 等，2009）里的值，也是常见的默认值；
// 每一路取前 50 是设计 6.3 节定的。
const (
	DefaultK     = 60
	DefaultDepth = 50
)

// ErrBadLimit 表示 Query.Limit 不大于 0。
var ErrBadLimit = errors.New("fusion: query limit must be positive")

// Option 改融合的参数。
type Option func(*Fusion)

// WithK 设 RRF 的常数。
func WithK(k int) Option { return func(f *Fusion) { f.k = k } }

// WithDepth 设每一路取前几条。
func WithDepth(n int) Option { return func(f *Fusion) { f.depth = n } }

// WithReranker 在融合之后再接一个重排。第一轮不用（设计 6.3 节），留着位置。
func WithReranker(r retrieval.Reranker) Option { return func(f *Fusion) { f.rerank = r } }

// Fusion 实现 retrieval.Retriever。可以并发调用（各路本身也必须可以）。
type Fusion struct {
	name   string
	parts  []retrieval.Retriever
	k      int
	depth  int
	rerank retrieval.Reranker
}

// New 把 parts 合成一路，name 是它在对比表里的名字。
func New(name string, parts []retrieval.Retriever, opts ...Option) (*Fusion, error) {
	if len(parts) == 0 {
		return nil, errors.New("fusion: no retrievers")
	}
	f := &Fusion{name: name, parts: parts, k: DefaultK, depth: DefaultDepth}
	for _, o := range opts {
		o(f)
	}
	if f.k < 0 || f.depth <= 0 {
		return nil, fmt.Errorf("fusion: bad parameters k=%d depth=%d", f.k, f.depth)
	}
	return f, nil
}

// Name 实现 retrieval.Retriever。
func (f *Fusion) Name() string { return f.name }

// Key 是融合时认定“同一块”的依据：(Kind, Source, Ord)，不是 ChunkID。
//
// 进程内的 BM25 没有库里的编号（ChunkID 是 0），按 ChunkID 合并它就和向量那一路对不上。
// (Kind, Source) 在库里唯一，Ord 是同一个分块程序给的次序，BM25 的语料又是从库里取的
// （pgstore.Store.Documents），所以三元组在各路之间是一致的。
type Key struct {
	Kind   retrieval.Kind
	Source string
	Ord    int
}

// KeyOf 返回 h 的 Key。
func KeyOf(h retrieval.Hit) Key { return Key{h.Kind, h.Source, h.Ord} }

// Retrieve 实现 retrieval.Retriever。各路并行查询，任何一路出错整个返回错误：
// 少了一路的融合结果看起来完全正常，评测的数字却是另一种做法的。
func (f *Fusion) Retrieve(ctx context.Context, q retrieval.Query) ([]retrieval.Hit, error) {
	if q.Limit <= 0 {
		return nil, ErrBadLimit
	}
	sub := q
	sub.Limit = max(f.depth, q.Limit)

	results := make([][]retrieval.Hit, len(f.parts))
	errs := make([]error, len(f.parts))
	var wg sync.WaitGroup
	for i, r := range f.parts {
		wg.Go(func() {
			hits, err := r.Retrieve(ctx, sub)
			if err != nil {
				errs[i] = fmt.Errorf("fusion %s: %s: %w", f.name, r.Name(), err)
				return
			}
			results[i] = hits
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	hits := Fuse(f.k, results...)
	if f.rerank != nil {
		var err error
		if hits, err = f.rerank.Rerank(ctx, q.Text, hits); err != nil {
			return nil, fmt.Errorf("fusion %s: rerank: %w", f.name, err)
		}
	}
	return hits[:min(len(hits), q.Limit)], nil
}

// Fuse 按倒数排名融合几路已经排好序的结果，返回按融合分数排好的全部块。
// 同一块的字段取第一个带 ChunkID 的那一路的（库里的那几路），都没有时取第一次出现的。
// 分数相同时按各路里最好的名次、再按 Key 排，结果是确定的。
func Fuse(k int, lists ...[]retrieval.Hit) []retrieval.Hit {
	type acc struct {
		hit  retrieval.Hit
		sum  float64
		best int
	}
	byKey := map[Key]*acc{}
	var order []Key
	for _, list := range lists {
		for i, h := range list {
			rank := i + 1
			key := KeyOf(h)
			a, ok := byKey[key]
			if !ok {
				a = &acc{hit: h, best: rank}
				byKey[key] = a
				order = append(order, key)
			} else if a.hit.ChunkID == 0 && h.ChunkID != 0 {
				a.hit = h
			}
			a.sum += 1 / float64(k+rank)
			a.best = min(a.best, rank)
		}
	}
	out := make([]retrieval.Hit, 0, len(order))
	best := make(map[Key]int, len(order))
	for _, key := range order {
		a := byKey[key]
		h := a.hit
		h.Score = a.sum
		best[key] = a.best
		out = append(out, h)
	}
	slices.SortFunc(out, func(a, b retrieval.Hit) int {
		ka, kb := KeyOf(a), KeyOf(b)
		return cmp.Or(
			cmp.Compare(b.Score, a.Score),
			cmp.Compare(best[ka], best[kb]),
			strings.Compare(string(ka.Kind), string(kb.Kind)),
			strings.Compare(ka.Source, kb.Source),
			cmp.Compare(ka.Ord, kb.Ord),
		)
	})
	return out
}
