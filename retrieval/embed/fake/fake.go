// Package fake 是一个确定性的假 Embedder，给不依赖 Ollama 的测试用（CI 上没有 Ollama）。
//
// 向量由文字的哈希生成：每个词（tokenize 切出来的）哈希到一维、加一个正负号，再归一化。
// 不是随机向量，是因为向量检索的测试要能断言“共享词多的排在前面”；同一段文字永远得到同一个向量。
package fake

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"

	"github.com/palemoky/oppenheimer/retrieval/tokenize"
)

// Embedder 实现 retrieval.Embedder。零值不能用，用 New。可以并发调用（没有可变状态）。
type Embedder struct {
	dim   int
	model string
}

// New 返回维数为 dim（至少 1）、模型名为 model 的假 Embedder。model 为空时是 "fake@<dim>"。
func New(dim int, model string) *Embedder {
	dim = max(dim, 1)
	if model == "" {
		model = fmt.Sprintf("fake@%d", dim)
	}
	return &Embedder{dim: dim, model: model}
}

// Model 实现 retrieval.Embedder。
func (e *Embedder) Model() string { return e.model }

// Dim 实现 retrieval.Embedder。
func (e *Embedder) Dim() int { return e.dim }

// Embed 实现 retrieval.Embedder。
func (e *Embedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("fake embed: %w", err)
	}
	out := make([][]float32, len(texts))
	for i, t := range texts {
		out[i] = e.vector(t)
	}
	return out, nil
}

func (e *Embedder) vector(text string) []float32 {
	v := make([]float32, e.dim)
	for _, tok := range tokenize.Tokens(text) {
		h := fnv.New64a()
		_, _ = h.Write([]byte(tok))
		sum := h.Sum64()
		sign := float32(1)
		if sum>>63 == 1 {
			sign = -1
		}
		v[sum%uint64(e.dim)] += sign //nolint:gosec // dim 是正数（New 里保证）
	}
	var norm float64
	for _, x := range v {
		norm += float64(x) * float64(x)
	}
	if norm == 0 {
		// 没有词的文字：给一个固定的单位向量。零向量和谁的余弦距离都是 NaN。
		v[0] = 1
		return v
	}
	n := float32(math.Sqrt(norm))
	for i := range v {
		v[i] /= n
	}
	return v
}
