package pgstore

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgvector/pgvector-go"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/tokenize"
)

var (
	// ErrMissingEmbeddings 表示参与检索的分块里有的没有向量（用 --no-embed 入的库）。
	// 向量检索不跳过它们：跳过就是悄悄漏掉一部分内容，评测的数字会是虚的。
	ErrMissingEmbeddings = errors.New("pgstore: chunks without embeddings")
	// ErrModelMismatch 表示库里的向量和查询用的不是同一个模型。不同模型的向量之间算距离没有意义，
	// 而且不会有任何错误提示，所以报错（设计 6.2 节最后一条）。
	ErrModelMismatch = errors.New("pgstore: embedding model mismatch")
	// ErrBadLimit 表示 Query.Limit 不大于 0。
	ErrBadLimit = errors.New("pgstore: query limit must be positive")
)

// filterSQL 是两个检索器共用的过滤条件，参数从 $2 起依次是 kinds、排除的节、排除的来源。
// 空数组用 cardinality 判断，传进来的永远不是 NULL（NULL = ANY 是 NULL，NOT NULL 也是 NULL，会把所有行都滤掉）。
const filterSQL = `(cardinality($2::text[]) = 0 OR d.kind = ANY($2::text[]))
	AND NOT (c.heading = ANY($3::text[]))
	AND NOT (d.source = ANY($4::text[]))`

const hitColumns = `c.id, d.kind, d.source, d.title, c.heading, c.ord, c.body`

func filterArgs(q retrieval.Query) []any {
	return []any{kindStrings(q.Kinds), nonNil(q.ExcludeHeadings), nonNil(q.ExcludeSources)}
}

func kindStrings(kinds []retrieval.Kind) []string {
	out := make([]string, 0, len(kinds))
	for _, k := range kinds {
		out = append(out, string(k))
	}
	return out
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func scanHits(rows pgx.Rows) ([]retrieval.Hit, error) {
	var hits []retrieval.Hit
	for rows.Next() {
		var (
			h    retrieval.Hit
			kind string
		)
		if err := rows.Scan(&h.ChunkID, &kind, &h.Source, &h.Title, &h.Heading, &h.Ord, &h.Body, &h.Score); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan hit: %w", err)
		}
		h.Kind = retrieval.Kind(kind)
		hits = append(hits, h)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read hits: %w", err)
	}
	return hits, nil
}

// Keyword 是 Postgres 全文检索的 Retriever：查询按 tokenize 分词，各词之间是“或”，按 ts_rank_cd 排名。
//
// ts_rank_cd 不是 BM25：它不看一个词在多少块里出现过，“告警”和“1203”一样重（设计 6.1 节）。
// 它在评测里和 bm25 包比，看差多少。
type Keyword struct {
	pool *pgxpool.Pool
}

// NewKeyword 返回一个 Keyword。
func NewKeyword(pool *pgxpool.Pool) *Keyword { return &Keyword{pool: pool} }

// Name 实现 retrieval.Retriever。
func (k *Keyword) Name() string { return "keyword" }

// Retrieve 实现 retrieval.Retriever。查询切不出词（空的、全是标点）时返回空结果。
func (k *Keyword) Retrieve(ctx context.Context, q retrieval.Query) ([]retrieval.Hit, error) {
	if q.Limit <= 0 {
		return nil, ErrBadLimit
	}
	tsq := tsqueryText(tokenize.Tokens(q.Text))
	if tsq == "" {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	// 分数里的 ts_rank_cd 默认不按长度归一化（normalization 0）：一节一块，块的长短差得不多。
	sql := `SELECT ` + hitColumns + `, ts_rank_cd(c.tokens, q.q)::float8 AS score
		FROM chunks c JOIN documents d ON d.id = c.document_id, (SELECT $1::text::tsquery AS q) q
		WHERE c.tokens @@ q.q AND ` + filterSQL + `
		ORDER BY score DESC, c.id
		LIMIT $5`
	args := append([]any{tsq}, filterArgs(q)...)
	rows, err := k.pool.Query(ctx, sql, append(args, q.Limit)...)
	if err != nil {
		return nil, fmt.Errorf("pgstore: keyword search: %w", err)
	}
	hits, err := scanHits(rows)
	if err != nil {
		return nil, fmt.Errorf("pgstore: keyword search: %w", err)
	}
	return hits, nil
}

// Vector 是向量检索的 Retriever：余弦距离（`<=>`），不建索引，逐行精确计算。Score 是余弦相似度（1 减距离）。
type Vector struct {
	pool *pgxpool.Pool
	emb  retrieval.Embedder
}

// NewVector 返回一个 Vector。emb 必须和入库时用的是同一个模型（Model() 相同）。
func NewVector(pool *pgxpool.Pool, emb retrieval.Embedder) (*Vector, error) {
	if emb == nil {
		return nil, errors.New("pgstore: vector retriever needs an embedder")
	}
	if emb.Dim() != EmbeddingDim {
		return nil, fmt.Errorf("pgstore: embedder %s has %d dimensions, the table has %d", emb.Model(), emb.Dim(), EmbeddingDim)
	}
	return &Vector{pool: pool, emb: emb}, nil
}

// Name 实现 retrieval.Retriever。
func (v *Vector) Name() string { return "vector" }

// Retrieve 实现 retrieval.Retriever。
//
// 先核对参与检索的分块（按 Kinds 和两个排除条件过滤之后的）：有没有向量的、或者向量的模型和
// 查询用的不一样，就返回 ErrMissingEmbeddings 或 ErrModelMismatch，不悄悄漏掉它们。
// 查询是空白时返回空结果。
func (v *Vector) Retrieve(ctx context.Context, q retrieval.Query) ([]retrieval.Hit, error) {
	if q.Limit <= 0 {
		return nil, ErrBadLimit
	}
	if strings.TrimSpace(q.Text) == "" {
		return nil, nil
	}
	if err := v.check(ctx, q); err != nil {
		return nil, err
	}
	vecs, err := v.emb.Embed(ctx, []string{q.Text})
	if err != nil {
		return nil, fmt.Errorf("pgstore: embed query: %w", err)
	}
	if len(vecs) != 1 || len(vecs[0]) != EmbeddingDim {
		return nil, errors.New("pgstore: embed query: unexpected result shape")
	}

	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	sql := `SELECT ` + hitColumns + `, 1 - (c.embedding <=> $1::text::vector) AS score
		FROM chunks c JOIN documents d ON d.id = c.document_id
		WHERE ` + filterSQL + `
		ORDER BY c.embedding <=> $1::text::vector, c.id
		LIMIT $5`
	args := append([]any{pgvector.NewVector(vecs[0]).String()}, filterArgs(q)...)
	rows, err := v.pool.Query(ctx, sql, append(args, q.Limit)...)
	if err != nil {
		return nil, fmt.Errorf("pgstore: vector search: %w", err)
	}
	hits, err := scanHits(rows)
	if err != nil {
		return nil, fmt.Errorf("pgstore: vector search: %w", err)
	}
	return hits, nil
}

func (v *Vector) check(ctx context.Context, q retrieval.Query) error {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	var (
		missing, other int
		otherModel     string
	)
	sql := `SELECT count(*) FILTER (WHERE c.embedding IS NULL),
			count(*) FILTER (WHERE c.embedding IS NOT NULL AND c.embed_model IS DISTINCT FROM $1),
			coalesce(min(c.embed_model) FILTER (WHERE c.embedding IS NOT NULL AND c.embed_model IS DISTINCT FROM $1), '')
		FROM chunks c JOIN documents d ON d.id = c.document_id
		WHERE ` + filterSQL
	args := append([]any{v.emb.Model()}, filterArgs(q)...)
	if err := v.pool.QueryRow(ctx, sql, args...).Scan(&missing, &other, &otherModel); err != nil {
		return fmt.Errorf("pgstore: check embeddings: %w", err)
	}
	if missing > 0 {
		return fmt.Errorf("%w: %d chunks have no embedding; re-ingest with an embedder", ErrMissingEmbeddings, missing)
	}
	if other > 0 {
		return fmt.Errorf("%w: %d chunks were embedded with %s, the query uses %s; re-ingest", ErrModelMismatch, other, otherModel, v.emb.Model())
	}
	return nil
}
