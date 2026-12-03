// Package pgstore 是 Postgres 上的存取：入库、关键词检索、向量检索（设计文档 6b 检索第 5、6 节）。
package pgstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgvector/pgvector-go"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/tokenize"
)

// EmbeddingDim 是表里向量列的维数（迁移里的 vector(1024)，bge-m3 的维数）。
const EmbeddingDim = 1024

// 单条语句、单篇文档的时限。三百多块的库上这些语句都是毫秒级的，超过这么久就是库出了问题，
// 不如早点报错。
const (
	docTimeout   = 30 * time.Second
	queryTimeout = 10 * time.Second
)

// Store 负责入库。可以并发调用。
type Store struct {
	pool *pgxpool.Pool
	emb  retrieval.Embedder
}

// New 返回一个 Store。emb 可以为 nil：只做关键词检索时不生成向量，embedding 列为空。
func New(pool *pgxpool.Pool, emb retrieval.Embedder) (*Store, error) {
	if emb != nil && emb.Dim() != EmbeddingDim {
		return nil, fmt.Errorf("pgstore: embedder %s has %d dimensions, the table has %d", emb.Model(), emb.Dim(), EmbeddingDim)
	}
	return &Store{pool: pool, emb: emb}, nil
}

// SyncStats 是一次 Sync 做了什么。
type SyncStats struct {
	// Unchanged 是内容没变、整篇跳过的文档数；Written 是新写入或换掉了分块的文档数。
	Unchanged, Written int
	// Deleted 是这一类里不在传入的文档之中、被删掉的文档数。
	Deleted int
	// Chunks 是写入的分块数；Embedded 是其中新生成向量的，Reused 是沿用了原来的向量的。
	Chunks, Embedded, Reused int
	// Failed 是向量生成失败、没有入库的文档。
	Failed []string
}

// Sync 让库里 kind 这一类的内容和 docs 一致：之后库里这一类只剩 docs 里的这些文档（设计 5.3 节）。
//
//   - 幂等：内容（含向量模型名、分好的词）的哈希没变的文档整篇跳过。
//   - 变了的文档在一个事务里换掉它的全部分块，读的一方看不到半篇。
//   - 向量只为内容变了的分块重新生成，没变的沿用库里原来的（按分块的哈希对上，不管它排第几）。
//   - 一篇文档的向量生成失败时，这篇不入库（库里保留它原来的样子），其余的照做，最后返回错误。
//     不写入“有正文没有向量”的半成品，否则向量检索会悄悄漏掉它。
func (s *Store) Sync(ctx context.Context, kind retrieval.Kind, docs []retrieval.Document) (SyncStats, error) {
	var stats SyncStats
	if err := validate(kind, docs); err != nil {
		return stats, err
	}
	var errs []error
	for _, doc := range docs {
		if err := s.syncDoc(ctx, doc, &stats); err != nil {
			if ctx.Err() != nil {
				return stats, fmt.Errorf("pgstore: sync %s: %w", doc.Source, err)
			}
			stats.Failed = append(stats.Failed, doc.Source)
			errs = append(errs, fmt.Errorf("pgstore: sync %s: %w", doc.Source, err))
		}
	}

	sources := make([]string, 0, len(docs))
	for _, d := range docs {
		sources = append(sources, d.Source)
	}
	dctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	tag, err := s.pool.Exec(dctx, `DELETE FROM documents WHERE kind = $1 AND NOT (source = ANY($2::text[]))`, string(kind), sources)
	if err != nil {
		errs = append(errs, fmt.Errorf("pgstore: delete stale %s documents: %w", kind, err))
	} else {
		stats.Deleted = int(tag.RowsAffected())
	}
	return stats, errors.Join(errs...)
}

func validate(kind retrieval.Kind, docs []retrieval.Document) error {
	seen := make(map[string]struct{}, len(docs))
	for _, d := range docs {
		if d.Kind != kind {
			return fmt.Errorf("pgstore: document %s has kind %q, syncing %q", d.Source, d.Kind, kind)
		}
		if d.Source == "" {
			return fmt.Errorf("pgstore: a %s document has no source", kind)
		}
		if _, ok := seen[d.Source]; ok {
			return fmt.Errorf("pgstore: duplicate source %s", d.Source)
		}
		seen[d.Source] = struct{}{}
		for i, c := range d.Chunks {
			if c.Ord != i {
				return fmt.Errorf("pgstore: %s: chunk %d has Ord %d", d.Source, i, c.Ord)
			}
		}
	}
	return nil
}

func (s *Store) model() string {
	if s.emb == nil {
		return ""
	}
	return s.emb.Model()
}

type preparedChunk struct {
	retrieval.Chunk
	hash   []byte
	tokens string
	vector *string // 向量的文本形式，nil 是没有向量
}

func (s *Store) syncDoc(ctx context.Context, doc retrieval.Document, stats *SyncStats) error {
	model := s.model()
	chunks := make([]preparedChunk, len(doc.Chunks))
	for i, c := range doc.Chunks {
		text := c.IndexText()
		chunks[i] = preparedChunk{Chunk: c, hash: chunkHash(model, text), tokens: tsvectorText(tokenize.Tokens(text))}
	}
	hash := docHash(doc, model, chunks)

	qctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	var (
		id      int64
		oldHash []byte
	)
	err := s.pool.QueryRow(qctx, `SELECT id, content_hash FROM documents WHERE kind = $1 AND source = $2`,
		string(doc.Kind), doc.Source).Scan(&id, &oldHash)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		id = 0
	case err != nil:
		return fmt.Errorf("look up document: %w", err)
	case bytes.Equal(oldHash, hash):
		stats.Unchanged++
		return nil
	}

	embedded, reused, err := s.embed(ctx, id, chunks)
	if err != nil {
		return err
	}
	if err := s.write(ctx, doc, hash, chunks); err != nil {
		return err
	}
	stats.Written++
	stats.Chunks += len(chunks)
	stats.Embedded += embedded
	stats.Reused += reused
	return nil
}

// embed 给 chunks 填上向量：库里同一篇文档、同一个模型、同样哈希的块沿用原来的，其余的生成。
func (s *Store) embed(ctx context.Context, docID int64, chunks []preparedChunk) (embedded, reused int, err error) {
	if s.emb == nil || len(chunks) == 0 {
		return 0, 0, nil
	}
	cache := map[string]string{}
	if docID != 0 {
		cache, err = s.cachedVectors(ctx, docID)
		if err != nil {
			return 0, 0, err
		}
	}
	var (
		need  []int
		texts []string
	)
	for i := range chunks {
		if v, ok := cache[string(chunks[i].hash)]; ok {
			chunks[i].vector = &v
			reused++
			continue
		}
		need = append(need, i)
		texts = append(texts, chunks[i].IndexText())
	}
	if len(need) == 0 {
		return 0, reused, nil
	}
	vecs, err := s.emb.Embed(ctx, texts)
	if err != nil {
		return 0, 0, fmt.Errorf("embed: %w", err)
	}
	if len(vecs) != len(texts) {
		return 0, 0, fmt.Errorf("embed: got %d vectors for %d texts", len(vecs), len(texts))
	}
	for j, i := range need {
		if len(vecs[j]) != EmbeddingDim {
			return 0, 0, fmt.Errorf("embed: chunk %d: got %d dimensions, want %d", i, len(vecs[j]), EmbeddingDim)
		}
		v := pgvector.NewVector(vecs[j]).String()
		chunks[i].vector = &v
	}
	return len(need), reused, nil
}

func (s *Store) cachedVectors(ctx context.Context, docID int64) (map[string]string, error) {
	qctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	rows, err := s.pool.Query(qctx, `SELECT content_hash, embedding::text FROM chunks
		WHERE document_id = $1 AND embedding IS NOT NULL AND embed_model = $2`, docID, s.model())
	if err != nil {
		return nil, fmt.Errorf("load cached vectors: %w", err)
	}
	cache := map[string]string{}
	for rows.Next() {
		var (
			h []byte
			v string
		)
		if err := rows.Scan(&h, &v); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan cached vector: %w", err)
		}
		cache[string(h)] = v
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("load cached vectors: %w", err)
	}
	return cache, nil
}

func (s *Store) write(ctx context.Context, doc retrieval.Document, hash []byte, chunks []preparedChunk) error {
	wctx, cancel := context.WithTimeout(ctx, docTimeout)
	defer cancel()
	meta := doc.Meta
	if meta == nil {
		meta = map[string]string{} // nil 会写成 JSON 的 null
	}
	var model *string
	if m := s.model(); m != "" {
		model = &m
	}
	return pgx.BeginFunc(wctx, s.pool, func(tx pgx.Tx) error {
		var id int64
		err := tx.QueryRow(wctx, `INSERT INTO documents (kind, source, title, meta, content_hash)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (kind, source) DO UPDATE
			SET title = EXCLUDED.title, meta = EXCLUDED.meta, content_hash = EXCLUDED.content_hash, updated_at = now()
			RETURNING id`,
			string(doc.Kind), doc.Source, doc.Title, meta, hash).Scan(&id)
		if err != nil {
			return fmt.Errorf("upsert document: %w", err)
		}
		if _, err := tx.Exec(wctx, `DELETE FROM chunks WHERE document_id = $1`, id); err != nil {
			return fmt.Errorf("delete old chunks: %w", err)
		}
		batch := &pgx.Batch{}
		for _, c := range chunks {
			var m *string
			if c.vector != nil {
				m = model
			}
			batch.Queue(`INSERT INTO chunks (document_id, ord, heading, context, body, tokens, embedding, embed_model, content_hash)
				VALUES ($1, $2, $3, $4, $5, $6::text::tsvector, $7::text::vector, $8, $9)`,
				id, c.Ord, c.Heading, c.Context, c.Body, c.tokens, c.vector, m, c.hash)
		}
		if err := tx.SendBatch(wctx, batch).Close(); err != nil {
			return fmt.Errorf("insert chunks: %w", err)
		}
		return nil
	})
}

// chunkHash 是一块建索引用的文字加模型名的哈希：换模型等于全部重算。
func chunkHash(model, text string) []byte {
	h := sha256.New()
	writeField(h, model)
	writeField(h, text)
	return h.Sum(nil)
}

// docHash 覆盖一篇文档入库后的全部内容：标题、属性、每一块的原文和哈希，以及分好的词。
// 把分好的词也算进去，是为了改了 tokenize 的规则之后重新入库时 tsvector 会跟着重写，
// 不用另记一个“分词规则的版本号”、改规则时又忘了加一。
func docHash(doc retrieval.Document, model string, chunks []preparedChunk) []byte {
	h := sha256.New()
	writeField(h, string(doc.Kind))
	writeField(h, doc.Source)
	writeField(h, doc.Title)
	writeField(h, model)
	for _, k := range slices.Sorted(maps.Keys(doc.Meta)) {
		writeField(h, k)
		writeField(h, doc.Meta[k])
	}
	for _, c := range chunks {
		writeField(h, c.Heading)
		writeField(h, c.Context)
		writeField(h, c.Body)
		writeField(h, c.tokens)
	}
	return h.Sum(nil)
}

// writeField 写入长度再写入内容，免得 ("ab","c") 和 ("a","bc") 得到同一个哈希。
func writeField(h interface{ Write([]byte) (int, error) }, s string) {
	_, _ = h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(s))))
	_, _ = h.Write([]byte(s))
}

// Documents 返回库里 kinds 这几类（空的是全部）的全部文档和分块，按来源和次序排好。
// 进程内的 BM25 从这里取语料：和库里两路索引的是同一批分块，ChunkID 不同但 (Kind, Source, Ord) 对得上。
func (s *Store) Documents(ctx context.Context, kinds []retrieval.Kind) ([]retrieval.Document, error) {
	return documents(ctx, s.pool, kinds)
}

func documents(ctx context.Context, pool *pgxpool.Pool, kinds []retrieval.Kind) ([]retrieval.Document, error) {
	qctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	rows, err := pool.Query(qctx, `SELECT d.kind, d.source, d.title, d.meta, c.ord, c.heading, c.context, c.body
		FROM documents d JOIN chunks c ON c.document_id = d.id
		WHERE cardinality($1::text[]) = 0 OR d.kind = ANY($1::text[])
		ORDER BY d.kind, d.source, c.ord`, kindStrings(kinds))
	if err != nil {
		return nil, fmt.Errorf("pgstore: load documents: %w", err)
	}
	var out []retrieval.Document
	for rows.Next() {
		var (
			kind, source, title string
			meta                map[string]string
			c                   retrieval.Chunk
		)
		if err := rows.Scan(&kind, &source, &title, &meta, &c.Ord, &c.Heading, &c.Context, &c.Body); err != nil {
			rows.Close()
			return nil, fmt.Errorf("pgstore: scan document: %w", err)
		}
		if n := len(out); n == 0 || out[n-1].Kind != retrieval.Kind(kind) || out[n-1].Source != source {
			out = append(out, retrieval.Document{Kind: retrieval.Kind(kind), Source: source, Title: title, Meta: meta})
		}
		last := &out[len(out)-1]
		last.Chunks = append(last.Chunks, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgstore: load documents: %w", err)
	}
	return out, nil
}
