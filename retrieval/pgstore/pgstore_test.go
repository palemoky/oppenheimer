package pgstore

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/embed/fake"
	"github.com/palemoky/oppenheimer/retrieval/internal/pgtest"
)

// countingEmbedder 记下生成过几段向量，fail 里的文字让它报错。
type countingEmbedder struct {
	*fake.Embedder
	n    atomic.Int64
	fail string
}

func newCounting() *countingEmbedder { return &countingEmbedder{Embedder: fake.New(EmbeddingDim, "")} }

func (e *countingEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	for _, t := range texts {
		if e.fail != "" && strings.Contains(t, e.fail) {
			return nil, errors.New("boom")
		}
	}
	e.n.Add(int64(len(texts)))
	return e.Embedder.Embed(ctx, texts)
}

func doc(kind retrieval.Kind, source, title string, sections ...string) retrieval.Document {
	d := retrieval.Document{Kind: kind, Source: source, Title: title, Meta: map[string]string{"alerts": "A,B"}}
	for i := 0; i+1 < len(sections); i += 2 {
		d.Chunks = append(d.Chunks, retrieval.Chunk{Ord: len(d.Chunks), Heading: sections[i], Context: title, Body: sections[i+1]})
	}
	return d
}

func corpus() []retrieval.Document {
	return []retrieval.Document{
		doc(retrieval.KindRunbook, "docs/runbooks/mysql-connections.md", "MySQL 连接数接近上限",
			"先看什么", "看 processlist 里谁占着连接",
			"常见的原因和各自的处理", "应用撞到上限时报 1203 max_user_connections",
			"历史", "s023 里连接被顶满"),
		doc(retrieval.KindRunbook, "docs/runbooks/redis-down.md", "Redis 不可用",
			"先看什么", "redis_up 是 0，看哨兵",
			"历史", "s010 里 Redis 主节点被杀"),
		doc(retrieval.KindRunbook, "docs/runbooks/payment-backlog.md", "支付结果慢",
			"常见的原因和各自的处理", "支付成功了但订单一直是待支付，看支付结果的消费者"),
	}
}

func newStore(t *testing.T, emb retrieval.Embedder) (*Store, *pgxpool.Pool) {
	t.Helper()
	pool := pgtest.New(t)
	s, err := New(pool, emb)
	if err != nil {
		t.Fatal(err)
	}
	return s, pool
}

func chunkIDs(t *testing.T, pool *pgxpool.Pool) []int64 {
	t.Helper()
	rows, err := pool.Query(t.Context(), `SELECT id FROM chunks ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	return ids
}

func TestSyncIsIdempotent(t *testing.T) {
	t.Parallel()
	emb := newCounting()
	s, pool := newStore(t, emb)
	ctx := t.Context()

	st, err := s.Sync(ctx, retrieval.KindRunbook, corpus())
	if err != nil {
		t.Fatal(err)
	}
	if st.Written != 3 || st.Chunks != 6 || st.Embedded != 6 || st.Unchanged != 0 {
		t.Errorf("first sync = %+v", st)
	}
	before := chunkIDs(t, pool)

	st, err = s.Sync(ctx, retrieval.KindRunbook, corpus())
	if err != nil {
		t.Fatal(err)
	}
	if st.Unchanged != 3 || st.Written != 0 || st.Deleted != 0 {
		t.Errorf("second sync = %+v", st)
	}
	if emb.n.Load() != 6 {
		t.Errorf("embedded %d texts, want 6", emb.n.Load())
	}
	if after := chunkIDs(t, pool); !slices.Equal(before, after) {
		t.Errorf("chunks rewritten: %v -> %v", before, after)
	}

	got, err := s.Documents(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := corpus()
	slices.SortFunc(want, func(a, b retrieval.Document) int { return strings.Compare(a.Source, b.Source) })
	if len(got) != len(want) {
		t.Fatalf("Documents = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Source != want[i].Source || got[i].Title != want[i].Title || !slices.Equal(got[i].Chunks, want[i].Chunks) || got[i].Meta["alerts"] != "A,B" {
			t.Errorf("document %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestSyncReplacesChangedDocumentAndReusesVectors(t *testing.T) {
	t.Parallel()
	emb := newCounting()
	s, pool := newStore(t, emb)
	ctx := t.Context()
	if _, err := s.Sync(ctx, retrieval.KindRunbook, corpus()); err != nil {
		t.Fatal(err)
	}

	docs := corpus()
	// 改一节、在最前面插一节：原来的三块里两块的内容没变，只是挪了位置，向量照样沿用。
	d := &docs[0]
	d.Chunks[2].Body = "s023 和 s028 里连接被顶满"
	d.Chunks = append([]retrieval.Chunk{{Heading: "这条告警在说什么", Context: d.Title, Body: "连接数超过 80%"}}, d.Chunks...)
	for i := range d.Chunks {
		d.Chunks[i].Ord = i
	}
	emb.n.Store(0)
	st, err := s.Sync(ctx, retrieval.KindRunbook, docs)
	if err != nil {
		t.Fatal(err)
	}
	if st.Written != 1 || st.Unchanged != 2 || st.Chunks != 4 || st.Embedded != 2 || st.Reused != 2 {
		t.Errorf("sync = %+v", st)
	}
	if emb.n.Load() != 2 {
		t.Errorf("embedded %d texts, want 2", emb.n.Load())
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM chunks c JOIN documents d ON d.id = c.document_id
		WHERE d.source = 'docs/runbooks/mysql-connections.md'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 4 {
		t.Errorf("chunks = %d, want 4", n)
	}
	// 沿用的向量和重新算的一样。
	var same bool
	if err := pool.QueryRow(ctx, `SELECT bool_and(embedding IS NOT NULL AND embed_model = $1) FROM chunks`, emb.Model()).Scan(&same); err != nil {
		t.Fatal(err)
	}
	if !same {
		t.Error("some chunks lost their vectors")
	}
	hits, err := mustVector(t, pool, emb).Retrieve(ctx, retrieval.Query{Text: docs[0].Chunks[2].IndexText(), Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Heading != "常见的原因和各自的处理" || hits[0].Score < 0.999 {
		t.Errorf("reused vector does not match: %+v", hits)
	}
}

func TestSyncDeletesMissingDocumentsOfTheSameKindOnly(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t, nil)
	ctx := t.Context()
	if _, err := s.Sync(ctx, retrieval.KindRunbook, corpus()); err != nil {
		t.Fatal(err)
	}
	pm := []retrieval.Document{doc(retrieval.KindPostmortem, "docs/postmortems/p.md", "复盘", "根因", "连接被顶满")}
	if _, err := s.Sync(ctx, retrieval.KindPostmortem, pm); err != nil {
		t.Fatal(err)
	}

	st, err := s.Sync(ctx, retrieval.KindRunbook, corpus()[1:])
	if err != nil {
		t.Fatal(err)
	}
	if st.Deleted != 1 || st.Unchanged != 2 {
		t.Errorf("sync = %+v", st)
	}
	var docs, chunks int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM documents), (SELECT count(*) FROM chunks)`).Scan(&docs, &chunks); err != nil {
		t.Fatal(err)
	}
	if docs != 3 || chunks != 4 {
		t.Errorf("documents = %d, chunks = %d, want 3 and 4", docs, chunks)
	}

	// 空的一批：这一类全删。
	st, err = s.Sync(ctx, retrieval.KindRunbook, nil)
	if err != nil {
		t.Fatal(err)
	}
	if st.Deleted != 2 {
		t.Errorf("sync = %+v", st)
	}
}

func TestSyncSkipsDocumentWhoseEmbeddingFails(t *testing.T) {
	t.Parallel()
	emb := newCounting()
	s, pool := newStore(t, emb)
	ctx := t.Context()
	if _, err := s.Sync(ctx, retrieval.KindRunbook, corpus()); err != nil {
		t.Fatal(err)
	}

	docs := corpus()
	docs[0].Chunks[0].Body = "POISON 改了的内容"
	docs = append(docs, doc(retrieval.KindRunbook, "docs/runbooks/new.md", "新的", "先看什么", "POISON 新文档"))
	emb.fail = "POISON"
	st, err := s.Sync(ctx, retrieval.KindRunbook, docs)
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("err = %v", err)
	}
	if !slices.Equal(st.Failed, []string{"docs/runbooks/mysql-connections.md", "docs/runbooks/new.md"}) {
		t.Errorf("failed = %v", st.Failed)
	}
	// 新文档没有入库；改了的那篇还是原来的样子。
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM documents WHERE source = 'docs/runbooks/new.md'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Error("document with failed embedding was written")
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM chunks WHERE body LIKE 'POISON%'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Error("changed document was replaced despite failed embedding")
	}

	// 好了之后再来一次，补上。
	emb.fail = ""
	st, err = s.Sync(ctx, retrieval.KindRunbook, docs)
	if err != nil {
		t.Fatal(err)
	}
	if st.Written != 2 {
		t.Errorf("retry sync = %+v", st)
	}
}

func TestSyncRejectsBadInput(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t, nil)
	ctx := t.Context()
	dup := corpus()
	dup[1].Source = dup[0].Source
	wrongKind := corpus()
	wrongKind[0].Kind = retrieval.KindPostmortem
	badOrd := corpus()
	badOrd[0].Chunks[1].Ord = 5
	for name, docs := range map[string][]retrieval.Document{"dup": dup, "kind": wrongKind, "ord": badOrd} {
		if _, err := s.Sync(ctx, retrieval.KindRunbook, docs); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestNewRejectsWrongDimension(t *testing.T) {
	if _, err := New(nil, fake.New(8, "")); err == nil {
		t.Error("New accepted an 8-dimensional embedder")
	}
	if _, err := NewVector(nil, fake.New(8, "")); err == nil {
		t.Error("NewVector accepted an 8-dimensional embedder")
	}
	if _, err := NewVector(nil, nil); err == nil {
		t.Error("NewVector accepted nil")
	}
}

func sources(hits []retrieval.Hit) []string {
	var out []string
	for _, h := range hits {
		out = append(out, h.Source+"#"+h.Heading)
	}
	return out
}

func mustVector(t *testing.T, pool *pgxpool.Pool, emb retrieval.Embedder) *Vector {
	t.Helper()
	v, err := NewVector(pool, emb)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestRetrieversAndFilters(t *testing.T) {
	t.Parallel()
	emb := newCounting()
	s, pool := newStore(t, emb)
	ctx := t.Context()
	if _, err := s.Sync(ctx, retrieval.KindRunbook, corpus()); err != nil {
		t.Fatal(err)
	}
	pm := []retrieval.Document{doc(retrieval.KindPostmortem, "docs/postmortems/p.md", "复盘 s023", "根因", "max_user_connections 被顶满，报 1203")}
	if _, err := s.Sync(ctx, retrieval.KindPostmortem, pm); err != nil {
		t.Fatal(err)
	}

	for _, r := range []retrieval.Retriever{NewKeyword(pool), mustVector(t, pool, emb)} {
		t.Run(r.Name(), func(t *testing.T) {
			q := retrieval.Query{Text: "报 1203 max_user_connections", Limit: 10}
			hits, err := r.Retrieve(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			if len(hits) < 2 {
				t.Fatalf("hits = %v", sources(hits))
			}
			top2 := sources(hits[:2])
			slices.Sort(top2)
			want := []string{"docs/postmortems/p.md#根因", "docs/runbooks/mysql-connections.md#常见的原因和各自的处理"}
			if !slices.Equal(top2, want) {
				t.Errorf("top 2 = %v", top2)
			}
			for i := 1; i < len(hits); i++ {
				if hits[i].Score > hits[i-1].Score {
					t.Errorf("not sorted: %v", hits)
				}
			}
			h := hits[0]
			if h.ChunkID == 0 || h.Title == "" || h.Body == "" || h.Kind == "" || h.Meta["alerts"] != "A,B" {
				t.Errorf("hit missing fields: %+v", h)
			}

			check := func(name string, q retrieval.Query, ok func(retrieval.Hit) bool) {
				t.Helper()
				hits, err := r.Retrieve(ctx, q)
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				if len(hits) == 0 {
					t.Fatalf("%s: no hits", name)
				}
				for _, h := range hits {
					if !ok(h) {
						t.Errorf("%s: unexpected hit %s", name, h.Source+"#"+h.Heading)
					}
				}
			}
			kq := q
			kq.Kinds = []retrieval.Kind{retrieval.KindPostmortem}
			check("kinds", kq, func(h retrieval.Hit) bool { return h.Kind == retrieval.KindPostmortem })
			kq.Kinds = []retrieval.Kind{retrieval.KindPostmortem, retrieval.KindRunbook}
			check("both kinds", kq, func(retrieval.Hit) bool { return true })
			hq := q
			hq.ExcludeHeadings = []string{"常见的原因和各自的处理", "历史"}
			check("headings", hq, func(h retrieval.Hit) bool {
				return h.Heading != "常见的原因和各自的处理" && h.Heading != "历史"
			})
			sq := q
			sq.ExcludeSources = []string{"docs/postmortems/p.md"}
			check("sources", sq, func(h retrieval.Hit) bool { return h.Source != "docs/postmortems/p.md" })
			empty := q
			empty.ExcludeHeadings, empty.ExcludeSources, empty.Kinds = []string{}, []string{}, []retrieval.Kind{}
			check("empty filters", empty, func(retrieval.Hit) bool { return true })

			lq := q
			lq.Limit = 1
			if hits, err := r.Retrieve(ctx, lq); err != nil || len(hits) != 1 {
				t.Errorf("limit 1: %v, %v", hits, err)
			}
			for _, text := range []string{"", "  ", "，。！"} {
				if r.Name() == "vector" && text == "，。！" {
					continue // 向量检索不分词，标点也是一句查询
				}
				hits, err := r.Retrieve(ctx, retrieval.Query{Text: text, Limit: 5})
				if err != nil || len(hits) != 0 {
					t.Errorf("query %q: %v, %v", text, hits, err)
				}
			}
			if _, err := r.Retrieve(ctx, retrieval.Query{Text: "x", Limit: 0}); !errors.Is(err, retrieval.ErrBadLimit) {
				t.Errorf("limit 0: %v", err)
			}
		})
	}
}

func TestKeywordMatchesChineseBigrams(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t, nil)
	ctx := t.Context()
	if _, err := s.Sync(ctx, retrieval.KindRunbook, corpus()); err != nil {
		t.Fatal(err)
	}
	hits, err := NewKeyword(pool).Retrieve(ctx, retrieval.Query{Text: "订单一直待支付", Limit: 3})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) == 0 || hits[0].Source != "docs/runbooks/payment-backlog.md" {
		t.Errorf("hits = %v", sources(hits))
	}
	// 驼峰拆出来的一段也能搜到整体。
	hits, err = NewKeyword(pool).Retrieve(ctx, retrieval.Query{Text: "connections", Limit: 3})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) == 0 || hits[0].Source != "docs/runbooks/mysql-connections.md" {
		t.Errorf("hits = %v", sources(hits))
	}
}

func TestVectorRefusesMissingOrForeignEmbeddings(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t, nil)
	ctx := t.Context()
	if _, err := s.Sync(ctx, retrieval.KindRunbook, corpus()); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM chunks WHERE embedding IS NULL AND embed_model IS NULL`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 6 {
		t.Errorf("chunks without embedding = %d, want 6", n)
	}
	v := mustVector(t, pool, fake.New(EmbeddingDim, ""))
	if _, err := v.Retrieve(ctx, retrieval.Query{Text: "连接", Limit: 5}); !errors.Is(err, ErrMissingEmbeddings) {
		t.Errorf("err = %v", err)
	}
	// 排除掉没有向量的那些来源之后就没有问题了：核对的是参与检索的分块。
	q := retrieval.Query{Text: "连接", Limit: 5, Kinds: []retrieval.Kind{retrieval.KindPostmortem}}
	if _, err := v.Retrieve(ctx, q); err != nil {
		t.Errorf("err = %v", err)
	}

	// 用模型 a 入库，用模型 b 查。
	sa, err := New(pool, fake.New(EmbeddingDim, "fake-a"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sa.Sync(ctx, retrieval.KindRunbook, corpus()); err != nil {
		t.Fatal(err)
	}
	vb := mustVector(t, pool, fake.New(EmbeddingDim, "fake-b"))
	if _, err := vb.Retrieve(ctx, retrieval.Query{Text: "连接", Limit: 5}); !errors.Is(err, ErrModelMismatch) {
		t.Errorf("err = %v", err)
	}
	if _, err := mustVector(t, pool, fake.New(EmbeddingDim, "fake-a")).Retrieve(ctx, retrieval.Query{Text: "连接", Limit: 5}); err != nil {
		t.Errorf("same model: %v", err)
	}
}

func TestTextSearchEscaping(t *testing.T) {
	t.Parallel()
	pool := pgtest.New(t)
	ctx := t.Context()
	lexemes := []string{"it's", "a:b", `c\d`, "x y", "!&|()", "''", `\`, "连接", "plain", "a:*", "<->"}
	tsv := tsvectorText(append(slices.Clone(lexemes), "plain"))

	var got []string
	if err := pool.QueryRow(ctx, `SELECT tsvector_to_array($1::text::tsvector)`, tsv).Scan(&got); err != nil {
		t.Fatalf("parse %q: %v", tsv, err)
	}
	want := slices.Clone(lexemes)
	slices.Sort(want)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("round trip = %q, want %q", got, want)
	}
	var positions string
	if err := pool.QueryRow(ctx, `SELECT $1::text::tsvector::text`, tsv).Scan(&positions); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(positions, "'plain':9,12") {
		t.Errorf("positions lost: %s", positions)
	}

	for _, lx := range lexemes {
		var match bool
		if err := pool.QueryRow(ctx, `SELECT $1::text::tsvector @@ $2::text::tsquery`, tsv, tsqueryText([]string{lx})).Scan(&match); err != nil {
			t.Fatalf("query %q: %v", lx, err)
		}
		if !match {
			t.Errorf("%q does not match itself", lx)
		}
	}
	var match bool
	if err := pool.QueryRow(ctx, `SELECT $1::text::tsvector @@ $2::text::tsquery`, tsvectorText([]string{"a"}), tsqueryText([]string{"a:*"})).Scan(&match); err != nil {
		t.Fatal(err)
	}
	if match {
		t.Error("a:* was taken as a prefix query")
	}
	if tsqueryText(nil) != "" || tsvectorText(nil) != "" {
		t.Error("empty input")
	}
	if got := tsqueryText([]string{"a", "b", "a"}); got != "'a' | 'b'" {
		t.Errorf("tsquery = %q", got)
	}
}

func TestConcurrentSyncAndRetrieve(t *testing.T) {
	t.Parallel()
	emb := newCounting()
	s, pool := newStore(t, emb)
	ctx := t.Context()
	if _, err := s.Sync(ctx, retrieval.KindRunbook, corpus()); err != nil {
		t.Fatal(err)
	}
	kw, vec := NewKeyword(pool), mustVector(t, pool, emb)

	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := range 4 {
		wg.Go(func() {
			docs := corpus()
			docs[0].Chunks[0].Body += strings.Repeat("!", i)
			if _, err := s.Sync(ctx, retrieval.KindRunbook, docs); err != nil {
				errs <- err
			}
		})
		wg.Go(func() {
			for range 5 {
				for _, r := range []retrieval.Retriever{kw, vec} {
					hits, err := r.Retrieve(ctx, retrieval.Query{Text: "连接 1203", Limit: 5})
					if err != nil {
						errs <- err
						return
					}
					// 换分块在一个事务里：任何时候都看得到这篇文档，不会是半篇。
					if len(hits) == 0 {
						errs <- errors.New("no hits during sync")
					}
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM chunks`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 6 {
		t.Errorf("chunks = %d after concurrent syncs, want 6", n)
	}
}
