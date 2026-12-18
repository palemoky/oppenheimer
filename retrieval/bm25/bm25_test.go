package bm25

import (
	"errors"
	"math"
	"sync"
	"testing"

	"github.com/palemoky/oppenheimer/retrieval"
)

func docs() []retrieval.Document {
	return []retrieval.Document{
		{Kind: retrieval.KindRunbook, Source: "a.md", Title: "A", Meta: map[string]string{"alerts": "X"}, Chunks: []retrieval.Chunk{
			{Ord: 0, Heading: "h1", Body: "alpha beta"},
			{Ord: 1, Heading: "h2", Body: "alpha gamma gamma"},
		}},
		{Kind: retrieval.KindPostmortem, Source: "b.md", Title: "B", Chunks: []retrieval.Chunk{
			{Ord: 0, Body: "alpha"},
		}},
	}
}

// 不带标题的块：IndexText 就是正文，手算的分数才对得上。h1、h2 也会被当成词，所以这里另建一份没有节名的。
func plain() []retrieval.Document {
	d := docs()
	for i := range d {
		for j := range d[i].Chunks {
			d[i].Chunks[j].Heading = ""
		}
	}
	return d
}

func TestScoreMatchesFormula(t *testing.T) {
	idx := New(plain())
	// N=3，alpha 出现在 3 块里，beta、gamma 各 1 块；块长 2、3、1，平均 2。
	hits, err := idx.Retrieve(t.Context(), retrieval.Query{Text: "beta", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Source != "a.md" || hits[0].Ord != 0 {
		t.Fatalf("hits = %+v", hits)
	}
	idf := math.Log(1 + (3-1+0.5)/(1+0.5))
	norm := 1.2 * (1 - 0.75 + 0.75*2.0/2.0)
	want := idf * 1 * 2.2 / (1 + norm)
	if math.Abs(hits[0].Score-want) > 1e-9 {
		t.Errorf("score = %v, want %v", hits[0].Score, want)
	}

	hits, err = idx.Retrieve(t.Context(), retrieval.Query{Text: "gamma", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	norm = 1.2 * (1 - 0.75 + 0.75*3.0/2.0)
	want = idf * 2 * 2.2 / (2 + norm)
	if len(hits) != 1 || math.Abs(hits[0].Score-want) > 1e-9 {
		t.Errorf("gamma: %+v, want score %v", hits, want)
	}
}

func TestRareTermsWeighMore(t *testing.T) {
	idx := New(plain())
	hits, err := idx.Retrieve(t.Context(), retrieval.Query{Text: "alpha beta", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 3 || hits[0].Source != "a.md" || hits[0].Ord != 0 {
		t.Fatalf("hits = %+v", hits)
	}
	// alpha 每块都有，分很少但不是负数；最短的那块排在长的前面。
	if hits[1].Source != "b.md" || hits[2].Ord != 1 || hits[2].Score <= 0 {
		t.Errorf("hits = %+v", hits)
	}
}

func TestRepeatedQueryTermsCountOnce(t *testing.T) {
	idx := New(plain())
	once, _ := idx.Retrieve(t.Context(), retrieval.Query{Text: "beta", Limit: 1})
	twice, _ := idx.Retrieve(t.Context(), retrieval.Query{Text: "beta beta", Limit: 1})
	if once[0].Score != twice[0].Score {
		t.Errorf("%v != %v", once[0].Score, twice[0].Score)
	}
}

func TestOptions(t *testing.T) {
	// b=0 时不看长度：alpha 在三块里各出现一次，分数完全一样，按来源和次序排。
	idx := New(plain(), WithB(0), WithK1(2))
	hits, err := idx.Retrieve(t.Context(), retrieval.Query{Text: "alpha", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 3 || hits[0].Score != hits[2].Score {
		t.Fatalf("hits = %+v", hits)
	}
	if hits[0].Source != "a.md" || hits[0].Ord != 0 || hits[1].Ord != 1 || hits[2].Source != "b.md" {
		t.Errorf("tie order = %+v", hits)
	}
}

func TestFilters(t *testing.T) {
	idx := New(docs())
	ctx := t.Context()
	cases := []struct {
		name string
		q    retrieval.Query
		want int
	}{
		{"all", retrieval.Query{Text: "alpha", Limit: 10}, 3},
		{"limit", retrieval.Query{Text: "alpha", Limit: 2}, 2},
		{"kinds", retrieval.Query{Text: "alpha", Limit: 10, Kinds: []retrieval.Kind{retrieval.KindPostmortem}}, 1},
		{"headings", retrieval.Query{Text: "alpha", Limit: 10, ExcludeHeadings: []string{"h1"}}, 2},
		{"sources", retrieval.Query{Text: "alpha", Limit: 10, ExcludeSources: []string{"a.md"}}, 1},
		{"empty query", retrieval.Query{Text: " 。", Limit: 10}, 0},
		{"no match", retrieval.Query{Text: "delta", Limit: 10}, 0},
	}
	for _, c := range cases {
		hits, err := idx.Retrieve(ctx, c.q)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if len(hits) != c.want {
			t.Errorf("%s: %d hits, want %d", c.name, len(hits), c.want)
		}
		for _, h := range hits {
			if h.ChunkID != 0 || h.Title == "" || h.Body == "" {
				t.Errorf("%s: hit = %+v", c.name, h)
			}
			if want := map[string]string{"a.md": "X"}[h.Source]; h.Meta["alerts"] != want {
				t.Errorf("%s: %s meta = %v", c.name, h.Source, h.Meta)
			}
		}
	}
	if _, err := idx.Retrieve(ctx, retrieval.Query{Text: "alpha"}); !errors.Is(err, retrieval.ErrBadLimit) {
		t.Errorf("limit 0: %v", err)
	}
	if New(nil).Len() != 0 {
		t.Error("empty index")
	}
	if hits, err := New(nil).Retrieve(ctx, retrieval.Query{Text: "alpha", Limit: 1}); err != nil || len(hits) != 0 {
		t.Errorf("empty index: %v %v", hits, err)
	}
}

func TestConcurrentRetrieve(t *testing.T) {
	idx := New(docs())
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				if _, err := idx.Retrieve(t.Context(), retrieval.Query{Text: "alpha gamma", Limit: 2}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
}
