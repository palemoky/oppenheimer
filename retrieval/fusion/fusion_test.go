package fusion

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/palemoky/oppenheimer/retrieval"
)

type static struct {
	name  string
	hits  []retrieval.Hit
	err   error
	limit atomic.Int64
}

func (s *static) Name() string { return s.name }

func (s *static) Retrieve(_ context.Context, q retrieval.Query) ([]retrieval.Hit, error) {
	s.limit.Store(int64(q.Limit))
	if s.err != nil {
		return nil, s.err
	}
	return s.hits[:min(len(s.hits), q.Limit)], nil
}

func hit(src string, ord int, id int64) retrieval.Hit {
	return retrieval.Hit{ChunkID: id, Kind: retrieval.KindRunbook, Source: src, Ord: ord, Body: src}
}

func TestFuseRanks(t *testing.T) {
	// a 在两路里各是第 1、第 3；b 是第 2、第 1；c 只在第一路，第 3；d 只在第二路，第 2。
	kw := []retrieval.Hit{hit("a", 0, 1), hit("b", 0, 2), hit("c", 0, 3)}
	bm := []retrieval.Hit{hit("b", 0, 0), hit("d", 0, 0), hit("a", 0, 0)}
	got := Fuse(60, kw, bm)

	want := map[string]float64{
		"a": 1.0/61 + 1.0/63,
		"b": 1.0/62 + 1.0/61,
		"c": 1.0 / 63,
		"d": 1.0 / 62,
	}
	var order []string
	for _, h := range got {
		order = append(order, h.Source)
		if math.Abs(h.Score-want[h.Source]) > 1e-12 {
			t.Errorf("%s: score %v, want %v", h.Source, h.Score, want[h.Source])
		}
	}
	if !slices.Equal(order, []string{"b", "a", "d", "c"}) {
		t.Errorf("order = %v", order)
	}
	// 合并按 (Kind, Source, Ord)：BM25 那一路的 ChunkID 是 0，字段取库里那一路的。
	for _, h := range got {
		if h.Source != "d" && h.ChunkID == 0 {
			t.Errorf("%s lost its ChunkID", h.Source)
		}
	}
}

func TestFuseTieBreak(t *testing.T) {
	// x 和 y 的分数相同（各在一路里第 1），按最好的名次相同，再按 Key 排。
	got := Fuse(60, []retrieval.Hit{hit("y", 0, 1)}, []retrieval.Hit{hit("x", 0, 2)})
	if got[0].Source != "x" || got[1].Source != "y" {
		t.Errorf("order = %v, %v", got[0].Source, got[1].Source)
	}
	// 同一篇的不同块是不同的 Key。
	got = Fuse(60, []retrieval.Hit{hit("x", 0, 1), hit("x", 1, 2)})
	if len(got) != 2 {
		t.Errorf("got %d hits", len(got))
	}
	if len(Fuse(60)) != 0 {
		t.Error("no lists")
	}
}

func TestRetrieve(t *testing.T) {
	a := &static{name: "a", hits: []retrieval.Hit{hit("1", 0, 1), hit("2", 0, 2), hit("3", 0, 3)}}
	b := &static{name: "b", hits: []retrieval.Hit{hit("3", 0, 0), hit("2", 0, 0)}}
	f, err := New("hybrid", []retrieval.Retriever{a, b}, WithDepth(10))
	if err != nil {
		t.Fatal(err)
	}
	if f.Name() != "hybrid" {
		t.Error(f.Name())
	}
	got, err := f.Retrieve(t.Context(), retrieval.Query{Text: "q", Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Source != "2" && got[0].Source != "3" {
		t.Errorf("got %+v", got)
	}
	if a.limit.Load() != 10 || b.limit.Load() != 10 {
		t.Errorf("depth not used: %d %d", a.limit.Load(), b.limit.Load())
	}
	if _, err := f.Retrieve(t.Context(), retrieval.Query{Text: "q"}); !errors.Is(err, retrieval.ErrBadLimit) {
		t.Errorf("limit 0: %v", err)
	}
}

func TestRetrieveFailsWhenAnyPartFails(t *testing.T) {
	boom := errors.New("boom")
	a := &static{name: "a", hits: []retrieval.Hit{hit("1", 0, 1)}}
	b := &static{name: "b", err: boom}
	f, err := New("hybrid", []retrieval.Retriever{a, b})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Retrieve(t.Context(), retrieval.Query{Text: "q", Limit: 5}); !errors.Is(err, boom) {
		t.Errorf("err = %v", err)
	}
}

type reverse struct{}

func (reverse) Rerank(_ context.Context, _ string, hits []retrieval.Hit) ([]retrieval.Hit, error) {
	out := slices.Clone(hits)
	slices.Reverse(out)
	return out, nil
}

func TestReranker(t *testing.T) {
	a := &static{name: "a", hits: []retrieval.Hit{hit("1", 0, 1), hit("2", 0, 2)}}
	f, err := New("r", []retrieval.Retriever{a}, WithReranker(reverse{}), WithK(1))
	if err != nil {
		t.Fatal(err)
	}
	got, err := f.Retrieve(t.Context(), retrieval.Query{Text: "q", Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Source != "2" {
		t.Errorf("got %+v", got)
	}
}

func TestNewRejectsBadParameters(t *testing.T) {
	if _, err := New("x", nil); err == nil {
		t.Error("no parts")
	}
	a := &static{name: "a"}
	if _, err := New("x", []retrieval.Retriever{a}, WithDepth(0)); err == nil {
		t.Error("depth 0")
	}
}

func TestConcurrentRetrieve(t *testing.T) {
	a := &static{name: "a", hits: []retrieval.Hit{hit("1", 0, 1), hit("2", 0, 2)}}
	b := &static{name: "b", hits: []retrieval.Hit{hit("2", 0, 0)}}
	f, err := New("h", []retrieval.Retriever{a, b})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50 {
				if _, err := f.Retrieve(t.Context(), retrieval.Query{Text: "q", Limit: 2}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
}
