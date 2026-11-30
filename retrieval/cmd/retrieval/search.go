package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/bm25"
	"github.com/palemoky/oppenheimer/retrieval/fusion"
	"github.com/palemoky/oppenheimer/retrieval/pgstore"
)

// methods 是能选的做法，也是设计 7.3 节列的五种对比。
var methodNames = []string{"keyword", "bm25", "vector", "hybrid", "hybrid-bm25"}

// methodSet 按需建各种做法：BM25 要先从库里读出语料，向量要先连上 Ollama，用不到的不建。
type methodSet struct {
	pool  *pgxpool.Pool
	kinds []retrieval.Kind
	emb   retrieval.Embedder
	bm    *bm25.Index
}

func (m *methodSet) get(ctx context.Context, name string) (retrieval.Retriever, error) {
	switch name {
	case "keyword":
		return pgstore.NewKeyword(m.pool), nil
	case "bm25":
		if m.bm == nil {
			docs, err := pgstore.New(m.pool, nil)
			if err != nil {
				return nil, err
			}
			all, err := docs.Documents(ctx, m.kinds)
			if err != nil {
				return nil, err
			}
			m.bm = bm25.New(all)
		}
		return m.bm, nil
	case "vector":
		if m.emb == nil {
			emb, err := openEmbedder(ctx)
			if err != nil {
				return nil, err
			}
			m.emb = emb
		}
		return pgstore.NewVector(m.pool, m.emb)
	case "hybrid", "hybrid-bm25":
		first := "keyword"
		if name == "hybrid-bm25" {
			first = "bm25"
		}
		a, err := m.get(ctx, first)
		if err != nil {
			return nil, err
		}
		v, err := m.get(ctx, "vector")
		if err != nil {
			return nil, err
		}
		return fusion.New(name, []retrieval.Retriever{a, v})
	default:
		return nil, fmt.Errorf("unknown method %q (one of %s)", name, strings.Join(methodNames, ", "))
	}
}

func parseKinds(s string) []retrieval.Kind {
	var out []retrieval.Kind
	for k := range strings.SplitSeq(s, ",") {
		if k = strings.TrimSpace(k); k != "" {
			out = append(out, retrieval.Kind(k))
		}
	}
	return out
}

func runSearch(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("search", flag.ContinueOnError)
	method := fs.String("method", "hybrid", "做法："+strings.Join(methodNames, "、"))
	limit := fs.Int("limit", 5, "返回几条")
	kinds := fs.String("kind", "", "只搜这几类，逗号分隔（默认全部）")
	if err := fs.Parse(args); err != nil {
		return errUsage
	}
	text := strings.Join(fs.Args(), " ")
	if strings.TrimSpace(text) == "" {
		return errors.New("search: no query")
	}

	pool, err := openPool(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	ms := &methodSet{pool: pool, kinds: parseKinds(*kinds)}
	r, err := ms.get(ctx, *method)
	if err != nil {
		return err
	}
	hits, err := r.Retrieve(ctx, retrieval.Query{Text: text, Kinds: ms.kinds, Limit: *limit})
	if err != nil {
		return err
	}
	if len(hits) == 0 {
		fmt.Println("no results")
	}
	for i, h := range hits {
		heading := h.Heading
		if heading == "" {
			heading = "（开头）"
		}
		fmt.Printf("%d. %.4f  %s  #%s\n", i+1, h.Score, h.Source, heading)
		for _, line := range firstLines(h.Body, 2) {
			fmt.Printf("     %s\n", line)
		}
	}
	return nil
}

// firstLines 返回正文里前 n 个非空的行，每行最多 100 个字符。
func firstLines(body string, n int) []string {
	var out []string
	for line := range strings.Lines(body) {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if r := []rune(line); len(r) > 100 {
			line = string(r[:100]) + "…"
		}
		out = append(out, line)
		if len(out) == n {
			break
		}
	}
	return out
}
