package eval

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/palemoky/oppenheimer/retrieval"
)

// TopK 是每条查询记录和计算指标的条数（recall@10、MRR@10）。
const TopK = 10

// fetchK 是每条查询取回的块数。比 TopK 多：按文档算指标时同一篇文档的几块只算一个名次，
// 只取 10 块的话，一篇文档占了前 5 块，第 10 篇文档就排不进来。
const fetchK = 5 * TopK

// Metrics 是一条查询（或一组查询的平均）的指标。
type Metrics struct {
	R1  float64 `json:"r1"`
	R5  float64 `json:"r5"`
	R10 float64 `json:"r10"`
	MRR float64 `json:"mrr10"`
}

// Ref 是取回的一块：哪篇文档的哪一节。
type Ref struct {
	Source  string `json:"source"`
	Heading string `json:"heading"`
}

// Run 是一条查询在一种做法下的结果。
type Run struct {
	Top []Ref   `json:"top"`
	Doc Metrics `json:"doc"`
	// Section 是按节算的指标，只有查询集里标了 headings 的查询才有。
	Section   *Metrics `json:"section,omitempty"`
	LatencyMs float64  `json:"latency_ms"`
}

// CaseResult 是一条查询在各种做法下的结果，Runs 按做法的名字。
type CaseResult struct {
	Case
	Runs map[string]Run `json:"runs"`
}

// Result 是一次评测的全部结果，写成 JSON 之后可以和下一次比（Diff）。
type Result struct {
	Methods []string     `json:"methods"`
	Cases   []CaseResult `json:"cases"`
}

// Evaluate 用每种做法跑一遍全部查询。base 里的 Kinds、ExcludeHeadings、ExcludeSources 用在每条查询上，
// Text 和 Limit 由这里填。任何一条出错都返回错误：少了几条的成绩看起来正常，其实不能和别的比。
//
// 做法之间、查询之间依次执行，不并行：延迟是要报的指标，并行跑会让它们互相拖慢。
func Evaluate(ctx context.Context, cases []Case, methods []retrieval.Retriever, base retrieval.Query) (*Result, error) {
	res := &Result{Cases: make([]CaseResult, len(cases))}
	for i, c := range cases {
		res.Cases[i] = CaseResult{Case: c, Runs: map[string]Run{}}
	}
	for _, m := range methods {
		name := m.Name()
		if slices.Contains(res.Methods, name) {
			return nil, fmt.Errorf("eval: duplicate method %s", name)
		}
		res.Methods = append(res.Methods, name)
		for i, c := range cases {
			q := base
			q.Text, q.Limit = c.Query, fetchK
			if len(c.Kinds) > 0 {
				q.Kinds = make([]retrieval.Kind, len(c.Kinds))
				for j, k := range c.Kinds {
					q.Kinds[j] = retrieval.Kind(k)
				}
			}
			start := time.Now()
			hits, err := m.Retrieve(ctx, q)
			elapsed := time.Since(start)
			if err != nil {
				return nil, fmt.Errorf("eval: %s on %s: %w", name, c.ID, err)
			}
			res.Cases[i].Runs[name] = Score(c, hits, elapsed)
		}
	}
	return res, nil
}

// Score 算一条查询的指标。
//
// 按文档算时，先把取回的块按文档去重（一篇文档的名次是它最靠前的那一块的），再看前 K 篇：
// 多篇相关文档时 recall@K 是前 K 篇里的相关文档占相关文档的比例，MRR@10 是第一篇相关文档名次的倒数，
// 前 10 篇里没有是 0。不去重的话，一篇文档的几块占掉前几名，别的相关文档被挤出前 K，量到的是分块的粗细。
// 按节算的不去重，单位是 (文档, 节)，只算标了 headings 的那几篇。
func Score(c Case, hits []retrieval.Hit, latency time.Duration) Run {
	var docTop []Ref
	seen := map[string]bool{}
	for _, h := range hits {
		if !seen[h.Source] && len(docTop) < TopK {
			seen[h.Source] = true
			docTop = append(docTop, Ref{Source: h.Source})
		}
	}
	hits = hits[:min(len(hits), TopK)]
	run := Run{Top: make([]Ref, len(hits)), LatencyMs: float64(latency.Microseconds()) / 1000}
	for i, h := range hits {
		run.Top[i] = Ref{h.Source, h.Heading}
	}

	docs := map[Ref]bool{}
	sections := map[Ref]bool{}
	for _, r := range c.Relevant {
		docs[Ref{Source: r.Source}] = true
		for _, h := range r.Headings {
			sections[Ref{r.Source, h}] = true
		}
	}
	run.Doc = metrics(docTop, docs, func(r Ref) Ref { return r })
	if len(sections) > 0 {
		m := metrics(run.Top, sections, func(r Ref) Ref { return r })
		run.Section = &m
	}
	return run
}

func metrics(top []Ref, relevant map[Ref]bool, unit func(Ref) Ref) Metrics {
	found := map[Ref]bool{}
	recallAt := func(k int) float64 {
		clear(found)
		for _, r := range top[:min(k, len(top))] {
			if u := unit(r); relevant[u] {
				found[u] = true
			}
		}
		return float64(len(found)) / float64(len(relevant))
	}
	m := Metrics{R1: recallAt(1), R5: recallAt(5), R10: recallAt(10)}
	for i, r := range top {
		if relevant[unit(r)] {
			m.MRR = 1 / float64(i+1)
			break
		}
	}
	return m
}

// Row 是对比表里的一行：一种做法在一组查询上的平均。
type Row struct {
	Method string
	// N 是这组的查询数，NSection 是其中标了节的。
	N, NSection int
	Doc         Metrics
	Section     Metrics
	P50, P99    float64 // 毫秒
}

// Summarize 按 keep 选出一组查询，给每种做法算一行。这组里没有查询时返回 nil。
func Summarize(res *Result, keep func(Case) bool) []Row {
	var rows []Row
	for _, m := range res.Methods {
		row := Row{Method: m}
		var lat []float64
		for _, c := range res.Cases {
			if !keep(c.Case) {
				continue
			}
			run, ok := c.Runs[m]
			if !ok {
				continue
			}
			row.N++
			add(&row.Doc, run.Doc)
			if run.Section != nil {
				row.NSection++
				add(&row.Section, *run.Section)
			}
			lat = append(lat, run.LatencyMs)
		}
		if row.N == 0 {
			return nil
		}
		scale(&row.Doc, row.N)
		scale(&row.Section, row.NSection)
		slices.Sort(lat)
		row.P50, row.P99 = percentile(lat, 0.50), percentile(lat, 0.99)
		rows = append(rows, row)
	}
	return rows
}

func add(sum *Metrics, m Metrics) {
	sum.R1 += m.R1
	sum.R5 += m.R5
	sum.R10 += m.R10
	sum.MRR += m.MRR
}

func scale(m *Metrics, n int) {
	if n == 0 {
		return
	}
	f := 1 / float64(n)
	m.R1 *= f
	m.R5 *= f
	m.R10 *= f
	m.MRR *= f
}

// percentile 用最近秩法（nearest rank）：不插值，报出来的永远是某一次真实的延迟。
func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p*float64(len(sorted)))) - 1
	return sorted[min(max(i, 0), len(sorted)-1)]
}
