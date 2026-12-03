package eval

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/retrieval"
)

func hits(refs ...string) []retrieval.Hit {
	var out []retrieval.Hit
	for _, r := range refs {
		src, h, _ := strings.Cut(r, "#")
		out = append(out, retrieval.Hit{Source: src, Heading: h})
	}
	return out
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestScoreSingleDocument(t *testing.T) {
	c := Case{Relevant: []Relevant{{Source: "a"}}}
	cases := []struct {
		name string
		hits []retrieval.Hit
		want Metrics
	}{
		{"first", hits("a#x", "b"), Metrics{1, 1, 1, 1}},
		{"third", hits("b", "c", "a#y", "a#z"), Metrics{0, 1, 1, 1.0 / 3}},
		{"seventh", hits("b", "c", "d", "e", "f", "g", "a"), Metrics{0, 0, 1, 1.0 / 7}},
		{"eleventh", hits("1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "a"), Metrics{}},
		{"none", nil, Metrics{}},
	}
	for _, tc := range cases {
		got := Score(c, tc.hits, time.Millisecond).Doc
		if !near(got.R1, tc.want.R1) || !near(got.R5, tc.want.R5) || !near(got.R10, tc.want.R10) || !near(got.MRR, tc.want.MRR) {
			t.Errorf("%s: %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

func TestScoreMultipleDocumentsAndSections(t *testing.T) {
	c := Case{Relevant: []Relevant{
		{Source: "a", Headings: []string{"h1", "h2"}},
		{Source: "b"},
	}}
	run := Score(c, hits("x", "a#h3", "a#h2", "y", "z", "w", "b#h9"), 1500*time.Microsecond)
	// 按文档：a 第 2，b 第 7。前 5 条里有 1 篇（a），前 10 条里两篇都有。
	if d := run.Doc; !near(d.R1, 0) || !near(d.R5, 0.5) || !near(d.R10, 1) || !near(d.MRR, 0.5) {
		t.Errorf("doc = %+v", d)
	}
	// 按节：只算 a 的 h1、h2；h2 在第 3。
	if s := run.Section; s == nil || !near(s.R1, 0) || !near(s.R5, 0.5) || !near(s.R10, 0.5) || !near(s.MRR, 1.0/3) {
		t.Errorf("section = %+v", run.Section)
	}
	if run.LatencyMs != 1.5 || len(run.Top) != 7 || run.Top[1] != (Ref{"a", "h3"}) {
		t.Errorf("run = %+v", run)
	}
	if Score(Case{Relevant: []Relevant{{Source: "a"}}}, nil, 0).Section != nil {
		t.Error("section metrics without headings")
	}
}

func TestSummarize(t *testing.T) {
	res := &Result{Methods: []string{"m"}}
	for i := range 100 {
		typ := TypeSymptom
		if i%2 == 0 {
			typ = TypeError
		}
		mrr := 0.0
		if i < 30 {
			mrr = 1
		}
		res.Cases = append(res.Cases, CaseResult{
			ID: string(rune('a' + i)), Type: typ, Author: AuthorAgent,
			Runs: map[string]Run{"m": {Doc: Metrics{MRR: mrr, R10: mrr}, LatencyMs: float64(i + 1)}},
		})
	}
	rows := Summarize(res, func(Case) bool { return true })
	if len(rows) != 1 {
		t.Fatalf("rows = %+v", rows)
	}
	r := rows[0]
	if r.N != 100 || !near(r.Doc.MRR, 0.3) || r.P50 != 50 || r.P99 != 99 || r.NSection != 0 {
		t.Errorf("row = %+v", r)
	}
	if rows := Summarize(res, func(c Case) bool { return c.Type == TypeError }); rows[0].N != 50 {
		t.Errorf("error rows = %+v", rows)
	}
	if Summarize(res, func(c Case) bool { return c.Type == TypeEnglish }) != nil {
		t.Error("empty group has rows")
	}
	if percentile([]float64{7}, 0.99) != 7 || percentile(nil, 0.5) != 0 {
		t.Error("percentile edge cases")
	}
}

type static struct {
	name string
	fn   func(q retrieval.Query) ([]retrieval.Hit, error)
}

func (s static) Name() string { return s.name }
func (s static) Retrieve(_ context.Context, q retrieval.Query) ([]retrieval.Hit, error) {
	return s.fn(q)
}

func TestEvaluateMarkdownJSONAndDiff(t *testing.T) {
	cases := []Case{
		{ID: "a-1", Type: TypeAlert, Author: AuthorGenerated, Query: "A", Relevant: []Relevant{{Source: "a"}}},
		{ID: "b-1", Type: TypeSymptom, Author: AuthorOwner, Query: "B", Relevant: []Relevant{{Source: "b", Headings: []string{"h"}}}},
	}
	var sawBase bool
	good := static{"good", func(q retrieval.Query) ([]retrieval.Hit, error) {
		sawBase = len(q.ExcludeHeadings) == 1 && q.Limit == fetchK
		return hits(strings.ToLower(q.Text) + "#h"), nil
	}}
	bad := static{"bad", func(retrieval.Query) ([]retrieval.Hit, error) { return hits("x", "a"), nil }}
	base := retrieval.Query{ExcludeHeadings: []string{"历史"}}
	res, err := Evaluate(t.Context(), cases, []retrieval.Retriever{good, bad}, base)
	if err != nil {
		t.Fatal(err)
	}
	if !sawBase {
		t.Error("base query not applied")
	}
	if res.Cases[1].Runs["good"].Section.MRR != 1 || res.Cases[0].Runs["bad"].Doc.MRR != 0.5 {
		t.Errorf("res = %+v", res)
	}

	var md strings.Builder
	if err := Markdown(&md, res); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"### 合计（2 条，其中 1 条标了节）", "### type: alert（1 条）", "### author: owner", "| good | 1.000 |", "节 MRR@10"} {
		if !strings.Contains(md.String(), want) {
			t.Errorf("markdown lacks %q:\n%s", want, md.String())
		}
	}
	if strings.Contains(md.String(), "type: english") {
		t.Error("empty type has a table")
	}

	path := filepath.Join(t.TempDir(), "r.json")
	if err := WriteJSON(path, res); err != nil {
		t.Fatal(err)
	}
	old, err := ReadJSON(path)
	if err != nil {
		t.Fatal(err)
	}
	if old.Cases[1].Relevant[0].Headings[0] != "h" || old.Cases[0].Runs["good"].Top[0].Source != "a" {
		t.Errorf("round trip = %+v", old)
	}

	// 这一次 good 在 a-1 上变坏，bad 在 a-1 上变好，b-1 没了，c-1 是新的。
	worse := static{"good", func(retrieval.Query) ([]retrieval.Hit, error) { return hits("x", "y", "a"), nil }}
	better := static{"bad", func(retrieval.Query) ([]retrieval.Hit, error) { return hits("a"), nil }}
	cur, err := Evaluate(t.Context(), []Case{cases[0], {ID: "c-1", Type: TypeError, Author: AuthorAgent, Query: "C", Relevant: []Relevant{{Source: "c"}}}},
		[]retrieval.Retriever{worse, better}, base)
	if err != nil {
		t.Fatal(err)
	}
	changes, onlyOld, onlyNew := Diff(old, cur)
	if len(changes) != 2 || !changes[0].Better() || changes[0].Method != "bad" || changes[1].Better() || changes[1].Method != "good" {
		t.Errorf("changes = %+v", changes)
	}
	if len(onlyOld) != 1 || onlyOld[0] != "b-1" || len(onlyNew) != 1 || onlyNew[0] != "c-1" {
		t.Errorf("only = %v %v", onlyOld, onlyNew)
	}
	var diff strings.Builder
	if err := WriteDiff(&diff, changes, onlyOld, onlyNew); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(diff.String(), "变好 1、变坏 1") || !strings.Contains(diff.String(), "0.500 → 1.000") {
		t.Errorf("diff:\n%s", diff.String())
	}
}

func TestEvaluateFailsOnRetrieverError(t *testing.T) {
	boom := errors.New("boom")
	r := static{"x", func(retrieval.Query) ([]retrieval.Hit, error) { return nil, boom }}
	_, err := Evaluate(t.Context(), []Case{{ID: "a", Query: "q", Relevant: []Relevant{{Source: "a"}}}}, []retrieval.Retriever{r}, retrieval.Query{})
	if !errors.Is(err, boom) {
		t.Errorf("err = %v", err)
	}
	dup := static{"x", func(retrieval.Query) ([]retrieval.Hit, error) { return nil, nil }}
	if _, err := Evaluate(t.Context(), nil, []retrieval.Retriever{dup, dup}, retrieval.Query{}); err == nil {
		t.Error("duplicate method names accepted")
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestLoadSet(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "docs/runbooks/a.md"), "# A\n\n## 先看什么\n\nx\n")
	dir := filepath.Join(root, "q")
	writeFile(t, filepath.Join(dir, "1.yaml"), `
- id: b-001
  type: symptom
  author: agent
  query: "支付成功了但订单一直是待支付"
  relevant:
    - source: docs/runbooks/a.md
      headings: ["先看什么"]
`)
	writeFile(t, filepath.Join(dir, "2.yml"), `
- id: c-001
  type: error
  author: owner
  query: "Error 1203"
  relevant:
    - source: docs/runbooks/a.md
`)
	writeFile(t, filepath.Join(dir, "ignored.txt"), "not yaml")
	cases, err := LoadSet(dir, root)
	if err != nil {
		t.Fatal(err)
	}
	if len(cases) != 2 || cases[0].ID != "b-001" || cases[0].Relevant[0].Headings[0] != "先看什么" || cases[1].Author != AuthorOwner {
		t.Errorf("cases = %+v", cases)
	}

	bad := filepath.Join(root, "bad")
	writeFile(t, filepath.Join(bad, "x.yaml"), `
- id: dup
  type: symptom
  author: agent
  query: q
  relevant: [{source: docs/runbooks/a.md}]
- id: dup
  type: weird
  author: someone
  query: ""
  relevant: []
- id: missing
  type: alert
  author: generated
  query: q
  relevant: [{source: docs/runbooks/nope.md}, {source: ../outside.md}, {source: docs/runbooks/a.md, headings: [不存在的节]}]
`)
	_, err = LoadSet(bad, root)
	if err == nil {
		t.Fatal("no error")
	}
	for _, want := range []string{"duplicate id", `type "weird"`, `author "someone"`, "empty query", "no relevant documents", "nope.md", "outside.md", "不存在的节"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error lacks %q: %v", want, err)
		}
	}

	unknown := filepath.Join(root, "unknown")
	writeFile(t, filepath.Join(unknown, "x.yaml"), "- id: x\n  typo: 1\n")
	if _, err := LoadSet(unknown, root); err == nil || !strings.Contains(err.Error(), "typo") {
		t.Errorf("unknown field: %v", err)
	}
	if _, err := LoadSet(t.TempDir(), root); err == nil {
		t.Error("empty dir accepted")
	}
}

func TestGenerateAlertQueries(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "docs/runbooks/a.md"), "# A\n")
	writeFile(t, filepath.Join(root, "docs/runbooks/b.md"), "# B\n")
	rules := filepath.Join(root, "rules")
	writeFile(t, filepath.Join(rules, "x.yaml"), `
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
spec:
  groups:
    - name: g
      rules:
        - record: some:recording
          expr: up
        - alert: ADown
          annotations:
            runbook_url: https://github.com/o/r/blob/main/docs/runbooks/a.md#先看什么
        - alert: ADown
          labels: {severity: critical}
          annotations:
            runbook_url: https://github.com/o/r/blob/main/docs/runbooks/a.md
        - alert: Both
          annotations:
            runbook_url: https://github.com/o/r/blob/main/docs/runbooks/b.md
        - alert: NoRunbook
          annotations: {summary: x}
        - alert: Missing
          annotations:
            runbook_url: https://github.com/o/r/blob/main/docs/runbooks/gone.md
        - alert: Upstream
          annotations:
            runbook_url: https://runbooks.prometheus-operator.dev/runbooks/x
`)
	writeFile(t, filepath.Join(rules, "tests/t.yaml"), "spec: {groups: [{rules: [{alert: InTests, annotations: {runbook_url: docs/runbooks/a.md}}]}]}\n")
	cases, bad, err := GenerateAlertQueries(rules, root)
	if err != nil {
		t.Fatal(err)
	}
	if len(cases) != 2 || cases[0].ID != "a-ADown" || cases[0].Query != "ADown" || len(cases[0].Relevant) != 1 ||
		cases[0].Relevant[0].Source != "docs/runbooks/a.md" || cases[1].ID != "a-Both" || cases[1].Type != TypeAlert || cases[1].Author != AuthorGenerated {
		t.Errorf("cases = %+v", cases)
	}
	if len(bad) != 2 || bad[0].Alert != "Missing" || bad[1].Alert != "Upstream" {
		t.Errorf("bad = %+v", bad)
	}

	// 写出去再读回来，过得了 LoadSet 的校验。
	dir := filepath.Join(root, "q")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(dir, "alerts.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteSet(f, "生成的\n第二行", cases); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	back, err := LoadSet(dir, root)
	if err != nil {
		t.Fatal(err)
	}
	if len(back) != 2 || back[1].Relevant[0].Source != "docs/runbooks/b.md" {
		t.Errorf("back = %+v", back)
	}
	data, _ := os.ReadFile(filepath.Join(dir, "alerts.yaml"))
	if !strings.HasPrefix(string(data), "# 生成的\n# 第二行\n") || strings.Contains(string(data), "headings") {
		t.Errorf("file:\n%s", data)
	}
}

// 仓库里的查询集过得了校验（指向的 runbook 都在、节名都对）。
func TestRepositoryQuerySetIsValid(t *testing.T) {
	cases, err := LoadSet(filepath.Join("testdata", "queries"), filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Error("empty query set")
	}
}
