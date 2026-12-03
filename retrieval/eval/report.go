package eval

import (
	"cmp"
	"encoding/json/v2"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

// Markdown 写对比表：先是合计，再按 type 每类一张，最后按 author 每种一张。做法是行，指标是列。
//
// 结论能下到什么程度看 N（设计 7.2 节）：150 条上一个 0.7 左右的比例，95% 的区间约正负 0.07，
// 分到每一类只有几十条，更宽。
func Markdown(w io.Writer, res *Result) error {
	var b strings.Builder
	table := func(title string, keep func(Case) bool) {
		rows := Summarize(res, keep)
		if rows == nil {
			return
		}
		fmt.Fprintf(&b, "### %s（%d 条", title, rows[0].N)
		if rows[0].NSection > 0 {
			fmt.Fprintf(&b, "，其中 %d 条标了节", rows[0].NSection)
		}
		b.WriteString("）\n\n")
		b.WriteString("| 做法 | R@1 | R@5 | R@10 | MRR@10 |")
		if rows[0].NSection > 0 {
			b.WriteString(" 节 R@1 | 节 R@5 | 节 R@10 | 节 MRR@10 |")
		}
		b.WriteString(" p50 ms | p99 ms |\n|---|---|---|---|---|")
		if rows[0].NSection > 0 {
			b.WriteString("---|---|---|---|")
		}
		b.WriteString("---|---|\n")
		for _, r := range rows {
			fmt.Fprintf(&b, "| %s | %.3f | %.3f | %.3f | %.3f |", r.Method, r.Doc.R1, r.Doc.R5, r.Doc.R10, r.Doc.MRR)
			if rows[0].NSection > 0 {
				fmt.Fprintf(&b, " %.3f | %.3f | %.3f | %.3f |", r.Section.R1, r.Section.R5, r.Section.R10, r.Section.MRR)
			}
			fmt.Fprintf(&b, " %.1f | %.1f |\n", r.P50, r.P99)
		}
		b.WriteString("\n")
	}
	table("合计", func(Case) bool { return true })
	for _, t := range Types {
		table("type: "+t, func(c Case) bool { return c.Type == t })
	}
	for _, a := range Authors {
		table("author: "+a, func(c Case) bool { return c.Author == a })
	}
	if _, err := io.WriteString(w, b.String()); err != nil {
		return fmt.Errorf("eval: write table: %w", err)
	}
	return nil
}

// WriteJSON 把结果写到 path。
func WriteJSON(path string, res *Result) error {
	data, err := json.Marshal(res, json.Deterministic(true))
	if err != nil {
		return fmt.Errorf("eval: encode result: %w", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil { //nolint:gosec // 评测结果不是机密，给人看的
		return fmt.Errorf("eval: write result: %w", err)
	}
	return nil
}

// ReadJSON 读 WriteJSON 写的结果。
func ReadJSON(path string) (*Result, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("eval: read result: %w", err)
	}
	var res Result
	if err := json.Unmarshal(data, &res); err != nil {
		return nil, fmt.Errorf("eval: decode result %s: %w", path, err)
	}
	return &res, nil
}

// Change 是一条查询在一种做法下、两次评测之间的变化（按文档的指标）。
type Change struct {
	ID, Query, Method string
	Old, New          Metrics
}

// Better 说这次比上次好：先看 MRR@10，一样时依次看 recall@10、@5、@1。
func (c Change) Better() bool {
	return cmp.Or(
		cmp.Compare(c.New.MRR, c.Old.MRR),
		cmp.Compare(c.New.R10, c.Old.R10),
		cmp.Compare(c.New.R5, c.Old.R5),
		cmp.Compare(c.New.R1, c.Old.R1),
	) > 0
}

// Diff 比较两次评测，列出两边都有的查询和做法里按文档的指标有变化的，变好的在前，各自按变化的幅度排。
// 只在一边有的查询和做法不比（查询集或做法变了），由 onlyOld、onlyNew 报出来。
func Diff(old, cur *Result) (changes []Change, onlyOld, onlyNew []string) {
	index := func(r *Result) map[string]CaseResult {
		m := make(map[string]CaseResult, len(r.Cases))
		for _, c := range r.Cases {
			m[c.ID] = c
		}
		return m
	}
	o, n := index(old), index(cur)
	for _, c := range old.Cases {
		if _, ok := n[c.ID]; !ok {
			onlyOld = append(onlyOld, c.ID)
		}
	}
	for _, c := range cur.Cases {
		prev, ok := o[c.ID]
		if !ok {
			onlyNew = append(onlyNew, c.ID)
			continue
		}
		for _, m := range cur.Methods {
			a, okA := prev.Runs[m]
			b, okB := c.Runs[m]
			if !okA || !okB || a.Doc == b.Doc {
				continue
			}
			changes = append(changes, Change{ID: c.ID, Query: c.Query, Method: m, Old: a.Doc, New: b.Doc})
		}
	}
	delta := func(c Change) float64 { return c.New.MRR - c.Old.MRR + (c.New.R10-c.Old.R10)/100 }
	slices.SortStableFunc(changes, func(a, b Change) int {
		if a.Better() != b.Better() {
			if a.Better() {
				return -1
			}
			return 1
		}
		da, db := delta(a), delta(b)
		if a.Better() {
			return cmp.Compare(db, da)
		}
		return cmp.Compare(da, db)
	})
	return changes, onlyOld, onlyNew
}

// WriteDiff 把 Diff 的结果写成 Markdown。
func WriteDiff(w io.Writer, changes []Change, onlyOld, onlyNew []string) error {
	var b strings.Builder
	var better, worse int
	for _, c := range changes {
		if c.Better() {
			better++
		} else {
			worse++
		}
	}
	fmt.Fprintf(&b, "变好 %d、变坏 %d（按文档的 MRR@10，一样时依次看 R@10、R@5、R@1）\n\n", better, worse)
	if len(changes) > 0 {
		b.WriteString("| | 查询 | 做法 | MRR@10 | R@10 |\n|---|---|---|---|---|\n")
		for _, c := range changes {
			mark := "坏"
			if c.Better() {
				mark = "好"
			}
			fmt.Fprintf(&b, "| %s | %s %s | %s | %.3f → %.3f | %.3f → %.3f |\n",
				mark, c.ID, strings.ReplaceAll(c.Query, "|", `\|`), c.Method, c.Old.MRR, c.New.MRR, c.Old.R10, c.New.R10)
		}
		b.WriteString("\n")
	}
	if len(onlyOld) > 0 {
		fmt.Fprintf(&b, "只在上一次里的查询：%s\n\n", strings.Join(onlyOld, ", "))
	}
	if len(onlyNew) > 0 {
		fmt.Fprintf(&b, "只在这一次里的查询：%s\n\n", strings.Join(onlyNew, ", "))
	}
	if _, err := io.WriteString(w, b.String()); err != nil {
		return fmt.Errorf("eval: write diff: %w", err)
	}
	return nil
}
