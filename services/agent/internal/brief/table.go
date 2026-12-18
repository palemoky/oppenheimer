package brief

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"text/tabwriter"
)

// row 是表里的一行。score 是这一行变化有多大，表太长时先留变化大的。
type row struct {
	cols  []string
	score float64
}

// writeTable 把表写进 b，总长不超过 budget 字节（表头和截断说明算在里面）。
// 放不下时按 score 从大到小留行，并写明截了几行。没截时保持调用方给的顺序（读起来按服务、按名字排）。
func writeTable(b *strings.Builder, header []string, rows []row, budget int) {
	render := func(rs []row) string {
		var sb strings.Builder
		tw := tabwriter.NewWriter(&sb, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, strings.Join(header, "\t"))
		for _, r := range rs {
			fmt.Fprintln(tw, strings.Join(r.cols, "\t"))
		}
		_ = tw.Flush() // 写进 strings.Builder 不会失败
		// tabwriter 给每一行末尾留了对齐用的空格，去掉省字节。
		lines := strings.Split(sb.String(), "\n")
		for i, l := range lines {
			lines[i] = strings.TrimRight(l, " ")
		}
		return strings.Join(lines, "\n")
	}
	text := render(rows)
	if len(text) <= budget {
		b.WriteString(text)
		return
	}
	sorted := slices.Clone(rows)
	slices.SortStableFunc(sorted, func(x, y row) int { return cmp.Compare(y.score, x.score) })
	// 从多到少试：行数不多（几十行），每次重排一遍也只是微秒级。
	for n := range slices.Backward(sorted) {
		note := fmt.Sprintf("(%d of %d rows shown, those that changed most first; %d omitted)\n", n, len(rows), len(rows)-n)
		text = render(sorted[:n])
		if len(text)+len(note) <= budget || n == 0 {
			b.WriteString(text)
			b.WriteString(note)
			return
		}
	}
}
