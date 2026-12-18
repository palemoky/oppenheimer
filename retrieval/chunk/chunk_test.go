package chunk

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/palemoky/oppenheimer/retrieval"
)

const runbook = "# MySQL 连接数接近上限\n\n" +
	"覆盖的告警：`MySQLConnectionsHigh`（warning）、`MySQLDown`（critical）。另见 `OtherAlert`（warning）\n\n" +
	"## 这条告警在说什么\n\n" +
	"连接数超过 80%。\n\n" +
	"## 先看什么\n\n" +
	"1. 哪个实例：\n\n" +
	"   ```\n" +
	"   ## 这不是标题\n" +
	"   # 这也不是\n" +
	"   ```\n" +
	"2. 在涨还是稳在高位。\n\n" +
	"### 三级标题留在正文里\n\n" +
	"## 空的节\n\n" +
	"## 历史\n\n" +
	"- 还没有响过。\n"

func TestParseRunbook(t *testing.T) {
	doc, err := Parse(retrieval.KindRunbook, "docs/runbooks/x.md", []byte(runbook), 0)
	if err != nil {
		t.Fatal(err)
	}
	if doc.Title != "MySQL 连接数接近上限" {
		t.Errorf("Title = %q", doc.Title)
	}
	if got := doc.Meta[MetaAlerts]; got != "MySQLConnectionsHigh,MySQLDown" {
		t.Errorf("alerts = %q", got)
	}
	if _, ok := doc.Meta[MetaRun]; ok {
		t.Errorf("runbook has run: %v", doc.Meta)
	}
	var headings []string
	for i, c := range doc.Chunks {
		if c.Ord != i {
			t.Errorf("chunk %d has Ord %d", i, c.Ord)
		}
		headings = append(headings, c.Heading)
		if !strings.HasPrefix(c.Context, "MySQL 连接数接近上限\n覆盖的告警：`MySQLConnectionsHigh`") {
			t.Errorf("chunk %d Context = %q", i, c.Context)
		}
	}
	want := []string{"", "这条告警在说什么", "先看什么", "历史"}
	if !slices.Equal(headings, want) {
		t.Fatalf("headings = %q, want %q", headings, want)
	}
	look := doc.Chunks[2].Body
	if !strings.Contains(look, "## 这不是标题") || !strings.Contains(look, "### 三级标题留在正文里") {
		t.Errorf("code block or level-3 heading lost: %q", look)
	}
	if strings.HasPrefix(look, "\n") || strings.HasSuffix(look, "\n") {
		t.Errorf("body not trimmed: %q", look)
	}
	if doc.Chunks[0].Body != "覆盖的告警：`MySQLConnectionsHigh`（warning）、`MySQLDown`（critical）。另见 `OtherAlert`（warning）" {
		t.Errorf("preamble = %q", doc.Chunks[0].Body)
	}
}

func TestParsePostmortem(t *testing.T) {
	md := "# 复盘：s002（运行 r20261124-105613-f5f7）\n\n" +
		"- 日期：2026-11-24\n" +
		"- 实验编号：s002（运行 r20261124-105613-f5f7）\n\n" +
		"## 根因\n\n" +
		"## 处置\n\n- 止血：重启\n"
	doc, err := Parse(retrieval.KindPostmortem, "docs/postmortems/p.md", []byte(md), 0)
	if err != nil {
		t.Fatal(err)
	}
	if doc.Meta[MetaRun] != "s002" || doc.Meta[MetaRunID] != "r20261124-105613-f5f7" {
		t.Errorf("meta = %v", doc.Meta)
	}
	if len(doc.Chunks) != 2 || doc.Chunks[0].Heading != "" || doc.Chunks[1].Heading != "处置" {
		t.Fatalf("chunks = %+v", doc.Chunks)
	}
	if doc.Chunks[1].Context != doc.Title {
		t.Errorf("Context = %q", doc.Chunks[1].Context)
	}
}

func TestParseEmptyRunIsNotRecorded(t *testing.T) {
	doc, err := Parse(retrieval.KindPostmortem, "t.md", []byte("# 复盘\n\n- 实验编号：\n\n## 根因\n\nx\n"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(doc.Meta) != 0 {
		t.Errorf("meta = %v", doc.Meta)
	}
}

func TestParseNoTitle(t *testing.T) {
	_, err := Parse(retrieval.KindRunbook, "t.md", []byte("## 只有二级\n\nx\n"), 0)
	if !errors.Is(err, ErrNoTitle) {
		t.Errorf("err = %v", err)
	}
}

func TestParseCRLF(t *testing.T) {
	doc, err := Parse(retrieval.KindRunbook, "t.md", []byte("# T\r\n\r\n## A\r\nx\r\n"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(doc.Chunks) != 1 || doc.Chunks[0].Heading != "A" || doc.Chunks[0].Body != "x" {
		t.Errorf("chunks = %+v", doc.Chunks)
	}
}

func TestSplitLongSection(t *testing.T) {
	para := func(c string) string { return strings.Repeat(c, 30) }
	md := "# T\n\n## 长\n\n" + para("a") + "\n\n" + para("b") + "\n\n```\n" + para("c") + "\n\n" + para("d") + "\n```\n\n" + para("e") + "\n\n## 短\n\nx\n"
	const limit = 80
	doc, err := Parse(retrieval.KindRunbook, "t.md", []byte(md), limit)
	if err != nil {
		t.Fatal(err)
	}
	var long []retrieval.Chunk
	for i, c := range doc.Chunks {
		if c.Ord != i {
			t.Errorf("Ord %d at %d", c.Ord, i)
		}
		if c.Heading == "长" {
			long = append(long, c)
		}
		if n := utf8.RuneCountInString(c.IndexText()); n > limit && !strings.Contains(c.Body, "```") {
			t.Errorf("chunk %d has %d runes", i, n)
		}
	}
	if len(long) < 3 {
		t.Fatalf("long section split into %d chunks", len(long))
	}
	var joined []string
	for _, c := range long {
		joined = append(joined, c.Body)
	}
	all := strings.Join(joined, "\n\n")
	for _, c := range []string{"a", "b", "e"} {
		if !strings.Contains(all, para(c)) {
			t.Errorf("paragraph %s lost", c)
		}
	}
	// 代码块里的空行不是段落的分界：c 和 d 要么在同一块，要么按行切（代码块本身超长）。
	if doc.Chunks[len(doc.Chunks)-1].Heading != "短" {
		t.Errorf("last chunk = %+v", doc.Chunks[len(doc.Chunks)-1])
	}
}

func TestSplitKeepsCodeBlockTogetherWhenItFits(t *testing.T) {
	md := "# T\n\n## A\n\n" + strings.Repeat("x", 40) + "\n\n```\nline1\n\nline2\n```\n"
	doc, err := Parse(retrieval.KindRunbook, "t.md", []byte(md), 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(doc.Chunks) != 2 {
		t.Fatalf("chunks = %+v", doc.Chunks)
	}
	if doc.Chunks[1].Body != "```\nline1\n\nline2\n```" {
		t.Errorf("code chunk = %q", doc.Chunks[1].Body)
	}
}

func TestSplitOversizedParagraphByLines(t *testing.T) {
	lines := []string{strings.Repeat("a", 20), strings.Repeat("b", 20), strings.Repeat("c", 20)}
	md := "# T\n\n## A\n\n" + strings.Join(lines, "\n") + "\n"
	doc, err := Parse(retrieval.KindRunbook, "t.md", []byte(md), 30)
	if err != nil {
		t.Fatal(err)
	}
	if len(doc.Chunks) != 3 {
		t.Fatalf("chunks = %+v", doc.Chunks)
	}
	for i, c := range doc.Chunks {
		if c.Body != lines[i] || c.Heading != "A" {
			t.Errorf("chunk %d = %+v", i, c)
		}
	}
}

// 仓库里真的 runbook：每份都有标题和覆盖的告警，固定的七节都在。
func TestParseRealRunbooks(t *testing.T) {
	dir := filepath.Join("..", "..", "docs", "runbooks")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Skipf("no runbooks: %v", err)
	}
	fixed := []string{"这条告警在说什么", "影响", "先看什么", "常见的原因和各自的处理", "怎么确认恢复了", "怎么人为触发它", "历史"}
	for _, e := range entries {
		if e.Name() == "README.md" || filepath.Ext(e.Name()) != ".md" {
			continue
		}
		// symptoms.md 是从现象反查的速查表，planned-shutdown.md 是计划内停机的操作步骤，都不是照模板写的 runbook：
		// 没有“覆盖的告警”一行，也没有固定的七节。它们能解析就行（照样入库，按各自的小节分块）。
		if e.Name() == "symptoms.md" || e.Name() == "planned-shutdown.md" {
			md, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			if doc, err := Parse(retrieval.KindRunbook, e.Name(), md, 0); err != nil || len(doc.Chunks) == 0 {
				t.Errorf("%s: %d chunks, %v", e.Name(), len(doc.Chunks), err)
			}
			continue
		}
		md, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		doc, err := Parse(retrieval.KindRunbook, e.Name(), md, 0)
		if err != nil {
			t.Errorf("%s: %v", e.Name(), err)
			continue
		}
		// 每份都有“覆盖的告警”一行；不挂在告警上的那几份（从现象进来的）写的是“没有”。
		if doc.Meta[MetaAlerts] == "" && !strings.Contains(string(md), "覆盖的告警：没有") {
			t.Errorf("%s: no alerts", e.Name())
		}
		// 固定的七节都在（有几份多出一两节说明，不算错）。
		var headings []string
		for _, c := range doc.Chunks {
			headings = append(headings, c.Heading)
		}
		for _, h := range fixed {
			if !slices.Contains(headings, h) {
				t.Errorf("%s: missing section %q", e.Name(), h)
			}
		}
	}
}

func TestMinBodyCharsDropsThinChunks(t *testing.T) {
	md := "# 标题\n\n覆盖的告警：`A`（warning）\n\n## 先看什么\n\n" + strings.Repeat("看指标。", 10) +
		"\n\n## 历史\n\n（还没有真的响过）\n"
	doc, err := ParseWith(retrieval.KindRunbook, "docs/runbooks/x.md", []byte(md), Options{MinBodyChars: DefaultMinBodyChars})
	if err != nil {
		t.Fatal(err)
	}
	// 开头只有告警那一行的块、只有一句话的“历史”都不成块；告警仍然在留下的那一块的 Context 里。
	if len(doc.Chunks) != 1 || doc.Chunks[0].Heading != "先看什么" || doc.Chunks[0].Ord != 0 {
		t.Fatalf("chunks = %+v", doc.Chunks)
	}
	if !strings.Contains(doc.Chunks[0].Context, "`A`") || doc.Meta[MetaAlerts] != "A" {
		t.Errorf("context = %q, meta = %v", doc.Chunks[0].Context, doc.Meta)
	}
}
