package knowledge

import (
	"encoding/json/jsontext"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/chunk"
	"github.com/palemoky/oppenheimer/retrieval/corpus"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

// 下面的文档都是编的，只为了测工具的行为。

const diskMD = "# 磁盘快满了\n\n覆盖的告警：`DiskAlmostFull`、`DiskFillingFast`。\n\n" +
	"## 先看什么\n\n看哪个目录涨得最快：常见的是日志没有轮转，其次是临时文件和没有清理的旧备份。\n\n" +
	"## 怎么处理\n\n先清理已经轮转过的旧日志，再确认轮转的配置是否生效，必要时扩容数据盘。\n"

const memMD = "# 内存用得太多\n\n覆盖的告警：`MemoryHigh`。\n\n" +
	"## 先看什么\n\n看是哪个进程的常驻内存在涨，和最近一次发布的时间对一对，看是不是缓存没有上限。\n"

const adrMD = "# 0001 用关系型数据库存订单\n\n## 决定\n\n订单要事务和唯一约束，所以用关系型数据库；磁盘的容量按三年的数据量估算。\n"

func parse(t *testing.T, kind retrieval.Kind, source, md string) retrieval.Document {
	t.Helper()
	d, err := chunk.ParseWith(kind, source, []byte(md), chunk.Options{MinBodyChars: chunk.DefaultMinBodyChars})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func tools(t *testing.T, docs ...retrieval.Document) (search, read tool.Tool) {
	t.Helper()
	ts, err := New(docs)
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range ts {
		switch x.Def().Name {
		case SearchName:
			search = x
		case ReadName:
			read = x
		}
	}
	if search == nil || read == nil {
		t.Fatalf("tools: %v", ts)
	}
	return search, read
}

func fixture(t *testing.T) (search, read tool.Tool) {
	return tools(t,
		parse(t, retrieval.KindRunbook, "docs/runbooks/disk-full.md", diskMD),
		parse(t, retrieval.KindRunbook, "docs/runbooks/memory-high.md", memMD),
		parse(t, retrieval.KindADR, "docs/adr/0001-orders-in-rdbms.md", adrMD),
	)
}

func call(t *testing.T, x tool.Tool, input string) tool.Result {
	t.Helper()
	res, err := x.Call(t.Context(), jsontext.Value(input))
	if err != nil {
		t.Fatalf("%s %s: %v", x.Def().Name, input, err)
	}
	if !res.Reference {
		t.Errorf("%s %s: Reference is false", x.Def().Name, input)
	}
	if !strings.HasPrefix(res.Text, referenceNote+"\n") {
		t.Errorf("%s %s: first line is not the note:\n%s", x.Def().Name, input, res.Text)
	}
	if len(res.Text) > tool.MaxResultBytes {
		t.Errorf("%s %s: %d bytes", x.Def().Name, input, len(res.Text))
	}
	return res
}

func callErr(t *testing.T, x tool.Tool, input string) error {
	t.Helper()
	_, err := x.Call(t.Context(), jsontext.Value(input))
	if err == nil {
		t.Fatalf("%s %s: no error", x.Def().Name, input)
	}
	return err
}

func kindEnum(x tool.Tool) []string {
	props := x.Def().Schema["properties"].(map[string]any)
	return props["kind"].(map[string]any)["enum"].([]string)
}

func TestNew(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Error("empty corpus: no error")
	}
	d := parse(t, retrieval.KindRunbook, "docs/runbooks/disk-full.md", diskMD)
	if _, err := New([]retrieval.Document{d, d}); err == nil {
		t.Error("duplicate source: no error")
	}
}

func TestSearch(t *testing.T) {
	search, _ := fixture(t)
	res := call(t, search, `{"query":"磁盘 日志 DiskAlmostFull"}`)
	for _, want := range []string{
		"[1] docs/runbooks/disk-full.md", "title: 磁盘快满了", "section: 先看什么",
		"alerts covered: DiskAlmostFull, DiskFillingFast", "常见的是日志没有轮转",
	} {
		if !strings.Contains(res.Text, want) {
			t.Errorf("missing %q in:\n%s", want, res.Text)
		}
	}
	// 默认只搜 runbook：ADR 里也有“磁盘”，不能混进来。
	if strings.Contains(res.Text, "docs/adr/") {
		t.Errorf("default kind leaked ADRs:\n%s", res.Text)
	}
	if len(res.Raw) == 0 {
		t.Error("no raw result")
	}

	res = call(t, search, `{"query":"磁盘","kind":"adr","limit":5}`)
	if !strings.Contains(res.Text, "docs/adr/0001-orders-in-rdbms.md") || strings.Contains(res.Text, "docs/runbooks/") {
		t.Errorf("adr search:\n%s", res.Text)
	}
	// ADR 没有覆盖的告警，不写这一行。
	if strings.Contains(res.Text, "alerts covered") {
		t.Errorf("alerts line without alerts:\n%s", res.Text)
	}

	res = call(t, search, `{"query":"quota exceeded"}`)
	if !strings.Contains(res.Text, "No runbook matched") || !strings.Contains(res.Text, "Chinese keywords") {
		t.Errorf("no match:\n%s", res.Text)
	}

	for _, in := range []string{
		`{}`, `{"query":"  "}`, `{"query":"磁盘","kind":"postmortem"}`,
		`{"query":"磁盘","limit":6}`, `{"query":"磁盘","limit":-1}`, `{"q":"磁盘"}`,
	} {
		_ = callErr(t, search, in)
	}
	if err := callErr(t, search, `{"query":"磁盘","kind":"wiki"}`); !strings.Contains(err.Error(), "runbook, adr") {
		t.Errorf("kind error: %v", err)
	}
}

func TestSearchKindEnumFollowsCorpus(t *testing.T) {
	search, _ := fixture(t)
	if got := kindEnum(search); !slices.Equal(got, []string{"runbook", "adr"}) {
		t.Errorf("enum = %v", got)
	}
	// 没有 runbook 时默认用第一个有的类。
	search, _ = tools(t,
		parse(t, retrieval.KindADR, "docs/adr/0001-orders-in-rdbms.md", adrMD),
		parse(t, retrieval.KindPostmortem, "docs/postmortems/p1.md", "# 一次复盘\n\n## 经过\n\n磁盘写满以后写入失败，清理旧日志之后恢复，前后用了二十分钟。\n"),
	)
	if got := kindEnum(search); !slices.Equal(got, []string{"postmortem", "adr"}) {
		t.Errorf("enum = %v", got)
	}
	if desc := search.Def().Schema["properties"].(map[string]any)["kind"].(map[string]any)["description"].(string); !strings.Contains(desc, "default postmortem") {
		t.Errorf("kind description: %s", desc)
	}
	res := call(t, search, `{"query":"磁盘"}`)
	if !strings.Contains(res.Text, "docs/postmortems/p1.md") {
		t.Errorf("default kind:\n%s", res.Text)
	}
}

// bigDoc 是 n 节、每节约 size 字节正文的一篇 runbook，每节都含“磁盘”。
func bigDoc(t *testing.T, source string, n, size int) retrieval.Document {
	var b strings.Builder
	b.WriteString("# 很长的一份\n\n覆盖的告警：`DiskAlmostFull`。\n")
	line := "磁盘的使用率继续上涨时，按顺序检查日志、临时文件和备份。\n"
	for i := range n {
		fmt.Fprintf(&b, "\n## 第%d节\n\n", i+1)
		for b.Len() < (i+1)*size {
			b.WriteString(line)
		}
	}
	// 不再按长度切：每节一块，块的大小就是 size。
	d, err := chunk.ParseWith(retrieval.KindRunbook, source, []byte(b.String()), chunk.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestSearchBudget(t *testing.T) {
	// 每块约 5 KB，12 KB 放得下两块，第三块起只列路径和节名。
	search, _ := tools(t, bigDoc(t, "docs/runbooks/big.md", 5, 5<<10))
	res := call(t, search, `{"query":"磁盘","limit":5}`)
	if n := strings.Count(res.Text, "title: "); n != 2 {
		t.Errorf("%d bodies shown, want 2", n)
	}
	if !strings.Contains(res.Text, "not shown (read them with knowledge_read)") || strings.Count(res.Text, "docs/runbooks/big.md, section: ") != 3 {
		t.Errorf("not-shown list:\n%s", res.Text)
	}

	// 第一块本身超过预算也整块给。
	search, _ = tools(t, bigDoc(t, "docs/runbooks/huge.md", 2, 14<<10))
	res = call(t, search, `{"query":"磁盘","limit":2}`)
	if n := strings.Count(res.Text, "title: "); n != 1 {
		t.Errorf("%d bodies shown, want 1", n)
	}
}

func TestRead(t *testing.T) {
	_, read := fixture(t)
	for _, in := range []string{
		"docs/runbooks/disk-full.md",
		"./docs/runbooks/disk-full.md",
		"https://github.com/palemoky/oppenheimer/blob/main/docs/runbooks/disk-full.md",
		"https://github.com/palemoky/oppenheimer/blob/main/docs/runbooks/disk-full.md#先看什么",
		"https://github.com/palemoky/oppenheimer/blob/main/docs/runbooks/disk-full.md?plain=1",
	} {
		res := call(t, read, fmt.Sprintf(`{"source":%q}`, in))
		for _, want := range []string{"source: docs/runbooks/disk-full.md", "# 磁盘快满了", "alerts covered: DiskAlmostFull, DiskFillingFast", "## 先看什么", "## 怎么处理", "扩容数据盘"} {
			if !strings.Contains(res.Text, want) {
				t.Errorf("%s: missing %q", in, want)
			}
		}
	}

	err := callErr(t, read, `{"source":"docs/runbooks/disk-ful.md"}`)
	if !strings.Contains(err.Error(), "docs/runbooks/disk-full.md") {
		t.Errorf("suggestion: %v", err)
	}
	// 不碰文件系统：路径穿越的写法只是找不到。
	_ = callErr(t, read, `{"source":"../../../etc/passwd"}`)
	_ = callErr(t, read, `{"source":""}`)
	// 后缀要在路径分隔处对上：not-docs/runbooks/... 不算。
	_ = callErr(t, read, `{"source":"xdocs/runbooks/disk-full.md"}`)
}

func TestReadSuggestionsAtMostFive(t *testing.T) {
	var docs []retrieval.Document
	for i := range 8 {
		docs = append(docs, parse(t, retrieval.KindRunbook, fmt.Sprintf("docs/runbooks/disk-%d.md", i), diskMD))
	}
	docs = append(docs, parse(t, retrieval.KindRunbook, "docs/runbooks/memory-high.md", memMD))
	_, read := tools(t, docs...)
	err := callErr(t, read, `{"source":"docs/runbooks/disk.md"}`)
	_, list, _ := strings.Cut(err.Error(), "closest are: ")
	got := strings.Split(list, ", ")
	if len(got) != 5 || slices.Contains(got, "docs/runbooks/memory-high.md") {
		t.Errorf("suggestions = %v", got)
	}
}

func TestReadMergesSplitSections(t *testing.T) {
	long := "# 长的\n\n## 一节\n\n" + strings.Repeat("第一段讲磁盘的使用率怎么看。", 20) + "\n\n" + strings.Repeat("第二段讲日志的轮转怎么配。", 20) + "\n"
	d, err := chunk.ParseWith(retrieval.KindRunbook, "docs/runbooks/long.md", []byte(long), chunk.Options{MaxChars: 400})
	if err != nil {
		t.Fatal(err)
	}
	if len(d.Chunks) < 2 {
		t.Fatalf("not split: %d chunks", len(d.Chunks))
	}
	_, read := tools(t, d)
	res := call(t, read, `{"source":"docs/runbooks/long.md"}`)
	if n := strings.Count(res.Text, "## 一节"); n != 1 {
		t.Errorf("heading written %d times", n)
	}
	if !strings.Contains(res.Text, "第一段") || !strings.Contains(res.Text, "第二段") {
		t.Error("lost a piece")
	}
}

func TestReadTruncatesBySection(t *testing.T) {
	d := bigDoc(t, "docs/runbooks/big.md", 8, 4<<10) // 约 32 KB
	_, read := tools(t, d)
	res := call(t, read, `{"source":"docs/runbooks/big.md"}`)
	if tool.Cap(res.Text) != res.Text {
		t.Error("would be cut again by tool.Cap")
	}
	if !strings.Contains(res.Text, "## 第1节") || strings.Contains(res.Text, "## 第8节") {
		t.Errorf("unexpected sections")
	}
	_, tail, ok := strings.Cut(res.Text, "[truncated:")
	if !ok || !strings.Contains(tail, "第8节") {
		t.Errorf("no list of the sections not shown:\n%s", tail)
	}
	// 每一节要么显示了，要么在清单里，不会两边都在。
	for i := range 8 {
		name := fmt.Sprintf("第%d节", i+1)
		shown, listed := strings.Contains(res.Text, "## "+name+"\n"), strings.Contains(tail, name)
		if shown == listed {
			t.Errorf("%s: shown %v, listed %v", name, shown, listed)
		}
	}

	// 一节被切成几块、只显示了前面几块时，标明这一节没显示完。
	var b strings.Builder
	b.WriteString("# 一节很长\n\n## 唯一的一节\n\n")
	for range 300 {
		b.WriteString("磁盘的使用率继续上涨时，按顺序检查日志、临时文件和备份。\n\n")
	}
	d, err := chunk.ParseWith(retrieval.KindRunbook, "docs/runbooks/one.md", []byte(b.String()), chunk.Options{MaxChars: 2500})
	if err != nil {
		t.Fatal(err)
	}
	text := render(d, tool.MaxResultBytes)
	if len(text) > tool.MaxResultBytes || !strings.Contains(text, "唯一的一节 (the rest of it)") {
		t.Errorf("%d bytes, tail %q", len(text), text[max(0, len(text)-200):])
	}
}

func TestConcurrent(t *testing.T) {
	search, read := fixture(t)
	var wg sync.WaitGroup
	for i := range 4 * runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			if i%2 == 0 {
				call(t, search, `{"query":"磁盘 日志","limit":2}`)
			} else {
				call(t, read, `{"source":"docs/runbooks/memory-high.md"}`)
			}
		})
	}
	wg.Wait()
}

// TestRealRunbooks 载入仓库里真实的 runbook：每一份都能读出来，而且不超过单次结果的上限。
func TestRealRunbooks(t *testing.T) {
	root, err := filepath.Abs("../../../../..")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "docs", "runbooks")); err != nil {
		t.Skip("no docs/runbooks:", err)
	}
	docs, err := corpus.Load(root, corpus.Options{Kinds: []retrieval.Kind{retrieval.KindRunbook}, ExcludeHeadings: []string{"怎么人为触发它"}})
	if err != nil {
		t.Fatal(err)
	}
	search, read := tools(t, docs...)
	for _, d := range docs {
		res := call(t, read, fmt.Sprintf(`{"source":%q}`, d.Source))
		if tool.Cap(res.Text) != res.Text {
			t.Errorf("%s: would be cut by tool.Cap", d.Source)
		}
		if strings.Contains(res.Text, "## 怎么人为触发它") {
			t.Errorf("%s: excluded section shown", d.Source)
		}
	}
	call(t, search, `{"query":"磁盘 使用率","limit":5}`)
}

func TestMetaAlertsKey(t *testing.T) {
	if metaAlerts != chunk.MetaAlerts {
		t.Errorf("metaAlerts = %q, chunk.MetaAlerts = %q", metaAlerts, chunk.MetaAlerts)
	}
}
