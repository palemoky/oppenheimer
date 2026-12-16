package corpus

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/bm25"
)

const runbookMD = "# 磁盘快满了\n\n覆盖的告警：`DiskAlmostFull`。\n\n" +
	"## 先看什么\n\n看哪个目录涨得最快，常见的是日志没有轮转，占满了数据盘；其次是临时文件和没有清理的旧备份。\n\n" +
	"## 历史\n\n上个月有一次独角兽目录占满了磁盘，删掉旧的归档之后恢复，前后大约用了半个小时。\n\n" +
	"## 怎么确认恢复了\n\n使用率回到百分之八十以下，并且十分钟内不再上涨，写入的错误也不再出现。\n"

// onlyHistory 只有要去掉的那一节，去掉之后一块都不剩。
const onlyHistory = "# 只有历史\n\n## 历史\n\n这里只记了一次很久以前的独角兽事件，没有别的内容可以看。\n"

func write(t *testing.T, root, rel, content string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func fixture(t *testing.T) string {
	root := t.TempDir()
	write(t, root, "docs/runbooks/disk-full.md", runbookMD)
	write(t, root, "docs/runbooks/only-history.md", onlyHistory)
	write(t, root, "docs/runbooks/README.md", "# 说明\n\n## 目录\n\n这是目录的说明文字，不是一份 runbook，不应该被载入。\n")
	write(t, root, "docs/runbooks/notes.txt", "not markdown")
	write(t, root, "docs/adr/0001-pick.md", "# 0001 选型\n\n## 决定\n\n选了关系型数据库，因为订单要事务，独立的检索库另外再说，等语料变大以后重新评估。\n")
	return root
}

func TestLoadExcludesHeadingsBeforeIndexing(t *testing.T) {
	root := fixture(t)
	docs, err := Load(root, Options{ExcludeHeadings: []string{"历史"}})
	if err != nil {
		t.Fatal(err)
	}
	var sources []string
	for _, d := range docs {
		sources = append(sources, d.Source)
		for i, c := range d.Chunks {
			if c.Heading == "历史" || strings.Contains(c.Body, "独角兽") {
				t.Errorf("%s: excluded section kept: %+v", d.Source, c)
			}
			if c.Ord != i {
				t.Errorf("%s: chunk %d has Ord %d", d.Source, i, c.Ord)
			}
		}
	}
	// 只剩被去掉的节的文档不返回；README 和非 .md 的不载入。runbook 在 ADR 前面。
	want := []string{"docs/runbooks/disk-full.md", "docs/adr/0001-pick.md"}
	if strings.Join(sources, ",") != strings.Join(want, ",") {
		t.Errorf("sources = %v, want %v", sources, want)
	}
	if docs[0].Meta["alerts"] != "DiskAlmostFull" {
		t.Errorf("meta = %v", docs[0].Meta)
	}

	hits, err := bm25.New(docs).Retrieve(t.Context(), retrieval.Query{Text: "独角兽", Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 0 {
		t.Errorf("excluded text is searchable: %+v", hits)
	}

	// 不去掉时这一节在，证明上面不是因为别的原因搜不到。
	all, err := Load(root, Options{})
	if err != nil {
		t.Fatal(err)
	}
	hits, err = bm25.New(all).Retrieve(t.Context(), retrieval.Query{Text: "独角兽", Limit: 5})
	if err != nil || len(hits) == 0 {
		t.Errorf("without exclusion: %v, %v", hits, err)
	}
}

func TestLoadSourceIndependentOfRoot(t *testing.T) {
	root := fixture(t)
	// 同一份语料，用绝对路径和相对路径打开，Source 都是相对仓库根的。
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	rel, err := filepath.Rel(wd, root)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []string{root, rel, root + string(filepath.Separator)} {
		docs, err := Load(r, Options{Kinds: []retrieval.Kind{retrieval.KindADR}})
		if err != nil {
			t.Fatalf("%s: %v", r, err)
		}
		if len(docs) != 1 || docs[0].Source != "docs/adr/0001-pick.md" || docs[0].Kind != retrieval.KindADR {
			t.Errorf("%s: %+v", r, docs)
		}
	}
}

func TestLoadMissingDirs(t *testing.T) {
	root := fixture(t)
	// 没有 docs/postmortems：当成没有这一类。
	docs, err := Load(root, Options{Kinds: []retrieval.Kind{retrieval.KindPostmortem, retrieval.KindRunbook}})
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range docs {
		if d.Kind != retrieval.KindRunbook {
			t.Errorf("unexpected %s", d.Source)
		}
	}
	if _, err := Load(root, Options{Kinds: []retrieval.Kind{retrieval.KindPostmortem}}); !errors.Is(err, ErrEmpty) {
		t.Errorf("only a missing kind: %v", err)
	}
	if _, err := Load(t.TempDir(), Options{}); !errors.Is(err, ErrEmpty) {
		t.Errorf("empty root: %v", err)
	}
	if _, err := Load(filepath.Join(root, "nope"), Options{}); err == nil {
		t.Error("missing root: no error")
	}
	if _, err := Load(root, Options{Kinds: []retrieval.Kind{"wiki"}}); err == nil {
		t.Error("unknown kind: no error")
	}
}

func TestLoadRefusesEscapingSymlink(t *testing.T) {
	root := fixture(t)
	outside := filepath.Join(t.TempDir(), "secret.md")
	if err := os.WriteFile(outside, []byte(runbookMD), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "docs", "runbooks", "escape.md")); err != nil {
		t.Skip("symlink:", err)
	}
	if _, err := Load(root, Options{}); err == nil {
		t.Error("symlink out of root was followed")
	}
}

func TestLoadMaxChars(t *testing.T) {
	root := t.TempDir()
	long := "# 长\n\n## 一节\n\n" + strings.Repeat("第一段的文字比较长。", 20) + "\n\n" + strings.Repeat("第二段的文字也比较长。", 20) + "\n"
	write(t, root, "docs/runbooks/long.md", long)
	docs, err := Load(root, Options{MaxChars: 300})
	if err != nil {
		t.Fatal(err)
	}
	splits, longest := Stats(docs)
	if len(docs[0].Chunks) < 2 || splits != 1 || longest > 300 {
		t.Errorf("chunks %d, splits %d, longest %d", len(docs[0].Chunks), splits, longest)
	}
	docs, err = Load(root, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if splits, _ := Stats(docs); len(docs[0].Chunks) != 1 || splits != 0 {
		t.Errorf("default: chunks %d, splits %d", len(docs[0].Chunks), splits)
	}
}

func TestDir(t *testing.T) {
	if d, ok := Dir(retrieval.KindRunbook); !ok || d != "docs/runbooks" {
		t.Errorf("runbook: %q %v", d, ok)
	}
	if _, ok := Dir("chaos"); ok {
		t.Error("unknown kind allowed")
	}
}
