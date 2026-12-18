// Package corpus 从目录载入语料：读每一类自己目录下的 Markdown、分块、去掉不要的节。
//
// 入库命令（retrieval ingest）和诊断 Agent 的文档工具共用它（设计文档 6b 接入检索第 5 节）。
// 去掉的节在建索引之前就去掉，不是搜的时候过滤：内容根本不在进程里，就不会从别的路径漏出去。
package corpus

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"slices"
	"unicode/utf8"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/chunk"
)

// dirs 是每一类内容能从哪个目录载入，写死的白名单（设计文档 6b 检索第 3 节第 1 条）：
// chaos/scenarios 下的 truth.md 是 6a 的标准答案，进了检索库，评测成绩就是虚的。
// 所以只认这里列的目录，不能随手指一个。
var dirs = map[retrieval.Kind]string{
	retrieval.KindRunbook:    "docs/runbooks",
	retrieval.KindPostmortem: "docs/postmortems",
	retrieval.KindADR:        "docs/adr",
}

// allKinds 是 Options.Kinds 为空时载入的类，也是返回的文档的先后次序。
var allKinds = []retrieval.Kind{retrieval.KindRunbook, retrieval.KindPostmortem, retrieval.KindADR}

// skipFiles 不是内容：目录的说明和复盘的模板。
var skipFiles = []string{"README.md", "TEMPLATE.md"}

// DefaultMaxChars 是一块建索引用的文字最多几个字符，超了按段落再切。
// 设计文档 6b 检索 6.2 节：Ollama 给 bge-m3 实际只有 2048 个 token，超过 1500 个 token 的要切；
// 实测最长的一节 2309 字符是 1260 个 token（约 0.55 个 token 一个字符），2500 字符约 1400 个 token。
const DefaultMaxChars = 2500

// ErrEmpty 表示一篇文档都没有读到。多半是 root 指错了地方，悄悄返回空的语料会让检索永远什么都搜不到。
var ErrEmpty = errors.New("corpus: no documents")

// Dir 返回 kind 的目录（相对仓库根，正斜杠）。不认识的类返回 false。
func Dir(kind retrieval.Kind) (string, bool) {
	d, ok := dirs[kind]
	return d, ok
}

// Options 调整载入。
type Options struct {
	Kinds           []retrieval.Kind // 空的是全部三类
	ExcludeHeadings []string         // 这些节在建索引之前就去掉，内容不会留在返回的文档里
	MaxChars        int              // 0 用 DefaultMaxChars
}

// Load 从 root（仓库根目录，或者一份导出的快照）下各类自己的目录读文档。某一类的目录不存在时当成没有这一类；一篇都没读到是错误。
//
// 文件经 os.Root 读，目录里指向 root 外面的符号链接会报错，不会读到快照以外的东西。
// Source 是相对仓库根的路径（docs/runbooks/x.md），和 root 在哪里无关：评测和告警里的 runbook_url 都按它认文档。
func Load(root string, opts Options) ([]retrieval.Document, error) {
	kinds := opts.Kinds
	if len(kinds) == 0 {
		kinds = allKinds
	}
	maxChars := opts.MaxChars
	if maxChars == 0 {
		maxChars = DefaultMaxChars
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		return nil, fmt.Errorf("corpus: open %s: %w", root, err)
	}
	defer func() { _ = r.Close() }()

	var docs []retrieval.Document
	for _, k := range kinds {
		dir, ok := dirs[k]
		if !ok {
			return nil, fmt.Errorf("corpus: unknown kind %q", k)
		}
		if _, err := r.Stat(dir); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		got, err := loadDir(r, k, dir, maxChars, opts.ExcludeHeadings)
		if err != nil {
			return nil, err
		}
		docs = append(docs, got...)
	}
	if len(docs) == 0 {
		return nil, fmt.Errorf("%w under %s", ErrEmpty, root)
	}
	return docs, nil
}

// loadDir 读 dir 这一层的 .md 文件。
func loadDir(r *os.Root, kind retrieval.Kind, dir string, maxChars int, exclude []string) ([]retrieval.Document, error) {
	entries, err := fs.ReadDir(r.FS(), dir)
	if err != nil {
		return nil, fmt.Errorf("corpus: read %s: %w", dir, err)
	}
	var docs []retrieval.Document
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || path.Ext(name) != ".md" || slices.Contains(skipFiles, name) {
			continue
		}
		source := dir + "/" + name
		md, err := r.ReadFile(source)
		if err != nil {
			return nil, fmt.Errorf("corpus: read %s: %w", source, err)
		}
		doc, err := chunk.ParseWith(kind, source, md, chunk.Options{MaxChars: maxChars, MinBodyChars: chunk.DefaultMinBodyChars})
		if err != nil {
			return nil, fmt.Errorf("corpus: %w", err)
		}
		if doc = dropHeadings(doc, exclude); len(doc.Chunks) > 0 {
			docs = append(docs, doc)
		}
	}
	return docs, nil
}

// dropHeadings 去掉 exclude 里的节，剩下的块重新从 0 编 Ord：(Kind, Source, Ord) 认一块，中间不能有空号。
func dropHeadings(doc retrieval.Document, exclude []string) retrieval.Document {
	if len(exclude) == 0 {
		return doc
	}
	kept := doc.Chunks[:0]
	for _, c := range doc.Chunks {
		if slices.Contains(exclude, c.Heading) {
			continue
		}
		c.Ord = len(kept)
		kept = append(kept, c)
	}
	doc.Chunks = kept
	return doc
}

// Stats 是入库命令打印的统计：splits 是被再切过的节数，longest 是最长一块建索引用的字符数。
func Stats(docs []retrieval.Document) (splits, longest int) {
	for _, doc := range docs {
		for i, c := range doc.Chunks {
			longest = max(longest, utf8.RuneCountInString(c.IndexText()))
			if i > 0 && c.Heading == doc.Chunks[i-1].Heading && (i < 2 || doc.Chunks[i-2].Heading != c.Heading) {
				splits++
			}
		}
	}
	return splits, longest
}
