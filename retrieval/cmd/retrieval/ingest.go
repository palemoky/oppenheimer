package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/chunk"
	"github.com/palemoky/oppenheimer/retrieval/pgstore"
)

// allowedDirs 是每一类内容能从哪个目录入库，写死的白名单（设计第 3 节第 1 条）：
// chaos/scenarios 下的 truth.md 是 6a 的标准答案，进了检索库，评测成绩就是虚的。
// 所以 --dir 只能是这里列的目录，不能随手指一个。
var allowedDirs = map[retrieval.Kind]string{
	retrieval.KindRunbook:    "docs/runbooks",
	retrieval.KindPostmortem: "docs/postmortems",
	retrieval.KindADR:        "docs/adr",
}

// skipFiles 不是内容：目录的说明和复盘的模板。
var skipFiles = []string{"README.md", "TEMPLATE.md"}

// defaultMaxChars 是一块建索引用的文字最多几个字符，超了按段落再切。
// 设计 6.2 节：Ollama 给 bge-m3 实际只有 2048 个 token，超过 1500 个 token 的要切；
// 实测最长的一节 2309 字符是 1260 个 token（约 0.55 个 token 一个字符），2500 字符约 1400 个 token。
const defaultMaxChars = 2500

func runIngest(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("ingest", flag.ContinueOnError)
	kind := fs.String("kind", "", "内容的类型：runbook、postmortem 或 adr")
	dir := fs.String("dir", "", "目录（默认是这一类的目录；只能是这一类自己的目录）")
	noEmbed := fs.Bool("no-embed", false, "不生成向量，只做关键词检索")
	maxChars := fs.Int("max-chars", defaultMaxChars, "一块最多几个字符，超了按段落再切")
	if err := fs.Parse(args); err != nil {
		return errUsage
	}
	k := retrieval.Kind(*kind)
	allowed, ok := allowedDirs[k]
	if !ok {
		return errors.New("--kind must be one of runbook, postmortem, adr")
	}
	if *dir == "" {
		*dir = allowed
	}
	rel, err := relToCwd(*dir)
	if err != nil {
		return err
	}
	if rel != allowed {
		return fmt.Errorf("--dir %s: %s documents can only be ingested from %s (run from the repository root)", *dir, k, allowed)
	}

	start := time.Now()
	docs, splits, longest, err := parseDir(k, rel, *maxChars)
	if err != nil {
		return err
	}

	pool, err := openPool(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	var emb retrieval.Embedder
	if !*noEmbed {
		if emb, err = openEmbedder(ctx); err != nil {
			return err
		}
	}
	store, err := pgstore.New(pool, emb)
	if err != nil {
		return err
	}
	st, syncErr := store.Sync(ctx, k, docs)

	var chunks int
	for _, d := range docs {
		chunks += len(d.Chunks)
	}
	model := "none (--no-embed)"
	if emb != nil {
		model = emb.Model()
	}
	fmt.Printf("%s: %d documents, %d chunks (%d sections split, longest chunk %d chars) from %s\n",
		k, len(docs), chunks, splits, longest, rel)
	fmt.Printf("written %d, unchanged %d, deleted %d, failed %d; chunks written %d, embedded %d, reused %d; model %s; took %s\n",
		st.Written, st.Unchanged, st.Deleted, len(st.Failed), st.Chunks, st.Embedded, st.Reused, model, time.Since(start).Round(time.Millisecond))
	return syncErr
}

func relToCwd(dir string) (string, error) {
	if !filepath.IsAbs(dir) {
		return filepath.ToSlash(filepath.Clean(dir)), nil
	}
	cwd, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("getwd: %w", err)
	}
	rel, err := filepath.Rel(cwd, dir)
	if err != nil {
		return "", fmt.Errorf("--dir %s: %w", dir, err)
	}
	return filepath.ToSlash(rel), nil
}

// parseDir 把 dir 这一层的 .md 文件分块。splits 是被再切过的节数，longest 是最长一块建索引用的字符数。
func parseDir(kind retrieval.Kind, dir string, maxChars int) (docs []retrieval.Document, splits, longest int, _ error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("read %s: %w", dir, err)
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || filepath.Ext(name) != ".md" || slices.Contains(skipFiles, name) {
			continue
		}
		source := dir + "/" + name
		md, err := os.ReadFile(filepath.FromSlash(source))
		if err != nil {
			return nil, 0, 0, fmt.Errorf("read %s: %w", source, err)
		}
		doc, err := chunk.ParseWith(kind, source, md, chunk.Options{MaxChars: maxChars, MinBodyChars: chunk.DefaultMinBodyChars})
		if err != nil {
			return nil, 0, 0, err
		}
		for i, c := range doc.Chunks {
			longest = max(longest, utf8.RuneCountInString(c.IndexText()))
			if i > 0 && c.Heading == doc.Chunks[i-1].Heading && (i < 2 || doc.Chunks[i-2].Heading != c.Heading) {
				splits++
			}
		}
		docs = append(docs, doc)
	}
	return docs, splits, longest, nil
}
