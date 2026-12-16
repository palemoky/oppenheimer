package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/corpus"
	"github.com/palemoky/oppenheimer/retrieval/pgstore"
)

func runIngest(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("ingest", flag.ContinueOnError)
	kind := fs.String("kind", "", "内容的类型：runbook、postmortem 或 adr")
	dir := fs.String("dir", "", "目录（默认是这一类的目录；只能是这一类自己的目录）")
	noEmbed := fs.Bool("no-embed", false, "不生成向量，只做关键词检索")
	maxChars := fs.Int("max-chars", corpus.DefaultMaxChars, "一块最多几个字符，超了按段落再切")
	if err := fs.Parse(args); err != nil {
		return errUsage
	}
	k := retrieval.Kind(*kind)
	// 只能从这一类自己的目录入库（corpus 的白名单）：chaos/scenarios 下的标准答案进了检索库，评测成绩就是虚的。
	allowed, ok := corpus.Dir(k)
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
	docs, err := corpus.Load(".", corpus.Options{Kinds: []retrieval.Kind{k}, MaxChars: *maxChars})
	if err != nil {
		return err
	}
	splits, longest := corpus.Stats(docs)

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
