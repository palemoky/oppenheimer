package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/eval"
)

const (
	defaultSet   = "retrieval/eval/testdata/queries"
	defaultRules = "deploy/cluster/monitoring/rules"
)

func runEval(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("eval", flag.ContinueOnError)
	set := fs.String("set", defaultSet, "查询集的目录")
	out := fs.String("out", "", "把每条查询的结果写成 JSON 到这个文件")
	baseline := fs.String("baseline", "", "上一次的 JSON：列出哪些查询变好、变坏")
	kinds := fs.String("kind", "runbook,postmortem", "查询自己没有写 kinds 时搜这几类，逗号分隔")
	root := fs.String("root", ".", "仓库根目录：查询集里的 source 相对它")
	if err := fs.Parse(args); err != nil {
		return errUsage
	}
	cases, err := eval.LoadSet(*set, *root)
	if err != nil {
		return err
	}

	pool, err := openPool(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	// BM25 的语料取全部类型：每条查询搜哪几类由过滤决定，和库里那两路一样。
	ms := &methodSet{pool: pool}
	var methods []retrieval.Retriever
	for _, name := range methodNames {
		r, err := ms.get(ctx, name)
		if err != nil {
			return err
		}
		methods = append(methods, r)
	}

	res, err := eval.Evaluate(ctx, cases, methods, retrieval.Query{Kinds: parseKinds(*kinds)})
	if err != nil {
		return err
	}
	if err := eval.Markdown(os.Stdout, res); err != nil {
		return err
	}
	if *out != "" {
		if err := eval.WriteJSON(*out, res); err != nil {
			return err
		}
		fmt.Printf("results written to %s\n", *out)
	}
	if *baseline != "" {
		old, err := eval.ReadJSON(*baseline)
		if err != nil {
			return err
		}
		fmt.Printf("\n## 和 %s 比\n\n", *baseline)
		changes, onlyOld, onlyNew := eval.Diff(old, res)
		if err := eval.WriteDiff(os.Stdout, changes, onlyOld, onlyNew); err != nil {
			return err
		}
	}
	return nil
}

func runGenAlertQueries(args []string) error {
	fs := flag.NewFlagSet("gen-alert-queries", flag.ContinueOnError)
	rules := fs.String("rules", defaultRules, "告警规则的目录（只读这一层，tests/ 不读）")
	out := fs.String("out", filepath.Join(defaultSet, "alerts.yaml"), "写到哪个文件")
	root := fs.String("root", ".", "仓库根目录：runbook 的路径相对它")
	if err := fs.Parse(args); err != nil {
		return errUsage
	}
	cases, bad, err := eval.GenerateAlertQueries(*rules, *root)
	if err != nil {
		return err
	}
	f, err := os.Create(*out)
	if err != nil {
		return fmt.Errorf("create %s: %w", *out, err)
	}
	header := "A 类查询（告警名），由 `retrieval gen-alert-queries` 从 " + *rules + " 生成，不要手改。\n" +
		"只当冒烟测试：告警触发的诊断按 runbook_url 直接取 runbook，不需要检索（设计文档 6b 检索第 2 节）。"
	if err := eval.WriteSet(f, header, cases); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close %s: %w", *out, err)
	}
	fmt.Printf("%d queries written to %s\n", len(cases), *out)
	for _, b := range bad {
		fmt.Fprintf(os.Stderr, "skipped %s (%s): %s: %s\n", b.Alert, b.File, b.Reason, b.URL)
	}
	return nil
}
