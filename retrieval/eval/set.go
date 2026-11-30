// Package eval 是检索的离线评测：查询集的格式、指标、对比表（设计文档 6b 检索第 7 节）。
//
// 评测只认 retrieval.Retriever 接口：Postgres 的两路、BM25、融合之后的结果在这里没有区别。
package eval

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/palemoky/oppenheimer/retrieval"
	"github.com/palemoky/oppenheimer/retrieval/chunk"
)

// 查询的类型（设计 7.1 节）。结论看 symptom 和 error 两类，alert 只是冒烟。
const (
	TypeAlert   = "alert"
	TypeSymptom = "symptom"
	TypeError   = "error"
	TypeEnglish = "english"
	// TypeDesign 是问“为什么这么设计”的，答案在 ADR 里。
	TypeDesign = "design"
)

// 谁写的。主人写的和别人写的结论不一样时以主人写的为准（设计 7.1 节），所以分开报。
const (
	AuthorGenerated = "generated"
	AuthorAgent     = "agent"
	AuthorOwner     = "owner"
)

// Types 和 Authors 是合法的取值，也是对比表里各节的先后。
var (
	Types   = []string{TypeAlert, TypeSymptom, TypeError, TypeEnglish, TypeDesign}
	Authors = []string{AuthorGenerated, AuthorAgent, AuthorOwner}
)

// Case 是查询集里的一条。
type Case struct {
	ID       string     `yaml:"id" json:"id"`
	Type     string     `yaml:"type" json:"type"`
	Author   string     `yaml:"author" json:"author"`
	Query    string     `yaml:"query" json:"query"`
	Relevant []Relevant `yaml:"relevant" json:"relevant"`
	// Kinds 非空时这条查询只在这几类内容里搜（例如问设计的只搜 adr），空的用评测的默认值。
	// 给 Agent 用时各类内容是分开查的，评测照着这个来，不让它们互相挤。
	Kinds []string `yaml:"kinds,omitempty" json:"kinds,omitempty"`
}

// Relevant 是一篇相关的文档；Headings 非空时还指明了是其中的哪几节。
type Relevant struct {
	Source   string   `yaml:"source" json:"source"`
	Headings []string `yaml:"headings,omitempty" json:"headings,omitempty"`
}

// LoadSet 读 dir 下的全部 .yaml、.yml 文件（不进子目录），按文件名的先后拼起来。
//
// 校验：id 不重复、type 和 author 是合法的取值、query 和 relevant 非空、source 指的文件在 root 下存在、
// headings 里的节在那篇文档里存在。最后一条是因为节名写错了不会报错，只会让按节的指标悄悄变成 0。
func LoadSet(dir, root string) ([]Case, error) {
	files, err := yamlFiles(dir)
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("eval: no query files in %s", dir)
	}
	repo, err := os.OpenRoot(root)
	if err != nil {
		return nil, fmt.Errorf("eval: open root: %w", err)
	}
	defer func() { _ = repo.Close() }()
	headings := map[string][]string{}

	var (
		all  []Case
		seen = map[string]string{}
		errs []error
	)
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return nil, fmt.Errorf("eval: %w", err)
		}
		var cases []Case
		dec := yaml.NewDecoder(bytes.NewReader(data))
		dec.KnownFields(true)
		if err := dec.Decode(&cases); err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("eval: %s: %w", f, err)
		}
		for _, c := range cases {
			where := fmt.Sprintf("%s: %s", filepath.Base(f), c.ID)
			if c.ID == "" {
				errs = append(errs, fmt.Errorf("%s: empty id", filepath.Base(f)))
				continue
			}
			if prev, ok := seen[c.ID]; ok {
				errs = append(errs, fmt.Errorf("%s: duplicate id, first in %s", where, prev))
			}
			seen[c.ID] = filepath.Base(f)
			if !slices.Contains(Types, c.Type) {
				errs = append(errs, fmt.Errorf("%s: type %q is not one of %v", where, c.Type, Types))
			}
			if !slices.Contains(Authors, c.Author) {
				errs = append(errs, fmt.Errorf("%s: author %q is not one of %v", where, c.Author, Authors))
			}
			if strings.TrimSpace(c.Query) == "" {
				errs = append(errs, fmt.Errorf("%s: empty query", where))
			}
			if len(c.Relevant) == 0 {
				errs = append(errs, fmt.Errorf("%s: no relevant documents", where))
			}
			for _, r := range c.Relevant {
				hs, err := sectionsOf(repo, headings, r.Source)
				if err != nil {
					errs = append(errs, fmt.Errorf("%s: %w", where, err))
					continue
				}
				for _, h := range r.Headings {
					if !slices.Contains(hs, h) {
						errs = append(errs, fmt.Errorf("%s: %s has no section %q", where, r.Source, h))
					}
				}
			}
			all = append(all, c)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("eval: invalid query set:\n%w", err)
	}
	return all, nil
}

func yamlFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("eval: %w", err)
	}
	var out []string
	for _, e := range entries {
		if ext := filepath.Ext(e.Name()); !e.IsDir() && (ext == ".yaml" || ext == ".yml") {
			out = append(out, filepath.Join(dir, e.Name()))
		}
	}
	slices.Sort(out)
	return out, nil
}

// sectionsOf 返回 source 这篇文档的各节节名，结果记在 cache 里。source 通过 os.Root 打开，
// 写成 ../ 跳出仓库的路径会报错。
func sectionsOf(repo *os.Root, cache map[string][]string, source string) ([]string, error) {
	if hs, ok := cache[source]; ok {
		return hs, nil
	}
	if source == "" || path.IsAbs(source) {
		return nil, fmt.Errorf("bad source %q", source)
	}
	data, err := repo.ReadFile(source)
	if err != nil {
		return nil, fmt.Errorf("source %s: %w", source, err)
	}
	var hs []string
	if doc, err := chunk.Parse(retrieval.KindRunbook, source, data, 0); err == nil {
		for _, c := range doc.Chunks {
			hs = append(hs, c.Heading)
		}
	}
	cache[source] = hs
	return hs, nil
}

// WriteSet 把 cases 写成查询集的 YAML。header 的每一行写成开头的注释。
func WriteSet(w io.Writer, header string, cases []Case) error {
	var b bytes.Buffer
	for line := range strings.Lines(header) {
		b.WriteString("# " + strings.TrimRight(line, "\n") + "\n")
	}
	enc := yaml.NewEncoder(&b)
	enc.SetIndent(2)
	if err := enc.Encode(cases); err != nil {
		return fmt.Errorf("eval: encode query set: %w", err)
	}
	if err := enc.Close(); err != nil {
		return fmt.Errorf("eval: encode query set: %w", err)
	}
	if _, err := w.Write(b.Bytes()); err != nil {
		return fmt.Errorf("eval: write query set: %w", err)
	}
	return nil
}
