package eval

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// runbookPrefix 是 runbook_url 里仓库内路径的开头。规则里写的是 GitHub 的完整链接
// （https://github.com/.../blob/main/docs/runbooks/x.md），相关文档要的是仓库里的相对路径。
const runbookPrefix = "docs/runbooks/"

// BadRunbook 是一条 runbook_url 用不上的告警：指向的文件不存在，或者不是 docs/runbooks 下的文件。
type BadRunbook struct {
	Alert, File, URL, Reason string
}

// GenerateAlertQueries 读 rulesDir 下的规则文件（只读这一层的 .yaml，tests/ 不读），每条带 runbook_url
// 注解的告警生成一条 A 类查询：查询是告警名，相关文档是 runbook_url 指的那个文件（设计 7.1 节）。
//
// id 是 a- 加告警名，不按先后编号：规则增删之后其余查询的 id 不变，两次评测的 JSON 才能逐条比。
// 同名的告警出现在几处（同一条告警分级写了两遍）时合成一条，相关文档取并集。
// 文件不存在的不生成，在 bad 里报出来。
func GenerateAlertQueries(rulesDir, root string) (cases []Case, bad []BadRunbook, err error) {
	files, err := yamlFiles(rulesDir)
	if err != nil {
		return nil, nil, err
	}
	repo, err := os.OpenRoot(root)
	if err != nil {
		return nil, nil, fmt.Errorf("eval: open root: %w", err)
	}
	defer func() { _ = repo.Close() }()

	byAlert := map[string]*Case{}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return nil, nil, fmt.Errorf("eval: %w", err)
		}
		var rule struct {
			Spec struct {
				Groups []struct {
					Rules []struct {
						Alert       string            `yaml:"alert"`
						Annotations map[string]string `yaml:"annotations"`
					} `yaml:"rules"`
				} `yaml:"groups"`
			} `yaml:"spec"`
		}
		if err := yaml.Unmarshal(data, &rule); err != nil {
			return nil, nil, fmt.Errorf("eval: %s: %w", f, err)
		}
		for _, g := range rule.Spec.Groups {
			for _, r := range g.Rules {
				url := r.Annotations["runbook_url"]
				if r.Alert == "" || url == "" {
					continue
				}
				source, ok := runbookPath(url)
				if !ok {
					bad = append(bad, BadRunbook{r.Alert, filepath.Base(f), url, "not under " + runbookPrefix})
					continue
				}
				if _, err := repo.Stat(source); err != nil {
					bad = append(bad, BadRunbook{r.Alert, filepath.Base(f), url, "file does not exist"})
					continue
				}
				c, ok := byAlert[r.Alert]
				if !ok {
					c = &Case{ID: "a-" + r.Alert, Type: TypeAlert, Author: AuthorGenerated, Query: r.Alert}
					byAlert[r.Alert] = c
				}
				if !slices.ContainsFunc(c.Relevant, func(x Relevant) bool { return x.Source == source }) {
					c.Relevant = append(c.Relevant, Relevant{Source: source})
				}
			}
		}
	}
	for _, c := range byAlert {
		cases = append(cases, *c)
	}
	slices.SortFunc(cases, func(a, b Case) int { return cmp.Compare(a.ID, b.ID) })
	return cases, bad, nil
}

// runbookPath 从 runbook_url 里取出 docs/runbooks/... 那一段，去掉锚点和查询串。
func runbookPath(url string) (string, bool) {
	i := strings.Index(url, runbookPrefix)
	if i < 0 {
		return "", false
	}
	p := url[i:]
	if j := strings.IndexAny(p, "#?"); j >= 0 {
		p = p[:j]
	}
	if p == runbookPrefix || strings.Contains(p, "..") {
		return "", false
	}
	return p, true
}
