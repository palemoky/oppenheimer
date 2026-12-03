// Package judge 对着场景的答案（chaos/scenarios/<编号>/truth.md）给诊断报告判分。设计见 docs/design/6a-agent-eval.md 的 3.5。
//
// 判分和注入是分开的两步：注入那一轮只留下运行记录，这里之后再读它们。所以判分的口径（prompt.md）可以改了重判，
// 每份判分结果都带着口径的版本和摘要，不同版本的结果不能混在一起算。
package judge

import (
	"errors"
	"fmt"
	"strings"
)

// truth.md 里固定的三个标题（chaos/README.md“怎么加一个场景”），脚本和这里都按标题抽。
const (
	headRootCause  = "标准根因"
	headEvidence   = "定位必需的关键证据"
	headMisleading = "容易误判成的原因"
)

// Truth 是一个场景的答案里判分要用的三栏。“备注”不给判分器：那里是实测的流水，不是判分的依据。
type Truth struct {
	// RootCause 是“标准根因”一栏的原文。
	RootCause string
	// Evidence 是“定位必需的关键证据”逐条；判分器按序号（从 1 起）回答覆盖了哪几条。
	Evidence []string
	// Misleading 是“容易误判成的原因”逐条。
	Misleading []string
}

// ParseTruth 从 truth.md 里抽出三栏。三栏缺一个、或者后两栏里一条列表项都没有，都是错误：
// 悄悄用空的一栏去判，得到的是一个看上去正常的错分数。
func ParseTruth(md []byte) (Truth, error) {
	sections := make(map[string][]string)
	var head string
	for line := range strings.Lines(string(md)) {
		line = strings.TrimRight(line, "\r\n")
		if title, ok := strings.CutPrefix(line, "## "); ok {
			head = strings.TrimSpace(title)
			continue
		}
		if head != "" {
			sections[head] = append(sections[head], line)
		}
	}

	var t Truth
	var problems []error
	if body, ok := sections[headRootCause]; ok {
		t.RootCause = strings.TrimSpace(strings.Join(body, "\n"))
	}
	if t.RootCause == "" {
		problems = append(problems, fmt.Errorf("section %q is missing or empty", headRootCause))
	}
	t.Evidence = bullets(sections[headEvidence])
	if len(t.Evidence) == 0 {
		problems = append(problems, fmt.Errorf("section %q has no list items", headEvidence))
	}
	t.Misleading = bullets(sections[headMisleading])
	if len(t.Misleading) == 0 {
		problems = append(problems, fmt.Errorf("section %q has no list items", headMisleading))
	}
	return t, errors.Join(problems...)
}

// bullets 把一栏里的列表拆成条：顶格的 "- " 开一条，其余的行（缩进的续行）接在当前这一条后面。
// 第一条之前的行丢掉。
func bullets(lines []string) []string {
	var out []string
	for _, line := range lines {
		if item, ok := strings.CutPrefix(line, "- "); ok {
			out = append(out, strings.TrimSpace(item))
			continue
		}
		if s := strings.TrimSpace(line); s != "" && len(out) > 0 {
			out[len(out)-1] += " " + s
		}
	}
	return out
}
