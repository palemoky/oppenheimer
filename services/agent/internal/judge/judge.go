package judge

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/report"
)

// Version 是判分口径的版本。改了 prompt.md 里“怎么判”的任何一句、或者改了给判分器看报告的哪些字段，就加一。
// 判分结果里另外带 prompt.md 的摘要：版本号忘了加时，摘要对不上也能看出来。
const Version = "v1"

//go:embed prompt.md
var prompt string

// PromptSHA256 返回 prompt.md 的摘要。
func PromptSHA256() string {
	sum := sha256.Sum256([]byte(prompt))
	return hex.EncodeToString(sum[:])
}

// 根因的四种判法。
const (
	Hit      = "hit"
	Partial  = "partial"
	Miss     = "miss"
	NoAnswer = "no_answer"
)

// Classes 是根因判法的全部取值，按“从好到坏”排，混淆矩阵按这个顺序列。
var Classes = []string{Hit, Partial, Miss, NoAnswer}

const toolName = "submit_verdict"

// DefaultTimeout 是一次判分（含可能的一次重问）里每次模型调用的时限。
const DefaultTimeout = 2 * time.Minute

// Verdict 是对一份报告的判分。
type Verdict struct {
	// Rationale 排在最前面：模型按 Schema 的顺序写参数，先写理由再给结论，不让它先定了结论再凑理由。
	Rationale string `json:"rationale"`
	RootCause string `json:"root_cause"`
	// EvidenceCovered 是报告覆盖到的关键证据的序号（从 1 起，对应 Truth.Evidence），升序、不重复。
	EvidenceCovered []int `json:"evidence_covered"`
	// FellFor 是报告掉进的那一条“容易误判成的原因”的序号（从 1 起），没有是 0。
	FellFor int `json:"fell_for"`
}

// Result 是一次判分的结果和它的花销。
type Result struct {
	Verdict Verdict
	// Model 是实际作答的模型。
	Model string
	Usage llm.Usage
	// Asks 是调了几次模型：1 是一次就合格，2 是被打回重问了一次。
	Asks int
}

// Judge 用一个模型判分。建好之后只读，可以并发调用（每次判分开一段新的对话）。
type Judge struct {
	LLM llm.Client
	// Timeout 为 0 时用 DefaultTimeout。
	Timeout time.Duration
}

// Judge 判一份报告。判分器只看到答案的三栏和报告的结论、证据、排除项：
// 看不到是哪个变体写的、用了几轮、花了多少钱、报告自己写的把握，这些都可能让它偏。
// 模型没有按要求交、或者交的不合格，重问一次；还不行就返回错误，由调用方记成“没判成”，不猜一个分数。
func (j *Judge) Judge(ctx context.Context, truth Truth, rep *report.Report) (Result, error) {
	timeout := j.Timeout
	if timeout == 0 {
		timeout = DefaultTimeout
	}
	conv := j.LLM.NewConversation(prompt, []llm.ToolDef{{
		Name:        toolName,
		Description: "Submit the verdict for the report under review. Call exactly once.",
		Schema:      schema(),
		Strict:      true,
	}})

	var res Result
	turn := llm.Turn{Text: question(truth, rep)}
	for {
		callCtx, cancel := context.WithTimeout(ctx, timeout)
		reply, err := conv.Send(callCtx, turn)
		cancel()
		if err != nil {
			return res, fmt.Errorf("judge: ask %d: %w", res.Asks+1, err)
		}
		res.Asks++
		res.Model = reply.Model
		res.Usage.Add(reply.Usage)
		if reply.Stop == llm.StopRefusal {
			return res, errors.New("judge: the model refused")
		}

		v, problem := pick(reply.Calls, truth)
		if problem == "" {
			res.Verdict = v
			return res, nil
		}
		if res.Asks >= 2 {
			return res, fmt.Errorf("judge: no valid verdict after %d asks: %s", res.Asks, problem)
		}
		// 回复里的每个工具调用下一轮都要有结果（协议的要求），不管是哪个出的问题。
		turn = llm.Turn{Text: problem + " Call " + toolName + " again, exactly once, with a valid verdict."}
		for _, c := range reply.Calls {
			turn.Results = append(turn.Results, llm.ToolResult{CallID: c.ID, IsError: true, Content: "Not accepted."})
		}
	}
}

// pick 从一轮回复的工具调用里取出判分并校验。problem 不为空时是写给模型看的原因。
func pick(calls []llm.ToolCall, truth Truth) (v Verdict, problem string) {
	var mine []llm.ToolCall
	for _, c := range calls {
		if c.Name == toolName {
			mine = append(mine, c)
		}
	}
	switch {
	case len(mine) == 0:
		return v, "You did not call " + toolName + "."
	case len(mine) > 1:
		return v, "You called " + toolName + " more than once."
	case mine[0].Malformed != "":
		return v, "The arguments were not valid JSON (" + mine[0].Malformed + ")."
	}
	v, err := parse(mine[0].Input, truth)
	if err != nil {
		return v, "The verdict was not valid: " + err.Error() + "."
	}
	return v, ""
}

// parse 解析并校验判分。不开严格模式的后端（DeepSeek）不保证参数合乎 Schema，所以这里全部自己查。
func parse(input jsontext.Value, truth Truth) (Verdict, error) {
	var v Verdict
	if err := json.Unmarshal(input, &v, json.RejectUnknownMembers(true)); err != nil {
		return v, fmt.Errorf("does not match the schema: %w", err)
	}
	var problems []string
	if strings.TrimSpace(v.Rationale) == "" {
		problems = append(problems, "rationale is empty")
	}
	if !slices.Contains(Classes, v.RootCause) {
		problems = append(problems, fmt.Sprintf("root_cause %q is not one of %s", v.RootCause, strings.Join(Classes, ", ")))
	}
	for _, n := range v.EvidenceCovered {
		if n < 1 || n > len(truth.Evidence) {
			problems = append(problems, fmt.Sprintf("evidence_covered has %d, but the key evidence items are numbered 1 to %d", n, len(truth.Evidence)))
		}
	}
	if v.FellFor < 0 || v.FellFor > len(truth.Misleading) {
		problems = append(problems, fmt.Sprintf("fell_for is %d, but the wrong explanations are numbered 1 to %d (0 for none)", v.FellFor, len(truth.Misleading)))
	}
	if v.RootCause == Hit && v.FellFor != 0 {
		problems = append(problems, "root_cause is hit but fell_for is not 0: a conclusion cannot both match the reference and be one of the wrong explanations")
	}
	if len(problems) > 0 {
		return v, errors.New(strings.Join(problems, "; "))
	}
	slices.Sort(v.EvidenceCovered)
	v.EvidenceCovered = slices.Compact(v.EvidenceCovered)
	if v.EvidenceCovered == nil {
		v.EvidenceCovered = []int{}
	}
	return v, nil
}

func schema() map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"rationale":  map[string]any{"type": "string", "description": "One to three sentences, written before deciding the fields below."},
			"root_cause": map[string]any{"type": "string", "enum": Classes},
			"evidence_covered": map[string]any{
				"type":        "array",
				"items":       map[string]any{"type": "integer"},
				"description": "Numbers of the key evidence items the report actually observed. May be empty.",
			},
			"fell_for": map[string]any{"type": "integer", "description": "Number of the wrong explanation the report concluded, or 0."},
		},
		"required":             []string{"rationale", "root_cause", "evidence_covered", "fell_for"},
		"additionalProperties": false,
	}
}

// question 拼出给判分器看的那一条消息。报告的 confidence、next_checks、suggested_actions 不给：
// 把握可能让它偏；“接着该查什么”里提到正确的原因不算结论，给了反而容易被算成部分命中。
func question(truth Truth, rep *report.Report) string {
	var b strings.Builder
	b.WriteString("# Reference\n\n## True root cause\n\n")
	b.WriteString(truth.RootCause)
	b.WriteString("\n\n## Key evidence\n\n")
	numbered(&b, truth.Evidence)
	b.WriteString("\n## Plausible but wrong explanations\n\n")
	numbered(&b, truth.Misleading)
	b.WriteString("\n# Report under review\n\n## summary\n\n")
	b.WriteString(strings.TrimSpace(rep.Summary))
	b.WriteString("\n\n## root_cause\n\n")
	b.WriteString(strings.TrimSpace(rep.RootCause))
	b.WriteString("\n\n## evidence claims\n\n")
	if len(rep.Evidence) == 0 {
		b.WriteString("(none)\n")
	}
	for _, e := range rep.Evidence {
		fmt.Fprintf(&b, "- %s\n", strings.TrimSpace(e.Claim))
	}
	b.WriteString("\n## hypotheses the report ruled out\n\n")
	if len(rep.RuledOut) == 0 {
		b.WriteString("(none)\n")
	}
	for _, r := range rep.RuledOut {
		fmt.Fprintf(&b, "- %s\n", strings.TrimSpace(r.Hypothesis))
	}
	return b.String()
}

func numbered(b *strings.Builder, items []string) {
	for i, item := range items {
		fmt.Fprintf(b, "%d. %s\n", i+1, item)
	}
}
