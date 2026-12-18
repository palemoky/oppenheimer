package judge

import (
	"bufio"
	"bytes"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/report"
)

// File 是落盘的一份判分（评测一轮里每个参赛者目录下的 verdict.json）。
// 版本、摘要、模型都跟着每一份走：汇总时先核对它们一致，不一致的不放在一起算。
type File struct {
	JudgeVersion string `json:"judge_version"`
	PromptSHA256 string `json:"prompt_sha256"`
	// Model 是实际作答的模型。
	Model    string `json:"model"`
	Scenario string `json:"scenario"`
	// EvidenceTotal 是这个场景的关键证据一共几条，evidence_covered 的分母。
	EvidenceTotal int       `json:"evidence_total"`
	Verdict       Verdict   `json:"verdict"`
	Asks          int       `json:"asks"`
	Usage         llm.Usage `json:"usage"`
	CostUSD       float64   `json:"cost_usd"`
	JudgedAt      time.Time `json:"judged_at"`
}

// NewFile 把一次判分的结果包成落盘的形式。
func NewFile(scenario string, truth Truth, res Result, costUSD float64, now time.Time) File {
	return File{
		JudgeVersion:  Version,
		PromptSHA256:  PromptSHA256(),
		Model:         res.Model,
		Scenario:      scenario,
		EvidenceTotal: len(truth.Evidence),
		Verdict:       res.Verdict,
		Asks:          res.Asks,
		Usage:         res.Usage,
		CostUSD:       costUSD,
		JudgedAt:      now.UTC(),
	}
}

// Current 回答这份判分是不是按现在的口径判的。不是的要重判，不能和新的混着算。
func (f File) Current() bool {
	return f.JudgeVersion == Version && f.PromptSHA256 == PromptSHA256()
}

// WriteFile 把 v 写成 JSON：先写临时文件再改名，进程中途死了不会留下半个文件被下一步当成结果读。
func WriteFile(path string, v any) error {
	data, err := json.Marshal(v, json.Deterministic(true))
	if err != nil {
		return fmt.Errorf("encode %s: %w", path, err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0o600); err != nil {
		return fmt.Errorf("write %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("rename %s: %w", tmp, err)
	}
	return nil
}

// ReadFile 读一份落盘的判分。
func ReadFile(path string) (File, error) {
	var f File
	data, err := os.ReadFile(path)
	if err != nil {
		return f, fmt.Errorf("read verdict: %w", err)
	}
	if err := json.Unmarshal(data, &f); err != nil {
		return f, fmt.Errorf("decode %s: %w", path, err)
	}
	return f, nil
}

var (
	scenarioID = regexp.MustCompile(`^s[0-9]{3}$`)
	controlID  = regexp.MustCompile(`^c[0-9]{3}$`)
)

// DefaultControlsDir 是对照场景的答案所在的目录（相对仓库根）。对照场景不注入故障，没有 scenario.yaml，
// 不放在 chaos/scenarios 下：那里的每一个目录都是一个要注入的故障，编排脚本按目录挑场景。
const DefaultControlsDir = "chaos/eval/controls"

// IsControl 回答 id 是不是对照场景（cNNN）：不注入故障，正确的回答是“没有故障”。
// 汇总时它不进按故障场景算的那些表，单独出一节。
func IsControl(id string) bool { return controlID.MatchString(id) }

// ValidID 回答 id 是不是合法的场景号：故障场景 sNNN 或对照场景 cNNN。
func ValidID(id string) bool { return scenarioID.MatchString(id) || controlID.MatchString(id) }

// TruthDirs 是两种场景的答案各在哪个目录下：<目录>/<场景号>/truth.md。
type TruthDirs struct {
	// Scenarios 是故障场景（sNNN）的目录，通常是 chaos/scenarios。
	Scenarios string
	// Controls 是对照场景（cNNN）的目录，通常是 DefaultControlsDir。
	Controls string
}

// LoadTruth 读一个场景的答案，按场景号是故障场景还是对照场景去对应的目录找。编号先校验格式：它会被拼进路径。
func LoadTruth(dirs TruthDirs, id string) (Truth, error) {
	var base string
	switch {
	case scenarioID.MatchString(id):
		base = dirs.Scenarios
	case controlID.MatchString(id):
		base = dirs.Controls
	default:
		return Truth{}, fmt.Errorf("bad scenario id %q", id)
	}
	path := filepath.Join(base, id, "truth.md")
	md, err := os.ReadFile(path)
	if err != nil {
		return Truth{}, fmt.Errorf("read truth: %w", err)
	}
	t, err := ParseTruth(md)
	if err != nil {
		return Truth{}, fmt.Errorf("%s: %w", path, err)
	}
	return t, nil
}

// LoadReport 读一次运行交的报告（运行目录里的 report.json）。文件不存在返回 os.ErrNotExist（包装过的）：
// 没交报告的运行不判分，汇总时算成“没给结论”，由调用方决定。
func LoadReport(path string) (*report.Report, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read report: %w", err)
	}
	rep, err := report.Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return rep, nil
}

// Label 是一份报告的参照标注（chaos/eval/labels/*.jsonl 的一行）。
type Label struct {
	// Run 是运行目录的名字。
	Run      string `json:"run"`
	Scenario string `json:"scenario"`
	ChaosRun string `json:"chaos_run,omitzero"`
	// Reference 是参照的判法，Classes 之一。
	Reference string `json:"reference"`
	// Unsure 表示标注的人自己拿不准；一致率另外给一个去掉这些之后的数。
	Unsure bool   `json:"unsure,omitzero"`
	Note   string `json:"note,omitzero"`
}

// ReadLabels 读一个标注文件。任何一行不合格都是错误，并指出是第几行。
func ReadLabels(path string) ([]Label, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read labels: %w", err)
	}
	var out []Label
	seen := make(map[string]bool)
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for n := 1; sc.Scan(); n++ {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var l Label
		if err := json.Unmarshal(line, &l, json.RejectUnknownMembers(true)); err != nil {
			return nil, fmt.Errorf("%s line %d: %w", path, n, err)
		}
		switch {
		case l.Run == "" || filepath.Base(l.Run) != l.Run:
			return nil, fmt.Errorf("%s line %d: bad run %q", path, n, l.Run)
		case !ValidID(l.Scenario):
			return nil, fmt.Errorf("%s line %d: bad scenario %q", path, n, l.Scenario)
		case rank(l.Reference) < 0:
			return nil, fmt.Errorf("%s line %d: reference %q is not a known class", path, n, l.Reference)
		case seen[l.Run]:
			return nil, fmt.Errorf("%s line %d: run %q is labelled twice", path, n, l.Run)
		}
		seen[l.Run] = true
		out = append(out, l)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return out, nil
}

// rank 返回判法在 Classes 里的位置，不认识的返回 -1。
func rank(class string) int {
	for i, c := range Classes {
		if c == class {
			return i
		}
	}
	return -1
}
