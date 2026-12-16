package eval

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

// Variant 是变体清单里的一项：一种配置，跑 Repeats 遍。
type Variant struct {
	// Name 只允许字母、数字、下划线：它是运行目录名的一部分。
	Name     string `json:"name"`
	Provider string `json:"provider"`
	// Model 为空时用这个后端的默认模型。
	Model  string `json:"model"`
	Effort string `json:"effort"`
	// MaxTurns 为 0 时用 loop.DefaultLimits 的值。
	MaxTurns int `json:"max_turns"`
	// SystemFile 为空时用编译进去的系统提示；相对路径按清单文件所在的目录。
	SystemFile string `json:"system_file"`
	// QuestionSuffix 不为空时空一行接在问题后面。
	QuestionSuffix string `json:"question_suffix"`
	// OpsNotes 为真时把运维备注（DiagnoseConfig.OpsNotes）接在问题后面；备注是空的时候什么都不加。
	OpsNotes bool `json:"ops_notes,omitzero"`
	// Brief 为真时第一轮之前由程序查一遍概况（loop.Runner.Brief）。
	Brief bool `json:"brief,omitzero"`
	// TurnNotice 为真时每轮告诉模型用了几轮（loop.Runner.TurnNotice）。
	TurnNotice bool `json:"turn_notice,omitzero"`
	// ToolGroups 是在共用的基础工具之外再给这个变体的可选工具组（PrepareConfig.Groups 的键），例如 "tempo"、"istio"、"mysql"。
	// 组里和基础工具同名的工具替换基础的那个。
	// 为空时工具和以前完全一样（同一个注册表），旧的清单能原样重跑。
	ToolGroups []string `json:"tool_groups,omitzero"`
	Repeats    int      `json:"repeats"`
}

// Manifest 是变体清单文件。
type Manifest struct {
	Variants []Variant `json:"variants"`
}

var variantName = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

// ParseManifest 解析变体清单并核对：未知字段、名字不合法或重复、repeats 小于 1、max_turns 为负都报错。
func ParseManifest(b []byte) (Manifest, error) {
	var m Manifest
	if err := json.Unmarshal(b, &m, json.RejectUnknownMembers(true)); err != nil {
		return Manifest{}, fmt.Errorf("parse variants: %w", err)
	}
	if len(m.Variants) == 0 {
		return Manifest{}, errors.New("variants: the list is empty")
	}
	seen := make(map[string]bool, len(m.Variants))
	for i, v := range m.Variants {
		switch {
		case !variantName.MatchString(v.Name):
			return Manifest{}, fmt.Errorf("variants[%d]: name %q must match [A-Za-z0-9_]+", i, v.Name)
		case seen[v.Name]:
			return Manifest{}, fmt.Errorf("variants[%d]: duplicate name %q", i, v.Name)
		case v.Repeats < 1:
			return Manifest{}, fmt.Errorf("variant %s: repeats must be at least 1", v.Name)
		case v.MaxTurns < 0:
			return Manifest{}, fmt.Errorf("variant %s: max_turns must not be negative", v.Name)
		}
		seen[v.Name] = true
	}
	return m, nil
}

// Contestant 是准备好、可以开跑的一个变体。
type Contestant struct {
	Variant
	// Model 是补上默认值之后的模型名（Variant.Model 可能为空）。
	Model string
	// SystemSHA256 是系统提示的摘要，写进 meta.json 的 prompt_sha256。
	SystemSHA256 string
	Runner       *loop.Runner
	Price        llm.Price
}

// PrepareConfig 是 Prepare 的依赖。
type PrepareConfig struct {
	// Dir 是清单文件所在的目录，相对的 system_file 按它找。
	Dir string
	// DefaultSystem 是编译进去的系统提示。
	DefaultSystem string
	// Tools 是所有参赛者共用的基础工具注册表（建好之后只读，工具可以并发调用）。
	Tools *tool.Registry
	// Groups 是可选的工具组：组名 → 工具。变体在 tool_groups 里点名的组接在基础工具后面，
	// 和基础工具重名的替换掉基础的那个；没点名的不给。同一个组的工具在所有点了它的变体之间共用（排队之类的状态也共用）。
	Groups map[string][]tool.Tool
	// GroupHint 是变体点了一个没有提供的组时，接在错误信息后面的一句提示（例如哪个组要哪个参数）。
	GroupHint string
	// Getenv 取密钥用，nil 时用 os.Getenv。
	Getenv func(string) string
	// Brief 查概况，给清单里 brief 为真的变体用；有这样的变体而它是 nil 时 Prepare 报错。
	Brief func(ctx context.Context) []loop.BriefSection
	// GroupBrief 是点了某个工具组的变体改用的概况（组名 → 查概况），例如带新观测的那一份。没有列在这里的组用 Brief。
	GroupBrief map[string]func(ctx context.Context) []loop.BriefSection
	// NewClient 建模型的客户端，nil 时用 llm.New。测试里换成按脚本回放的假实现。
	NewClient func(llm.Options) (llm.Client, error)
}

// Prepare 把每个变体变成可以跑的参赛者。缺密钥、模型不在价格表里、系统提示读不到都在这里报错，
// 不要跑到一半才失败。
func Prepare(m Manifest, cfg PrepareConfig) ([]Contestant, error) {
	getenv := cfg.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	newClient := cfg.NewClient
	if newClient == nil {
		newClient = llm.New
	}
	out := make([]Contestant, 0, len(m.Variants))
	for _, v := range m.Variants {
		// Fallback 和 serve 的默认值一样（只对 anthropic 有意义）。
		opts := llm.Options{Provider: v.Provider, Model: v.Model, Effort: v.Effort, Fallback: true}
		if err := opts.Resolve(getenv); err != nil {
			return nil, fmt.Errorf("variant %s: %w", v.Name, err)
		}
		if opts.APIKey == "" {
			return nil, fmt.Errorf("variant %s: no API key for provider %s: set %s", v.Name, v.Provider, llm.KeyEnv(v.Provider))
		}
		price, err := llm.PriceOf(opts.Model)
		if err != nil {
			return nil, fmt.Errorf("variant %s: %w", v.Name, err)
		}
		system := cfg.DefaultSystem
		if v.SystemFile != "" {
			path := v.SystemFile
			if !filepath.IsAbs(path) {
				path = filepath.Join(cfg.Dir, path)
			}
			b, err := os.ReadFile(path)
			if err != nil {
				return nil, fmt.Errorf("variant %s: system prompt: %w", v.Name, err)
			}
			system = string(b)
		}
		if strings.TrimSpace(system) == "" {
			return nil, fmt.Errorf("variant %s: the system prompt is empty", v.Name)
		}
		client, err := newClient(opts)
		if err != nil {
			return nil, fmt.Errorf("variant %s: %w", v.Name, err)
		}
		limits := loop.DefaultLimits()
		if v.MaxTurns > 0 {
			limits.MaxTurns = v.MaxTurns
		}
		tools, err := variantTools(v, cfg)
		if err != nil {
			return nil, err
		}
		runner := &loop.Runner{LLM: client, Tools: tools, System: system, Limits: limits, Price: price, TurnNotice: v.TurnNotice}
		if v.Brief {
			if cfg.Brief == nil {
				return nil, fmt.Errorf("variant %s: brief is on but no overview source is configured (it needs -prometheus-url)", v.Name)
			}
			runner.Brief = cfg.Brief
			from := ""
			for _, g := range v.ToolGroups {
				fn, ok := cfg.GroupBrief[g]
				if !ok {
					continue
				}
				if from != "" {
					return nil, fmt.Errorf("variant %s: tool groups %q and %q both replace the overview", v.Name, from, g)
				}
				runner.Brief, from = fn, g
			}
		}
		out = append(out, Contestant{
			Variant: v, Model: opts.Model, SystemSHA256: digest([]byte(system)), Price: price, Runner: runner,
		})
	}
	return out, nil
}

// variantTools 返回变体 v 的工具注册表：没有 tool_groups 时就是共用的那个（工具定义的列表和顺序一个字节都不变），
// 否则是基础工具加上它点名的组。组里的工具和基础工具重名时用组里的替换基础的那个（例如 "istio" 组给的是
// 打开了开关的 kube_get）；两个点名的组给了同名的工具、点了没有提供的组、同一个组点了两次都是错误。
func variantTools(v Variant, cfg PrepareConfig) (*tool.Registry, error) {
	if len(v.ToolGroups) == 0 {
		return cfg.Tools, nil
	}
	var base []tool.Tool
	if cfg.Tools != nil {
		for _, d := range cfg.Tools.Defs() {
			t, _ := cfg.Tools.Get(d.Name)
			base = append(base, t)
		}
	}
	// from 记下每个组里的工具名来自哪个组，用来认出两个组重名。
	from := make(map[string]string)
	var extra []tool.Tool
	for i, g := range v.ToolGroups {
		group, ok := cfg.Groups[g]
		switch {
		case slices.Contains(v.ToolGroups[:i], g):
			return nil, fmt.Errorf("variant %s: tool group %q is listed twice", v.Name, g)
		case !ok:
			available := slices.Sorted(maps.Keys(cfg.Groups))
			msg := fmt.Sprintf("variant %s: tool group %q is not provided (provided: %v)", v.Name, g, available)
			if cfg.GroupHint != "" {
				msg += "; " + cfg.GroupHint
			}
			return nil, errors.New(msg)
		}
		for _, t := range group {
			name := t.Def().Name
			if prev, dup := from[name]; dup {
				return nil, fmt.Errorf("variant %s: tool groups %q and %q both provide %s", v.Name, prev, g, name)
			}
			from[name] = g
			if j := slices.IndexFunc(base, func(b tool.Tool) bool { return b.Def().Name == name }); j >= 0 {
				base[j] = t // 替换同名的基础工具
				continue
			}
			extra = append(extra, t)
		}
	}
	reg, err := tool.NewRegistry(append(base, extra...)...)
	if err != nil {
		return nil, fmt.Errorf("variant %s: tools: %w", v.Name, err)
	}
	return reg, nil
}

func digest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
