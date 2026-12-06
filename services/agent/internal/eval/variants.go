package eval

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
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
	Repeats    int  `json:"repeats"`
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
	// Tools 是所有参赛者共用的工具注册表（建好之后只读，工具可以并发调用）。
	Tools *tool.Registry
	// Getenv 取密钥用，nil 时用 os.Getenv。
	Getenv func(string) string
	// Brief 查概况，给清单里 brief 为真的变体用；有这样的变体而它是 nil 时 Prepare 报错。
	Brief func(ctx context.Context) []loop.BriefSection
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
		runner := &loop.Runner{LLM: client, Tools: cfg.Tools, System: system, Limits: limits, Price: price, TurnNotice: v.TurnNotice}
		if v.Brief {
			if cfg.Brief == nil {
				return nil, fmt.Errorf("variant %s: brief is on but no overview source is configured (it needs -prometheus-url)", v.Name)
			}
			runner.Brief = cfg.Brief
		}
		out = append(out, Contestant{
			Variant: v, Model: opts.Model, SystemSHA256: digest([]byte(system)), Price: price, Runner: runner,
		})
	}
	return out, nil
}

func digest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
