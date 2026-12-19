// Package mcpserver 把诊断 Agent 的只读工具登记成一个 MCP server（设计 6c、ADR-0065）。
//
// 它是一层薄的适配：工具的名字、说明、参数的 schema、解析和校验都是 tool.Tool 自己的，这里只做入口该做的事：
//   - 并发的闸和时限。在 Agent 的循环里这两样由循环保证；这里的调用方是别人的客户端，要搬到入口上。
//   - 工具的错误放进结果（IsError），不当成协议错误：模型要看得见才能改参数重试。
//   - 只给裁剪后的文字，原始结果不给。
//   - 每次调用留痕。
//
// 没有会话、没有运行内的状态：每次调用互不相干（tool.CallFrom 返回 nil，和手工调工具一样）。
package mcpserver

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

const (
	// Name 是 server 报给客户端的名字。
	Name = "oppenheimer-diagnostics"
	// OverviewTool 是概况那个工具的名字。
	OverviewTool = "system_overview"
	// CallBusy 是排队没排到的调用在留痕里的结果，和 loop 的 ok、error、timeout 并列。
	CallBusy = "busy"

	defaultMaxInFlight = 4
	defaultQueueWait   = 30 * time.Second
)

const instructions = "Read-only diagnostic tools for the Oppenheimer order system running on Kubernetes: metrics (Prometheus), " +
	"logs (Loki), traces (Tempo), Kubernetes objects and events, Go runtime profiles, and MySQL session and lock state. " +
	"Nothing here changes the cluster. Results are trimmed; when a result says it was truncated, narrow the query. " +
	"Start with " + OverviewTool + " when you do not yet know where to look."

const overviewDescription = "A fixed overview of the system collected in one call: firing and pending alerts, request rate, errors and latency " +
	"of every service compared with earlier, middleware health, recent changes (rollouts, restarts), and per-pod TCP and memory signals " +
	"when available. It is not complete: a quiet overview does not mean nothing is wrong. Takes no arguments."

// Config 是建 server 要的东西。
type Config struct {
	// Tools 是要暴露的工具，原样登记。
	Tools *tool.Registry
	// Overview 不为 nil 时多登记一个 system_overview（Agent 开场的那份概况）。它要自己守时限。
	Overview func(ctx context.Context) []loop.BriefSection
	// Version 是报给客户端的版本，空的时候是 "dev"。
	Version string
	// MaxInFlight 是同时在跑的调用数的上限，0 是 4。QueueWait 是排不到名额时最多等多久，0 是 30 秒。
	MaxInFlight int
	QueueWait   time.Duration
	// ToolTimeout 是一次调用的默认时限（工具自己声明了更长的用它的），0 是循环的默认值。
	ToolTimeout time.Duration
	// Logger 为 nil 时不打日志。
	Logger *slog.Logger
	// OnCall 不为 nil 时每次调用结束后调一次（记指标）。result 是 ok、error、timeout、busy 之一。
	OnCall func(ctx context.Context, name, result string, elapsed time.Duration)
}

type server struct {
	cfg Config
	sem chan struct{}
}

// New 建一个登记好工具的 MCP server。它可以同时接多个连接（HTTP），也可以只跑一个（stdio）。
func New(cfg Config) *mcp.Server {
	if cfg.MaxInFlight <= 0 {
		cfg.MaxInFlight = defaultMaxInFlight
	}
	if cfg.QueueWait <= 0 {
		cfg.QueueWait = defaultQueueWait
	}
	if cfg.ToolTimeout <= 0 {
		cfg.ToolTimeout = loop.DefaultLimits().ToolTimeout
	}
	if cfg.Version == "" {
		cfg.Version = "dev"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	s := &server{cfg: cfg, sem: make(chan struct{}, cfg.MaxInFlight)}
	srv := mcp.NewServer(&mcp.Implementation{Name: Name, Title: "Oppenheimer diagnostics", Version: cfg.Version},
		&mcp.ServerOptions{Instructions: instructions})
	if cfg.Tools != nil {
		for _, def := range cfg.Tools.Defs() {
			t, _ := cfg.Tools.Get(def.Name)
			srv.AddTool(&mcp.Tool{
				Name: def.Name, Description: def.Description, InputSchema: objectSchema(def.Schema), Annotations: readOnly(),
			}, s.handler(def.Name, tool.TimeoutOf(t, cfg.ToolTimeout), capped(t.Call)))
		}
	}
	if cfg.Overview != nil {
		srv.AddTool(&mcp.Tool{
			Name: OverviewTool, Description: overviewDescription, Annotations: readOnly(),
			InputSchema: map[string]any{"type": "object", "properties": map[string]any{}, "additionalProperties": false},
		}, s.handler(OverviewTool, cfg.ToolTimeout, s.overview))
	}
	return srv
}

// objectSchema 返回带着 "type": "object" 的参数 schema。模型的 API 接受省掉这一项的写法，MCP 的 SDK 不接受
// （AddTool 会 panic）：补上它，免得一个工具的 schema 少写一项就让整个 Agent 起不来。不改原来的 map。
func objectSchema(schema map[string]any) map[string]any {
	if schema["type"] == "object" {
		return schema
	}
	out := maps.Clone(schema)
	if out == nil {
		out = make(map[string]any, 1)
	}
	out["type"] = "object"
	return out
}

// readOnly 是每个工具都带的注解。它只是给客户端的提示：真正的只读边界在访问后端用的身份和工具的代码里。
func readOnly() *mcp.ToolAnnotations {
	closed := false
	return &mcp.ToolAnnotations{ReadOnlyHint: true, OpenWorldHint: &closed}
}

type callFunc func(ctx context.Context, input jsontext.Value) (tool.Result, error)

// handler 包一个工具：排队、时限、调用、把结果和错误变成 MCP 的结果、留痕。
// 它只在请求本身被取消时返回错误（协议层的）；工具的错误都在结果里。
func (s *server) handler(name string, timeout time.Duration, call callFunc) mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		began := time.Now()
		input := req.Params.Arguments
		if len(input) == 0 {
			input = jsontext.Value(`{}`)
		}
		text, result := s.run(ctx, timeout, call, input)
		elapsed := time.Since(began)
		// 参数的内容不进日志：里面可能有很长的查询；大小够用来对账。
		s.cfg.Logger.InfoContext(ctx, "mcp tool call", "tool", name, "result", result,
			"input_bytes", len(input), "text_bytes", len(text), "duration_ms", elapsed.Milliseconds())
		if s.cfg.OnCall != nil {
			s.cfg.OnCall(ctx, name, result, elapsed)
		}
		if err := ctx.Err(); err != nil && result != loop.CallOK {
			return nil, err
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: text}},
			IsError: result != loop.CallOK,
		}, nil
	}
}

// run 排到名额之后在时限里调一次，返回给客户端的文字和留痕用的结果。
func (s *server) run(ctx context.Context, timeout time.Duration, call callFunc, input jsontext.Value) (text, result string) {
	wait := time.NewTimer(s.cfg.QueueWait)
	defer wait.Stop()
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-wait.C:
		return fmt.Sprintf("Busy: %d tool calls are already running and none finished within %s. This call was not executed; "+
			"retry it, and send fewer calls at the same time.", cap(s.sem), s.cfg.QueueWait), CallBusy
	case <-ctx.Done():
		return "Canceled before the call started.", loop.CallError
	}

	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	res, err := safeCall(callCtx, call, input)
	te, selfTimed := errors.AsType[*tool.TimeoutError](err)
	if selfTimed {
		timeout = te.After
	}
	switch {
	case err == nil:
		// 不在这里再截一遍：工具的结果由 capped 截过，概况是每一节各自截的（和循环里一样）。
		return res.Text, loop.CallOK
	case selfTimed || (errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil):
		return fmt.Sprintf("Timed out after %s. Narrow the time range or make the query cheaper.", timeout), loop.CallTimeout
	default:
		return tool.Cap("Error: " + err.Error()), loop.CallError
	}
}

// capped 把工具的结果截到 tool.MaxResultBytes 以内：各工具自己的裁剪之外的最后一道，和循环里一样。
func capped(call callFunc) callFunc {
	return func(ctx context.Context, input jsontext.Value) (tool.Result, error) {
		res, err := call(ctx, input)
		res.Text = tool.Cap(res.Text)
		return res, err
	}
}

// safeCall 把工具里的 panic 变成错误：一个工具的 bug 不该让整个进程退出（它同时还是诊断 Agent）。
func safeCall(ctx context.Context, call callFunc, input jsontext.Value) (res tool.Result, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("tool crashed: %v", p)
		}
	}()
	return call(ctx, input)
}

// overview 把概况的各节排成一段文字。和循环里不同，这里没有步骤号：客户端不交带引用的报告。
func (s *server) overview(ctx context.Context, _ jsontext.Value) (tool.Result, error) {
	sections := s.cfg.Overview(ctx)
	if len(sections) == 0 {
		return tool.Result{}, errors.New("the overview returned nothing; query the individual tools instead")
	}
	var b strings.Builder
	b.WriteString("System overview. It covers only a fixed set of signals, so a quiet overview does not mean nothing is wrong.")
	for _, sec := range sections {
		title := sec.Title
		if sec.Failed {
			title += " (this section failed; what follows is the reason, not data)"
		}
		fmt.Fprintf(&b, "\n\n## %s\n%s", title, tool.Cap(sec.Text))
	}
	return tool.Result{Text: b.String()}, nil
}
