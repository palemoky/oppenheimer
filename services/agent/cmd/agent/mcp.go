package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/palemoky/oppenheimer/pkg/logx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/mcpserver"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

// MCP 入口的指标（设计 6c 第 5 节）。标签是工具名（登记过的那几个，加 system_overview）和结果（ok、error、timeout、busy）。
var (
	mcpCalls        = otelx.Counter(meter, "agent.mcp.calls", "Tool calls made through the MCP endpoint, by tool and result (ok, error, timeout, busy).")
	mcpCallDuration = otelx.Histogram(meter, "agent.mcp.call.duration", "Wall time of one MCP tool call in seconds, including time spent queueing.")
)

func recordMCPCall(ctx context.Context, name, result string, elapsed time.Duration) {
	attrs := metric.WithAttributes(attribute.String("tool", name), attribute.String("result", result))
	mcpCalls.Add(ctx, 1, attrs)
	mcpCallDuration.Record(ctx, elapsed.Seconds(), attrs)
}

// newMCPServer 把登记好的工具（和概况，overview 可以是 nil）做成 MCP server。serve 的 /mcp 和 agent mcp 用同一个。
func newMCPServer(tools *tool.Registry, overview func(context.Context) []loop.BriefSection, logger *slog.Logger) *mcp.Server {
	return mcpserver.New(mcpserver.Config{Tools: tools, Overview: overview, Version: version(), Logger: logger, OnCall: recordMCPCall})
}

// mcpHandler 是挂在 /mcp 上的 Streamable HTTP 入口。
//   - 无状态：不读不写会话头，GET、DELETE 回 405。工具都是互不相干的只读查询，用不着会话；这也是 2026-07-28 的规范的方向。
//   - 应答是普通的 JSON，不是事件流：没有要中途推给客户端的东西。
//   - 没有鉴权（和 /ask 一样靠 Service 只在集群内、端口转发要 kubeconfig）。挡得住的只有浏览器那一路：
//     SDK 默认拒绝“从本机地址进来、Host 却不是本机”的请求（DNS 重绑定），这里再挡掉网页发起的跨站请求。
func mcpHandler(srv *mcp.Server) http.Handler {
	h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv },
		&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	return http.NewCrossOriginProtection().Handler(h)
}

// mcpCmd 在 stdio 上跑同一个 MCP server：集群里的 Agent 不在时，客户端在本机拉起它
// （后端的地址经端口转发给，Kubernetes 用 -kubeconfig 加 -impersonate，参数和 agent tool 一样）。
// stdout 是协议的通道，日志只打到 stderr。
func mcpCmd(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	var cfg serveConfig
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	fs.SetOutput(stderr)
	toolFlags(fs, &cfg)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	logger := logx.New(serviceName, stderr, logx.ParseLevel(os.Getenv(logx.LevelEnv)))
	tools, err := buildTools(cfg, logger)
	if err != nil {
		fmt.Fprintln(stderr, "mcp:", err)
		return 1
	}
	overview, err := buildBrief(cfg)
	if err != nil {
		fmt.Fprintln(stderr, "mcp:", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	logger.InfoContext(ctx, "mcp server on stdio", "tools", len(tools.Defs()), "overview", overview != nil)
	transport := &mcp.IOTransport{Reader: io.NopCloser(stdin), Writer: nopWriteCloser{stdout}}
	// 客户端关掉 stdin 或者进程收到信号时 Run 返回；这两种都是正常结束。
	if err := newMCPServer(tools, overview, logger).Run(ctx, transport); err != nil && ctx.Err() == nil && !errors.Is(err, io.EOF) {
		fmt.Fprintln(stderr, "mcp:", err)
		return 1
	}
	return 0
}

type nopWriteCloser struct{ io.Writer }

func (nopWriteCloser) Close() error { return nil }
