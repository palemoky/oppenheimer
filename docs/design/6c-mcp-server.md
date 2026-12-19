# 6c 设计：把诊断工具做成 MCP server

状态：**主人已确认**（2026-12-19 写，同一天定了，第 8 节的六件事都按建议）。取舍记在 [ADR-0065](../adr/0065-mcp-server-thin-adapter.md)，计划见 [phase-6-agent.md](../plan/phase-6-agent.md) 的 6c。

## 1. 先说结论

- 诊断 Agent 的十几个只读工具（Prometheus、Loki、Tempo、Kubernetes、pprof、MySQL）现在只有 Agent 自己的循环能用。做成 MCP server 之后，Claude Code 这类客户端可以直接调它们：人和模型一起排查时，用的是和 Agent 同一套裁剪过、守着只读边界的工具，不用另开一堆端口转发手敲 PromQL。
- 不重写工具。MCP 这一层只是一个薄的适配：把 `tool.Registry` 里的每个工具登记到 MCP server 上，调用时转给原来的 `Call`。
- 主要的形态是集群里的 Agent 多一个 `/mcp` 路径（Streamable HTTP，无状态），客户端经 `kubectl port-forward` 连。另留一个本机的 `agent mcp` 子命令走 stdio，集群里的 Agent 不在的时候用。
- 不做“让 MCP 客户端触发一次完整诊断”的工具：那要花模型的钱、跑几分钟，而客户端自己就是在做诊断的那个模型。

## 2. MCP 现在是什么样（2026-12-19 查的）

- **规范**：最新的修订是 2026-07-28。和这件事有关的改动：去掉了 `initialize` 握手和协议层的会话，每个请求自己带版本等元数据，协议变成无状态的；Streamable HTTP 不再有 `Mcp-Session-Id`；老的 HTTP+SSE 传输弃用；Roots、Sampling、Logging 弃用。来源是[规范的变更记录](https://modelcontextprotocol.io/specification/2026-07-28/changelog)。
- **Go SDK**：官方的 `github.com/modelcontextprotocol/go-sdk`，从 Go 模块代理查到最新的稳定版是 **v1.9.1**（2026-12-07），要求 Go 1.25 以上。它支持的协议版本是 `2026-07-28`、`2025-11-25`、`2025-06-18`、`2025-03-26`、`2024-11-05`（在临时模块里调 `mcp.SupportedProtocolVersions()` 打出来的），老客户端也连得上。
- **和我们的工具对得上的接口**（`go doc` 读的）：
  - `(*Server).AddTool(t *Tool, h ToolHandler)`：输入的 schema 可以是任何能序列化成 JSON Schema 的值，参数以原始 JSON（`json.RawMessage`）交给 handler，校验由 handler 自己做。我们的工具正好是“自己带 schema、自己解析和校验参数”，不用改成 SDK 的泛型写法。
  - 工具出错要放在结果里（`IsError: true` 加一段文字），不是协议层的错误：模型要看得见才能改参数重试。这和 `tool.Tool.Call` 返回的错误“写给模型看”是同一个约定。
  - `NewStreamableHTTPHandler` 有 `Stateless` 选项（不读不写会话头，`GET`、`DELETE` 回 405），和 2026-07-28 的方向一致；`JSONResponse` 让应答是普通的 JSON 而不是事件流。
  - `ToolAnnotations.ReadOnlyHint`：告诉客户端这个工具不改环境。它只是提示，真正的只读边界仍然在 ServiceAccount 的权限和工具的代码里。
  - `NewInMemoryTransports`：测试里把客户端和 server 直接接起来，不用起进程。
- 依赖：SDK 自己带进来 13 个模块（`google/jsonschema-go`、`golang.org/x/oauth2`、`golang-jwt/jwt` 等）。OAuth 那一套我们不用。

## 3. 放在哪、怎么连

比较过的三种：

| 做法 | 好处 | 问题 |
|---|---|---|
| **A. 集群里的 Agent 加 `/mcp`（建议）** | 后端的地址、只读的 ServiceAccount、MySQL 的只读账号都是现成的；客户端只要一条端口转发；用的权限和 Agent 完全一样 | 集群里的 Agent 挂了就用不了；同一个进程里多一个入口 |
| B. 本机的 `agent mcp`，stdio | 不依赖集群里的 Agent；客户端直接拉起进程，最常见的接法 | 每个后端都要端口转发（Prometheus、Loki、Tempo、三组 MySQL），还要 kubeconfig 加 `-impersonate`；要一个包装脚本管这些转发 |
| C. 单独部署一个 MCP 的 Deployment | 和 Agent 互不影响 | 多一份清单、一份权限、一份密码的挂载，内容和 Agent 的一模一样 |

建议 A 为主，B 顺手带上：

- A：`serve` 的 mux 上多挂一个 `/mcp`。无状态、JSON 应答。Service 仍然只在集群内，客户端用 `kubectl -n monitoring port-forward svc/agent 18080:8080`，地址是 `http://127.0.0.1:18080/mcp`。
- B：`agent mcp` 子命令，stdio，用的是同一段登记工具的代码和 `toolFlags`（和现有的 `agent tool` 一样的参数）。它的用处是“出事的时候集群里的 Agent 恰好也不在”。包装脚本（起端口转发再拉起它）先不写，等真的要用的时候再说。
- C 不做：它解决的“互不影响”在这里不值一份重复的清单。

两种都用同一个函数建 server，差别只在传输。

## 4. 暴露哪些工具

- **现有的只读工具原样暴露**：名字、说明、参数的 schema 都用 `Def()` 里的。说明本来就是写给模型看的，不用另写一套。线上现在是 14 个（`KNOWLEDGE_DIR` 空着，文档工具没有登记；`submit_report` 是循环自己加的，不在登记表里，不暴露）。
- **多一个 `system_overview`**：就是 Agent 开场的那份概况（告警、各服务的黄金信号、中间件、最近的变更、`podstat`）。它是程序查的，不花模型的钱，一次调用顶十来次查询，对客户端的模型同样有用。
- **不暴露 `diagnose`（整次诊断）**：理由在第 1 节。要一次完整的诊断仍然用 `POST /ask`。
- **结果只给裁剪后的文字**（`Result.Text`，再过一遍 20 KiB 的上限）。原始结果（`Raw`）不给：它本来只落盘，动辄几百 KB，会把客户端的上下文撑满。pprof 的原始文件要用的话仍然走 `agent tool -raw-out`。
- **不用 `structuredContent`、不写输出的 schema**：工具的结果是给模型读的文字，没有固定的结构。
- 每个工具带 `readOnlyHint: true`、`openWorldHint: false`。

## 5. 边界和保护

MCP 这个入口和 `/ask` 不一样：它不花模型的钱，但它让调用方直接驱动工具，而工具是会给后端加负载的（R1 里 Agent 的查询把 Loki 撑死过，见[设计 6b 的 5.2](6b-agent-iteration.md)）。

- **只读的边界不变**：MCP 的调用走的是和 Agent 一样的身份（集群里是 ServiceAccount `agent`，本机是 `-impersonate`），权限一个都不加。
- **对客户端不存在的命名空间**：和 `serve` 一样默认藏着 `chaos-mesh`。主人要拿它参加盲测，从工具里看得到故障注入的对象就泄题了。用现有的 `-hidden-namespaces` 可以改。
- **并发和时限**：整个 MCP 入口同时最多跑 4 个调用，多的排队，排不到回“忙”；每个调用的时限和循环里一样（`tool.TimeoutOf`）。客户端一口气并发十几个查询时，压力不会原样落到 Loki 上。
- **没有鉴权**：和 `/ask`、`/runs` 一样，靠“Service 只在集群内、要有 kubeconfig 才能端口转发”。这一点要写明：集群里任何能访问 `agent.monitoring:8080` 的 Pod 都能调。现在集群里没有不可信的工作负载，够用；要对外就得加（规范推荐 OAuth，SDK 里有）。
- **浏览器那一路**：SDK 默认拒绝“从本机地址进来、`Host` 却不是本机”的请求（防 DNS 重绑定），不关；另外用标准库的 `http.CrossOriginProtection` 包一层，挡掉网页发起的跨站请求。
- **留痕**：每次调用打一条日志（工具名、参数的大小、结果、耗时），记一个计数和一个耗时的直方图，标签只有工具名和结果（`ok`、`error`、`timeout`、`busy`），都是有限的枚举。参数的内容不进指标。

## 6. 代码

- `services/agent/internal/mcpserver`（新包）：`New(reg *tool.Registry, overview func(ctx) []loop.BriefSection, opts) *mcp.Server`。把登记表里的每个工具用 `Server.AddTool` 挂上；handler 里做并发的闸、时限、调用、裁剪、错误转成 `IsError`、留痕。大约 150 行加测试。
- `cmd/agent/serve.go`：mux 上挂 `/mcp`（`NewStreamableHTTPHandler`，`Stateless`、`JSONResponse`）。
- `cmd/agent/mcp.go`：`agent mcp` 子命令，`toolFlags` 加 `buildTools`，`server.Run(ctx, &mcp.StdioTransport{})`。日志只能打到 stderr：stdout 是协议的通道。
- 清单不用改（同一个端口、同一个 Service）。
- 版本登记到 `docs/infra/versions.md`；`go.mod` 加依赖后跑 `go work sync`。
- 模型分工：适配层和测试主会话写（不到 200 行，相关的文件都读过）。

## 7. 怎么验证

1. 单元测试（带 `-race`）：用 `NewInMemoryTransports` 接一个客户端，列工具（名字、说明、schema 和登记表一致，都带只读的提示）；调一个假工具拿到文字；工具返回错误时结果是 `IsError` 而不是协议错误；超过并发上限时回“忙”；超时按超时记；藏起来的命名空间照样藏着。
2. HTTP：`httptest` 起 `serve` 的 mux，用 SDK 的客户端走 Streamable HTTP 调一次；`GET /mcp` 回 405；带跨站的 `Origin` 被拒绝。
3. 集群（动集群：只是换 Agent 的镜像，和 12-19 那次一样，先登记再问）：部署后端口转发，在 Claude Code 里加上这个 server，列出工具，让它用这些工具回答一个巡检问题；看 Agent 的日志和指标里有这几次调用。
4. stdio：本机用 `agent mcp` 加一条 Prometheus 的端口转发连一次，确认能列工具、能调 `prom_query`。

Claude Code 里怎么加 HTTP 的 MCP server（命令和 `.mcp.json` 的写法）实现时对着它的文档核对，不凭记忆；仓库里放不放一份 `.mcp.json` 到时再定（地址是本机端口转发的，放了也不带密钥）。

## 8. 主人定的六件事（2026-12-19，都按建议）

1. **放在哪**：集群里的 Agent 加 `/mcp` 为主，另带一个本机 stdio 的 `agent mcp` 子命令。建议：同意。
2. **暴露什么**：现有的只读工具原样暴露，加一个 `system_overview`；不暴露整次诊断。建议：同意。
3. **不加鉴权**，靠集群内的 Service 加端口转发，并写明这个假设。建议：同意，要对外时再加。
4. **默认仍然藏着 `chaos-mesh`**（为了盲测）。建议：同意。
5. **并发上限 4、时限同循环、每次调用留痕**。建议：同意，数字跑过之后再调。
6. **依赖官方的 Go SDK v1.9.1**，补一篇 ADR 记“为什么做成薄适配、为什么是无状态的 HTTP”。建议：同意。

## 8.1 实现时定下的和发现的（2026-12-19）

- **SDK 对 schema 比模型的 API 严**：`Server.AddTool` 要求输入的 schema 带 `"type": "object"`，没有就 panic。测试里的假工具用的是空 schema，一接上就崩了。适配层补上这一项（不改工具自己的 map）：登记工具发生在启动时，一个工具少写一项不该让整个 Agent 起不来。
- **截断放在哪**：工具的结果和循环里一样过一遍 20 KiB 的上限；概况是每一节各自截，不对整份再截一遍，否则六节加起来超了会丢掉后面几节。
- **请求被取消时**返回协议错误，别的错误都在结果里。排队时客户端断开的不占名额。
- **stdio 的子命令**用 `IOTransport` 接进程的标准输入输出（测试里换成管道）；客户端关掉输入就正常退出。它不装配遥测（和 `agent tool` 一样），指标只有集群里的那个有。
- **指标**：`agent.mcp.calls`（工具名、结果）和 `agent.mcp.call.duration`，耗时含排队的时间。
- **本机验过的**（不动集群）：`agent mcp` 加一条 Prometheus 的端口转发，手写 JSON-RPC 走了初始化、列工具（9 个加 `system_overview`）、调 `prom_alerts`，拿到了集群里真实的告警。协商到的协议版本是客户端报的那个（试的是 `2025-11-25`）。
- **`go work sync` 顺带改了 gateway 的 `go.mod`**（把一个直接依赖标成间接的，和这件事无关），没有带进这次改动。

## 8.2 怎么用（2026-12-19 对着 Claude Code 的文档核对过，并实际接了一次）

集群里的那个（平时用这个）：

```sh
export KUBECONFIG=$HOME/.kube/oppenheimer.yaml
kubectl -n monitoring port-forward svc/agent 18080:8080      # 开着，用完再关
claude mcp add --transport http oppenheimer http://127.0.0.1:18080/mcp   # 只用做一次，默认是 local 范围
claude mcp list                                              # oppenheimer ... ✔ Connected
```

会话里用 `/mcp` 看连接状态。工具的名字是 `mcp__oppenheimer__<工具名>`，例如 `mcp__oppenheimer__system_overview`。端口转发没开时这个 server 显示连不上，不影响别的。

- **范围**：`claude mcp add` 默认写到 `~/.claude.json` 里这个项目名下（local，只有自己看得到）。要放进仓库给别人用是 `--scope project`，写的是 `.mcp.json`：`{"mcpServers": {"oppenheimer": {"type": "http", "url": "http://127.0.0.1:18080/mcp"}}}`（`url` 的条目必须带 `type`）。仓库里现在没有放。
- **本机的 stdio**（集群里的 Agent 不在时）：先给要用的后端各开一条端口转发，`.mcp.json` 的条目是 `command` 加 `args`，例如 `agent mcp -prometheus-url http://127.0.0.1:19090 -loki-url http://127.0.0.1:13100 -kubeconfig ... -impersonate system:serviceaccount:monitoring:agent`。二进制用 `scripts/cluster/agent-eval.sh build` 出的那个。
- **输出的大小**：Claude Code 对一次 MCP 工具的输出默认到 25000 个 token 为止（`MAX_MCP_OUTPUT_TOKENS` 可调），超过 1 万会提示。我们单个工具的上限是 20 KiB，`system_overview` 实测 8.8 KB，都在里面。
- **实际接的那一次**：`claude mcp list` 显示已连接；用 `claude -p` 起了一个只许用这组工具的会话问巡检问题，它调了 `system_overview`，据此答了“没有告警、错误率没有抬高”，并指出两处想再看的；Agent 的日志里有这一次调用（8693 字节、63 毫秒）。它还想调一个没放进许可名单的 `prom_query_range`，被 Claude Code 的权限拦了，这是会话那边的限制，不是 server 的。

## 9. 面试上值得记的

- MCP 的工具错误分两层：协议错误（找不到工具、请求不合法）和工具自己的错误（放在结果里、`isError`）。后一种必须让模型看得见，它才能改参数重试；这和自己写 Agent 循环时“把错误当成工具结果交回去”是同一个道理。
- 2026-07-28 的修订把协议改成无状态的原因：有会话的 HTTP 服务不好放在负载均衡后面、不好水平扩展；握手的信息改成每个请求自带。只读的查询工具天然适合无状态。
- 工具的注解（`readOnlyHint` 等）只是提示，客户端不能拿不可信的 server 给的注解做安全决定；真正的边界在 server 这边的权限上。
- 把内部工具开放给别的客户端时，原来由“自己的循环”保证的东西（并发、时限、输出的大小）要搬到入口上：调用方不再是自己写的那段代码。
