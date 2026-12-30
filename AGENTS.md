# AGENTS.md

本文件是所有 AI Agent 在本仓库工作时的规则。开始任何工作前先读完本文件，再读 `docs/PROGRESS.md`。

## 项目是什么

Oppenheimer 是一个用于练习的高并发分布式订单系统，目的是为 Go 和 Agent 开发面试积累工业级场景的实战经验。它不是要上线的产品，**学习价值优先于交付速度**：

- 关键设计（一致性、分片、限流、故障恢复）要让仓库主人理解原理，不能只给能跑的代码。
- 每个重要取舍写进 `docs/adr/`，说明为什么选它、放弃了什么。
- 遇到有面试价值的点，记到对应阶段计划文件的「面试考点」一节。

完整目标见 `docs/GOALS.md`，阶段总览见 `docs/ROADMAP.md`。

## 每次会话的流程

**开始时**

1. 读 `docs/PROGRESS.md`，确认当前阶段、上次做到哪、下一步是什么、有没有阻塞项。
2. 读当前阶段的 `docs/plan/phase-N-*.md`，找到第一个未勾选的任务。
3. 如果任务需要开发机以外的设备（见 `docs/infra/hardware.md`），先提醒主人开机，不要假设设备在线。

**进行中**

- 完成一个任务就在阶段计划文件里勾掉对应的 checkbox，不要攒到最后。
- 计划与实际情况不符时，先改计划文件再动手，并在 `docs/progress/plan-changes.md` 里记一笔。
- 做出架构层面的决定时新增一篇 ADR。

**结束时**

更新 `docs/PROGRESS.md`：做完了什么、停在哪、下一步具体做什么、未解决的问题。写到另一个没有任何上下文的 Agent 能直接接手的程度。

`PROGRESS.md` 只写“现在”，不是日志：

- “上次做到哪”“等主人定的”“下一步”“集群现在”整节改写，不在上面叠新的一条，不留“上一条作废”这类标记。
- 改写前看一眼旧的“上次做到哪”：以后还用得上的（做成了什么、留下没做的事、主人定的长期有效的规矩）在 `docs/progress/phase-N.md` 对应的小节里补一两行。逐次会话的断点不保留，要查用 `git log -- docs/PROGRESS.md`。
- 实验的结论和数字写在阶段计划的那一项下面，这里只留一句结论和链接。整个文件控制在 150 行以内。

所有文档都只记结论，不记流水：

- 不记宿主机和虚拟机的硬件调整、系统升级、开关机和重启的经过。对现状有影响的结果在 `docs/infra/hardware.md` 或 `docs/infra/cluster-state.md` 里写一句，踩到的坑写进对应的 runbook。
- 不记精确到分钟的时间、release 的版本号、临时目录、清理和恢复的经过、代码是哪个模型写的、主人的原话和征得同意的过程。留的是日期、结论、关键数字、缺陷的根因和修法。
- 阶段计划里一项实验通常 3 到 10 行：做法、假设成立与否、数字、发现的缺陷、留下的问题。同一件事只写在一处，别处用链接。
- `docs/infra/cluster-state.md` 按组件写现状，动过集群之后把对应的小节整节改写。

## 模型分工

主会话用 Fable。派发子任务时按复杂度选模型：

| 模型 | 用于 |
|---|---|
| Fable | 规划、架构决策、一致性和并发相关的核心代码、故障根因分析、代码评审 |
| Opus | 常规功能实现、较复杂的重构、调试 |
| Sonnet | 单元测试、YAML 和 Helm、脚本、文档 |
| Haiku | 代码和信息检索、git 操作、监控 CI 结果、格式整理、简单查询 |

派出去不一定更省：子 Agent 是冷启动的，主会话要写任务说明，它要重新读文件，回来还要验收。下面两种情况由主会话直接做：

- 一两条命令就能完成的事（`git status`、一次 `rg`、`make fmt`、一次提交）。步骤多或输出长、而主会话只需要结论时才派给 Haiku。
- 主会话已经读过相关文件的小改动（大约 50 行以内、一两个文件）。成块的独立任务才按上表派出去。

涉及资金、库存、订单状态的代码一律由 Fable 编写或评审，不下放。

推送之后等 CI、看结果一律派给 Haiku 子 Agent（`gh pr checks <PR 号> --watch`），主会话不自己轮询或在后台等。让它只报回结论：是否全部通过、失败的 job 名和关键的一两行错误、各 job 的耗时有没有明显变化。CI 失败后的根因分析再按上表选模型。

## 给子 Agent 派任务

主会话负责规划、拆分和验收，具体任务按上表的分工派给子 Agent。为避免上下文污染和浪费 token，**只给子 Agent 当前任务需要的上下文**：

- 任务说明自成一体：要做什么、完成标准、能改哪些目录、必须遵守的约束（从本文件里摘出相关的几条，不要让它通读全部文档）。
- 给出它需要的接口和类型定义（proto、表结构、函数签名），或指明具体文件路径，不要让它自己在仓库里摸索。
- 不传与任务无关的历史讨论、其他阶段的计划、其他服务的实现细节。
- worktree 是从 `main` 建的。任务基于其他分支时，在任务说明里写明分支名，让它先把自己的分支快进到那个分支。
- worktree 里没有 `./bin`（不入库）。需要 `make fmt` 或 `make proto` 时让它先运行 `make tools`。
- 明确要求它报告“与设计不一致的地方”和“认为设计存在的问题”。1a 里两个真实的一致性缺陷都是这样被发现的。
- 要求它返回简短结果：改了哪些文件、测试是否通过、遇到的问题和没做完的部分。不要返回大段代码或日志。
- 主会话验收后再合并：读 diff、跑 `make lint test`。涉及资金、库存、订单状态的代码由 Fable 逐行评审。

## 并行与 worktree

互相没有依赖的任务可以派给多个子 Agent，各自在独立的 git worktree 里并行完成。

- **适合并行**：不同服务的独立功能、互不相干的 Helm chart、各自独立的测试或文档、不同的故障实验清单。
- **不要并行**：会改同一批文件的任务；有先后依赖的任务（例如先定 proto 再写实现）；`pkg/` 公共库、`api/proto/`、`go.work`、数据库表结构这类共享部分的改动，先在主线串行完成，再分出去并行。
- 每个 worktree 一个分支，任务说明里写清楚它能改的目录范围。
- 合并回主线前各自通过 `make lint test`，合并后在主线再跑一次。
- `docs/PROGRESS.md` 和阶段计划的 checkbox 只由主会话更新，子 Agent 把结果报回来，避免文档冲突。
- 合并时用 `git cherry-pick` 只取子 Agent 自己的提交。`go.work.sum` 冲突时保留任意一边再运行 `go work sync` 重新生成。合并完删除 worktree 和对应分支。

## 工程规范

**Go**

- Go 1.27，多模块用 go workspace。模块间的依赖要在 `go.mod` 里加指向本地目录的 `replace`（`go mod tidy` 不读 `go.work`）。
- 常用命令都在 `Makefile` 里，`make help` 查看。`make test` 和 `make e2e` 需要先 `make up`。只验证一个模块时用 `make test MODULES=$PWD/services/<模块>`（指定用例加 `GOFLAGS='-run=...'`），不要在模块目录里直接 `go test`：没有 Makefile 导出的 `OPPENHEIMER_TEST_MYSQL_DSN` 等环境变量时，对着 MySQL、Redis、Kafka 的用例全部被跳过，输出仍然是 `ok`。proto 改动后运行 `make proto` 并把 `api/gen` 一起提交。
- 对外 HTTP 接口规范先行（ADR-0005）：先改 `api/openapi/gateway.yaml`，运行 `make openapi`，把生成的 `services/gateway/internal/httpapi/oas/oas.gen.go` 一起提交，再改 handler。
- 对外 HTTP（gin），服务间 gRPC。不引入 go-zero、Kratos 等重框架。
- 尽可能使用新版语言和标准库特性，例如 `sync.WaitGroup.Go`、`encoding/json/v2`、`for range n`、range-over-func 迭代器、`min`/`max`/`clear`、`slices` 和 `maps` 包、`log/slog`、`testing/synctest`、`b.Loop()`、`t.Context()`、`os.Root`。写之前用 `go doc` 确认该特性在当前 Go 版本可用，不凭记忆；有新写法时不用旧写法。
- 错误必须处理或显式向上返回，用 `fmt.Errorf("...: %w", err)` 包装。
- 环境变量形式的配置用 `pkg/envx` 读：一个变量一行，范围写在调用里，全部读完看一次 `Err()`，变量之间的约束单独写在后面（例子是 order 的 `config.validate`）。不在各服务里再写解析的辅助函数。报错里不带变量的值（DSN 里有密码）。
- 服务启动时用 `kafkax.DeclareTopics` 声明自己用到的 topic，死信 topic 用 `TopicSpec.DLQPartitions` 带出来，不手写“开连接、建 topic、关连接”。
- 事务要带结果出来时用返回值（各服务的 `inTxValue`，没有重试的用 `mysqlx.InTxValue`），不在事务的闭包里给外面的变量赋值：事务会因为死锁重做，也可能最后没有提交，捕获的变量会把一次被回滚的尝试的结果带出去。
- 所有跨进程调用带 `context` 和超时。时限逐跳收紧：总时限只在入口设一次，每一跳给下一跳单独设一个更短的时限（服务之间用 `grpcx.WithHopTimeout`）。这一跳的预算写在 Envoy 边车的出站路由上（`deploy/envoy/`），进程里的时限等于它加 `grpcx.SidecarMargin`（500 毫秒）：两个数不能相等，边车要先超时，慢下游才会被摘除。有测试核对两处。见 ADR-0020、设计文档 1d 的 5.6。
- 重试的规则：只重试幂等的操作；一条调用链上只有一层重试（同步调用链上不重试，由客户端带幂等键重试；异步的由消费者重试）；退避带抖动；重试有上限，耗尽后的去向要明确。客户端库可能自己重试（go-redis 默认会），非幂等的操作要先确认它被执行两次的后果。
- “自己是好的、依赖坏了或功能被关掉”时返回 `errx.Degraded`（`FAILED_PRECONDITION` 加降级原因码），不要返回 `UNAVAILABLE`：调用方的边车会把 `UNAVAILABLE` 算成这个服务的失败，连续 5 次就把整个服务摘掉。gateway 按原因码映射成 503。见设计文档 1d 的 6.16。
- 边车看不到的依赖（Redis、MySQL 的从库和冷库）用 `pkg/breaker` 熔断；可以降级的功能在 `pkg/degrade` 登记开关，自动降级和人工开关走同一条代码路径。可选的依赖不能挡住启动（`redisx.OpenLazy`、`mysqlx.OpenLazy`）。
- 消费者对普通错误不设重试上限（依赖不可用时让分区停住等它恢复），死信只收 handler 标成 `kafkax.Permanent` 的。所以 handler 里“数据本身不对、重试也不会成功”的错误必须标成 `Permanent`，否则会永久挡住分区。见 ADR-0021。
- 服务之间的熔断和并发上限在 Envoy 边车的配置里，不在业务代码里；改之前先读设计文档 1d 的 5.3（实测的行为和三个坑）。
- 并发代码必须有 `-race` 测试；一致性逻辑（幂等、扣减、状态机）必须有并发场景的测试。
- 提交前通过 `make lint test`。CI（`.github/workflows/ci.yml`）会对每个 go module 跑 lint、build、vet 和带 `-race` 的测试。PR 上只跑受改动影响的模块，推到 `main` 时全跑（规则在 `scripts/ci-plan.sh` 开头；要在分支上全跑一次用 `gh workflow run ci.yml --ref <分支>`）。

**数据与一致性**

- 金额用整数分，不用浮点。
- 订单状态变更只能走状态机，SQL 更新带状态前置条件（`WHERE status = ?`）。
- 所有写接口幂等，消费者按至少一次投递来设计。
- 不使用跨库分布式事务（XA），用本地消息表加补偿。

**可观测**

- 埋点只依赖 OpenTelemetry SDK（链路、指标），不直接绑定具体后端，见 ADR-0004。
- 日志用 `slog` 输出 JSON，带 trace id。手边有请求或消息处理的 ctx 时一律用带 ctx 的方法（`InfoContext` 这一类），trace id 是从 ctx 里取的。
- 装配在 `pkg/otelx`（每个服务的 `run` 开头调用 `Setup`），gRPC、Kafka、MySQL、Redis、outbox 的链路和基础指标由 `pkg/` 里对应的包自动产生，业务代码不手工建 span、不重复记这些。业务指标用 `otelx.Counter` 等建在包级变量里。见设计文档 1d 第 8 节、ADR-0023。
- **指标的标签只能是有限的枚举**（结果、原因码、规则名、topic）。订单号、用户号、SKU、IP、请求路径原文一律不进标签：每种标签组合是一条独立的时间序列。它们放在 span 上（`otelx.SetOrder`、`otelx.SetUser`）。
- 只有服务端故障才把 span 标成 Error。库存不足、限流、降级是正常结果，用 `otelx.SetReason` 记原因码。
- 加指标不能改业务行为，也不为了指标新增数据库或 Redis 查询；热路径上的标签组合预先建好，不要每次分配。

**版本选择**

- 组件优先选最新的 LTS 版本；没有 LTS 的选最新的正式稳定版。
- 版本号在引入时去官方发布页查证，不凭记忆写；登记到 `docs/infra/versions.md`。
- 镜像和依赖固定到具体版本，不用 `latest`。

**基础设施**

- K8s 资源全部用 Helm 或清单文件声明并入库，不手工 `kubectl edit` 后不留痕迹。
- 密钥不入库。
- 对集群做破坏性操作（删 PVC、重置节点、清数据）前先向主人确认。故障注入实验属于计划内操作，但要先在阶段计划里登记。

**Git**

- 提交信息沿用现有风格：`type: Summary`（feat、fix、docs、refactor、test、chore）。
- 只在主人要求时提交和推送。

## 环境注意事项

- 开发机是 macOS Apple Silicon（2026-11-21 起是 Mac mini，之前是 MacBook），集群在 Ubuntu x86_64 上。镜像需要构建 `linux/amd64`（或多架构）。
- 开发机同时是压测的发压机：**k6 在跑的时候不在本机跑测试、lint、构建镜像**，正式的一轮之前先 `make down`。见 `docs/infra/hardware.md`。
- 本机容器运行时是 OrbStack。
- 拉取 GitHub 和 Docker 镜像经过 R2S 代理，超时先怀疑网络。
