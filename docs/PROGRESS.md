# 进度与断点

新会话先读这里。**本文件只写“现在”**，历史在 [progress/](progress/) 里。

怎么更新（每次会话结束时）：

- “上次做到哪”“等主人定的”“下一步”“集群现在”四节**整节改写成现在的样子**，不在上面叠新的一条。
- 改写之前，把旧的“上次做到哪”原样贴到 `progress/phase-N.md` 的“按时间的断点”最上面（新的在前）。
- 实验的过程和结果写在阶段计划的那一项下面，设计上的取舍写 ADR，这里只留一句结论和链接。
- 计划变更记在 [progress/plan-changes.md](progress/plan-changes.md)。


## 当前状态

| | |
|---|---|
| 阶段 | 阶段 1 到 10 的必做项都做完了；阶段 11（Rust 优化）搁置（[ADR-0084](adr/0084-rust-targets-and-comparison.md)）。12-26 的一轮优化（PR #65）、10d 的 SSE（[ADR-0087](adr/0087-delivery-stream-sse.md)，PR #66）、慢客户端的修复（PR #67）**都合并了**；SSE 在集群上只做了部署和冒烟，没有量连接数。**下一个阶段没有定** |
| 分支 | `main` 在 `631a4f6`（#67 的合并提交），CI 通过。开着的 PR：[#68](https://github.com/palemoky/oppenheimer/pull/68) `redis-no-retry-and-warmup`（base 是 `main`，**没有合并**；分支名是动手时起的，内容见“上次做到哪”第一条，没有关重试）。本地的 `post-10d-optimizations`、`phase-10d-sse`、`backup-all-20261226`、`post-10d-sse-cluster` 都已经在 `main` 里，可以删。提交时只 add 自己的文件 |
| 没上集群的 | #67 的修复（慢客户端被断开时原因记成 `client`，在 gateway）；#68 的两处（闸门的 `Adjust` 幂等、连接池握手预热，前者在 inventory，后者所有用 Redis 的服务都有）。集群上 location、gateway 是 `b46741e-p4`，都不带这些。**再往集群上放任何东西都要主人在当次会话里单独同意** |
| 并行线 | `.claude/worktrees/phase-6c-approval`（另一个会话的检出，PR #58 早已合并）还在，没有动。本机 8097 上的 `track-demo` 是另一个会话起的旧二进制，没有动。并行时的约定：各用一个检出（worktree 里先 `make tools`）；同一时刻只有一个会话动集群或发压，动之前登记并问主人；本机 compose 共用；`api/proto`、`pkg/`、`go.work` 一边先合进 `main` |

## 上次做到哪

**写于 2026-12-26 约 03:20 UTC。**这次会话主人先后说了：“根据 PROGRESS.md 继续”（合并 #65、#66，SSE 部署并冒烟，三件顺手的事）；“可以”（跑完检查后提交、开 #67）；“合并 #67”；“待定项可以都按建议做”。最后这一句做了有明确建议的几条，没有建议或者要删东西、要发压的没有动（见“等主人定的”）。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面。

- **Redis 的两个疑点改了，PR #68，没有合并**（[ADR-0088](adr/0088-idempotent-gate-adjust-and-pool-handshake.md)，查证的过程在 [notes/redisx-warmup-and-retry.md](notes/redisx-warmup-and-retry.md)）。① inventory 对账的 `gate.Adjust` 带操作号，go-redis 把回复超时的调用重发时只加一遍（原来会加两遍而调用方看到成功）。② `redisx.Open`、`OpenLazy` 等到每个连接握完手才返回（原来 32 个里 31 个只有 TCP）。③ `reapCallTimeout`、`landGateTimeout` 旁边写了不要超过 Redis 的读超时。**和当初的建议不同的一处**：建议的第一项是“闸门一类的客户端不重试”，写了又撤了，改成它的备选项，因为设计文档 1d 的 4.16 早就定过“做成幂等的、不关重试”，而且关掉重试对锁、计数、`Reject` 不起作用。全仓库的 `make lint`（17 个模块 0 个问题）、`make test`、`make test-faults`、`make e2e` 通过；三个新用例都做过变异检查。**没有改的**：加锁和 risk 的窗口计数也会被重发执行两遍，后果和改法在 ADR 的“没有做的”。
- **看板下发了**（03:01 UTC，只有 location 一个有变化），新加的面板有数。
- **#65、#66、#67 都合并了**；SSE 上了集群（location、gateway `b46741e-p4`）并冒烟通过，过程在[阶段 10 计划](plan/phase-10-lbs.md)“上集群，量连接数和入口的行为”下面，那一项没有勾（连接数没有量）。发现：长连接那条规则（`rule/1`）在没有人订阅过的 Envoy 上，滚动 gateway 时有几十秒没有健康的上游。
- **慢客户端的测试查出一处错并修了**（#67）：连接会被写的时限断开，但原因记成 `client` 不是 `slow`（gin 的 `Flush` 把写错误吞了）。
- **901 不是卡住**：探针每秒 1 单，关单的延迟消息 900 秒后到期，积压就是 900 上下。

## 等主人定的

1. **#68 合并不合并。**
2. **#67、#68 的改动上不上集群。**要换 gateway（#67）、inventory（`Adjust`），握手预热要所有用 Redis 的服务都换才齐（order、coupon、inventory、risk、payment、location）。没有迁移。`Adjust` 的效果只有在 Redis 停顿的故障实验里才看得到。
3. **SSE 剩下的测量**：2000 条连接时 gateway 的内存、入口的连接数、普通接口的在途上限、滚动时的重连。要发压，要对具体做法单独同意。SSE 的看板和告警等它有数之后再加。
4. **加锁要不要做成幂等的**（ADR-0088“没有做的”）：现在 Redis 停顿一秒以上之后可能有一个 TTL 那么长的时间没有主，后果是转发、定时任务、对账晚一轮。改的是锁和 fencing 的代码。
5. 收拾留下的东西（都要删东西，没有动，也没有给过建议）：本地已合并的分支和 `.claude/worktrees/phase-6c-approval`；集群命名空间里三个空的 `PodNetworkChaos`；仓库里没有部署过的镜像。
6. 以前留下的：`chaos.sh`、`bench.sh` 在集群上跑一遍；抽查 12 份判分（材料在 `tmp/agent-eval/judge-spotcheck.md`，不入库）；地图上叠门店、配送范围、派单的连线做不做；下一个阶段做哪个。

主人已经定了的（更早的在 [progress/phase-9.md](progress/phase-9.md) 里）：

- 12-26（第二次会话）“待定项可以都按建议做”：Redis 的修改做了（#68）；看板下发了；**入口的 EnvoyPatchPolicy 先不开**（等真有人用推送、看到 503 再定）；**两条事件喂的规则继续观察、不改成生效**。
- 12-26（第二次会话）：“两个都合并”“部署并冒烟，不发压”、三件顺手的事；“可以”（#67）；“合并 #67”。上集群的同意只对当次有效。
- 12-26：“按照收益顺序做优化，然后把 10d 的 SSE 做一下”。
- 12-25：10c“先做运维的全局”、10d“先轮询，再加 SSE”。

## 下一步

1. **先 `gh pr view 68` 看 CI 和合并了没有，再问“等主人定的”第 1、2 条。**
2. 再往集群上部署：`IMAGE_TAG=<提交号>-p4 GO_TAGS=faults scripts/cluster/images.sh all <服务>` 构建，**部署时不带 `GO_TAGS`**（`IMAGE_TAG=<tag> scripts/cluster/services.sh deploy <服务>`），先 `services.sh render <服务>` 和 `helm get manifest` 比过；滚 gateway 时从操作端开着经入口的请求循环（要带 `Host: api.oppenheimer.test` 和 `X-User-Id`），并先经入口订阅一次，让 `rule/1` 在带地址的那个 Envoy 上走过流量。**在 `k3s-agent-1` 上加任何带 requests 的东西之前先算 ADR-0080“后果”里的那笔账**（余 45m）；动集群之前读 [infra/cluster-state.md](infra/cluster-state.md)。集群上走一单配送的做法在阶段 10 计划“走了一单”那一条。
3. 以后再做压测或故障实验：风控的准备和收尾在[计划文件](plan/phase-9-risk.md)“压测的收尾”和“故障实验”两处，领券的在阶段 8 计划“阶段 8 留下的三个问题”的“三轮共用的”；脚本在 `tmp/9b-faults/`、`tmp/p8-left/`（不入库）；`wait-quiet`、`recon` 带 `LOADTEST_IMAGE_TAG=848a1ad-r9`。**领券的压测现在带着风控那一跳，和 12-21 之前的数不能直接比。故障注入和发压要主人在当次会话里对具体做法明说同意**，记在这里的同意和笼统的“都做”不算。
4. 提交前跑 `make lint test`、`make test-faults`、`make e2e`（e2e 要 `make up`，不只是 `up-core`）；改了告警规则跑 `make rules-test`；新加 runbook 要有固定的七节。**加一个服务或消费组时，`business.yaml` 里 `ServiceMetricsMissing` 和 `ConsumerNotConsuming` 的清单要跟着加**；那时还要改的脚本清单在阶段 9 计划“骨架”一项。测试里要造“命令执行了、回复晚到”用 `testredis.Proxy`。
5. 集群上的 e2e：`make cluster-e2e`（约 6 分钟，另加构建十个镜像约 6 分钟；会停订单从库的应用线程，不要和对账同时跑）。换了 risk、coupon、order、location、gateway 之后都没有跑过。加一个服务时要改的：`scripts/cluster/e2e.sh` 的镜像清单、`e2e.Dockerfile`、`test-job.yaml` 的变量、需要基线数据的加进 `seed-job.yaml`。
6. 模型分工：风控的决策、降级、规则集的替换由主会话（Fable）写或逐行看；表达式、过滤器、测试、脚本、chart 可以派出去（9a 就是这么分的）。
7. 阶段 6 留下、没有排进去的：app 类为什么弱；对照场景以后放最前；Kafka 和 Redis 工具、模型分层、多 Agent 对比、带确认的处置动作。等主人有时间：抽查判分器（**新会话不要替主人填，也不要先把判分器和主会话的标注告诉主人**）；盲测（**和主人说话时不要讲没揭晓的场景的内容**）。

## 集群现在

**这次会话对集群做了三件；明细在 [infra/cluster-state.md](infra/cluster-state.md) 最上面一条，动集群之前先读。**

1. 2026-12-26 02:01 UTC：location 换成 `b46741e-p4`。02:03 UTC：gateway 换成 `b46741e-p4`，路由多一条 `streams` 规则、多一份流量策略 `gateway-streams`。
2. 02:05 到 02:07 UTC：冒烟走了一单配送（用户 88000004，订单 `924483041706180612`，已送达；骑手 660000 已下线），库里多这一单。
3. 03:01 UTC：`monitoring.sh dashboards`，9 个看板和仓库一致（只有 location 一个有变化，没有删的）。

- 03:05 UTC 看的：在响的只有 Watchdog。02:17 UTC 看的：三个节点 Ready，命名空间里没有不在 Running 的 Pod。镜像：location、gateway `b46741e-p4`，risk、coupon、order `54a41b4-p4`，payment `27a2035-p4`，inventory `b08e397-p4`，orderindex `289bbed-p4`。
- 这次起的探测循环和三个 `port-forward` 都停了。告警规则和仓库一致（12-25 20:16 UTC 下发的）。
- 延迟关单的消费组 `order.order-close-delay` 的积压在 900 上下是常态（见“上次做到哪”）。
- 操作端的 `kubectl` 要 `export KUBECONFIG=$HOME/.kube/oppenheimer.yaml`。

## 阻塞项与待确认

- **本机 `make test` 连的是 `mysql-test`（3307，内存盘）**，不是 `mysql`（3306）；手工设 `OPPENHEIMER_TEST_MYSQL_DSN` 的地方（比如 location 的 bench）照旧。为什么：每个用例各建一套库（order 一套 384 张表），落盘的实例上 order 一个包要 814 秒，原因和数在 compose 文件 `mysql-test` 的注释里。它的内存盘上限 4 GB，全仓库跑完用了约 370 MB。
- **偶发失败的测试 12-26 修了一轮**（原来的七条记录在 [progress/phase-9.md](progress/phase-9.md) 里）。“没有再见到”不等于根治，再出现时先看没有动的几处：order 的 `reapCallTimeout`、coupon 的 `landGateTimeout` 都是 1 秒；`readdegrade_test.go` 里有一个“整轮清扫 400 毫秒内完成”的断言；`markTimeout` 500 毫秒。**那两个 1 秒不要直接放长**（原因写在它们旁边的注释里和 ADR-0088）。
- `redisx.Open` 现在多一步握手（#68）。本机到 Redis 的端口转发偶尔停顿 1 秒，这一步会跟着慢 1 秒（上限 2 秒，不算错误）：跑检查时 `TestOpenWarmsThePool` 见过一次 1.04 秒。
- SSE 没有做的：看板和告警；集群上的连接数；`gateway_stream_polls_total` 数的是轮数不是调用数，做看板时注意。

## 设备状态（上次已知）

| 设备 | 状态 |
|---|---|
| MacBook Pro | 备用；只用来远程连 Mac mini |
| Ubuntu 3900X | **开机（2026-12-25 11:57 UTC 起；12-23 03:55 UTC 关机修无线网卡，12-24 开过两小时）**，三台虚拟机在运行。**12-25 12:13 到 12:16 UTC 装了全部待升级的包，12:21 UTC 重启过：内核 7.0.0-56（回退用的 7.0.0-48 留着，7.0.0-44 清了），没有待升级的包**；板载口 `enp39s0` 没有链路（12-25 第一次开机起就是，没有查线）；`logrotate.service` 是失败的（cloud-init 的日志在配置里重复定义，12-24 就有，没有修）。12-23 关机前：2026-12-15 开的机，内存 48GB（虚拟机 14、15、14 GiB），k3s 三个节点 Ready，Ubuntu 26.04.1，有线经 PCIe 网卡 `enp41s0` 接在网桥 `br0` 上（千兆，192.168.50.7），Wi-Fi（.8，`ssh ubt`）和板载口（.6，插着一根线）是管理通道；三台虚拟机在运行并设了自启 |
| Mac mini | 开机（2026-12-15）；k6 2.4.0，有线接入；2026-11-21 起是开发机和集群操作端（见 `docs/infra/hardware.md`） |
| DS218+ | 开机（2026-12-15）；备份的 NFS 没有单独核对，今晚的备份任务成功即说明它是好的 |

## 本机开发环境

开发机是 Mac mini（2026-11-21 起），干净的 2 库环境。MacBook 时期的明细（4 个订单库、归档、造数的用法）在 [infra/local-dev.md](infra/local-dev.md)。

- `make up` 起依赖（compose，现在起着，17 个容器），`make up-core` 只起 MySQL、Redis、Kafka，够跑 `make test`；`make run` 起九个服务（gateway 8080、order 8081、inventory 8082、payment 8083、orderindex 8084、cdc 8085、location 8087、coupon 8088、risk 8091，gRPC 是 HTTP 端口加 1000，gateway 的管理端口 8089），日志在 `./tmp/logs/`；`make seed` 写示例 SKU；`make e2e` 在独立的 `e2e_*` 库上自己起一套服务（要 8080 等端口空着）。
- 后台起的 `make run` 收不到 Ctrl-C，停它用 `kill -TERM <run-local.sh 的 pid>`。
- 演示页：`go run ./services/location/cmd/track-demo`（默认听 `0.0.0.0:8097`，给主人看的地址是 `http://192.168.50.19:8097/`）；要先 `make up`、`make run`、`make seed`，并且 `location_db` 里有门店和骑手（现在有 2000 家、2000 名，12-25 灌的）。
- k6 在跑的时候不在本机跑测试、lint、构建镜像。

## 历史记录

都是从本文件原样搬出去的，没有删改。别的文档里写“见 PROGRESS.md 的某一段”的，按小节标题到对应的文件里搜。

| 文件 | 内容 |
|---|---|
| [progress/phase-9.md](progress/phase-9.md) | 阶段 9 和之后（10c、10d、12-26 的优化）：以后每次会话的断点（2026-12-21 起；第一次会话之前的那一条在 phase-8.md） |
| [progress/phase-8.md](progress/phase-8.md) | 阶段 8：2026-12-19 起每次会话的断点 |
| [progress/phase-6.md](progress/phase-6.md) | 6a：2026-12-03 起每次会话的断点 |
| [progress/phase-4.md](progress/phase-4.md) | 4a、4b：2026-11-24 到 12-02 每次会话的断点；“4b：B3 的准备”“4a 收尾”“Agent 的模型后端可换”“mysql-main 的内存”等分段记录 |
| [progress/phase-3.md](progress/phase-3.md) | 3a 到 3e：3b 各轮压测、“3b 收尾”、3c 告警质量检查、3d、3e；“开发和操作搬到 Mac mini” |
| [progress/phase-2.md](progress/phase-2.md) | “2a 做到哪”“2c 做到哪”“2d 做到哪” |
| [progress/phase-1.md](progress/phase-1.md) | 1c、1d 时写的“上次做到哪”“下一步”，各步骤留下没做的事 |
| [progress/session-log.md](progress/session-log.md) | 2026-11-11 到 11-17 的会话日志（含教训） |
| [progress/plan-changes.md](progress/plan-changes.md) | 计划变更记录（还在用，接着往后加） |
