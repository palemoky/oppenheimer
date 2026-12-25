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
| 阶段 | 阶段 1 到 10 的必做项都做完了；阶段 11（Rust 优化）搁置（[ADR-0084](adr/0084-rust-targets-and-comparison.md)）。**12-26 做了两件**：按收益排的一轮优化（PR #65，**已经全部在集群上**，见“上次做到哪”），和 10d 的第二步 SSE（[ADR-0087](adr/0087-delivery-stream-sse.md)，PR #66，**只在本机，没有上集群**）。10d 第一步（轮询，[ADR-0086](adr/0086-user-rider-tracking.md)）也还没有上集群。**下一个阶段没有定** |
| 分支 | 两个叠着的 PR，都没有合并：[#65](https://github.com/palemoky/oppenheimer/pull/65) `post-10d-optimizations`（优化，9 个提交，base 是 `main` 的 `15e1663`）；[#66](https://github.com/palemoky/oppenheimer/pull/66) `phase-10d-sse`（SSE 和这份文档，base 是 #65 的分支，**#65 合并之后要把它的 base 改成 `main`**）。本地还有一个 `backup-all-20261226`（拆分之前的样子，内容和 `phase-10d-sse` 相同，可以删）。两个 PR 第一次推送的 CI 全部通过（2026-12-25 约 20:05 UTC，各 43 项，最长的是 `faults` 约 9 分半）。 提交时只 add 自己的文件 |
| 没上集群的 | 只剩 #66 的东西：location 的 `TrackDispatches` 和 10d 第一步（location 的新镜像）、gateway 的 SSE（新镜像）、chart 的 `route.streams`。#65 的都上了：路由规则挪到第一条、告警 `CouponClaimUnavailable`、risk、coupon、order 的镜像 `54a41b4-p4`。**再往集群上放任何东西都要主人在当次会话里单独同意** |
| 并行线 | `.claude/worktrees/phase-6c-approval`（另一个会话的检出，PR #58 早已合并）还在，没有动。本机 8097 上的 `track-demo` 是另一个会话起的旧二进制，没有动。并行时的约定：各用一个检出（worktree 里先 `make tools`）；同一时刻只有一个会话动集群或发压，动之前登记并问主人；本机 compose 共用；`api/proto`、`pkg/`、`go.work` 一边先合进 `main` |

## 上次做到哪

**写于 2026-12-25 约 21:05 UTC（北京时间 12-26 清晨）。**主人问“项目基本做完了？有什么需要优化的”，对主会话按收益排的清单说“按照收益顺序做优化，然后把 10d 的 SSE 做一下”。做完之后主人逐步同意了四件：提交并开两个 PR（#65、#66）；上集群第一步，只下发路由那一处（19:55 UTC）；下发告警规则（20:16 UTC）；构建并部署 risk、coupon、order（20:52 到 20:56 UTC）。最后主人说“做完这个后可以达到新会话开始的状态”，**所以停在这里：SSE 那一半没有上集群，也没有问过主人要不要上**。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面。

- **入口滚动时的 41 秒 503 查清了**：12-20 那两次滚动同时改了路由里的规则条数，Envoy Gateway 按规则的序号给上游集群起名，入口看到的是一个新集群，健康检查失败后要等 60 秒才重试。chart 把通往服务的规则固定在第一条。顺带发现 `IngressGateway5xxHigh` 和几份 runbook 里的查询写死了 `rule/0`，而集群上从 12-20 起是 `rule/1`，**这条告警现在是瞎的，部署这次的 chart 之后才恢复**。待命的那个入口 Envoy 的 60 秒窗口没有解决（要开 EnvoyPatchPolicy）。见 [ADR-0054](adr/0054-ingress-connect-timeout-and-active-health-check.md) 的第二个补充、[runbook](runbooks/ingress-gateway-5xx.md)。
- **两条告警的疑点**：`RiskBlockedTrailLost` 是误报（两条留痕都在库里），留痕的结果多了 `sent_late`；领券断库时 `BreakerOpen` 不响是设计如此（gated 的路径不碰 MySQL），但那几分钟每秒上千次 503 没有任何告警，加了 `CouponClaimUnavailable`。见两份 runbook 的“历史”。
- **order 的清扫任务**置失败之前也看“落库跟不上”的记号（[ADR-0082](adr/0082-coupon-reaper-waits-for-landing.md) 的 12-26 补充）。主会话写的，变异检查过（去掉判断两个新用例都失败）。
- **偶发失败的测试修了一轮**（Opus 子 Agent，主会话看过 diff）：见“阻塞项与待确认”。
- **10d 第二步 SSE 在本机做完了**：`GET /api/v1/streams/orders/{order_id}/delivery`。连接留在 gateway，每个副本每 2 秒把在看的订单攒成批问 location（新的 `TrackDispatches`），只发变化；入口给 `/api/v1/streams/` 单独一条规则和流量策略。做了什么、测了什么、没做什么在[阶段 10 计划](plan/phase-10-lbs.md)“10d”的第二步，取舍在 ADR-0087。`make e2e` 通过（含新的 `TestDeliveryStream`）；演示页在浏览器里走了一单。
- **#65 的三个服务上了集群**（镜像 `54a41b4-p4`，从 `post-10d-optimizations` 构建，带 `faults` 标签）：部署前渲染结果和集群上的 release 除了镜像标签逐行相同；三个都是 20 秒左右滚完，新 Pod 就绪，日志里只有 order 启动时那条原来就有的连接池提示（配置算出来的，不是新的）。order 滚动前后集群内探针一直在下单：`POST /api/v1/orders` 180 次全是 202，gateway 上没有一个非 2xx，下单的 5 分钟错误率是 0；经入口每秒一次的探测三轮全是 200。**没有验证的**：三处改动各自的新行为在集群上都没有被触发过（没有 `sent_late`、没有 `COUPON_UNAVAILABLE`、清扫任务没有遇到过“落库跟不上”，新计数器还没有序列），要看到它们得做断库那一类实验，那要主人另外同意。退回：三个都没有迁移，用原来的标签重新部署（risk `e50dbfc-p4`、coupon `203bb57-p4`、order `3dd027c-p4`）。
- **验证**：全仓库的 `make lint`（17 个模块 0 个问题）、`make proto-lint`、`make test`、`make test-faults`、`make rules-test`、`make check-faults`、`make e2e`（47 个用例）在最后的代码上都通过了（e2e 之后只改过一条测试的注释和接口规范里的一句说明）。`helm` 渲染看过 gateway 的三条规则和两份流量策略。**没有做的**：`make cluster-e2e`（换了 risk、coupon、order 之后没有跑）；SSE 在集群上的任何验证。
- **文档**：`PROGRESS.md` 里“集群现在”和“本机开发环境”的明细搬到了 [infra/cluster-state.md](infra/cluster-state.md)、[infra/local-dev.md](infra/local-dev.md)（原文没有删改）；`ROADMAP.md` 阶段 10 那一行补了 10c、10d。

## 等主人定的

1. **#65、#66 合并不合并**（先 #65 再 #66）。
2. **SSE 上不上集群**（#65 的都上完了）。要做的：从 `phase-10d-sse` 构建 location、gateway 的镜像；先 location 后 gateway；gateway 这一次既换镜像又多一条路由规则和一份流量策略（`route.streams` 排在第二条，不改 `rule/0`），滚动时开着经入口的请求循环；然后量连接数和入口对长连接的行为（要量什么在[阶段 10 计划](plan/phase-10-lbs.md)“上集群，量连接数和入口的行为”那一项）。gateway 滚动正好能看待命的那个 Envoy 还有没有 40 秒的 503。
3. **入口待命的那个 Envoy 的 60 秒窗口**：要不要给 Envoy Gateway 开 EnvoyPatchPolicy 来改 `no_traffic_interval`。建议先不开：下一次换 gateway 镜像（上 SSE 的时候）开着经入口的请求循环看还有没有 503，再定。
4. SSE 的看板和告警：建议上了集群有数之后再加。
5. 收拾留下的东西（都要删东西，没有动）：本地 29 个已合并的分支和 `.claude/worktrees/phase-6c-approval`；集群命名空间里三个空的 `PodNetworkChaos`；仓库里没有部署过的镜像。
6. 以前留下的：两条事件喂的规则什么时候从观察改成生效（建议先观察）；`chaos.sh`、`bench.sh` 在集群上跑一遍；抽查 12 份判分（材料在 `tmp/agent-eval/judge-spotcheck.md`，不入库）；地图上叠门店、配送范围、派单的连线做不做；下一个阶段做哪个。

主人已经定了的（更早的在 [progress/phase-9.md](progress/phase-9.md) 最上面那一条里）：

- 12-26：对提交和开 PR、路由那一处、告警规则、risk、coupon、order 的部署各答了一次“可以”，都做完了；这些同意只对当次有效。
- 12-26：“按照收益顺序做优化，然后把 10d 的 SSE 做一下”。做了，范围见上；清扫任务原来挂在“等主人定的”里，算在这句话里做了。
- 12-26：“先合并 #63，再合并 #64”。都合并了。
- 12-25：10c“先做运维的全局”、10d“先轮询，再加 SSE”；上集群和压测那几次的“可以”只对当次有效。

## 下一步

1. **先 `gh pr view 65`、`gh pr view 66` 看合并了没有，再看“等主人定的”第 1、2 条。**两个 PR 的 CI 都是绿的；#65 合并之后把 #66 的 base 改成 `main`（`gh pr edit 66 --base main`）。部署要从对的分支：只要优化的从 `post-10d-optimizations`，带 SSE 的从 `phase-10d-sse`（它的 gateway values 里有 `route.streams`，渲染出来多一条规则和一份流量策略）。上集群之前：`IMAGE_TAG=<提交号>-p4 GO_TAGS=faults scripts/cluster/images.sh all <服务>`，`services.sh render <服务>` 和 `helm get manifest` 比过再 `deploy`；**在 `k3s-agent-1` 上加任何带 requests 的东西之前先算 ADR-0080“后果”里的那笔账**（余 45m）；动集群之前读 [infra/cluster-state.md](infra/cluster-state.md)。上了之后 `scripts/cluster/monitoring.sh rules`、`dashboards`，核对 location 看板上 12-25 加的那一块有数据。
2. 以后再做压测或故障实验：风控的准备和收尾在[计划文件](plan/phase-9-risk.md)“压测的收尾”和“故障实验”两处，领券的在阶段 8 计划“阶段 8 留下的三个问题”的“三轮共用的”；脚本在 `tmp/9b-faults/`、`tmp/p8-left/`（不入库）；`wait-quiet`、`recon` 带 `LOADTEST_IMAGE_TAG=848a1ad-r9`。**领券的压测现在带着风控那一跳，和 12-21 之前的数不能直接比。故障注入要主人在当次会话里明说同意**，上一个会话记在这里的同意不算。
3. 提交前跑 `make lint test`、`make test-faults`、`make e2e`（e2e 要 `make up`，不只是 `up-core`）；改了告警规则跑 `make rules-test`；新加 runbook 要有固定的七节。**加一个服务或消费组时，`business.yaml` 里 `ServiceMetricsMissing` 和 `ConsumerNotConsuming` 的清单要跟着加**：risk 上集群时要加它和消费组 `risk.decisions`；那时还要改的脚本清单在阶段 9 计划“骨架”一项。
4. 集群上的 e2e：`make cluster-e2e`（约 6 分钟，另加构建十个镜像约 6 分钟；会停订单从库的应用线程，不要和对账同时跑）。加一个服务时要改的：`scripts/cluster/e2e.sh` 的镜像清单、`e2e.Dockerfile`、`test-job.yaml` 的变量、需要基线数据的加进 `seed-job.yaml`。
5. 模型分工：风控的决策、降级、规则集的替换由主会话（Fable）写或逐行看；表达式、过滤器、测试、脚本、chart 可以派出去（9a 就是这么分的）。
6. 阶段 6 留下、没有排进去的：app 类为什么弱；对照场景以后放最前；Kafka 和 Redis 工具、模型分层、多 Agent 对比、带确认的处置动作。等主人有时间：抽查判分器（**新会话不要替主人填，也不要先把判分器和主会话的标注告诉主人**）；盲测（**和主人说话时不要讲没揭晓的场景的内容**）。

## 集群现在

**这次会话对集群做了三件，都是主人当次同意的；明细在 [infra/cluster-state.md](infra/cluster-state.md) 最上面两条，动集群之前先读。**

1. 2026-12-25 19:55 UTC：gateway 路由里通往服务的规则挪到第一条。没有滚动 Pod，经入口每秒一次的请求 240 次全是 200；入口上的集群名回到 `httproute/oppenheimer/gateway/rule/0`，`IngressGateway5xxHigh` 重新对得上（[ADR-0054](adr/0054-ingress-connect-timeout-and-active-health-check.md) 的第二个补充）。
2. 20:16 UTC：`monitoring.sh rules`，多一条 `CouponClaimUnavailable`；集群上的告警规则和仓库一致。看板没有重新下发。
3. 20:52、20:54、20:55 UTC：risk、coupon、order 换成 `54a41b4-p4`（见“上次做到哪”）。

- 2026-12-25 21:01 UTC 看的：三个节点 Ready，命名空间里没有不在 Running 的 Pod。镜像：risk、coupon、order `54a41b4-p4`，gateway `e50dbfc-p4`，payment `27a2035-p4`，inventory `b08e397-p4`，orderindex `289bbed-p4`，location `1fea6bc-p4`。
- 告警（21:02 UTC 看的）：在响的只有 Watchdog，没有 pending 的。20:57 到 21:02 之间 `PrometheusErrorSendingAlertsToSomeAlertmanagers`、`…ToAnyAlertmanager` 两条 pending 过：20:56:39 UTC Prometheus 往 Alertmanager 发告警时连接被重置了一次（只有这 1 次，两个都在 `k3s-server` 上，Pod 没有重启），自己消了，原因没有查。
- 延迟关单的消费组 `order.order-close-delay` 的积压一直是 901（现在、30 分钟前、2 小时前都是），不是这次引起的，没有查它为什么是个不动的数。
- 操作端的 `kubectl` 要 `export KUBECONFIG=$HOME/.kube/oppenheimer.yaml`。

## 阻塞项与待确认

- **本机 `make test` 连的是 `mysql-test`（3307，内存盘）**，不是 `mysql`（3306）；手工设 `OPPENHEIMER_TEST_MYSQL_DSN` 的地方（比如 location 的 bench）照旧。为什么：每个用例各建一套库（order 一套 384 张表），落盘的实例上 order 一个包要 814 秒，原因和数在 compose 文件 `mysql-test` 的注释里。它的内存盘上限 4 GB，全仓库跑完用了约 370 MB。
- **偶发失败的测试 12-26 修了一轮**（原来的七条记录在 [progress/phase-9.md](progress/phase-9.md) 最上面）。原因是三类：断言里用固定的容差比真实时钟（限流、应用器，改成按进度量）；和时限无关的用例碰到了 300 毫秒的闸门时限或者 100 毫秒的 slot 时限（测试里放长，验证时限的用例显式设回去；为此 order 的 `Config.GateTimeout`、coupon 的 `GateConfig.Timeout` 成了配置项，默认值不变）；go-redis 的 1 秒读超时正好等于一次 TCP 重传，连接池里的连接第一次用才握手、握手超时不重试（`pkg/testredis` 的客户端放长到 5 秒）。各用例重复跑了 20 到 100 遍。**“没有再见到”不等于根治，再出现时先看是不是下面没有动的几处**：order 的 `reapCallTimeout`、coupon 的 `landGateTimeout` 都是 1 秒；`readdegrade_test.go` 里有一个“整轮清扫 400 毫秒内完成”的断言；`markTimeout` 500 毫秒。
- **子 Agent 报的两个设计上的疑点，没有查证也没有改**：`redisx.DefaultPoolSize` 的注释说预先建好连接、突发时用现成的，但 go-redis 预建的只是 TCP 连接，握手在第一次使用时才做，启动后的第一波请求在闸门的路径上只有 300 毫秒；go-redis 默认对超时的脚本重试最多 3 次，调用方的时限超过 1 秒时闸门的 `Return` 可能执行两次、第二次答“没有可还的”（库存是对的，返回值不对），这和“只有一层重试”的规则有出入。
- SSE 没有做的：看板和告警；慢客户端被写的时限断开没有测试；入口上“对着规则的流量策略取代对着路由的那一份”只做过不落地的校验。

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
