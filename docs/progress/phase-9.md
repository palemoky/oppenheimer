# 阶段 9（风控）的断点记录

从 `docs/PROGRESS.md` 原样搬来的“上次做到哪”，新的在前。现在的状态看 `docs/PROGRESS.md`，每一项做了什么看 [计划文件](../plan/phase-9-risk.md)。

## 按时间的断点

### 2026-12-26 约 05:25 UTC 写的（#68 合并，地图开 PR #69，加锁改成幂等的 PR #70）

**写于 2026-12-26 约 05:25 UTC。**主人对上一轮的汇总答“可以，也把加锁改成幂等”。上一轮做的（七个服务上集群、量 SSE、chaos 和 bench、地图、收拾）在 [progress/phase-9.md](progress/phase-9.md) 最上面一条，结论没有变。这一轮：

- **#68 合并了**（`b03d924`）。合并前把上一轮的文档提交推了上去；CI 第一次有一个 job 拉 Kafka 镜像被 Docker Hub 拒了，重跑通过。
- **地图开了 PR #69**（两个提交：代码、ADR-0085 的补充和阶段 10 的计划）。CI 同样重跑了一次那个 job，全过。没有合并。
- **加锁改成了幂等的，PR #70**：加锁的脚本在 `SET NX` 没成功、而键里的值就是这次调用的随机值时，返回 fencing 计数器现在的数，不答 0。go-redis 重发回复超时的加锁时，调用方拿到的是第一遍加上的锁，不再是“没抢到、锁却被自己占到过期”。为什么计数器的数就是第一遍的 token、为什么不延长过期，在 [ADR-0088](adr/0088-idempotent-gate-adjust-and-pool-handshake.md) 的补充里。测试改之前失败、改之后通过；`make lint test` 全仓库通过（17 个模块、127 个包）；CI 第一遍 e2e 有一个偶发失败（见“阻塞项与待确认”），重跑全过。用锁的四处调用方不用改。

### 2026-12-26 约 04:50 UTC 写的（七个服务上 `a52a86f-p4`，量 SSE 的连接数，chaos 和 bench，地图的三个图层）

**写于 2026-12-26 约 04:50 UTC。**这次会话主人最后一条消息定了六件事：#67、#68 的改动可以上集群；可以继续 SSE 剩下的测量；问加锁要不要改成幂等的；收拾留下的东西；`chaos.sh`、`bench.sh` 可以在集群上跑一遍；地图上叠门店、配送范围、派单的连线可以做。六件都做了或者答了，前几条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面。

- **七个服务换成了 `a52a86f-p4`**（03:27 到 03:43 UTC），没有迁移，没有 5xx。退回用的标签在 [infra/cluster-state.md](infra/cluster-state.md) 最上面一条。
- **SSE 的连接数量了**（03:32 到 03:48 UTC，过程和数在[阶段 10 计划](plan/phase-10-lbs.md)“量了”一条）：每条连接在 gateway 上约 70 KiB，一个副本到 2000 条上限约 180 MiB（上限 512 MiB）；入口上长连接全算在 `streams` 那条规则上，普通接口那条的在途一直是 0；2000 条开着时滚动 gateway，2110 次重连 2 到 5 秒内全部成功，没有 429、没有 503。客户端在 `tmp/sse-measure/`（不入库）。
- **chaos、bench 各跑了一遍**（03:52 到 04:42 UTC，结果在[阶段 8 计划](plan/phase-8-coupon.md)第 4 项下面）：**全套副本放不下**（gateway 两个 Pod 排不上）；把 gateway、payment、orderindex 降到 1 个副本后 chaos 通过（删 21 个 Pod，对账 0 差异）；bench 带 `BENCH_LOAD_CPU=1 BENCH_1B_REPLICAS=1` 跑通，数不能和阶段 2 的比。
- **地图的三个图层做了**（分支 `ops-map-overlays`，Opus 子 Agent 写、主会话验收；[ADR-0085](adr/0085-ops-rider-map.md) 的补充在那个分支上）。本机看过，没有推送，没有上集群。
- **收拾**：本地 38 个已合并的分支和旧 worktree 删了（worktree 里没入库的 `tmp/remediation-kill` 先拷到了主检出的 `tmp/`）。集群上没有删任何东西，原因见“等主人定的”第 4 条。
- **加锁要不要改成幂等的**：答的是建议改、不急（改动小，和 ADR-0088 的原则一致，不改的后果只是 Redis 停顿后晚一轮选出主），主人没有回话。

### 2026-12-26 约 03:20 UTC 写的（Redis 的两个疑点改了，PR #68；看板下发了）

**写于 2026-12-26 约 03:20 UTC。**这次会话主人先后说了：“根据 PROGRESS.md 继续”（合并 #65、#66，SSE 部署并冒烟，三件顺手的事）；“可以”（跑完检查后提交、开 #67）；“合并 #67”；“待定项可以都按建议做”。最后这一句做了有明确建议的几条，没有建议或者要删东西、要发压的没有动（见“等主人定的”）。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面。

- **Redis 的两个疑点改了，PR #68，没有合并**（[ADR-0088](adr/0088-idempotent-gate-adjust-and-pool-handshake.md)，查证的过程在 [notes/redisx-warmup-and-retry.md](notes/redisx-warmup-and-retry.md)）。① inventory 对账的 `gate.Adjust` 带操作号，go-redis 把回复超时的调用重发时只加一遍（原来会加两遍而调用方看到成功）。② `redisx.Open`、`OpenLazy` 等到每个连接握完手才返回（原来 32 个里 31 个只有 TCP）。③ `reapCallTimeout`、`landGateTimeout` 旁边写了不要超过 Redis 的读超时。**和当初的建议不同的一处**：建议的第一项是“闸门一类的客户端不重试”，写了又撤了，改成它的备选项，因为设计文档 1d 的 4.16 早就定过“做成幂等的、不关重试”，而且关掉重试对锁、计数、`Reject` 不起作用。全仓库的 `make lint`（17 个模块 0 个问题）、`make test`、`make test-faults`、`make e2e` 通过；三个新用例都做过变异检查。**没有改的**：加锁和 risk 的窗口计数也会被重发执行两遍，后果和改法在 ADR 的“没有做的”。
- **看板下发了**（03:01 UTC，只有 location 一个有变化），新加的面板有数。
- **#65、#66、#67 都合并了**；SSE 上了集群（location、gateway `b46741e-p4`）并冒烟通过，过程在[阶段 10 计划](plan/phase-10-lbs.md)“上集群，量连接数和入口的行为”下面，那一项没有勾（连接数没有量）。发现：长连接那条规则（`rule/1`）在没有人订阅过的 Envoy 上，滚动 gateway 时有几十秒没有健康的上游。
- **慢客户端的测试查出一处错并修了**（#67）：连接会被写的时限断开，但原因记成 `client` 不是 `slow`（gin 的 `Flush` 把写错误吞了）。
- **901 不是卡住**：探针每秒 1 单，关单的延迟消息 900 秒后到期，积压就是 900 上下。

### 2026-12-26 约 02:30 UTC 写的（#65、#66 合并，SSE 上集群并冒烟，慢客户端的修复；这一条当时漏贴了，12-26 04:30 从 `631a4f6` 的 PROGRESS.md 补上）

**写于 2026-12-26 约 02:30 UTC。**主人说“根据 PROGRESS.md 继续”，然后对三个问题答了：两个 PR 都合并；SSE“部署并冒烟，不发压”；顺手做三件（查证两个 Redis 疑点、补 SSE 慢客户端的测试、查 901 的积压）。都做了；之后主人同意跑完全仓库的检查再提交、推送、开 PR，是 #67。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面。

- **#65、#66 合并了**（01:57、01:58 UTC，先 #65，#66 的 base 改成 `main` 后合并）。`main` 上那一轮 CI 全部通过。
- **SSE 上了集群**：location、gateway 换成 `b46741e-p4`（02:01、02:03 UTC）。滚动期间经入口每秒探测 341 轮全是 200；经入口走了一单配送，订阅收到 `offered`、`accepted` 和位置、新位置、心跳、`delivered`、`end`；入口上长连接那条规则的流量策略确实取代了路由的那一份。**发现**：新建的 `rule/1` 集群第一次滚动有 35 秒没有健康的上游（没走过流量的集群 60 秒才重试健康检查），当时没有人订阅。过程和数字在[阶段 10 计划](plan/phase-10-lbs.md)“上集群，量连接数和入口的行为”那一项下面，那一项没有勾（连接数没有量）。
- **慢客户端的测试补了，查出一处错**：连接确实会被写的时限断开，但原因记成 `client` 而不是 `slow`（gin 的 `Flush` 把写错误吞了）。改了 `eventWriter`，变异检查过。全仓库的 `make lint`（17 个模块 0 个问题）、`make test`、`make test-faults`、`make e2e` 在这处改动之后都通过了。集群上的镜像没有这个修复。
- **两个 Redis 疑点都属实**，结论和实测在 [notes/redisx-warmup-and-retry.md](notes/redisx-warmup-and-retry.md)，代码没有改：预建的 32 个连接里 31 个只有 TCP、没有握手；调用方的时限超过 1 秒时，回复超时的脚本会被 go-redis 再执行一遍而调用方看到成功。**顺着查到 inventory 对账的 `gate.Adjust`（时限 2 秒、加增量、不幂等）会碰到**：后果是闸门多减一份、少卖，不会多卖。
- **901 不是卡住**：探针每秒下 1 单，关单的延迟消息要等 15 分钟（900 秒）才到期，积压就是 900 上下（6 小时里在 900 到 902 之间，8 个分区各 112 到 114，生产和消费都是每秒 1 条）。

### 2026-12-25 约 21:05 UTC 写的（12-26 的一轮优化和 10d 的 SSE；PR #65、#66；#65 的三个服务上了集群）

**写于 2026-12-25 约 21:05 UTC（北京时间 12-26 清晨）。**主人问“项目基本做完了？有什么需要优化的”，对主会话按收益排的清单说“按照收益顺序做优化，然后把 10d 的 SSE 做一下”。做完之后主人逐步同意了四件：提交并开两个 PR（#65、#66）；上集群第一步，只下发路由那一处（19:55 UTC）；下发告警规则（20:16 UTC）；构建并部署 risk、coupon、order（20:52 到 20:56 UTC）。最后主人说“做完这个后可以达到新会话开始的状态”，**所以停在这里：SSE 那一半没有上集群，也没有问过主人要不要上**。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面。

- **入口滚动时的 41 秒 503 查清了**：12-20 那两次滚动同时改了路由里的规则条数，Envoy Gateway 按规则的序号给上游集群起名，入口看到的是一个新集群，健康检查失败后要等 60 秒才重试。chart 把通往服务的规则固定在第一条。顺带发现 `IngressGateway5xxHigh` 和几份 runbook 里的查询写死了 `rule/0`，而集群上从 12-20 起是 `rule/1`，**这条告警现在是瞎的，部署这次的 chart 之后才恢复**。待命的那个入口 Envoy 的 60 秒窗口没有解决（要开 EnvoyPatchPolicy）。见 [ADR-0054](adr/0054-ingress-connect-timeout-and-active-health-check.md) 的第二个补充、[runbook](runbooks/ingress-gateway-5xx.md)。
- **两条告警的疑点**：`RiskBlockedTrailLost` 是误报（两条留痕都在库里），留痕的结果多了 `sent_late`；领券断库时 `BreakerOpen` 不响是设计如此（gated 的路径不碰 MySQL），但那几分钟每秒上千次 503 没有任何告警，加了 `CouponClaimUnavailable`。见两份 runbook 的“历史”。
- **order 的清扫任务**置失败之前也看“落库跟不上”的记号（[ADR-0082](adr/0082-coupon-reaper-waits-for-landing.md) 的 12-26 补充）。主会话写的，变异检查过（去掉判断两个新用例都失败）。
- **偶发失败的测试修了一轮**（Opus 子 Agent，主会话看过 diff）：见“阻塞项与待确认”。
- **10d 第二步 SSE 在本机做完了**：`GET /api/v1/streams/orders/{order_id}/delivery`。连接留在 gateway，每个副本每 2 秒把在看的订单攒成批问 location（新的 `TrackDispatches`），只发变化；入口给 `/api/v1/streams/` 单独一条规则和流量策略。做了什么、测了什么、没做什么在[阶段 10 计划](plan/phase-10-lbs.md)“10d”的第二步，取舍在 ADR-0087。`make e2e` 通过（含新的 `TestDeliveryStream`）；演示页在浏览器里走了一单。
- **#65 的三个服务上了集群**（镜像 `54a41b4-p4`，从 `post-10d-optimizations` 构建，带 `faults` 标签）：部署前渲染结果和集群上的 release 除了镜像标签逐行相同；三个都是 20 秒左右滚完，新 Pod 就绪，日志里只有 order 启动时那条原来就有的连接池提示（配置算出来的，不是新的）。order 滚动前后集群内探针一直在下单：`POST /api/v1/orders` 180 次全是 202，gateway 上没有一个非 2xx，下单的 5 分钟错误率是 0；经入口每秒一次的探测三轮全是 200。**没有验证的**：三处改动各自的新行为在集群上都没有被触发过（没有 `sent_late`、没有 `COUPON_UNAVAILABLE`、清扫任务没有遇到过“落库跟不上”，新计数器还没有序列），要看到它们得做断库那一类实验，那要主人另外同意。退回：三个都没有迁移，用原来的标签重新部署（risk `e50dbfc-p4`、coupon `203bb57-p4`、order `3dd027c-p4`）。
- **验证**：全仓库的 `make lint`（17 个模块 0 个问题）、`make proto-lint`、`make test`、`make test-faults`、`make rules-test`、`make check-faults`、`make e2e`（47 个用例）在最后的代码上都通过了（e2e 之后只改过一条测试的注释和接口规范里的一句说明）。`helm` 渲染看过 gateway 的三条规则和两份流量策略。**没有做的**：`make cluster-e2e`（换了 risk、coupon、order 之后没有跑）；SSE 在集群上的任何验证。
- **文档**：`PROGRESS.md` 里“集群现在”和“本机开发环境”的明细搬到了 [infra/cluster-state.md](infra/cluster-state.md)、[infra/local-dev.md](infra/local-dev.md)（原文没有删改）；`ROADMAP.md` 阶段 10 那一行补了 10c、10d。

### 2026-12-25 约 16:30 UTC 写的，12-26 补过（10d 第一步轮询做完；PR #63、#64 合并）

**写于 2026-12-25 约 16:30 UTC。**主人看过集群上的运维地图之后问“现在能做用户看骑手在哪吧”，更新的方式选了“先轮询，再加 SSE”。这次做的是第一步。过程在[阶段 10 计划](plan/phase-10-lbs.md)的“10d”，取舍在 [ADR-0086](adr/0086-user-rider-tracking.md)。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面（集群上配着压测看运维地图的经过和数字）。

- **第一步（轮询）写完了，提交 `bd5467e`，PR [#64](https://github.com/palemoky/oppenheimer/pull/64)，CI 43 项全过，2026-12-26 主人说“先合并 #63，再合并 #64”，都合并了（`main` 在 `15e1663`）。合并之后 `main` 上的那一轮 CI 写这一条时在排队，接手时先 `gh run list --branch main --limit 1`。**内容：`GET /api/v1/orders/{order_id}/delivery` 多了 `store_position`、`destination`，状态是 `accepted` 时多 `rider_location`（位置和上报时间）。没有加路由。归属的判断没变（不是下单人的答 404，而且不读位置索引）；位置索引降级或者骑手 30 秒没上报时照常 200、不带位置。location 里：位置索引多 `Locate`（一个事务里 `GEOPOS` 加 `ZSCORE`），`service.Riders.Locate` 参与熔断，指标 `dispatch.track.locations`。**改了 10b“用户的接口里没有坐标”的约定**；日志里仍然没有坐标。
- **给主人看的演示**：`services/location/cmd/track-demo`（本机的小工具，不部署）。在地图上点一下就下一单，它扮演骑手，页面每 5 秒调真的用户接口。Leaflet 的文件挪到了 `services/location/internal/leaflet`，运维地图和它共用。
- **验证过的**：location、gateway、`test/e2e`、`api` 四个模块的 `make lint` 0 个问题；location、gateway 的 `make test` 通过；`make e2e` 通过；本机在浏览器里走了三单，包括骑到一半关掉开关 `rider_location` 再恢复（计划“10d”里有看到了什么）。全仓库的 `make lint test` 通过（17 个模块 lint 0 个问题）。**`make test-faults` 没有跑；集群上没有部署这一版；看板上新加的那一块没有下发，表达式没有在集群上核对过。**
- **本机现在起着的（主会话起的）**：compose 全套（`make up`）、九个服务（`make run`，后台任务，日志在 `tmp/logs/`）、演示程序（`http://192.168.50.19:8097/`，进程号在 `/private/tmp/claude-501/s/456700783217/scratchpad/run/track-demo.pid`）。本机 `location_db` 灌了 2000 家门店、2000 名骑手（商家 1、2；之前是空的）。**发压之前先停这三样再 `make down`。**

- 知道的小毛病：`RiskBlockedTrailLost` 在 12-23 的压测里响过一段，没有查。命名空间里留着三个空的 `PodNetworkChaos`（Chaos Mesh 的痕迹，没有删）。`tmp/p8-left/lock-probe3.sh` 里读 `innodb_trx` 的那一条在有流量时大多报错。`BreakerOpen` 在领券的断库几轮里没有响，没有查。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上，没有用到。`loadtest.sh recon` 不带券的库。`loadtest.sh preflight` 的消费延迟一条过不了，各轮带 `ROUND_SKIP_PREFLIGHT=1`。骑手场景的数据文件只在 `~/oppenheimer-k6/data/rider-cluster.json`，仓库的 `tmp/k6data/` 里没有了，跑的时候带 `DATA_FILE=`。

那时“等主人定的”：

1. **10d 第一步要不要上集群**（location 和 gateway 都要换镜像；gateway 的滚动前两次各有约 41 秒 503）。第二步 SSE 什么时候做（动工前先补设计）。地图上叠门店、配送范围、派单的连线做不做；下一个阶段做哪个（`docs/ROADMAP.md`）。
2. **清扫任务的创建超时要不要也看“落库跟不上”的记号**：建议不急着改。只影响断库那一刻正好做到一半的订单（每条 lane 最多一张），用户看到明确的失败。要改的话是 order 的 `Sweeper` 里加一次和回收任务一样的检查，涉及订单状态，由主会话写。
3. 两条事件喂的规则什么时候从观察改成生效：建议不变，先观察几天。
4. `chaos.sh`、`bench.sh` 在集群上跑一遍确认资源放得下；bench 的 1b 要不要关掉风控那一跳。都不急。
5. 抽查 12 份判分（材料在 `tmp/agent-eval/judge-spotcheck.md`，不入库）：推后了。

那时“主人已经定了的”（12-25 到 12-18 的几条；12-26 起 `PROGRESS.md` 里只留最近的）：

- 12-25：“先做运维的全局”（骑手地图，ADR-0085）；对“另开分支提交并开 PR、重新构建 location 的镜像部署到集群”说了“可以”，都做了；对“跑一次 1.2 万名骑手、10 分钟的上报压测在集群上看地图”的五步说了“可以”，做了；问“现在能做用户看骑手在哪吧”，更新的方式选了“先轮询，再加 SSE”（ADR-0086），第一步写完了，主人说可以提交、开 PR（#64）；12-26 说“先合并 #63，再合并 #64”，合并了。同一天另一个会话里：升级宿主机的包并重启、把八个服务和探针起回来（经过在 [progress/phase-9.md](progress/phase-9.md) 最上面那条断点里）。
- 12-23（第五次）：“接下来可以做下 Rust 优化”；对“不用长期分支、两种实现都留在 `main` 上用开关对比”说了“可以”；PR #62 主人自己合并了。看了 ADR-0084 之后：“看起来阶段 11 收益不大，先不用做了”。
- 12-23（第四次）：“可以合并 PR61，故障实验可以做”。都做了。
- 12-23（第三次）：“都按建议”（合并 PR #60；order 上集群；改两个工作节点的 kubelet、重启 `k3s-agent`、滚动重启三组 MySQL；再做一次断库实验）。都做了。
- 12-23（第二次）：“都按建议”（实验的记录提交开 PR；背压的索引保留时间改长；MySQL 加 `tcp_retries2`；order 的回收任务照做）。都做了。
- 12-23：“都按建议，可以合并 PR59”、“都可以按建议做”。都做了，逐条在 [progress/phase-9.md](progress/phase-9.md) 的断点里。
- 12-22：“可以做阶段 8 留下的三个问题”“做下小项”“同步下文档”。都做完了。
- 12-22：6c 对比实验的四件事都按建议（另一个会话，PR #58 已合并；[设计](design/6c-remediation-approval.md)第 8 节）：ADR-0081 采纳；实验的代码留在仓库里；CI 不起 Temporal 的开发版 server；**不接 Langfuse**，改成给模型调用打 OpenTelemetry 的 GenAI span 进 Tempo（没有做，登记在阶段 6 计划的 6c）。
- 12-21 定的事（阶段 8 的压测、故障实验、闸门的内存、测试用的 MySQL、告警）在 [progress/phase-8.md](progress/phase-8.md) 的“主人定过的事”。阶段 9 的各件（12-21、12-22）都做完了，逐条的原话在 [progress/phase-9.md](progress/phase-9.md) 各条断点里。
- 12-20 定的事（分片、压测、第二版的设计）、12-19 定的事在 [progress/phase-8.md](progress/phase-8.md) 的“主人定过的事”。
- 12-18 及更早定的事（R1 到 R3 期间的）在 [progress/phase-6.md](progress/phase-6.md) 的“主人定过的事”。

那时“阻塞项与待确认”里偶发失败的测试（12-26 修了一轮，见 `PROGRESS.md`；原文留在这里）：

- **`pkg/ratelimit` 的 `TestBurstThenDeny/redis` 在 CI 的 `faults` job 上偶发失败过一次**（2026-12-20，PR #42 的 `ef96271`，只重跑这个 job 通过）：`RetryAfter = 317ms, want about 500ms`。Redis 那个变体的令牌桶按真实时钟走，前 5 次请求在 CI 上花了约 180 毫秒，第 6 次算出来的等待时间就少了这么多，测试只容 ±50 毫秒。那次没有改这个包。和下一条在同一个 job 里前后脚出现，像是那段时间 CI 的机器偏慢（没有证实）。再出现时把容差改成按实际流逝的时间算。
- **order 的 `TestSweeperSlotTimeoutSkipsHungDB` 在 CI 的 `faults` job 上偶发失败过一次**（2026-12-20，PR #42 的 `b65e130`）：健康库上那一条关单语句自己超过了 100 毫秒的时限（`close expired order failed ... context deadline exceeded`），订单没被关掉。那次没有改扫描器，本机带标签通过。没有改，再出现时查（和下一条是同一类：真实时间的短时限）。 **2026-12-20 本机又各见一次同一类**：`make test` 里 inventory 的 `TestAppliersKeepUpWithSteadyWrites`（最慢的一次 `ApplyPending` 1.98 秒，上限 1.5 秒）、`make test-faults` 里 order 的 `TestSweeperHungReplicaFallsBackInTime`；那次没有改这两个服务，重跑都通过。
- **order 的两个带故障标签的用例在 CI 上偶发失败过一次**（2026-12-19，PR #35 的 `faults` job，`af79972`，重跑通过）：`TestSubmitResumesAfterLandingDropsReapedOrder`、`TestLandingHealthIgnoresMessagesThatExerciseNothing`，都是认领闸门占用的那一次 Redis 调用超过了 `gateTimeout`（300 毫秒，真实时间）。出错在券的逻辑之前；本机整包带标签跑通过。这次给这个包加了 17 个券的用例（几组是并发的），包变重可能让它更容易出现。没有改，再出现时查。 **2026-12-20 本机带标签又见到同一类**：`TestCouponConcurrentSameCoupon`（`claim hold ... context deadline exceeded`）、`TestSweeperHungReplicaFallsBackInTime`、`readmark` 的 `TestStampConcurrent` 和 `TestStampOnlyMovesForward`（连本机 Redis `i/o timeout`，卡 1 秒），各一次，都出在连着跑了二十多分钟测试之后；那次没有改 order，单独重跑 5 遍都过。
- **`pkg/stockgate` 的 `TestReturnIsIdempotent` 在本机 `make test-faults` 里失败过一次**（2026-12-23，`return hold 1001: i/o timeout`，`make up` 刚起完全套容器时跑的，重跑通过）：和下面几条一样是本机 Redis 忙的时候超时。
- **order 的 `TestDisplayReadGateLimitDoesNotTripBreaker` 在本机偶发失败过一次**（2026-12-02，`open redis: redisx: ping 127.0.0.1:6379: i/o timeout`，本机 compose 刚起来几分钟、同时在跑全仓库的测试；那一轮没有改 order 的代码，重跑通过）。没有查，再出现时再说。2026-12-21 coupon 的 `TestGatedConcurrentNoOversell` 出过同样的一次（也是全模块一起跑的时候，重跑两遍没有再出现）。
- **`TestLandConcurrentRedeliveredShuffled` 在 CI 上偶发失败过一次**（2026-11-22，`0db0499`，重跑通过）：主人定了暂时不改，再出现时再说，见“3b 收尾”一段。 **2026-12-23 本机 `make test` 又见一次**，同一个包里还有 `TestLandConcurrentSameIdempotencyKey`：认领闸门占用的 Redis 调用超时、熔断器跟着打开（`claim hold ... context deadline exceeded`、`stock gate: breaker: open`），全仓库连着跑了十几分钟之后出的；那次只给 `pkg/stockgate` 加了两个方法，从 order 起重跑全过。
- **`pkg/cache` 的 `TestConcurrentColdKeyLoadsOnceInProcess` 在本机带 `-race` 时偶发失败**（2026-11-24 发现，`loaded 2 times, want 1`，和当天的改动无关）。**直接原因查到了（2026-11-24 09:10 UTC，用一份带日志的临时用例，已删）**：每次失败都恰好有一个 `Get` 开头那次读 Redis 超过了 200 毫秒的短时限（`readTimeout`，日志 `cache read failed, loading from source ... context deadline exceeded`）。它被当成“Redis 不可用”，不再碰 Redis、直接回源；这时第一趟回源（100 毫秒）已经结束，singleflight 里没有可搭的，于是多回源一次。**这是代码按设计在走**（1d 的 6.18：Redis 挂住时不让请求等），不会读到错的值；用例断言的“恰好 1 次”默认了没有一次读会超过 200 毫秒。失败率：机器空闲时 30 次里 3 次，有别的编译在跑时 40 次里 6 次；先用 100 个并发的 `PING` 把连接池预热之后降到 100 次里 2 次、150 次里 2 次（仍然是同一条日志）。**没有查到的**：预热之后为什么还会有读超过 200 毫秒（连接池 32 个连接、100 个并发，带 `-race`；失败的那几轮里同时有 5 到 10 个 `Get` 慢到 190 毫秒以上，像是一批连接一起卡了一下，没有再往下查）；不带 `-race` 会不会出现没有试。**主人定了按建议改（2026-11-24）**：`Config.ReadTimeout`（默认仍是 200 毫秒）加了，这个用例把它设成 5 秒，并且先用并发的 `PING` 把连接池建满（`warmPool`）。**改完失败率从约一成降到 300 次里 2 次，没有清零**：剩下的失败每次都卡整整 1 秒，日志是 go-redis 自己的读超时（`i/o timeout`）。继续查到的：新建的 go-redis 客户端上 100 个并发的首次 `GET`，约 9% 超过 150 毫秒，集中在 1 秒，最长 4 秒（像 TCP 握手重传的间隔）；8 个并发时一次都没有；不经过 go-redis、直接 TCP 连 8 个并发也没有。**推断（没有证实）**：一下子建几十条连接时，本机经容器端口转发（OrbStack）偶尔有连接卡住，是本机环境的事，不是缓存的逻辑；连续跑几百遍时前一遍留下的大量建连断连 让它更容易出现。CI（Linux）上这个用例有没有失败过没有专门查。再出现时先看是不是卡 1 秒。

### 2026-12-25 约 15:50 UTC 写的（在集群上配着 1.2 万名骑手的上报压测看了运维地图，量了耗时，都恢复了）

**写于 2026-12-25 约 15:50 UTC。**主人对“在集群上跑一次 1.2 万名骑手、10 分钟的上报压测来看地图”的五步说了“可以”，做完了。过程和数字在[阶段 10 计划](plan/phase-10-lbs.md)“10c”的最后一项，取舍在 [ADR-0085](adr/0085-ops-rider-map.md)。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面（地图怎么做的、PR、location 上集群）。

- **运维看的骑手地图（10c）除了可选项都做完了**：location 管理端口（8087）上的 `/ops/map`，不经过入口。代码在 PR [#63](https://github.com/palemoky/oppenheimer/pull/63)（对 `main`，**没有合并**），**代码的那次 CI 43 项全部通过**（`9cf5242`；之后只多了文档提交）；location 的镜像 `1fea6bc-p4` 12-25 14:14 UTC 起在集群上。
- **在集群上配着真实的上报看过了（15:29 到 15:39 UTC）**：`RIDERS=12000 ORDER_RATE=0 DURATION=10m`，三个城市合起来正好 12000 人在图上，全城是格子计数，放大后是逐个的点。`redis-geo` 上 `ZCOUNT` 0.68 微秒一条，带 1700 个成员的 `ZMSCORE` 0.30 毫秒一条，地图的命令占 `redis-geo` 命令时间的 0.3%，不用加缓存。上报 144 万次，p99 10.6 毫秒；**失败 90 次，全在开头第一秒、地图还没开的时候，原因没有查**（gateway 刚滚动完 35 秒）。gateway 的两次滚动这次都没有探到 503（12-20 的两次各有约 41 秒），也没有查为什么。
- **都恢复了**：gateway 回到平常的配置（清单和压测前逐字相同，骑手的路由经入口是 404），`port-forward` 关了，本机 `make up-core` 起着，本机的演示收拾干净了，集群的位置索引是空的，派单的不变量成立。
- **这次的文档改动提交并推到 PR #63 上了**（`9e81414`，主人说的“可以”）：ADR-0085 的“后果”和状态、阶段 10 计划“10c”、本文件、`progress/phase-9.md`。只改了文档，没有跑 `make lint test`；推送后的 CI 派给子 Agent 盯了，写这一条时还没有结果。

- 知道的小毛病：`RiskBlockedTrailLost` 在 12-23 的压测里响过一段，没有查。命名空间里留着三个空的 `PodNetworkChaos`（Chaos Mesh 的痕迹，没有删）。`tmp/p8-left/lock-probe3.sh` 里读 `innodb_trx` 的那一条在有流量时大多报错。`BreakerOpen` 在领券的断库几轮里没有响，没有查。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上，没有用到。`loadtest.sh recon` 不带券的库。`loadtest.sh preflight` 的消费延迟一条过不了，各轮带 `ROUND_SKIP_PREFLIGHT=1`。骑手场景的数据文件只在 `~/oppenheimer-k6/data/rider-cluster.json`，仓库的 `tmp/k6data/` 里没有了，跑的时候带 `DATA_FILE=`。

### 2026-12-25 约 13:50 UTC 写的（运维看的骑手地图做完、开 PR #63、location 上集群；集群上还没有看到骑手）

**写于 2026-12-25 约 13:50 UTC。**主人问“可以用 OpenStreetMap 显示骑手位置吗”，在运维看的全局图和用户看的订单追踪里选了“先做运维的全局”。过程在[阶段 10 计划](plan/phase-10-lbs.md)的“10c”，取舍在 [ADR-0085](adr/0085-ops-rider-map.md)。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面（阶段 11 搁置、宿主机关机修网卡和 12-25 开机恢复的经过）。

- **运维看的骑手地图做完了，在 PR [#63](https://github.com/palemoky/oppenheimer/pull/63) 里，没有合并**：location 的管理端口（8087）上多了 `/ops/map`（页面）和 `/ops/map/config`、`/ops/map/extent`、`/ops/map/riders` 三个只读接口，不经过入口，不在 `gateway.yaml` 里。骑手多时按格子计数（Redis GEO 的分数是 52 位的 GeoHash，一个格子是分数上的一段，用 `ZCOUNT` 数），视野里不超过 2000 人时逐个给（空闲、有单、多久前上报）。地图的读看开关和熔断器但不参与熔断。Leaflet 1.9.4 内嵌（`versions.md` 登记了），底图默认是 OpenStreetMap 官方的瓦片，`OPS_MAP_TILE_URL` 可换。没有改上报的路径，没有新的键、表、proto。
- **提交和验证**：提交 `1fea6bc`（代码、ADR-0085、阶段 10 计划的“10c”、`plan-changes.md`、`versions.md`）加一个记上集群的文档提交。提交前全仓库的 `make lint`、`make test` 通过；**`make test-faults`、`make e2e` 本机没有跑，靠 CI**。CI 派给子 Agent 盯了，**写这一条时还没有结果**，下次先 `gh pr checks 63`。本机在浏览器里看过格子、逐个的点、切城市、降级时的提示；2 万名骑手时格子计数一次 0.8 毫秒，1162 人逐个 5.5 毫秒。
- **上集群了（主人说的“可以”）**：location 换成 `1fea6bc-p4`（14:14:29 UTC 部署，14:14:57 UTC 两个副本就绪，清单只差 tag；退回用 `0a657dd-p4`，没有迁移）。页面和三个接口经 `port-forward` 核对过是通的，**但集群的位置索引是空的（没有人上报），没有看到骑手**；`port-forward` 已经关了。别的服务没有动。
- **本机留着一套演示（主会话起的，给主人看）**：`http://192.168.50.19:18087/ops/map`（Mac mini 的有线地址；主人先试的 192.168.50.8 是宿主机的 Wi-Fi，而且演示原先只听回环，已经改成听局域网）。一个 location 进程（HTTP 18087、gRPC 19087）、演示库 `opsmap_demo_location_db`、`redis-geo` 里前缀 `opsmapdemo:` 的键、Kafka 里前缀 `opsmapdemo.` 的四个 topic；模拟上报的脚本约 15:30 UTC 自己结束，之后点在 30 秒内过期消失。收拾用 `/private/tmp/claude-501/s/456700783217/scratchpad/demo/cleanup.sh`（这个目录重启后可能不在了，那时手工做同样的四件事）。**本机 compose 的核心容器起着（为跑测试 `make up-core` 起的）；本机发压之前先收拾演示再 `make down`。**
- 经 gateway 的真实上报（`rider.js`）还没有配着地图跑过。宿主机 12-25 开机恢复的经过在上一条断点里。

- 知道的小毛病：`RiskBlockedTrailLost` 在这次压测里响过一段（02:14 起），没有查。命名空间里留着三个空的 `PodNetworkChaos`（Chaos Mesh 的痕迹，没有删）。`tmp/p8-left/lock-probe3.sh` 里读 `innodb_trx` 的那一条在有流量时大多报错。`BreakerOpen` 在领券的断库几轮里没有响（这次 order 的响了），没有查。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上，没有用到。`loadtest.sh recon` 不带券的库。`loadtest.sh preflight` 的消费延迟一条过不了，各轮带 `ROUND_SKIP_PREFLIGHT=1`。

### 2026-12-23 约 03:40 UTC 写的，12-25 补过（阶段 11 搁置；宿主机关机修网卡，12-25 开机、升级、恢复服务）

**写于 2026-12-23 约 03:40 UTC。**主人 12-23 说“接下来可以做下 Rust 优化”，问对比是不是单开一个分支好。过程在[阶段 11 计划](plan/phase-11-rust.md)第一项。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面。

- **PR [#62](https://github.com/palemoky/oppenheimer/pull/62) 主人合并了**（`d6d3a9b`）。本地 `main` 已经快进，新分支 `phase-11-rust-targets` 从它起。
- **对比的做法定了**（主人说的“可以”）：不给 Rust 开长期分支，两种实现都留在 `main` 上用开关切；差分测试、微基准、集群上只切开关三层。
- **选目标的依据查完了**：翻了阶段 3、8、9、10 的剖析记录，Go 的业务代码里没有热点（CPU 在系统调用、调度、OTel、Redis 往返上，GC 约 2%；表达式求值 8 条 113 纳秒）。计划里“按热点选”的前提不成立，改成按“语言和运行时可能量得出差别的地方”选（`plan-changes.md` 记了）。
- **[ADR-0084](adr/0084-rust-targets-and-comparison.md) 写了，主人看了之后定了先不做**（原话“看起来阶段 11 收益不大，先不用做了”），ADR 的状态是搁置，`ROADMAP.md` 标回未开始。提议的是：目标一风控的表达式求值器（Rust 写成库，量微基准和 cgo 的开销），目标二只接骑手位置上报一条路由的 Rust 网关。预期都没有量过。
- **主人说要关宿主机修无线网卡（Wi-Fi 是 PCIe 卡，在 `PCI_E3`），关机之前的第 1 到 3 步做完了（03:40 到 03:44 UTC，主人同意的）**，照 [planned-shutdown.md](runbooks/planned-shutdown.md)：探针停了；gateway、order 用 KEDA 的暂停注解缩到 0；inventory、payment、orderindex、**coupon、location、risk** 缩到 0（后三个 runbook 原来没有写：只停前五个时 `mysql-main` 还在变，是 coupon 续发号器的租约、location 清本地消息表；runbook 已经补上）。之后隔 30 秒看两遍，三组主从的 `gtid_executed` 两遍一样、主从一样；cdc 两条管道的位点和订单库一样。Kafka 的消费延迟除了 `order.order-close-delay` 的 895 条（应该是探针的订单还没到期的关单提醒，没有核实）都是 0。**宿主机主人自己关了（约 03:55 UTC 告诉主会话的，关的具体时刻没有记；主会话没有核对是不是正常关完）。**关机时八个业务服务和探针是 0，cdc、三个 recon、中间件、监控是起着的。**12-24 约 02:37 UTC 主人开过一次机（在宿主机上处理 OpenWrt 固件编译，没有动集群），三台虚拟机自启，集群跟着起来了；04:42 UTC 主会话只读核对过**：三个节点 Ready，八个服务和探针还是 0/0，gateway、order 的暂停注解还在；三组主从的 `gtid_executed` 隔 30 秒两遍一样、主从一样，cdc 两条管道的位点和它读的从库一样；三个主库的半同步都是 ON、`clients=1`（没有跑 `middleware.sh mysql`，和 runbook 写的“整机重启后不会自己回来”不一样，没有查原因）；`registry` 命名空间的 Pod 状态是 `Unknown`（在 `k3s-server`，容器是 Terminated、开机后没有被拉起来，没有处理；下次恢复服务前先看它，节点上没有缓存的镜像会拉不下来）。核对完主人又关了机（宿主机日志：12-24 04:47 UTC 正常关完；12-23 那次是 03:55 UTC，也是正常关完）。**12-25 11:57 UTC 主人修完开机了；主人让升级宿主机的包：12:13 到 12:16 UTC 装完（110 个升级，含内核 7.0.0-56、glibc、libvirt、qemu、Docker），清掉旧内核 7.0.0-44，12:21 UTC 重启宿主机（主人同意的，重启前主从和 cdc 是追平的）。重启后核对过（约 12:26 UTC）**：宿主机和三台虚拟机都是正常关机，宿主机内核 7.0.0-56（回退用的 7.0.0-48 留着），三个节点 Ready，70 个 Pod 全部就绪（`registry` 也起来了），`Kafka` Ready，三组主从的 `gtid_executed` 和重启前一样、主从一样、半同步都是 ON，cdc 两条管道的位点和从库一样，缓存 Redis 的三个主库分在三个节点；在响的只有 `MySQLBackupStale`（三个）、`ReconNotRunning`（停机错过的定时任务，等下一次成功或手工跑）和 Watchdog。**12:29 UTC 主人同意后把服务和探针起回来了**（去掉 gateway、order 的暂停注解，另外六个回到 2 个副本，`probe-start`）：八个服务 2/2，探针第一分钟 17 成功 43 个 503，之后每分钟 60 次全成功；`preflight` 只有消费延迟一项不过（三四十条，都在 `recon.cdc-orders`，runbook 写的正常现象）；闸门主库在 `redis-gate-0`；**12:33 UTC 手工跑 `recon-daily`，差异 0**。`order.close.delay` 里关机时没到期的 895 条关单提醒被 24 小时的保留期删了（超时关单有清扫任务兜底），消费组的 lag 因此虚高到 12:45 UTC 才回到 900 上下。`middleware.sh mysql`、手工备份没有跑（半同步本来就是 ON；备份等 19:00 UTC 的定时任务）。经过记在 [node-reboot.md](runbooks/node-reboot.md) 的“历史”。
- 这次只改了文档：ADR-0084 和索引、阶段 11 计划、`ROADMAP.md`、`plan-changes.md`、`versions.md`（待引入表里 Rust 的阶段号 8 改成 11）、`planned-shutdown.md`、本文件；分两个提交，在分支上，没有推送。没有跑 `make lint test`（没有代码改动）。
- **没有写 Rust 代码**。本机有 rustc 1.100.0（2026-11-09 的），是不是最新的稳定版没有去官方发布页查，`versions.md` 没有登记。
- 本机 compose 没有动。

- 知道的小毛病：`RiskBlockedTrailLost` 在这次压测里响过一段（02:14 起），没有查。命名空间里留着三个空的 `PodNetworkChaos`（Chaos Mesh 的痕迹，没有删）。`tmp/p8-left/lock-probe3.sh` 里读 `innodb_trx` 的那一条在有流量时大多报错。`BreakerOpen` 在领券的断库几轮里没有响（这次 order 的响了），没有查。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上，没有用到。`loadtest.sh recon` 不带券的库。`loadtest.sh preflight` 的消费延迟一条过不了，各轮带 `ROUND_SKIP_PREFLIGHT=1`。

### 2026-12-23 约 02:45 UTC 写的（order 的回收任务在集群上验了，PR #61 合并，PR #62 开着）

**写于 2026-12-23 约 02:45 UTC。**主人 12-23 说“可以合并 PR61，故障实验可以做”。过程和数在[阶段 8 计划](plan/phase-8-coupon.md)最后一项“在集群上验 order 的回收任务”。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面。

- **这次实验的记录在 PR [#62](https://github.com/palemoky/oppenheimer/pull/62) 里**（分支 `phase-8-order-reaper-verify`，只有文档）。
- **PR [#61](https://github.com/palemoky/oppenheimer/pull/61) 合并了**（02:04 UTC，`9d1828f`）：kubelet 放行 `tcp_retries2`、MySQL chart、[ADR-0083](adr/0083-mysql-tcp-retries2.md)。`main` 和集群一致了。
- **order 的回收任务在集群上验了**：order 到订单库 0 主库丢包 3 分钟，带账本的 mixed 570 请求/秒 10 分钟。和阶段 4 的 K7 同一个断法，那次 254 张受理了的订单占用被回收；**这次是 0**。回收任务 13 轮没有回收，每轮的候选是 202 张（就是改之前会被还掉的），恢复后约 20 秒全部落库。对账差异 0，`verify` 通过（受理 15531、在库 15531）。
- **实验里看到的另一件事（没有改）**：一张订单在断库那一刻正好做到一半（已预占、状态没写进去），恢复后清扫任务按创建超时把它置为失败，比消费者的重试早了 4 秒。清扫任务不看“落库跟不上”的记号。用户看到的是订单失败，账是平的。
- `wait-quiet` 等满 20 分钟没有报静止（退出码 1）：剩下的是探针自己每秒一单留下的关单提醒，不是这一轮的；这一轮的订单在 `verify` 里都是终态。
- **集群恢复成平常的样子了**（02:39）：gateway 去掉 `LOADTEST=1`、副本数放开、两个对账 CronJob 恢复，没有 `NetworkChaos`，注解去掉了。本机 compose 停着。
- 知道的小毛病：`RiskBlockedTrailLost` 在这次压测里响过一段（02:14 起），没有查。命名空间里留着三个空的 `PodNetworkChaos`（Chaos Mesh 的痕迹，没有删）。`tmp/p8-left/lock-probe3.sh` 里读 `innodb_trx` 的那一条在有流量时大多报错。`BreakerOpen` 在领券的断库几轮里没有响（这次 order 的响了），没有查。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上，没有用到。`loadtest.sh recon` 不带券的库。`loadtest.sh preflight` 的消费延迟一条过不了，各轮带 `ROUND_SKIP_PREFLIGHT=1`。

### 2026-12-23 约 01:55 UTC 写的（PR #60 合并，order 上集群，kubelet 和 MySQL 的 `tcp_retries2`，第三次断库实验）

**写于 2026-12-23 约 01:55 UTC。**主人 12-23 第三次说“都按建议”（合并 PR #60、order 上集群、改 kubelet 并重启三组 MySQL、再做一次断库实验）。过程和数在[阶段 8 计划](plan/phase-8-coupon.md)最后一项“PR #60 之后的四件”。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面。

- **这一轮的改动在 PR [#61](https://github.com/palemoky/oppenheimer/pull/61) 里**（分支 `phase-8-tcp-retries2`）：`deploy/cluster/k3s/agent.yaml`、MySQL 的 chart、ADR-0083 和文档。没有 Go 代码。
- **PR [#60](https://github.com/palemoky/oppenheimer/pull/60) 合并了**（01:32 UTC，`3dd027c`）：背压的索引保留一小时；order 的回收任务照 ADR-0082 改。
- **order 上了集群**（`3dd027c-p4`，01:34；原来是 12-20 的 `27a2035-p4`，所以镜像里还带着这三天进 `main` 的 `pkg` 改动）。两个 Pod 就绪，探针下单没有失败。
- **两个工作节点的 kubelet 放行了 `net.ipv4.tcp_retries2`**（01:36，[ADR-0083](adr/0083-mysql-tcp-retries2.md)）：只重启了两个 `k3s-agent`，没有 Pod 重建。k3s 默认放行的两项一起写在了参数里。
- **三组 MySQL 滚动重启，带上了 `tcp_retries2=6`**（01:37 到 01:40）：六个实例都生效，主从角色没变，复制正常。重启的三分钟里探针失败 5 单，之后恢复。
- **第三次断库实验（批次 61）：一个没丢，三处改动都验到了。**得到 200 的 67155 人，库里 67155 张。拿着批次行锁的旧连接在断库后 26 到 28 秒消失（原来约 210 秒）；库一通落库 2 秒内就动（原来 30 到 45 秒）；恢复后背压马上拒绝，未认领的占用停在断库时的 9153 往下掉（上次涨到 22227）。**一条预期说错了**：以为 429 会比上次多，实际更少（2701 对 4678），因为积压 30 秒就消化完了。
- **集群恢复成平常的样子了**（01:51）：gateway 去掉 `LOADTEST=1`、副本数放开、两个对账 CronJob 恢复，没有残留的 Chaos Mesh 对象和注解；`recon -since 30m` 六组比较差异 0（包含 MySQL 重启的那几分钟）。本机 compose 停着。
- 知道的小毛病：`tmp/p8-left/lock-probe3.sh` 里读 `innodb_trx` 的那一条在有流量时大多报错（没有查，锁的两条是好的）。`BreakerOpen` 在断库的几轮里都没有响，没有查原因。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。`scripts/cluster/loadtest.sh recon` 不带券的库。`loadtest.sh preflight` 的消费延迟一条过不了，各轮带 `ROUND_SKIP_PREFLIGHT=1`。

### 2026-12-23 约 01:25 UTC 写的（重做实验留下的四件做了三件，PR #60 开着，coupon 上了集群）

**写于 2026-12-23 约 01:25 UTC。**主人 12-23 第二次说“都按建议”（重做实验之后留的四件）。过程在[阶段 8 计划](plan/phase-8-coupon.md)最后一项“重做实验留下的四件”，上一项是重做实验本身。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面。

- **重做断库实验的记录提交了**（`24bc1a6`）：带 ADR-0082 的 coupon（`fd7ba26-p4`）在集群上，同样的断库 3 分钟，得到 200 的 66788 人，库里 66788 张，一个没丢（12-22 差 10921）。
- **背压数不到活过 130 秒的老占用，改了**（`8f28f94`）：coupon 和 order 的 `IndexHorizon` 从“两倍宽限期加一轮”改成一小时。原来的前提“没人认领的占用活不过宽限期”被 ADR-0082 打破了。
- **order 的库存闸门的回收任务照 ADR-0082 改了**（同一个提交，主会话写的）：`SubmitHandler` 在落库没落成、或者落的订单排了超过 `ADMIT_MAX_WAIT` 时往闸门里记一笔，`Reaper` 看到就先不回收；新指标 `order.gate.reap.deferred{reason}`。三个新测试，去掉回收任务里的检查其中两个失败。理由和 coupon 不一样的地方在 [ADR-0082](adr/0082-coupon-reaper-waits-for-landing.md) 最后一节。
- **MySQL 的 Pod 加 `net.ipv4.tcp_retries2`：没有做，卡在 kubelet 上。**用一次性的 Pod 试过，kubelet 拒绝（`SysctlForbidden`，它不在安全名单里）。要先给两个工作节点的 kubelet 加 `allowed-unsafe-sysctls` 并重启 `k3s-agent`，这是节点一级的改动，没有擅自做。
- **检查**：`make lint`、`make test`（pkg、coupon、order）通过；`make e2e` 通过；`make test-faults` 第一次在 `pkg/stockgate` 的 `TestReturnIsIdempotent` 上失败（本机 Redis `i/o timeout`，当时 `make up` 刚起完全套容器），重跑全部通过。PR #60 的 CI 43 个检查全过（`203bb57`，约 9.8 分钟）。
- **coupon 的改动上了集群**（`203bb57-p4`，01:19 UTC，PR 分支上的提交；主人同意的是“改完要再上一次集群”）：清单和原来只差镜像，两个 Pod 就绪、没有重启、启动后没有 WARN 和 ERROR，探针没有失败。**没有领券的流量走过新镜像，也没有重做断库实验。**order 没有重新部署。另外只起过一个试 sysctl 的一次性 Pod，已经删了。本机 compose 跑完检查后停了。
- 知道的小毛病：`tmp/p8-left/lock-probe.sh` 里读 `innodb_trx` 的那一条语句没有出结果（没有查）。`BreakerOpen` 在断库的两轮里都没有响，没有查原因。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。`scripts/cluster/loadtest.sh recon` 不带券的库。`loadtest.sh preflight` 的消费延迟一条过不了，各轮带 `ROUND_SKIP_PREFLIGHT=1`。

### 2026-12-23 约 00:50 UTC 写的（PR #59 合并，带 ADR-0082 的 coupon 上集群，重做断库实验）

**写于 2026-12-23 约 00:50 UTC。**主人 12-23 说“都按建议，可以合并 PR59”，两件都做了。过程和数在[阶段 8 计划](plan/phase-8-coupon.md)最后一项“ADR-0082 上集群，重做一次断库实验”。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面。

- **PR [#59](https://github.com/palemoky/oppenheimer/pull/59) 合并了**（00:38 UTC，merge commit `fd7ba26`，CI 43 个检查全过，分支没有删）。
- **带 ADR-0082 的 coupon 上了集群**（`fd7ba26-p4`，00:39 UTC；清单和原来只差镜像；没有迁移）。
- **重做了断库实验，一个人都没有丢**：同样的每秒 400 人次、coupon 到 `mysql-main` 丢包 3 分钟。得到 200 的 66788 人，库里 66788 张（12-22 差 10921）；回收任务 33 轮没有回收，还掉的占用 0；九条核对成立。响的告警从 `CouponClaimLost` 变成了 `CouponLandingSlow`。
- **恢复时卡住落库的那把锁抓到了**：断库那一刻正在要配额的一条连接，在 MySQL 那头活过了整个断库，一直拿着 `coupon_batch` 那一行的锁，八个 slot 都在等它。MySQL 的 keepalive 没有清掉它，因为服务端手里有没被确认的数据，这时归重传定时器管；它在断库后约 210 秒的那一次重传时才消失（两次实验都是这个数）。断 3 分钟多等 30 秒，断 110 秒要多等 95 秒。**没有改任何东西。**
- **重做时查出背压的一个洞**：`stockgate.Hold` 会把每条队列的索引里早于 130 秒的条目当成残留删掉，前提是“没人认领的占用活不过宽限期”，ADR-0082 打破了它。恢复后 30 秒里多放进 1.18 万人（当时还有 1.04 万个老占用没落）。这次没有丢人；写进了 ADR-0082 的“后果”。**没有改。**
- **集群恢复成平常的样子了**（00:48 UTC）：gateway 去掉 `LOADTEST=1`、副本数放开、两个对账 CronJob 恢复，没有残留的 Chaos Mesh 对象和注解；`recon -since 20m` 六组比较差异 0；探针全程没有失败。本机 compose 停着。
- 知道的小毛病：`tmp/p8-left/lock-probe.sh` 里读 `innodb_trx` 的那一条语句没有出结果（没有查，锁的等待关系那一条是好的）。`BreakerOpen` 在断库的两轮里都没有响，没有查原因。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。`scripts/cluster/loadtest.sh recon` 不带券的库。`loadtest.sh preflight` 的消费延迟一条过不了，各轮带 `ROUND_SKIP_PREFLIGHT=1`。

### 2026-12-23 约 00:40 UTC 写的（按建议做的四件做完，PR #59 开着）

**写于 2026-12-23 约 00:40 UTC。**主人 12-23 对上一条断点留下的四处说“都可以按建议做”，四件都做了，在 PR [#59](https://github.com/palemoky/oppenheimer/pull/59) 里（五个提交，没有合并）。过程在[阶段 8 计划](plan/phase-8-coupon.md)最后一项“按建议做的四件”。上一条断点（三个问题和小项本身的结论）在 [progress/phase-9.md](progress/phase-9.md) 最上面，小结在 [notes/8b-coupon-claim.md](notes/8b-coupon-claim.md) 第 8 节。

- **回收任务在落库跟不上时不回收**（[ADR-0082](adr/0082-coupon-reaper-waits-for-landing.md)）：落库的一批没落成、或者手里的消息排了超过 `CLAIM_MAX_WAIT`，就在闸门里记一个带时刻的记号；回收任务看到最近 60 秒里有记号就不回收。改了 `pkg/stockgate`（多两个方法）和 coupon 的 `land.go`、`gatereaper.go`。本机的测试是断库实验的缩小版，拿掉改动会失败。**新镜像没有构建、没有上集群；集群上没有重做断库实验。**
- **上一条断点里“落库的重试退避封顶”是我看错了**：退避本来就封顶 5 秒。恢复时晚的那几十秒，是八个 slot 的下一次尝试全部卡在全局库批次行的 `SELECT ... FOR UPDATE` 上、等满事务的时限 30 秒。持锁的是谁没有查出来，要查得重做实验、在恢复的那几十秒看 `performance_schema.data_lock_waits`。
- **`redis-gate` 的 CPU requests 没有动**：提到 300m 的话 `k3s-agent-1` 在另一个节点坏掉时装不下受理路径的替身（差 155m），最多只能提 45m。结论记成“领券过载时的上限是节点的 CPU，先倒下的是闸门那一跳”，写进了小结和 runbook `coupon-claim-gate.md`。
- **`chaos.sh`、`fault.sh`、`bench.sh` 带上了 coupon、location、risk**，灌基线数据的函数挪到 `e2e-lib.sh` 四个脚本共用；`e2e_clean_redis` 多清 `redis-geo`、`redis-risk`。子 Agent 写的，主会话读过 diff。**只做了静态检查，三个脚本没有在集群上跑过**，资源多半放不下（计划里列了它报告的三处）。
- **提交前的检查**：`make lint` 过；`make test-faults`、`make e2e` 过；`make test` 第一遍 order 的 `TestLandConcurrentRedeliveredShuffled`、`TestLandConcurrentSameIdempotencyKey` 失败（认领闸门占用时本机 Redis 超时、熔断器打开，“阻塞项”里记过的那一类），从 order 起重跑一遍全过。CI 的结果看 PR。
- **集群没有再动过**（最后一次操作是 12-22 16:20 UTC 的集群 e2e），见“集群现在”。本机 compose 停了。
- 知道的小毛病：`BreakerOpen` 在断库那一轮没有响，没有查原因。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。`scripts/cluster/loadtest.sh recon` 不带券的库。`loadtest.sh preflight` 的消费延迟一条过不了，各轮带 `ROUND_SKIP_PREFLIGHT=1`。

### 2026-12-22 约 16:25 UTC 写的（阶段 8 留下的三个问题和小项做完，没有提交）

**写于 2026-12-22 约 16:25 UTC。**主人这次说的三件事（“可以做阶段 8 留下的三个问题”“做下小项”“同步下文档”）都做了，**什么都没有提交**。过程和数在[阶段 8 计划](plan/phase-8-coupon.md)最后两项（“阶段 8 留下的三个问题”“收尾的小项”），小结在 [notes/8b-coupon-claim.md](notes/8b-coupon-claim.md) 第 8 节。上一条断点在 [progress/phase-9.md](progress/phase-9.md)。

- **一、过载时 coupon 调闸门慢在哪：`redis-gate` 的容器在满载的节点上抢不到 CPU**（requests 100m，节点 96%）。发压时在它自己的容器里对本机 `PING` 都要 10 到 25 毫秒（空闲 0.1 毫秒）；coupon 的连接池把它放大成每次调用再等 0.2 秒。**把连接池从 32 改成 128 没有用**（C3）。没有改集群上的任何配置。
  - 顺带量到的：**风控接进领券之后，领券的容量从每秒 2000 出头降到了 2000 以下**（2000 那一档每秒 133 个 503）。C3 因此不是干净的对照，计划里照实写了。
- **二、gated 的批次遇到断库 3 分钟（每秒 400 人次）：10921 个人得到 200、最后没有券。**断库后二三十秒照常放行，之后节点号的租约过期、全部答 503；放进来的人的占用满 60 秒被回收任务还掉。零超发，账平。恢复时落库比受理晚 45 秒（重试的退避），又排起 1.2 万人，差一二十秒没有再丢一批。coupon 没有被网格摘除（R1 之后的修改生效）。
- **三、强杀闸门主库（每秒 1000 人次）：零丢失**，7.4 秒切换，被杀的 Pod 自己起来做从库，AOF 没坏。杀进程丢不了复制流的尾巴（已经写进套接字的内核照样发完），要丢得是断电或者断网。**闸门主库现在在 `redis-gate-0`。**
- **小项**：`recon-changes` 换成了 `51ffeb9-p4`；**集群上的 e2e 带着 coupon、location、risk 跑过了**（59 过、1 跳过、0 失败）；领券第一版的 Redis 预筛不单独做（设计 8b（五）第 8 节，计划里勾了并写了原因）。
- **文档**：ROADMAP 阶段 8 标了 ✅、阶段 9 补了 #57；阶段 8 计划补勾了“用户券表的分片方案”，加了八条面试考点；`plan-changes.md` 记了一笔。
- **集群恢复成平常的样子了**（16:02 UTC）：见“集群现在”。`recon -since 60m` 四对差异 0，手工的 `recon-daily`（16:03 到 16:12 UTC）各对差异 0，四个批次（51、53、55、57）的九条核对都成立。
- **没有提交的改动**（都在主检出）：
  - 代码：`services/coupon/cmd/coupon/main.go`（新变量 `REDIS_POOL_SIZE`，默认 32、行为不变；`make lint`、`make test` 只对 coupon 这一个模块跑过）；`scripts/cluster/services.sh` 加 `LOADTEST_POOL128=1` 和 `deploy/cluster/services/loadtest-pool128/coupon.yaml`。
  - 集群 e2e：`scripts/cluster/e2e.sh`、`images.sh`、`deploy/cluster/e2e/test-job.yaml`、`seed-job.yaml`（新）、`deploy/docker/e2e.Dockerfile`、`deploy/cluster/services/e2e/` 下三个文件、`Makefile`（帮助文字）。
  - 文档：本文件、`ROADMAP.md`、阶段 8 计划、两篇小结、`progress/phase-9.md`、`plan-changes.md`。
  - **全仓库的 `make lint test`、`make test-faults`、`make e2e` 没有跑**；集群上线上的 coupon 仍是 `ddbf7b1-p4`，不带这个新变量。
- **本机**：compose 停着（12-22 约 15:23 UTC `make down`）。子 Agent 的 worktree 和分支删了。
- 知道的小毛病：`chaos.sh`、`fault.sh`、`bench.sh` 的镜像清单还缺 coupon、location、risk，也不灌基线数据（没有改）；`e2e_clean_redis` 不清 `redis-geo`、`redis-risk` 里 `e2e-*` 的键。`BreakerOpen` 在断库那一轮没有响，没有查原因。恢复时几个 slot 锁批次行超时，没有查原因。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。`scripts/cluster/loadtest.sh recon` 不带券的库。`loadtest.sh preflight` 的消费延迟一条过不了，各轮带 `ROUND_SKIP_PREFLIGHT=1`。

### 2026-12-22 约 13:45 UTC 写的（阶段 9 做完，PR #57 合并，集群恢复成平常的样子）

**写于 2026-12-22 约 13:45 UTC。阶段 9 做完了**，小结在 [notes/9-risk.md](notes/9-risk.md)。12-22 的四个 PR（#54、#55、#56、#57）都合并了，最后一个是 [#57](https://github.com/palemoky/oppenheimer/pull/57)（快的告警、risk 最后的 requests、小结；13:44 UTC，merge commit `3556722`，CI 41 个检查全过）。都是主人说的合并，分支没有删。本地在 `phase-9-done`（从 `main` 的 `3556722` 起），工作区只有本文件这一处合并之后的改动，没有提交。**集群上的配置和 `main` 一致。**上一条断点在 [progress/phase-9.md](progress/phase-9.md)。主人 12-22 10:04 UTC 定的三件事都做了，之后又加了一件（风控的 CPU）：

- **PR #54 合并了**（10:15 UTC，merge commit `1e20545`，分支没有删）。`8ac63d4` 的 CI 41 个检查全过（e2e 的修复生效了）。**全仓库的 `make lint test`、`make test-faults` 在本机没有跑**，靠的是 CI。
- **故障实验 R1 到 R4 做了**（10:11 到 10:47 UTC，背景流量下单 100 单/秒加领券 20 次/秒）。过程和数在[计划文件](plan/phase-9-risk.md)“故障实验”一项最后的“做了的”。两层降级都按设计走，四个实验里下单和支付没有一笔因为风控失败；要记住的：
  - 风控全挂（R1）和变慢 200 毫秒（R3）对调用方是一回事：下单、支付放行，领券 503；**变慢恢复得更慢**，延迟撤掉之后又关了 80 秒（摘除的时长按次数累加）。
  - `redis-risk` 不可用（R2）调用方无感：风控照答、全部带 `degraded`，积压 1.6 万条在恢复后 15 秒内清掉。
  - `RiskUnavailable` 对两分钟以内的故障是事后才响（注入后 3 分半）；`BreakerOpen` 是唯一在故障期间响的。
  - 领券按预案拒绝时，k6 的重试把请求量放大到三倍；5141 人次重试用完也没领到。
  - 回退（R4）：开关一秒生效，去掉 `RISK_ADDR` 一次滚动 28 秒，都没有丢请求。关掉风控，下单入口的中位数从 42 毫秒到 19 毫秒。
- **`maxEjectionPercent` 改成 50 了**（10:50 UTC 下发，[ADR-0079](adr/0079-risk-ejection-cap.md)）。300 单/秒下没过风控的下单从 57% 降到 8.5%，受理速率没有变，入口 P99 多约 55 毫秒。剩下的 8.5% 是 0.1 秒的预算卡掉的（过载时这一跳的中位数 42 毫秒，风控自己 1.3 毫秒）。同一档里还有 46% 的决策带 `degraded`。见计划文件“过载时风控不被整个摘除”一项。
- **风控的 CPU requests 提了**（[ADR-0080](adr/0080-risk-cpu-requests.md)）：risk 100m 加边车 50m，先到 400m 加 150m（11:45 UTC），重新核算节点装不装得下之后收到 **300m 加 100m（12:48 UTC，现在的数）**。同样的 300 单/秒：没过风控的下单 8.5% 到 **0.11%**，带 `degraded` 的 46% 到 **8.3%**，这一跳的中位数 42 毫秒到 14 毫秒，受理的速率没有降。各一轮。见计划文件“过载时给风控留够 CPU”和“风控这一跳的收尾”两项。
- **集群恢复成平常的样子了**（12:58 UTC，最后一轮压测之后）：gateway 去掉 `LOADTEST=1`、gateway 和 order 放开副本数、两个对账 CronJob 恢复，没有残留的 Chaos Mesh 对象、注解和 k6。`recon -since 45m`（13:19 UTC）六组比较差异 0（订单 6.5 万行；再往前的各轮当时都对过，也是 0）。`wait-quiet` 还是等不到，剩 `order.order-close-delay` 稳定的 900 条（探针，推断）。 批次 49 的八条核对 11:20 UTC 成立（领了 48591 张；之后没有再领券）。
- **收尾做了**（主人 12-22 说的“按建议做，再写阶段 9 的小结”）：加了 `RiskUnavailableFast`（1 分钟的比例过半、`for: 30s`；`make rules-test` 过，下发了，还没有真的响过）；0.1 秒的预算和放行标记不动；20 毫秒的目标按风控自己算（达到）；重新核算了 ADR-0061：**一个工作节点装得下另一个节点上受理路径的替身，但只余 45m**（`k3s-agent-1`；全部八个服务的替身放不全，coupon、location、risk 加进来之后就是这样）。
- **本机**：compose 停着（08:40 UTC `make down` 的），服务没有起。
- 知道的小毛病：Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。`scripts/cluster/loadtest.sh recon` 不带券的库。`loadtest.sh preflight` 的消费延迟一条过不了（`recon.cdc-orders` 设计上延后 10 秒消费），各轮带 `ROUND_SKIP_PREFLIGHT=1`。`tmp/9b-faults/risk-hang.sh` 认进程要看 `/proc/<pid>/exe`（镜像的入口是符号链接 `/app/entrypoint`，命令行里没有 `risk`），已经改了。

### 2026-12-22 约 10:05 UTC 写的（压测做完了，故障实验第一次被拦下；提交、推了，等 CI 和合并）

**写于 2026-12-22 约 10:05 UTC。**分支 `phase-9b-risk`，PR #54 开着（`848a1ad`）。**主人 12-22 10:04 UTC 定了三件事：可以做 R1 到 R4；工作区的 9 个文件提交、推，然后合并 #54；“过载时风控被摘除”按建议改（先把 `maxEjectionPercent` 改成 50）。**这一条写在提交的时候，后两件和故障实验还没有做。提交的 9 个文件：`test/e2e/coupon_test.go`（e2e 的修复）、`scripts/cluster/k6.sh` 和 `test/k6/README.md`（认三个攻击场景）、`deploy/docker/chaos.Dockerfile` 和 `e2e.Dockerfile`（各补 risk 的 `go.mod` 一行）、`docs/plan/phase-9-risk.md`、`docs/progress/plan-changes.md`、`docs/progress/phase-9.md`、本文件。上一条断点在 [progress/phase-9.md](progress/phase-9.md)。

- **PR #54 的 e2e 挂的原因**：并行的抢购用例（300 并发）在 CI 的机器上把风控决策顶过边车的 0.1 秒，连续 5 次后 gateway 的边车把风控摘除 5 秒，这期间 9 个领券的用例按预案拿到 503 `RISK_UNAVAILABLE`。改法：e2e 的 `claimFrom` 遇到这个 503 带同一个幂等键重试。本机 `make e2e`（60 个用例）、`test/e2e` 的 lint 过了；**全仓库的 `make lint test`、`make test-faults` 没有跑**。
- **压测做了**（08:45 到 09:27 UTC；动手前档位改过，主人定的：前面加一档 100 单/秒，带攻击的那一轮正常流量降到 100 单/秒）。数和读法在[计划文件](plan/phase-9-risk.md)“延迟预算”一项，三句话：
  - 容量内（100 单/秒，152 次决策/秒）风控自己的 P99 是 9.6 毫秒，**gateway 看到的这一跳是 40 毫秒**（50 单/秒时 11 毫秒）；差的在两个边车和节点 CPU 上。
  - **一过载风控就被摘除**：300 单/秒进去 40 秒内两个 risk 都被摘掉，600、1000 两档里 98% 的下单检查按预案放行，风控自己闲着。等于“系统最忙的时候没有风控”。
  - 带攻击的一轮：攻击的用户拦到 98.4%（请求 61.7%），正常的 3.6 万个用户误杀 0（均匀轮换的流量；本机那一轮的 6.2% 是 Zipf 的热点用户造成的，两个都不是真实的误杀率）。
- **故障实验没有做**：背景流量起来之后，R1（给 risk 进程发 SIGSTOP）和 R4（`degrade.sh gateway risk off`）的第一步都被会话的权限检查拦下，没有绕过去，R2、R3 没有再试。风控没有被注入过任何故障。脚本和清单留在 `tmp/9b-faults/`（不入库）。
- **集群恢复成压测前的样子了**（09:33 UTC）：gateway 去掉 `LOADTEST=1`（渲染结果和压测前逐行相同）、gateway 和 order 放开副本数、两个对账 CronJob 恢复。`recon -since 90m` 四对差异 0（24 万单）；批次 49 的八条核对成立。`wait-quiet` 25 分钟没等到：剩下的是 `order.order-close-delay` 稳定的 900 条，对得上探针每秒一单乘 15 分钟的支付超时（推断），压测的订单都走完了。
- **本机**：compose 停了（`make down`，08:40 UTC），服务没有起。
- 知道的小毛病：Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。`scripts/cluster/loadtest.sh recon` 不带券的库。`loadtest.sh preflight` 的消费延迟一条过不了（`recon.cdc-orders` 设计上延后 10 秒消费，探针开着就有三四十条），各轮带 `ROUND_SKIP_PREFLIGHT=1`。

### 2026-12-22 约 09:00 UTC 写的（风控上了集群，压测和故障实验登记了、主人同意了、还没有做）

**写于 2026-12-22 约 09:00 UTC。**分支 `phase-9b-risk`，[PR #54](https://github.com/palemoky/oppenheimer/pull/54) 开着，最新推上去的是 `848a1ad`（部署清单、监控、runbook、文档；**它的 CI 还没有看结果**，新会话先 `gh pr checks 54` 看一眼）。**没有提交的只有 `docs/plan/phase-9-risk.md` 和本文件**（登记压测和故障实验的做法）。上一条断点在 [progress/phase-9.md](progress/phase-9.md)。

- **设计 9b 确认了**（12-22 主人答“都按建议”），ADR-0077、0078 是“已采纳”。
- **风控上了集群**（12-22 07:50 到 08:10 UTC，做法和结果在[计划文件](plan/phase-9-risk.md)“部署到集群”那一项）：risk 两个副本、`risk_db`、`redis-risk`、网格的路由（0.1 秒）和访问控制、gateway 带 `RISK_ADDR`。规则集是默认的那份（集群上第 1 版）。从入口走过一遍：过密的下单被拒绝、过密的支付要求验证、换凭证通过、凭证不能再用；探针没有中断。
- **看板、`redis-exporter` 的目标、十条告警都下发了**（告警 08:22 UTC，十条都是 inactive，在响的只有 Watchdog）。
- **本机跑过一轮攻击流量加回放**（12-21）：攻击的用户拦到 98.4%，正常的用户误杀 0.27%（按请求算是 62.7% 和 6.2%）。两条事件喂的规则保持观察模式：照现在的阈值生效会把正常请求的误杀抬到 15%（那一轮的条件夸大了它）。
- **压测和故障实验：做法登记了，主人 12-22 看过、答了“可以”，还一步都没有做**（集群上没有为它们动过任何东西）。做法在[计划文件](plan/phase-9-risk.md)“延迟预算”和“故障实验”两项下面，照那里写的做，要改做法先问主人。集群上的 e2e 没有带风控跑过。
- **本机**：compose 起着，服务都停了。`inventory_db` 里 1001、1002 的库存是 1000 万（12-21 那一轮改的）。
- 知道的小毛病：Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-21 约 12:15 UTC 写的（9b 本机的四项写完，PR #54 开着）

**写于 2026-12-21 约 12:15 UTC。**PR #53（9a）合并了，`main` 在 `182b7e9`。分支 `phase-9b-risk`，**9b 本机的四项写完了，[PR #54](https://github.com/palemoky/oppenheimer/pull/54) 开着**（`764f336` 的 CI 41 个检查全过；之后又推了攻击脚本的修复和这一轮的记录）。集群没有动过。上一条断点在 [progress/phase-9.md](progress/phase-9.md)。

- **9b 细化了**：[设计 9b](design/9b-risk.md)，[ADR-0077](adr/0077-risk-event-features-and-replay.md)（事件特征和回放）、[ADR-0078](adr/0078-risk-verify-token.md)（验证凭证），都是“提议”。**设计第 8 节有六件事等主人定**，代码是按建议写的。
- **本机的四项做完了**（每一项做了什么、和设计不一样的地方在[计划文件](plan/phase-9-risk.md) 9b 各项下面）：
  - **实时特征**：risk 多一个消费组 `risk.features`，读 `order.events`、`payment.events`，写进和决策同一套滑动窗口。规则集的计数多一种来源 `events`，只能是按用户数不同的订单号或支付单号（重复投递不多数）。
  - **离线回放**：`risk replay -file <规则集> -since 24h [-attack-users 号段]`，用留痕里的特征给新规则求值，报命中、决策的变化、拦截率和误杀率。只读。
  - **验证凭证**：`POST /api/v1/risk/verify` 换凭证，请求头 `X-Risk-Token` 带着重来；一次性的 HMAC 签名凭证，绑定用户和场景，5 分钟。密钥在 `RISK_VERIFY_KEYS`（没配就是功能关着；本机脚本每次启动随机生成）。
  - **攻击脚本**：`test/k6/attack-order.js`、`attack-claim.js`、`attack-pay.js`，`scripts/k6-local.sh` 能跑。
- **本机跑了一轮攻击流量加回放**（主人同意的）：攻击的用户拦到 98.4%，正常的用户误杀 0.27%（按请求算是 62.7% 和 6.2%，口径差一个数量级）。两条事件喂的规则能工作，但照现在的阈值生效会把正常请求的误杀抬到 15%。数字和读法在[计划文件](plan/phase-9-risk.md)“本机跑一轮攻击流量加回放”那一项。
  - 默认规则集（`services/risk/rules/default.json`）多了两个事件喂的计数和两条观察模式的规则。已经发布过规则集的本机库不会自动换成它。
- **检查的结果**（各一遍）：全仓库 `make lint` 0 条、`make test`、`make test-faults`、`make e2e`（60 个用例）全过。
- **动集群的三项没有登记、没有做**：部署、压测、故障实验。部署时要定的事在设计 9b 第 6 节。
- **本机**：compose 起着（`make up` 的全部），服务都停了。`inventory_db` 里 1001、1002 的库存是 1000 万（这一轮改的），`risk_db` 的规则集是第 2 版。`mysql` 上还留着 51 个以前超时没清的 `test_*` 库（没有删，删之前问主人）。
- 知道的小毛病：Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。`scripts/cluster/loadtest.sh recon` 不带券的库。

### 2026-12-21 约 10:35 UTC 写的（9a 写完，PR #53 开着）

**写于 2026-12-21 约 10:35 UTC。**分支 `phase-9a-risk`，提交、推送了，**PR #53 开着**（主人说的）。集群没有动过。更早的断点在 [progress/phase-8.md](progress/phase-8.md) 最上面。

- **阶段 9 细化成了 9a、9b**，设计写在 [9a-risk.md](design/9a-risk.md)，三篇 ADR（[0074](adr/0074-risk-sync-check-at-gateway.md) 接在 gateway 和按场景的预案、[0075](adr/0075-risk-rule-engine.md) 规则引擎、[0076](adr/0076-risk-lists-and-windows.md) 名单和窗口）。**设计第 11 节的八件事主人定了：都按建议**，三篇 ADR 是“已采纳”。
- **9a 的代码写完了**（每一项做了什么、量到的数、和设计不一样的地方都在[计划文件](plan/phase-9-risk.md)对应的项下面）：
  - 新服务 `services/risk`（gRPC 9089，内部端口 **8091**）：表达式求值、名单（布隆过滤器加查库确认）、滑动窗口计数（单独的 `redis-risk`，6382）、规则集（库里的版本加指针，每秒轮询、整套编译后原子替换）、决策留痕（Kafka `risk.decisions` 落 `risk_db.decision`）、命令行（`risk rules check|publish|activate|show`、`risk list put|remove`）。
  - 新包 `pkg/bloom`。`pkg/errx` 多一个降级原因码 `RISK_UNAVAILABLE`。
  - gateway：下单、领券、支付之前调风控（`RISK_ADDR` 没配就不调）；可选的请求头 `X-Device-Id`；被拦是 403 `RISK_REJECTED` 或 `RISK_VERIFY_REQUIRED`；风控不可用时按 `RISK_FAIL_POLICY`（默认下单和支付放行、领券 503）；开关 `risk`。
  - 本机的接线：compose 的 `redis-risk`、`risk_db`、边车的 `to_risk`（15087，0.1 秒）、`run-local.sh` 起九个服务、e2e 的六个用例。
- **检查的结果**：全仓库 `make lint` 0 条、`make test` 全过、`make test-faults` 第二遍全过、`make e2e` 三遍里后两遍全过。**两次偶发失败没有查到原因**：e2e 的 `TestFlashSaleNeverOversells`（闸门的 Redis 调用超时，和风控给本机加的负载有没有关系没有证实）、带故障标签的 `readmark.TestStampConcurrent`（单跑 30 遍没有再出现）。细节在计划文件“e2e”和“提交前的检查”两项。
- **PR #53 第一次 CI 失败是留痕的一个真缺陷，修了**（`751c69e`）：被拦的决策把 50 毫秒的时限放在 Kafka 发送的 ctx 上，会连累同分区里的记录、Kafka 不可用时还会卡住决策。现在发送在后台、决策只等 50 毫秒。见计划文件“决策留痕”一项。之后又合并了 `main`（只有 `PROGRESS.md` 冲突）。
- **第二次 CI 失败是边车的配置**，改了（`3615057`）：gateway 到风控的并发上限 128 被 e2e 里秒杀的 300 个并发下单占满，溢出时同一刻的领券按预案答了 503；这一跳的上限改成 1024。见计划文件“e2e”一项。**集群上 mesh 里的对应上限 9b 要按同样的道理定。**
- **本机量到的**：一次决策在进程里约 115 到 127 微秒，几乎全是那一次 Redis 往返；名单的检查 86 纳秒，20 条规则的求值 225 纳秒。集群上的 P99 要 9b 压测才知道。
- **改了一个 order 的测试**（`TestHotReadTimeoutIsShorterThanRoutesToOrder` 只看到 order 的路由），没有改 order 的非测试代码。
- **阶段 8 留下的定时检查没有做完**：到期提醒（12-21 10:24 UTC 之后）见“下一步”第 2 条。
- **本机**：compose 起着（`make up` 的全部，含 `redis-risk`、`mysql-test`、五个边车），服务都停了。`risk_db` 里有 `run-local` 发布的默认规则集，`e2e_risk_db` 里是基线。`mysql` 上还留着 51 个以前超时没清的 `test_*` 库（没有删，删之前问主人）。
- 知道的小毛病：Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。`scripts/cluster/loadtest.sh recon` 不带券的库。

更早的一条在 [phase-8.md](phase-8.md) 最上面。

## 主人定过的事

- 2026-12-21：[设计 9a](../design/9a-risk.md) 第 11 节的八件事都按建议；9a 提交、开 PR。
- 2026-12-21：名单确认不了时，只把 IP 维度的黑名单改成按没命中算，用户、设备、地址不动（[ADR-0076](../adr/0076-risk-lists-and-windows.md) 第 5 条）。
- 2026-12-21：合并 PR #53，之后做 9b。
- 2026-12-22：设计 9b 第 8 节的六件事都按建议；现在可以操作集群了，阶段 8 已经完成。
