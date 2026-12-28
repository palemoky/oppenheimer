# 阶段 4：故障注入与复盘

**目标**：在可控条件下把系统弄坏，练习发现、定位、止血、修复的完整过程，并用结果反过来改进监控、预案和架构。
**设备**：Ubuntu（集群）、Mac mini（实验期间持续施压）

## 实验方法

每次实验遵循同一流程，记录用 [`docs/postmortems/TEMPLATE.md`](../postmortems/TEMPLATE.md)：

1. **假设**：写下预期，系统会怎样、哪条告警会响、多久恢复。
2. **稳态**：实验前后台持续压测，确认指标处于基线。
3. **注入**：尽量由脚本随机挑选场景，让主人在不知道故障内容的情况下排查（盲测）。
4. **排查**：只靠监控、日志、链路和 kubectl，记录时间线和走过的弯路。
5. **恢复**：止血与根治分开记录。
6. **复盘**：假设与实际的差距，产出改进项（补告警、补 runbook、改代码、改架构），并跟踪到完成。

每个实验的注入清单和真实根因要按固定格式存档，阶段 6 会用作 Agent 的评测集。

**Agent 同步参与**：阶段 3d 的最小诊断 Agent 在每次实验中与主人同时排查，各自独立得出结论。复盘时对比两者，记录 Agent 错在哪、缺什么工具或知识，当场或攒一批后改进。它的运行记录是阶段 6 评测的原始素材。

## 4a 准备

设计：[4a-chaos-prep.md](../design/4a-chaos-prep.md)（2026-11-24）。进度见[阶段 4 摘要](../progress/phase-4.md)。

**4a 在 2026-11-24 收尾**（笔记：[notes/4a-chaos-prep.md](../notes/4a-chaos-prep.md)）。下面没有勾的四项不挡 4b 开始，都要发压或者要主人亲自排查，放到 4b 里做，各自在哪一步做写在“4b 实验清单”的开头。

- [x] 安装 Chaos Mesh
  - 2026-11-24：`make chaos-mesh` 装、`make chaos-smoke` 冒烟（只在 `oppenheimer-e2e`），Pod、网络、压力、IO、时间、DNS 六类都生效并且到时恢复。
  - 设置：`chaosDaemon.runtime=containerd`、`socketPath=/run/k3s/containerd/containerd.sock`、`enableFilterNamespace=true`、不装 dashboard。只有加了注入注解的命名空间能被注入。
  - 目标命名空间里会留下 `PodNetworkChaos` / `PodIOChaos` 对象和事件，对盲测是泄漏。结果见[设计第 6 节“第 1 步”](../design/4a-chaos-prep.md)。
- [x] 代码缺陷类故障的注入机制（`pkg/fault`）：这类故障无法从外部注入，需要在服务里预埋故障开关
  - 2026-11-24：`pkg/fault`、构建标签 `faults`、三道检查、第一个故障点 `f01`（[设计第 6 节](../design/4a-chaos-prep.md)、[ADR-0041](../adr/0041-two-fault-injection-paths.md)）。
  - 通过管理接口或配置在运行时触发，默认关闭
  - 故障代码要写得像真实的 bug（例如忘记关闭的 goroutine、无上限的缓存、不一致的加锁顺序），而不是一眼能看出来的 `sleep`
  - 用构建标签隔离，正常构建的二进制里不包含故障代码
- [x] 给诊断 Agent 加 pprof 工具（从阶段 6 提前，2026-11-15），在做下面“Go 代码缺陷”那一批实验之前完成：goroutine 泄漏、内存泄漏、死锁没有 pprof 基本诊断不了
  - 2026-11-24：`pprof_capture`（[设计第 6 节“第 3 步”“第 6 步”](../design/4a-chaos-prep.md)）。走通时 Agent 在 `s001` 里自己决定抓了 goroutine 剖析、找到了泄漏点。mutex、block 采样后来在 4b 里量过开销后打开。
  - 抓不抓、抓哪一种由 Agent 看了运行时指标之后决定，不做成“指标一超阈值就自动抓”：什么时候该抓 profile 本身是要评测的能力
  - 按症状选类型：CPU 高抓 CPU profile（默认 10 秒）；goroutine 数涨抓 goroutine（瞬时的，不用等）；内存涨抓 heap；延迟高而 CPU 不高抓 mutex 和 block
  - 喂给模型的是摘要，不是原始文件：top N 的函数和占比，goroutine 按调用栈聚合后的前几组和各自的数量
  - CPU profile 对被诊断的进程有开销，不算纯只读：每个 Pod 的抓取频率和时长设上限，pprof 只开在内部端口上，每次抓取都留痕
- [x] 实验清单目录 `chaos/`，每个场景一个可重复执行的清单
  - 2026-11-24：格式见 `chaos/README.md`，`scripts/cluster/chaos-run.sh lint` 检查。**主人在实验之前不读 `chaos/scenarios/`**。
- [x] Agent 看不到注入工具（设计 3.5 的最后一段；2026-11-24 加的一项）
  - 2026-11-24：`tool.Hidden`，Collector 不收 `chaos-mesh` 的日志；部署后用 Agent 自己的身份核对过。
  - 挡不住的六种情形和走通时又发现的两处泄漏（镜像 tag 的 `-faults`、文件名的 `_variant`）见[设计第 6 节“第 5 步”“第 6 步”](../design/4a-chaos-prep.md)。
- [x] 走通一遍（设计第 4 节第 6 步）：一个不盲的第一档场景和第一个故障点，从检查稳态到生成复盘草稿
  - 2026-11-24：在长期运行的 `oppenheimer` 上做了 `s002`、`s001`，注入、恢复、对账差异 0、生成了复盘草稿，脚本没有改就通过了。
  - 量到的数、Agent 的表现、发现的七个问题见[设计第 6 节“第 6 步”](../design/4a-chaos-prep.md)。
  - 固定步骤：`loadtest.sh skus` 备 SKU；`make chaos-steady ARGS=start`（mixed，570 请求/秒，3b 拐点的三成）；`make chaos-inject SCENARIO=...`；`make chaos-recover`（撤注入、等回稳态、`recon-check`）；`make chaos-reveal`。总闸是 `make chaos-recover ALL=1 RESTART=1`。
- [x] 换上改过名字的带故障代码的镜像（2026-11-24 加）
  - 做法：`GO_TAGS=faults make deploy IMAGE_SERVICES="gateway order inventory payment orderindex"`（先提交，tag 是提交号，不再写 faults）；之后核对每个副本的 `/fault` 列得出开关、都是关的。
- [x] 4b：让新写的六个故障点进集群（2026-11-24 加）
  - 2026-11-24 滚动完，做法同上；开关全关，没有重启，只有 Watchdog 在响。
- [x] 阶段笔记（设计第 4 节第 7 步）：[notes/4a-chaos-prep.md](../notes/4a-chaos-prep.md)（2026-11-24）；ADR-0041 之前已写，这次补了两处改动
- [x] 盲测脚本：随机选场景注入，并把答案密封到文件
  - `scripts/cluster/chaos-run.sh`（`make chaos-blind|chaos-inject|chaos-recover|chaos-reveal`）。
  - 2026-11-26：`blind` 对着长期运行的那一套真的跑了一次（运行 `r20261126-154649-1c4e`）：终端只有运行号和摘要，注入生效，恢复正常。
  - **主人的第一次盲测本身没有做成**（没有排查的思路，改天时间充足时再练），这次没有揭晓、没有复盘；勾的是脚本这一项。
- [x] 实验期间的稳态压测脚本与数据一致性检查脚本
  - `scripts/cluster/chaos-steady.sh start|stop|check`；数据检查用 `make recon-check`，由 `chaos-run.sh recover` 调。
  - 走通时留下两个要改的：恢复后“等回到稳态”1 秒就过（设计“第 6 步”的问题 5）；mixed 有三成是设计好的 429，说明里没有写（问题 4）。
- [x] `mysql-main` 的 `MALLOC_ARENA_MAX=4` 管不管用（2026-11-24 加的）：连接涨到 200 以上时常驻内存涨多少、之后回不回落（没有它时 +300 MiB、不回落），p99 和吞吐有没有变差
  - 570 请求/秒时连接最多 97 个、常驻内存 +59 MiB，验证不了；结果在 4b 的 mutex、block 采样阶梯对照那一项。
- [ ] 3c 留下的告警验证（[设计 3c](../design/3c-slo-alerting.md) 第 8 节“第 16 项”），做对应的实验时顺带完成：
  - `OrderAdmitRateDropped` 在“一小时前没有流量”时不起作用，这个原因是推断的：先用数据核对，再决定改不改规则
    - 2026-11-26 用历史数据核对了：推断成立（一小时前没有流量时右边是 0/0 的 NaN，比较不成立，`for` 被打断）。改法见[设计 3c](../design/3c-slo-alerting.md) 第 8 节“`OrderAdmitRateDropped` 不改”之后。定了改：规则和单元测试 y1 到 y4 写了（后来下发了，见下面的盘点）
  - `OtelCollectorExportQueueFull` 单独响的情形：gateway 在而 agent 发不过去（比如挡住 agent 到 gateway 的 4317）
    - 2026-11-27 做了，单独响了（“4b 实验清单”B4 的第三步）
  - 3e 留下的（2026-11-24）：`DerivedDataCheckStalled` 没有真实触发过（要“核对停了”同时“订单库有写入”，e2e 里没有流量）；`recon-changes` 的从库目标没有造过不一致；有负载时三个常驻核对的开销、每天全量对账对线上的影响没有量
  - 只有单元测试的：超卖、闸门内存写满、Collector 导出失败、支付可用性的三档；`RateLimitFallingBack` 改成按比例之后没有真实触发过
  - **2026-12-03 盘点（只读查 Prometheus 12 天内的 `ALERTS`）**：
    - B5、B6 的实验中真实响过的：`OrderAdmitRateDropped`（改过的规则已下发，K5b、K8、K9、V5 都响了）、`DerivedDataCheckStalled`、`OrderGateMemoryFull`（T4）、`OtelCollectorExportFailing`（K2、V3，原因没有查）、支付可用性的三档（T5 的 4a 起）、`RateLimitFallingBack`（T3、K6c）。
    - **还剩三件**：①`InventoryOversellDetected` 从来没有响过；②`recon-changes` 的从库目标没有造过不一致；③有负载时三个常驻核对的开销、每天全量对账的影响没有量。
    - 顺带查到：12 天内一次都没有响过的还有 `CrossNodeLinksDown`、`NodeMemoryAvailableLow`、`NodeMemoryAvailableCritical`、`KubeAPIDown`（这四条是 K4、K3、K1 之后新写的，没有用原来的故障重验，这次不重验）、`AlertDeliveryStalled`、`ProbeNoData`、`RedisSentinelBelowQuorum`、`OtelGatewayDown`、`MySQLReplicaSQLThreadStopped`（后两条 11-22、11-23 响过，出了窗口）。
    - 11-23 靠改阈值响过、之后没有真实响过的：`CDCLaggingTooLong`、`PaidOrdersNotLanding`、`PaymentReplyOverdue`、`PaymentResultSlow`、`KafkaPartitionsOffline`、`OutboxRelaySlow`、`ServerDiskCritical`、`ReconDailySlow`、`MySQLBackupStale`、`ProbeIncomplete`、`ReconNotRunning`、`KafkaOperatorNotReconciling`、`DegradeSwitchLeftOff`
  - **三件的安排（2026-12-03）**：
    - **A1 超卖，做了（在 `oppenheimer-e2e` 里）。假设成立。**
      - 做法：`E2E_KEEP=1 make cluster-e2e` 起一套（库是 `e2e_*`）；另下发一份只含 `InventoryOversellDetected`、`InventoryGateDrift` 的规则副本（命名空间换成 `oppenheimer-e2e`、标签 `env: e2e`），先加静默 `env=e2e`（critical，不静默会发 Telegram）。在 e2e 的库存库里把一个 SKU 的 `available` 和 `stocked` 一起减小（只减 `available` 会撞 `chk_sku_stock_total`），闸门里的可售量不动，赶在闸门对账改回去之前经 e2e 的 gateway 下单。
      - e2e 的服务把 OTLP 发给测试 Job 里的接收端，不发给集群的 Collector：要先把 inventory 的导出地址改成 `otel-gateway.monitoring:4317`，否则 Prometheus 里没有序列。
      - 结果：账上剩 0、放行 2 单，`inventory_oversell_detected_total` 从无到有（值 1），规则副本 23 秒以内 firing；`InventoryGateDrift` 的副本也响了。
      - 和预想不同：闸门的核对在 e2e 里比 15 秒快得多（一次 2.4 秒后就改了闸门）；卡住的 SKU 两次都自己解开了（e2e 里 5 秒不付款就关单；长期运行那一套是 15 分钟，而且有一张付了款就解不开）。
      - 没有验：通知送没送到；长期运行那一套上的规则本身；付了款之后解不开的情形和照 runbook 修。[inventory-anomaly.md](../runbooks/inventory-anomaly.md) 按实际改了。
    - **A2 `recon-changes` 的从库目标：定了不做。** 做法要在和长期运行那一套共用的 `mysql-order-0-1` 上关 `super_read_only`、`sql_log_bin=0` 改一行。三个目标走的是同一段比较代码，只是连的库不同，另两个目标验过；为它动全局只读开关不值。
    - **A3 量常驻核对的开销：不专门发压，等下一次本来就要发压时顺带量。** 方案：570 请求/秒 30 分钟，前 15 分钟常驻核对照常、后 15 分钟缩到 0（两段都从压测第 5 分钟之后取，后半段开头留 2 分钟不算），比 `mysql-main`、两个订单库从库的 CPU 和查询数、下单和落库的延迟；`*CheckStalled` 三条事先加静默；中间手工起一次 `recon-daily` 的 Job 看全量对账的影响。

## 4b 实验清单

设计：[4b-experiments.md](../design/4b-experiments.md)（2026-11-24）：实验分六批（B0 到 B6）、每一批要备什么、一次实验从头到尾怎么做。场景的内容不在那里，在 `chaos/scenarios/`（主人不读；接手的 Agent 先读 `chaos/scenarios/NOTES.md`）。

**B1：把没有跑过的东西在 `oppenheimer-e2e` 里跑一遍（2026-11-24）。** 不发压，不碰长期运行的那一套。

- [x] 具体做法（2026-11-24 做了；结果在[设计 4b](../design/4b-experiments.md) 第 7 节）：
  1. `E2E_KEEP=1 make cluster-e2e` 起一套。
  2. `make chaos-blind POOL=1 DRY_RUN=1`；然后 `CHAOS_NS=oppenheimer-e2e` 真的盲测一次（`--skip-warmup`，`CHAOS_STEADY_SKIP="load slo"`）。
  3. 第一档场景 `s004` 到 `s008` 各注入、恢复一次（`NO_RECON=1`）。
  4. 杀 Pod 的三种写法各一次，看进程收到的信号和日志。
  5. Istio 故障注入的两条路（这次没有试成，挪到 B4 开始之前）。
  6. `recover` 的新编排用假的对账结果走一遍“不通过时拦注入、确认之后放行”。
- [x] 结果写回各场景的 `truth.md` 和设计 4b；过了的场景标成能盲测（2026-11-24：第一档 5 个标了；丢包、DNS 两个先不进池，第一次带负载由主会话带着做）
- [x] Istio 故障注入的两条路重试（B4 开始之前；上次探测请求被 gateway 的鉴权挡在 401）
  - 2026-11-27：另加一个同 host 的 VirtualService 不生效；改现有的 VirtualService 生效；EnvoyFilter 生效并且能只对一个下游。**定用 EnvoyFilter**（恢复就是按标签删对象，脚本现成支持）。
  - 故障注入的延迟不受路由 `timeout` 的管、中断不算下游的失败。表和理由见[设计 4b 第 9 节](../design/4b-experiments.md)。
- [ ] 闸门 Redis 的停顿和 order 的 300 毫秒时限挨得太近（a 做了，b 等下一次有数据再定）：（2026-11-27 查 20 次 `STOCK_GATE_UNAVAILABLE` 查出来的）
  - **查到的**：那 20 次全是下单时 Hold 撞到 `gateTimeout`（300 毫秒），集中在两个时刻、两个 order 副本同时，和 mutex、block 采样没有关系。
    - 第一个时刻（3 次）：主库 `redis-gate-0` 的 AOF 重写收尾有 384 毫秒主线程不处理命令。同一轮压测里另外五次是 190 到 295 毫秒，没有超；下午那一轮四次是 110 到 230 毫秒。
    - 第二个时刻（17 次，同时还有查订单读闸门、消费者认领的超时）：主库日志里没有任何记录，没有慢命令，`aof_delayed_fsync` 没有涨；所在的 `k3s-agent-1` 磁盘忙 71%、IO 压力约 20%，是常态。**原因没有定位**，猜是 AOF 的写被盘卡住了几百毫秒，指标的分辨率（30 秒）看不到。
  - **后果是对的**：20 个请求得到 503、带同一个幂等键可以重试，占用撤销或者留给回收任务，对账差异 0。占这一轮下单的约万分之一（20 / 22.6 万），在 SLO 的预算（千分之一）以内。
  - **可选的做法**：
    - a. 给 `redis-gate` 开 `latency-monitor-threshold 100`，只加观测、不改行为。
    - b. 把 `auto-aof-rewrite-min-size` 从 64 MB 调大（稳态下约 18 分钟重写一次，256 MB 约一个多小时一次），撞上的机会按比例少，代价是重启时重放的 AOF 更长。
    - c. 不动，接受万分之一。
    - 不建议把 300 毫秒调大：它是下单这一跳的预算，调大了闸门真坏的时候每个请求多等。
  - **a 做了（2026-11-27）**：`deploy/charts/redis-ha` 加了 `redis.latencyMonitorThresholdMs`（默认 100）；集群上两个闸门 Redis 用 `CONFIG SET` 设的，**没有 `helm upgrade`**（ConfigMap 一变 Redis 和 Sentinel 都会滚动重启，为一行观测配置让闸门切主不值得）。
    - **所以 helm 的 release 和仓库差这一行**：下一次跑 `scripts/cluster/middleware.sh redis` 时会带着它滚动重启闸门 Redis；在那之前某个 Pod 自己重启的话配置回到 0，要重新 `CONFIG SET`。
    - **怎么看**：`kubectl -n redis exec redis-gate-0 -c redis -- redis-cli latency latest`；`latency history <事件名>` 看时间序列。再出现成簇的 Hold 超时时先看这个，再定要不要做 b。
    - 这一项不勾：等下一次带负载的运行之后看一眼 `LATENCY LATEST`，写回这里。
    - 2026-11-27 B4 那一轮稳态：`redis-gate-0` 记到一次 `aof-write` 161 毫秒，没有 fork 一类的事件，和上面的猜测对得上（AOF 写被盘卡住，不是命令慢）。只有一个样本，b 不解决“写被卡住”，先不做；要对症是看主库所在节点的盘，等主人定。
- [x] `pkg/mysqlx` 的连接池指标加一个区分主库池和从库池的标签（2026-11-24 写故障点时发现的可观测缺口）
  - 2026-11-26：`mysqlx.Config.Role`（`primary`、`replica`、`archive`，不写是 `primary`，别的值报错），作为 `db.role` 属性加在数据库的 span、耗时指标和连接池指标上；`service.json` 大盘的四个连接池面板按它分开。上集群后 `db_sql_connection_max_open` 按 `db_role` 分成了主库、从库、冷库。
- [x] **（2026-11-27 核对：不改，这一条登记错了，见本项最后）** orderindex 的商家订单列表在索引库连不上时返回没有分类的错误（gRPC `INTERNAL`），没有熔断、没有降级（2026-11-26 带负载试跑时发现）：边车把它算成这个服务的失败，两个副本都被摘除，入口出 5xx，`IngressGateway5xxHigh`（critical）响
  - **核对结论**：按 `errx.Degraded` 的注释和设计 1d 的 6.16，“服务自己真的不行了（主库连不上、内部错误）才用 `UNAVAILABLE` 和 `INTERNAL`”。降级错误是给“还有别的功能是好的、不能因为一个依赖被整个摘掉”的情况用的（order 的闸门 Redis、冷库）。
  - 索引库是 orderindex 唯一的库、对外也只有这一个接口：库连不上就是整个不可用，被摘除没有连带损失，入口出 5xx、critical 告警响也是对的。order、inventory、payment 对各自的主库是同样的写法。
  - 改成降级错误只能得到带原因码和 `Retry-After` 的 503、库恢复后少等最多 5 秒的摘除期，不值得为它加熔断器和原因码。

**B3 的准备（2026-11-26）**

- [x] `f08` 数据竞争的故障点和场景 `s015`
- [x] 重启后还在的开关：chart 的 `startupOverrides`（环境变量 `STARTUP_OVERRIDES_FILE`）、`chaos-run.sh` 的 `persist`、`s014` 标上
- [x] 重新构建、滚动带故障代码的镜像（2026-11-26 做了）
  - `GO_TAGS=faults make deploy`，Deployment 多了一个可选的 Secret 卷和一个环境变量。开关全关，没有重启；改过的告警规则和大盘也下发了。
- [x] 在 `oppenheimer-e2e` 里试 `persist`（`s014`）和 `s015`（2026-11-26 做了；结果在 `chaos/scenarios/NOTES.md`“B3 在 e2e 里试出来的”）
  - 两个都按答案文件发生、都恢复了。`s014`：重启后开关还在（崩了三次以上），恢复后商家索引和订单库一致。
  - `s015`：造积压后对出 875 处差异（缺行 176、版本低 699、没有多出来的行），`-repair` 全部修好。
  - 第二轮把 `recon-changes` 临时装进 e2e 重做 `s015`：`lagging` 945、`mismatch` 0，和逐行对账的 945 处差异一条不差。
  - 固定步骤：`GO_TAGS=faults E2E_KEEP=1 make cluster-e2e`；`recon-check` 要显式指到 e2e（脚本默认对着 `oppenheimer`）。
- [x] 六个新开关（`s009` 到 `s014`）带负载各试一次、mutex 和 block 采样的开销：要稳态压测和阶梯压测
  - 做法：分两次，每次单独起一轮稳态压测（570 请求/秒），满 30 分钟后依次注入、对照答案看证据和症状、恢复、对账过了再下一个；不盲。`s014` 已在 e2e 带负载试过，不在长期运行的那一套上重做。
  - 第一次（2026-11-26）：四个场景（丢包、DNS 两个第一档，两个第二档）对账都没有差异。
    - 两个第一档的和答案对得上，标成能盲测（第一档的池 7 个）。
    - 第二档一个和答案一致、完全安静（没有告警、用户无感），定了进池，抽到时脚本打印一句“有人报了什么现象”（`scenario.yaml` 的可选字段 `report`，见 `chaos/README.md`）。
    - **另一个 29 分钟没有触发，触发概率估错了**。
    - 顺带发现：orderindex 索引库连不上时不降级（上面单独那一项）；`recover` 等稳态会被故障结束后才响的告警卡住；`wait-quiet` 在探针开着时等不到安静。内容在 `chaos/scenarios/NOTES.md`“带负载试跑，第一次”。
  - [x] 改那个没有触发的第二档场景的故障代码，重新带负载试
    - 2026-11-27：改了带 `faults` 标签的两个文件（本机模拟 8 次都在 11 分钟以内触发，中位不到 2 分钟）。上集群后约 1 分钟和 1 分半两个副本先后出事，现象和调用栈与答案一致；恢复后 181 秒回稳态，对账差异 0。标成能盲测（第二档的池 2 个）。
  - [x] 第二次：mutex、block 采样的阶梯对照，加第二档剩下的三个
    - 2026-11-27 做了（先把 `k3s-server` 的盘扩大：稳态压测下它的系统盘约每小时少 1 GB）。
    - 采样的对照（同样的 mixed 阶梯，关、开各一次，数见[设计 4b 第 8 节](../design/4b-experiments.md)）：吞吐不变，CPU 多 1.6% 到 2.8%，p99 的差别在一次运行的波动以内（每组只跑了一次）。**采样留着常开**（`DEBUG_MUTEX_FRACTION: "100"`、`DEBUG_BLOCK_RATE: "1ms"`，在五个服务的 values 里）。
    - `MALLOC_ARENA_MAX=4`：连接到 262 时常驻内存 +95 MiB（没有它时 +300 MiB），仍然不回落；吞吐和 p99 看不出受影响。
    - 第二档剩下的三个，对账差异都是 0：一个症状清楚，标成能盲测并带一句 `report`（第二档的池 3 个）；一个涨得太慢，30 分钟的盲测时限里看不出来（见下一项）；一个在稳态下基本没有症状，不进池（见下下项）。内容在 `NOTES.md`“带负载试跑，第二次”。
- [x] 盲测加“注入后先放一段时间再通知”（2026-11-27）：涨得慢的那一类在 30 分钟的时限里看不出来
  - `scenario.yaml` 的可选字段 `soak`（时长）：`chaos-blind` 照常密封、注入，终端只打印运行号、摘要和“到某个时刻再开始排查”，30 分钟从那个时刻算起。脚本只提示、不掐表、不拦人；`lint` 要求 `soak` 加 30 分钟不超过 `duration`（故障开关还不超过 `ttl`）。见 `chaos/README.md`、设计 4b 第 4 节。
  - 那个场景标了 `blind: yes`、`soak: 60m` 和一句 `report`。**第二档里标了 `blind: yes` 的现在 5 个**：`s001`、`s009`、`s011`、`s012`、`s013`（之前记的“3 个”漏数了一直标着 `yes` 的 `s001`）。
  - 验证只走了 `lint`、`DRY_RUN=1` 和桩，**没有对着集群跑过**。
  - **压测的时长**：第二档的盲测最长 2 小时 10 分（热身 30、放 60、排查 30、恢复 10），默认的 `CHAOS_STEADY_DURATION=2h` 不够，用 4h，20 个 SKU 每个备 4 万。脚本不检查压测还能跑多久。
  - 副作用：“先等一段时间”这一行本身就说明抽到的是慢的那一类（和 `report` 一样）。
- [x] 把稳态下没有症状的那个第二档场景和一种第一档的故障叠成一个场景（2026-11-27）
  - 脚本：`scenario.yaml` 的可选字段 `also: chaos-mesh`（只能配 `method: fault-switch`），清单在 `inject/mesh/`；注入先开开关再 apply，撤销先删对象再关开关；占位符 `__POD_IPS:<命名空间>:<标签选择器>__` 注入时换成 Pod 地址。见 `chaos/README.md`。
  - 场景 `s016`：`f03` 加 inventory 到 `redis-cache` 出方向 5 毫秒。
  - e2e 里两步都生效、撤得干净，`stock-cache` 的熔断器没有开。
  - 带负载（稳态满 31 分钟后注入，不盲）：查库存 p50 0.6 → 16 毫秒、p99 7 → 97 毫秒，立刻到位、不恶化，没有 5xx、没有告警，Reserve 不变；mutex 剖析的差值整个落在那把锁上。比推算的轻。182 秒回稳态，对账差异 0。
  - **标了 `blind: yes`，带一句 `report`**（完全安静）。两处教训（等间隔的发压量不出排队；20 个 SKU 比 3 个重）见 `chaos/scenarios/s016/truth.md`。原来单独的那个场景不进池。
  - 没有验、没有改：`persist: yes` 和 `also` 一起；`lint` 不查清单里的 `duration` 有没有超过场景的；Pod 地址是注入那一刻的快照。

**B4：服务之间（2026-11-27）。** 场景的内容在 `chaos/scenarios/NOTES.md`“B4”一节。

- [x] 场景文件（2026-11-27）：`s017` 到 `s021`。一个是 `istio` 方式的样例（EnvoyFilter，第二档：没有时长，不恢复就一直在），四个是 Chaos Mesh（第一档），对应“服务间调用注入延迟与错误”“下游变慢引发的级联故障”“网络分区：服务与数据库之间”
  - 脚本加了占位符 `__SVC_IP:<命名空间>:<Service 名>__`（换成 Service 的 ClusterIP）。
  - “服务到从库的分区”没有写：order 的读模式是 `primary`，那个场景基本没有症状。
- [x] 第一步，在 `oppenheimer-e2e` 里试（2026-11-27 做了）
  - 五个都注入生效、撤得干净，目标的 Pod 没有掉 Ready、没有重启；两处和答案不一样，答案文件改了。
  - 固定步骤：`E2E_KEEP=1 CHAOS_DELETE=0 make cluster-chaos`；用 `CHAOS_EXTRA_OVERLAY` 把 gateway、payment 降到 1 个副本才排得下；`CHAOS_NS=oppenheimer-e2e`、`NO_RECON=1`。
- [x] 第二步，带负载各试一次（2026-11-27 做了，稳态 570 请求/秒）
  - 做法：稳态满 30 分钟后依次注入，每个 10 到 20 分钟，不盲（其中三个恢复时带 `WAIT_RECON=1`）。
  - 五个恢复后对账差异都是 0，Pod 全程 Ready、没有重启。都标了 `blind: yes`（**第一档的池 11 个，第二档 7 个**）。数在各自的 `truth.md` 和 `NOTES.md`“B4 带负载”。
  - **“不雪崩”成立**：一个下游对所有调用方都等不到时，不依赖它的接口全程和基线一样，调用方的 goroutine 和内存没有涨。
  - **试出三处设计上的问题**（细节在 `NOTES.md`“B4 试出来的三个问题”，会剧透场景）：
    1. 边车的摘除在一种故障下圈不住坏的端点：约三成的请求一直失败到故障结束，摘除时间没有像 `deploy/cluster/mesh/` 的注释写的那样一次比一次长。
    2. 一处局部的依赖故障拖住了本来不该受影响的那一半下单（落库只剩不到一成）。
    3. 同一种故障在流量很低时会让一个服务被调用方整个摘掉（带负载时不会）。
  - 2026-11-28 定了三处都改：
    - [x] 第 1 处：`deploy/cluster/mesh/` 六处 `baseEjectionTime` 改成 30 秒，[ADR-0042](../adr/0042-longer-base-ejection-time.md)；`scripts/cluster/fault.sh` 场景 B 的恢复时限跟着放宽
    - [x] 第 1 处的验证：下发之后带负载重跑 `s018`，重跑 `make cluster-fault` 的场景 B、G
      - `s018`（2026-11-29）：经过 order 的接口失败约 10%（原来约 30%），每个调用方约 41 秒摘除一次（原来 15 秒），和估计一致。见 ADR-0042“上线之后量到的”。
      - B、G（2026-11-30，`FAULT_SCENARIOS="B G" make cluster-fault`）都 PASS。B：挂住后约 3 秒摘除生效，恢复 25.4 秒（时限 45 秒）。G 四轮：摘除生效 3.06 到 3.08 秒，SIGCONT 到第一个 200 是 26.8 到 27.6 秒。
    - [x] 第 3 处：order 的展示读加了按订单库的熔断器、800 毫秒的时限、降级原因码 `ORDER_SHARD_UNAVAILABLE`（`services/order/internal/service/shardread.go`，[ADR-0043](../adr/0043-shard-read-degrade.md)）。光改错误码不够：被边车截断的请求 order 自己数不到，必须抢在边车之前作答
    - [x] 第 1、3 处上线（2026-11-28）
    - [x] 第 3 处的验证（2026-11-30）
      - 带负载（`s023`）：坏库的查询是 503 `ORDER_SHARD_UNAVAILABLE`、好库正常、order 没有被摘除。
      - 低流量（e2e 里重跑 `s020`，每秒 4 个订单列表）：库 1 的用户 400 次全是 503（约 0.8 秒，熔断器打开时几毫秒），库 0 的 400 次全是 200，两个端点一直 healthy（改之前都被摘除、库 0 的用户拿到 `no healthy upstream`）。
      - “库 0 能下单成功”没有直接验到（下单到了 order，但 SKU 已卖光）。
    - [x] 第 2 处：[ADR-0044](../adr/0044-submit-partitions-follow-shards.md)：`order.submit` 的分区按 slot 定，一个分区只有一个库的订单。上线后带负载重跑 `s023` 验过，数见 B5 第三步
  - 流程上的：长窗口的 SLO 告警（要响半小时上下）会让 `recover` 等稳态超时、下一次注入被拒。`chaos-steady.sh` 的告警查询加了 `burn!~"medium|slow"`，只看快档。
- [x] 第三步，`OtelCollectorExportQueueFull` 单独响（2026-11-27 做了）
  - 做法：手工建一个 NetworkChaos，丢掉 `monitoring` 里 agent 到 `otel-gateway` ClusterIP 的包，`duration: 12m`。`chaos-run.sh` 按设计拒绝 `monitoring` 命名空间，所以不走脚本；要临时给它加 `chaos-mesh.org/inject=enabled` 注解。agent 只有日志一条管线，链路和指标不受影响。
  - 结果：三个 agent 的导出队列一分半钟占满；注入后 4 到 6 分钟告警响，**只有它响**（`OtelCollectorExportFailing`、`OtelGatewayDown` 没有）；撤掉后 2 分钟内排空。agent 的内存没有涨。日志丢没丢没有逐条核对。

**B5：中间件，第一、二档（2026-11-28）。** 场景的内容在 `chaos/scenarios/NOTES.md`“B5 的第一、二档”一节；第三档不在这一批。

- [x] 场景文件和脚本（2026-11-28）：`s022` 到 `s032`（MySQL 七个、Redis 两个、Kafka 两个），都是 `script` 方式
  - 共用函数在 `scripts/cluster/chaos-lib.sh`（在中间件的 Pod 里起后台任务、撤销），约定见 `chaos/README.md`。
  - 都不改业务表的数据和结构：七个只读或只加锁，一个在单独建的库里写（恢复时删库），三个改设置（恢复时改回，到时也自己改回）。
  - 没有做成场景的（缺索引和统计信息过期、闸门 Redis 内存写满、热 key、大量 key 同时过期、消息乱序）和理由见 `NOTES.md` 同一节。
  - 读代码核对：①inventory 在自己的库连不上时返回 `INTERNAL`、会被边车摘除，结论同 orderindex；②连接池预算够（mysql-main 合计约 260 到 300、上限 400；订单库每个实例约 100、上限 200；数没有逐个核对代码）。
- [x] 第一步，在 `oppenheimer-e2e` 里试能按名字隔离的六个（2026-11-28 做了）
  - 六个都注入生效、撤得干净，`kubectl exec` 起的后台任务在 exec 结束之后还活着。“到时自己结束”没有等满时长去验。一个在 e2e 里看不出东西（数据量太小）。
  - **脚本缺陷**：`chaos-lib.sh` 取服务的名字前缀时只看 Deployment 的 env，前缀其实在 ConfigMap 里，e2e 里拿到空值，有场景会碰到长期运行的那一套。已改。
  - e2e 里注入和恢复要带 `CHAOS_STEADY_SKIP="load"`，恢复加 `CHAOS_RECOVER_SETTLE=20`。
- [x] 第二步，隔离不了的五个，不带稳态压测在长期运行的那一套上各试一次（2026-11-28 做了）
  - 动的是实例一级的东西（从库复制、主库的提交和 binlog、实例连接上限、缓存 Redis 一个节点的主线程、Kafka 按客户端号的设置）。带 `SKIP_WARMUP=1`、`CHAOS_STEADY_SKIP="load"`，恢复带 `NO_RECON=1`。
  - 五个都注入生效、撤得干净；改设置的三个验了到时自己改回（试跑用 `CX_DURATION_OVERRIDE` 缩短时长）。
  - **出过一次事故**：有一个场景把自己和脚本都锁在了一个中间件外面，自动和手工撤销都失败，一条 critical 告警响了约 5 分钟（探针没有失败），把三个 `recon-*` 缩到 0 才撤回来。脚本改了、集群上重做通过。细节见 `NOTES.md`“B5 第二步”。
- [x] 第三步，带稳态压测十一个各做一次（2026-11-28 做了）
  - 做法：分两轮，每轮备 20 个 SKU、每个 4 万、`CHAOS_STEADY_DURATION=4h`，满 30 分钟后依次注入，每个 10 到 30 分钟，恢复（其中三个带 `WAIT_RECON=1`）、对账。其中一个让订单库 0 主从的 binlog 各多约 1.8 GB，做之前看盘，剩余不到 10 GB 不做。
  - 结果：十一个都做了，对账差异 0，没有重启。九个标了 `blind: yes`（第一档的池 17 个，第二档 10 个），两个没标（一个把一个中间件实例的内存推到上限的 99%，一个只做到一半时长）。两个让下单大面积失败（原估计三个），六个基本安静。表在 `NOTES.md`“B5 第三步”。
  - **试出来的问题和处理**（细节在 `NOTES.md`“2026-11-29：B5 之后的五件事”）：
    - ①订单库 0 从库的内存平时就在上限的 86%，一次大事务到 99% 而且不回落。MySQL 自己的账两台从库一样，多的 320 MB 是 glibc 分配器留着不还。两个订单库加了 `mallocArenaMax: "4"`（滚动时每个库的主库各不可写约 20 秒，`IngressGateway5xxHigh` 响了约一分钟）。
    - ②`MySQLConnectionsHigh` 在连接数真的顶到上限时不响（exporter 自己连不上，指标断了）。光改规则补不上：[ADR-0045](../adr/0045-app-account-connection-cap.md)，`app` 账号 `MAX_USER_CONNECTIONS = max_connections − 20`（订单库 180、`mysql-main` 380），chart 加了 `mysqld.reservedConnections`，之后三个 release 做了 `helm upgrade`。
    - ③`RateLimitFallingBack` 用这一批验不了：另做 `s033`（gateway 到缓存 Redis 六个节点丢包 12 分钟）。退回比例一分钟内到 1.0，注入后约 6 分钟响（改成按比例之后第一次真实触发）；限额变 2 倍，没有 5xx，到时自己恢复。标了 `blind: yes`。
    - ④闸门 Redis 的 `aof-write` 量到的 312、572 毫秒是从库 `redis-gate-1` 的；主库最大 192 毫秒，在 300 毫秒时限以内。AOF 不动。
    - ⑤没有“库存增量积压”的告警：加了 `InventoryStockPendingBacklog`。重跑 `s022` 验过：积压 10 分钟涨到 39280，注入后约 7 分半响（warning），没有 5xx，对账差异 0。
    - ⑥没有故障时出现过一次摘除（补进了 ADR-0042 的代价一节）。
  - **ADR-0044 的验证**（带负载重跑 `s023`：订单库 1 的一张表被元数据锁堵 10 分钟，会响 critical）：库 0 的受理和落库每秒 23 到 25（改之前 7 到 8、2 到 4），背压拒绝 0，积压只在库 1 的两个分区；恢复 306 秒，对账差异 0。B4 的第 2 处关了。
  - **支付结果、延迟关单的消费者也按库分区**（ADR-0044 最后一节），上线后重跑 `s023`：
    - 库 0 的支付结果、关单不受牵连；连接数停在 184，`MySQLDown` 没有响，`MySQLConnectionsHigh` 325 秒响（ADR-0045 的“验证”）。
    - **缺陷**：账号连接上限答的错误号是 1226 不是 1203，order 不认，库 1 的查询成了 `INTERNAL`，order 被 gateway 摘除，库 0 的受理掉到每秒 2 到 13，`ProbeFailing` 响了。`isServerRefusal` 加了 1226（`d41d053`，PR 22）。
    - 修复上线后再跑：order 没有被摘除，`MeshEndpointEjected`、`ProbeFailing` 没有响，库 0 的受理和落库每秒 17 到 19；恢复 901 秒，对账差异 0。
  - **顺带发现的缺陷**：cdc 启动读位点撞到 `NOT_LEADER_FOR_PARTITION` 直接退出（CI 的 e2e 失败过一次）；`CheckpointStore.Load` 加了对 Kafka 可重试错误的重试。
  - **`s023` 的“恢复 901 秒”不是系统变慢**：约 305 秒起流量、探针、五条 SLO 已全过，之后只剩 `ConsumerDeadLettered`（看 15 分钟增量，库 1 的延迟关单进死信直到撤故障才停）。`CHAOS_RECOVER_WAIT` 默认 900 压着线，改成 1200。
  - **`MALLOC_ARENA_MAX=4` 对“大事务回放之后内存不还”**（`s027`，订单库 0 主库的临时库里两轮 200 万行插入和删除）：**照样不还**。
    - 从库 1083 → 2063 MiB（上限的 81%，其中约 570 是缓冲池填满），主库 1600 → 1815（71%）；扣掉缓冲池从库约 +410（上次 +379），主库 +212（上次 +208），第二轮几乎不再涨。
    - 水位比上次低 500 到 600 MB，其中多少是它的作用分不开（Pod 才起来 3 个半小时，没有对照）。没有告警，业务没有症状，对账差异 0。`s027` 没有标 `blind`，表见 `s027/truth.md`。

**B5：中间件，第三档（登记，2026-11-30）**。按[设计 4b](../design/4b-experiments.md) 第 3 节：不盲，用带账本的压测（`make loadtest`，不是稳态压测），结束后 `load verify` 和逐行对账都过了才算。按从轻到重的顺序排。

- [x] **T1 Kafka 停一个 broker（带账本的压测下）**（2026-11-30）。2026-11-23 做过一次不带压测的（验告警，3c 第 18 项），这次同样的做法，换成带账本的压测
  - 做法：mixed 570 请求/秒 30 分钟，Strimzi operator 缩到 0、删 `kafka-dual-0` 的 Pod（卷保留），10 分 25 秒后 operator 放回 1。
  - 假设：副本 3、`min.insync.replicas` 2、`acks=all` 加幂等生产者，换主的几秒里有重试，之后照常，已受理的订单不丢不重。**这期间另一个 broker 再出事，写入就停**（不丢）。
  - 结果比假设还好：**102.6 万个请求一个都没有失败**，换主被客户端库的重试吸收了；受理每秒 41 到 46 前后一样，消费积压没有涨。
  - 告警：`KafkaBrokerMissing` 约 3 分钟响，`KafkaUnderReplicatedPartitions` 约 5 分半响（95 个分区），SLO 的没有响。恢复时目标（副本不足）先消，源晚约 5 分钟才消，没有漏出通知。
  - **副本追平只用了约 50 秒**（假设会比 30 秒长得多）。operator 回来 39 秒就把 Pod 建回来了，11-23 那次的 5 分钟没有重现（原因两次都没有查）。
  - 对账退出码 0，`load verify` PASS（账本 59414 单）。`wait-quiet` 超时退出 1，是常驻探针每秒 1 单的延迟关单造成的：**第三档的压测前先 `services.sh probe-stop`**。
  - 两个 broker 同时停（写入全停、KRaft 失去多数）没有做。
- [x] **T2 闸门 Redis 主节点不在，Sentinel 切换**（2026-11-30）
  - 做法：mixed 570 请求/秒 20 分钟，NetworkChaos 丢掉 `redis-gate-0` 发出的包 5 分钟；六个最热 SKU 的库存备成“切换后 2 到 12 秒卖完”。
  - 不用 PodChaos `pod-failure` 的原因：它正常停容器，Redis 收到 SIGTERM 会先等从库追平再退出，正好把要量的“没复制过去的写入”藏起来；网络不通更像节点失联。
  - **要验的是“库存不超卖”**。读代码得到的前提：闸门是放行的唯一依据，MySQL 不会在落库时把多放进来的订单挡住；加完为负只能报出来（`inventory.oversell.detected`）。所以丢掉的预扣**在快卖完的 SKU 上可以造成真的超卖**；库存多的 SKU 由 inventory 的闸门对账改回来。幂等键丢了由唯一键 `uk_orders_user_idem` 兜底。ADR-0028 写过“闸门那套 Redis 故障切换会丢最近的写入”。
  - 切换 6 到 9 秒完成；68.4 万个请求失败 216 个，全是 503 `STOCK_GATE_UNAVAILABLE`，集中在十几秒里。
  - **没有丢预扣，没有超卖**：`load verify` PASS，六个 SKU 闸门和 MySQL 逐个相等。40 个“结果未知”的预扣是发到旧主节点上的，对用户答的是 503，**丢的都是没有承诺出去的**。
  - 只能说“这种切法、这个流量下窗口小到没撞上”，不是“不会丢”：主节点进程被杀时已应答、还没发给从库的写入仍然可能丢，没有做。
  - 告警：`RedisDown`（critical）约 2 分半响，`SLOOrderCreateAvailabilityBurnMedium` 响了约一分半，快速燃烧没有响。不回切，主节点留在 `redis-gate-1`。
  - 备库存注意：`sku_stock` 有 `available + reserved + sold = stocked` 的约束，手工改库存要连 `stocked` 一起改。
- [x] **T3 Redis 整体不可用**（2026-11-30，一轮压测里三段），分两次：
  - 做法：mixed 570 请求/秒 25 分钟。依次：缓存集群六个节点不通 4 分钟（3a）；六个 Pod 一起强制删掉（验能不能自己组回集群）；闸门两个数据节点不通 5 分钟（3b，Sentinel 不动）。不通都用 NetworkChaos。
  - 3a 缓存集群六个节点都不在。假设成立：**请求一个都没有失败**，熔断降级读库，查询 p99 从 10 毫秒到 30 到 35 毫秒，限流退回进程内计数；`BreakerOpen`、`RedisDown` 约 2 分半响，通了一分钟内消。
  - 六个 Pod 一起删：集群 30 秒内回到 `cluster_state:ok`、16384 个槽，请求没有失败。**但试出一个缺陷**：`redis-cache-3` 节点表里主库的地址是新的，复制连的却还是旧 IP，那个分片实际没有从库，`cluster_state` 看不出来，只有 `RedisReplicaLinkDown` 指到它；15 分钟没有自愈。原因没有查到底，推测是启动脚本按域名改 `nodes.conf` 时，同时重建的主库域名还指着旧地址。
    - 修法（`deploy/charts/redis-cluster/templates/configmap.yaml`）：后台循环 `replica-watch.sh` 每 15 秒看一次，从库链路断超过 30 秒、且节点表里主库 IP 和 `master_host` 不一样就重新 `CLUSTER REPLICATE`（IP 一样说明主库真的不在，不动）；启动时别的节点的域名解析从试 1 次改成 3 次。
    - 上线后六个 Pod 一起删了四次，第二次复现了缺陷，约一分钟内被循环改过来。
    - 删完之后出现过两个主库落在同一个节点（`redis-cache-pairing.sh check` 报的，是否 T3 带出来的没有查），`CLUSTER FAILOVER` 后恢复三个主库分在三个节点。
  - 3b 闸门两个数据节点都不在。假设成立：下单 5 分钟全部 503 `STOCK_GATE_UNAVAILABLE`（共 9953 个，不落到 MySQL 同步扣减，设计 1d 明确放弃了那条路），查询不受影响，Sentinel 不切换，通了十几秒内下单恢复。
    - 告警：`BreakerOpen` 约 2 分半，`RedisDown`、`SLOOrderCreateAvailabilityBurnFast`（critical）约 3 分钟，`IngressGateway5xxHigh` 到恢复之后才响。
  - 全过：`wait-quiet`、对账、`load verify`（账本 39585 单），已受理的订单一张没丢。
- [x] **T4 闸门 Redis 内存写满**（2026-11-30，验 `RedisGateMemoryHigh`、`RedisGateMemoryCritical`、`OrderGateMemoryFull`）
  - 做法：mixed 570 请求/秒 22 分钟，往闸门主节点（`maxmemory` 768MB，`noeviction`）写带专门前缀的 1 MB 填充键，分 73%、83%、写满三档，最后按前缀 `UNLINK`。
  - `RedisGateMemoryHigh`（70%、5 分钟）约 5 分 50 秒响，`RedisGateMemoryCritical`（80%、2 分钟）约 2 分半响，这两档下单不受影响。
  - 写满后下单 10 秒内变成全部 503 `STOCK_GATE_UNAVAILABLE`（3 分半 6817 个），查询不受影响；`OrderGateMemoryFull` 约 35 秒响，下单可用性快速燃烧约 2 分半。
  - **写满之后减占用的操作也执行不了**：结清是会写的 Lua 脚本，Redis 内存超限时整个拒绝，不管它实际是腾内存的。闸门不会自己松动，**必须有人从外面腾出内存**。
  - 缺陷：闸门写不进去时，对账把在途的结清当成偏差来回修（`InventoryGateDrift` 响了），4 个 SKU 各少卖 1 件约 20 秒，方向是安全的。
    - 修法（`services/inventory/internal/reconcile/reconcile.go`，`98dd187`）：闸门调用失败后 30 秒内看到的偏差不计轮数，修正失败时不保留计数、不再记 drift；测试 `TestDeviationIgnoredWhileGateWasFailing`。记录时没有上线。
    - 代价：故障切换真丢了预扣时分不出来，修正晚 30 秒（多放的窗口从约 15 秒变成约 45 秒）。
  - AOF 重写成功，没有节点被 OOM 杀掉（容器上限 1 GiB 是登记时担心的风险）。删掉填充键约 25 秒后下单恢复；`wait-quiet`、对账、`load verify`（账本 36244 单）全过。
- [x] **T5 MySQL 主库宕机**（4a 2026-11-30、4b 2026-12-01），分两次：
  - **4a：主库的 Pod 被强制删掉、自己回来**（不切换）。mixed 570 请求/秒 20 分钟，先删订单库 0 的主库 `mysql-order-0-0`，6 分钟后删 `mysql-main-0`。
  - **4a 的结果**（68.4 万个请求，失败 9047 个）：
    - **两个主库被杀都没有丢已提交的数据**（主库每次提交都刷盘）：`wait-quiet`、对账、`load verify`（38467 单）全过。
    - 订单库 0：11 秒后 Ready，复制线程自己回来，影响约 25 秒（`ORDER_LANDING_UNAVAILABLE`、`ORDER_SHARD_UNAVAILABLE`），库 1 不受影响（ADR-0043、0044）。
    - `mysql-main`：12 秒后 Ready，**业务失败却持续约 50 秒**：inventory 返回 `INTERNAL`、被边车摘除 30 秒（ADR-0042 加长基础摘除时间的代价）。
    - 告警：`MySQLDown`（持续 2 分钟）两次都没响；`MeshEndpointEjected` 响；下单和支付可用性快速燃烧（critical）约 3 分钟后响。**一个 12 秒的重启烧出了快速燃烧**：50 秒全失败在 5 分钟窗口里就是 17%。
  - **改进：唯一的库连不上时返回降级错误、不被摘除**（[ADR-0047](../adr/0047-inventory-db-unavailable-is-degraded.md)），带负载强制删 `mysql-main` 重验：
    - 第一版（连接类错误和 1040、1053、1203、1226 答 `INVENTORY_UNAVAILABLE`）**没有用**：业务仍失败约 53 秒。只有头 4 秒是拒绝连接，之后连接池里的旧连接挂住，请求被调用方边车的路由超时截断，照样摘除。
    - 第二版（请求路径上访问库加时限和熔断器，时限比边车路由的超时短，有测试核对）：inventory 0 次摘除，失败从约 50 秒降到和库不在的时间差不多（12 到 20 秒），失败请求 8821 降到 3368。
    - payment、orderindex 照做（`pkg/mysqlx.Guard`，时限 2 秒，原因码 `PAYMENT_UNAVAILABLE`、`ORDER_INDEX_UNAVAILABLE`）：三个服务都 0 次摘除，失败请求 2628 个。
    - 疏漏：gateway 是旧镜像、不认新原因码，降级错误被答成 409 而不是 503；事后滚动了 gateway，没有再验。
  - 4b **主库长时间不在，照 [切换手册](../infra/mysql-switchover.md) 第二节手工切换**（此前从来没有演练过）。`mysql-order-1`：cordon 主库所在节点、强制删主库 Pod（卷钉在节点上，Pod 停在 Pending），等从库应用完、记下 `gtid_executed`、提升、改 `primaryOrdinal`；之后旧主库回来立刻设只读、比两边的 GTID。
  - 动手前读代码和只读核对发现的：
    - 手册第二节会卡住的两处：`middleware.sh mysql` 的 `rollout status` 在旧主库 Pending 时要等满 30 分钟（改成只对这一个 release 执行 `helm upgrade`）；`mysql:9.7.4` 镜像里**没有 `mysqlbinlog`**（用本机的经 `port-forward` 远程读）。
    - StatefulSet 是 `OrderedReady`：序号 0 不就绪期间序号 1 的 Pod 没了不会被重建，这期间别做会重启它的事。
    - 主库没了之后从库 IO 线程不是 ON、就绪探针失败，约 30 秒后这个分片读写都没有。
  - 做法：mixed 570 请求/秒 30 分钟，等 `MySQLDown` 响了才照手册走（模拟被告警叫来）。为了量丢什么，杀主库前在从库上 `STOP REPLICA IO_THREAD`，**人为制造约 2 秒的复制缺口**；多出来的事务补写。
  - **4b 的结果**（2026-12-01，102.6 万个请求，失败 1.11%）：
    - `MySQLDown` 2 分 22 秒响。检查、提升、`helm upgrade` 7 秒做完，下单约 20 秒后自己恢复，服务不重启、不用 `KILL`。**库 1 读写不可用约 3 分钟，其中 2 分半在等告警。**
    - 库 0 的用户不受影响，order 没有被摘除；cdc 没有重启、没有断。库 1 下单 503 `ORDER_LANDING_UNAVAILABLE`、读 503 `ORDER_SHARD_UNAVAILABLE`，另有 3478 个没有归类的 5xx。
    - 缺口是人为的，丢了 81 个事务；自然情况下丢几个没有量。
    - 旧主库回来没有一刻是“可写又就绪”：循环在 1 秒内设了只读，就绪探针（10 秒一次）没来得及放行。没人守着时这个窗口是开的。
    - **最大的收获：丢的事务不是一种东西，新主库也没有停在原地等。** 4 分钟后涉及 43 张订单：

      | 旧主库上 | 新主库上 | 张数 | 怎么来的 | 处理 |
      |---|---|---|---|---|
      | 待支付 | 没有这一行 | 35 | 落库事务丢了，消费位点已提交，没有人重做 | binlog 回放（70 个事务），成功 |
      | 创建中 | 待支付 | 3 | 位点没提交，Kafka 重投，新主库自己重新落库 | 跳过（回放会报 1062） |
      | 待支付 | 失败 `CREATE_TIMEOUT` | 2 | “创建中→待支付”丢了，新主库的超时扫描判失败 | 跳过（回放会报 1032） |
      | **已支付** | 待支付，随后**被超时关单** | 3 | 支付结果事务丢了，位点已提交；旧主库的 outbox 已把事件发出去 | **回放不了** |

    - binlog 回放的三个坑（当时手册都没写）：
      - **自增主键撞号**：带 outbox 插入的事务用的自增号，新主库提升后已经发给了别的事件，回放必然 1062。订单表用发号器的号，不撞。
      - **新主库不等人**：重投、超时扫描、到期关单都在往前走，隔得越久冲突越多。回放前逐张比两边状态（直接两边查），用 `--exclude-gtids` 排除冲突的，不加 `--force`（会把一个事务应用一半）。
      - **有冲突就不能把旧主库直接接成从库**（跳过的事务两边数据不一样），要删 PVC 重新 CLONE。
      - 另外，回放前先 `grep -v '^#'` 去掉 `mysqlbinlog` 的注释行（41 MB 剩 98 KB），否则传输超时、客户端挂住。
    - 重建旧主库：CLONE 7.5G 30 秒，80 秒内作为从库就绪。切回序号 0 用了 5 秒。
    - 对账和 `load verify` 都失败，报的正好是那 3 张已支付被关单的订单（用户付了钱、库存扣了、订单是“已关单”），别的没有。`PaymentTotalsMismatch` 在丢失后 5 分钟、关单之前就响了：系统发现了，但没有东西会自己修。另有 18 张主库不在头几秒受理、占用被回收的，不算违规。
    - 3 张订单手工修复：带状态和版本前置条件改成已支付，同一事务补 `payment_results`（不写 outbox，事件旧主库发过）；重跑对账差异 0、`load verify` PASS。
  - 由此定了三个改进项：
    - [x] **超时关单前查支付单**（[ADR-0049](../adr/0049-check-payment-before-closing.md)，`services/order/internal/service/closecheck.go`）
      - order 关单前调 payment 的 `GetPayment`：支付成功就补成已支付；没有支付单、失败、进行中照常关；payment 不可用时不关、稍后重试。order → payment 预算 3 秒。
      - 用户主动取消有同样的洞，一起补了：待支付订单取消前问 payment，最多等 1 秒，问不到答 503 `PAYMENT_UNAVAILABLE`。
      - **上线顺序要紧**：先下发网格的规则和授权，再滚动 order。部署脚本已改成滚动前先下发访问控制；把 order 从 `payment-callers` 里去掉再部署验过，新 Pod 0 次拒绝。
    - [x] **主从错开自增步长**（[ADR-0050](../adr/0050-staggered-auto-increment.md)，`files/autoinc.sh`）：`auto_increment_increment=2`、`offset=序号+1`，运行时 `SET PERSIST`，不换发号器。**只对新连接生效**，首次设置后要 `KILL` 掉 `app` 的连接。“回放带 outbox 的事务不再撞”没有机会验。
    - [x] **订单库开半同步复制**（[ADR-0048](../adr/0048-semi-sync-replication.md)）：`AFTER_SYNC`，从库 1 秒不应答退回异步并告警 `MySQLSemiSyncFellBack`。
  - **验证的结果**（2026-12-01，mixed 570 请求/秒 30 分钟，102.6 万个请求，失败 1.19%）：
    - 半同步的代价：受理 p99 不变，落库延迟中位数 91 到 166 毫秒、p99 475 到 628 毫秒。这个数比错了窗口，见下面两条。
    - 关单前查支付单成立：订单库 0 上 3 张已支付订单手工改回待支付，到期那一刻都变回已支付；`PaymentTotalsMismatch` 约 4 分半响、补回后自己消。
    - **杀主库不丢**：不制造缺口，再切一次（库 1 不可用约 3 分钟）。**旧主库回来多出来的事务是 0 个**，不用回放、不删 PVC，直接接成从库。`wait-quiet`、对账、`load verify`（55982 单）全过。
    - 顺带修了：`MySQLReplicaMetricsMissing` 把从库写死成 `-1`，切换后误报，改成按一组主从判断；新告警 `OrderPaymentAppliedBeforeClose`（warning，runbook 在 `payment-totals.md`）；MySQL 的 Pod 模板校验和改成只算 `server.cnf` 和 `run-mysqld.sh`。取消路径在集群上验过。
  - 三项追查：
    - **回放会悄悄盖掉状态**：cdc 报的 `row updated without bumping version` 是对的。一张订单在回放间隙被新主库超时扫描判失败，紧接着回放的“创建中→待支付”**没有报错，把失败盖成了待支付**。
      - 原因：表有主键时回放（复制线程和 `mysqlbinlog | mysql` 都是）只按主键找行，不核对前镜像的其他列；只有 1062、1032 才报错。“ROW 格式带完整前镜像，冲突不会悄悄盖掉”是错的，手册和 ADR-0050 改了。
    - 半同步那多出来的 75 毫秒大部分不是半同步的：MySQL 自己量的等确认是 0.9 到 1.6 毫秒，当初比的两段窗口错开了两三分钟。
  - **落库延迟为什么每一轮都越跑越高**（只用 Prometheus 已有的数据）：
    - 不是排队（投递和排队十几毫秒不变），是处理本身从 55 毫秒涨到 210 到 240，**慢在提交，不在语句**（语句一直 0.2 到 3 毫秒）。
    - 第 3 到 5 分钟：盘从快档掉到慢档，单次刷盘 2 到 3 毫秒变成 6 到 9.5。3b 查清过的现象（[第 2 轮的记录](../notes/3b-rounds/round-2-concurrency-and-consumers.md) 第 6 节）：消费级 NVMe 持续刷盘几分钟后耗时翻倍。
    - 第 15 分钟起：超时关单开始（每秒约 32 个），order 每秒提交从 73 涨到 97。之后是平的。
    - **比两段压测的延迟，窗口必须对齐到同一阶段，最好取第 18 分钟以后的稳态。**
  - **半同步对照**（mixed 570 请求/秒 40 分钟，20 分钟后每 5 分钟开关一次 `rpl_semi_sync_source_enabled`，数在 ADR-0048）：稳态下代价是**每次提交约 1 毫秒、落库延迟 2 到 4 毫秒（约 1%）**，小于段与段之间的波动。对账、`load verify` 全过。
  - 仍然没有查清的：`MySQLReplicaNotApplying`（旧主库只读、不复制时第一次真实响了）和 `DerivedDataCheckStalled` 没有细看。
- [x] **T6 MySQL 磁盘写满**（2026-11-30，在一个限了盘的临时实例上做）
  - 为什么不在长期运行的实例上做：卷是 local-path，不限大小，写满“盘”就是写满节点根分区，Kafka、Redis、kubelet 驱逐一起出事，那是 B6 的节点磁盘压力。
  - 做法（重做时照此）：chart `deploy/charts/mysql` 加默认关着的开关 `storage.tmpfs.sizeLimit`、`mysqld.extra`，数据目录放在 `medium: Memory` 的 `emptyDir` 上（写满报 ENOSPC；普通 `emptyDir` 的 `sizeLimit` 超了是驱逐 Pod）。在 `mysql` 命名空间起一主一从 `mysql-scratch`（盘 448Mi、内存上限 1024Mi），不接业务服务，循环插 1 MB 的行。空实例占盘约 140M、mysqld 约 470Mi 内存，写满时主库到 972Mi。盘满时重启在 tmpfs 上做不了。
  - **主库：立刻报错，不挂住、不退出**。插入报 1114，建表报 3675，读正常；`binlog_error_action=ABORT_SERVER` 没有触发，因为先失败的是 InnoDB 扩表空间。
  - **从库和假设不一样，更糟：不报错，静静地卡住**。IO 线程 `Waiting for disk space`、回放线程卡在 `waiting for handler commit`，**但 `performance_schema` 里两个线程都是 ON、错误号 0，Pod 一直 Ready**；`SHOW REPLICA STATUS` 也挂住。复制线程的两条告警都不会响，只有 `MySQLReplicaLagHigh` 和节点磁盘告警能发现。
  - **盘完全写满时 `PURGE BINARY LOGS` 自己也挂住**（要先写一个小记录文件）。办法：先 `rm` 一个旧 binlog 文件腾几 MB，挂着的 `PURGE` 在下次重试（最多 60 秒）走完；之后主库不重启就能写，从库约一分钟内自己续上。
  - 没有做的：盘满时重启、带业务负载、从库落后很多时先清主库 binlog（可能续不上）。
  - 改进项（记录时没有做）：`docs/runbooks/` 里没有“MySQL 盘满”的处置；复制告警看不到这种卡住。

**B6：集群和叠加（登记，2026-12-01）**。按[设计 4b](../design/4b-experiments.md) 第 3 节：都不盲，用带账本的压测，结束后 `wait-quiet`、对账、`load verify` 都过了才算；压测前 `services.sh probe-stop`。按从轻到重排。

登记时集群的样子（2026-12-01 看的），下面每一项的影响面都从这里来：

| 节点 | 上面有什么（只列出事时有后果的） |
|---|---|
| `k3s-server` | 控制面和 etcd（单成员）、CoreDNS（1 个副本）、Prometheus、Alertmanager、Loki、Tempo、诊断 Agent、镜像仓库、常驻探针、三个常驻核对、`kafka-dual-1`、`redis-cache-1`、`-3`、一个 Sentinel |
| `k3s-agent-1` | 订单库 0 的主库（节点号的租约在这个库上）、订单库 1 的从库、闸门 Redis 的从库、`kafka-dual-2`、`redis-cache-0`、`-5`、五个服务各一个副本、cdc（只有 1 个副本）、istiod（只有 1 个副本）、KEDA、MetalLB 的 controller、入口 Envoy 的一个副本 |
| `k3s-agent-2` | `mysql-main`（只有一个实例，没有从库）、订单库 1 的主库、订单库 0 的从库、闸门 Redis 的主库、`kafka-dual-0`、`redis-cache-2`、`-4`、五个服务各一个副本、入口 Envoy 的一个副本 |

- 卷全是 local-path，钉在节点上：节点不在，上面的有状态 Pod 换不了节点，只能等它回来或者切到另一个节点上的副本。
- 业务 Pod 不许上 `k3s-server`，容忍节点失联 300 秒（默认值）。CPU 的 requests：`k3s-agent-1` 77%、`k3s-agent-2` 81%，**一个工作节点不在时，另一个装不下它的业务 Pod**。
- 登记时 kubelet 只有硬驱逐线（可用内存 200Mi、根分区 5%），没有软驱逐（K3 之后改了）。五个服务都是 Burstable、没有 `priorityClassName`、内存 requests 只有 64 到 96Mi；中间件是 `middleware`（1000000）。
- 集群外没有东西盯着监控自己（有意不做的，3c）：`k3s-server` 不在时不会有任何通知。

- [x] **K1 控制面不可用**（2026-12-01）（清单里“控制面不可用时业务是否受影响”）
  - 做法：mixed 570 请求/秒 30 分钟，`k3s-server` 上 `systemctl stop k3s` 约 10 分钟再 `start`。
  - **数据面不依赖控制面，假设成立**：102.6 万个请求失败 6 个（一簇 503 `STOCK_GATE_UNAVAILABLE`，没有证据说和控制面有关），下单 p99 21.6 毫秒，受理速率不变。坏掉的是“变化”（摘端点、调度、CronJob、KEDA 和 operator、`kubectl`）。
  - 停 k3s 后 `crictl` 也连不上（containerd 是 k3s 的子进程），但容器都在：**容器靠的是 shim，不是 containerd，更不是 kubelet。**
  - 告警：`etcdInsufficientMembers`（critical）3 分 42 秒响；**`KubeAPIDown`、`KubeletDown`（`for: 15m`）只到 pending**，值班的人要从“etcd 成员不够”想到“控制面没了”。后来定了改短：关掉自带的、重写一条 `for: 3m`。恢复时反而多响三条短告警（`TargetDown`、`KafkaOperatorMetricsMissing`）。
  - 三个节点 20 秒内 Ready、业务和中间件没重启。**不成立的是“operator 只是报错”**：envoy-gateway 控制器、keda-operator 各重启 7 次，Strimzi operator 1 次（续不上 leader 租约就退出，controller-runtime 的默认做法）。由此也看到：**kubelet 连不上 apiserver 时照样按本地缓存的 Pod 规格重启容器。**
  - `wait-quiet`、对账、`load verify` 全过。没有看的：控制面不在时有 Pod 挂掉、停得更久。
- [x] **K2 时钟偏移**（2026-12-01）（清单里“时钟偏移（验证订单号生成）”）
  - 做法：mixed 570 请求/秒 30 分钟，Chaos Mesh TimeChaos 把一个 order 副本的墙上时钟往回拨 90 秒，10 分钟后撤（只对 Go 进程、只改 `CLOCK_REALTIME`）。注入的是没拿回收任务锁的那个副本。
  - 成立：**发号停了正好 90 秒**（`ErrClockMovedBackwards`），1420 个下单是 500；**边车一次都没有摘它**（它同时在正常答查询，凑不够连续 5 次），另一个副本帮不上。
  - 成立：撤的那一刻时钟往前跳，超过租约上界，135 个 503 `ORDER_LANDING_UNAVAILABLE`。
  - 成立但量小得多：回收任务按自己的时钟判断占用“超过 1 分钟”，偏的副本刚受理的订单一出生就够条件。**10 分钟收走 7 张**（估的是几百张），用户拿到过 202、之后查不到。偏差小于 1 分钟时一张都不丢。
  - `wait-quiet`、对账过；`load verify` PASS，第 15 条正好报出这 7 张（被回收是它允许的结局）。
  - 告警：`SLOOrderCreateAvailabilityBurnMedium` 响；`OtelCollectorExportFailing` 意外响了（猜是指标时间戳晚 90 秒被拒收，没有查）。**没有一条指向“时钟”。** 早 90 秒关单那一条没有单独量。
  - 改了三件：
    - 回拨和租约过期一样答降级 `ORDER_LANDING_UNAVAILABLE`（测试 `TestSubmitRejectedWhenClockMovedBackwards`）。
    - 占用存在多久按 Redis 的时钟算（[ADR-0052](../adr/0052-hold-age-on-redis-clock.md)，`stockgate.HoldsOlderThan`，测试 `TestHoldsOlderThanIgnoresCallerClocks`）。ADR 里写了没有解决的三处。
    - 节点时钟的告警另外查、补（见 [node-clock.md](../runbooks/node-clock.md)）。
  - 前两件记录时没有上线，没有在集群上用时钟偏移重验。
  - 查这类问题的日志要用 Loki：order 每个请求一行，`kubectl logs` 只留得住最近几分钟。
- [x] **K3 节点内存、磁盘压力触发驱逐**（2026-12-01 做了三轮）（清单里“节点磁盘、内存压力触发驱逐”）
  - 做法：稳态压测 570 请求/秒，在 `k3s-agent-1` 上起临时的“吃资源”Pod（清单放 `tmp/`，不进场景池）。分步：a. BestEffort 吃内存；b. 挂 `middleware` 优先级吃内存；c. `fallocate` 占磁盘到根分区剩余低于 5%。
  - 登记时的前提错了：五个服务空闲时只用 50 到 100Mi，和 requests 差不多，不是“几百 Mi”。
  - **第一轮（硬线 200Mi）：a 的假设不成立，节点被拖死约 6 分钟。**
    - kubelet 没有驱逐任何 Pod，内核 OOM 也没有杀进程。原因：“可用”的 7.9 GB 里真正空闲只有 0.4 GB，其余是页缓存；页缓存被挤到 1.0 GB 后整机卡在回收里（无 swap，负载 88），这时 kubelet 算的可用内存还有 1 GB 以上。**这条驱逐线不起作用：到不了线，节点先死。**
    - 业务：下单停约 6 分半（订单库 0 主库在这个节点上，节点号租约续不上，两个库的下单都被拒绝），压测 20 分钟失败比例 6.5%。实际是一次没有登记的、不断电的 K5。数据没有丢：`wait-quiet`、对账、`load verify`（27348 张全在库里）过。
    - 告警响了一串 critical，**没有一条说“节点内存不够”**（`KubeNodeNotReady` 的 `for` 是 15 分钟）。
    - 缺陷：13 条延迟关单消息进了死信，错误是连不上库。这是普通错误，按 ADR-0021 不该进死信；定了去掉 10 次上限（order 的 `main.go`）。
    - 教训：吃内存前先看 `MemFree` 和页缓存的构成，从一开始就慢慢涨，不要把 kubelet 报的“可用”当成能随便吃的量。
    - 之后定了：调驱逐线、加节点内存告警、重做。
  - **驱逐线第一次调整**（[ADR-0051](../adr/0051-kubelet-eviction-thresholds.md)）：三个节点硬线 `memory.available<1Gi`、软线 `<2Gi` 持续 90 秒。可分配内存每节点少 824Mi，`k3s-agent-2` 的内存 requests 到 97%。下发时发现 `k3s.sh` 写配置失败却报“变了”、带旧配置重启了三个节点；改成写临时文件再改名、失败就停（原来为什么失败没有复现）。
  - **第二轮（新线下重做）：a 成功，a2 又把节点拖死一次，b、c 没做。**
    - 做法：改用内存盘里写文件吃内存，Pod 自带两道保险。
    - a（每秒 4 MB）：节点打上 `MemoryPressure`，软驱逐掉吃内存的 Pod 自己，别的不动、业务无感。打上压力到驱逐 3 分半（可用内存在线上下晃，计时重来）。驱逐时 `MemAvailable` 1263 MB（kubelet 的数高约 0.4 GB）。
    - a2（每秒 13 MB）拖死节点，**量到了悬崖**：`MemAvailable` 约 1.0 GB、文件页约 0.9 GB、kubelet 可用内存约 1.4Gi 时不再应答。1263 MB 时还一切正常，不是慢慢变差。硬线 1Gi 在悬崖下面到不了，软线 90 秒太慢。
    - 保险为什么没起作用：`MemAvailable` 保险线设在悬崖下面；内存压力停顿在悬崖之前一直是 0；内存盘里的文件**进程死了也不放**，节点自己回不来。经虚拟机 guest agent 删掉文件才恢复。
    - 软线的副作用：节点带 `memory-pressure` 污点 5 分钟（`evictionPressureTransitionPeriod`），钉在这个节点上的有状态 Pod 调度不上，订单库 0 主库约 14 分钟不在。
    - **istiod 只有一个副本，它和业务 Pod 一起没了的时候业务 Pod 回不来**：注入 webhook 调不通，ReplicaSet 控制器退避，istiod 回来了也没马上重试，加注解触发同步才补齐。
    - 数据没有丢：三项检查都过；受理 58921 张、库里 58846 张，差的 75 张是占用被回收的（允许的结局，对用户是拿到过 202 的订单没了）。
  - **驱逐线第二次调整（最后的值，ADR-0051）**：软线 `memory.available<2500Mi` 持续 30 秒，离悬崖约 1.1 GB，挡得住每秒三十几 MB 以内的增长。硬线仍是 1Gi（再高 `k3s-agent-2` 装不下），实际只有软线在起作用。
    - 当时没有验，留到第三轮。重做的要求：吃内存用“进程持有、进程死了就放”，保险线定在 `MemAvailable` 1.5 GB 以上。
  - 第三轮（K3 剩下的两步和新软线的验证，2026-12-01，稳态压测 570 请求/秒，在 `k3s-agent-1` 上）
    - 吃内存改回进程持有（`stress-ng --vm`，进程一退出内存全部放掉），不用内存盘。
    - 三道保险：容器内存 `limits` 当硬上限（按起 Pod 时的 `MemAvailable` 减 1600 MB）；脚本在 `MemAvailable` 低于 1500 MB 或内存压力停顿到 10 时退出；宿主机上经 guest agent 杀进程的命令备着。
    - 因为设了 limits，它是 Burstable（requests 16Mi），排驱逐顺序时仍排第一。
  - 第三轮的结果：三步都做完，节点全程 Ready，没有业务 Pod 被动过，入口 5xx 是 0。K3 勾了。
    - **验新软线（2500Mi、30 秒）成功**：每秒 8 MB 增长时，驱逐吃内存 Pod 自己的那一刻节点 `MemAvailable` 是 2278 MB，离悬崖（1.0 GB）还有约 1.3 GB，内存压力停顿全程 0。
    - 和假设不一样：从过线到驱逐用了约 100 秒，不是 30 到 40 秒（kubelet 看到的数在线上下晃，回到线以上计时重来）。**每秒三十几 MB 以上的增长这条线还是挡不住**，要靠容器自己的 limits。
    - **`middleware` 优先级、压在软线以下的 Pod：比假设温和**。被驱逐的只有两种 DaemonSet：MetalLB 的 speaker（没有 requests，3 次）和 `otel-agent`（用 179Mi、requests 128Mi，5 次），47 秒后轮到吃内存的 Pod 自己。五个服务、cdc、入口 Envoy、所有中间件没有动。
    - 原因：业务 Pod 用量都在 requests 以下（order 70Mi 对 96Mi，gateway 41Mi 对 64Mi，边车 33Mi 上下）。业务的内存 requests 现在写得略高于实际用量，节点内存紧张时 kubelet 不会先动它们；该补的是 speaker 和 `otel-agent` 的 requests（speaker 被驱逐期间这个节点不宣告入口地址）。
    - **磁盘和假设一致**：到 85% kubelet 开始回收镜像（放出 1.9 GB，仍不够），`AgentDiskLow` 响；剩 6 GB 时 3 秒后 kubelet 驱逐了写盘的 Pod（`ephemeral-storage`，线是 5%），空间立刻回来，节点带 `DiskPressure` 5 分钟，MySQL、Kafka 没受影响。
    - 数据和业务：`wait-quiet`、对账、`load verify` 都过；39 分钟 134 万个请求失败 5 个。这一轮也是 order 新的节点号租约第一次带负载跑，账本核对通过。
- [x] **K4 节点之间网络分区**（2026-12-01 做了）（清单里“网络分区：节点之间”；服务和数据库之间的在 B4 做了）。
  - 做法：在 `k3s-agent-1` 上用 `iptables` 丢掉和 `k3s-agent-2`（192.168.50.42）之间的包 5 分钟（`INPUT -s … -j DROP`、`OUTPUT -d … -j DROP`），两个节点和 `k3s-server` 之间照常。Pod 之间走 flannel 的 VXLAN，外层是节点地址，丢节点的包就够。带账本的 mixed 570 请求/秒 30 分钟。
  - 安全措施：加规则之前先用 `systemd-run --on-active=330` 在节点上挂一个到时删规则的定时任务，ssh 断了也会恢复。
  - 注入前的假设（网络分区）：①入口一侧的 gateway 连对面节点的副本是包被丢、等到时限才失败，边车摘除对面端点 30 秒，失败一阵一阵；②两个 order 副本各坏一半，下单多半大面积失败；③两个订单库 1 秒后退回异步；④Sentinel 三个里两个看得见主库，不切换；⑤恢复后一分钟内追平，核对全过。
  - **结果（2026-12-01，分区 5 分钟）：比假设重得多，下单全停、约八成五的请求失败；撤掉后 30 秒内完全恢复；数据没有丢。**
    - 受理一直是 0；k6 每秒 570 个请求里约 480 个失败，到达 gateway 的只有约 160 个/秒，其余在入口就失败（`IngressRejectingRequests` 响；k6 整轮 5xx 12.7 万个）。三个节点全程 Ready，没有 Pod 重建，只有 cdc 因连不上 Kafka bootstrap 退出重启 4 次。
    - **下单全停的原因**：`k3s-agent-2` 上的 order 够不着订单库 0 的主库，节点号租约续不上、不能发号；`k3s-agent-1` 上的 order 够不着闸门 Redis 主库和订单库 1 主库。两个副本各缺一样必需的东西。原因码 `ORDER_LANDING_UNAVAILABLE` 1.1 万、`ORDER_SHARD_UNAVAILABLE` 约 1600 到 4000。
    - **读大面积且持续失败**（假设①的“一阵一阵”不成立）：入口是 `externalTrafficPolicy: Local`，只进一个节点上的 Envoy，它后面两个 gateway 有一个在对面，每个连接要等超时（边车摘除 26 次，放回又等超时）。**连得上但不通的端点比直接拒绝的难处理得多**，B4 见过同样的事。
    - ③④成立。没料到的是**缓存集群切了一次主**（Redis Cluster 多数主库投票把 `k3s-agent-1` 上的主库判下线，`RedisClusterUnhealthy` critical），之后两个主库都在一个节点上，`CLUSTER FAILOVER` 挪回。
    - 告警：`MySQLSemiSyncFellBack`、`MySQLReplicaIOThreadStopped`、`RedisReplicaLinkDown`、`OrderLandingBreakerOpen`、下单和支付可用性燃烧、`BreakerOpen`、`MeshEndpointEjected`。**没有一条告警说“两个节点之间不通”**，每条都指向一个受害者。
    - ⑤全过。受理 50226 张、订单库里 50207 张，差的 19 张是“受理了、没落库、占用被回收”，设计里允许。
  - **三个改进（2026-12-01 决定都做）**
    - a. **节点号租约按订单库各租一个**，[ADR-0053](../adr/0053-worker-id-lease-per-order-db.md)：每个订单库一张租约表、各管 16 个节点号，给哪个库的用户发号用哪个库上的；开关 `WORKER_LEASE_PER_DB` 默认关。
      - 上线分两步、顺序不能反（所有副本换完代码才开开关），否则新旧版本可能租到同一个号，发出重复订单号。
      - 改完后同样的分区下结局是一个副本能给库 1 的用户下单（约四分之一），闸门只有一个主库那一半没有动。
    - b. 入口“连得上但不通”的原因有三层（当时只查未改）：
      - 入口 Envoy 对 gateway 只配了并发上限和空闲超时，没有连接超时、请求超时、健康检查和摘除，连接超时是默认 10 秒。
      - 分到对面的一半请求各挂 10 秒，约 2850 个并发超过上限 1024，**入口熔断溢出，连能通的那一半也被拒**。
      - 网格 DestinationRule 有摘除但没配 `connectionPool.tcp.connectTimeout`，靠路由 3 秒超时截断，凑够 5 次要 15 秒，摘了又放回。
    - c. 加节点之间不通的告警（推断型：两类以上跨节点复制链路同时断而节点都 Ready）。
- [x] **K5 关一个工作节点**（2026-12-02 做了）（清单里“节点宕机（直接关虚拟机）”）。
  - 做法：`vm.sh poweroff k3s-agent-1`（`virsh destroy`，等于拔电源，盘留着；`destroy` 子命令会连盘删，别混用），15 分钟后 `vm.sh start`。带账本的 mixed 570 请求/秒 45 分钟，第 10 分钟断电。`MySQLDown` 响后 cordon 节点，照切换手册第二节把订单库 0 提升到 `mysql-order-0-1`，再 `semisync.sh apply`。
  - 先做 `k3s-agent-1`：`k3s-agent-2` 上有当时没有从库的 `mysql-main`，它不在时只能等；前者有东西可切。
  - 节点上有订单库 0 主库、订单库 1 从库（也是 cdc 读库 1 的源）、一个 Kafka broker、闸门从库、缓存的一主一从、五个服务各一个副本、cdc 唯一副本。
  - 假设要点：头一分钟失败比例一到五成；库 0 下单被拒、**库 1 照常下单**（租约已按库分开）；库 0 约 4 到 5 分钟恢复；半同步 1 秒后退回异步；旧主库多出的事务只会是没答复过的。
  - **结果：数据没有丢**。`wait-quiet`、对账（差异 0）、`load verify`（账本 70422 单）都过；受理未落库、占用被回收的 77 张（允许），库里有而账本没有的 25 张。153.9 万个请求失败 12386 个（0.8%）。
    - 时间：断电后 53 秒节点 NotReady，2 分 25 秒 `MySQLDown`，提升本身几秒。库 0 不可用约 3 分 10 秒，其中 2 分 25 秒在等告警。
    - ①头一分钟比估的轻：请求速率掉到约 208/秒持续约 20 秒，之后回到 570。
    - ③④成立：半同步退回异步；缓存集群约 10 秒后从库接手；闸门不受影响；`KafkaBrokerMissing` 响。
  - **②不成立，最要紧的发现：库 1 的用户没有照常下单，下单几乎全停约 2 分半（每秒 1 到 2 单）。** 租约按库分开是起作用的，坏在落库一侧：
    - 活着的 order 副本有一条落库消息断电时正在对旧主库执行 `COMMIT`，连接挂住（没有 RST），**约 150 秒后才报 `invalid connection`**，正是 Go 默认的 TCP keepalive（空闲 15 秒加 9 次每次 15 秒的探测）。`pkg/mysqlx` 只设了 5 秒建连超时，DSN 没有 `readTimeout`、`writeTimeout`；`pkg/kafkax` 调 handler 不加时限；`Tx.Commit` 不带 ctx。
    - 同一时间这个副本的 `order.submit` 分区丢了（组协调者在断电的 broker 上）。`kafkax` 的 `onLost` 要等在途 handler 返回才结束，**这个成员在 `COMMIT` 返回前入不了组**，四个分区（两个库的都在内）停了约 2 分 20 秒。没有卡住 handler 的另外两个组 4、5 秒就重新分到。
    - 落库停了，闸门未落库占用到上限，库 1 的用户被答 429 `BACKLOGGED`（1481 个）。恢复是因为 keepalive 放手，不是因为提升。
    - 可改方向（当时未改）：DSN 加读写超时；给 handler 时限或丢分区时取消它的 ctx（`COMMIT` 不看 ctx，光有这条不够）。这类“黑洞”只有断电、拔线、丢包才有，删 Pod 的实验（T5）量不出来。
  - **⑤成立，另有没想到的一件：单副本期间 65% 的请求被答 429。** gateway 按客户端地址的限流是每副本本地桶（默认每秒 200），只剩一个入口加一个 gateway 时 570 对 200，下单只有约 22 单/秒。
    - 这是压测只有一个源地址造成的，单副本这段的数不能当容量看。**以后做少副本的实验用 `LOADTEST=1` 部署**。
    - 替身（业务 Pod、cdc、istiod、KEDA）全部 Pending 到开机（`k3s-agent-2` 内存 requests 99%）；入口 Envoy 的替身落到 `k3s-server`，事后照 `ingress-placement.md` 删掉重建。
  - **⑥开机之后**
    - 旧主库多出来的事务是 **0 个**：半同步（ADR-0048）在真断电下一个事务没丢，直接接成从库，没删 PVC。做法是起一个循环守着，旧主库一能连上就设 `super_read_only`。
    - 订单库 1 的从库按手册一律重建（不逐次刷盘，断电后不可信），删 PVC、CLONE 约 2 分钟。
    - **cdc 续不上**（位点之后约 3.3 万个事务已被 purge），且**一条流水线启动失败整个 cdc 进程退出**，库 0 的索引同步也停了。没有重做约 986 万行的全量，而是**临时换源**到主库 `mysql-order-1-0`（binlog 是全的），10 秒内追平，再换回从库；对账差异 0。这是“CDC 换源”第一次真做。
    - `redis-gate-0` 的 AOF 尾部 95 个字节全是 0（同 2026-11-17），照 `redis-down.md` 挪开后重建；缓存和 Kafka 自己起来。缓存 `CLUSTER FAILOVER` 切回，订单库 0 照手册第一节切回序号 0。
  - **⑦告警**：`MeshEndpointEjected`、`MySQLSemiSyncFellBack`、`MySQLDown`、`OrderLandingBreakerOpen`、下单可用性快速燃烧、`RedisDown`、`KafkaBrokerMissing`，之后 `TargetDown`（约 11 分钟）、`CDCPipelineMissing`（约 15 分钟）。`CDCLagging` 没响（cdc 不在，指标也没了）。**没有一条直接说“一个节点没了”**（自带 `KubeNodeNotReady` 的 `for` 是 15 分钟，刚好没够着）。
  - 手册要改的点：
    - 第二节第 3 步的 `helm upgrade` 加 `--no-hooks`（建账号的 hook 要调度 Pod，节点内存紧时调度不上会超时）。
    - 第三节可以写上“临时换源”。
    - 节点断电先 cordon，uncordon 之前先决定从库 PVC 删不删。
    - `loadtest.sh recon -since` 要的是时长（如 `90m`），不是时间戳。
- [x] **K5b 关另一个工作节点**（2026-12-02 做了）。
  - 做法：同 K5，强制断电 `k3s-agent-2` 15 分钟。**最重的一次**：`mysql-main` 只有一个实例，它不在时下单和支付全停，只能等。
  - 节点上有 `mysql-main`（库存、支付、商家索引、冷库，仅有的一份）、订单库 1 主库、订单库 0 从库（cdc 读库 0 的源）、闸门主库、一个 broker、五个服务各一个副本、入口地址的 L2 通告。
  - 断电前的保险：手工触发一次 `mysql-main` 备份并等成功（1.0 GB，98 秒）；先上线 cdc 监督者（ADR-0055）和重写的 `KubeNodeNotReady`。
  - **结果：数据没有丢**。`wait-quiet`、对账（差异 0）、`load verify`（账本 58404 单，20 个 SKU 闸门数和 MySQL `available` 逐个相等）都过；受理未落库、占用被回收 270 张。153.7 万个请求失败 162094 个（10.5%），几乎都是这 16 分钟的 503。**下单停了 16 分钟**（节点不在 15 分钟加 `mysql-main` 起来 1 分钟）。
  - ①**入口地址漂移成立**：约 30 秒内漂到 `k3s-agent-1`（gateway 请求速率掉一半持续约 30 秒，是 30 秒窗口的速率，真实空档更短），之后回到 570。
  - ②成立：下单、支付、商家列表、查库存全部 503，没有服务需要重启，`mysql-main` 就绪后 17 秒下单自己恢复。
    - 查库存没靠缓存撑住（缓存有效期短），每秒约 100 个 503。
    - orderindex 在库不在时被驱逐重建，启动连不上库就退出，CrashLoopBackOff 退避 5 分钟。
  - ③闸门主库断电：Sentinel 提升 `redis-gate-0`，期间 390 个 `STOCK_GATE_UNAVAILABLE`，闸门数和 MySQL 相等。窗口太小，不算对“已应答、没复制”的严格考验。`redis-gate-1` 的 AOF 尾部又补零，照手册重建成从库。
  - ④订单库 1 提升 3 秒，旧主库多出 0 个事务。K5 那条卡 150 秒的 `COMMIT` 没有重现（分区没丢），什么也没证明。
  - ⑤**cdc 监督者（ADR-0055）成立**：`order-0` 源不在时监督者退避重试，Pod 不重启，`order-1` 照常；源重建后临时换源 15 秒追平。
  - ⑥⑦订单库 0 从库删 PVC、CLONE 约 100 秒；`mysql-main` 崩溃恢复不到 30 秒。inventory、orderindex、payment 的替身调度到了 `k3s-agent-1`，gateway、order 没有。
  - ⑧告警：K5 那一串加 `KubeNodeNotReady`（3 分 21 秒）、`MeshConcurrencyLimitOverflow`、`*CheckStalled`、`OrderAdmitRateDropped`（14 分 40 秒才响）。下单全停最早是 `OrderLandingBreakerOpen` 和快速燃烧报的（2 分半到 3 分钟）。
  - gateway、order 替身没调度上的原因：`Insufficient cpu`。余量约 1.7 核，含边车的 requests 是 gateway 1100m、order 950m、inventory 700m、payment 和 orderindex 各约 250m；三个小的先放进去后放不下大的。当时五个服务都没有 `priorityClassName`，最要紧的两个服务没有冗余。
  - **K5b 之后的维护**（2026-12-02）：[ADR-0057](../adr/0057-mysql-main-replica.md)。
    - `k3s-agent-1` 加到 15 GiB，`mysql-main` 变成一主一从、半同步。计划内的节点重启做法是先把订单库 0、闸门、缓存的主库挪走，做完挪回。量到的数在 ADR 最后一节。
    - 没有用断电重验“它所在节点不在时能切过去”（K8 做了）。
    - 同时删掉两个闸门实例卷里坏的 AOF，给 `cdc.pipeline.failures` 配告警 `CDCPipelineFailing`。
  - **K5b、K7 带出来的五件**（2026-12-02）
    - `mysql-main` 计划内切换演练：切过去、切回来各约 2 秒，服务自己跟到新主库，探针 120 次全成功（[ADR-0057](../adr/0057-mysql-main-replica.md)）。
    - 优先级（[ADR-0058](../adr/0058-deferrable-services-priority.md)）：payment、orderindex、cdc 调到 -100，不调高 gateway、order（入口 Envoy、istiod、KEDA 也是 0，会让它们能被抢占）。当时没有实际发生过抢占。
    - 告警调快：`OrderLandingBreakerOpen` 的 `for` 2 分钟改 30 秒，`BreakerOpen` 改 1 分钟，`OrderAdmitRateDropped` 改看 3 分钟速率、`for` 2 分钟（下单全停时约 4 分钟响）。
    - 库不通时查库存答旧数（[ADR-0059](../adr/0059-stale-stock-when-db-unavailable.md)）：最多旧 10 分钟，响应带 `stale: true`，降级开关 `stale_stock`。
    - 盲测池没加新场景：丢包场景已经有（`s021`），占位符和“目标要写 ClusterIP”的坑也记在 `chaos/scenarios/NOTES.md`。按租约分库后更新了 `s021`、`s020` 的答案说明，更新后的 `s021` 没有在 e2e 重跑。
- [x] **K7 验 ADR-0056：order 到订单库 0 主库的包全丢 3 分钟**（2026-12-02 做了）。
  - 第一步（不动业务流量）：用 `pkg/mysqlx/internal/blackhole` 在节点上对订单库 0 从库开连接，用 iptables 只丢该用户的包。经 `mysqlx` 的连接：黑洞前已在等结果的 **9.4 秒**报错（keepalive），黑洞后才发语句的 **11.4 秒**报错（`TCP_USER_TIMEOUT`）；驱动默认设置的对照 40 秒仍挂着。
  - 第二步做法：带账本的 mixed 570 请求/秒 20 分钟，第 8 分钟用 Chaos Mesh NetworkChaos 丢掉两个 order 副本发往订单库 0 主库的包 3 分钟（`externalTargets`，只动 order 出向，到点自己撤）。
  - **坑**：第一次注入没有任何效果（`AllInjected=True` 但无一个 5xx）：目标写的是 Pod 地址，而 order 连 Service 虚拟地址，DNAT 在节点上做。**对经 Service 访问的依赖丢包，`externalTargets` 要写 ClusterIP。**
  - 结果（第二次注入）：`wait-quiet`、对账、`load verify`（36723 单）都过，254 张受理未落库、占用被回收。
    - ①成立：库 0 用户查订单 2 秒内 503，租约过期后（注入后 25 秒）下单 503 `ORDER_LANDING_UNAVAILABLE`；库 1 用户全程照常，下单约 20 单/秒（平时 42 的一半）。
    - ②成立：库 0 相关错误 2 秒开始出现，注入时在途、不带时限的一次调用 **12.8 秒**被 keepalive 断掉，没有调用拖过 15 秒；消费组没丢分区。
    - ③④成立：没有 Pod 重启、边车没摘 order；撤掉后约 25 秒 5xx 归零。
    - ⑤告警比估的慢：`BreakerOpen` 2 分 11 秒、`OrderLandingBreakerOpen` 2 分 41 秒、下单快速燃烧 3 分 40 秒；`MySQLDown` 没响（对）。**一个库对一个服务不通，最早通知要 2 分多钟。**
  - 没有验到：丢分区时取消在途 handler 仍只有单元测试（这里 Kafka 是好的，造不出丢分区）。
- [x] **K8 再关一次 `k3s-agent-2`，验 K5b 之后改的东西**（2026-12-02 做了）。
  - 做法：同 K5b，断电 15 分钟；这次 `mysql-main` 有从库（在 `k3s-agent-1`），`MySQLDown` 响后 cordon，先提升 `mysql-main-1` 再提升 `mysql-order-1-1`。
  - 要验五样：`mysql-main` 故障切换、查库存答旧数（ADR-0059）、优先级抢占（ADR-0058，最担心 payment 仅有的副本被抢占）、调快的告警、ADR-0056。
  - 结果：`wait-quiet`、对账（差异 0）、`load verify`（账本 76878 单）都过。
  - **最要紧的发现：`order.submit` 的分区 0 从断电卡到节点回来，15 分钟。** 最老待处理消息年龄涨到 875 秒；受理未落库、占用被回收 **1955 张**（K5b 270 张）。
    - 现象：活着的 order 副本对同一张订单的 `INSERT` 重试 64 次，每次 `context deadline exceeded`（不是连不上）。分区 0 对应订单库 0，它的主库一直是好的。
    - 推断的原因（库里的锁现场没有留下）：断电的 order 副本在订单库 0 上有一个未提交事务插了这张订单的行。客户端断电不发 FIN，**MySQL 不知道它死了**（Linux 默认 keepalive 2 小时，`wait_timeout` 8 小时），行锁一直挂着。节点开机后旧连接复位、事务回滚，46 秒后落库。
    - 这是 ADR-0056 的镜像：那边是“客户端不知道服务端死了”，这里是“服务端不知道客户端死了”。
    - 后果：约四分之一订单照常受理但落不了库，一分钟后占用回收；熔断器按库算，库 0 另一个分区正常，没打开，受理没被挡住。用户拿到“已受理”之后订单消失。
    - 可改方向：a. MySQL 侧用 keepalive 十来秒发现死客户端（后来做了，ADR-0060）；b. 落库 handler 对长时间等锁要不要有出路；c. 熔断器只到库一级，受理看不到单个分区落不了库。
  - ①**`mysql-main` 故障切换成立**：`MySQLDown` 2 分 39 秒，**下单停了 3 分 23 秒**（K5b 16 分钟），服务没有重启。
    - `mysql-main` 旧主库多出 **5 个事务**（断电前约 0.3 秒写进 binlog、在等从库确认的支付单通知、预占、商家索引）。逐行比对：新主库提升后十几秒内已全部重做（消息重投、幂等），不需回放；删 PVC 重建成从库。这是手册第二节第 5 条（半同步下多出来的可直接放弃）第一次用上。
    - 订单库 1 旧主库多出 0 个。
  - ②查库存答旧数成立：答了约 1.54 万次，503 只有 232 个（集中在头一分钟）；K5b 是每秒约 100 个持续 15 分钟。
  - ③**优先级没有验到抢占**：只放下了 gateway 的替身，order、inventory 的 Pending，调度器结论 `Preemption is not helpful`（赶走三个低优先级也放不下）。节点余量只够多放一个 gateway，优先级只决定先放它。
  - ④告警：`OrderLandingBreakerOpen` 62 秒、`BreakerOpen` 92 秒、`KubeNodeNotReady` 3 分 23 秒、`OrderAdmitRateDropped` 3 分 38 秒（K5b 14 分 40 秒）、`CDCPipelineFailing` 5 分 30 秒（go-mysql 自己重连约 100 秒，之后凑 3 次失败再过 `for`）。
  - ⑤**ADR-0056 成立，这次真撞上了**：两条对已断电主库的 `COMMIT` 断电后 10.7 秒报 `invalid connection`（K5 151 秒）；丢掉的分区 15 秒后重新分到。
  - 其余：入口地址这次漂得慢，gateway 请求速率低了约 65 秒（K5b 约 30 秒）；订单库 0 从库重建、cdc 临时换源 17 秒追平；`OrderPaymentAppliedBeforeClose` 响过（关单前查到支付成功、补成已支付，ADR-0049），对账过。
  - **K8 之后**（2026-12-02）
    - **MySQL 调紧 TCP keepalive**（[ADR-0060](../adr/0060-mysql-server-side-keepalive.md)）：空闲 10 秒、每 3 秒探一次、3 次。三个 sysctl 在 Kubernetes 安全名单里，不用动 kubelet。用小工具 `idle-tx` 模式验证：改前 40 秒连接还在，改后约 15 秒被服务端清掉。
    - **入口地址漂得慢的原因不是地址**：两次断电地址都是 4 秒内漂到 `k3s-agent-1`。接手的 Envoy 约 55 秒里一直把一半请求发给已断电的 gateway 副本（访问日志全是 `UF`、连接超时），到节点 NotReady 才停。
      - 根因：`externalTrafficPolicy: Local` 下待命的 Envoy 没走过流量，Envoy 对这类上游每 60 秒才健康检查一次（`no_traffic_interval`）。时长取决于断电落在周期哪个位置，所以 K5b 15 到 30 秒、K8 约 60 秒。
      - 修法：补只看“连不上”的被动摘除（ADR-0054 的补充），K9 验。
    - **降 requests**（[ADR-0061](../adr/0061-requests-for-n-minus-one.md)）：业务服务、边车、入口 Envoy 的 CPU requests 乘约 0.65，MySQL 内存 requests 2560Mi → 2304Mi（limits 不变）。两节点 CPU requests 从 83%、81% 降到 66%、62%，内存从 91%、99% 降到 88%、91%。3b 的拐点没有重压。
- [x] **K9 第四次关节点（`k3s-agent-2`），验 K8 之后改的三样**（2026-12-02 做了）。
  - 做法：同 K8。
  - 假设：①gateway 请求量断电后 10 秒内回到正常（K8 约 60 秒）；②ADR-0060 让死连接 15 到 20 秒被清掉，没有分区长时间卡住，占用回收回到几百张；③ADR-0061 让五个服务的替身在 `k3s-agent-1` 全部调度上。
  - 结果：三条都成立。`wait-quiet`、对账（差异 0）、`load verify`（账本 79929 单）都过。k6 失败 17191 个（1.1%；K8 40568 个）。
    - ①入口：`UF` 只出现在两小段各约 2 秒（718 个、410 个，后者是 30 秒摘除期满放回试探），K8 是连续约 55 秒。**只看“连不上”的被动摘除对连接超时管用**（设计 1d 5.3 坑 3 说的是路由超时，不是这一类）。放回试探时每次（间隔逐次加长）会再丢约 2 秒的一半请求，直到端点被撤。
    - ②ADR-0060：`order.submit` 积压在切换完 30 秒内清零（切换时最大 166 秒），没有分区卡住；占用回收 **97 张**（K8 1955），`BACKLOGGED` 0 个（K8 3825）。
    - ③ADR-0061：五个服务替身 66 秒内全部跑起来（CPU requests 到 7045m）。入口 Envoy 替身如算的放不下，落到 `k3s-server`。没有抢占也不需要，**ADR-0058 的抢占一次都没发生过**。
    - 其余：`MySQLDown` 2 分 40 秒，下单停了 **3 分 17 秒**；查库存答旧数约 1.53 万次；两个旧主库多出来都是 0 个。`OrderLandingBreakerOpen` 93 秒、`KubeNodeNotReady` 3 分 17 秒、`OrderAdmitRateDropped` 3 分 40 秒、`CDCPipelineFailing` 5 分 32 秒。
  - 没有验到：单副本期间按地址限流的 429 照旧，下单约 22 单/秒，替身起来后回到 40；两个副本在同一节点的 8 分钟够不够用没有专门看。
- [x] **优先级换一种做法（ADR-0058 改写）**（2026-12-02 做了）。不是故障实验，六个服务各滚动一次，没有发压。
  - 为什么换：原来的 `service-deferrable`（-100）靠抢占腾位置，但 K8、K9 一次也没发生，起作用的只有排队先后；节点再紧时普通发布可能赶走单副本的 cdc。见 [ADR-0058](../adr/0058-deferrable-services-priority.md)。
  - 做法：改成 `service-order-path`（100，`preemptionPolicy: Never`），gateway、order、inventory 用它，payment、orderindex、cdc 回默认值。
  - 核对：Pod 优先级正确，五个服务两节点各一个副本，探针全部成功。
  - 没有验的：放不下时不抢占靠 Kubernetes 对 `Never` 的定义；排队先后要下一次“一个工作节点不在”才看得到。
- [x] **K6 叠加三种**（2026-12-02 三项都做了；清单里“综合”的三项，顺带是 B5 留下来的“热 key”）。脚本一次只支持一个进行中的运行，三个都手工做（不进场景池），不改脚本。用的都是单独做过的故障。
  - a. 秒杀期间切闸门 Redis 主节点（T2）：考超卖和热 key。b. 发布期间停一个 Kafka broker（T1）。c. 缓存集群整个不通（T3）同时删订单库 0 主库 Pod（T5 的 4a）。执行顺序改成 b、c、a。
  - a 的参数重定：原登记“4000 请求/秒、预扣比 T2 多两个数量级”不成立。[3b 第 4 轮](../notes/3b-rounds/round-4-mixed-and-flash-ladders.md)量到有货时每秒受理约 288 单（约比 T2 多一个数量级），500 次迭代/秒就打满入口。
  - **b 做法**：带账本的 mixed 570 请求/秒 30 分钟；依次滚动五个服务（`maxUnavailable: 0`），滚到一半把 Strimzi operator 缩到 0 并删 `kafka-dual-0`，broker 不在时再完整滚一遍，之后 operator 放回。
  - **b 结果**（102.6 万个请求，broker 不在 15 分 23 秒）
    - **叠加那一段零失败**：新 Pod 在两个 broker 时都正常就绪，gateway 和入口无 5xx，受理每秒 38 到 45；业务消费组积压最多几十条（`recon.cdc-orders` 到过 1928 条，没查原因）。
    - **broker 回来后 4 分钟有 22 个下单答 503 `ORDER_QUEUE_UNAVAILABLE`**：发生在控制器做周期性首选 leader 选举时（31 个分区挪回 broker 0），order 0.2 秒内记 19 条 `produce ... context canceled`。走了 `publishFailed`（撤销占用），`load verify` 里“库里有、账本没有”的 3 张是消息其实到了的。原因见下面第 ① 项。
    - **采样和 `increase()` 看不见这 22 个 503**：新 Pod 上的序列出生时已带数值。
    - **operator 放回后 5 分 23 秒 Pod 才建回来**（T1 39 秒），原因见下面第 ④ 项。
    - `KafkaBrokerMissing` 3 分钟响；`wait-quiet`、对账、`load verify`（59577 单）全过。
  - **c 做法**：带账本的 mixed 570 请求/秒 20 分钟；NetworkChaos 丢掉缓存集群六个节点发出的包 6 分钟，不通 2 分钟时强制删 `mysql-order-0-0`。订单库此时已是半同步（ADR-0048）、应用连库有 `TCP_USER_TIMEOUT`（ADR-0056）。`ORDER_READ_MODE` 默认 `primary`，展示读全走主库，没有从库可退。
  - **c 结果**（68.4 万个请求失败 1120 个）
    - 缓存不通头 2 分钟零失败，查订单 p99 从 10 到 38 毫秒。
    - 主库 12 秒后 Ready，影响约 25 到 30 秒，**和 T5 单做差不多，没有因叠加变重**；只落在库 0 用户，受理从 40 掉到 27/秒。“读失败比 T5 多”不成立（约 34 个/秒，T5 30 到 40）。
    - 主库回来时缓存还不通、读全落库上，**主库没被压住**：p99 33 到 38 毫秒，落库最老待处理最大 13 秒。缓存通后 p99 回到 10 毫秒。
    - 告警：`BreakerOpen` 80 秒、`RedisDown`、`RateLimitFallingBack`；`MySQLDown`、快速燃烧没响。
    - `wait-quiet`、对账、`load verify`（39475 单）全过。
    - 按 `increase()` 只数到约 525 个 5xx，k6 是 1120 个（同 b 的坑）。
    - 缓存恢复那一刻有两个分片换了主（不通 6 分钟后从库赢得选举；T3 不通 4 分钟没记到），请求未受影响，原因没查；`CLUSTER FAILOVER` 切回。
  - **a 改了做法**：不是卖到一半切，而是快卖完时切。闸门对账最快也要闸门恢复后 45 秒（`gateGrace` 30 秒加连续 3 轮每轮 5 秒），考超卖要让切换后十几秒卖完。
  - **a 做法**：秒杀脚本，一个 SKU 库存 3 万，300 次迭代/秒 8 分钟，gateway 临时 `LOADTEST=1`；`avail` 降到 3500 以下时 NetworkChaos 丢掉闸门主节点发出的包 5 分钟。假设丢几个预扣就超卖几件。
  - **a 结果**（36.1 万个请求）
    - **没有超卖**：受理恰好 30000 张，卖完时 `available 0、reserved 30000、sold 0`，`inventory.oversell.detected` 没动。Sentinel 6 秒换主，切断后 28 秒卖完，对账来不及改，窗口是真开着的。
    - 旧主节点比新主节点至少多扣 40 件，order 记了 311 条 `hold outcome unknown`、76 条 `abandon hold failed`，都答了 503，**已应答的预扣没有丢**。
    - 结论仍是“这种切法下没撞上”：丢的是主节点发出的包，应答发不出去时复制流也发不出去。主节点进程被杀（应答已到客户端、复制数据还在缓冲里）才是那个窗口，没有做。
    - 下单 503 `STOCK_GATE_UNAVAILABLE` 5224 个，约 17 秒的量，比 Sentinel 的 6 秒长，原因没查。
    - 有货时受理 296 单/秒，下单 p99 195 毫秒、查订单 95 毫秒；节点 CPU 87%、93%。
    - **发现（当时未查）**：有货的两分钟里 inventory 的 `apply pending` 一直超时，见下面第 ③ 项。
    - 热 key：闸门主节点 0.26 核、缓存最高 0.12 核，单个 hash 每秒约 300 次预扣远没到上限，先到顶的是节点 CPU 和落库；热点限流没动。
    - 告警：`RedisDown` 2 分 40 秒，`SLOOrderCreateAvailabilityBurnMedium` 响；快速燃烧、`BreakerOpen` 没到 firing。
    - `wait-quiet`、对账、`load verify` 全过；超时未付款订单关单后库存回到 30000。
  - **三项留下的四件**（2026-12-02 只查、未改代码和集群）
    - ③ **秒杀时 `apply pending` 超时：应用者的两条 SQL 在追着队尾跑，本机复现了（最要紧）。**
      - 集群上错误量跟着 `stock_pending` 写入速率走，不限于秒杀。秒杀时积压 4000 到 6200 行，一批 p99 4.8 到 4.97 秒（时限 5 秒）。取行的 `SELECT ... FOR UPDATE` 和 `DELETE` 的时间几乎全在等锁；`DELETE` 在集群上 `EXPLAIN` 是 `type=ALL`（统计信息 0 行）。
      - 根因一：`ORDER BY id LIMIT 1000 FOR UPDATE` 扫到队尾遇未提交插入就等，直到凑满 1000 行，耗时是 1000 除以写入速率（300 行/秒时 3.3 秒）；第二个应用者排队，耗时翻倍。
      - 根因二：`DELETE ... WHERE id IN (...)` 有时走全表扫描，被在途插入挡住且没有 `LIMIT`，写入不停就不结束。
      - 根因三：go-sql-driver 在 ctx 到期时只关连接，服务端语句还在跑、拿着锁，一次超时后连着超时。
      - 推断：集群上两种都有，没有抓现场锁等待。
      - 后果：`sku_stock` 落后几千行、十几秒；对外的数没错（读都加上未应用增量），但求和变慢、错误日志盖住真问题。
      - 探针里试过的改法：先不加锁读 `MAX(id)`，取行改成 `WHERE id <= ? ORDER BY id LIMIT ? FOR UPDATE`，两条语句都加 `/*+ INDEX(stock_pending PRIMARY) */`。600、1500 行/秒都跟得上，取行 p99 30 到 200 毫秒。
      - 只加上界不加提示不行（优化器仍全表扫描）；`DELETE ... FORCE INDEX` 在 9.7.4 上执行不了。`lockPendingOfSKU`（`WHERE sku_id = ? ... FOR UPDATE`，无 `LIMIT`）同类，改时一起看。
    - ① **broker 回来后的 22 个 503：下面的推断被 V1 推翻了；原因后来在 V4 查到了**（新 leader 逐个接手 31 个分区，见“再两项”的 V4）。
      - 查实：首选 leader 选举开始后发出的生产请求 2.4 到 3.6 秒才返回；gateway 到 order 的路由时限和 order 的 `submitTimeout` 都是 3 秒。franz-go v1.22.3：“不是 leader”触发非立即元数据刷新（要距上次满 `MetadataMinAge`，默认 5 秒）；一批里第一条记录的 ctx 取消，该分区缓冲记录全部失败（`failAllRecords`）。
      - 当时的推断：记录在缓冲里等元数据刷新，超过 3 秒的调用方放弃。没解释的：有几条 3.5 秒的 span 没标错。
      - 当时设想的修法：`kgo.MetadataMinAge` 设到 1 秒以下，要手工做首选 leader 选举改前改后各验一次。
    - ② **新错误序列的头一批在 `rate`、`increase` 里看不见，机制确定。**
      - 指标是 OTel 每 15 秒推累计值，序列第一个样本已带数，`rate` 只算增量。滚动后或错误第一次出现时头一个导出间隔在面板和告警里是 0；错误类表达式约 60 处，含下单 SLO 烧钱率。
      - 补法 A：Prometheus `--enable-feature=created-timestamp-zero-ingestion`。读 v3.13.5 源码，OTLP 路径会补零；但 OTel Go SDK v1.47.0 默认起始时间是进程启动时刻，只对新 Pod 有用，后来才首次出现的错误码要开 `OTEL_GO_X_PER_SERIES_START_TIMESTAMPS`。两个都是实验性，没试过。
      - 补法 B：启动时对每种结果 `Add(0)`；HTTP 直方图是埋点库产生的建不了，要另加计数器并让 SLO 改用。
      - 补法 C：接受盲区（最多漏 15 秒；更短且落在新序列上的一簇完全看不见）。实验里数失败用 k6 账本。
      - 当时建议先 C，A 值得在集群上试一次再定。
    - ④ **缩掉 operator 再删 Pod 时约 5 分钟才重建：Strimzi 信息器重同步周期，是注入方式的事。**
      - 查实（Strimzi 1.3.1 `StrimziPodSetController.java`）：三个信息器重同步周期 5 分钟；事件入队前要在 Kafka 信息器缓存里找到所属资源，找不到就丢；启动顺序 PodSet、Pod、Kafka。operator 不在时的删除事件不会重放。
      - 推断：初始事件早于 Kafka 缓存被丢，等首次重同步才发现。T1 那次 39 秒看不出为什么。
      - 结论：这种方式停 broker，恢复按“operator 回来后最多 5 分钟”算。真的故障里 operator 在，没有这个延迟。

**K6 之后的三项验证（2026-12-02）**

- [x] **V1 手工的首选 leader 选举，改前改后各一轮。**（2026-12-02，**假设被推翻：调 `MetadataMinAge` 没有用，改动已撤回**）
  - 做法：mixed 570 请求/秒、12 分钟一轮带账本。不停 broker，用 `kafka-reassign-partitions.sh` 轮转 `order.submit` 的副本顺序（不搬数据），再用 `kafka-leader-election.sh --election-type preferred` 挪 leader。一轮六回：前三回四个分区一起选，后三回错开 1 秒。第一轮用原来的镜像，第二轮 `MetadataMinAge` 调成 500 毫秒。
    - 命令行工具放在临时 Pod 里跑，不 `exec` 进 broker（内存上限 1536Mi，在里面起 JVM 可能挤爆它）。
  - 假设：改之前生产者收到“不是 leader”后刷新元数据要等够 5 秒，错开选的回合有几十个 503；改之后每回卡不超过 1 秒、没有 503。
  - 结果：改前改后都是**六回选举零失败**。发布 span 最长值改之前 0.52 到 2.36 秒，改之后 0.89 到 2.39 秒；错开选并不比一起选更糟。账是对的。
  - 结论：leader 变更时发布卡 1 秒上下（偶尔 2.4 秒），和客户端多久刷新一次元数据无关。
    - 当时推断是 broker 一侧拉取失败后要等 `replica.fetch.backoff.ms`（默认 1000 毫秒）才重试，没有验证；V4 查出这不是主要的。
    - K6b 的 22 个 503 这一项没有复现（V4 复现并查到了原因）。K6b 那一项里关于元数据等待的推断不成立。
  - `MetadataMinAge` 的改动撤回了（`7c375f3`）。
  - 没查到原因：第二轮在最后一回选举之后 50 秒有 6 个 503，order 读订单库超时、payment 写 `mysql-main` 超时发生在同一秒，像宿主机一级的停顿。
- [x] **V2 `ApplyPending` 在集群上的效果**（2026-12-02，借 V1 的两轮比，mixed 下每秒 40 行增量）
  - 假设：应用者一批的 p99 降到 100 毫秒以内，新的 `DELETE` 每删一行检查 1.00 行。
  - 结果：一批的耗时平均 209 降到 74 毫秒，p50 112 降到 71 毫秒，p99 1.40 秒降到 198 毫秒。**p99 没有到 100 毫秒以内**。
    - 剩下的是取行时等 id 不超过上界、还没提交的预占事务（提交要等刷盘和半同步，`SELECT` 平均 22 毫秒，其中 21.8 是等锁），这是“保持先后”的代价。
  - 新的 `DELETE` 平均 0.12 毫秒、不等锁，检查与删除行数之比 1.00（原来平均 19 毫秒、1.64）。秒杀那一档没有验。
- [x] **V3 Prometheus 的补 0 开关**（2026-12-02，**两个假设都成立**；不是故障注入，是改监控配置）
  - 做法：`kube-prometheus-stack.yaml` 的 `enableFeatures` 加 `created-timestamp-zero-ingestion`；给 gateway 加 `OTEL_GO_X_PER_SERIES_START_TIMESTAMPS=true`。
  - 新 Pod 的每条计数器序列最前面都有一个值为 0 的样本。
  - 晚出现的序列（Pod 起来 31 分钟后第一次出现的 401）也补了 0，`increase(...[5m])` 是 6.6（真实 6，多出来的是外推）；没开两个开关时是 0。
  - 没开 SDK 开关的服务，晚出现序列补的 0 在进程启动时刻，短窗口的 `rate` 仍看不见它（按代码推的，没有专门验）。
  - 两个都是实验性开关。Prometheus 那个还把抓取协议默认改成 protobuf 优先，目前没看到副作用。

**再两项（2026-12-02，看了 V1 到 V3 之后定的；同时定了：剩下的类别留给盲测、PR 27 等阶段 4 结束再合、所有服务都开按序列的起始时间）**

- [x] **V4 重做 K6b 里出 503 的那一段：broker 重启回来之后的首选 leader 选举。**（2026-12-02，**复现了，原因是两件事**）
  - 做法：mixed 570 请求/秒、32 分钟带账本，`MetadataMinAge` 是默认的 5 秒。删三次 `kafka-dual-0` 的 Pod（优雅删除，立刻重建），等控制器自己的首选 leader 选举（`leader.imbalance.check.interval.seconds` 是 300 秒）。
  - 假设：leader 挪回刚重启的 broker 时，要现建拉取线程和连接，卡得比 V1 久，超过 3 秒的那一回有 503。
  - 结果：删 Pod 那一刻发布最长卡 2.15、1.99、1.60 秒，没有失败。三次选举最长卡 2.50、3.27、约 15 秒，失败 0、约 28、约 145 个（k6 共 173 个）。“卡得更久、过 3 秒有 503”成立，**但假设的机制不是主要的**。账是对的。
  - 第一件（查实，K6b 那次也是）：**新 leader 一个一个地接手分区，排在后面的分区两三秒没有 leader。**
    - 另外两个 broker 立刻把 31 个分区转成 follower、不再收写入；broker 0 用单个线程（`metadata-loader-event-handler`）逐个转成 leader，每个分区隔 60 到 110 毫秒。
    - 四个分区里只有 `order.submit-2` 的首选 leader 是 broker 0，它排在第 31 个。四次的间隔是 2.9（K6b）、2.3、2.5、2.3 秒，加上生产者发现新 leader 的时间正好卡在 3 秒时限两边。
    - V1 里手工选举每个 broker 只接手一两个分区，所以只有 1 秒上下。每个分区那几十毫秒在做什么没有查。
  - 第二件（查实，新发现）：**以 `.svc` 结尾的名字在记录不存在时会解析成假地址。**
    - 根因：Strimzi 给 broker 的地址不带 `.cluster.local`。Pod 重启期间记录不在，按搜索域补全都查不到后原样去查，CoreDNS 转给上游（`forward . /etc/resolv.conf`），上游代理答了 `198.18.x.x`。
    - 第三次选举时 broker 2 的拉取线程还在连这个假地址，它还在 ISR 里，`acks=all` 的写入等它，所以卡了约 15 秒。JVM 和 CoreDNS 会把答案缓存 30 秒。
    - 影响面：指向 Service 的地址没有问题；指向单个 Pod 的（order 的 `mysql-order-0-1.mysql-order-0.mysql.svc` 等、Kafka 元数据里的 broker 地址）在那个 Pod 重启期间会解析成假地址。以前“删 Pod 后恢复偏慢”的实验有没有它的份，没有回头查。
    - 处理见下面“V4、V5 之后定的四条”。
  - `load verify` 里“库里有、账本里没有”的 46 张是答了 503、消息其实已经到了的。
- [x] **V5 `s028`（`mysql-main` 的 `max_connections` 在线调到 30）带负载做满 30 分钟。**（2026-12-02；此前 11-28 带负载只做过 10 分钟，`r20261128-164443-570e`）
  - 做法：mixed 570 请求/秒带账本，稳态 5 分钟后 `make chaos-inject SCENARIO=s028 SKIP_WARMUP=1`（到 30 分钟脚本自己改回 400），`CHAOS_STEADY_SKIP=probe`；之后 `chaos-recover WAIT_RECON=1`、对账、`load verify`。运行 `r20261202-135252-944e`。
  - 假设：前 10 分钟和上次一样；连接到期后建不出来，20 分钟以后大部分下单失败；没有超卖和对不上的账。
  - 下单受理：**前 25 分钟没有受影响**（每 5 分钟约 1.21 万单），503 逐渐变多（主要是商家订单列表）。**第 25 到 30 分钟掉了一半**（5948 单，另有约 4300 个被背压挡回、约 1400 个 `ORDER_LANDING_UNAVAILABLE`），两个订单库的落库熔断器都打开。
  - 悬崖的原因是**连接寿命**：压测开始时各池一起建的连接，30 分钟最长寿命同时到期、重建不出来。机制和假设一致，时刻取决于连接何时建的；连接年龄分散的系统会是逐渐变坏。
  - 连不上的错误比 1040 多（`Error 1040` 约 7900 条，`dial tcp ... i/o timeout` 约 1.6 万条）：`mysql-main-0` 的就绪探针自己也要一个连接，被摘出 Service，新连接连的是没有后端的 Service。故障还在时连接数掉到上限以下，Pod 又回到 Ready。
  - 和 11-28 不一样：那次 10 分钟时查库存约四成 503，这次查库存的 503 加 504 约 2500 个（51 万个里），不到 1%。没有查为什么。
  - 告警：`MySQLDown` 3 分钟内，`MeshEndpointEjected` 14:07，`IngressGateway5xxHigh` 14:12，`BreakerOpen` 14:19，停滞告警 14:17 起（注入 13:52:52）；`OrderAdmitRateDropped` 在受理掉下去 4 分多钟后才响。
  - 恢复：改回 400 后 1 分钟内 5xx 归零，积压两分钟内回到个位数，业务告警 6 分钟清完。
  - **账是对的**：对账无差异，受理 92359 张里落库 91815 张，544 张是“受理了、落库失败、占用已收回”。
  - 故障期间失败的每小时对账 Job 会让 `KubeJobFailed`、`ReconRunFailed` 一直响，`chaos-recover` 因此报 20 分钟没回到稳态。

**V4、V5 之后定的四条（2026-12-03）**

- **DNS 的假地址：在路由器的代理上改，不在 CoreDNS 里改。** R2S 上的 mihomo（不在仓库里，记在 `docs/infra/hardware.md`）：`dns.fake-ip-filter` 加 `+.svc`，再加 `nameserver-policy`：`'+.svc': rcode://name_error`（直接答“不存在”）。
  - [x] 2026-12-03 改了，验过：不存在的 `.svc` 名字是 NXDOMAIN，存在的解析到 Pod 地址，`ghcr.io` 照旧是 `198.18.x.x`。没有做删一次 broker Pod 的验证。
- **首选 leader 选举的两三秒不处理**，记成已知行为：broker 重启回来几分钟后约 20 到 30 个可重试的 503，客户端带幂等键重试。
- [x] **V6 连接的最长寿命加抖动**（2026-12-03，`pkg/mysqlx/lifetime.go`）。每条连接的寿命在 `ConnMaxLifetime` 的 0.75 到 1 倍之间取（默认 22.5 到 30 分钟）。
  - 做法：`database/sql` 的寿命只能按池设，所以在驱动的 `Connector` 外包一层记到期时刻，用 `driver.Validator`（`IsValid`）在连接放回池子时淘汰，调用方看不到错误。`SetConnMaxLifetime` 照旧当上限。
  - 管不到的：到期后一直没被用过的连接（由 `ConnMaxIdleTime` 5 分钟回收）；这样关掉的不计入 `MaxLifetimeClosed`。
  - 测试：`testing/synctest` 里 40 条一起建的连接分散换完；另有测试保证包装层没有漏掉驱动实现的接口（漏了会悄悄不抖动）。集群上的验证见 V8。
- [x] **V7 `mysql` 的就绪探针走管理端口**（2026-12-03 改了 chart 并上线；带故障的验证见 V8）。
  - 做法：`server.cnf` 加 `admin-address=127.0.0.1`（管理端口 33062，连接不计入 `max_connections`，要 `SERVICE_CONNECTION_ADMIN` 权限）；`probe.sh ready` 先走管理端口，连不上退回 3306。存活和启动探针没有动（`mysqladmin ping` 遇到 1040 返回 0）。
  - 为什么要退回：脚本在 ConfigMap 里很快同步进运行中的 Pod，而 `admin-address` 不是动态参数，要重启才有；不退回的话主库在重启前会掉 Ready。
  - 上线用 `scripts/cluster/middleware.sh`，StatefulSet 从序号大的开始滚动（先从库后主库），主从状态一致。
  - 顺带的好处：连接占满时人可以从 33062 进去。没有解决的：exporter 是另一个 Pod，连不了管理端口，连接顶满时 `MySQLConnectionsHigh` 仍看不见。
- [x] **V8 V6、V7 上线之后重做一次 V5**（2026-12-03 做）
  - 做法：和 V5 一样；先部署带 V6 的镜像（五个服务带 `GO_TAGS=faults`）和 V7 的 chart。实验期间暂停对账的两个 CronJob。运行 `r20261202-235044-0510`。
  - 假设：① `mysql-main-0` 全程不掉 Ready，连接错误基本都是 1040。② 受理不再整 30 分钟一步掉一半，从注入后约 17 分钟起逐渐下降，25 分钟降到和悬崖差不多。③ 恢复一样快，账是对的。
  - **① 成立**：全程 Ready；`Too many connections` 17956 条，`i/o timeout` 和 `connection refused` 0 条。
  - **② 一半成立：没有悬崖，但也没有一路降到 V5 的水平。**
    - 每 5 分钟受理 12118、12098、12219、12159、8124、11351（V5 最后一格 5948）。
    - 注入后约 20 分钟开始变坏（落在 22.5 到 30 分钟的抖动范围里），约 4 分钟在 14 到 35 单/秒之间，之后**故障还在**就回到约 40 单/秒。
  - 前 15 分钟 5xx 共 14 个（V5 同一段是 658、1821、1985）；30 分钟共约 5000 个，多数是商家订单列表，其次是发起支付（约 670 个）。
  - 为什么故障还在受理就回来了，没有查。未证实的解释：主库一直在 Service 里，有连接到期腾出名额别的池马上能建上。
  - V6 和 V7 一起上的，**分不出各占多少**：前 15 分钟几乎没有 5xx 应是 V7 的，后段不成悬崖两个都有份。
  - 告警：`MySQLDown` 2 分半，`BreakerOpen` 00:11:39 到 00:20:39，`IngressGateway5xxHigh` 00:18:35（注入 23:50:44）；`MeshEndpointEjected` 这次没有响。
  - **③ 成立**：改回 400 后 30 秒内 5xx 归零，`chaos-recover` 181 秒回到稳态；对账无差异，受理 93854 张里落库 93511 张，343 张是“受理了、落库失败、占用已收回”。

**4a 留下的四项，在这里做**（checkbox 仍在“4a 准备”里，做完回去勾）：

1. **第一次盲测**（勾“盲测脚本”）：`blind` 这条路没有真的跑过。先 `make chaos-blind POOL=1 DRY_RUN=1`，再在 `oppenheimer-e2e` 里真的跑一次（验“终端不打印内容”和抽取），然后才是主人的第一次盲测。场景要先补到一档里至少五六个。
2. **mutex、block 采样**（勾“pprof 工具”）：做“死锁”“锁竞争”之前打开（`deploy/cluster/services/<服务>.yaml` 的 `DEBUG_MUTEX_FRACTION: "100"`、`DEBUG_BLOCK_RATE: "1ms"`，会重启 Pod），打开前后各跑一次 3b 的 mixed 阶梯比吞吐和 p99。要动集群和发压，先登记。
3. **`mysql-main` 的 `MALLOC_ARENA_MAX=4`**：要连接数到 200 以上才看得出，上一条的 mixed 阶梯或者“连接泄漏”实验时一起看。
4. **3c、3e 留下的告警验证**：在对应的实验里顺带做（“4a 准备”最后一项列了是哪些）。

**4a 走通时留下的三件（2026-11-24 定）**。背景在[设计 4a](../design/4a-chaos-prep.md) 第 6 节“第 6 步”的问题 4、5、6。

1. **`s002` 不改注入方式，另加一个硬杀的场景。**
   - `s002` 留在池里当对照：对应滚动发布、节点排空、缩容，结论是“正常下线没有影响”。盲测里本来就该有“没出事”的场景。
   - [x] 改 `s002` 的 `truth.md`（2026-11-24）
   - **原来的前提不成立（2026-11-24 查到）**：`pod-kill` 的 `gracePeriod` 默认就是 0，所以 `s002` 上次是立刻删，不是“正常的 TERM”；“没有失败”的原因没有查清（[设计 4b](../design/4b-experiments.md) 第 1.2 节）。之后定了改成真的正常下线，清单写了 `gracePeriod: 45`（2026-11-24）。
   - [x] 新场景：进程突然没了，对应 OOM、节点掉电、进程崩溃。在途的请求会断，考的是边车的摘除和消费者的会话超时
     - 2026-11-24 写的是 `container-kill`（`pod-kill` 加 `gracePeriod: 0` 和 `s002` 是同一种）。B1 里试过：退出码 137、原地重启；带负载的表现还没有量。
2. **给 Agent 的问题默认不说有压测在跑；压测先跑够久再注入；带不带背景做成评测的变量。**
   - 理由：真实值班没有人告诉你流量正不正常，分辨背景和异常是要评测的能力。走通那次的误判一半是流程造成的（压测启动 13 分钟后就注入）。
   - [x] **流程**：稳态压测至少先跑 30 分钟再注入。一天里连着做几个实验时压测不停，只在换 SKU 时重启
     - `chaos-run.sh` 的 `blind`、`inject` 不满 `CHAOS_STEADY_MIN_AGE`（默认 1800 秒）就拒绝，`SKIP_WARMUP=1` 跳过并记进运行状态。2026-11-26 对着集群走过放行；“拒绝”那一支只在 e2e 和桩里走过。
   - 提问默认不带背景。
   - [ ] **阶段 6 评测**：同一个场景跑两遍，带和不带一句“系统有一条稳定的基线流量”，比结论差多少。差得多说明该给 Agent 一个“什么是正常”的来源（比如基线的记录规则），而不是在提问里塞一句话。已登记到 `docs/plan/phase-6-agent.md` 的“任务”
3. **有负载时逐行对账慢：不优化对账，改收尾的顺序。**
   - 理由：慢的大头是在还在写的数据上比商家索引，是这种比法固有的代价；对账是资金相关路径，为这点时间改它不值得。
   - [x] **改 `chaos-run.sh recover` 的编排**：三个常驻核对越过结束时刻、没有不一致就可以开始下一个实验；逐行对账放后台，不通过时醒目报出并拒绝下一次注入。只改编排，不碰对账代码
     - `recon-check.sh` 加 `--rows-only`；结果在运行目录的 `recon.txt`、`recon-rows.rc`；不通过或后台进程死了要 `make chaos-recon-ack RUN=<运行号>` 才能再注入；`make chaos-status` 查看；`WAIT_RECON=1` 和第三档在前台等。
     - 2026-11-26 带负载走过：181 秒回到稳态，逐行对账后台约 3 分钟。“不通过时拦注入”只用假结果走过（B1）。已知问题在[设计 4b](../design/4b-experiments.md) 第 1.4 节。
   - 第三档的实验（主库切换、broker 宕机）仍然等逐行对账过了再继续。

**Go 代码缺陷（常见生产故障，通过故障开关注入）**

2026-11-24：除“数据竞争”之外的七类，故障点和场景都写了（[设计 4b](../design/4b-experiments.md) 第 8 节）。新写的六个进了集群（开关全关），**还没有带负载试过**；下面的 checkbox 是“实验做了、复盘写了”才勾。panic 那一类要的 Secret 和清单、数据竞争那一类 2026-11-26 写了（见上面“B3 的准备”），当时都还没有上集群。

- [ ] goroutine 泄漏：阻塞在无人接收的 channel、未取消的 context、未关闭的 response body
- [ ] 内存泄漏：无上限的 map 或缓存、切片引用大数组、未停止的 ticker、全局变量持有
- [ ] 死锁：加锁顺序不一致、锁内调用会再次加锁的函数、channel 互相等待
- [ ] 锁竞争导致吞吐下降（不是死锁，但延迟飙升）
- [ ] CPU 飙高：死循环、正则回溯、大量小对象引发的 GC 压力
- [x] 数据竞争导致的偶发错误数据（`s015`，不盲，只在 e2e 里做，2026-11-26 两轮；[复盘](../postmortems/2026-11-26-s015-data-race.md)）
- [ ] 连接泄漏：数据库或 Redis 连接未归还，连接池耗尽
- [x] panic 未恢复导致 Pod 反复重启（`s014`，不盲，e2e 里带压测，2026-11-26 两轮；[复盘](../postmortems/2026-11-26-s014-unrecovered-panic.md)。长期运行的那一套上没有做过，三条预期的告警没有验）

排查工具要练到：pprof（goroutine、heap、mutex、block、cpu）、`go tool trace`、运行时指标、core dump 与 delve。

**应用层**

- [ ] 随机杀业务 Pod
- [ ] Pod CPU 打满、内存压力直到 OOM
- [ ] 服务间调用注入延迟与错误（验证超时、重试、熔断）
- [ ] 下游变慢引发的级联故障（验证不会雪崩）

**网络**

- [ ] 网络延迟、丢包
- [ ] 网络分区：服务与数据库之间、节点之间（节点之间的：B6 的 K4，2026-12-01 做了；服务与数据库之间的在 B4 试过、进了盲测的池，差盲测和复盘）
- [ ] DNS 故障

**MySQL**

- [x] 主库宕机，主从切换，验证数据不丢、不重（B5 第三档的 T5，2026-11-30 到 12-01；带出来的三个改进项和五个小项都落地并验过）
- [ ] 从库延迟拉大
- [ ] 慢查询：缺索引、索引失效（隐式类型转换、函数包裹列、最左前缀不满足）、深分页、统计信息过期导致选错索引
- [ ] 死锁：两个事务以相反顺序更新行、间隙锁冲突；读懂 `SHOW ENGINE INNODB STATUS` 的死锁日志
- [ ] 锁等待与长事务：未提交事务阻塞写入、元数据锁阻塞 DDL
- [ ] 连接池耗尽
- [x] 大事务造成主从延迟（`s027`，不盲，带负载两次：2026-11-28、11-30；[复盘](../postmortems/2026-11-30-s027-large-transaction.md)）
- [x] 磁盘写满（B5 第三档的 T6，2026-11-30，在限了盘的临时实例上；节点根分区那一种在 B6 的“节点磁盘压力”里）

排查工具要练到：慢查询日志、`EXPLAIN` 与 `EXPLAIN ANALYZE`、`performance_schema`、`sys` 库的锁等待视图。

**Redis**

- [x] 主节点宕机与故障转移，验证库存不超卖（B5 第三档的 T2，2026-11-30）
- [x] Redis 整体不可用，验证降级预案（B5 第三档的 T3，2026-11-30）
- [ ] 大 key：超大的 hash、list、zset 导致读写阻塞、删除卡顿、集群迁移失败；练习发现（`--bigkeys`、`MEMORY USAGE`）与拆分、`UNLINK` 渐进删除
- [ ] 热 key：单个 key 流量集中压垮一个分片；练习发现与本地缓存、key 拆分
- [ ] 慢命令阻塞：`KEYS`、大范围 `HGETALL`、复杂 Lua 脚本；读 slowlog
- [ ] 内存打满与淘汰策略触发、大量 key 同时过期

**Kafka**

- [x] broker 宕机，验证消息不丢（B5 第三档的 T1，2026-11-30）
- [ ] 消费者频繁重平衡、消费积压
- [ ] 消息重复投递、乱序

**集群**

- [x] 节点宕机（直接关虚拟机）（B6 的 K5、K5b、K8、K9，2026-12-02：`k3s-agent-1` 一次、`k3s-agent-2` 三次，各强制断电 15 分钟）
- [x] 节点磁盘、内存压力触发驱逐（B6 的 K3，2026-12-01，三轮）
- [x] 控制面不可用时业务是否受影响（B6 的 K1，2026-12-01）
- [x] 时钟偏移（验证订单号生成）（B6 的 K2，2026-12-01）

**综合**

- [x] 秒杀压测期间叠加故障（B6 的 K6a，2026-12-02：秒杀快卖完时切闸门 Redis 的主节点）
- [x] 发布期间叠加故障（B6 的 K6b，2026-12-02：滚动发布时停一个 Kafka broker）
- [x] 两个故障同时发生（B6 的 K6c，2026-12-02：缓存整个不通时删订单库 0 的主库 Pod）

## 验收标准

- 每个实验有完整复盘，改进项全部关闭或有明确结论。
- 所有实验后数据一致性检查通过（零超卖、对账无差异）；不通过的作为缺陷修复后重做。
- 盲测下，常见故障能在 15 分钟内定位。
- 形成一份故障速查手册：现象 → 可能原因 → 验证方法。
  - 2026-12-03 写了第一版：[runbooks/symptoms.md](../runbooks/symptoms.md)。只用了 T1 到 T6、K1 到 K9、V1 到 V8 的结果（两个子 Agent 按行号提炼、主会话写；没有读 `chaos/scenarios/`，主人盲测前可以读）。留给盲测的 24 类在它的最后一节列着、是空的，盲测复盘之后补，这一条到那时才算完

## 面试考点

B6 的 K1 到 K4 补的（2026-12-01）：控制面不在时什么还在转、什么停了（数据面靠各节点上已经下发的规则和配置；停的是“变化”：调度、端点更新、定时任务、扩缩容）；容器为什么不靠 kubelet、甚至不靠 containerd 活着（shim），工作节点的 kubelet 连不上 apiserver 时还能不能重启容器（能，按本地缓存的规格）；用 leader 选举的控制器续不上租约为什么选择退出进程；告警的 `for` 比故障短时“专门盯它的那条”不响，响的是旁边的。雪花号的时钟回拨怎么处理（等、拒绝、借用未来的时间）各自的代价，回拨期间这个实例对外该答什么；“本机时钟加租期”算上界的租约在时钟跳变时两头各出什么事；凡是拿一台机器写下的时间戳和另一台机器的时钟比的地方（这里是回收孤儿占用）都默认了时钟同步，偏差超过判据的宽限时会怎样、怎么改成不依赖别人的时钟。kubelet 的 `memory.available` 是怎么算的（容量减工作集，工作集里包括活跃的页缓存）、和 `MemAvailable`、`MemFree` 差在哪；**节点“可用”的内存几乎全是页缓存时，把它挤掉会先发生什么**（文件页反复换出读回，没有 swap 的机器卡在回收里；到不了 kubelet 的驱逐线，内核因为还回收得动也不触发 OOM），硬驱逐线、软驱逐线、`system-reserved` 各管什么，为什么默认的 100Mi、这里的 200Mi 对十几 GB 的节点太低；kubelet 驱逐的排序（超没超 requests、优先级、超出多少）和内核 OOM 的排序（`oom_score_adj` 由 QoS 和 requests 算出来）是两套；节点失联 5 分钟后控制面做了什么（给 Pod 打删除标记）、节点回来时有状态的 Pod 为什么是原地重建。节点之间分区而各自都够得着控制面时 Kubernetes 为什么什么都不做；“包被丢”和“连接被拒绝”对调用方的差别在这里又出现一次（入口后面一半端点不通，失败的远不止一半）；`externalTrafficPolicy: Local` 意味着什么；Redis Cluster 的故障判定（多数主库投票）和 Sentinel 的法定人数在同一次分区里为什么一个切了一个没切；两个副本各自缺一样必需的依赖时，冗余为什么等于零。

4a 装 Chaos Mesh 补的（[设计 4a](../design/4a-chaos-prep.md) 第 6 节“第 1 步”）：Chaos Mesh 的几类故障各自在哪一层动手（NetworkChaos 是目标 Pod 网络命名空间里的 tc/netem 和 iptables，所以延迟加在出方向、一来一回是两倍；StressChaos 是往目标容器的 cgroup 里放 stress-ng；IOChaos 是把卷换成一层 FUSE；TimeChaos 是 ptrace 进去改 vDSO 里取时间的函数，所以只对注入时已经在跑的进程、经过 vDSO 取时间的进程有效；DNSChaos 是把 Pod 的 DNS 指到它自己的 DNS 服务）；`chaos-daemon` 为什么要特权、生产里这意味着什么（它能进任何 Pod 的命名空间，装它等于多了一个能动所有业务的入口，要配命名空间过滤、RBAC、审计）；为什么默认谁都不能被注入（`enableFilterNamespace` 加注解）；冒烟为什么要先验“没开的时候不生效”；验证一类故障要量“生效、到时恢复、留下什么痕迹”三件事。

4a“Agent 看不到注入工具”补的（[设计 4a](../design/4a-chaos-prep.md) 第 6 节“第 5 步”）：Kubernetes 的 RBAC 为什么只有允许没有拒绝、想“除了某个命名空间都能读”时有哪几条路（逐个命名空间绑定、准入策略、分集群）各自的代价；权限的粒度到不了时在应用层拦，要说清楚它防的是谁（无意读到，还是存心绕过）；为什么“拒绝”本身是信息泄漏、返回要做成和不存在一样（和登录接口不区分“用户不存在”“密码错”是同一个道理）；按结果筛标签挡不住聚合查询，多租户的 Prometheus、Loki 是怎么做的（在查询进后端之前改写选择器强加租户标签，如 prom-label-proxy，或者干脆分租户存）。

4a 故障开关补的（[设计 4a](../design/4a-chaos-prep.md) 第 3.3 节和第 6 节、[ADR-0041](../adr/0041-two-fault-injection-paths.md)）：哪些故障从外面造不出来、只能预埋；Go 的构建标签怎么用（`//go:build` 写错了会被当成普通注释，文件就进了平时的构建）、怎么证明一段代码没有进二进制（`go tool nm`，以及这种检查为什么要“反过来确认一次”防止空转）；为什么不靠“常量为 false 的分支会被编译器删掉”；故障开关为什么必须自己会关（ttl）；带缓冲和不带缓冲的 channel 在“先返回、后台还在跑”这种写法里差在哪；shell 里 `pipefail` 加 `grep -q` 的 SIGPIPE 陷阱。

4b 补场景时补的（[设计 4b](../design/4b-experiments.md) 第 1.2 节；都还没有在集群上验证，B1 做完回来改）：Kubernetes 删 Pod 时宽限期是 0 意味着什么（对象立刻从 API 里消失，端点立刻撤掉，kubelet 再去杀容器）、为什么“立刻删”对调用方反而可能没有影响、它和“进程被 KILL”差在哪（前者端点先撤，后者端点还在、要靠探针或者边车的摘除发现）；优雅下线的几段时间怎么配（排空的延迟、停止的时限、`terminationGracePeriodSeconds`）；容器的 CPU 用量和进程自己报的 CPU 对不上说明什么（同一个 cgroup 里有别的进程）；没有 CPU limit 的容器被抢时按什么分（`cpu.weight`，来自 requests）；cgroup v2 下容器超过内存 limit 时杀的是一个进程还是一组（`memory.oom.group`）；丢包为什么表现成“p50 不变、p99 跳到 200 毫秒的台阶上”（TCP 重传的最小超时）而延迟表现成整体平移；DNS 故障为什么不是一下子出现的（连接池里已有的连接不用再解析，要等连接到期）、连接的寿命和空闲超时各自起什么作用；Istio 里同一个 host 写两个 VirtualService 会怎样。

4b 量采样开销、带负载试第二档时补的（[设计 4b](../design/4b-experiments.md) 第 8 节“2026-11-27”）：Go 的 mutex 剖析和 block 剖析各记的是什么（mutex 记在放锁一方的调用栈上、量的是别人等它的时间；block 记在等的一方，channel、`select`、锁都算）、采样率的两个参数是什么意思、常开的开销实测有多大；这两种剖析和 heap 的 `inuse` 一样是从进程启动起累计的，看“现在”要隔一段时间抓两次做差值；一把罩住 I/O 的全局锁什么时候才成为问题（占用率 = 到达速率 × 锁里的时间，低于一两成时延迟上看不出来，锁里的 I/O 一慢就翻脸）；内存泄漏为什么看容器内存看不出来、要看存活堆和两次 heap 剖析的差值；“每个请求里编译正则”这一类问题的特征（CPU 和分配速率涨、堆的目标不涨）；做前后对照的压测时怎么被上一轮留下的延迟任务骗到（15 分钟后到期的关单叠在下一轮上），为什么每一组只跑一次时只能说“没有超出波动的差别”；虚拟机的盘在线扩容的三层（宿主机上 qcow2 的虚拟大小、分区表、文件系统）各用什么命令、为什么要求要扩的分区是盘上最后一个。

混沌工程的原则；Go 的 goroutine 泄漏、内存泄漏、死锁的成因与 pprof 排查方法；GMP 调度与 GC 原理；MySQL 慢查询优化、索引失效场景、InnoDB 锁（行锁、间隙锁、临键锁）与死锁分析；Redis 大 key 与热 key 的发现和治理；MySQL 主从切换的数据安全（半同步、GTID）；Redis 故障转移期间的数据丢失窗口与脑裂；Kafka 的 ISR、acks、不丢消息的完整条件；CAP 在这些实验里的具体表现；线上故障排查的思路与真实案例（这一阶段的复盘就是案例）。

叠加场景试出来的（2026-11-27，数在 `chaos/scenarios/s016/truth.md`，主人盲测之前不读那个文件）：临界区里包了一次网络往返时吞吐上限是多少（1 / 锁里一次的时间）、为什么平时看不出来而依赖慢几毫秒就放大十倍；排队来自到达的随机性而不是平均速率（同样的平均速率，等间隔到达不排队，随机到达排队：压测工具的到达模型会不会把问题藏起来）；“依赖慢了 5 毫秒”为什么解释不了 p99 慢了 90 毫秒，怎么用链路上“服务端 span 开始到第一个子 span 之间的空白”和 mutex 剖析的差值分清“依赖慢”和“等锁”；累计的剖析为什么要做差值。测试里记并发峰值为什么不能“读到比自己小再 Store”（丢更新，后到的小值盖掉大值），原子变量上求最大值要用 CAS 循环。

Istio 故障注入试出来的（2026-11-27，[设计 4b 第 9 节](../design/4b-experiments.md)）：同一个 host 写两个 VirtualService 实测是先建的生效、后加的被忽略；Envoy 的 HTTP 过滤器链的顺序意味着什么（故障过滤器在 `router` 前面，所以注入的延迟不计入路由的超时，注入的中断不经过上游、不触发摘除）；所以“用 Istio 注入延迟来验超时和熔断”验到的是调用方进程自己的时限，不是网格的；改一个长期存在的对象再改回去和新建一个带标签的对象再删掉，哪种恢复更可靠。闸门 Redis 的 20 次超时查出来的：AOF 重写收尾时主线程会停几百毫秒（和 fork 的那一下是两回事）；客户端的时限和依赖的“正常的停顿”挨得太近时，表现是偶发的、成簇的、两个副本同时的超时；怎么从“两个调用方同时超时”推到“问题在被调用的一方”；指标 30 秒一个点看不到 400 毫秒的停顿，要靠日志的时间戳和 Redis 自己的延迟监控。

写 B4 的场景时碰到的（2026-11-27，都还没有在集群上验）：按地址过滤的网络故障该写 Service 的 ClusterIP 还是 Pod 的地址（包离开 Pod 时目的地址还是 ClusterIP，DNAT 在节点上由 kube-proxy 做；headless 的 Service 没有 ClusterIP，客户端直接连 Pod）；主动的健康检查和被动的摘除各自看的是什么（探针来自节点；摘除看的是调用方实际拿到的结果）；连接被拒绝和包被丢弃对客户端是两回事（前者立刻失败，后者要等到时限，时限没设好的地方就是挂住）；摘除时间为什么随次数加长、全部端点都被摘除时返回什么（恐慌阈值）。

写 B5 的场景时碰到的（2026-11-28，都还没有在集群上验）：`kubectl exec` 起的进程怎么才能在 exec 结束之后留下来（脱离标准输入输出、`nohup`），为什么故障注入不该挂在操作的人的终端上；容器里没有 `ps`、`kill` 不到进程时怎么让一个任务停下（停止文件、截止时刻、在数据库里 `KILL` 连接）；客户端超时断开之后，MySQL 里那条语句还在不在（等行锁、等元数据锁的线程不一定马上知道客户端走了，它持有的锁也就还在）；元数据锁的排队规则（一个排他的请求在等，后面的共享请求全部排在它后面：所以“对一张有长事务的表做 DDL”会让这张表整个不可用，而长事务本身什么都没挡）；可重复读下 `ORDER BY ... LIMIT ... FOR UPDATE` 扫到索引末尾时会锁住末尾之后的间隙、挡住插入；InnoDB 死锁时选哪一方回滚；延迟复制（`SOURCE_DELAY`）和“从库跟不上”在 `SHOW REPLICA STATUS` 上怎么分；`SET GLOBAL` 和 `SET PERSIST` 的区别、怎么查一个变量是谁在什么时候在线改的（`performance_schema.variables_info`）；`max_connections` 调小之后为什么不是立刻出事；Redis 单线程下一条慢命令挡住的是谁、集群里为什么只有一部分键受影响；读一个大 key 时内存花在哪几处（服务端的应答缓冲、客户端攒应答）；Kafka 的配额按什么维度算（客户端号、每个 broker 各算各的）、被限速的消费者自己看起来为什么一切正常；拿线上的消费者组名起一个命令行消费者会发生什么。

B4 的三处设计问题和 B5 在 e2e 里试出来的（2026-11-28）：连续失败计数的离群检测为什么圈不住“活着但慢”的实例（到时就放回、放回要再试够数；Envoy 的摘除倍数每个检查间隔减一，间隔比故障的周期短时摘除就没有记性）；基础摘除时间调长的代价是什么（误摘的后果按倍数放大，所以先要保证不该算服务失败的错误不是 5xx）；“依赖坏了”和“我坏了”在有熔断的调用链上为什么必须用不同的状态码，一个有多个分片的服务坏了一个分片算哪一种；为什么光改错误码不够（下游挂住时请求先被调用方的代理截断，被调用方看到的是“调用方取消”，它自己的熔断器数不到：每一层的时限必须比上一层短，才有机会作答）；低流量下的故障为什么比高流量下更容易触发摘除（没有成功的请求打断“连续”）；InnoDB 里等行锁的语句在客户端断开之后还会等多久（`innodb_lock_wait_timeout`，默认 50 秒）、等元数据锁的呢（`lock_wait_timeout`，默认一年），所以应用的超时比数据库的短时，被放弃的线程会在库里堆起来；死锁时 InnoDB 回滚哪一方（按事务的“重量”，改过的行数和持有的锁数，轻的回滚），为什么这次被回滚的是外来的事务；写运维脚本时“从 Deployment 的 env 里取配置”为什么会漏（`envFrom` 引用的 ConfigMap 不在 `env` 里）。

2026-11-30 三件事补的（[ADR-0044](../adr/0044-submit-partitions-follow-shards.md) 最后一节、[ADR-0045](../adr/0045-app-account-connection-cap.md)）：消息队列里的队头阻塞从哪来（分区内有序加原地重试）、有哪几种解法（按故障域分区、重试 topic、每个故障域一个 topic、丢弃加补偿）各自多出什么状态；为什么分区函数要选“不需要知道库数”的那个（发布方和消费方解耦，扩容不用同步改）；outbox 表里没有分区这一列时怎么指定分区（发送时由 key 现算，前提是纯函数）、和加一列比差在哪；滚动上线时新旧分区算法并存，什么样的 handler 才不怕乱序；隔离测试为什么要“反过来验一次”，以及为什么坏的消息必须排在好的前面才测得出来。MySQL 的连接上限有几层（全局的 `max_connections`、给 `CONNECTION_ADMIN` 多留的一个、账号的 `MAX_USER_CONNECTIONS`、全局的 `max_user_connections`、管理端口 `admin_address`）各自挡谁；1040、1203、1226 的区别（全局上限、全局变量 `max_user_connections`、账号自己的资源上限；2026-11-30 把后两个弄混，上线后保护反而失效：错误号要在库上真的撞一次再写进代码）；为什么监控和业务不能共用一个会被用光的池子（最需要指标的时候指标断了）；Helm 里给 Pod 模板加配置的校验和是为了什么、它的副作用（改一个只有 Job 用的脚本也会重启数据库）。glibc 的 arena 为什么让“释放了的内存不还给系统”、`MALLOC_ARENA_MAX` 换来什么代价、和 jemalloc/tcmalloc 比。

B5 第三档补的（2026-11-30，T1 和读 T2 的代码）：三副本、`min.insync.replicas=2`、`acks=all` 加幂等生产者时停一个 broker 为什么对用户完全不可见（换主期间的错误是可重试的，客户端库自己重试，幂等保证不重；再停一个就低于最小同步副本数，写入停住但不丢），`min.insync.replicas` 和副本数各管什么；带负载欠了十分钟的副本为什么几十秒就追平（追的是顺序读写的日志）。库存闸门放在异步复制的 Redis 上意味着什么：故障切换丢的是“最近的预扣”，在快卖完的 SKU 上就是超卖，MySQL 一侧只能事后发现；要不丢得换同步复制或者把闸门的权威放回数据库（代价是吞吐），或者接受并靠对账发现、靠预留一点库存缓冲。稳态检查里“告警都消了”和“系统恢复了”是两回事：看增量窗口的告警（`increase(...[15m])`）在故障结束后还要响满一个窗口。

T2 补的（2026-11-30）：主节点“网络不通”和“进程被杀”丢数据的窗口不一样：前者切断之后的写入客户端拿不到应答（结果未知，不算承诺），后者丢的是已经应答、还在主节点输出缓冲里的那几毫秒。调用方对“结果未知”的处理（当失败答给用户、留给回收任务清理）决定了切换丢的是不是“承诺过的”。`min-replicas-to-write`、`WAIT` 能缩小但不能消除这个窗口，各自的代价是什么。

T6 补的（2026-11-30）：MySQL 盘满时主库和从库的表现为什么不一样（前台的写入在 InnoDB 扩表空间时拿到 ENOSPC 直接报错；写 binlog、中继日志的线程是“等有人腾空间、60 秒重试一次”，不报错也不退出），`binlog_error_action=ABORT_SERVER` 管的是哪一种失败；为什么盘满之后 `PURGE BINARY LOGS` 也执行不了、应急时先删什么；“复制线程 Running: Yes”为什么不能当成复制健康的依据；local-path 这类不限大小的卷下，“一个实例的盘满了”等于“整个节点的盘满了”。

T3、T4 补的（2026-11-30）：缓存整个不可用时为什么请求不失败（缓存是可选依赖：时限短、熔断器打开之后直接读库，限流退回进程内）而闸门不可用时下单必须失败（它是放行的唯一依据，没有第二条扣减路径，ADR-0021）；Redis Cluster 全部节点同时重启、IP 全变之后靠什么重新认出彼此，`cluster_state:ok` 为什么不等于每个主节点都有活着的从库；`maxmemory` 加 `noeviction` 写满之后连“减少内存”的写命令和 Lua 脚本也被拒绝，所以写满是不会自愈的；对账“连续 N 轮相同才修”的假设（偏差稳定就是真的）在下游拒绝写入时不成立。

T5 补的（2026-12-01，手工切换）：异步复制下主库突然没了，丢的是“主库的 binlog 里有、从库的 IO 线程没收到”的事务，和从库应用得多慢无关（收到没应用的在中继日志里，提升前等它应用完，`GTID_SUBSET(received, executed)`）；`gtid_executed`、`GTID_SUBTRACT` 怎么精确地说出两边差哪几个事务。为什么“把丢的事务从旧主库的 binlog 里回放到新主库”听上去干净、做起来不是：自增主键在新主库上已经被别的行用了（1062），新主库在这几分钟里自己往前走了（Kafka 重投把订单重新落了库、超时扫描把半截的订单判成失败、到期关单），回放时哪些冲突会报错（主键已存在 1062、行不存在 1032）、哪些不会（行在而别的列变了的 UPDATE：有主键时只按主键找行，不核对前镜像，直接盖过去；这次真的盖了一张，靠 cdc 的版本号检查才发现），`mysql --force` 为什么不能用（会把一个事务应用一半）；回放时带着原来的 GTID，什么时候旧主库可以不重建直接接成从库（一个冲突都没有时），什么时候必须重建。同一批丢掉的事务按业务含义分成四种结局（没人重做的、被重投重做的、被超时判失败的、已支付被关单的），哪一种取决于消费位点提交了没有和 outbox 的事件发出去了没有；“支付成功、订单被超时关单”是怎么一步步出来的，哪些地方可以拦（关单前查支付单、半同步、对账之后的人工或自动补偿），各自的代价。人工切换的 RTO 主要花在哪（这次 3 分钟里 2 分半在等 `MySQLDown` 的 2 分钟，切换本身 7 秒）；旧主库回来时“可写、就绪探针放行、`-replica` 指着它”这个窗口为什么存在、怎么关（先隔离再让它回来，回来立刻只读）。StatefulSet 的 `OrderedReady` 在只剩一个副本时意味着什么。

T5 之后补的（2026-12-01，三个改进项）：半同步复制的 `AFTER_SYNC` 和 `AFTER_COMMIT` 差在哪（前者在引擎提交之前等确认，没确认的事务别的会话看不到，主库回来后不会有“别人读到过、从库却没有”的数据）；只有一个从库时为什么必须在“超时退回异步”和“从库一停主库就写不进”之间选，退回之后保证有什么洞；半同步的代价落在哪（每次提交等从库把中继日志写下来，这里量到落库中位数多 75 毫秒而受理不变）；开了半同步之后手工切换哪一步变简单了（旧主库多出来的只能是没答复过的，可以直接放弃）、哪一步没变（仍然要比 GTID）。主键冲突的老办法 `auto_increment_increment/offset` 为什么对“主库换人”也管用，全局变量为什么只对新连接生效。“关单前先向支付查单”为什么是支付系统的通用做法，补单为什么要复用处理支付结果的同一段幂等逻辑而不是另写一套，“问不到就不关”和可用性的取舍，新增一条服务间调用要动的五处（进程里的时限、边车的路由、并发和摘除、访问策略、上线顺序）。

K5 补的（2026-12-02，节点断电）：进程被杀和机器断电对调用方的区别（前者对面的内核会发 RST 或 FIN，连接立刻报错；后者什么都不发，连接是“黑洞”，只有超时能发现），所以每一层都要有自己的时限：建连超时、读写超时、TCP keepalive（Go 默认 15 秒空闲加 9 次探测，约 150 秒才放手）各管什么；`database/sql` 的 `Commit` 不带 ctx，go-sql-driver 的 `readTimeout`、`writeTimeout` 是唯一能截住它的东西。消费者组的再平衡为什么会被一个卡住的 handler 拖住（丢分区的回调要等在途的消息处理完才能重新入组），一个分区的依赖坏了怎么连累所有分区，和“按库拆分区”的隔离为什么在这里没有起作用。半同步 `AFTER_SYNC` 下主库断电后为什么可能一个多出来的事务都没有。本地盘的有状态 Pod 在节点失联后卡在 Terminating、替身调度不出来的原因，`cordon` 在“旧主库不能自己回来”里起的作用。CDC 的源丢了 binlog 时除了重做全量还有什么办法（按 GTID 临时换到 binlog 完整的实例上追平）。每个副本本地的限流桶为什么让“总限额”跟着副本数变。

K8 补的（2026-12-02，第三次节点断电）：半开连接的两个方向。客户端等一个死掉的服务端（ADR-0056：keepalive、`TCP_USER_TIMEOUT`），服务端等一个死掉的客户端：MySQL 不知道客户端断电了，它的连接、没提交的事务、行锁都留着，别的会话插同一个主键就一直等锁；`wait_timeout`、`innodb_lock_wait_timeout`、TCP keepalive 各管哪一段，为什么默认值下这把锁能挂几个小时；PostgreSQL 的 `idle_in_transaction_session_timeout` 解决的就是这类事，MySQL 社区版没有对应的开关。半同步下主库断电后“多出来的事务”是什么（写进了 binlog、还没等到确认、客户端没收到成功），为什么可以直接放弃、为什么新主库上往往已经被重投的消息重做了一遍，以及为什么旧主库这时只能重建。优先级和抢占的边界：抢占只在“赶走低优先级的之后放得下”时发生，容量不够时优先级只决定排队的先后。

K6 之后查那四件补的（2026-12-02）：队列表（写了就删）的统计信息为什么靠不住（行数常年接近 0，优化器对 `id IN (...)`、`id <= ?` 都可能选全表扫描），全表扫描配上加锁读（`FOR UPDATE`、`DELETE`）在 RC 下意味着什么（每一行先加锁再判断，不符合的才放开，所以会被不相干的在途插入挡住）；“按 id 顺序取一批加锁”的扫描为什么会追着队尾跑，上界和 `LIMIT` 各管什么；`SKIP LOCKED` 能解决什么、为什么这里没有用它（同一个订单的增量有先后）；优化器提示和 `FORCE INDEX` 的区别（`DELETE` 只支持前者）。客户端的超时为什么停不住服务端的语句（驱动只关连接，等锁的语句不读 socket），它拿着的锁什么时候放，`KILL QUERY`、`max_execution_time`（只管 `SELECT`）、`innodb_lock_wait_timeout` 各能截住哪一段。Kafka 客户端在 leader 换了之后要多久才知道（元数据刷新的最小间隔），幂等生产者为什么一条记录失败要连带同分区后面的一起失败。`rate`、`increase` 为什么看不见一条新序列的第一个值，累计型指标的“起始时间”是干什么用的，推送（OTLP）和拉取在这件事上有什么不同。控制器的“事件驱动加定期重同步”：事件丢了靠重同步兜底，所以最坏的恢复时间是重同步周期。

V4、V5 补的（2026-12-02）：① **Kafka 换 leader 时，写入不可用的时间不等于“选出新 leader 的时间”。** 控制器的选举是一瞬间的事，但每个 broker 各自应用这条元数据：旧 leader 立刻不收了，新 leader 要一个一个分区接手（单线程，这里每个约 70 毫秒）。一次挪 31 个分区，排在后面的就有两三秒没有 leader。首选 leader 选举（`auto.leader.rebalance.enable`）正是一次挪一大批的场合，而且发生在 broker 重启回来几分钟之后，那时人已经不盯着了。② **`acks=all` 等的是 ISR 里的每一个副本，不是多数。** 一个 follower 连不上新 leader（这里是解析到了假地址），它在被踢出 ISR 之前（`replica.lag.time.max.ms`，30 秒）所有写入都等它。③ **不带集群域名后缀的名字会漏到集群外面去解析。** `ndots:5` 让 `a.b.c.svc` 先按搜索域补全；补全的都查不到（Pod 正好不在）时再原样去查，CoreDNS 把它转给上游。上游要是什么都答（代理的假地址、运营商的劫持页），客户端就拿到一个错的地址并且缓存起来。④ **连接池的最长寿命会让一批连接同时到期。** 流量一起来时一起建的连接，过一个寿命之后一起换；数据库那时正好不让建新连接，就是一道悬崖。给寿命加抖动可以摊开。⑤ **就绪探针自己要占一个连接的话，连接耗尽会把数据库从 Service 里摘掉。** 症状从“1040”变成“连不上”，排查的人会往网络上想。 V6、V7 补的（2026-12-03）：⑥ **`database/sql` 的连接寿命只能按池设，要按连接抖动得在驱动这一层做。** `driver.Validator` 是给驱动说“这条连接别再用了”的口子，连接放回池子时才问，所以不会打断进行中的事务；包一层连接时要把驱动实现的可选接口全部转出去，漏一个不报错、只是悄悄换了行为。HikariCP 这类连接池默认就给寿命加抖动。⑦ **MySQL 给管理员留了两条进去的路。** `max_connections` 之外多留一个给有 `CONNECTION_ADMIN` 的账号（只有一个，被探针或别人占了就没了）；`admin_address` 开一个单独的端口，上面的连接不限数。探针、排查的人走后一条。⑧ **就绪探针问的是“该不该给它新流量”，不是“它有没有毛病”。** 连接满的数据库对已有的连接照常服务，摘掉它只是把“立刻被拒绝”换成“等到超时”。探针自己依赖被探的资源（这里是一个连接名额）时，资源耗尽会被探针放大成整个实例下线。
