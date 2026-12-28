# 阶段 3：可观测、压测基线、SLO 与告警

**目标**：系统的状态看得见、说得清；知道它正常时长什么样、极限在哪里；出问题时有告警。
**设备**：Ubuntu（集群）、Mac mini（压测发起）
**开工前**：请主人打开 Mac mini。

## 3a 可观测三件套

- [x] kube-prometheus-stack：Prometheus、Grafana、Alertmanager、node-exporter、kube-state-metrics（设计文档 [3a-observability.md](../design/3a-observability.md)、ADR-0030）
- [x] OpenTelemetry Collector：服务统一用 OTLP 上报，由 Collector 分发指标、日志、链路（见 ADR-0004）
- [x] Collector 的部署形态（DaemonSet 还是 Deployment）、批处理、采样、内存限制，以及对 Collector 自身的监控
- [x] 业务服务指标接入 Prometheus，按 RED 方法整理：请求量、错误率、延迟
- [x] 中间件 exporter：MySQL、Redis、Kafka（含消费延迟）
- [x] 日志：结构化日志（JSON，带 trace id），Loki 收集
- [x] 链路：Grafana Tempo（单体模式），由 Collector 经 OTLP 写入（ADR-0024，原计划是 SkyWalking）
  - 存储放本地盘还是 NAS 上的对象存储；保留期和采样率按实测的数据量定
  - 打开 metrics-generator，生成 service graph（服务拓扑）和 span 指标，写进 Prometheus
  - 尾部采样在 Collector 里做（只留出错的和慢的），和 1d 的头部采样对比（设计文档 1d 的 8.7）
    - 对比实验的做法：压测中途把 inventory 的副本数改成 0 约 20 秒再改回 2，制造一批出错的和一批慢的链路；三轮（不采样、头部 10%、尾部），每轮同样的压法
- [x] 链路打通 HTTP → gRPC → Kafka → MySQL、Redis
- [x] Go 运行时指标与持续剖析入口：goroutine 数、堆、GC、pprof 端点（阶段 4 的泄漏类故障要用）
- 3a 验证用的故障注入（2026-11-17，探针约 100 请求/秒；设计文档 3a 第 5 节的验证 5 和 7）：
  - 三项：`otel-gateway` 缩到 0 约 5 分钟；订单从库 `STOP REPLICA SQL_THREAD` 约 2 分钟；`orderindex` 缩到 0 约 2 分钟
  - 停 Collector 查出日志在三个地方被丢，已修
  - 停复制时主从延迟的指标是断掉而不是变大
  - 验证 6（`make cluster-fault` 的 A、B、D、E，对 Istio 和服务自己的指标）：三边的数对得上，查出网格大盘“并发上限溢出”用错了统计项，已修
  - 结果在设计文档 3a 第 8 节“验证 5”“验证 6”“验证 7”
- [x] 指标、日志、链路通过 trace id 互相跳转（接口上验证过；五个大盘和“大盘 → 链路 → 日志”2026-11-17 在浏览器里看过，没有发现问题）
- [x] Grafana 大盘：业务总览、单服务、中间件、集群资源
- [x] 监控数据保留策略与资源占用评估（内存紧张，见 hardware.md）
  - 结论（2026-11-17、18，含空转一天后的数）：保留期不改，Grafana 的 requests 调到 384 Mi，agent 的发送队列改成 20 批。数在设计文档 3a 第 8 节“第 8 步的前一半”
  - 改完队列后重做“停 Collector gateway”（2 分 30 秒，探针约 100 请求/秒），日志不丢
- [x] 按 QPS 的 HPA（gateway、order）：prometheus-adapter 或 KEDA 提供自定义指标（从 2c 挪过来的，设计文档 2c 第 9 节）
  - 用 KEDA 2.21.1（ADR-0030 第 10 项和补充），请求速率和 CPU 两个触发器并存
  - 阈值是用 CPU 目标反推的初值（gateway 180、order 100 请求/秒每副本），3b 压测后重定。结果在设计文档 3a 第 8 节“第 7 步”

## 3b 压测

- [x] 评估并决定是否从 OpenAPI 规范（`api/openapi/gateway.yaml`，见 ADR-0005）生成客户端：k6 脚本的请求结构、`test/e2e` 里手写的请求和响应结构都可以由规范生成。这是「1a 补充」推迟过来的任务，做或不做都要在这里写明结论
  - 结论（2026-11-17）：**不生成**，k6 和 `test/e2e` 都手写。手写的结构是对规范的第二次独立解读，规范写错时能被 e2e 发现；对外只有 8 个接口
  - 理由在 ADR-0031、设计文档 [3b-load-testing.md](../design/3b-load-testing.md) 第 2 节末尾
- [x] k6 脚本：普通下单、秒杀、混合读写场景
- [x] 压测数据准备与清理工具，压测流量标记
  - 标记用号段：用户号 2^39 起（必须低于 2^40，对账把 2^40 以上的当造数排除）、幂等键前缀 `lt-`、`X-Load-Run` 头
  - **不做删数据的工具**：压测的订单留在库里，每轮用新的 SKU，要回到基准状态时恢复灌数后的备份。原因在设计文档 [3b-load-testing.md](../design/3b-load-testing.md) 第 6 节第一条
- [x] 基线测试：记录各接口在正常负载下的吞吐与延迟分位数
  - 2026-11-18：1000 万历史订单上三个场景各一轮，对账通过。数在设计文档 [3b-load-testing.md](../design/3b-load-testing.md) 第 6 节“第 5 步”，可观测开销的对照见“第 5 步的对照”
  - 空表对照（2026-11-21，[记录](../notes/3b-rounds/round-5-empty-table-comparison.md)）：见下一组
- [x] 阶梯加压找拐点，定位第一个瓶颈
  - 2026-11-18：普通下单拐点 125 单/秒，落库上限约 143，瓶颈是同步提交的刷盘。[记录](../notes/3b-rounds/round-0-first-bottleneck.md)
- [x] 至少完成三轮「压测 → 定位瓶颈 → 优化 → 再压测」，每轮写记录（pprof、火焰图、慢查询、连接池等）（2026-11-22）
  - 第 1 轮（[记录](../notes/3b-rounds/round-1-replica-flush-and-payment.md)、ADR-0032）：从库不逐次刷盘，支付出结果改并发
  - 第 2 轮（[记录](../notes/3b-rounds/round-2-concurrency-and-consumers.md)、ADR-0033）：落库并发 8 改 24，三个串行的消费者改成按订单号并发；闸门里的幂等键只留 1 小时
    - **应用层的组提交不做**；**写入的拐点到此为止**（不减每单的提交次数、不换盘，持续上限按 125 到 150 单/秒算）
  - 第 3 轮（[记录](../notes/3b-rounds/round-3-overload-behavior.md)、ADR-0034）：不提高上限，改过载时的表现
    - 429 带 `Retry-After` 加轮询退避：同样到达速率下请求总数少一半，受理 p99 从 1.1 秒到 0.22 秒，入口的 `503 UO` 从两万多到 1
    - order 调 `Reserve` 单独一条 3 秒的路由（ADR-0020 补充），盘停顿时 inventory 不再被整个摘除，`ORDER_LANDING_UNAVAILABLE` 每轮约 900 个到 0
  - 混合读写和秒杀的阶梯（[记录](../notes/3b-rounds/round-4-mixed-and-flash-ladders.md)）：
    - 混合读写拐点 1907 请求/秒（下单 148 单/秒），到顶的是节点 CPU
    - 秒杀售罄后拐点在 4000 到 8000 请求/秒之间（入口和 gateway 的 CPU）；有货时 500 次/秒就把入口打满（等落库的订单的轮询）
  - 空表对照（[记录](../notes/3b-rounds/round-5-empty-table-comparison.md)，`loadtest.sh empty-up`、`empty-down`）：这套负载下数据量不是变量
  - 扩容系数（[记录](../notes/3b-rounds/round-6-scaling-factor.md)）：节点不变时加副本不加能力
    - 1、2 个副本拐点都是 1907 请求/秒，4 个降到 1526；同样请求量 2 个副本比 1 个多用三成半到五成 CPU
    - 入口的连接上限会被空闲连接占满，`maxConnections` 调到 4096 并加 30 秒上游空闲超时
    - gateway、order 的 HPA 上限从 4 收到 3，**弹性测试改成“验证扩容时不丢请求”**；order 连接池从 50 收到 40
  - 读从库模式对比（[记录](../notes/3b-rounds/round-7-read-modes.md)）：`primary`、`window`、`gtid` 三组拐点都是 1907
    - 主库 CPU 降三分之一，但原样出现在同一批节点的从库上；`gtid` 比 `window` 多用 14% 数据库 CPU；默认值不改（`primary`）
  - CPU requests、HPA 阈值、弹性测试（[记录](../notes/3b-rounds/round-8-cpu-requests.md)）：
    - 服务和中间件的 requests 按实测调（统一乘 0.9 才放得下），`perReplica` 重定（gateway 500、order 220），最后 HPA 上限收到 2（这两个节点上伸缩实际关着）
    - 弹性测试通过：600 升到 1221 请求/秒，gateway、order 各从 2 扩到 3，69 万个请求 0 失败
    - 拐点仍是 1907。只调服务不调中间件时，拐点上限流 Redis 超时多五倍、过载时入口多拒一个数量级，中间件调完回到原来；服务等 MySQL 的时间和拐点以上的落库延迟没有回来（原因没有验证）
    - 顺带修了 Strimzi 的 operator 调和失败（集群域名探测错，已写死）
- [x] 长稳测试：中等负载持续数小时，观察内存泄漏、goroutine 泄漏
  - 2026-11-22，[记录](../notes/3b-rounds/round-9-soak.md)：普通下单 125 单/秒 4 小时（180 万单），延迟、goroutine、连接数、CPU 全程是平的，对账通过；闸门 Redis 在幂等键 TTL 处走平，停在上限的 24%
  - **问题是磁盘没有稳态**：binlog 30 天、Kafka 7 天是默认值，agent-2 每小时少 4.4 GiB。改成 binlog 1 天、Kafka 24 小时、死信 7 天（记录 3.4 节），改完没有再跑长稳验证
  - 跑的是普通下单而不是设计 3.5 写的混合读写（原因在记录第 1 节）
  - 没有走平、4 小时不够下结论的：gateway 的堆（每个 Pod 每小时约 1.5 MiB）
- [x] 容量结论：当前硬件下各服务的单副本能力与扩容系数（单副本能力按原样的问法量不出来，先到顶的是节点：改成写“每个请求的 CPU 开销”和“水平扩容在这套硬件上没有收益”，见扩容系数的记录第 3.4 节）
  - 2026-11-22，[notes/3b-capacity.md](../notes/3b-capacity.md)：三个限制是盘的刷盘（写入持续 125 到 150 单/秒）、两个工作节点的 CPU（混合读写 1907 请求/秒）、磁盘保留期（持续几小时以上的负载）
  - 扩容系数 1.0（1 到 2 个副本）和 0.8（2 到 4 个）。`GOALS.md` 的目标量级已按它修正；1 亿数据量不做

## 3c SLO 与告警

设计文档 [3c-slo-alerting.md](../design/3c-slo-alerting.md)。

- [x] 补 SLI 缺的指标（2026-11-22 加）：支付出结果到订单变成已支付的时延（order）、outbox 里等了多久（`pkg/outbox`）、消费者手里最老的未处理消息的年龄（`pkg/kafkax`）
- [x] 常驻的低速探针（2026-11-22 加）：平时没有流量，SLO 算不出来；每秒约 1 单，带支付和查询，从入口进来
  - `load probe`，`make probe`
- [x] `recon` 做成 CronJob（2026-11-22 加）：有差异时 Job 失败，按它报对账差异
  - `recon-hourly`、`recon-daily`（`make recon-cron`）；首次运行 983 单 18 秒差异 0；全量对账 1473.7 万单 1 分 55 秒
- [x] 钱的对账按笔数和金额做成指标（2026-11-22 加，从“对账方式按场景拆”里提前过来的一块）：订单一侧和支付一侧各按时间窗口算笔数和金额合计，差值报成指标，“钱对不上”从每小时一次的 Job 失败变成几分钟内的告警；对不上再用现有的逐行对账定位
  - `recon watch-totals`（`services/recon/internal/totals`，`make recon-totals`），指标 `recon.totals.*`
  - 按支付单号分段，封口的段两边必须相等，不带时间容差（设计文档 3c 第 8 节“钱的笔数和金额”）
- [x] 定义 SLI 和 SLO：下单可用性、下单延迟、落库时延、支付回调处理时延（7 天窗口；429 不算坏）
  - 四个 SLO 加后加的支付可用性，ADR-0037；支付处理时延的阈值 5 秒仍是暂定的
- [x] 错误预算与多窗口燃烧率告警
  - 15 条燃烧率告警，大盘 `dashboards/slo.json`
  - 真实触发过落库时延三档和可用性的快、中档，其余 7 条只验证了路是通的，支付可用性的三档只有单元测试
- [x] 基础设施告警：节点、Pod 重启、磁盘、主从延迟、Kafka 消费积压、Redis 内存、`Kafka` 资源的 `Ready` 条件（Strimzi 的 operator 调和失败过两天没人发现，见 3b 的 round-8 记录第 6.3 节）；Kafka 的保留期 2026-11-22 起是 24 小时，消费积压的告警要按“最老的未消费消息的年龄”设，远早于 24 小时；闸门 Redis 是 `noeviction`，内存到上限的七成就要报（round-9 记录第 2.2、3.3 节）
  - 规则在 `mesh.yaml`、`middleware.yaml`、`platform.yaml`，有单元测试
  - Prometheus 里没有 `Kafka` 的 `Ready` 指标，改看 Strimzi operator 的调和计数（`KafkaOperatorNotReconciling`、`KafkaOperatorMetricsMissing`，理由在设计第 8 节）
  - 另加 `OtelGatewayDown`、`AlertDeliveryStalled`；chart 自带的筛过，两条 Overcommit 关掉；入口的在途上限溢出补进了抓取和 `IngressRejectingRequests`
- [x] 业务告警：下单成功率骤降、对账差异、库存异常
  - `deploy/cluster/monitoring/rules/business.yaml`（含探针、对账 CronJob、钱的笔数和金额），有单元测试
  - 写 runbook 时查出三条规则的问题并改了：`ProbeFailing` 不再把被拒绝和售罄算成失败（另加 `ProbeIncomplete`）、`PaidOrdersNotLanding` 从约 15 分钟收紧到约 7 分钟、`ReconDailySlow` 只看最近一次
- [x] Alertmanager 路由、分组、抑制、静默；通知渠道（webhook，为阶段 6 的 Agent 留接口）
  - 配置在 `deploy/cluster/monitoring/alertmanager/`，`make alertmanager-test`，webhook 接收端 alertsink，`monitoring.sh alertmanager|alertsink|alerts|silence`
  - 通知接了 Telegram；静默当时没有试过
  - “节点不在”的抑制没有做（告警上没有节点标签，设计第 8 节）
- [x] 每条告警配一份 runbook（`docs/runbooks/`）：我们自己写的规则每条一份（相关的几条可以共用），chart 自带的沿用上游的链接
  - 44 份加 `README.md`（总则和索引）；写成时里面的命令没有在集群上执行过，告警质量检查时逐条照着走一遍当验收（设计第 8 节“第 7 步”）
- [x] 告警质量检查：人为触发每条告警，确认能响且不误报（规则的单元测试进 CI；集群上逐条触发，要用的故障注入动手前登记在这里；上线后放几天看误报）
  - 2026-11-23：登记表 18 项做完（设计第 8 节）
  - 85 条里真实触发 38 条、只验证路是通的 40 条、只到 `pending` 1 条、只有单元测试 6 条（之后加了只有单元测试的 `OtelCollectorExportQueueFull`：86 条、7 条）
  - **没有做的**：“上线后放几天看误报”（规则当时才下发两天）；超卖、闸门内存写满、Collector 导出失败的真实触发留给阶段 4
  - **故障注入登记**。规矩：除标明 e2e 的都在长期运行的那一套上做；静默只限于“不是这次要看的”那几条；做完撤掉故障、确认告警恢复、跑一次 `recon-hourly` 差异为 0；一次只做一项；不删 PVC、不清数据、不重置节点。结果细节在设计第 8 节“第 8 步”起

    | # | 做什么 | 结果 |
    | --- | --- | --- |
    | 1 | 合成告警（`monitoring.sh inhibit-test`）试抑制 | 14 条规则 47 条用例全部符合 |
    | 2 | 探针停 15 分钟 | 没有任何告警进 `pending`（人为停的不该报） |
    | 3 | inventory 缩到 0 | 快档、探针、熔断器、入口的响了；`MeshEndpointEjected` 这样触发不了（没有端点可摘），中档在恢复后才发出 |
    | 4a | payment 缩到 0，26 分钟，探针不停 | `IngressGateway5xxHigh`、`ProbeFailing`、`ServiceMetricsMissing{payment}`、`ConsumerNotConsuming` 响；`PaymentReplyOverdue` 和支付时延 SLO 没响（支付是同步建单，payment 不在时支付单建不出来）；没有退款发生 |
    | 4b | `PaidOrdersNotLanding`（要停的是 order 消费 `payment.events` 的一侧） | 归到第 16 项 |
    | 5 | orderindex 缩到 0 | `ConsumerNotConsuming` 约 21 分钟才响，要 27 分钟才够；两条都响了 |
    | 6 | cdc 缩到 0 | `CDCPipelineMissing`、`ServiceMetricsMissing{cdc}` 响了；恢复后一分钟内追平，`CDCLagging` 没出现 |
    | 7 | 订单从库 `STOP REPLICA SQL_THREAD` 约 10 分钟 | SQL 线程和 `CDCLagging` 响了；`MySQLReplicaLagHigh` 触发不了（延迟序列消失），归到第 16 项 |
    | 8 | 同一从库 `STOP REPLICA IO_THREAD` 约 5 分钟 | 响了；压在 `recon-hourly` 上引出一条 `ReconFoundDifferences` 误报，以后避开每小时第 5 到 9 分钟 |
    | 9 | 闸门 Redis `maxmemory` 调到用量除以 0.75、0.82 | 两条先后响，没有拒单（原定的 1.15 倍是 87%，会越过 order 停止受理的 85%） |
    | 10 | Sentinel 的 StatefulSet 缩到 1 | `RedisSentinelBelowQuorum` 响；另多响两条 critical 的 `RedisDown`（Sentinel 也被算成 Redis） |
    | 11 | otel-gateway 缩到 0（期间指标、日志、链路会丢） | 11 条“没有数据”全部被压住；恢复时漏出两条，给 `OtelGatewayDown` 加了 `keep_firing_for` |
    | 12 | alertsink 缩到 0 约 30 分钟 | 两条都响，critical 经 Telegram 送到；chart 自带的两条也响了（重复） |
    | 13 | Strimzi operator 缩到 0（不动 broker） | `KafkaOperatorMetricsMissing` 响了，调和恢复正常 |
    | 14 | 打过写入拐点的压测，见表后 | 见表后 |
    | 15 | `oppenheimer-e2e` 里手工改一行 | 改金额、删行 `recon` 退出码 1 并定位到行，改回是 0；连不上库是 2 |
    | 16 | 不方便真做的：临时改集群上的 PrometheusRule 阈值（仓库不动），响了再 `monitoring.sh rules` 改回 | 见表后 |
    | 17 | 手工建一个从库 DSN 连不上的对账 Job（`kubectl create job --from=cronjob/recon-hourly --dry-run=client -o yaml` 改环境变量） | 只响 `ReconRunFailed`，`ReconFoundDifferences` 没动 |
    | 18 | Strimzi operator 缩到 0，删一个非 KRaft leader 的 broker Pod，停约 8 分钟 | 抑制的目标先恢复、源晚约 35 秒，没有漏；欠的数据多时顺序会反过来 |

  - 第 14 项，普通下单阶梯打过写入拐点：
    - 做法：`LOADTEST=1 make deploy`、`pin`，本机 `make down`，暂停 `recon` 的两个 CronJob、停探针；预热 100 单/秒 2 分钟，125、156、195 单/秒各 3 分钟，280 单/秒 25 分钟；压完 `wait-quiet`、`recon`、`verify`
    - 第一轮：`OrderBackpressureRejecting`、落库时延三档、`NodeCPUHigh`、`RateLimitFallingBack`、`OrderReadBulkheadRejecting`、`ConsumerBlocked`、`ServerDiskLow` 响了；`OrderQueueNearWaitLimit`、`OutboxRelaySlow` 没响，归到第 16 项。对账差异 0
    - 查出四个问题（设计第 8 节“第 14 项”），已改（ADR-0035）
    - 第二轮：延迟关单和采样修好了，限流只好了一半，按分区计数的队列上限让等待变长（上限要调小）；“p99 57 秒”是直方图分桶造成的
    - 第三轮（四处修改后，[ADR-0036](../adr/0036-per-partition-backlog-and-concurrent-delay.md)）：每个分区上限 600 时等 30 秒以上的订单 0.9%、p99 29.9 秒，限流不再整段退回，端点没有再被摘除
  - 第 16 项，改阈值验证：
    - 清单：82 条里 35 条响过、47 条没有；41 条改阈值能响，7 条的序列不存在（含“有差异”的 `ReconFoundDifferences`）
    - 41 条里 40 条响并送到（`OrderAdmitRateDropped` 只到 `pending`），Telegram 34 条失败 0；`RateLimitFallingBack` 改成按比例
    - 序列不存在的 7 条里死信两条、OOM、“有差异”的对账真实触发了；超卖、闸门内存写满、Collector 导出失败留给阶段 4
    - **这只验证了路是通的，单列，不算真实触发**
- CDC 源库心跳**不做**：它要解决的是“源库空闲时 `cdc_lag_ms` 不可信”，常驻探针让两个订单分片一直有写入；主从的告警按运行状态和延迟写三条，不依赖心跳

## 3d 最小诊断 Agent

提前做一个最小版本，让它跟着阶段 4 的每次故障实验一起跑、一起迭代，而不是等实验全做完再开始。完整设计见 [phase-6-agent.md](phase-6-agent.md)。

动工前先查最新的 Claude API 和 Agent SDK 文档。

2026-11-24：设计写在 [3d-diagnosis-agent.md](../design/3d-diagnosis-agent.md)。

- [x] Agent 主循环（Go + Claude API 工具调用）：多轮推理、终止条件、步数与费用上限
  - `services/agent/internal/loop`、`internal/llm`，有单元测试（含并发和 `-race`）
- [x] 三个只读工具：Prometheus 查询（PromQL 即时与范围）、Loki 日志查询、Kubernetes（get、describe、events、logs）
  - 十个工具（`internal/tool/prom`、`loki`、`kube`），对着真的 Prometheus、Loki、apiserver 只读核对过（用的是本机 kubeconfig，不是 Agent 的 ServiceAccount）
  - RBAC 清单 `deploy/cluster/monitoring/agent.yaml`，有测试核对里面没有写权限
  - Kubernetes 工具从阶段 6 提前到这里（2026-11-15）：阶段 4 有一大类故障是 Pod 被杀、OOM、节点失联、调度不上，只有指标和日志时 Agent 只能从数据的缺口去猜
  - 用 client-go，单独的 ServiceAccount，只给 get、list、watch；不给 exec、不给任何写权限，权限写在清单里入库
- [x] 工具输出的裁剪，控制上下文长度
  - 各工具自己裁，裁了什么写在结果里，原始结果另存；数合不合适当时没有经过模型验证
- [x] 触发方式：Alertmanager webhook 和命令行手动提问
  - `internal/trigger`、`agent serve` 的 `/alerts` 和 `/ask`、`agent ask`，部署用 `make agent`，Alertmanager 的第二个地址带开关
  - 已部署：一条手工加的告警经 Alertmanager 触发一次诊断并跑完；手动提问在高峰里被拒绝（按设计）。[设计 9.6](../design/3d-diagnosis-agent.md)
  - **没有验的**：由真的告警规则触发
- [x] 输出 Markdown 报告：根因判断、证据（每条结论附查询和结果）、置信度
  - `internal/report`。证据由程序按步骤号从运行记录里渲染（ADR-0038）
- [x] 全过程留痕：每次运行的工具调用、token 用量、耗时落盘，可回放
  - `internal/runlog`，`agent replay <运行号>`；端到端测试里用假的模型跑通
- [x] 模型的后端可换（2026-11-24 加）：`-provider` 选 `anthropic`、`deepseek`、`openai`、`openai-compatible`
  - `internal/llm/openai.go`、`provider.go`，[设计第 9 节](../design/3d-diagnosis-agent.md)、[ADR-0040](../adr/0040-llm-providers-behind-one-interface.md)。有单元测试
- [ ] 用 3c 里人为触发告警的场景试跑几次，确认链路通
  - 2026-11-24（晚些时候）：集群里经 Alertmanager 触发跑通了一次（[设计 9.6](../design/3d-diagnosis-agent.md)），但用的是手工加的告警，不是 3c 那些人为触发的场景，也只有一次，所以仍然不勾。阶段 4 的每次实验都会触发它，到时自然补上
  - 2026-11-24：用 DeepSeek 在本机手动提问跑通了三次（[设计 9.5](../design/3d-diagnosis-agent.md)），模型、工具、报告、留痕这一段是通的。**没有在集群里部署，没有经告警触发**，所以不勾

这一版不追求准确率，目标是把骨架和留痕做好，阶段 4 开始就能积累真实运行记录。

## 3e 对账方式按场景拆（2026-11-22 加，主人定：放在 3d 之后、阶段 4 的故障实验之前）

现在的 `recon` 对所有数据用同一种办法（Merkle 树逐行摘要）。按场景拆成三类，各用合适的方式；阶段 4 每次故障实验都以“对账差异为 0”收尾，对账越快、越能按分钟出结果，实验的反馈越短。动工前写设计文档和 ADR。

2026-11-24：设计写在 [3e-reconciliation-by-scenario.md](../design/3e-reconciliation-by-scenario.md)，决定在 [ADR-0039](../adr/0039-reconciliation-by-scenario.md)。

- [x] 钱（订单对支付单）：笔数和金额合计（3c 里先做了指标那一块，这里补上按状态分组、下钻到明细的衔接）
  - 2026-11-24 部署，e2e 里造差异验证了两条告警和下钻
  - 退款单独一组，连续两轮对不上时逐笔下钻；下钻直接比那一分钟两边的每一笔，没有用 `payment` 那一对的树（原因见设计第 9 节“第 3 步”）
- [x] 库存：守恒式（初始 = 可用 + 预占 + 已售），按 SKU
  - 2026-11-24 部署并验证，三条告警都真实触发过
  - 总量守恒是 `sku_stock` 的一列 `stocked` 加 CHECK（迁移 00006）；“计数对得上流水”是常驻的 `recon watch-stock`，有并发测试
- [x] 派生数据（从库、商家索引、冷库）：按 CDC 的变更核对（订单每变一次，延迟几秒后去派生端核对那一行）；顺带补上“增量对账按创建时间取窗口，看不到旧订单后来被改错”的盲区，和“订单对商家索引增量时固定要 15 秒”那件事
  - `recon watch-changes`；2026-11-24 部署，对着真的 CDC 把 1670 万个订单核对一遍全部通过，e2e 里验证了不一致和没追上两条告警
  - `DerivedDataCheckStalled` 没有触发过，登记在阶段 4 的“4a 准备”
- [x] 全量对账的位置：现在 1473.7 万单 1 分 55 秒，便宜；随总量线性增长。定它跑多频繁、到多大换成“封账加离线”
  - 全量 2 分 09 秒，五个 MySQL 实例各有一个约 2 分钟、0.65 到 1.1 核的峰，gateway 的 p99 没有变（只有探针流量时量的；有负载时的影响留到阶段 4）
  - 每天一次不改；单次超过 30 分钟或者量到影响线上就换成“封账加离线”（设计 4.4、ADR-0039）。`make recon-check`

**3e 第 6 步：动集群的操作（2026-11-24）**：部署 inventory（启动时执行迁移 00006）和 `recon-totals`、`recon-stock`、`recon-changes` 及告警规则（只读核对）；造差异验证**只在 `oppenheimer-e2e` 和 `e2e_*` 库里做，不碰正式库**。“暂停 e2e 从库的复制”没有做（从库实例是共用的），改成删一行 e2e 商家索引。

## 验收标准

- 任意一个慢请求，能从大盘下钻到链路再到日志，定位到具体的服务和调用。
- 有书面的压测基线和容量结论，`docs/GOALS.md` 里的目标量级据此修正。
- 每条告警都被真实触发验证过，并有对应 runbook。
- 告警触发后，最小 Agent 能自动产出一份带证据的报告，运行记录可回放。

## 面试考点

OpenTelemetry 的架构（API、SDK、Collector、OTLP）与上下文传播；Collector 的 agent 加 gateway 两层部署各自做什么、`memory_limiter` 为什么放最前；推和拉两种采集方式怎么发现“对方挂了”；日志的 `trace_id` 为什么不做 Loki 的标签（结构化元数据）；多目标模式的 exporter 里 `up` 和 `mysql_up` 的区别；pprof 端点为什么不能挂在对外或 Service 暴露的端口上；原因码答错会把排查引向哪里（展示读名额满了答成“闸门不可用”，设计文档 3a 第 8 节）；头部采样和尾部采样各自在哪里做决定、各自的代价（实测：出错的链路头部 10% 只留下 10%，尾部全留，代价是服务全量导出和 Collector 的内存）；尾部采样之后从 span 算出来的指标为什么是偏的；网格指标的标签在源头裁和在 Prometheus 里裁的区别；埋点把正常的返回值记成错误的例子（`driver.ErrSkip`，设计文档 3a 第 8 节第 4 步）；Collector 停机时三种信号各丢什么、为什么（累计值的指标补得回来，链路补不回来，日志看 agent 会不会停下来等）；Collector 的 `batch` 处理器为什么会切断反压、批次没有上限会撞上哪些限额（Loki 的突发量、gRPC 的 4 MiB）；复制停了的时候 `Seconds_Behind_Source` 是 `NULL`，按延迟写的告警不响；怎么验证监控本身是对的（制造已知数量的失败再对数；同样是 503，响应标志 `UO`、`UT`、`UH` 才分得出原因）；尾部采样之后 exemplar 为什么大半跳不到链路；HPA 的自定义指标是怎么取到的（Resource、Pods、External 三类指标，聚合 API，KEDA 只提供数、改副本数的仍是 HPA 控制器）；HPA 有多个指标时取最大值，有一个取不到时不缩容但还能扩容（实测）；按请求速率伸缩为什么不比按 CPU 快（`rate` 的窗口）以及它好在哪里；指标后端挂了伸缩会怎样、怎么发现（`ScaledObject` 的 `READY` 看不出来）；同一个 Deployment 不能有两个 HPA；指标、日志、链路各自解决什么问题；Prometheus 拉模型、数据模型、PromQL、直方图与分位数；链路追踪的上下文传播与采样；SLI、SLO、错误预算；告警疲劳与如何设计好告警；压测方法论与常见瓶颈；Go 性能分析（pprof、trace、GC 调优）。

3b 第 1 轮补的（[记录](../notes/3b-rounds/round-1-replica-flush-and-payment.md)、ADR-0032）：`innodb_flush_log_at_trx_commit` 和 `sync_binlog` 各取值在进程崩溃、节点掉电时分别丢什么；从库为什么可以比主库放松、放松之后掉电为什么要重建而不能看“复制还在跑”（数据和 binlog 各丢各的，其中一种不报错）；这类设置为什么要跟着角色走而不是跟着序号（提升之后带着放松的设置当主库）；CDC 用 GTID 集合做位点时从库的 binlog 丢一截或者从库重建为什么不影响它；串行循环的吞吐上限是“1 ÷ 单次提交的耗时”，和负载无关，所以平时看不出来；把串行改成并发为什么能提高吞吐（并发的提交被组提交合进同一次刷盘）以及它和“几笔合进一个事务”的取舍（失败的隔离）；后台循环“取满一批就接着跑”时怎么避免整批失败变成死循环；另开的 goroutine 里的 panic 不会被外层的 recover 接住；量“排队等了多久”的直方图和量“一次调用多久”的直方图为什么不能用同一组桶。

3b 第 2 轮补的（[记录](../notes/3b-rounds/round-2-concurrency-and-consumers.md)、ADR-0033）：组提交在并发低的时候为什么攒不起来（一次刷盘带走的是刷盘期间到达的提交，要看的是同一时刻有几个事务在提交，不是线程数）；做贵的改动之前先做不改代码的对照；下游欠着活时上游量到的数是虚高的；幂等的“依据”和“捷径”要分开（订单库的唯一键是依据，Redis 里的键是让重放不碰数据库就得到答案的捷径，捷径可以过期）；带 TTL 的键放进 `noeviction` 的 Redis 就是一条容量公式（速率 × TTL × 单个大小），TTL 该按“客户端还会重试多久”定；两个各自配置、但有先后关系的时限（幂等键的 TTL 和支付时限）要在启动时互相校验；Redis 写满时“写不进”会连带挡住回收和锁，比拒绝新请求更糟。

3b 第 3 轮补的（[记录](../notes/3b-rounds/round-3-overload-behavior.md)、ADR-0034）：拒绝请求时为什么必须给 `Retry-After`（不给的话拒绝只是把一个慢请求换成很多个快请求）；轮询为什么也是一种重试放大（等待的订单越多查询越多，是正反馈，退避只能压低增益）；入口的并发上限怎么定、怎么读（在途请求数 = 到达速率 × 耗时）；HTTP/1.1 的上游里 Envoy 的连接上限和排队上限各管什么，冷的连接池为什么不能把排队收得太紧；利特尔定律用在背压上（限制等待时间只能靠限制队列长度，上限 = 最慢分片的处理速率 × 允许的等待，换环境要重算）；按“已经等了多久”触发的保护为什么管不了已经放进来的量；`noeviction` 的 Redis 写满时最先坏的是什么、为什么在水位上拒绝新工作而不是换淘汰策略；水位检查放在进程里采样和放进 Lua 脚本的取舍；被动喂结果的熔断器，“连续 N 次失败”为什么要和调用方的并发度比（并发 192 时一次停顿就是上百次失败，要加持续时间的条件）；令牌桶的 Redis 实现退回进程内时限额为什么会变宽（两边各有一个满的桶），端到端测试怎么因此偶发失败；按请求速率伸缩隐含“每个请求一样贵”的假设，CPU requests 远低于实际用量时按百分比的 HPA 会发生什么。时限按调用所在的路径定而不是按调用边定（同步路径按“用户等不等得起”，异步路径按“区分慢和坏”）；按实例摘除为什么救不了共享依赖的慢、反而把慢放大成断；Envoy 的摘除只有“连续 N 次”时，为什么只能靠时限盖住依赖的正常长尾；同一个下游怎么按 gRPC 方法分路由和时限（`VirtualService` 按 `uri` 匹配、第一条匹配的生效）。

3b 扩容系数和读模式对比补的（[扩容系数](../notes/3b-rounds/round-6-scaling-factor.md)第 8 节、[读模式](../notes/3b-rounds/round-7-read-modes.md)第 5 节）：加副本什么时候加能力（副本带来新的 CPU，或者单个进程有瓶颈）；扩容系数为什么可以小于 1；按 Pod 配的上限总量随副本数漂；Envoy 的三个熔断上限各数什么（在途请求、连接、排队），连接数为什么不能当并发上限；修掉“提前拒绝”不等于提高能力；读写分离省的是主库不是系统；读己之写的固定窗口和按 GTID 等待各自的保证和代价；满载时 p99 自己的波动有多大、两组的差别怎么才算数。

3b 混合读写和秒杀的阶梯补的（[记录](../notes/3b-rounds/round-4-mixed-and-flash-ladders.md)）：容量为什么要按场景给、每个场景先到顶的是什么（盘、节点 CPU、入口）；秒杀为什么有货时比售罄时难得多（削峰压平了写入，没有压平“等结果”的读）；舱壁触发时为什么被调用方看不到错误、该看哪个指标；进程内限流的限额为什么随副本数变；依赖 Redis 的限流为什么在最忙的时候最松；同一个瓶颈资源被几种事务共用时，“某个环节的上限”为什么不是一个固定的数。

3b 空表对照补的（[记录](../notes/3b-rounds/round-5-empty-table-comparison.md)）：数据量大了哪些访问会变慢、哪些不会（按递增主键插入、读最新的数据、按索引取第一页只碰 B+ 树的右边缘；随机读旧数据、深翻页、备份和重建才跟着总量走）；B+ 树多一层的代价要看那一页在不在缓冲池里；对照实验怎么只动一个变量（同一套服务换一份数据，而不是另起一套环境）；为什么 A、B 之外要有 A'（p99 自己的波动可以有一倍）；“没有量出差别”的结论要写明负载没有碰什么；查询缓存只存终态订单时，轮询新订单的负载为什么全是未命中。

3b 容量结论补的（[记录](../notes/3b-capacity.md)第 10 节）：“能扛多少 QPS”为什么要先问请求的组合和持续多久；“单个服务能扛多少”什么时候答不了、用每个请求的 CPU 开销代替时它随什么变；秒杀的到达速率和受理速率为什么是两个数；容量的三条公式（吞吐看瓶颈资源的速率，内存看速率 × TTL × 单个大小，磁盘看写入速率 × 保留期 × 副本数）；两个瓶颈离得很近时推开一个能换来多少；瓶颈是硬件还是软件怎么答。

3b 长稳补的（[记录](../notes/3b-rounds/round-9-soak.md)第 5 节）：长稳找的是“没有稳态的东西”，看斜率不看数值；短的压测为什么量不出磁盘的问题；压缩保留和按时间保留的 topic 各由什么决定大小；保留期的下限由什么定（CDC 断点续传、消费者停机再回来）。

3b 定 CPU requests 和弹性测试补的（[记录](../notes/3b-rounds/round-8-cpu-requests.md)第 7 节）：requests 的三个用处（调度器记账、HPA 百分比的分母、节点满了之后分 CPU 的权重），它不是预留也不是上限；只调一部分 Pod 的 requests 为什么会改变所有 Pod 的相对权重（服务调准、中间件不动，过载时等于让服务优先于数据库）；全部按实测写时调度器为什么会拒绝再扩一个副本；HPA 用请求速率和 CPU 两个信号各自防什么；Istio 的边车资源注解为什么要三项一起写；扩容期间不丢请求靠哪几件事；滚动更新为什么要占容量（`maxSurge`）；控制器调和失败而它管的东西照常运行时怎么发现。

3c 告警质量检查补的（[设计](../design/3c-slo-alerting.md)第 8 节“第 8 步”）：Alertmanager 一条告警从进来到发出去经过哪几步（分组、抑制、静默、去重），各自解决什么；抑制的 `equal` 为什么“两边都没有这个标签也算相同”、怎么核对一条抑制不是靠这个才成立的；抑制为什么不连锁、被抑制的告警为什么仍然能当源；被静默的告警为什么仍然能抑制别的（抑制看源在不在，不看它通知出去没有）；为什么会收到没有“触发”在前的“恢复”通知（一直被抑制或者在 `group_interval` 里就过期的告警，和已通知的告警同组），消费 webhook 的程序因此不能假设什么；`group_wait`、`group_interval`、`repeat_interval` 各管哪一段时间；抑制和分组为什么只能在真的 Alertmanager 上测（`amtool` 只测得了路由树）。

3c 第 14 项（打过拐点的压测）补的（[设计](../design/3c-slo-alerting.md)第 8 节“第 14 项”）：“失败一次就打开、冷却固定时长”的降级开关在高流量下为什么等于常开（每秒几百个请求里总有一个超时），和按连续失败数或失败比例打开的熔断器差在哪；尾部采样的“慢的全留”在过载时为什么等于不采样、该怎么给它封顶；全局的队列上限为什么保证不了每个分片的等待时间（p99 是按总速率算的四倍）；延迟队列的消费速率低于生产速率时落后的是什么（到期的动作晚做，不是丢），为什么它在停压之后才报出来；过载时哪些告警先响、哪些后响（原因一级的先于 SLO 的 1 小时窗口），一次过载该收到几条通知。

3c 规则改动和第 17、18 项补的（[设计](../design/3c-slo-alerting.md)第 8 节最后几小节、[ADR-0036](../adr/0036-per-partition-backlog-and-concurrent-delay.md)）：Job 的 `podFailurePolicy` 怎么让不同的退出码有不同的结局（有的立刻判失败、有的重试），为什么“有差异”不能重试而“连不上库”可以；kube-state-metrics 对 Job 的失败只认识三种原因，规则怎么写才是“认不出的按重的报”；有了重试之后“失败的 Pod 数大于 0”为什么不等于 Job 失败了；`keep_firing_for` 解决的两类问题（抑制的源要后走、阈值上下的抖动）和它的代价；抑制的源和目标谁先恢复为什么要量、量出来的顺序为什么不能当保证（副本追上的时间跟欠的数据走）；把一类实例从告警里排除之后要回头看它原来顺带盖住了什么（少一个 Sentinel）；通知里写时长为什么只能写“至少”。全局的队列上限为什么只能在“总的缓冲”和“单条队列的等待”里取更紧的那个，按队列数为什么两样都保得住；依据和索引分开（索引可以丢、可以按时间清，依据的不变量不用动）；滚动发布时新旧版本共存会给新加的数据结构留下什么、分两次发布和自己清理各自的代价；计数器和有序集合在“新旧版本共存”时的差别（删除幂等、带时间）；发消息之前怎么知道它会进哪个分区（Kafka 的默认分区算法：murmur2、去符号位、取模），分区数变了会怎样；延迟队列的不变量到底是什么（“到没到期”要按顺序判断，处理不用），所以并发该加在哪一步；并发消费为什么只能提交连续完成的前缀。

3c 第 16 项补的（[设计](../design/3c-slo-alerting.md)第 8 节“第 16 项”）：告警的阈值什么时候该按次数、什么时候该按比例（按次数的阈值随流量变，同一个数在低流量下是大事、在高流量下是噪声），按比例时为什么还要留一个按次数的下限；怎么从 `ALERTS` 这条序列查出哪些告警真的响过，而不是靠记录数；“从没加过的计数器没有序列”对告警意味着什么（改阈值也响不了，`increase` 在第一次出现时是 0，要另写“从无到有”的那一半）；一次改很多条阈值做验证时为什么要按抑制关系分批。

3e 对账按场景拆补的（[笔记](../notes/3e-reconciliation.md)、[设计](../design/3e-reconciliation-by-scenario.md)、[ADR-0039](../adr/0039-reconciliation-by-scenario.md)）：跨库对账为什么不能靠“等一会儿再比”（容差短了误报、长了发现得晚），三种不依赖时间的判据各是什么、各依赖什么前提（写入顺序带来的包含关系、同一个事务加一致性快照、行的版本号）；数据库的 CHECK 能保证什么、保证不了什么（每条增量自己是平的时，重复应用和丢失都不破坏总量）；一致性快照读为什么能让等式两边没有在途的量、读已提交为什么不行、长的快照事务对 purge 的影响；用版本号怎么分开“没追上”“已经被更晚的变更覆盖”“不一致”；只读的核对程序和业务消费者在“依赖连不上”“消息解不开”“重复消费”上的取舍为什么相反；压缩保留的 topic 加上从头读的新消费组等于一次全量核对，它的用处和风险；两个消费者读同一个 topic 时为什么还要留一条不经过它的独立对账；怎么把“差异是 0”和“还没核对到”分开（核对程序自己挂了也会显示 0）；`increase` 的窗口和导出间隔的关系，为什么报“核对到的时刻”比从计数器反推更稳；合计对不上时下钻用的工具必须和合计比的是同一个关系；测试被跳过而显示通过的陷阱；全量对账随总量线性增长时什么时候换成“封账加离线”。

3d 主循环补的（[设计](../design/3d-diagnosis-agent.md)第 8 节、[ADR-0038](../adr/0038-diagnosis-agent-own-loop.md)）：Agent 的主循环到底是什么（模型回复、执行工具、把结果追加回去，直到某个结束条件），有哪几种结束原因、各自怎么处理；一轮里的多个工具调用为什么要并发执行、结果为什么必须放在同一条消息里；回复里只要有工具调用，下一轮就必须给每一个都回结果（被 `max_tokens` 截断的那一轮也一样）；步数、费用、时间三种上限为什么做成“软”的（撞到之后让它用已有的证据交报告）以及软上限的最坏情况怎么算；提示缓存按前缀匹配意味着什么不能变（工具的顺序、系统提示里不能有时间）、怎么看有没有命中；为什么工具输出只能在进入历史之前裁剪（缓存的前缀、思考块绑定在对话上）；不能强制模型调用某个工具时怎么保证它最后交报告；怎么让报告的每条结论可以溯源（程序编步骤号，证据由程序渲染）以及这样核对不了什么；工具的错误为什么要原样还给模型而不是让这次运行失败；另开的 goroutine 里的 panic 要在那个 goroutine 里接；webhook 为什么收到就回 200、对 4xx 和 5xx 的重发行为差在哪；去重的状态放在内存里、重启丢了的后果是什么；“留痕失败只打日志”的代码为什么单元测试测不出它根本没写成（要有一条真的写磁盘的端到端测试）。

3d 模型后端可换补的（[设计](../design/3d-diagnosis-agent.md)第 9 节、[ADR-0040](../adr/0040-llm-providers-behind-one-interface.md)）：换模型厂商时接口该切在哪（循环只认“追加一轮、拿回复”，历史收在实现里，所以各家可以留自己的原生格式）；“OpenAI 兼容”兼容到什么程度、各家在哪里不一样（思考内容要不要带回去、输出上限的字段名、严格模式、结束原因）；为什么把回复按原始 JSON 放回历史而不是按自己的类型重新编码（不认识的字段不会丢）；各家的 token 用量口径不同（输入含不含缓存命中的部分），不换算会把费用算重；前缀缓存为什么要求请求体逐字节稳定，map 的编码顺序不确定会让它永远不命中；用 SDK 还是手写客户端怎么取舍；为什么不做“中途换一家接着答”；HTTP 200 也可能是失败（回复被服务端中断），哪些错误值得重试、哪些重试也没用（401、402、400）。

3d 三组工具补的（[设计](../design/3d-diagnosis-agent.md)第 8 节“第 3 步”）：给模型用的工具和给人用的 API 差在哪（结果要小、要说明裁掉了什么、错误信息是写给模型看的并且告诉它怎么改）；为什么给专用的、有类型的工具而不是一个通用的 shell；只读的边界放在哪几层（代码里的类型白名单、RBAC、落盘前脱敏），各自挡什么；环境变量之外还有哪些地方藏着密钥（`last-applied-configuration` 注解、命令行参数、日志原文）；按文档造的测试数据为什么测不出真后端的问题（Loki 的结构化元数据让每一行自成一条流）；“N 个点”的 step 为什么要除以 N−1；模型不知道现在几点，时间参数怎么设计；空结果为什么要提醒“名字写错了也是空”。
