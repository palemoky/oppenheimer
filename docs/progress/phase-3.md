# 阶段 3（可观测、压测、SLO、诊断 Agent、对账）的进度摘要

2026-11-17 到 11-24。逐次会话的断点没有保留，要查用 `git log -- docs/PROGRESS.md`。
2026-11-21 起开发机和操作端是 Mac mini，明细在 [hardware.md](../infra/hardware.md)。

## 做成了什么

### 3a 可观测（[设计](../design/3a-observability.md)、[笔记](../notes/3a-observability.md)、ADR-[0030](../adr/0030-observability-backends.md)）

- Prometheus、Loki、Tempo、Collector、Grafana 大盘接上，一单的链路、日志、指标能互相查。
- 尾部采样：出错链路全留（头部 10% 采样只留一成），Collector 多用 100 Mi；“慢的全留”没有验证到。
- KEDA 按请求速率伸缩：507 请求/秒下 gateway、order 从 2 扩到 3，0 失败。从空集群重建约 35 分钟走通。

### 3b 压测（[设计](../design/3b-load-testing.md)、[笔记](../notes/3b-load-testing.md)、[容量结论](../notes/3b-capacity.md)、[各轮记录](../notes/3b-rounds/)）

- 瓶颈是盘的同步刷盘：持续落库 125 到 150 单/秒（239 只是突发）。混合读写拐点 1907 请求/秒，到顶的是节点 CPU。
- 从库放松刷盘（[ADR-0032](../adr/0032-replica-relaxed-durability.md)）加支付出结果并发：从库延迟 553 秒到 0，支付约 17 笔/秒到跟上需求，退款 22351 笔到 0。
- 过载表现：429 带 `Retry-After`、轮询退避后，受理 p99 从 1103 到 217 毫秒，入口 `503 UO` 从 21919 到 1。
- 加副本不加能力（1、2、4 副本的拐点 1907、1907、1526）；读从库的模式不加能力；空表对照看不出数据量的影响。
- 长稳 125 单/秒 4 小时、180 万单，对账差异 0。

### 3c SLO 和告警（[设计](../design/3c-slo-alerting.md)、[笔记](../notes/3c-slo-alerting.md)、ADR-[0037](../adr/0037-slo-and-burn-rate-alerts.md)）

- 五个 SLO 加多窗口燃烧率，常驻探针约 1 单/秒，Alertmanager 发 Telegram，[runbook](../runbooks/README.md)。
- 收尾时自己写的告警 86 条，大多靠故障注入或改阈值验过路是通的，7 条只有单元测试。
- 过载修正（[ADR-0035](../adr/0035-overload-corrections.md)、[ADR-0036](../adr/0036-per-partition-backlog-and-concurrent-delay.md)）：等了 30 秒以上的订单 10.1% 降到 0.9%，限流退回占比 47% 降到 3.4%。

### 3d 诊断 Agent（[设计](../design/3d-diagnosis-agent.md)、ADR-[0038](../adr/0038-diagnosis-agent-own-loop.md)）

- 自己写的主循环（轮数、费用、时长上限）、三组只读工具、报告带溯源、运行留痕可回放。
- 本阶段内因为没有 API 密钥，没有部署、没有调过真模型；之后的进展见[计划 3d 一节](../plan/phase-3-observability.md)。

### 3e 对账按场景拆（[设计](../design/3e-reconciliation-by-scenario.md)、[笔记](../notes/3e-reconciliation.md)、ADR-[0039](../adr/0039-reconciliation-by-scenario.md)）

- 思路：各找一个不靠“等一会儿再比”的判据。钱看支付单状态；库存在一致性快照里核对计数和流水；派生数据跟着 CDC 逐条核对，用行版本号区分“没追上”和“不一致”。
- 部署后造差异，九条告警里八条真实触发。首次重放约 5 分钟核对商家索引、从库各约 1650 万次，全部通过。
- 每天全量对账约 2 分钟，只在探针流量下量过，gateway p99 没有变。

## 发现的问题和教训

- 闸门 Redis 被 TTL 24 小时的幂等键写满后受理被拒、落库停住。改为 1 小时（[ADR-0033](../adr/0033-idempotency-key-ttl.md)），内存到 85% 停止受理（[ADR-0034](../adr/0034-gate-memory-watermark.md)）。
- 入口 `maxConnections` 数的是连接不是在途请求，扩副本后连接占满、入口能力反而下降。改为 4096 加空闲超时。
- 盘卡一秒被放大成 5 秒不受理：`Reserve` 超过 1 秒的时限，边车把两个副本一起摘除。异步路径单独给 3 秒（[ADR-0020](../adr/0020-service-protection.md)）。
- 限流问 Redis 超时一次就退回进程内的桶、放宽限额（[ADR-0019](../adr/0019-gateway-rate-limiting.md) 的既定行为）；改为连续失败并持续一段时间才打开。
- 落库 p99 约等于队列上限除以单个分区的落库速率，全局上限管不住单个分区。
- 延迟关单分区内串行，过载时没付款的订单最晚下单 40 分钟后才关；改为 8 个分区并按并发处理。
- binlog、Kafka 用默认保留期时盘没有稳态。改为 binlog 1 天、Kafka 24 小时：CDC 停超过 1 天要重做全量，分区挡住超过 24 小时会丢消息。
- Loki、Collector 默认的重试和队列在 gateway 停 5 分钟时丢约 6 万行日志。
- MySQL 复制停掉时延迟指标是消失而不是变大，告警要按运行状态写。
- 抑制的源告警要“先来后走”，否则恢复时先撤，被压住的漏出来；源上加 `keep_firing_for`。
- 故障注入避开每小时第 5 到 9 分钟：撞上 `recon-hourly` 会误报 critical。
- 直接 `go test` 时对着库的用例全部跳过、仍显示 `ok`，单模块用 `make test MODULES=...`。
- `go.work` 新增模块后各 Dockerfile 要复制它的 `go.mod`，CI 不构建镜像、发现不了。
- 全是数字的提交号会被 `helm --set` 当整数，镜像 tag 用 `--set-string`。
- `make deploy` 之后要再 `make recon-cron`；正式压测前停探针和对账 CronJob。

## 留下没做的事

- 3c：放几天看误报；SLO 大盘没有在 Grafana 里打开看过；`OrderAdmitRateDropped` 在一小时前没有流量时是瞎的（记给阶段 4）。
- 3d：用 3c 的告警场景试跑（计划里未勾）；阶段笔记。
- 3e：`DerivedDataCheckStalled` 没有真实触发；等复查的变更只在内存里，重启会丢；派生端整体落后时复查没有限流；有负载时全量对账对数据库的影响没有量。
- 3b 没查原因的：gateway 堆缓慢上涨；`read_db_1` 舱壁拒绝明显多于另一分片；有货秒杀的更高速率没有量；改保留期后没有重跑长稳。
- 记给阶段 4 的：从库节点掉电后自动重建；Redis Cluster 从库在主库换地址后不自己重连；滚动重启 Kafka broker 期间有下单超时。
- 偶发没查的：Prometheus 发 Alertmanager 有时 `EOF`，连续几次可能误响 critical。

## 主人定过、以后仍然要遵守的决定

- 动集群的验证和故障注入先在阶段计划里登记、拿到同意再做。
- 接受盘的拐点：不做应用层组提交，不换盘；1 亿数据量不做。
- 压测订单不删，回基准状态从灌数后的备份恢复（[ADR-0031](../adr/0031-load-testing-approach.md)）。
- `.env` 里的密钥由脚本读，Agent 只检查变量在不在，不读值。
- CI 上 `TestLandConcurrentRedeliveredShuffled` 因 Redis 超时偶发失败，暂不改；再出现时带记录给主人看。
