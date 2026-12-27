# 阶段 4（故障注入）的进度摘要

2026-11-24 到 12-03，分 4a（准备工具）和 4b（实验）两段。实验的假设、过程和结果在[阶段计划](../plan/phase-4-chaos.md)里。逐次会话的断点没有保留，要查用 `git log -- docs/PROGRESS.md`。

## 做成了什么

### 4a 准备

- 注入分两条路：Chaos Mesh 管外部故障，`pkg/fault`（构建标签 `faults`）管代码缺陷，见[设计 4a](../design/4a-chaos-prep.md)、[ADR-0041](../adr/0041-two-fault-injection-paths.md)、[笔记](../notes/4a-chaos-prep.md)。
- 场景目录 `chaos/`、注入脚本（密封答案、到时恢复、总闸、结束后对账）、Agent 的 pprof 工具；Agent 看不到注入工具。
- 诊断 Agent 的模型后端可换（[ADR-0040](../adr/0040-llm-providers-behind-one-interface.md)、[设计 3d](../design/3d-diagnosis-agent.md)）。

### 4b 场景与盲测（[设计 4b](../design/4b-experiments.md)）

- B0、B1：写场景，在 e2e 里逐个验注入和撤销。进盲测池的要先带负载试过；最后第一档 18 个、第二档 10 个。
- B2 盲测：只做过一次，约 12 分钟后中止，没有结论。
- B3 代码缺陷：goroutine 泄漏、数据竞争、重启后还在的开关等。mutex、block 采样结论是常开（吞吐不变，CPU 多 1.6% 到 2.8%）。
- B4 服务之间：“不雪崩”成立；试出三处设计问题，都改了。
  - 摘除圈不住慢副本：[ADR-0042](../adr/0042-longer-base-ejection-time.md)，`s018` 的失败约 30% 降到约 10%。
  - 低流量时整个 order 被摘除：[ADR-0043](../adr/0043-shard-read-degrade.md)。
  - 落库队头阻塞：[ADR-0044](../adr/0044-submit-partitions-follow-shards.md)，一库坏时好库受理从每秒 7 到 8 回到 23 到 25。
- B5 中间件第一、二档：`s022` 到 `s032`，另加验限流告警的 `s033`。试出账号连接上限（[ADR-0045](../adr/0045-app-account-connection-cap.md)）、订单库内存等问题。

### B5 第三档 T1 到 T6（全部做完）

- T1 停一个 Kafka broker、T2 闸门 Redis 主节点不可达：T1 零失败；T2 6 到 9 秒切换，没有丢预扣、没有超卖。
- T3 Redis 整体不可用：缓存不通请求零失败；闸门不通下单全部 503，通了十几秒恢复。
- T4 闸门内存写满：下单全部 503；结清这类“减占用”的操作也被拒绝，闸门不会自己松动。
- T5 MySQL 主库宕机：
  - `mysql-main` 12 秒回来、业务却影响约 50 秒，改为降级错误加访问时限和熔断（[ADR-0047](../adr/0047-inventory-db-unavailable-is-degraded.md)）。
  - 手工切换丢 81 个事务，3 张已支付订单被超时关单；做了 [ADR-0048](../adr/0048-semi-sync-replication.md)、[0049](../adr/0049-check-payment-before-closing.md)、[0050](../adr/0050-staggered-auto-increment.md)。
  - 复验多出来的事务为 0；半同步每次提交约多 1 毫秒。
- T6 MySQL 磁盘写满：见下面的教训，手册 [mysql-disk-full.md](../runbooks/mysql-disk-full.md)。

### B6 集群和叠加 K1 到 K9（全部做完，数据都没有丢）

- K1 控制面停 10 分钟：102.6 万请求失败 6 个。
- K2 时钟回拨：发号停 90 秒、答 500。改为降级 503，另有 [ADR-0052](../adr/0052-hold-age-on-redis-clock.md)、[0053](../adr/0053-worker-id-lease-per-order-db.md)。
- K3 节点压力：两次把节点拖死，调整软驱逐线后第三轮通过（[ADR-0051](../adr/0051-kubelet-eviction-thresholds.md)）。
- K4 节点间分区：约 85% 请求失败，撤掉 30 秒内恢复（[ADR-0054](../adr/0054-ingress-connect-timeout-and-active-health-check.md)）。
- K5、K5b 节点断电 15 分钟：
  - 一个库的主库断电，两个库下单都停约 2 分半（[ADR-0055](../adr/0055-cdc-pipeline-supervisor.md)、[0056](../adr/0056-dead-peer-detection-and-abort-on-lost-partitions.md)）。
  - `mysql-main` 单实例使下单支付停 16 分钟（[ADR-0057](../adr/0057-mysql-main-replica.md)、[0058](../adr/0058-deferrable-services-priority.md)、[0059](../adr/0059-stale-stock-when-db-unavailable.md)）。
- K6 叠加三种、K7 验 ADR-0056（黑洞连接约 11 秒报错）：通过，没有超卖。
- K8、K9 再断电：K8 有 1955 张受理未落库，修后 K9 降到 97 张（[ADR-0060](../adr/0060-mysql-server-side-keepalive.md)、[0061](../adr/0061-requests-for-n-minus-one.md)）。

### 追加验证 V1 到 V8 和收尾

- V1 应用增量的加锁改法：一批 p99 从 1.40 秒到 198 毫秒（[设计 1d](../design/1d-protection.md) 3.11）。
- V2 调小 `MetadataMinAge` 没有用，撤回；V3 计数器补 0 的开关管用。
- V4 复现 K6b 的 503：leader 逐个接手分区卡过 3 秒时限，另有下面的 DNS 假地址。
- V5 到 V8 连接顶满 30 分钟：连接寿命加抖动、就绪探针走管理端口后不再出现悬崖。
- 故障速查手册第一版 [symptoms.md](../runbooks/symptoms.md)；超卖告警在 e2e 里造真超卖验过。

## Agent 撞上限

数据取自 Agent 的 `GET /runs`，范围是 11-24 到 11-29。

- 共 86 次运行，47 次 `reported_truncated`，47 次全部是撞了 25 轮的上限（`limit_hit=turns`）。
- 费用最高一次 0.044 美元（上限 2 美元），最长 295 秒（上限 600 秒）。
- 没被截断的 37 次平均也用了 20 轮，8 次用到 24、25 轮。
- 被截断的报告都有内容，差在把握：high 5、medium 35、low 7；没截断的是 high 19、medium 18。
- 约 16% 的工具调用是在找指标名和标签名。
- 到第 25 轮时模型还在开新的方向，不是死循环，也不是工具报错。
- 截断最多的是要跨几个组件查的告警（SLO 燃烧、落库熔断、`MySQLDown`、探针），单组件的（磁盘、Job）从不截断。
- 结论：上限 25 轮对这类告警偏低；提示词里没有告诉模型一共多少轮，也没有指标名速查，两头都有份。
- 加到 40 轮会不会更好只有试了才知道。当时什么都没有改，主人定了留到阶段 6 和评测一起做。

## 发现的问题和教训

- 缓存集群六个节点一起重建后，从库可能仍连主库旧 IP、分片实际没有从库；加了后台脚本重新 `CLUSTER REPLICATE`。
- 有主键时 binlog 回放不核对前镜像，UPDATE 冲突会悄悄盖掉（[切换手册](../infra/mysql-switchover.md)已更正）。
- 盘满时主库立刻报错，从库却静静卡住、复制线程仍是 ON；`PURGE BINARY LOGS` 也会挂住，要先删一个旧 binlog。
- 账号级连接上限报 1226 不是 1203，order 不认，导致整个服务被摘除。
- 节点内存压力下页缓存让节点卡在回收里，到不了 kubelet 硬驱逐线，内核 OOM 也不触发。
- `.svc` 结尾的不存在名字被上游代理答成假地址并缓存，broker 会连过去；已在路由器代理上改掉。
- MySQL 内存涨到的高点不还系统（glibc arena）；大事务涨上去的部分，`MALLOC_ARENA_MAX=4` 也不能让它还回来。
- 新加降级原因码时 gateway 要先上线或一起上线，否则被答成 409。
- 盲测防泄漏：镜像 tag、故障文件名、环境变量名都会被 Agent 读到。
- 比较压测延迟要对齐阶段（取第 18 分钟以后），否则盘掉速和超时关单会造出假差异。

## 留下没做的事

- 第一、二档的盲测和复盘；速查手册留给盲测的 24 类还是空的。
- 闸门 Redis 停顿与 order 300 毫秒时限的 b 项（调 AOF 重写），等下一次数据。
- 告警验证 A3：常驻核对和每天全量对账的开销，下次发压时顺带量。
- `ApplyPending` 的改法没有在秒杀档验；丢分区时取消 handler 只有单元测试。
- DNS 改完后没有删 broker Pod 验证别的 broker 是否还连假地址。
- V8 里故障还在时受理为什么自己回来，没有查。

## 主人定过、以后仍然要遵守的决定

- 故障注入和发压先在计划里登记，拿到主人对具体做法的同意；同意只对当次有效。
- 主人不读 `chaos/scenarios/`；中止的那次盲测（`r20261126-154649-1c4e`）不要揭晓。
- 正式注入前稳态压测至少跑 30 分钟；给 Agent 的问题默认不说有压测。
- DeepSeek 的调用放在低谷价格时段。
- 告警是否触发 Agent 由 `.env` 的 `AGENT_WEBHOOK` 控制，故障实验期间默认关（0）。
- A2（为验 `recon-changes` 改长期运行从库的只读开关）不做。
