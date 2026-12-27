# 阶段 0、1（脚手架、订单系统）的进度摘要

2026-11-11 到 11-15。阶段 0 搭脚手架；阶段 1 在本机做出订单系统：下单链路（1a）、高并发（1b）、分库分表（1c）、服务保护与对账（1d）。
逐次会话的断点没有保留，要查用 `git log -- docs/PROGRESS.md`。

## 做成了什么

- **1a 下单链路**：[设计](../design/1a-order-flow.md)、[笔记](../notes/1a-consistency.md)。对外接口规范先行（[ADR-0005](../adr/0005-openapi-spec-first.md)），金额用最小货币单位的整数（[ADR-0006](../adr/0006-money-as-integer-minor-units.md)）。
- **1b 高并发**：[设计](../design/1b-high-concurrency.md)、[笔记](../notes/1b-high-concurrency.md)，Redis 库存闸门、本地消息表、延迟关单、查询缓存（只缓存终态）、受理端背压（按队列长度，只看排队时长压测证明不够）。
  - 决定见 [ADR-0007](../adr/0007-kafka-and-redis-clients.md)、[0008](../adr/0008-outbox-and-events.md)、[0009](../adr/0009-delayed-close.md)、[0010](../adr/0010-query-cache.md)、[0011](../adr/0011-admission-backpressure.md)。
  - 吞吐没有达到数量级提升。
- **1c 分库分表**：[设计](../design/1c-sharding.md)、[笔记](../notes/1c-sharding.md)。
  - 分片：8 个 slot、2 个库，只拆 order（[ADR-0012](../adr/0012-shard-layout.md)）；主从读写分离（[ADR-0013](../adr/0013-read-write-split.md)）。
  - CDC 加商家索引表（[ADR-0014](../adr/0014-cdc-merchant-index.md)）；扩容（[ADR-0015](../adr/0015-shard-expansion.md)）：500 万单带流量 2 库扩 4 库，窗口 9.3 秒，8181 个订单全部落库，校验通过。
  - 冷热归档（[ADR-0016](../adr/0016-cold-archive.md)）：482 万单 8 分 8 秒搬完，从库延迟最大 1 秒；热库磁盘从 2273 MB 到 217 MB（要重建表才回来）；冷库重建分区后 906 MB。
  - 冷的定义是终态且早于 90 天。**上线顺序是硬约束**：先给所有 order 实例配上 `ARCHIVE_DSN`，再第一次运行归档。
- **1d 吞吐**：[设计](../design/1d-protection.md)、[笔记](../notes/1d-protection.md)。
  - 落库分区内按 key 并发（[ADR-0017](../adr/0017-keyed-concurrent-consume.md)）：316 升到 686 单/秒见顶，瓶颈是 `sku_stock` 热门行的行锁。
  - MySQL 库存异步扣减（[ADR-0018](../adr/0018-async-stock-deduction.md)）：并发 8 时 642 到 789，16 时 686 到 870；放宽刷盘后约 1050 单/秒。
  - 代价：MySQL 从“阻止超卖”变成“发现超卖”。经 Kafka、order 不再调 Reserve 的方案 B 没做。
  - 商家索引按批写：批大小 500 时测试库上 4.8 万行/秒，之前逐条并发是 7600 到 9000。
- **1d 保护**：
  - 网关限流（[ADR-0019](../adr/0019-gateway-rate-limiting.md)）。从本机压网关忘了关限流，现象是吞吐上不去或随机 429。
  - 服务间熔断和并发隔离用每服务一个 Envoy 边车（[ADR-0020](../adr/0020-service-protection.md)）：边车让受理 p50 多 0.7 毫秒、p99 多约 15 毫秒，落库吞吐不变。
  - 降级与优雅启停（[ADR-0021](../adr/0021-degradation-and-lifecycle.md)）；故障注入脚本 `make fault`，14 个场景。
- **1d 对账**（[ADR-0022](../adr/0022-reconciliation-hash-tree.md)）：摘要在库里算的基数树。
  - 490 万行无差异时树 4.8 秒、全量归并 7.8 秒；9612 行均匀散布的差异打中 95% 的节点，树反而比归并慢。交叉点取决于差异落在多少个节点里。
  - `recon -since` 做增量对账：本机 `index` 全量 4.7 秒，`-since 26h` 0.27 秒。
- **1d 埋点**（[ADR-0023](../adr/0023-instrumentation.md)）：1% 采样开销量不出来，全量采样落库吞吐低约 7%。
  - 落库慢的那约 54 毫秒不在 order 进程里，是一次落库约 30 次往返乘以本机每次往返的代价，加上偶发 200 毫秒 TCP 重传的长尾。

## 发现的问题和教训

### 真实缺陷

- 迁移没有锁（注释说有）且不可重入：改用 `GET_LOCK` 会话锁和 `IF NOT EXISTS`。
- 连接池合计超过 `max_connections`（151）：按库限制池大小。
- sweeper 没有按 slot 的时限，一个库挂起拖住另一个库。
- 背压在落库完全停住时周期性重新放行：认领记心跳，停滞时只放探测订单。
- 受理脚本被 Redis 客户端重试后不发落库消息，订单凭空消失（1b 起就有）。
- `redisx` 的客户端默认不遵守 ctx 截止时间，要开 `ContextTimeoutEnabled`。
- 支付结果消费者在围栏期间 1.5 秒后进死信。
- 异步扣减后可售数可以为负，预热失败、对账失效；应用者按 id 加锁扫描不是快照，会误报超卖。
- 过载时闸门调用成批超时、熔断器打开（[设计 1d](../design/1d-protection.md) 8.18）：
  - 根因是查询占满闸门的连接池，加上一次约 300 毫秒的停顿让“连续 5 次”一下满足。停顿来自哪里没有查到。
  - 修法：展示读限名额、连接池加大、熔断器加 `MinFailureSpan`。修后重试从每轮 380 到 750 次降到 0 到 5 次。
- chaos 回收数偏高与分片无关。推断（没有直接量到）是 `kill -9` 不退出消费组，新实例要等旧会话过期，而 chaos 的回收宽限期只有 5 秒。
- 分布式锁的加锁脚本被重试时调用方以为没拿到锁。后来已改，见 [ADR-0088](../adr/0088-idempotent-gate-adjust-and-pool-handshake.md) 的补充。

### 教训

- 引入没用过的组件，先用最小的探测把行为跑出来再写设计：Envoy 单实例下摘除不生效、慢下游不计入摘除，都是跑出来才知道的。
- 客户端库的默认行为（会不会重试、时限从哪来）要读源码确认。子 Agent 报告里“待核实”的提醒值得逐条查。
- 两处时限不能相等：调用方先放手就不计入摘除。进程里的时限等于边车的数加 500 毫秒。
- 一层保护的输出是另一层的输入：降级返回 `UNAVAILABLE` 会让边车把整个服务摘掉。
- 并发测试本机通过不说明什么；论证“不会发生”时要分清一致性读（快照）和加锁读（不是快照）。
- 值的取值范围变了（可售数可以为负），要过一遍所有读者。改坏验证时测试没失败，说明那条性质没有被断言。
- `DELETE` 走不了索引就是带锁的全表扫描，会挡住所有写入：先不加锁读出主键，再按主键删。
- 性能对比先确认基线自己没有被写慢；量之前想清楚自变量是什么。
- 给“什么算成功”下定义要想反例：落库健康第一版把“消息处理完了”当成功，被 sweeper 置为失败的订单也算了进去。
- 在模块目录里直接跑 `go test`，集成测试会全部跳过、看起来通过。要用 `make test MODULES=$PWD/<模块>`。
- 过滤测试输出时要留着 `build failed` 和每个包的 `ok`，否则编译失败也会像通过。
- `pkill -f <脚本路径>` 会连带杀掉命令行里出现该路径的其他 shell，要按进程号杀。
- MySQL 9.7 客户端在 `-e` 里不认 `\G`，用 `-E`。

## 留下没做的事

- 读路径和分片
  - 读模式的定量对比挪到阶段 3；按用户的列表固定读主库。
  - 多个 order 实例滚动切换扩容没有验证；CI 和 e2e 只跑 2 个库。
  - 造数进度表不跟 slot 走，扩容后不能用原参数续灌。
  - `GET /orders/{id}` 不返回失败原因；多商家订单受理时不拒绝，落库时才失败。
- 归档和 CDC
  - 归档后自动重建分区没做；归档任务没进 `scripts/chaos.sh`，限速和等从库的路径没有自动化测试。
  - `load verify` 第 4 到 15 项只读热库，长期运行的环境里会把已归档订单当成不存在。
  - CDC 和 orderindex 没进 chaos 的击杀名单。
  - 故障切换时要验证行版本号的前提：CDC 的源就是被提升的那个从库（ADR-0014）。
- 一致性和保护
  - `closed` 结局 CI 覆盖不到“支付对关单”的竞争；支付时限从受理起算，落库排队会挤占支付窗口。
  - 支付结果无限重试的消费者配置（`MaxAttempts`）没有测试。
  - inventory 的 `00001_init.sql` 和 payment 的 `00002_outbox.sql` 中途被杀后不可重入。
  - 受理超时后清理和受理乱序留下的占用（要改闸门脚本）。
  - 闸门脚本出错和 Redis 连不上分不开、payment 的扫描错误：数据损坏时会永久挡住分区。
  - inventory 进程里的闸门没有熔断器；`Retry-After` 固定 5 秒。
- 可观测和测试
  - `make fault` 没进 CI，也没抽查指标；遥测后端长时间不在时的表现没跑过。
  - cdc 发 Kafka 没有 span；orderindex 的 `ListMerchantOrders` 错误映射。
- 没有查到根因的偶发失败（再出现时留完整输出）
  - `pkg/mysqlx` 的 `TestMigrateConcurrentOnEmptyDB` 报 `missing zero version migration`。关系到多实例同时在空库上启动，再出现时先看失败的是不是第一个拿到锁的迁移。
  - `pkg/cache` 的 `TestConcurrentColdKeyLoadsOnceInProcess`、order 的 `TestSubmitConcurrentWarmUpIsCoalesced`、`pkg/lock` 的 `TestExperimentNaiveDelDeletesOthersLock`。
  - CI 的 `envoy` job 一次无输出失败（已改成失败时打印完整输出）；`make fault` 之后紧接着的 `make e2e` 失败一次。

## 主人定过、以后仍然要遵守的决定

- 闸门的 Redis 不可用时拒绝下单，不退回数据库扣减。
- 熔断不用 sentinel-go（停更五年），服务之间用 Envoy 边车。
- 对账只有商家索引可以自动修复；闸门和 MySQL 的库存不纳入，维持 inventory 的 `reconcile`。
