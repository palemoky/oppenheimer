# 阶段 9、10 和之后（风控、位置服务、12-26 的优化）的进度摘要

2026-12-21 到 12-28：阶段 9 风控、阶段 8 留下的问题、阶段 10 的运维地图和配送进展，一轮优化，文档整理和代码简化。
逐次会话的断点没有保留，要查用 `git log -- docs/PROGRESS.md`。

## 做成了什么

### 阶段 9 风控（[计划](../plan/phase-9-risk.md)、[小结](../notes/9-risk.md)，PR #53 到 #57）

- 9a（[设计](../design/9a-risk.md)，ADR [0074](../adr/0074-risk-sync-check-at-gateway.md)、[0075](../adr/0075-risk-rule-engine.md)、[0076](../adr/0076-risk-lists-and-windows.md)）：risk 服务接在下单、领券、支付之前。
  - 一次决策约 115 到 127 微秒，几乎全是一次 Redis 往返。
- 9b（[设计](../design/9b-risk.md)，ADR [0077](../adr/0077-risk-event-features-and-replay.md)、[0078](../adr/0078-risk-verify-token.md)）：事件喂的实时特征、离线回放、验证凭证、攻击脚本。
  - 集群上带攻击的一轮：攻击用户拦到 98.4%（请求 61.7%），3.6 万个正常用户误杀 0。本机那轮按请求误杀 6.2%（热点用户造成），两个都不是真实误杀率。
- 故障实验 R1 到 R4：降级按设计走，下单和支付没有一笔因为风控失败。
  - 变慢比全挂恢复得慢（摘除时长按次数累加）；`redis-risk` 不可用时调用方无感。
  - 关掉风控，下单入口中位数从 42 毫秒到 19 毫秒。
- 过载时的保护：`maxEjectionPercent` 改 50（[ADR-0079](../adr/0079-risk-ejection-cap.md)），没过风控的下单从 57% 到 8.5%；risk requests 提到 300m 加边车 100m（[ADR-0080](../adr/0080-risk-cpu-requests.md)），到 0.11%，这一跳中位数 42 到 14 毫秒。

### 阶段 8 留下的问题（[计划](../plan/phase-8-coupon.md)、[小结](../notes/8b-coupon-claim.md)）

- 过载时调闸门慢：`redis-gate` 在满载节点上抢不到 CPU，加大连接池没有用。风控接进领券后，容量从每秒 2000 出头降到 2000 以下。
- 强杀闸门主库：零丢失，7.4 秒切换。
- coupon 断库 3 分钟：10921 人得到 200 却没有券（占用被回收任务还掉）。改成落库跟不上时不回收（[ADR-0082](../adr/0082-coupon-reaper-waits-for-landing.md)），重做一个没丢。
- 背压数不到超过 130 秒的老占用：索引保留改成一小时，恢复后背压马上拒绝。
- 断库后批次行锁约 210 秒才放开：MySQL 加 `tcp_retries2=6`（[ADR-0083](../adr/0083-mysql-tcp-retries2.md)），降到 26 到 28 秒。

### order 的回收任务

- 同样按 ADR-0082 改。同样的断库（order 到订单库丢包 3 分钟），阶段 4 回收了 254 张受理了的订单，这次是 0。

### 阶段 11

- Go 业务代码里没有热点（CPU 在系统调用、调度、OTel、Redis 往返上，GC 约 2%），收益不大，搁置（[ADR-0084](../adr/0084-rust-targets-and-comparison.md)）。

### 10c 运维地图（[计划](../plan/phase-10-lbs.md)、[ADR-0085](../adr/0085-ops-rider-map.md)，PR #63、#69）

- location 管理端口上的 `/ops/map`，不经过入口。骑手多时用 `ZCOUNT` 按 GeoHash 格子计数，不超过 2000 人时逐个给。
- 1.2 万名骑手、10 分钟：上报 144 万次，p99 10.6 毫秒；地图占 `redis-geo` 命令时间 0.3%，不用缓存。
- #69 叠了门店、配送范围、派单连线三个图层。

### 10d 配送进展（PR #64、#66）

- 先做轮询（[ADR-0086](../adr/0086-user-rider-tracking.md)）：用户接口返回门店、目的地和骑手位置，改了“用户接口里没有坐标”的约定；日志仍然没有坐标。
- 再做 SSE（[ADR-0087](../adr/0087-delivery-stream-sse.md)）：连接留在 gateway，每副本每 2 秒攒批问 location，入口单独一条规则。
  - 每连接约 70 KiB，一个副本到 2000 条上限约 180 MiB。2000 条开着滚动 gateway，2110 次重连 2 到 5 秒内全部成功。

### 12-26 的一轮优化（PR #65 到 #70）

- 入口滚动时的 41 秒 503：路由规则条数变了，上游集群按规则序号改名，健康检查失败后 60 秒才重试。固定规则顺序（[ADR-0054](../adr/0054-ingress-connect-timeout-and-active-health-check.md)、[runbook](../runbooks/ingress-gateway-5xx.md)）。
- 告警：`IngressGateway5xxHigh` 写死 `rule/0` 失明，已修；`RiskBlockedTrailLost` 是误报；领券断库时大量 503 没有告警，加了 `CouponClaimUnavailable`。
- order 清扫任务置失败前也看“落库跟不上”的记号（[ADR-0082](../adr/0082-coupon-reaper-waits-for-landing.md) 补充）。
- #67：SSE 慢客户端断开的原因记成了 `client`，应为 `slow`（gin 的 `Flush` 吞了写错误）。
- #68、#70：`gate.Adjust` 和加锁改成幂等，`redisx.Open` 等连接握完手（[ADR-0088](../adr/0088-idempotent-gate-adjust-and-pool-handshake.md)、[笔记](../notes/redisx-warmup-and-retry.md)）。#69、#70 已上集群。
- 偶发失败的测试 12-26 修了一轮；`TestFlashSaleNeverOversells` 之后在 CI 上又失败过一次，原因没有查到（见 [PROGRESS](../PROGRESS.md)）。

### 12-27 的文档整理（PR #72）

- `docs/` 压了一遍：`progress/` 每阶段一页，`plan/` 里做完的阶段只留结论和数字，`infra/cluster-state.md` 改成按组件写现状；`design/`、`notes/` 的正文没有动。
- “只记结论，不记流水”的规则写进了 `AGENTS.md` 的“结束时”。

### 12-28 的代码简化（PR #73）

主人让审查代码、把实现改得更短更好懂。全仓库非测试的 Go 代码约 9.8 万行，用复杂度和重复度的检查扫了一遍，细读了排在前面的几处，做了五项；Go 文件合计少了约 350 行，另加 `pkg/envx` 265 行（含测试）。

- **配置加载**：`pkg/envx` 的 `Reader` 把“读、判错、判范围”收进一次调用，只记第一个错误。九个服务的 `loadConfig` 改成一个变量一行；order 的从 271 行变成读变量 102 行加 `config.validate` 54 行（变量之间的约束都在后者里）。各服务自己的 `envInt`、`envDuration`、`splitList` 删掉了。列表的报错只说第几项、不带值（DSN 里有密码）。
- **topic**：`kafkax.DeclareTopics` 用一个临时连接声明 topic，`TopicSpec.DLQPartitions` 带出死信 topic；order 启动时的四个管理连接（建 topic 一个、读三个 topic 的分区数各一个）合成一个。
- **事务的结果用返回值带出来**：订单（`transition`、申请退款、退款答复、支付结果）、券（锁、核销、释放、退款）、库存（预占、确认、释放）、支付（退款）共 12 处，原来都在会重做的事务闭包开头把外面的变量清零，漏一处就把一次被回滚的尝试的结果带出去。现在用各服务的 `inTxValue`（泛型方法）和 `mysqlx.InTxValue`，没提交就是零值。
- **拆函数**：`HandlePaymentEvent` 从 155 行变成 41 行加 `applyPayment`（事务体）、`paymentDisposition`（纯函数，决定接受还是退款，有表格测试）、`markPaid`；券的 `lock` 拆出 `replayLock`、`lockCoupons`，`InsertLockOrLock` 自己把已有的记录读出来（`lock`、`release` 不再各写一遍“撞了唯一键之后再锁再读”）。
- **注释**：讲经过的句子（原来是多少、哪天的哪次实验）删掉或改成现在时，只删文档里已经有的；理由和数字都留着。
- 12-28 部署到了集群（八个服务、cdc、对账，镜像 `a4b32cf`），启动和探针都正常。

### 运维

- 镜像仓库清理过，规则和做法见 [cluster-state](../infra/cluster-state.md)。
- 节点重启后缓存 Redis 的主库会挤到一个节点上。逐台重启时每台之间跑 `redis-cache-pairing.sh check`，见 [node-reboot](../runbooks/node-reboot.md)。

## 发现的问题和教训

- 一过载风控就被摘除，系统最忙时反而没有风控；要限制摘除比例并给够 CPU。
- CI 上 300 并发把风控顶过 0.1 秒，风控被摘除，领券 503；这一跳的并发上限 128 也被占满过，改成 1024。
- 决策留痕把 50 毫秒时限放在 Kafka 发送的 ctx 上，会连累同分区的记录；改成后台发送、决策只等 50 毫秒。
- 回收任务不能假设“没人认领的占用活不过宽限期”：ADR-0082 打破它后，恢复后 30 秒多放进 1.18 万人。
- MySQL 手里有未确认数据时 keepalive 不起作用，归重传定时器管，死连接会一直拿着行锁。
- k6 的重试会把过载时的拒绝放大到三倍请求量。
- go-redis 会重发回复超时的命令：非幂等脚本执行两遍，调用方看到成功。
- `order.order-close-delay` 积压 900 左右是常态（探针每秒 1 单，900 秒到期），不是卡住。

## 留下没做的事

- risk 的窗口计数重发时仍会多数一次；`Reject`、`ReturnIfUnclaimed` 时限放长后的返回值问题只写了注释（ADR-0088）。
- 入口待命 Envoy 的 60 秒健康检查窗口没有解决。
- 12000 骑手压测开头第一秒有 90 次上报失败，原因没有查。
- #65 的三处新行为在集群上没有触发过；换了服务之后 `make cluster-e2e` 没有跑。
- `chaos.sh`、`bench.sh` 全套副本放不下，只能降副本跑；bench 降副本的数不能和阶段 2 的比。
- SSE 的看板和告警没有做。
- 12 份判分的抽查推后了。
- `loadtest.sh recon` 不带券的库；`preflight` 的消费延迟一项常态不过（各轮带 `ROUND_SKIP_PREFLIGHT=1`）。
- 下一个阶段没有定。

### 12-28 的代码简化留下的

- risk 的 `KAFKA_BROKERS` 还用自己的 `splitList`：`TestLoadConfigOverrides` 要求结尾多一个逗号也接受，和 `envx.List` 的规则相反，改哪边没有定。它的注释和日志说“不设就不记决策”，实际不设时用的是默认地址 `127.0.0.1:9092`，只有设成 `","` 才是不记。
- 没有改成返回值的三处：location 的派单库（`dispatch/store.go` 的 `Expire`、`Fail` 等）、coupon 的 `store.grant`、coupon 的 `claim`（同一个闭包先后交给两条路径用）。前两处的事务不重做，出错时已经手工清零。
- 库存的 `release` 还是“`InsertReservationOrLock` 之后再锁再读”，没有照券的那样合成一个方法。
- 各服务的配置不一致的几处，只记下、没有动：`ORDER_EVENTS_CONCURRENCY` 在 coupon、inventory、payment、location 都没有上限（注释说要和连接池配合）；`DRAIN_DELAY` 在 orderindex 是迁移和连 Kafka 之后才读的，cdc 不读；`REDIS_POOL_SIZE` 只有 order、coupon 能配；recon 的 `splitDSNs` 不拒绝空的一项；coupon 的 `run` 里停止顺序的注释把“再 gRPC、HTTP”写了两遍。
- 券的 `landTx`（认知复杂度 50）没有拆：已经按三段写了，注释也对应，拆了收益不大。

## 主人定过、以后仍然要遵守的决定

- 上集群的同意只对当次有效。
- 两条事件喂的规则保持观察模式，不改成生效（照现在的阈值会把正常请求的误杀抬到 15%）。
- 入口的 EnvoyPatchPolicy 先不开。
- 阶段 11 先不做。
- 风控名单确认不了时，只有 IP 黑名单按没命中算，用户、设备、地址不动（[ADR-0076](../adr/0076-risk-lists-and-windows.md)）。
