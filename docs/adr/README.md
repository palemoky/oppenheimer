# 架构决策记录（ADR）

每个影响架构或难以回头的决定写一篇，文件名 `NNNN-简短标题.md`。

模板：

```markdown
# ADR-NNNN：标题

- 状态：提议 / 已采纳 / 已废弃（被 ADR-XXXX 取代）
- 日期：YYYY-MM-DD

## 背景
要解决什么问题，有哪些约束。

## 决定
选了什么。

## 备选方案
考虑过什么，为什么没选。

## 后果
带来的好处、代价，以及什么情况下应该重新评估。
```

## 索引

| 编号 | 标题 | 状态 |
|---|---|---|
| [0001](0001-k3s-on-kvm.md) | 在 KVM 虚拟机上用 k3s 搭集群 | 已采纳 |
| [0002](0002-app-level-sharding.md) | 应用层实现分库分表 | 已采纳 |
| [0003](0003-no-heavy-framework.md) | 不使用重型微服务框架 | 已采纳 |
| [0004](0004-opentelemetry.md) | 用 OpenTelemetry 做埋点标准 | 已采纳，细节待验证 |
| [0005](0005-openapi-spec-first.md) | 对外 HTTP 接口用 OpenAPI 规范先行 | 已采纳 |
| [0006](0006-money-as-integer-minor-units.md) | 金额用最小货币单位的整数表示 | 已采纳 |
| [0007](0007-kafka-and-redis-clients.md) | Kafka 客户端用 franz-go，Redis 客户端用 go-redis | 已采纳 |
| [0008](0008-outbox-and-events.md) | 用本地消息表（outbox）加 Kafka 做服务间的最终一致 | 已采纳 |
| [0009](0009-delayed-close.md) | 超时关单用固定时长的延迟 topic，扫表兜底 | 已采纳 |
| [0010](0010-query-cache.md) | 查询缓存用旁路模式，只缓存不会再变或旧了也无所谓的数据 | 已采纳 |
| [0011](0011-admission-backpressure.md) | 异步下单的受理端按队列长度做背压 | 已采纳 |
| [0012](0012-shard-layout.md) | 订单分片布局为 8 个逻辑分片、2 个库，表名带全局分片号 | 已采纳 |
| [0013](0013-read-write-split.md) | 读写分离按“展示读走从库”划分，读己之写用写前标记加 GTID 等待 | 已采纳 |
| [0014](0014-cdc-merchant-index.md) | 商家维度查询用自研的 Go CDC 同步到索引表，从从库读，靠行版本号做幂等 | 已采纳 |
| [0015](0015-shard-expansion.md) | 成倍扩容用从库提升，切换时改表名做围栏；库数由配置决定并由库内元数据校验 | 已采纳 |
| [0016](0016-cold-archive.md) | 冷订单按订单号里的时间归档到独立的压缩库，先写冷、校验、再删热 | 已采纳 |
| [0017](0017-keyed-concurrent-consume.md) | 消费者在分区内按 key 并发，提交连续前缀 | 已采纳 |
| [0018](0018-async-stock-deduction.md) | MySQL 侧的库存计数改为异步合并更新，闸门是防超卖的唯一关口 | 已采纳 |
| [0019](0019-gateway-rate-limiting.md) | 网关用令牌桶限流，按 IP 在进程内、按用户和接口在 Redis 里 | 已采纳 |
| [0020](0020-service-protection.md) | 服务之间的熔断和并发隔离用 Envoy 边车，时限逐跳收紧，同步链路不重试 | 已采纳 |
| [0021](0021-degradation-and-lifecycle.md) | 闸门不可用时拒绝下单而不退回数据库扣减；依赖不可用时消息不进死信；就绪和存活分开 | 已采纳 |
| [0022](0022-reconciliation-hash-tree.md) | 对账用订单号上的基数哈希树，摘要是行哈希的和，在数据库里算 | 已采纳 |
| [0023](0023-instrumentation.md) | 埋点：链路过 outbox 靠表里的一列，异步一跳以父子为主，指标走 OTLP | 已采纳 |
| [0024](0024-tempo-for-traces.md) | 链路后端用 Grafana Tempo，不部署 SkyWalking（修改 ADR-0004） | 已采纳 |
| [0025](0025-envoy-gateway-and-metallb.md) | 集群入口用 Envoy Gateway 加 MetalLB，不用 ingress-nginx 和 k3s 自带的入口 | 已采纳 |
| [0026](0026-k3s-datastore-and-bundled-components.md) | k3s 用内嵌 etcd；保留 flannel（暂定）、CoreDNS、local-path，禁用 Traefik 和 ServiceLB | 已采纳 |
| [0027](0027-mysql-statefulset-not-operator.md) | 集群上的 MySQL 用手写的 StatefulSet，不用 Operator | 已采纳 |
| [0028](0028-worker-id-lease.md) | 发号器的节点号从 MySQL 租，唯一性靠互不重叠的时间区间 | 已采纳 |
| [0029](0029-istio-sidecar-mesh.md) | 服务之间的流量治理迁到 Istio，用边车模式；默认的重试必须关 | 已采纳 |
| [0030](0030-observability-backends.md) | 可观测后端的部署：两层 Collector、单体后端加本地盘、放在 server 节点、头部加尾部采样 | 已采纳 |
| [0031](0031-load-testing-approach.md) | 压测的做法：k6 开环发压、压长期运行的那一套、号段标记不做影子库表、不从 OpenAPI 生成客户端 | 已采纳 |
| [0032](0032-replica-relaxed-durability.md) | 订单库的从库提交时不逐次刷盘；落盘方式跟着角色走，主库永远每次落盘；从库的节点掉电后重建 | 已采纳 |
| [0033](0033-idempotency-key-ttl.md) | 闸门里的幂等键只留 1 小时：它是捷径不是依据，保留时长是一条容量公式，下限是支付时限 | 已采纳 |
| [0034](0034-gate-memory-watermark.md) | 闸门内存到水位（85%）时停止受理：留出余量给认领和回收；每个实例在进程里每秒采样，不放进 `Hold` 的脚本 | 已采纳 |
| [0035](0035-overload-corrections.md) | 过载压测查出的四处修正：限流连续失败 5 次才退回进程内；延迟关单的 topic 8 个分区；受理的队列上限按单个分区的落库速率算（1250）；gRPC 客户端的拒绝不算出错，采样的“出错”“慢”加每秒上限 | 已采纳 |
| [0036](0036-per-partition-backlog-and-concurrent-delay.md) | 受理的队列上限按落库的分区各数各的（闸门里另记一份可以重建的索引，上限 ÷ 速率就是最坏的等待）；延迟消费者在队首到期之后按 key 并发（等到期放在分发那一步） | 已采纳 |
| [0037](0037-slo-and-burn-rate-alerts.md) | SLO 用 7 天窗口和三档多窗口燃烧率告警，规则手写；429 不算坏；平时的流量由常驻探针提供；Alertmanager 的配置不用 `AlertmanagerConfig`；支付可用性是后加的第五个 SLO | 已采纳 |
| [0038](0038-diagnosis-agent-own-loop.md) | 诊断 Agent 自己写循环（Messages API，历史收在接口后面只能追加）；上限是软的，撞到之后用已有证据交报告；报告经 `submit_report` 交，证据由程序按步骤号从运行记录里渲染 | 已采纳 |
| [0039](0039-reconciliation-by-scenario.md) | 对账按数据的性质拆三类，各用一个不靠时间容差的判据：钱用支付单的状态，库存用一个一致性快照（总量守恒交给 CHECK），派生数据用行的版本号跟着 CDC 的变更核对；逐行的树留作下钻和独立的一路 | 已采纳 |
| [0040](0040-llm-providers-behind-one-interface.md) | 诊断 Agent 的模型后端按配置选（Claude、DeepSeek、OpenAI、任何 OpenAI 兼容的服务）；Claude 之外只有一个手写的薄适配器，各家是它的预设；历史按原始 JSON 存、回复原样放回；用量换成一个口径；表里没有价的模型必须显式给价 | 已采纳 |
| [0041](0041-two-fault-injection-paths.md) | 故障注入分两条路：外面能造的用 Chaos Mesh，代码缺陷用预埋的开关（`pkg/fault`）；有缺陷的实现放在业务包里、用构建标签 `faults` 隔离、不露痕迹；开关必须带 ttl；三道检查保证它不烂也不漏进平时的构建 | 已采纳 |
| [0042](0042-longer-base-ejection-time.md) | 边车的基础摘除时间从 5 秒加到 30 秒：5 秒圈不住“活着但慢”的副本（倍数每秒减一，摘除没有记性）；代价是误摘的后果变成 6 倍，所以不该算服务失败的错误不能是 5xx | 已采纳 |
| [0043](0043-shard-read-degrade.md) | 一个订单库的主库不通时，它上面的查询答降级错误而不是 5xx：读的时限比调用方边车的路由超时短、失败答 `ORDER_SHARD_UNAVAILABLE`、每个库一个熔断器；否则流量低时调用方会把整个 order 摘掉 | 已采纳 |
| [0044](0044-submit-partitions-follow-shards.md) | 落库消息的分区跟着订单库走（`分区 = slot % 分区数`）：一个订单库不可用时，原地重试的消息只卡住它自己的分区，另一个库的落库和受理不受牵连；2026-11-30 起支付结果、延迟关单两个 topic 也这样分 | 已采纳 |
| [0045](0045-app-account-connection-cap.md) | 应用账号 `app` 的连接数设上限（`max_connections − 20`）：应用把连接顶满时撞到的是账号的上限（1226），exporter、复制和人还连得上，`MySQLConnectionsHigh` 才看得见；没选每个服务一个账号 | 已采纳 |
| [0046](0046-spatial-index.md) | 附近的门店用 GeoHash 前缀查 MySQL（中心格加周围 8 格，再按距离过滤），骑手的位置用单独的不持久化 Redis 上的 GEO 加一个记上报时间的有序集合；MySQL 空间索引、H3、门店放 Redis GEO 只做对比，S2 不做 | 已采纳 |
| [0047](0047-inventory-db-unavailable-is-degraded.md) | inventory 唯一的库连不上时答降级错误 `INVENTORY_UNAVAILABLE` 而不是 `INTERNAL`：两个副本一样坏时摘除没有地方可挪流量，只会在库恢复后多挡 30 秒（实测库停 12 秒、业务失败 50 秒）；光改错误码不够（连着旧 Pod 的连接是挂住的，边车先超时），要自己设比边车短的时限加熔断器，改完实测不再被摘除 | 已采纳 |
| [0048](0048-semi-sync-replication.md) | 两个订单库开半同步复制（`AFTER_SYNC`），从库 1 秒不应答退回异步并告警：只有一个从库，不退回等于把可用性砍半；开关跟着角色走；从库落盘放松、两处同时出事不管 | 已采纳，没有上线 |
| [0049](0049-check-payment-before-closing.md) | 超时关单前先问支付服务：有成功的支付就按它走一遍处理支付结果的逻辑（幂等），订单变成已支付；问不到就不关。起因是切换演练里“已支付”的事务丢了、订单被超时关单 | 已采纳，没有上线 |
| [0050](0050-staggered-auto-increment.md) | 一主一从的 MySQL 按序号错开自增步长（步长 2，序号 0 发奇数、序号 1 发偶数）：主库换人之后新主库发的号不和旧主库没复制出去的撞；没选把 outbox 主键换成发号器的号 | 已采纳，没有上线 |
| [0051](0051-kubelet-eviction-thresholds.md) | kubelet 的内存驱逐线从 200Mi 提到硬线 1Gi、软线 2500Mi 持续 30 秒：节点“可用”的内存几乎全是页缓存，实测 `MemAvailable` 约 1.0 GB 时节点突然卡死，到不了 200Mi（也到不了 1Gi，实际只有软线起作用）。代价是每个节点可分配内存少 824Mi | 已采纳，已上线；改后的软线 2026-12-01 验过（驱逐时离卡死点约 1.3 GB） |
| [0052](0052-hold-age-on-redis-clock.md) | 未认领的占用存在了多久按 Redis 的时钟算（登记和回收的判断同一口钟）：原来受理方和回收方各用各的时钟，时钟差超过 1 分钟时回收任务会收走刚受理的订单。同一轮：时钟回拨答降级而不是 500，延迟关单去掉重试上限 | 已采纳，2026-12-01 上线 |
| [0053](0053-worker-id-lease-per-order-db.md) | 订单号的节点号按订单库各租一个（每个库管 16 个号的一段），给哪个库的用户发号就用哪个库上的：库 0 不再是所有下单的单点。上线分两步，先上代码、再开开关 | 已采纳，2026-12-01 上线，集群上开关开着（代码里默认关） |
| [0054](0054-ingress-connect-timeout-and-active-health-check.md) | 入口对 gateway 加 1 秒连接超时和主动健康检查（每秒探 `/healthz`，3 次不通就不选它），网格的规则加 1 秒连接超时：节点分区时一半端点“连得上但不通”，原来失败的是八成五。没选被动摘除：gateway 降级时答的 503 会让两个副本一起被摘 | 已采纳，2026-12-01 上线；没有用分区重验 |
| [0055](0055-cdc-pipeline-supervisor.md) | cdc 的每条流水线由监督者包着，失败后在进程内退避重启（1 秒起翻倍、封顶 30 秒），不再让进程退出：节点断电实验里库 1 的位点续不上，把库 0 的索引同步也拖停了。代价是失败的流水线不再让 Pod 崩溃重启，靠 `CDCPipelineMissing` 和 `cdc.pipeline.failures` 发现 | 已采纳，2026-12-02 上线；同一天的 K5b 里验了：一条流水线每 30 秒失败一次，另一条照常 |
| [0056](0056-dead-peer-detection-and-abort-on-lost-partitions.md) | 数据库连接调紧 TCP keepalive 并设 `TCP_USER_TIMEOUT`，对端断电、丢包时约 11 秒内报错（原来一条 `COMMIT` 等了 150 秒），另加 60 秒读超时、10 秒写超时兜底；消费者丢分区时取消在途的 handler，不再等它做完才重新入组。没有只用几秒的读超时：它分不清对端没了和语句本来就慢 | 已采纳，2026-12-02 上线；连接一侧在节点上量过（9.4 秒、11.4 秒，对照 40 秒仍挂着），丢分区取消只有单元测试 |
| [0057](0057-mysql-main-replica.md) | `mysql-main`（库存、支付、商家索引、冷库）加一个从库，半同步、手工切换，和订单库同一套做法；为放下它给 `k3s-agent-1` 加 1 GiB 内存。节点断电实验里它是单实例，下单和支付停了 16 分钟。没有降它的内存来腾地方，没有把从库放在 `k3s-server` | 已采纳，2026-12-02 |
| [0058](0058-deferrable-services-priority.md) | gateway、order、inventory 用略高、不抢占的优先级（`service-order-path`，100，`preemptionPolicy: Never`），一个工作节点装不下全部服务时先于 payment、orderindex、cdc 调度。当天先做成的是把后三个调到 -100、允许抢占；抢占从没发生过，风险却落在平时的发布上，所以换了。只决定先放谁，不增加容量 | 已采纳，2026-12-02 上线 |
| [0059](0059-stale-stock-when-db-unavailable.md) | 库存的库不通时，查库存答进程里记着的上一次的数（最多旧 10 分钟），响应带 `stale: true`，有降级开关。节点断电实验里库 16 分钟不在，1 秒的查询缓存挡不住，查库存全部 503。只影响展示用的读，下单不读这里。记在进程里不放 Redis：降级的路不该再多一个依赖 | 已采纳，2026-12-02；K8 里验了（答了约 1.54 万次旧数） |
| [0060](0060-mysql-server-side-keepalive.md) | MySQL 的 Pod 把 TCP keepalive 调成空闲 10 秒、每 3 秒探一次、3 次，约 19 秒清掉断了电的客户端留下的连接、事务和行锁（内核默认要两个多小时）。第三次节点断电里一个分区因此卡了 15 分钟。没有让应用去杀占锁的事务，没有用 `wait_timeout` | 已采纳，2026-12-02 |
| [0061](0061-requests-for-n-minus-one.md) | 业务服务、边车、入口 Envoy 的 CPU requests 统一乘约 0.65，MySQL 的内存 requests 降到 2304Mi（limits 不变）：让一个工作节点的 requests 放得下另一个节点的副本。代价是 requests 不再等于拐点处的用量，节点可以超卖内存；拐点没有重压 | 已采纳，2026-12-02 |
| [0062](0062-agent-eval-concurrent-contestants.md) | 评测诊断 Agent：一次故障注入里在 Mac mini 上并发跑多个配置各 3 遍，问题和开始时刻由流水线定；判分离线做、判分器先对着参照标注校验；28 个场景现在就分成开发集 20 和留出集 8。注入贵（半小时一个）、诊断便宜（几美分），所以把便宜的一头做宽。代价：参赛者不是线上那个进程，参照标注是主会话给的不是人给的，只分辨得出大的差别 | 已采纳，2026-12-03 |
| [0063](0063-retrieval-on-postgres.md) | 检索放在 Postgres 上（pgvector，不建近似索引）；关键词在应用里按两个字分词后写进 `tsvector`，另写进程内的 BM25 作对比；关键词和向量两路用倒数排名融合；向量模型是本机 Ollama 的 `bge-m3`；代码是单独的模块 `retrieval/`；原来在分支上叫 0047，2026-12-03 合进 `main` 时和 inventory 的 0047 撞号，改成 0063 | 已采纳 |
| [0064](0064-dispatch-state-and-rider-occupancy.md) | 派单的状态单独成表（`location_db` 的 `dispatches`），不并进订单状态机，`PAID` 仍是终态；骑手的占用是 `riders.current_order_id` 上的条件更新，和派单的状态转换在一个事务里；Redis 的 `rider:busy` 只是提示；每一轮派单有轮次，转换都带轮次。放弃了并进订单状态机、Redis 脚本占用、分布式锁 | 已采纳，2026-12-03 |
| [0065](0065-mcp-server-thin-adapter.md) | 诊断 Agent 的只读工具经 MCP 开放：一层薄的适配（工具的名字、说明、schema、校验都用工具自己的），集群里的 Agent 多一个无状态的 `/mcp`（Streamable HTTP，经端口转发连），本机另留 stdio 的 `agent mcp`；并发、时限、输出上限、留痕做在入口上；不加鉴权，不暴露完整诊断 | 已采纳，2026-12-19 |
| [0066](0066-coupon-as-third-resource.md) | 优惠券是订单、库存之外的第三种资源：单独的 `coupon` 服务和库；落库时在 `Reserve` 之后同步锁券，订单事件触发核销和释放，都按订单号幂等，带空回滚；优惠和分摊由 coupon 算，订单的 `total_amount` 仍是应付；领券第一版以 MySQL 条件更新为准、Redis 只预筛；8a 一单一券、不做 0 元订单 | 已采纳，2026-12-19 |
| [0067](0067-coupon-stacking-by-layer.md) | 多张券按层叠加：店铺券、平台券每层最多一张，另有“只能单独用”；逐层计算（后一张看到的是前一张减过之后的订单），每层复用 `rule.Apply`；几张券一个事务全锁或全不锁，占用仍按订单号；最优组合用枚举不用贪心；推荐是只读的试算，落库时的 `Lock` 才作数 |
| [0068](0068-refund-as-entity-cumulative-proration.md) | 退款是订单下面独立的实体（`refunds_S`），订单和支付单的状态都不动，`PAID` 仍是终态；金额按“累计应退减已退”算，用户、店铺券、平台券三方各自向下取整；钱和券的补贴走事件，各按 `refund_id` 幂等，支付库里另有一条带上限的条件更新；整单退完时退券；不重算券、不回库存 | 已采纳，2026-12-20 |
| [0069](0069-coupon-expiry-lazy-check-plus-sweeper.md) | 券过期靠读时判断，后台任务只把 `AVAILABLE` 落成 `EXPIRED`（进程里每分钟一轮、小批、`GET_LOCK` 互斥只是省事）；任务先不加锁找候选、再按券号加锁核对，和 `Lock` 一个加锁次序；到期提醒用 `remind_at` 列加扫表，按用户合并成一条事件经本地消息表发出，不用延迟消息 | 已采纳，2026-12-20 |
| [0070](0070-coupon-sharding-batch-quota-per-slot.md) | 用户券按用户分片（8 个 slot、2 个分片库加全局库）；批次的库存按 slot 分配额，领券仍是本地事务，不超发靠四条单库的关系连起来；要配额的两步带累计值、取大的；已有数据停写搬一次，旧表改名做围栏 | 已采纳，2026-12-20 |
| [0071](0071-dispatch-consumer-parallel-within-partition.md) | location 消费订单事件时分区内按订单号并行 | 已采纳 |
| [0072](0072-coupon-claim-gate-then-batch-landing.md) | 领券第二版：复用库存闸门当场放行，写 Kafka 后同步答 200，券服务按批落库；配额要多少给多少；MySQL 的条件更新和唯一键仍是最后一道，Redis 丢数据的代价是有限个人领到了又没了 | 已采纳，2026-12-20 |
| [0073](0073-coupon-gate-memory-watermark-and-unload.md) | 券在闸门里的内存：coupon 受理 gated 的批次前看闸门的内存，70% 就停（比 order 的 85% 低，先让的是领券）；批次的领取结束 1 小时后从闸门里卸掉每人已领数 | 已采纳，2026-12-21 |
| [0074](0074-risk-sync-check-at-gateway.md) | 风控是 gateway 上的一次同步调用：决策路径只碰内存和一次 Redis（预算 100 毫秒）；风控的 Redis 坏了跳过读计数的规则，风控答不出来时下单和支付放行、领券拒绝；留痕经 Kafka 异步落库 | 已采纳，2026-12-21 |
| [0075](0075-risk-rule-engine.md) | 风控的规则是数据：自己写的静态类型表达式编译成闭包；规则集是不可变的版本加一个指针，副本轮询、整套编译、原子替换；规则有观察和灰度，全部求值、取最严的，缺特征的规则跳过 | 已采纳，2026-12-21 |
| [0076](0076-risk-lists-and-windows.md) | 名单用布隆过滤器加查库确认（增量同步往回多看、定时重建）；频控用单独的 Redis 里分桶的滑动窗口，读的时候多取一个桶（只多数不少数），不同的个数用 HyperLogLog | 已采纳，2026-12-21 |
| [0077](0077-risk-event-features-and-replay.md) | 风控的事件特征只数不同的订单号、支付单号（重复投递不影响），按事件发生的时间分桶；新规则先用留痕里的特征回放，回放答不了的三样写明 | 已采纳，2026-12-22 |
| [0078](0078-risk-verify-token.md) | 验证之后用一次性的 HMAC 签名凭证回到主流程（绑定用户和场景，5 分钟）；只免“要求验证”不免拒绝；Redis 不可用时认凭证、不核对一次性 | 已采纳，2026-12-22 |
| [0079](0079-risk-ejection-cap.md) | gateway 到风控这一跳最多摘除一半的端点：失败时放行的依赖被摘光等于整个关掉，宁可慢也留一个 | 已采纳，2026-12-22 |
| [0080](0080-risk-cpu-requests.md) | 风控的 CPU requests 定到接近过载时的用量（300m 加边车 100m；别的服务是用量的 0.5 到 0.8 倍）：这一跳的预算只有 0.1 秒，节点满的时候排不起队；上限是节点坏掉时受理路径的替身还放得下 | 已采纳，2026-12-22 |
| [0081](0081-remediation-approval-hand-rolled.md) | 处置动作的审批流程用手写的状态机，不引入 Temporal：两种各写了一遍，同一套场景用例和强杀实验两边都过，差别只在各自要写、要运行、要懂的东西；三步的流程摊不平一套服务 | 已采纳，2026-12-22 |
| [0082](0082-coupon-reaper-waits-for-landing.md) | 落库跟不上时（最近失败过，或者刚落的消息排了很久）闸门的回收任务先不回收：“没人认领”这时说明不了“没人要”；记号写在闸门的 Redis 里，落库安静 60 秒之后才把剩下的当成孤儿。先做的领券，集群上验过之后 order 的库存闸门照做；背压的索引保留时间跟着从 130 秒改成一小时 | 已采纳，2026-12-23 |
| [0083](0083-mysql-tcp-retries2.md) | MySQL 的 Pod 把 `net.ipv4.tcp_retries2` 调到 6：服务端有没被确认的数据时 keepalive 不探测，断网那一刻开着事务的连接要等十几分钟的重传才断，这期间拿着行锁；调到约 25 秒。它不在安全的 sysctl 名单里，两个工作节点的 kubelet 要放行 | 已采纳，2026-12-23 |
| [0084](0084-rust-targets-and-comparison.md) | 阶段 11 的 Rust 目标和对比的做法：剖析记录里 Go 的业务代码没有热点，所以不按“热点”选；目标一是风控的表达式求值器（只做成库，量微基准和 cgo 的开销），目标二是只接骑手位置上报一条路由的 Rust 网关（单独部署，入口按路由切）；两种实现都留在 `main` 上用开关对比，不用长期分支 | 搁置，2026-12-23：主人看了预期的收益说先不做，没有写 Rust 代码 |
| [0085](0085-ops-rider-map.md) | 运维看的骑手地图：页面和三个只读接口挂在 location 的管理端口上（`/ops/map`，不经过入口）；骑手多时按格子计数（GEO 的分数是 52 位的 GeoHash，一个格子是分数上的一段，`ZCOUNT` 数），少时逐个给；地图的读看熔断器但不参与熔断；Leaflet 内嵌，底图默认 OpenStreetMap、地址可配 | 已采纳，2026-12-25（本机验证过；集群上配着 1.2 万名骑手的上报压测看过） |
| [0086](0086-user-rider-tracking.md) | 用户看骑手在哪：不加路由，`GET /orders/{id}/delivery` 多门店、收货地址和骑手的位置；骑手的位置只在 `accepted` 给，每次请求重新过归属和状态；位置从位置索引读最新值，降级时照常答进展、不带位置；第一步页面轮询，第二步加 SSE | 已采纳，2026-12-25（第一步在做） |
| [0087](0087-delivery-stream-sse.md) | 配送进展的推送用 SSE：连接留在 gateway，每个副本攒成批去问 location | 已采纳，2026-12-26 上了集群（部署和冒烟，连接数没有量） |
| [0088](0088-idempotent-gate-adjust-and-pool-handshake.md) | 回复超时的命令会被 go-redis 重发：闸门的 `Adjust` 带操作号做成幂等的，不关客户端的重试；连接池预热到握完手。补充：加锁的脚本认得出自己的随机值，重发的那一遍拿到第一遍的 token | 已采纳，2026-12-26，`a52a86f-p4` 上了集群；加锁的补充没有上 |
