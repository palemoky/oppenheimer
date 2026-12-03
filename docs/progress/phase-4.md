# 阶段 4（故障注入）的进度记录

> 从 `docs/PROGRESS.md` 原样搬来的历史记录（2026-12-02 拆出），新的在前。里面的“这一条最新”“新会话先读这里”“下一步”“集群现在”都是当时写的，**已经作废**；当前状态只看 [PROGRESS.md](../PROGRESS.md)。原文里的相对链接是按 `docs/` 写的，从这里点要在前面加 `../`。


## 按时间的断点（4a、4b，2026-11-24 到 12-03）

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-03 约 02:09 UTC 被改写之前的那一版）

**写于 2026-12-03 约 01:35 UTC。**

- **故障速查手册第一版**：[runbooks/symptoms.md](runbooks/symptoms.md)，只用了 T1 到 T6、K1 到 K9、V1 到 V8 的结果（子 Agent 提炼的摘要没有逐条对回计划文件，数字以计划文件为准），盲测前可以读；留给盲测的 24 类是空的。已提交并推送（`02db003`），PR #27 的 CI 全过。
- **3c 留下的告警验证盘点了一遍**（从 Prometheus 查的，表在[计划文件](plan/phase-4-chaos.md)“3c 留下的告警验证”的“2026-12-03 盘点”）：大部分在 B5、B6 里真实响过了，剩三件，登记成 A1、A2、A3。
- **A1 做了：在 `oppenheimer-e2e` 里造了一次真的超卖**，`InventoryOversellDetected` 的规则副本响了（“从无到有”那一半是通的）。碰到的坑：e2e 的服务不把指标发给集群的 Collector，要先改导出地址。卡住的 SKU 在 e2e 里会自己解开（5 秒关单），长期运行那一套不会。做法写进了 [inventory-anomaly.md](runbooks/inventory-anomaly.md)。e2e 那一套删了，规则副本删了，静默 `env=e2e` 03:20 UTC 前后自己到期。
- 都提交并推送了（`phase-4d`，PR #27）。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-03 约 01:35 UTC 被改写之前的那一版）

**写于 2026-12-03 约 01:05 UTC。** 这次只动了文档，没有动集群，没有跑测试。

- **故障速查手册写了第一版**：[runbooks/symptoms.md](runbooks/symptoms.md)，按现象查（错误码、几条告警的组合、落库停住、恢复时碰到的、会被骗的信号、多久才有通知）。只用了 T1 到 T6、K1 到 K9、V1 到 V8 的结果，没有读 `chaos/scenarios/`，主人盲测前可以读。留给盲测的 24 类在最后一节是空的，盲测复盘之后补。
  - 做法：两个 Sonnet 子 Agent 按行号把计划文件的结果提炼成摘要，主会话写。**摘要没有逐条对回计划文件**，只抽查了二十来个日志原文和名字（都对得上）；手册里的数字用之前以计划文件为准。
- **计划里另外三项没勾的旧项读过了，都没有动**：3c 的告警验证剩下的几条要新的注入；闸门 Redis 卡顿的 b 部分没有新数据；阶段 6 的评测属于阶段 6。
- 改了三个文件（`runbooks/symptoms.md` 新增，`runbooks/README.md`、`plan/phase-4-chaos.md` 各加一处链接），加上本文件和 `progress/phase-4.md`，**都没有提交**。`phase-4d` 上之前的提交仍然没有推送。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-03 约 01:05 UTC 被改写之前的那一版）

**写于 2026-12-03 约 01:00 UTC。**

V4、V5 留下的四条都收尾了，登记和结果在[计划文件](plan/phase-4-chaos.md)的“V4、V5 之后主人定的四条”（V6、V7、V8）。

- **DNS 的假地址**：主人在路由器的代理上改了，开发机和 Pod 里都验过（`.svc` 结尾的不存在的名字查不到，外部域名照旧）。记在 `docs/infra/hardware.md`。没有做的：删一次 broker 的 Pod 看别的 broker 还连不连假地址。
- **首选 leader 选举的两三秒**：不处理，已知行为。
- **V6 连接寿命加抖动、V7 `mysql` 就绪探针走管理端口**：都上线了（五个服务换了镜像，六个 MySQL 实例滚动重启）。
- **V8 重做 `s028` 做满 30 分钟**：`mysql-main-0` 全程没有掉 Ready，日志里只有 1040；没有悬崖，受理只在注入后 20 到 24 分钟起伏了一阵（最差的 5 分钟 8124 单，V5 是 5948），故障还在时就回来了；账是对的。V6 和 V7 各占多少分不出来，受理为什么自己回来没有查。
- 失败的 Job 删了。提交都在本地的 `phase-4d` 上，**没有推送**（主人只说了可以提交）。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-03 约 01:00 UTC 被改写之前的那一版）

**写于 2026-12-03 约 00:00 UTC。**

主人对 V4、V5 留下的四条都定了，登记和结果在[计划文件](plan/phase-4-chaos.md)的“V4、V5 之后主人定的四条”。

- **DNS 的假地址**：主人自己在路由器的代理上改（`fake-ip-filter` 加 `+.svc`，再用 `nameserver-policy` 让它答“不存在”），不做 CoreDNS 那个办法。主人还没有说改完。
- **首选 leader 选举的两三秒**：不处理，记成已知行为。
- **V6 连接寿命加抖动**：做完了（`pkg/mysqlx/lifetime.go`，每条连接的寿命在上限的 0.75 到 1 倍之间），`make lint test` 通过。**没有提交，没有构建镜像，没有上集群。**
- **V7 `mysql` 的就绪探针走管理端口**：chart 改了，本机容器里验了，**没有上线**（要重启六个 MySQL 实例）。
- 失败的 Job `recon-hourly-29937007` 删了。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-03 约 00:00 UTC 被改写之前的那一版）

**写于 2026-12-02 约 15:00 UTC。**

主人看了 V1 到 V3 的结果之后又定了五条：剩下的类别留给盲测；`s028` 带负载做一次；所有服务都开按序列的起始时间；K6b 的 22 个 503 查一下；PR #27 等阶段 4 结束、可以开始阶段 5 的时候再合。后四条里要动手的三条都做完了，登记、假设和结果在[计划文件](plan/phase-4-chaos.md)的“再两项”（V4、V5）。

- **六个服务都开了按序列的起始时间**（`a5e9bfd`，开关在 chart 的公共默认值里），用新镜像重新部署了。
- **V4：K6b 的 503 复现了，原因是两件事。** 一轮 mixed 里删三次 `kafka-dual-0`，之后控制器的三次首选 leader 选举，失败 0、约 28、约 145 个。
  - 新 leader 单线程逐个接手 31 个分区（每个约 70 毫秒），`order.submit-2` 排在第 31 个，有 2.3 到 2.9 秒没有 leader，正好卡在 3 秒时限两边。K6b 那次也是这样（日志对上了）。
  - **集群 DNS 的缺陷（新发现）**：以 `.svc` 结尾、不带 `.cluster.local` 的名字，Pod 的记录不在时被 CoreDNS 转给上游，上游的代理答一个假地址（`198.18.x.x`），还会被缓存 30 秒。第三次选举时另一个 broker 还在连假地址，写入卡了约 15 秒。
- **V5：`s028` 做满了 30 分钟。** 前 25 分钟下单不受影响，503 逐渐变多；压测开始后整 30 分钟连接齐步到期，下单掉一半。到时自己恢复，1 分钟内 5xx 归零，账是对的。日志里“连不上”比 1040 多：`mysql-main-0` 的就绪探针也要连接，它掉了 Ready、被从 Service 里摘掉。
- V1 到 V3 的结论没有变：`ApplyPending` 的修改在线上（秒杀那一档没验）；`MetadataMinAge` 没有用、撤回了；补 0 的开关留着。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-02 约 15:00 UTC 被改写之前的那一版）

**写于 2026-12-02 约 12:45 UTC。**

主人对 K6 留下的四件事定了五条：改 `ApplyPending`、调小 `MetadataMinAge` 并手工做首选 leader 选举来证实、在集群上试补 0 的开关、`phase-4d` 提交开 PR、把不靠盲测的类别先做掉。前四条做完了，登记、假设和结果在[计划文件](plan/phase-4-chaos.md)的“K6 之后的三项验证”。

- **`ApplyPending` 改了并上线了**（`0cba649`，[设计 1d 的 3.11](design/1d-protection.md)）：加锁的扫描以 `MAX(id)` 为上界，三条语句用优化器提示定死索引。mixed 下一批的 p99 从 1.40 秒到 198 毫秒。秒杀那一档没有在集群上验。
- **`MetadataMinAge` 没有用，撤回了**（`7c375f3`）。两轮各六回手工选举：发布每回都卡 1 秒上下、偶尔 2.4 秒，改前改后一样，没有失败。更像是 broker 一侧副本拉取失败后的 1 秒退避（推断）。**K6b 的 22 个 503 没有复现，原因仍然没有查到。**
- **补 0 的开关管用，留着了**：Prometheus 开了 `created-timestamp-zero-ingestion`，gateway 开了 `OTEL_GO_X_PER_SERIES_START_TIMESTAMPS`。新 Pod 的头一批和晚出现的错误码现在都算得进 `increase`。
- **第五条做了不用动集群的部分**：清单里勾了七项（节点压力驱逐、“综合”三项本来就做过；`s014`、`s015`、`s027` 按已有的试跑记录补了复盘，在 `docs/postmortems/`）。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-02 约 12:45 UTC 被改写之前的那一版）

**写于 2026-12-02 约 11:10 UTC。**

主人合了 PR 26（让主会话合的，`c12bcf8`），说“K6 留下的四件事查一下，盲测暂时先不做”。这一次只查，**没有改代码，没有动集群**（集群上只做了读：promtool、Loki、Tempo、`performance_schema`、一次 `EXPLAIN`）。四件的结果在[计划文件](plan/phase-4-chaos.md) K6 的最后一条（“K6 三项留下的四件，2026-12-02 查了”），面试考点补了一段。

- **③ inventory 的 `apply pending` 超时：查到底了，本机复现了，是一个真的缺陷。** 应用者取行的 `SELECT ... ORDER BY id LIMIT 1000 FOR UPDATE` 追着队尾的在途插入跑（耗时是 1000 除以写入速率）；删行的 `DELETE ... WHERE id IN (...)` 因为这张队列表的统计信息是 0 行而走全表扫描（集群上 `EXPLAIN` 是 `ALL`），同样被队尾挡住而且没有上限；超时之后服务端那条语句还拿着锁在跑。对外的数没有错，`sku_stock` 会落后几千行。探针里试过的改法（上界加主键提示）在每秒 1500 行下跟得上。
- **① 22 个 503**：机制有了（leader 换了之后 franz-go 默认最多等 5 秒才刷新元数据，等过 3 秒的请求被调用方放弃，同分区排在后面的记录一起失败），差一次实验证实。
- **② `rate` 看不见头一批**：机制确定，三种补法各有代价，建议先不补、记住盲区。
- **④ broker 5 分钟才重建**：Strimzi 信息器的 5 分钟重同步，注入方式的事。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-02 约 11:10 UTC 被改写之前的那一版）

**写于 2026-12-02 约 10:20 UTC。**

主人合了 PR 22，说“开 phase-4c 继续做 K6”。K6 的三项都做了、勾了，三次的 `wait-quiet`、对账、`load verify` 全过。假设、时间线和结果在[计划文件](plan/phase-4-chaos.md)的 K6 一项下面。

- **K6b（滚动发布时停一个 Kafka broker）**：叠加的那一段零失败。broker 回来 4 分钟后首选 leader 选举的一刻有 22 个下单 503。
- **K6c（缓存整个不通时删订单库 0 的主库 Pod）**：影响 25 到 30 秒，和单独删主库差不多；主库回来后接住了全部的读。
- **K6a（秒杀快卖完时切闸门 Redis 的主节点）**：做法按实测改过（主人选的“快卖完时切”）。没有超卖，受理恰好等于库存；丢的预扣都是没有承诺出去的。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-02 约 10:20 UTC 被改写之前的那一版）

**写于 2026-12-02 约 08:15 UTC（按集群的时钟；上一版写的“约 08:10”偏晚了，实际是 07:55 前后）。**

主人说“今天先把 PR 22 做到能合并”，并定了三件事：PR 22 现在收口、K6 和盲测另开 PR；K6 的 a、b、c 三项都同意做；ADR-0058 的优先级换一种做法并放进 PR 22。做了的：

- **PR 22 收口**：把 `main` 合了进来（只有 `pkg/kafkax/kafkax_test.go` 一个文件，没有冲突），标题和描述按分支现在的内容重写了（原来的还停在 B2 之前）。CI 和 draft 的状态看“下一步”第 1 条。
- **优先级换了做法、上线了**（[ADR-0058](adr/0058-deferrable-services-priority.md) 改写，计划文件 K9 后面“优先级换一种做法”一条）：gateway、order、inventory 用 `service-order-path`（100，不抢占），payment、orderindex、cdc 回到 0。六个服务各滚动一次，探针没有失败，旧的类删了。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-02 约 08:15 UTC 被改写之前的那一版）

**写于 2026-12-02 约 08:10 UTC，这个会话到这里结束。都提交推送了；`ee185fd` 的 CI 31 项全过，之后只有这一次文档提交（CI 看 `gh pr checks 22`，它报没有检查时用 `gh run list --branch phase-4b`）。**

主人对上一轮留下的三件回了“继续查”“重压一轮”“再关一次节点验证”，都做完了：

- **入口那几十秒查清并修了**（[ADR-0054](adr/0054-ingress-connect-timeout-and-active-health-check.md) 的补充）：待命的入口 Envoy 对没走过流量的上游每 60 秒才做一次健康检查，地址漂过去之后它一直往已断电的 gateway 副本发请求。加了只看“连不上”的被动摘除。
- **K9 做完了、勾了**（第四次关节点，`k3s-agent-2`）：对账差异 0，`load verify` PASS。三条假设都成立：入口的坏流量从连续约 55 秒变成两次各约 2 秒；`order.submit` 没有分区卡住，受理了没落库的从 1955 张降到 97 张（ADR-0060）；五个服务的替身 66 秒内全部在另一个节点上跑起来（ADR-0061）。结果在计划文件 K9。
- **重压了混合阶梯**（[3b 第 10 轮](notes/3b-rounds/round-10-after-lower-requests.md)）：拐点没有变，仍是 1907 请求/秒；拐点以上（2384）比 11 月 22 日那次差（gateway 问限流 Redis 的超时每秒 7.6 次 → 228 次）。每组只跑了一次，两次之间还变了别的东西。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-02 07:55 UTC 被改写之前的那一版）

**写于 2026-12-02 约 05:45 UTC。都提交推送了（CI 看 `gh pr checks 22`，它报没有检查时用 `gh run list --branch phase-4b`）。**

K8（第三次节点断电）之后主人定的三件，做完了，记在计划文件 K8 结果里的“K8 之后”：

- **MySQL 的 Pod 调紧 TCP keepalive**（[ADR-0060](adr/0060-mysql-server-side-keepalive.md)）：服务端约 15 秒清掉断了电的客户端留下的连接和事务（改之前 40 秒还在，内核默认两个多小时）。已上线，用小工具量过；没有再断电验 K8 的那个场景。
- **入口地址“漂得慢”查了一半**：地址两次都是 4 秒内漂过去的，慢的不是它。K8 里请求卡在 gateway 之前约 60 秒，没有查出是哪一处。
- **降 requests**（[ADR-0061](adr/0061-requests-for-n-minus-one.md)）：业务服务、边车、入口 Envoy 的 CPU requests 乘约 0.65，MySQL 的内存 requests 2304Mi。两个节点的 CPU requests 降到 66%、62%。算下来五个服务的替身在哪个节点都放得下。已上线；没有真的关节点验，3b 的拐点没有重压。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-02 05:45 UTC 被改写之前的那一版）

**写于 2026-12-02 约 05:25 UTC。都提交推送了（CI 看 `gh pr checks 22`，它报没有检查时用 `gh run list --branch phase-4b`）。**

- **K8 做完了、勾了**（第三次节点断电，`k3s-agent-2`，验 K5b 之后改的东西）：对账差异 0，`load verify` PASS。结果在计划文件 K8。
  - `mysql-main` 的故障切换：下单停了 3 分 23 秒（没有从库时 16 分钟）。旧主库多出来 5 个没等到确认的事务，新主库已经靠重投重做，旧主库重建。
  - 查库存答旧数（ADR-0059）、调快的告警、ADR-0056 都验到了（两条在途的 `COMMIT` 10.7 秒报错）。优先级（ADR-0058）只看到 gateway 先放下，没有发生抢占。
  - **新发现，没有改：`order.submit` 的一个分区卡了 15 分钟**，1955 张订单受理了没落库。推断是断电的 order 副本留在订单库上的未提交事务和行锁一直挂着（MySQL 不知道客户端死了）。
- 同一轮还做了：inventory 等把切换时的 1290（只读）算成“库不可用”；payment 拆到两个节点。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-02 05:25 UTC 被改写之前的那一版）

**写于 2026-12-02 约 04:05 UTC。都提交推送了（最后一个功能提交 `cff167a`，之后是文档提交；CI 看 `gh pr checks 22`）。**

主人对 K5b、K7 带出来的五件都回了要做，做完了，记在计划文件 K7 前面“K5b、K7 带出来的五件”：

- **`mysql-main` 的计划内切换演练了一趟**：来回各约 2 秒，三个服务自己跟过去。[ADR-0057](adr/0057-mysql-main-replica.md) 最后一节。
- **优先级**（[ADR-0058](adr/0058-deferrable-services-priority.md)）：payment、orderindex、cdc 调到 -100，让位给 gateway、order、inventory。没有把后者调高，理由在 ADR。抢占没有实际发生过。
- **三条告警调快了**并下发：`OrderLandingBreakerOpen` 30 秒、`BreakerOpen` 1 分钟、`OrderAdmitRateDropped` 约 4 分钟。没有在集群上重新量。
- **库不通时查库存答旧数**（[ADR-0059](adr/0059-stale-stock-when-db-unavailable.md)）：最多旧 10 分钟，带 `stale: true`，开关 `stale_stock`。已上线，没有在集群上造过库不通来验。
- **盲测的池没有加场景**：`s021` 本来就是这个场景；更新了它和 `s020` 的答案（租约分库之后影响面变了）。更新后没有在 e2e 里重跑。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-02 04:05 UTC 被改写之前的那一版）

**写于 2026-12-02 约 03:35 UTC。都提交推送了（最后一个功能提交 `e4b3049`，之后是文档提交）。**

- **K7 做完了、勾了：[ADR-0056](adr/0056-dead-peer-detection-and-abort-on-lost-partitions.md) 上线并验了。** 五个服务 `e609a17-p4`、cdc `e609a17`。节点上量到黑洞连接 9.4 秒、11.4 秒报错（对照 40 秒还挂着）；稳态压测下 order 到订单库 0 主库的包全丢 3 分钟，库 1 全程照常，撤掉 25 秒恢复，对账和 `load verify` 都过。丢分区时取消 handler 仍然只有单元测试。结果在计划文件 K7。
- **`mysql-main` 加了从库（[ADR-0057](adr/0057-mysql-main-replica.md)）**：一主一从、半同步、手工切换；为放下它 `k3s-agent-1` 加到 15 GiB（计划内的节点重启）。上线时主库重启 22 秒。过程在 ADR 最后一节。**切换没有在它上面演练过。**
- `cdc.pipeline.failures` 的告警 `CDCPipelineFailing` 写了并下发了；两个闸门实例卷里坏的 AOF 删了。
- **gateway、order 的替身在 K5b 里没调度上**：是 CPU 的 requests 不够，没有优先级所以不抢占。没有改，写在计划文件 K5b 的结果里。
- **一件要主人知道的**：提交 `e4b3049` 用的是 `git add -A`，把当时工作区里另一个会话还没提交的改动（本文件拆成 `progress/`、`AGENTS.md` 的相应几行）一起提交并推送了，提交信息里没有提到它们。内容没有动。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-02 03:35 UTC 被改写之前的那一版）

**写于 2026-12-02 约 02:30 UTC（K5b 之后）。之后还有三个提交和一批没提交的改动，这里没有断点记录，见本节最后。**

- **K5、K5b（两个工作节点各强制断电 15 分钟）做完了，数据都没有丢。** 结果在计划文件 K5、K5b 的“结果”。K5b 里 `mysql-main` 是单实例，下单和支付全停了 16 分钟，库回来后 17 秒自己恢复。
- **同一天按主人说的还做了**：节点失联的告警（`KubeNodeNotReady`，2 分钟、critical）、切换手册的修订、cdc 的监督者（[ADR-0055](adr/0055-cdc-pipeline-supervisor.md)，已上线，K5b 里验了）。
- **[ADR-0056](adr/0056-dead-peer-detection-and-abort-on-lost-partitions.md)（落库卡在断电的主库上）写了、测试过了，没有构建镜像、没有上线。** `pkg/mysqlx` 调紧 keepalive 加 `TCP_USER_TIMEOUT`，对端断电约 11 秒报错；`pkg/kafkax` 丢分区时取消在途 handler。上线要滚动五个服务加 cdc、recon。

**02:30 之后、从 `git log` 和计划文件看到的（没有人在这里写过断点，接手时先核对）**：

- `af81716`：`cdc.pipeline.failures` 的告警加了。有没有下发到集群没有记录。
- `131e5f3`、`e609a17`：K7 登记了（主人对“上线 ADR-0056，稳态压测下对一个订单库主库丢包来验”回了“可以按照你的建议做”），**K7 第一步做了**（02:32 UTC，小工具 `pkg/mysqlx/internal/blackhole`：经 `mysqlx` 的连接 9.4 秒和 11.4 秒报错，默认设置的对照连接 40 秒还挂着）。
- **工作区有没提交的改动**（2026-12-02 03:10 UTC 还在变，另一个会话正在做）：给 `mysql-main` 加从库（[ADR-0057](adr/0057-mysql-main-replica.md)、`deploy/cluster/mysql/mysql-main.yaml`、`mysqld-exporter.yaml`、`rules/middleware.yaml` 和它的测试、`scripts/cluster/cluster.env`、`docs/infra/mysql-switchover.md`）。做到哪一步、动没动集群，由那个会话收尾时写在这里。

- **并行线（2026-11-30 起）：阶段 10 的独立部分（10a）和 4b 同时做**，在 MacBook 上开发（主人定的，不和 Mac mini 上的压测抢资源），分支 `phase-10a`。它的断点不写在本文件里，写在那个分支的 `docs/plan/phase-10-lbs.md` 的“10a 断点”一节。10a 不改现有的服务、`pkg/`、`api/openapi/gateway.yaml`、`deploy/cluster/`、`chaos/`，不上集群，MacBook 上不做任何集群操作。设计和 ADR-0046 主人 2026-11-30 确认了。原因和划分见“计划变更记录”2026-11-30 的一条。4b 的进度从下一条看起。

- **现在（2026-12-02 约 02:30 UTC，这一条最新；新会话从这里开始）**：**K5、K5b（两个工作节点各强制断电 15 分钟）都做完了、勾了，数据都没有丢。按主人这一天说的，还做了：节点失联的告警、切换手册、cdc 的监督者（ADR-0055，已上线并在 K5b 里验了）、落库卡住的两条修复（ADR-0056，写了、测试过了，没有上线）。都提交推送了（看 `git log`；CI 看 `gh pr checks 22`）。**
  - **K5b（`k3s-agent-2`，计划文件 K5b 的“结果”）**：01:30:09 断电、01:45:11 开机。`mysql-main` 是单实例，**下单和支付全停了 16 分钟**，库回来后 17 秒自己恢复，服务没有重启。`wait-quiet`、对账、`load verify`（58404 单）都过。订单库 1 手工切换、旧主库多出来 0 个事务；闸门自动切到了 `redis-gate-0`；`KubeNodeNotReady` 3 分 21 秒响；cdc 只停了源不在的那一条。
  - **ADR-0056（落库卡住的两条，主人回“两条也都做一下吧”）**：`pkg/mysqlx` 建连时调紧 TCP keepalive（5 秒空闲、2 秒一次、3 次）并设 `TCP_USER_TIMEOUT`（只有 Linux），对端断电时约 11 秒报错，另加 60 秒读超时、10 秒写超时兜底，迁移锁改成分段等；`pkg/kafkax` 丢分区时取消在途 handler 的 ctx。**没有照最初说的只加几秒的读超时**（它会掐掉迁移、等行锁、对账的大查询），理由在 ADR 里。全仓库 `make lint test` 过了（75 个包）。**没有构建镜像、没有上线；黑洞在本机造不出来，没有在集群上验过**（K5 的那个卡住在 K5b 里没有重现，所以这次实验也没有验到）。上线要滚动全部五个服务加 cdc、recon。
  - **留给主人定的**：①ADR-0056 上线，以及怎么验（建议：稳态压测下对订单库一个主库的 Pod 丢包，像 K4 那样用 iptables，看卡住的调用是不是约 11 秒报错、另一个库的落库受不受连累；要登记、要同意）；②`cdc.pipeline.failures` 要不要配告警（现在失败的流水线靠约 15 分钟后的 `CDCPipelineMissing` 发现）；③K5b 的“值得想的”四条（`mysql-main` 单点、`OrderAdmitRateDropped` 太慢、查库存在库不通时全部 503、gateway 和 order 的替身为什么没调度上）；④K5 留下的：盲测的池里加丢包的场景。
  - **集群现在**（02:25 看的）：三个节点 Ready，没有不正常的 Pod，只有 Watchdog 在响。两个订单库主库在序号 0、半同步 ON；**`mysql-order-0-1`、`mysql-order-1-1` 的盘都是今天新 CLONE 的，五个 MySQL 实例今天都重启过（`mysql-main-0` 01:45），订单库内存的基线从今天重新算**；**闸门主库现在是 `redis-gate-0`**（以前是 `-1`），两个闸门实例的卷里各有一个 `broken-20261202/`（坏的 AOF，各约 100M，没有删）；缓存主库 0、1、2 分在三个节点；入口 Envoy 两个工作节点各一个；五个服务各两个副本、分在两个工作节点；cdc 在 `k3s-agent-2`，istiod 在 `k3s-agent-1` 和 `k3s-server`，KEDA 在 `k3s-agent-1`。**镜像：cdc `0c75588`，order、gateway `e364eab-p4`，inventory、payment、orderindex `d249525-p4`，agent `2ad4fab`。** 告警规则和 kps 是仓库现在的样子。NAS 上多了一份手工的 `mysql-main` 备份（`20261202T011724Z`，顶掉了最旧的一份）。探针起回来了，压测停了，本机 compose 起着。**SKU 下次从 13744 起。** Agent 的 webhook 仍然关着。
  - **下一步**：①主人定上面“留给主人定的”；②K6（叠加三种，每一项单独同意）；③第一、二档的盲测（主人要有整块时间）；④12 月 3 日前后看订单库内存的基线（注意今天全部重启过）；⑤阶段 6：Agent 的轮数上限和提示词。

- **2026-12-02 约 01:10 UTC（上一条；其中“没有提交”“下一步”到这里作废，“集群现在”以上一条为准）**：**主人说“根据 PROGRESS 继续”，对 K5 的做法回了“同意，现在开始”，过程中当场定了两件（删订单库 1 从库的 PVC；cdc 用临时换源到主库的办法追平）。K5 做完了、勾了，数据没有丢。改动只有计划文件和本文件，没有提交（主人没有说）；`592728e`（istiod 两个副本）仍然没有推送。**
  - **K5（`k3s-agent-1` 强制断电 15 分钟，计划文件 K5 的“结果”）**：压测 00:01:43 到 00:46:46 UTC（`RUN_ID=p4-k5-poweroff`），00:11:48 断电、00:26:50 开机。`wait-quiet`、对账（差异 0）、`load verify`（70422 单）都过；77 张受理了没落库、占用被回收（允许的结局）。库 0 不可用约 3 分 10 秒（等 `MySQLDown` 2 分 25 秒，提升 4 秒）。
  - **最要紧的发现（没有改，等主人定）**：**一个库的主库断电，两个库的下单都停了约 2 分半。** 活着的 order 副本有一条落库消息卡在对已断电主库的 `COMMIT` 上约 150 秒（连接是黑洞，`pkg/mysqlx` 没有读写超时，等的是 TCP keepalive）；消费者丢分区后要等在途的 handler 结束才能重新入组，所以 `order.submit` 的全部分区停着，库 1 的用户被答 429 `BACKLOGGED`。建议的三条改法在计划文件 K5 结果的②（DSN 加 `readTimeout`、`writeTimeout`；消费者给 handler 时限或丢分区时取消；盲测的池加丢包的场景）。
  - **其余的发现**：旧主库多出来的事务是 0 个（半同步在真的断电下没丢，没有删它的 PVC，直接接成从库）；cdc 的位点如预料续不上，而且一条流水线启动失败会让整个进程退出，另一条也停；临时换源到主库 10 秒追平、再换回，没有重做全量（“CDC 换源”第一次真的做）；`redis-gate-0` 的 AOF 尾部补零，照手册修了；单副本期间 65% 的请求是 429（每副本本地的按地址限流，压测只有一个源地址），这一段的数不能当容量看；15 分钟里没有一条告警直接说“节点没了”，`CDCPipelineMissing` 近 15 分钟才响。
  - **约 01:15 UTC 补的（主人回了六条：①落库卡住哪种改法好（在对话里答了：DSN 的读写超时为主，消费者丢分区时取消在途 handler 为辅，**都还没有写，等主人点头**）；②节点失联的告警加一条；③改切换手册；④改 cdc 一条流水线拖停另一条；⑤`k3s-agent-2` 的断电做一下；⑥提交并推送）**：
    - ②`KubeNodeNotReady` 重写成 2 分钟、critical（自带的在 kps 的 values 里关掉；`rules/platform.yaml`、测试、新手册 `docs/runbooks/node-down.md`）。Sonnet 子 Agent 在 worktree 里写的（提交 `219fdf8`），主会话读了 diff、`git cherry-pick -n` 并进来。`make rules-test` 过了。**没有下发到集群**（`monitoring.sh rules`，自带的那条还要 `helm upgrade` kps 才关得掉）。
    - ③切换手册改了六处（第二节的 `--no-hooks`、节点不在时连接是挂住的、半同步那一条写上 K5 的结果；第三节写上演练的结果、“删 PVC 在 uncordon 之前”、cdc 临时换源；“CDC 换源”那一条）。`docs/runbooks/cdc.md` 加了临时换源的做法。
    - ④[ADR-0055](adr/0055-cdc-pipeline-supervisor.md)：cdc 的每条流水线由监督者包着（`services/cdc/internal/capture/supervisor.go`），失败后在进程内退避重启，进程不退出。新指标 `cdc.pipeline.failures`，**没有配告警**。单元测试带 `-race` 过了，全仓库 `make lint test` 过了（75 个包）。**没有构建镜像、没有上线、没有在集群上验。**
    - ⑤登记进了计划文件（K5b，K6 的前面），完整的假设写了。**还没有动手。**
    - ⑥提交推送了（看 `git log`；CI 看 `gh pr checks 22`）。子 Agent 的 worktree 和分支删了。本机 compose 起着（跑测试用），K5b 压测前要 `make down`。
  - **留给主人定的**（都在计划文件 K5 的结果里）：①上面落库卡住的三条改法；②节点失联的告警、`CDCPipelineMissing` 的时长；③切换手册要改的三处（第二节的 `helm upgrade` 加 `--no-hooks`、第三节写上演练的结果和临时换源、uncordon 之前先定从库的 PVC）；④cdc 一条流水线失败拖停另一条要不要改；⑤`k3s-agent-2` 的断电（上面是没有从库的 `mysql-main` 和闸门主库）做不做。
  - **集群现在**（01:05 看的）：三个节点 Ready，没有不正常的 Pod，只有 Watchdog 在响。两个订单库主库在序号 0、半同步 ON（各 1 个从库在确认）；**`mysql-order-1-1` 的盘是这次新 CLONE 的，`mysql-order-0-0`、`mysql-order-1-1` 今天 00:28 前后重启过，订单库内存的基线要从今天重新算**；闸门主库 `redis-gate-1`，`redis-gate-0` 是重建的（坏的 AOF 留在它的卷里的 `broken-20261202/`，112M，没有删）；缓存主库 0、1、2 分在三个节点；入口 Envoy 两个工作节点各一个；istiod 在 `k3s-agent-1` 和 `k3s-server` 各一个；cdc、KEDA 在 `k3s-agent-1`。`k3s-agent-1` 上的 Pod 都是 00:27 之后建的。镜像没有变（order、gateway `e364eab-p4`，inventory、payment、orderindex `d249525-p4`，cdc `76aa917`，agent `2ad4fab`；cdc 用同一个 tag 重新部署过两次）。探针起回来了，压测停了，**本机 compose 是停着的**（压测前 `make down`，没有再起；本机跑测试前先 `make up`）。**SKU 下次从 13724 起。** Agent 的 webhook 仍然关着。
  - **下一步**：①主人说提交、推送就做（计划文件、本文件；`592728e` 也还没推）；②主人定上面“留给主人定的”五件；③K6（叠加三种，每一项单独同意）；④第一、二档的盲测（主人要有整块时间）；⑤12 月 3 日前后看订单库内存的基线（注意上面说的重启）；⑥阶段 6：Agent 的轮数上限和提示词。

- **2026-12-01 约 14:45 UTC（上一条；其中“下一步”的①到这里由上一条接着）**：**主人回了六条：提交并推送、上线、删失败的 Job、K3 剩下的两步和新软线的验证、入口和网格的连接超时、“处理完以上内容后我在新会话开始 K5”。前五条都做完了，都提交推送了（看 `git log`；CI 看 `gh pr checks 22`）。下一步是 K5，等主人在新会话里开始。**
  - **提交**：`e364eab`（上一条列的全部改动，加入口和网格的连接超时、ADR-0054）。提交前全仓库 `make lint test`、`make rules-test`、`make alertmanager-test`、`make envoy-validate` 都过。CI 第一次 33 项里 `faults` 失败（inventory 的 `TestStockLastKnownVariant`，计时类用例，这次提交没碰 inventory），重跑通过；**这个用例是偶发的，2026-11-27 修过一次还会出**，没有再改。之后的文档和 `order.yaml` 的开关在下一个提交里。
  - **上线（13:34 到 13:42 UTC）**：告警规则和 kps 的 values 下发了（自带的 `KubeAPIDown` 关了，Prometheus 里只剩自己写的那条；新的四条规则都在）。order、gateway 滚动到 `e364eab-p4`。**租约按 ADR-0053 分两步**：13:35 上代码（开关关着），看着库 0 的租约表里旧副本的号放掉、过期 5 分多钟，13:41 在 `deploy/cluster/services/order.yaml` 里打开 `WORKER_LEASE_PER_DB` 再滚动一次；核对过库 0 租的是 2、3 号，库 1（表是这次新建的）是 16、17 号。**现在的镜像：order、gateway `e364eab-p4`，inventory、payment、orderindex `d249525-p4`，cdc `76aa917`，agent `2ad4fab`。**
  - **入口和网格的连接超时（ADR-0054）**：入口对 gateway 加了 1 秒连接超时和主动健康检查（每秒探 `/healthz`，3 次不通摘掉，恐慌阈值 0），在入口 Envoy 的管理端口上核对过；网格的七条 DestinationRule 加了 `connectTimeout: 1s`。没有配被动摘除（gateway 降级答的 503 会让两个副本一起被摘）和请求超时，理由在 ADR 里。**没有用 K4 那样的分区重验。**
  - **失败的 Job 删了**（`recon-hourly-29935327`）；之后三个整点的对账都成功。
  - **K3 第三轮做完了，K3 勾了**（计划文件 K3 的“第三轮”两条）。稳态压测 13:42 到 14:21，三步节点全程 Ready、入口 5xx 是 0。①新软线管用：过 2500Mi 约 100 秒后驱逐吃内存的 Pod 自己，那时 `MemAvailable` 2278 MB，离悬崖约 1.3 GB；②压在线下时被驱逐的只有 MetalLB 的 speaker 和 `otel-agent`（DaemonSet，原地重建又被驱逐），47 秒后轮到吃内存的 Pod 自己，**业务 Pod 一个没动**（它们的用量低于 requests）；③磁盘：85% 时回收镜像、`AgentDiskLow` 响、低于 5% 时 3 秒内驱逐它自己。`wait-quiet`、对账、`load verify` 都过，134 万请求失败 5 个。**没有照上一条的建议先切订单库 0**：改成吃内存用进程持有、容器 limits 当硬上限、保险线 1500 MB，三道保险都没碰到。记录在 `tmp/p4-k3-r3/`（不入库）。
  - **集群现在**（14:40 看的）：三个节点 Ready，没有不正常的 Pod，只有 Watchdog 在响；入口的 Envoy 两个工作节点各一个；探针起回来了，压测停了，本机 compose 起着。**SKU 下次从 13704 起。** Agent 的 webhook 仍然关着。
  - **约 15:10 UTC 补的（主人回“留着没做的小项都改一下”；改了、下发了；主人随后回“提交并推送”，提交推送了，CI 看 `gh pr checks 22`）**：下面③⑤⑥三项做了。③MetalLB 的 speaker 加了内存 requests 64Mi 和 `system-node-critical` 优先级（`deploy/cluster/metallb/values.yaml`，`addons.sh metallb`），`otel-agent` 的内存 requests 提到和 limits 一样的 256Mi（`monitoring.sh collector`）；`k3s-agent-2` 的内存 requests 因此又多约 190Mi，余量只剩几十 Mi。⑤`TestStockLastKnownVariant` 改成最多试 3 次、有一次没多等就算过（排队是每次都等，抖动是偶尔的），带 faults 标签连跑 5 遍过了。⑥入口对 gateway 加了 5 秒请求超时（ADR-0054 更新了；gateway 的接口都在 3 秒总时限内、没有长轮询），集群上的策略核对过，探针走入口正常。①②④没有做：①②是故障验证，④（istiod 加副本）要占内存、算架构上的取舍，等主人定。
  - **约 15:40 UTC 补的（主人回“istiod 加一个副本吧”；改了、下发了；主人随后回“提交”，提交了，**没有推送**：主人只说了提交）**：下面的④做了。istiod 两个副本，硬性反亲和，去掉了“不上控制面节点”的限制（`k3s-agent-2` 放不下），现在 `k3s-agent-1` 和 `k3s-server` 各一个；滚动改成先停后起（`rollingMaxSurge: 0`）；chart 自动带了一个 PDB（最少 1 个）。`mesh.sh up` 下发，`make mesh-check` 过了，10 个边车分连在两个 istiod 上。ADR-0029 补了一句。**K5 的假设要跟着改**：`k3s-agent-1` 断电后 `k3s-server` 上的 istiod 还在，业务 Pod 应当能在 `k3s-agent-2` 上建出来（放不放得下是另一回事：它的内存 requests 98%）。
  - **留着没做的（都不挡 K5）**：①入口的新配置没有用分区重验；②“库 0 不通时库 1 的用户照常下单”没有做故障验证（K5 正好会看到：`k3s-agent-1` 断电时库 0 的主库不在，库 1 的用户应当还能下单，登记的假设要按这个改）；③speaker 和 `otel-agent` 的内存 requests 该补（现在节点内存紧张时先被驱逐的是它们）；④istiod 单副本、它不在时业务 Pod 建不出来（上一条）；⑤`TestStockLastKnownVariant` 偶发；⑥入口没有配请求超时。
  - **下一步**：①**K5**（`k3s-agent-1` 断电，主人在场，新会话）。做之前把完整的假设写在计划文件 K5 下面，注意现在和登记时不一样的：租约按库各租一个、入口有主动健康检查、软驱逐线、延迟关单没有重试上限；压测前 `services.sh probe-stop`、`make down`；②K6；③盲测；④12 月 3 日前后看订单库内存的基线（今天几次重启过）；⑤阶段 6：Agent 的轮数上限和提示词。

- **2026-12-01 约 10:35 UTC（上一条；其中“没有提交”“没有上线”“下一步”到这里作废）**：**主人（出门前）对上一条列的十件事全部回了“做”：K2 三件、K3 三件（含重做 K3）、K4 三件、K1 的 `KubeAPIDown` 改短。代码和规则都写了、本地验过；重做 K3 时又把 `k3s-agent-1` 拖死了一次。这一轮的改动都没有提交、没有上线（主人没有说）。**
  - **重做 K3（计划文件 K3 的“重做的结果”）**：a（每秒 4 MB）成功，软驱逐线起了作用，业务无感。**a2（每秒 13 MB）把节点又拖死了**：量到卡死点是节点的 `MemAvailable` 约 1.0 GB、kubelet 算的可用内存约 1.4Gi，硬线 1Gi 在它下面、到不了。Pod 自带的保险线定低了（主会话的错），而且用内存盘占内存，进程死了也不放。10:02 经虚拟机的 guest agent 删掉文件后节点恢复；**订单库 0 的主库 09:54 到 10:08 不在，约 14 分钟**（其中 5 分钟是节点带着内存压力的污点、有状态 Pod 调度不上去）。数据没有丢（`wait-quiet`、对账、`load verify` 都过；75 张受理了没落库、占用被回收）。b、c 没有做。**今天不再做内存的实验。**
  - **驱逐的软线又调了一次并上线了**：`memory.available<2500Mi` 持续 30 秒（ADR-0051 的“重做 K3 之后改的”）。硬线 1Gi 没有动，实际只有软线起作用。没有重验。
  - **写了、本地验过、没有上线的代码**（全仓库的 `make lint test` 没有跑，跑的是 `pkg` 和 `services/order` 两个模块，都过；`make e2e` 过；`make rules-test` 过）：
    - 时钟回拨答降级 503（`services/order/internal/service/submit.go`，原因码还是 `ORDER_LANDING_UNAVAILABLE`）。
    - 未认领的占用存在了多久按 Redis 的时钟算（[ADR-0052](adr/0052-hold-age-on-redis-clock.md)；`pkg/stockgate` 的 `HoldsOlderThan`、`WithRequestTime`，order 的 reaper）。
    - 延迟关单去掉 10 次重试上限（order 的 `main.go`）。
    - 节点号的租约按订单库各租一个（[ADR-0053](adr/0053-worker-id-lease-per-order-db.md)；`pkg/idgen` 的 `OpenRange`、`ByShard`，order 的 `openIDs`，开关 `WORKER_LEASE_PER_DB` 默认关）。**上线必须分两步：先上代码（开关关着），所有副本换完、再等几分钟，才能开开关；反过来可能发出重复的订单号。** `openIDs` 开着开关的那条路只有 `pkg/idgen` 的单元测试，没有在 e2e 或集群上走过。
    - 告警（Sonnet 子 Agent 在 worktree 里写，提交 `419f42d`，主会话读了规则、`git cherry-pick -n` 并进工作区后改了两条）：`KubeAPIDown` 重写成 `absent(up{job="apiserver"} == 1)`、`for: 3m`（自带的在 values 里关掉）；`NodeMemoryAvailableLow`（2.5 GiB、2 分钟）、`NodeMemoryAvailableCritical`（1.5 GiB、30 秒）加一条抑制；`CrossNodeLinksDown`（推断型：MySQL 一侧和 Redis 一侧的跨节点复制链路同时断、节点都 Ready）；节点时钟的两条自带规则本来就在（`NodeClockSkewDetected`、`NodeClockNotSynchronising`，子 Agent 用 `helm template` 核对的，没有在集群上看），只补了手册。四份新手册。**规则没有下发到集群**（`monitoring.sh rules`；`KubeAPIDown` 那条还要 `helm upgrade` kps 才关得掉自带的）；Alertmanager 的 `inhibit-test` 没有跑。**worktree `.claude/worktrees/agent-a726d98964b701ea9` 和分支 `worktree-agent-a726d98964b701ea9` 还没有删**，提交之后删。
  - **K4 的“入口后面一半端点连得上但不通”查了，没有改**（计划文件 K4 结果的 b）：入口对 gateway 的后端策略没有连接超时、请求超时、健康检查、摘除，挂住的请求撑爆并发上限，连好的那一半也被拒绝；网格的 DestinationRule 没有配连接超时。建议的改法写在那里，等主人定。
  - **集群现在**（10:32 看的）：三个节点 Ready；五个服务各两个副本、分在两个工作节点；cdc、istiod、KEDA 在 `k3s-agent-1`；两个订单库主库在序号 0、半同步 ON；闸门主库 `redis-gate-1`；缓存主库 0、1、2 分在三个节点；探针起着，压测停了，本机 compose 起着。**在响的**：`ReconRunFailed`、`KubeJobFailed`（10:07 的 `recon-hourly-29935327` 因为库不在失败了；主会话想复跑并删掉失败的 Job，**被权限检查拦了，没有做**，等主人说；下一个整点的对账成功后前一条会消）、下单和支付可用性的中速燃烧（critical，事故留下的窗口，会自己消）。镜像没有变。**SKU 下次从 13684 起。** `k3s-agent-1` 上的 Pod（订单库 0 主库、订单库 1 从库、`kafka-dual-2`、`redis-gate-0`、`redis-cache-0`、`-5` 等）是 10:08 重建的。Agent 的 webhook 仍然关着。
  - **下一步**：①主人说提交、推送就做（之后删 worktree 和分支）；②主人定上线：告警规则下发；order 的新镜像（四处代码改动，租约的开关先关着），上线后要不要用 K2 的办法（时钟回拨）重验前两处；③主人定失败的 Job 删不删；④K3 剩下的（b、c、新软线的验证）还做不做、怎么做（建议的条件写在计划文件 K3“重做的结果”的最后）；⑤入口和网格的连接超时、健康检查改不改；⑥K5、K6 等主人在场；⑦其余同下面几条“下一步”里还在的（盲测、12 月 3 日看订单库内存的基线并注意今天两次重启、阶段 6）。

- **2026-12-01 约 09:25 UTC（上一条；其中“下一步”到这里作废）**：**主人回“驱逐线调一下；K2、K3、K4 具体留的是什么（在对话里答了）；提交并推送；我准备出门了，K5等我回来再做”。都做了，提交推送了（看 `git log`；CI 看 `gh pr checks 22`）。**
  - **驱逐线**：[ADR-0051](adr/0051-kubelet-eviction-thresholds.md)，三个节点硬线 `memory.available<1Gi`、软线 `<2Gi` 持续 90 秒，已上线并在 `configz` 上核对过。每个节点可分配内存少 824Mi，**`k3s-agent-2` 的内存 requests 到了 97%，只剩约 250Mi 能再调度**。**没有重做 K3 来验**（新的故障注入，等主人回来说）。
  - `scripts/cluster/k3s.sh` 的 `sync_file` 改了（写配置失败不再被吞掉；计划文件 K3 的结果里有经过）。第一次下发时三个节点的 k3s 带着旧配置各多重启了一次，没有损害。
  - **集群现在**（09:20 看的）：三个节点 Ready，没有不正常的 Pod；在响的只有 Watchdog 和下单、支付可用性的慢速燃烧（K3、K4 留下的长窗口，会自己消）。cdc、istiod、KEDA 回到了 `k3s-agent-1`；MetalLB 的 controller 还在 `k3s-server`。其余（镜像、SKU 下次从 13664 起、Agent 的 webhook 关着、探针起着、本机 compose 起着）同下一条。
  - **下一步**：①主人回来后：要不要重做 K3（验新的驱逐线，再接着做 b、c）；K5（强制断电，主人在场）；②K2、K3、K4 留下的几件改不改（下一条的②③和计划文件各项结果的末尾），主人还没有回；③其余同下一条“下一步”的④到⑦。

- **2026-12-01 约 08:45 UTC（上一条；其中“没有提交”“下一步”的①②到这里作废）**：**主人回“提交并推送，Job 删掉，B6可以按照你建议做”。提交推送了（`96589a7`，PR 22 CI 33 项全过，`ci-watcher` 报的）；失败的 Job 删了；B6 做了 K1、K2、K4，K3 只做了第一步并且做成了一次事故。之后的改动（计划文件、本文件）没有提交。**
  - **K1 控制面停 10 分钟**：全过。102.6 万个请求失败 6 个；只有 `etcdInsufficientMembers` 响（`KubeAPIDown` 的 `for` 是 15 分钟，够不着）；三个控制器（envoy-gateway、keda-operator、Strimzi）连不上 apiserver 自己退出、反复重启，数据面不受影响。
  - **K2 一个 order 副本的时钟回拨 90 秒**：和假设一致。发号停正好 90 秒（1422 个 500，边车没有摘它）；撤的时候 135 个降级；回收任务收走 7 张刚受理的订单（比估的几百张少得多）；`load verify` PASS。留给主人定的三件在计划文件 K2 的结果里（回拨该不该按降级答、回收任务对时钟差的假设、节点时钟的告警）。
  - **K3 第一步是事故（07:22 到 07:31 UTC）**：吃内存的 Pod 没有被驱逐，把 `k3s-agent-1` 拖死约 6 分钟，节点 NotReady，上面所有 Pod 被重建（包括订单库 0 的主库），下单停了约 6 分半，之后自己恢复。**根因**：节点“可用”的 7.9 GB 里 7.4 GB 是页缓存，挤到剩 1 GB 时节点就卡在回收里，离 kubelet 的驱逐线（200Mi）还远，内核 OOM 也不触发。**数据没有丢**（`wait-quiet`、对账、`load verify` 都过）。b、c 两步取消了。经过、主会话做错的地方、留给主人定的四件（**驱逐线要不要调**、节点内存的告警、b 和 c 还做不做、延迟关单 10 次上限把“连不上库”送进死信）在计划文件 K3 的结果里。K3 的 checkbox 没有勾。
  - **K4 两个工作节点之间分区 5 分钟**：比假设重。下单全停（两个 order 副本各缺一样必需的依赖），客户端约 85% 的请求失败，撤掉 30 秒内恢复；`load verify` PASS（19 张受理了没落库、占用被回收，是允许的结局）。缓存集群切了一次主，事后切回三个节点各一个主库。值得想的三件在计划文件 K4 的结果里。
  - **这一轮在集群上做过、不在登记范围里的收尾动作**：K3 之后按手册删了落在 `k3s-server` 上的入口 Envoy 的 Pod、删了 order 的一个副本（让两个副本回到两个节点各一个）；K4 之后在 `redis-cache-0` 上 `CLUSTER FAILOVER`。
  - **集群现在**（08:40 看的）：三个节点 Ready，没有不正常的 Pod，只有 Watchdog 在响；两个订单库主库在序号 0、半同步 ON；闸门主库 `redis-gate-1`；缓存主库 0、1、2 分在三个节点；探针起回来了，压测停了，本机 compose 起着。**和以前不一样的摆法**：cdc、istiod、KEDA 现在在 `k3s-agent-2`，MetalLB 的 controller 在 `k3s-server`（K3 的事故之后重建到那里的，没有动）；`k3s-agent-1` 上五个服务的 Pod、订单库 0 主库、订单库 1 从库、`kafka-dual-2`、`redis-gate-0`、`redis-cache-0`、`-5` 都是 07:30 重建的。镜像没有变（order `a031a7e-p4`，gateway、inventory、payment、orderindex `d249525-p4`，cdc `76aa917`，agent `2ad4fab`）。**SKU 下次从 13664 起。** Agent 的 webhook 仍然关着。
  - **下一步**：①主人说提交、推送就做；②主人定 K3 留下的事，先定驱逐线（改 `deploy/cluster/k3s/agent.yaml` 和 `server.yaml`、逐个节点重启 k3s），改完用慢慢涨的办法重做 K3 的 a、b、c；③主人定 K2、K4 留下的几件改不改；④K5（强制断电 `k3s-agent-1`，主人要在场约一个半小时；`vm.sh poweroff`、`start` 没有在宿主机上跑过）和 K6（叠加三种）另约时间，每一项单独同意；做 K5 之前注意现在 cdc、istiod 不在 `k3s-agent-1` 上了，登记里的假设③要跟着改；⑤主人有整块时间时做第一、二档的盲测；⑥12 月 3 日前后看订单库内存的基线（**注意 `mysql-order-0-0`、`mysql-order-1-1` 今天 07:30 重启过，基线要重新算**）；⑦阶段 6：Agent 的轮数上限和提示词。

- **2026-12-01 约 05:50 UTC（上一条；其中“没有提交”“下一步”到这里作废）**：**主人说“根据 PROGRESS 继续”。上一条的文档已经提交推送了（`58684b8`）。这一轮没有碰集群（只读地看了），把 4b 剩下的最后一批 B6（集群和叠加）登记进了计划文件，等主人逐项同意。改动没有提交（主人没有说）。**
  - **4b 现在的位置**：B0 到 B5 都做完了。计划文件最下面按类别列的清单里，第三档做过的五项这次勾了（主库宕机、磁盘写满、闸门主节点宕机、Redis 整体不可用、broker 宕机，各自指回 T1 到 T6）。**没有勾的分两种**：①第一、二档的（Go 代码缺陷八类、应用层、网络、MySQL 和 Redis 的其余几项、Kafka 的两项）：场景都带负载试过、进了盲测的池（第一档 18 个、第二档 10 个），差的是主人的盲测和复盘（`docs/postmortems/` 里只有 4a 走通时的两篇），要主人坐下来做（设计 4b 第 4 节；主人 2026-11-26 试过一次没有做成）；②B6 的（集群四项、综合三项）：这次登记了。
  - **B6 的登记**（计划文件“B6：集群和叠加”，六项 K1 到 K6，从轻到重）：K1 控制面停 10 分钟；K2 一个 order 副本的时钟回拨 90 秒；K3 节点内存、磁盘压力触发驱逐（三步）；K4 两个工作节点之间网络分区 5 分钟；K5 强制断电 `k3s-agent-1` 15 分钟（要手工切订单库 0，主人要在场约一个半小时）；K6 叠加三种（秒杀加闸门切换、发布加停 broker、缓存不通加删订单库主库）。每一项写了做法、假设、影响、撤法。事实是两个 Haiku 检索子 Agent 查的，主会话核对了发号器、租约、`submit.go` 里发号失败的处理、`reaper.go`。
  - **登记时读代码看到的两件（都没有改，K2 是量它们的）**：①发号器遇到时钟回拨答的是内部错误（500），不是降级；②回收任务按“受理时间早于自己的时钟减 1 分钟”判孤儿，副本之间时钟差超过 1 分钟时会把另一个副本刚受理的订单的占用收走（已受理的订单落不了库）。
  - **登记时只读地看到的集群事实**（计划文件 B6 开头的表）：CPU 的 requests `k3s-agent-1` 77%、`k3s-agent-2` 81%，一个工作节点不在时另一个装不下它的业务 Pod；cdc、istiod、CoreDNS 都只有一个副本；闸门的主库在 `redis-gate-1`（`k3s-agent-2`）。
  - **脚本**：`scripts/cluster/vm.sh` 加了 `poweroff <名字>`（只断电，不删盘）和 `start <名字...>`，给 K5 用；`shellcheck` 过了，**没有在宿主机上跑过**。
  - **改了没有提交的**：计划文件、`vm.sh`、本文件。
  - **集群现在**（05:26 看的）：三个节点 Ready；在响的只有 Watchdog 和 `KubeJobFailed`（T5 那次失败的 `recon-hourly-29934787`，Job 对象不删它就一直响；之后的每小时对账都成功了。删这个 Job 要主人说一句，2026-11-26 主会话想删同类的被权限检查拦过）。镜像、SKU（下次从 13584 起）、Agent 的 webhook（关着）同下一条。
  - **下一步**：①主人说提交、推送就做；②主人定 B6 从哪一项开始、哪几项做（建议 K1 → K2 → K3 → K4，这四项主人不用在场；K5、K6 另约时间），同意一项做一项，做之前把完整的假设写在那一项下面；③主人有整块时间时做第一、二档的盲测（`make chaos-blind POOL=1`，稳态压测先跑 30 分钟）；④12 月 3 日前后看订单库内存的基线；⑤要不要删那个失败的 Job；⑥阶段 6：Agent 的轮数上限和提示词。

- **2026-12-01 约 05:20 UTC（上一条；其中“没有提交”“下一步”到这里作废）**：**主人回“提交并推送，半同步对照做一下，落库延迟也查一下”。都做了。之后的文档改动没有提交。**
  - **提交并推送**：`07b62c0`（三项调查和回放冲突的更正）。
  - **落库延迟为什么越跑越高**（计划文件 T5 的同名一条）：是提交变慢，不是排队。第 3 到 5 分钟这块消费级 NVMe 从快档掉到慢档（单次刷盘 2 到 3 → 6 到 9.5 毫秒，3b 第 2 轮第 6 节查清过的现象），第 15 分钟起超时关单开始。和半同步无关。**以后比两段压测的延迟，窗口都取第 18 分钟以后的稳态。**
  - **半同步对照**（`RUN_ID=p4-t5g-semisync-ab`，同一轮里关、开、关、开）：稳态下每次提交多约 1 毫秒，落库延迟多 2 到 4 毫秒（约 1%），小于波动。之前的“多 75 毫秒”不成立。表在 ADR-0048。对账差异 0，`load verify` PASS。
  - **改了没有提交的**：ADR-0048、计划文件、本文件。
  - **集群现在**（05:15 看的）：两个订单库半同步 ON；五个 MySQL 实例正常，主库都在序号 0；探针起回来了，压测停了，本机 compose 起着。**镜像：order `a031a7e-p4`，gateway、inventory、payment、orderindex `d249525-p4`，cdc `76aa917`，agent `2ad4fab`。SKU 下次从 13584 起。** Agent 的 webhook 仍然关着。
  - **下一步**：①主人说提交、推送就做；②T5 和它带出来的事都收完了，没有遗留的调查；③12 月 3 日前后看订单库内存的基线；④4b 实验清单里下一个没有勾的（计划文件里 goroutine 泄漏等代码缺陷类）；⑤阶段 6：Agent 的轮数上限和提示词。

- **2026-12-01 约 04:20 UTC（上一条；其中“下一步”到这里作废）**：**主人回“查一下半同步多出来的75毫秒的原因，services.sh 的新顺序部署验证一下，cdc 那条 row updated without bumping version 查一下”。三件都做了，结论在计划文件 T5 的“三项调查”。改了文档，没有提交（主人没有说）。**
  - **cdc 那条**：报得对。binlog 回放把一张被新主库判成失败的订单悄悄盖回了待支付（有主键时回放不核对前镜像）。**之前写进手册的“回放遇到冲突会报错、不会悄悄盖掉”对 UPDATE 是错的**，切换手册、ADR-0050、计划文件的面试考点都更正了。那张订单最后是已关单，对账过了，没有留下坏数据。
  - **75 毫秒**：大部分是比较的窗口错开造成的（落库延迟每一轮都随时间往上爬），加上那一轮开跑前 MySQL 刚重启。MySQL 自己量的半同步等待是每个事务 0.9 到 1.6 毫秒。干净的对照要再发压，没有做。数在 ADR-0048。
  - **`services.sh`**：验了，新 Pod 0 次拒绝。**order 现在的镜像是 `a031a7e-p4`**（04:08 滚动的，代码和 `f5ed5dd-p4` 一样）；其余同下一条。
  - PR 22 在 `a031a7e` 上 CI 31 个 job 全过（`ci-watcher` 报的）。
  - **下一步**：①主人说提交、推送就做（文档）；②可以做、要主人同意的：同一轮压测里关 5 分钟半同步做对照；③没有查的：落库延迟为什么每一轮都越跑越高（两种模式都是，65 → 270 毫秒）；④其余同下一条的“下一步”②③④。

- **2026-12-01 约 03:55 UTC（上一条；其中“下一步”的①到这里作废）**：**主人回“提交并推送，MySQL的重启可以现在做”。都做了。**
  - **提交并推送**：`6189ad0`（五个小项），之后是记录这次重启的文档提交（看 `git log`）。CI 由 `ci-watcher` 在看，结果看 `gh pr checks 22`。
  - **MySQL 的重启**（03:45:48 到 03:47:43，`middleware.sh mysql`）：五个 Pod 依次重启，没有 `ANOMALY`，两个订单库半同步 ON、从库线程在跑，outbox 只发奇数。**集群上的三个 MySQL release 和仓库一致，再 `middleware.sh mysql` 不会重启 Pod；以后改 chart 里的脚本（除了 `run-mysqld.sh`）也不会。**
  - **T5 和它留下的事到这里全部做完**：三个改进项（ADR-0048、0049、0050）上线并验过，五个小项都落地了。经过在计划文件 T5 下面，从“4b 的结果”一直到“留下的五个小项”。
  - **集群现在**（03:50 看的）：五个 MySQL 实例 1/1，主库都在序号 0；12 个业务 Pod 正常；探针起着，压测停了，本机 compose 起着。**镜像：order `f5ed5dd-p4`，gateway、inventory、payment、orderindex `d249525-p4`，cdc `76aa917`，agent `2ad4fab`。** 在响的：`OrderPaymentAppliedBeforeClose`（03:40 取消路径的验证造出来的，15 分钟的窗口过了自己消）、下单和支付的慢速燃烧（今天几轮演练留下的）、`KubeJobFailed`，没有再看一眼。**SKU 下次从 13564 起。** Agent 的 webhook 仍然关着。
  - **下一步**：①没有动的：半同步让落库中位数多了约 75 毫秒，原因没有查，更高的压测档没有压；`services.sh` 的新顺序没有在真的部署里验过；cdc 那条 `row updated without bumping version`；②12 月 3 日前后看订单库内存的基线；③4b 实验清单里下一个没有勾的（计划文件里 goroutine 泄漏等代码缺陷类）；④阶段 6：Agent 的轮数上限和提示词。

- **2026-12-01 约 03:50 UTC（上一条；其中“没有上线”“没有提交”“下一步”的①②到这里作废）**：**主人回“提交并推送，留下的小项都改一下”。文档提交推送了（`37a19ac`）；五个小项改了四个半，改动没有提交。**
  - 改了并且已经在集群上的：告警规则（`MySQLReplicaMetricsMissing` 按组判断、新告警 `OrderPaymentAppliedBeforeClose`，`make rules-test` 过了，已下发）；取消路径在集群上验了（计划文件 T5 的“留下的五个小项”）。
  - 改了、不需要上线的：`scripts/cluster/services.sh` 滚动之前先下发访问控制（没有在真的部署里验过）。
  - **改了、没有上线的：MySQL chart 的 Pod 模板校验和只算 `server.cnf` 和 `run-mysqld.sh`。集群上的三个 MySQL release 现在和仓库差这一个注解，下一次 `middleware.sh mysql` 会滚动重启五个 MySQL 的 Pod**（约 2 分钟，每个主库十几秒写不进去）。等主人定什么时候做。
  - **没有提交的**（`git status`）：chart 的 `statefulset.yaml`、两个规则文件和它们的测试、`services.sh`、两篇 ADR、两个 runbook、计划文件、本文件。
  - 集群、镜像同下一条；`OrderPaymentAppliedBeforeClose` 03:45 前后在响（验证造出来的，15 分钟后自己消）。本机 compose 起着，探针起着。**SKU 下次从 13564 起**（13563 上多了两张手工测试的订单，用户 549755990001）。
  - **下一步**：①主人说提交、推送就做；②主人定 MySQL 那一轮重启的时间；③仍然没有动的：半同步多出来的 75 毫秒没有查原因、更高的压测档没有压；cdc 那条 `row updated without bumping version`；12 月 3 日看订单库内存的基线；阶段 6；④4b 实验清单里下一个没有勾的（计划文件里 goroutine 泄漏等代码缺陷类）。

- **2026-12-01 约 03:35 UTC（上一条；其中“没有提交”“下一步”的①②到这里作废）**：**主人回“提交并推送，取消订单的洞也补上，现在可以上线验证”。都做了：三个改进项提交推送、上线、带负载验了一轮，全过。验证之后的文档改动没有提交。**
  - **提交并推送**：`2b1cc33`（三个改进项）、`f5ed5dd`（取消订单前也查支付单）。PR 22 在 `f5ed5dd` 上 CI 31 个 job 全过（`ci-watcher` 报的；`2b1cc33` 那次的 `faults` 是被新的推送取消的）。子 Agent 的 worktree 和分支删了。
  - **上线**：order `f5ed5dd-p4`（02:35）；MySQL 的 chart（02:37 到 02:39，五个 Pod 重启过）；告警规则下发了。**现在的镜像：order `f5ed5dd-p4`，gateway、inventory、payment、orderindex `d249525-p4`，cdc `76aa917`，agent `2ad4fab`。** 两个订单库半同步开着（`Rpl_semi_sync_source_status=ON`），自增步长 2/1、2/2。
  - **验证全过**（计划文件 T5 的“验证的结果”，`RUN_ID=p4-t5c-verify`）：带负载强制删订单库 1 的主库、不制造缺口，旧主库回来多出来的事务是 0 个，没有回放、没有删 PVC，`recon` 差异 0、`load verify` PASS（55982 单）；3 张手工改回待支付的已支付订单到期时自动变回已支付；`MySQLSemiSyncFellBack` 响了又消了。**半同步的代价**：落库延迟中位数 91 → 166 毫秒、p99 475 → 628 毫秒，受理不变（不是严格对照）。
  - **改了没有提交的**：三篇 ADR（各加了“上线和量到的”）、计划文件（三个改进项勾了、验证的假设和结果、面试考点）、本文件。
  - **集群现在**（03:30 看的）：五个 MySQL 实例 1/1，主库都在序号 0，`middleware.sh mysql` 没有 `ANOMALY`；三个节点可调度；探针起回来了，压测停了，本机 compose 起着。在响的应当只剩这一轮留下的 SLO 中速、慢速燃烧和 `KubeJobFailed`（会自己消），没有再看一眼。**SKU 下次从 13564 起。** Agent 的 webhook 仍然关着。
  - **下一步**：①主人说提交、推送就做（文档）；②留下的小项，都没有动，等主人定：部署脚本先滚动后下发访问策略（新增调用边时有十秒的拒绝窗口）；`MySQLReplicaMetricsMissing` 把从库写死成 `-1`，切换之后会误响；`order_close_payment_checks_total{outcome="succeeded"}` 还没有配告警；半同步多出来的 75 毫秒没有查原因，更高的压测档没有压；取消路径没有在集群上造过情形；MySQL 的 Pod 模板校验和把脚本算在里面，以后改脚本都会重启数据库；③上一条和更早的“下一步”里仍然在的：cdc 那条 `row updated without bumping version`、12 月 3 日看订单库内存的基线、阶段 6；④4b 实验清单里下一个没有勾的（计划文件第 429 行起：goroutine 泄漏等代码缺陷类）。

- **2026-12-01 约 03:00 UTC（上一条；其中“没有提交”“没有上线”“下一步”到这里作废）**：**主人回“提交并推送，3张订单手工改成已支付，三个改进项做一下吧”。文档提交推送了（`eefea82`，PR 22 CI 33 项全过，`ci-watcher` 报的，主会话核对了）；3 张订单修了、验了；三个改进项本地都做完了，没有提交、没有上线。**
  - **3 张订单**：手工改成已支付（`tmp/p4-t5b-switch/repair-paid.sql`，带状态和版本号的前置条件），重跑对账差异 0、`load verify` PASS。`ReconRunFailed`、`KubeJobFailed` 应当在下一次每小时的对账之后消，没有再看。
  - **三个改进项**（做法主人当场定的；计划文件 T5 下面有三个没有勾的 checkbox）：
    - 超时关单前查支付单，查到支付成功就补成已支付：[ADR-0049](adr/0049-check-payment-before-closing.md)，`services/order/internal/service/closecheck.go`，新的一跳 order → payment（3 秒）。
    - 主从错开自增步长：[ADR-0050](adr/0050-staggered-auto-increment.md)，chart 的 `files/autoinc.sh`。
    - 订单库半同步复制、1 秒退回异步：[ADR-0048](adr/0048-semi-sync-replication.md)，chart 的 `files/semisync.sh`、告警 `MySQLSemiSyncFellBack`、切换手册和 `docs/runbooks/mysql-replication.md`。
    - chart 的两项是 Sonnet 子 Agent 在 worktree 里写的（分支 `worktree-agent-a951ed1345320023e`，提交 `c9dec0e`），主会话看过 diff，用 `git cherry-pick -n` 并进了工作区。**worktree 和那个分支还没有删**，提交之后删。
    - 全仓库 `make lint test`（75 个包）、`make rules-test`、`make envoy-validate`、`make e2e` 都过了。
  - **没有提交的**（`git status`）：上面三项的代码、chart、网格和边车的配置、三篇 ADR、手册、runbook、计划文件、本文件。
  - **上线要主人点头，顺序有讲究**（都没有做）：
    1. 关单前查支付单：先 `services.sh` 下发网格的规则和授权（`deploy/cluster/mesh/payment.yaml`、`security/policies.yaml`），再构建、滚动 order。反过来的话 order 问不到 payment，关单全部停住（本机 e2e 里试出来过）。
    2. MySQL：`middleware.sh mysql` 会滚动重启五个 Pod（两个订单库各先从库后主库，`mysql-main` 也重启），每个主库十几到二十几秒写不进去。之后看 `status.sh` 里每个实例的自增步长、两个主库 `Rpl_semi_sync_source_status = ON`。
    3. 验证（故障注入和发压，逐项要同意）：告警的两个指标名在不在；开着半同步压一轮和之前的数对比；带负载再强制删一次主库、不制造缺口，看还丢不丢；造一张“支付成功、订单待支付”的订单看它到期时是不是变成已支付。
  - **集群现在**：没有变，同下一条（五个 MySQL 实例正常，主库都在序号 0；镜像没有变；SKU 下次从 13544 起；Agent 的 webhook 关着；探针起着；本机 compose 起着，`envoy-order` 重建过）。
  - **下一步**：①主人说提交、推送就做（之后删 worktree 和分支）；②主人定上线和验证做不做、什么时候做；③用户主动取消有和超时关单同样的洞，没有做，等主人定；④下一条“下一步”里的④⑤⑥仍然在。

- **2026-12-01 约 01:40 UTC（上一条；其中“没有提交”“这 3 张没有修”“下一步”的①②③到这里作废）**：**主人说“我现在有时间，继续T5”。T5 后一半（4b：订单库 1 的主库长时间不在、照切换手册第二节手工切换）做完了，T5 勾了，B5 第三档六项全部做完。改了计划文件、切换手册、本文件，没有提交（主人没有说）。**
  - **主人当场定的**：开始；人为制造约 2 秒的复制缺口；多出来的事务补写；看过导出的内容后定了“70 个不冲突的回放、3 张已支付的不动看系统怎么报”；同意删旧主库的 PVC 重建。
  - **结果**（计划文件 T5 的“4b 的结果”，带一张四种结局的表）：压测 00:45:49 到 01:15:50（`RUN_ID=p4-t5b-switch`）。00:50:52 强制删主库，`MySQLDown` 2 分 22 秒后响，提升加改 Service 7 秒，库 1 读写不可用一共约 3 分钟，库 0 不受影响，服务没有重启。丢了 81 个事务（43 张订单）：35 张用 binlog 回放补回去了，5 张新主库已经自己处理了（跳过），**3 张支付成功的订单回放不了（outbox 的自增号在新主库上被占了），到期后被超时关单**。旧主库删 PVC 重新 CLONE（30 秒），之后切回序号 0。
  - **对账和 `load verify` 都失败，报的正好是那 3 张**（订单 915403748549722133、915403852035784705、915404211940556817：支付成功、预占已确认、订单已关单），别的没有差异。**这 3 张没有修**，所以 `ReconRunFailed`、`KubeJobFailed` 会一直响到修好为止。后镜像在 `tmp/p4-t5b-switch/extra-decoded.sql`（不入库，本机上）。
  - **切换手册第二节按演练改了**（`docs/infra/mysql-switchover.md`）：第 3 步不用 `middleware.sh mysql`（旧主库不在时它要等 30 分钟）；镜像里没有 `mysqlbinlog`；新加“多出来的事务”五条（先比两边的状态、按 GTID 排除冲突的、不加 `--force`、自增主键回放不了、有跳过就要重建）。
  - **集群现在**（01:35 看的）：五个 MySQL 实例 1/1，`mysql-order-1` 的主库回到序号 0（和仓库一致，`middleware.sh mysql` 没有 `ANOMALY`），`mysql-order-1-0` 的盘是新 CLONE 的；三个节点都可调度；探针起回来了，压测停了，本机 compose 起着。镜像没有变（见下一条）。**SKU 下次从 13544 起。** Agent 的 webhook 仍然关着。`wait-quiet` 顺带构建并推了两个 chaos 镜像（`7f603e0-dirty-20261201011710`、`...013107`）。
  - **下一步**：①主人说提交就提交这一批文档；②**主人定那 3 张订单怎么修**；③主人看 T5 留下的三个改进项要不要做（都没有动，计划文件“留给主人定的”）：超时关单前先看支付单的状态、outbox 的主键不用自增、半同步复制要不要重新掂量（ADR-0027）；④没有查清的：cdc 对回放的一个事务报了一次 `row updated without bumping version`，`MySQLReplicaMetricsMissing`、`DerivedDataCheckStalled` 响过没有细看；⑤上一条“下一步”里的②到⑥仍然在（`mysql-main` 不可用时支付和商家列表是不是 503、第二版对盘卡顿的情形、order 的镜像、12 月 3 日看订单库内存的基线、阶段 6）；⑥4b 实验清单里 B5 之后是什么，看计划文件第一个没有勾的。

- **2026-12-01 约 00:45 UTC（上一条；其中“下一步”的①做完了，到这里作废）**：**主人回“提交并推送，payment 和 orderindex 照第二版做，测试也补上”。都做了，上线了，又验了一次；改动都提交推送了（看 `git log`）。**
  - **提交**：`d1cac4e`（inventory 的第二版、payment 和 orderindex 的第一版）、`d249525`（`pkg/mysqlx.Guard`、payment 和 orderindex 的第二版、`pkg/testmesh` 和三个核对时限的测试），PR 22 在两个提交上 CI 都是 33 项全过（`ci-watcher` 报的，主会话核对了）。之后是记录这一轮的文档提交。
  - **上线**：inventory、payment、orderindex 滚动到 `d249525-p4`（线上那个临时构建的 inventory 换掉了）；验证之后 gateway 也滚动到 `d249525-p4`（原因见下一条）。**现在的镜像：gateway、inventory、payment、orderindex `d249525-p4`，order `d41d053-p4`，cdc `76aa917`，agent `2ad4fab`。**
  - **第四次实验（三个服务都是第二版，00:07:06 UTC 强制删 `mysql-main` 的 Pod）**：三个服务都是 0 次摘除，结束时没有告警在响，失败请求 2628 个（改之前约 7340），`wait-quiet`、对账、`load verify`（29384 单）都过。四次的数在 ADR-0047 的最后两节。
  - **试出一个疏漏，补了，没有再验**：新加的两个降级原因码 gateway 的旧镜像不认，支付和商家列表的降级错误被答成 409（不是 503 加 `Retry-After`）。gateway 滚动到新镜像之后没有再做实验，只有 gateway 的单元测试。**以后新加降级原因码，gateway 要先上线或者一起上线。**
  - **集群现在**（00:40 看的）：五个 MySQL 实例 1/1；探针起回来了，压测停了，本机 compose 起着；没有告警在响（没有再看一眼）。**SKU 下次从 13524 起。** Agent 的 webhook 仍然关着。
  - **下一步**：①T5 后一半（手工切换），等主人有一个小时能在场；②可以顺带验的：下次有 `mysql-main` 不可用的实验时看支付、商家列表是不是 503；③第二版对盘卡顿的情形没有专门压过（2 秒的时限会不会误伤 `Reserve`）；④order 的镜像还是 `d41d053-p4`，它用的 `pkg` 是旧的（不影响：它不产生也不解析那两个新原因码）；⑤12 月 3 日前后看订单库内存的基线；⑥阶段 6：Agent 的轮数上限和提示词。

- **2026-11-30 约 16:25 UTC（上一条；其中“没有提交”“临时镜像”“下一步”到这里作废）**：**主人先回“上线 inventory 并重做验证，payment 和 orderindex 也改”，看到第一版没有用之后回“第二步可以先跑下对比一下效果看看”。都做了。这一轮的代码和文档都没有提交；线上的 inventory 是没有提交的代码构建出来的临时镜像。**
  - **PR 22 在 `c16d105` 上 CI 33 项全过**（`ci-watcher` 报的，主会话核对了）。
  - **结论：光改错误码没有用，加了访问库的时限和熔断器之后有用。** 三次同样的实验（带账本压测、强制删 `mysql-main` 的 Pod、Pod 12 秒回来）的对照在 ADR-0047 的“两版和量到的”，过程在计划文件 T5 的 4a 下面。第二版：inventory 0 次被摘除，查库存和下单的失败从约 50 秒降到和库不在的时间差不多，失败请求 8821 → 3368；三轮的 `wait-quiet`、对账、`load verify` 都过。
  - **改了没有提交的**（`git status`，16 个路径）：`pkg/mysqlx/unavailable.go` 和测试（新）、`pkg/errx`（两个新的降级原因码）、inventory 的 `dbunavailable.go`、`service.go`、`gate.go` 和测试、payment 的 `service.go`、orderindex 的 `service.go`、`api/openapi/gateway.yaml`、`test/k6/lib/metrics.js`、gateway 的两个测试、ADR-0047 和索引、计划文件、本文件。全仓库 `make lint test` 过了（75 个包）。`make openapi` 跑过，生成的文件没有变化。
  - **线上的镜像**：inventory `c16d105-dirty-20261130153819-p4`（**临时构建，对应没有提交的代码；提交之后要用正式的 tag 重新构建、滚动一次**），order `d41d053-p4`，payment `1d3cb6d-p4`，gateway、orderindex `87c0ceb-p4`，cdc `76aa917`，agent `2ad4fab`。payment、orderindex 的改动没有上线。
  - **集群现在**（16:20 看的）：五个 MySQL 实例 1/1；探针起回来了，压测停了，本机 compose 起着；在响的应当只有几条会自己消的 SLO 燃烧告警和 `MeshEndpointEjected`（payment、orderindex 的），没有再看一眼。**SKU 下次从 13504 起。** Agent 的 webhook 仍然关着。
  - **下一步**：①主人说提交、推送就做，之后用正式的 tag 重新构建并滚动 inventory；②payment、orderindex 照第二版做（建议把 `dbCall` 提成三个服务共用的；payment 是资金的代码，由 Fable 写），做完上线、再验一次；③第二版的时限是按路由超时写死的，补一个核对两处的测试；④T5 后一半（手工切换），等主人有一个小时能在场；⑤12 月 3 日前后看订单库内存的基线；⑥阶段 6：Agent 的轮数上限和提示词。

- **2026-11-30 约 15:30 UTC（上一条；其中“没有上线”“下一步”到这里作废）**：**主人回“提交并推送，inventory 改成返回降级错误”。都做了，提交推送了（看 `git log`；CI 看 `gh pr checks 22`）。**
  - **提交并推送**：`4a91618`（上一条的文档）。
  - **inventory 的库连不上时答降级错误**：[ADR-0047](adr/0047-inventory-db-unavailable-is-degraded.md)（编号跳过 0046：它在分支 `phase-10a` 上）。`services/inventory/internal/service/dbunavailable.go` 加 `toStatus` 里的一个分支；连接一级的错误和 1040、1053、1203、1226 答 `INVENTORY_UNAVAILABLE`，库答复的别的错误仍是 `INTERNAL`，请求自己取消、超时的排在前面。单元测试 `dbunavailable_test.go`（16 个情形，错误是构造的）。`go.mod` 里 `go-sql-driver/mysql` 从间接依赖变成直接依赖。全仓库 `make lint test` 过了（75 个包）。
    - **没有上线**（集群上的 inventory 仍是 `43c3e9b-p4`，只带闸门对账的改动）。**没有在集群上验**：要上线后再做一次带负载强制删 `mysql-main` 的 Pod，看业务失败的时间是不是从约 50 秒降到和库不在的时间（12 秒）差不多。两件都要主人说。
    - 没有管的（写在 ADR 里）：库挂住的情形；payment、orderindex 有同样的问题，没有读、没有改。
  - 集群、镜像、SKU（下次从 13464 起）同下一条，这一轮没有碰集群。
  - **下一步**：①主人说上线就上线 inventory（`GO_TAGS=faults` 只构建、滚动 inventory），主人同意后重做 `mysql-main` 的那一次验证（约 40 分钟，压测前 `services.sh probe-stop`）；②payment、orderindex 要不要照样改；③T5 后一半（手工切换），等主人有一个小时能在场；④12 月 3 日前后看订单库内存的基线；⑤阶段 6：Agent 的轮数上限和提示词。

- **2026-11-30 约 15:05 UTC（上一条；其中“没有提交”“下一步”到这里作废）**：**主人回“上线 inventory，30秒先不调，先做T5前一半”。都做了。这一轮只改了计划文件和本文件，没有提交。**
  - **PR 22 在 `43c3e9b` 上 CI 33 项全过**（`ci-watcher` 报的，主会话用 `gh pr checks 22` 核对了）。
  - **inventory 上线**：14:24 UTC 滚动到 `43c3e9b-p4`（`GO_TAGS=faults`，只构建、滚动 inventory；带闸门对账的 30 秒宽限），两个副本正常，启动没有 WARN、ERROR。**现在的镜像：inventory `43c3e9b-p4`，order `d41d053-p4`，payment `1d3cb6d-p4`，gateway、orderindex `87c0ceb-p4`，cdc `76aa917`，agent `2ad4fab`。** 闸门对账的 30 秒主人定了先不调。
  - **T5 前一半（4a：主库 Pod 被强制杀掉、自己回来）做了，数据没有丢**（计划文件 T5 下面“4a 的结果”）：订单库 0 的主库 11 秒回来、从库自己连上、影响约 25 秒；`mysql-main` 12 秒回来，**但影响约 50 秒**（下单有约 10 秒全停，多出来的 40 秒是 inventory 被边车摘除），下单和支付的快速燃烧（critical）响了。`wait-quiet`、对账、`load verify`（38467 单）都过。T5 那一项的 checkbox 没有勾：后一半（4b 手工切换）没有做。
  - **集群现在**（15:02 看的）：五个 MySQL 实例 1/1，两个从库的复制线程 ON；15 个业务 Pod Running；探针起回来了，压测停了，本机 compose 起着。在响的应当只有 Watchdog 和这一轮留下的几条 SLO 燃烧告警（会自己消），没有再看一眼。**SKU 下次从 13464 起。** Agent 的 webhook 仍然关着。缓存集群、闸门的状态同下一条。
  - **下一步**：①主人说提交、推送就做（计划文件和本文件）；②T5 后一半（4b：订单库 1 的主库长时间不在，照切换手册第二节手工切换，再切回去；1.5 到 2 小时），等主人有一个小时能在场的时候做，要当场定两件事：旧主库上多出来的事务补写还是放弃、要不要删旧主库的 PVC 重建；做之前把完整的假设写在计划文件 T5 下面，压测前 `services.sh probe-stop`；③主人看要不要让 inventory 在 `mysql-main` 不通时返回降级错误（4a 的“值得想的”）；④12 月 3 日前后看订单库内存的基线；⑤阶段 6：Agent 的轮数上限和提示词。

- **2026-11-30 约 14:20 UTC（上一条；其中“下一步”“没有上线”到这里作废）**：**主人回“提交并推送，2和3都改，4留到阶段6，T5大概需要多久执行完？”。都做了，T5 的时长在对话里答了（约 2.5 到 3 小时，手工切换那一段主人要在场约 1 小时）。改动都提交推送了（看 `git log`；CI 看 `gh pr checks 22`）。**
  - **提交并推送**：`3d3f246`（上一条那一批：`MySQLReplicaNotApplying`、T3、T4 的记录），之前的 `2f6dda3`（盘满的手册）一起推了。
  - **缓存集群启动脚本的缺陷修了、上线了、验了**（计划文件 T3 的“结果”第②条下面）：`replica-watch.sh` 后台循环，从库连着主库的旧 IP 时自己 `CLUSTER REPLICATE`。14:02 `helm upgrade redis-cache` 滚动了六个节点；之后六个 Pod 一起强制删了四次，第二次复现了缺陷、约一分钟被它改过来。**现在集群上的 redis-cache 和仓库一致。** 顺带把两个落在同一个节点上的主库分开了（`redis-cache-1` 上 `CLUSTER FAILOVER`），现在主库是 0、1、2，`redis-cache-pairing.sh` 核对通过。
  - **闸门对账改了，没有上线**（`98dd187`，`services/inventory/internal/reconcile/reconcile.go`）：闸门的调用失败之后 30 秒内看到的偏差不计轮数；修正失败时不保留计数、不记 drift。**代价**：闸门故障切换真丢了预扣时修正也晚 30 秒（多放的窗口约 15 秒 → 约 45 秒），对话里告诉主人了，主人没有回要不要调。全仓库 `make lint test` 过了（75 个包）。**集群上的 inventory 仍是 `87c0ceb-p4`，要上线得主人说**（`GO_TAGS=faults` 只构建、滚动 inventory）。
  - **Agent 的轮数上限和提示词**：主人定了留到阶段 6（数据在 `tmp/agent-truncated/`，不入库；结论在下一条的④）。
  - **集群现在**（14:12 看的）：15 个业务 Pod Running；缓存集群三主三从、链路都是 up、主库分在三个节点上；闸门主节点 `redis-gate-1`；在响的只有 Watchdog 和 `SLOOrderCreateAvailabilityBurnSlow`（T3、T4 留下的长窗口，会自己消）。探针起着，压测停了，本机 compose 起着。**SKU 下次从 13444 起。** Agent 的 webhook 仍然关着。
  - **下一步**：①第三档只剩 T5（MySQL 主库宕机），等主人定时间：前一半（Pod 被杀自己回来，订单库一个主库和 `mysql-main` 各一次，约 45 分钟）主人不用在场；后一半（长时间不在、照切换手册第二节手工切换，约 1.5 到 2 小时）要主人当场定两件事：旧主库上多出来的事务补写还是放弃、要不要删旧主库的 PVC 重建。做之前把完整的假设写在计划文件 T5 下面，压测前 `services.sh probe-stop`；②inventory 上线（带闸门对账的改动），主人说了再做；③闸门对账的 30 秒要不要调，主人没有回；④12 月 3 日前后看订单库内存的基线；⑤阶段 6：Agent 的轮数上限和提示词。

- **2026-11-30 约 13:55 UTC（上一条；其中“没有推送”“没有提交”“下一步”到这里作废）**：**主人回了四条：①提交并推送（测试的修复）；②T6 的两个改进要做；③先做 T3 和 T4；④查一下 45 次撞上限。都做了。②③④的改动没有推送，其中手册已经是一个本地提交（`2f6dda3`），规则、测试、计划文件、本文件没有提交。**
  - **①**：`701221a`（recon 那条测试的修复）推送了，PR 22 在它上面 CI 33 项全过（`ci-watcher` 报的，主会话用 `gh pr checks 22` 核对了）。
  - **②T6 的两个改进**：手册 `docs/runbooks/mysql-disk-full.md`（Sonnet 子 Agent 写，主会话看过结构和关键命令，本地提交 `2f6dda3`）。新告警 `MySQLReplicaNotApplying`（warning，`rules/middleware.yaml`）：同一组主从里一个实例在写行、另一个 5 分钟一行没写；不看复制线程的状态、不写死谁是主库。两个单元测试，`make rules-test` 过了，**12:50 前后已经下发到集群**（`monitoring.sh rules`），下发后没有误响。**没有在真实的卡住上触发过。** 计划文件里把三条复制告警的名字改对了（是 `MySQLReplica...`，不是 `MySQLReplication...`）。
  - **③T3（Redis 整体不可用）全过**（压测 12:17 到 12:43，一轮里三段；计划文件 T3 的“结果”）：缓存集群不通 4 分钟，请求零失败，查询 p99 10 → 35 毫秒；闸门两个节点不通 5 分钟，下单全部 503 `STOCK_GATE_UNAVAILABLE`、别的不受影响，通了十几秒恢复；`wait-quiet`、对账、`load verify`（39585 单）都过。**试出一个缺陷**：缓存的六个 Pod 一起强制删掉之后集群 30 秒回到 ok，但 `redis-cache-3` 复制连的还是主库的旧 IP，那个分片实际没有从库（`RedisReplicaLinkDown` 指出来的），15 分钟没有自己好，12:44 重启这个 Pod 之后好了。**chart 的启动脚本要修，没有做。**
  - **③T4（闸门内存写满）全过**（压测 13:09 到 13:31；计划文件 T4 的“结果”）：三条内存告警按档响；写满后下单全部 503，3 分半；**写满之后结清这类“减占用”的操作也被 Redis 拒绝，闸门不会自己松动**；删掉填充键 25 秒恢复；没有 OOM、没有切换；`wait-quiet`、对账、`load verify`（36244 单）都过。**顺带看到**闸门对账在写满期间把 4 个 SKU 在途的结清当成偏差，恢复后来回各修了一次（最后是对的），`InventoryGateDrift` 响了；要不要改对账，等主人定。
  - **④Agent 撞上限**（一个 Sonnet 子 Agent 从 Agent 的 `GET /runs` 取的数据，主会话核对了汇总表；数据在 `tmp/agent-truncated/`，不入库）：11-24 到 11-29 一共 86 次运行，47 次 `reported_truncated`，**47 次全部是撞了 25 轮的上限**（`limit_hit=turns`）；费用最高一次 0.044 美元（上限 2 美元），最长 295 秒（上限 600 秒）。没被截断的 37 次平均也用了 20 轮，8 次用到 24、25 轮。被截断的报告都有内容，差在把握：high 5、medium 35、low 7（没截断的是 high 19、medium 18）。轮数花在哪：约 16% 的工具调用是在找指标名和标签名；到第 25 轮时模型还在开新的方向，不是死循环、也不是工具报错。截断最多的是要跨几个组件查的告警（SLO 燃烧、落库熔断、`MySQLDown`、探针），单组件的（磁盘、Job）从不截断。**主会话的判断**：上限 25 轮对这类告警偏低，而且提示词里没有告诉模型一共有多少轮、也没有给指标名的速查，两头都有份；加到 40 轮会不会更好只有试了才知道。**没有改任何东西**，这是阶段 6 的素材。
  - **集群现在**（13:50 看的）：15 个业务 Pod Running、重启 0；Kafka 3 个 broker；缓存集群三主三从、链路都是 up；闸门主节点 `redis-gate-1`、从库链路 up、内存回到 130Mi 上下，没有留下 `chaos-t4:fill:*` 的键；没有 Chaos Mesh 的对象，`redis` 命名空间的注入注解去掉了；探针起回来了，压测停了，本机 compose 起着。在响的应当只有 Watchdog 和几条会自己消的（`InventoryGateDrift` 的 30 分钟窗口、下单可用性的中速和慢速燃烧）。**SKU 用到 13443，下次从 13444 起。** Agent 的 webhook 仍然关着。镜像没有变（见下一条）。
  - **下一步**：①主人说提交、推送就做这一批（规则已经在集群上了，仓库里的要跟上）；②主人定三件改不改：缓存集群启动脚本的那个缺陷（建议改：从库发现链路断着、节点表里主库的地址和自己在连的不一样时重新 `CLUSTER REPLICATE`）；闸门对账在闸门拒绝写入期间不计轮数；Agent 的轮数上限和提示词（建议留到阶段 6 和评测一起做）；③第三档只剩 T5（MySQL 主库宕机：Pod 被杀自己回来；长时间不在、照切换手册第二节手工切换，预期丢几个事务，主人最好在场）；④12 月 3 日前后看订单库内存的基线。

- **2026-11-30 约 12:00 UTC（上一条；其中“下一步”到这里作废；主人上一轮的三句话和 T2 的细节在再下一条）**：**T6（MySQL 磁盘写满）做完了，在一个限了盘的临时实例上；改动提交推送了（看 `git log`）。**
  - **chart**：`deploy/charts/mysql` 加了默认关着的 `storage.tmpfs.sizeLimit`（数据目录放在限了大小的 tmpfs 上）和 `mysqld.extra`（额外的 mysqld 参数），Sonnet 子 Agent 写的（`dea26b2`）；主会话核对了三个长期运行的 release 渲染结果的校验和前后一样。**没有对这三个 release 做 `helm upgrade`，也不需要。** 实验实例的 values 在 `deploy/cluster/mysql/mysql-scratch.yaml`（`middleware.sh mysql` 不装它；盘 448Mi、内存 1024Mi 是被 `k3s-agent-2` 剩下的内存 requests 卡出来的）。
  - **结果**（计划文件 T6 的“结果”）：主库盘满是立刻报错（1114、3675），mysqld 不退出、读正常；**从库不报错、静静卡住，两个复制线程显示 ON、Pod Ready，停线程的两条告警不会响**；**盘完全写满时 `PURGE BINARY LOGS` 自己也挂住**，要先在文件系统上删一个旧 binlog 腾出几 MB，之后主库不重启恢复写入、从库约一分钟自己续上。没有做盘满时重启（tmpfs 上做不了）。
  - **PR 22 在 `a59ec89` 上 CI 33 项全过**（`ci-watcher` 报的，主会话用 `gh pr checks 22` 核对了）。之后的推送的 CI 看 `gh pr checks 22`。
  - **`715d72f` 上 CI 33 项里 1 项失败**：`test (./services/recon)` 的 `TestNoFalsePositivesUnderConcurrentWrites`（`too little happened to mean anything: 900 rounds, 14 writes`）。和这次推送无关（推的是 chart 和文档）：这条测试固定跑 2 秒再要求写够 50 笔，CI 上写的一方 2 秒只写了 14 笔；“核对不报差异”本身没有失败。改成“至少 2 秒、写不够就接着跑到写够、最多 30 秒”（只动 `services/recon/internal/stock/stock_test.go`），本机 `make lint test MODULES=$PWD/services/recon GOFLAGS='-run=TestNoFalsePositivesUnderConcurrentWrites -count=5'` 过了。**这个修复没有提交**（主人没有说）。另外对失败的 job 执行了 `gh run rerun --failed`，结果看 `gh pr checks 22`。
  - **集群现在**（11:52 看的）：`mysql-scratch` 和它的 Secret 删了，`mysql` 命名空间里只有原来的五个实例；其余同下一条（闸门的主节点是 `redis-gate-1`；SKU 下次从 13404 起；Agent 的 webhook 关着；探针起着；压测停了；本机 compose 起着）。
  - **下一步**：①主人定 T6 留下的两个改进项做不做：给“MySQL 盘满”写一份手册；复制卡住而线程显示 ON 这种情形只靠延迟告警，要不要补；②T3（Redis 整体不可用）、T4（闸门内存写满）、T5（MySQL 主库宕机；手工切换主人最好在场），每个做之前把完整的假设写在计划文件那一项下面，压测前先 `services.sh probe-stop`；③12 月 3 日前后看订单库内存的基线；④Agent 撞上限的那 45 次查不查（主人没有回）；带 `model` 标签的序列要等下一次诊断运行才有。

- **2026-11-30 约 11:40 UTC（上一条；其中“T6 没有动手”“下一步”到这里作废）**：**主人回“T2和T6可以按你建议”“提交并推送”“agent大盘应该有model标签”。提交推送了，`model` 标签加了并上线，T2 做了；T6 只把做法写进了计划，没有动手。T2 之后的文档改动提交推送了（见 `git log`）。**
  - **提交并推送**：`0c99fea`（上一条那一批文档和大盘）、`2ad4fab`（`model` 标签）。PR 22 在 `2ad4fab` 上 CI 33 项全过（`ci-watcher` 报的，主会话用 `gh pr checks 22` 核对了；faults 7 分 54 秒、e2e 5 分 51 秒、gateway 2 分 29 秒、order 4 分 32 秒）。
  - **Agent 指标的 `model` 标签**：`services/agent/cmd/agent/metrics.go`，`agent.runs`、`agent.tokens`、`agent.run.turns`、`agent.run.duration`、`agent.cost.micro_usd` 都带（取最后一轮实际作答的模型，一轮都没答成时用配置里的）。agent 模块 `make lint test` 过了；Agent 的镜像 `2ad4fab` 10:35 前后上线（`monitoring.sh agent`）。大盘多了“按模型”一行、两张花费图按模型分，已下发。**上线之后还没有新的诊断运行（webhook 关着），所以带 `model` 的序列还没有出现，大盘上这一行现在是空的；没有在 Grafana 里看过渲染。**
  - **T2（闸门 Redis 主节点不可达、Sentinel 切换）做了，全过**（压测 10:55 到 11:15，11:01:06 注入 5 分钟）：6 到 9 秒切到 `redis-gate-1`，68.4 万个请求里 216 个 503 `STOCK_GATE_UNAVAILABLE`，没有丢预扣、没有超卖，`wait-quiet`、对账、`load verify`（24277 单）都过。做法从登记的 `pod-failure` 改成了 NetworkChaos（理由和细节在计划文件 T2）。**闸门的主节点现在是 `redis-gate-1`，没有回切。**
  - **T6 的做法写进了计划文件**（T6 那一项最后）：给 MySQL 的 chart 加一个默认关着的 tmpfs 限盘开关，在 e2e 里起一个一主一从的 `mysql-scratch`，做三个子实验。**没有动手**；chart 是三个长期运行的 release 共用的，改完要核对它们的渲染结果逐字节不变。
  - **集群现在**（11:32 看的）：15 个业务 Pod Running、重启 0，只有 Watchdog 在响，没有 Chaos Mesh 的对象，`redis` 命名空间的注入注解去掉了；常驻探针起回来了；压测停了，本机 compose 起着。镜像：order `d41d053-p4`，payment `1d3cb6d-p4`，gateway、inventory、orderindex `87c0ceb-p4`，cdc `76aa917`，agent `2ad4fab`。**SKU 用到 13403，下次从 13404 起。** Agent 的 webhook 仍然关着。
  - **下一步**：①T6：先改 chart（Sonnet 写、主会话核对渲染结果），再在 e2e 里试；②T3（Redis 整体不可用）、T4（闸门内存写满）、T5（MySQL 主库宕机），每个做之前把完整的假设写在计划文件那一项下面；T3 的 3a 要先读缓存集群的 chart（六个节点一起回来能不能自己组回去），T5 的手工切换主人最好在场；第三档的压测前先 `services.sh probe-stop`、做完 `probe-start`；③12 月 3 日前后看订单库内存的基线；④要不要查 Agent 撞上限的那 45 次（主人没有回）。

- **2026-11-30 约 10:05 UTC（上一条；其中“没有提交”“下一步”到这里作废）**：**主人回了五条：①提交；②第三档“这6项我感觉都可以”，问 T6 哪个方案合适；③做 cdc 上线、e2e 里的 `s020`、`make cluster-fault` 的 B 和 G、`s022` 重跑，暂时不盲测；④`s027` 暂时不标 `blind`；⑤问能不能先加一个 DeepSeek 的 Grafana 大盘，Langfuse 阶段 6 再接。都做了；第三档做了 T1。①之后的改动没有提交。**
  - **提交**：`3bcea23`（`CHAOS_RECOVER_WAIT`）、`76aa917`（文档），提交前全仓库 `make lint test` 过了。**没有推送**（主人只说了提交）。
  - **cdc 上线**：07:51 UTC 滚动到 `76aa917`（带读位点的重试），两条管线按位点续上。**现在的镜像：order `d41d053-p4`，payment `1d3cb6d-p4`，gateway、inventory、orderindex `87c0ceb-p4`，cdc `76aa917`。**
  - **`make cluster-fault` 的 B、G**（07:52 到 07:57）：都 PASS，B 恢复 25.4 秒，G 四轮 26.8 到 27.6 秒。这台机器上原来没有 istioctl，跑了 `scripts/cluster/mesh.sh fetch`。计划文件“第 1 处的验证”勾了，ADR-0042 补了。
  - **`s020` 的低流量情形**（e2e，08:02 到 08:06，`r20261130-080229-c49d`）：库 1 的用户 400 次列表全是 503 `ORDER_SHARD_UNAVAILABLE`，库 0 的 400 次全是 200，order 没有被摘除。计划文件“第 3 处的验证”勾了，ADR-0043、`s020/truth.md` 补了。没有验到的：库 0 的用户下单成功（SKU 卖光了，只看到请求到了 order）。e2e 删了。
  - **`s022` 重跑**（稳态压测 08:07 起，`r20261130-084350-a697`，08:43:50 到 08:53:50）：`InventoryStockPendingBacklog` 注入后约 7 分半响，积压到 39280，没有别的告警；恢复 181 秒，常驻核对和逐行对账差异 0。
  - **第三档 T1（停一个 Kafka broker）做了**（带账本的压测 09:06:49 到 09:36:49，`kafka-dual-0` 不在 09:13:16 到 09:23:41）：102.6 万个请求没有一个失败，受理速率不变，副本约 50 秒追平，对账过了，`load verify` PASS（59414 单）。`wait-quiet` 超时是因为常驻探针没有停（下次先 `services.sh probe-stop`）。细节在计划文件 T1 的“结果”。
  - **T2 的假设改了（读了代码）**：登记时写的“闸门丢了预扣之后落库会被 MySQL 的库存挡住”是错的。闸门是放行的唯一依据，MySQL 一侧只能事后发现超卖（`inventory.oversell.detected`）。所以闸门 Redis 切换在快卖完的 SKU 上可以造成真的超卖，T2 要故意让几个 SKU 在切换时接近卖完。**这和主人说“都可以”时看到的不一样，做 T2 之前要再问一次。**
  - **Agent 的大盘**：`deploy/cluster/monitoring/dashboards/agent.json`（“Oppenheimer / 诊断 Agent”，五行：概览、花费、Token、诊断运行、工具），Sonnet 子 Agent 写的，查询对着真实序列跑过；主会话把时间序列改成按小时分桶，08:00 前后用 `monitoring.sh dashboards` 下发了。**没有在 Grafana 里打开看过渲染。** 子 Agent 报的：花费、token、运行次数没有 `model` 标签，换模型之后历史混在一起（要加得改 `services/agent` 的指标，没有改）；这 7 天 81 次运行里 45 次撞上限（`reported_truncated`）。
  - **主人定的**：暂时不盲测；`s027` 不标 `blind`；Langfuse 阶段 6 接。**T6 主会话的建议是在 e2e 里另起一个限了盘的 MySQL**（理由在对话里：节点一级的磁盘压力是另一个故障，B6 本来就要做；单独的实例才看得到 MySQL 自己盘满时的行为，而且不碰长期运行的数据），主人还没有回。
  - **改了没有提交的**（`git status`）：`agent.json`（新）、`s020`、`s022` 的 `truth.md`、ADR-0042、ADR-0043、计划文件、本文件。没有 Go 代码。
  - **集群现在**（10:00 看的）：15 个业务 Pod Running、重启 0，Kafka 3 个 broker，只有 Watchdog 在响；压测停了，本机 compose 起着（`make up`）。**SKU 用到 13383，下次从 13384 起。** Agent 的 webhook 仍然关着。仓库里留着这次构建的镜像 `76aa917-dirty-20261130075829`（七个服务加 chaos，`LOADTEST_IMAGE_TAG` 可以用它）。
  - **下一步**：①主人说提交、推送就做；②主人定 T6 的方向、T2 按改过的假设做不做；之后按 T2 → T3 → T4 → T5 的顺序，每个做之前把完整的假设写在计划文件那一项下面，T5 的手工切换主人最好在场；③12 月 3 日前后看订单库内存的基线；④要不要给 Agent 的指标加 `model` 标签、查撞上限的那 45 次。

- **2026-11-30（上一条；其中“没有提交”“下一步”到这里作废）**：**主人说“根据 PROGRESS.md 的进度继续”。主会话的理解：下一条的“下一步”里②要等到 12 月 3 日、③和⑤里要上集群的都要主人明说，所以做了不连集群的两件：④查清了，⑤里的“B5 第三档逐个登记”写了。没有连集群，没有提交。**
  - **`s023` 的“恢复 901 秒”查清了：系统没有变慢。** 读的是运行目录的 `private.log`。11-30 两次都是第 5 次稳态检查（约 305 秒；日志里没有时刻，是按检查次数估的）起流量、探针、五条 SLO 全过，之后只剩 `ConsumerDeadLettered`（warning）：它看 15 分钟的增量，库 1 的延迟关单进死信一直进到撤故障那一刻，所以恢复后整 900 秒才消。11-29 的 306 秒是带着 `CHAOS_STEADY_SKIP=alerts` 量的，没有等这条告警。写进了 `s023/truth.md` 最后一条、`NOTES.md`、ADR-0044、计划文件。
  - **改了一个默认值**：`scripts/cluster/chaos-run.sh` 的 `CHAOS_RECOVER_WAIT` 900 → 1200（原来和那条告警的窗口一样长，两次都是压着线过的，再晚一轮就记成 `never`）。`bash -n`、`shellcheck` 过了，没有对着集群跑。
  - **B5 第三档登记了六项**（计划文件新的一节“B5：中间件，第三档”，都没有勾、都没有做，每项等主人单独同意）：T1 停一个 broker、T2 闸门 Redis 主节点不在（Sentinel 切换，验不超卖）、T3 Redis 整体不可用（缓存、闸门各一次）、T4 闸门内存写满、T5 MySQL 主库宕机（Pod 被杀自己回来；长时间不在、照切换手册第二节手工切换，**预期会丢几个到几十个事务**，可能要删旧主库的 PVC）、T6 MySQL 磁盘写满（**现在做不了**：local-path 不限卷大小，写满的是整个节点；要主人在“e2e 里另起一个限了盘的 MySQL”和“并进 B6 的节点磁盘压力”之间定）。
    - 事实是一个 Haiku 检索子 Agent 查的，主会话只核对了切换手册第二节、Sentinel 的时限（5 秒判定、30 秒切换时限）和三档的定义。**动手前要先读代码的**：T2 里“闸门丢了预扣之后落库会被 MySQL 的库存挡住”“幂等键丢了由唯一键兜底”是推的；T3 里缓存集群六个节点一起回来能不能自己组回去、闸门的 AOF 刷盘策略；带账本的压测具体怎么起（`scripts/cluster/loadtest.sh`、`loadtest-round.sh`）。
    - 子 Agent 顺带报的几处文档和配置对不上，**没有核对、没有改**：`deploy/charts/mysql/values.yaml` 的注释说 `mallocArenaMax` 只在 mysql-main 上设（订单库 11-30 也设了）；本文件靠后一处说备份失败没有告警（规则里有 `MySQLBackupStale`）；切换手册说 `middleware.sh mysql` 只核对（它每次都执行 `durability.sh apply`）。
  - **改了没有提交的**（`git status`）：`scripts/cluster/chaos-run.sh`、`chaos/scenarios/s023/truth.md`、`chaos/scenarios/NOTES.md`、ADR-0044、计划文件、本文件。没有 Go 代码，没有跑 `make lint test`。
  - **集群**：这次没有碰也没有读，状态见下一条（镜像、SKU 从 13344 起、Agent 的 webhook 关着、cdc 的新镜像没有上线）。
  - **下一步**：①主人说提交就提交这一批；②主人看第三档的六项，逐项说同意哪一项（建议从 T1 起），T6 定方向；同意之后主会话先读上面列的代码、把完整的假设写在那一项下面再动手；③12 月 3 日前后看订单库内存的基线，`s027` 标不标 `blind` 等主人定；④cdc 的新镜像上线（要主人说）；⑤仍然没动、都要主人同意的：e2e 里重跑 `s020` 的低流量情形、`make cluster-fault` 的 B、G、`s022` 重跑、盲测。

- **2026-11-30 约 07:35 UTC（上一条；其中“下一步”到这里作废）**：**主人回“提交并推送，可以做下内存验证s027”。都做了；结果文档随后按主人说的提交了。**
  - **提交并推送**：`9a1a6a6`（cdc 读位点对 Kafka 可重试错误重试）、`0b9d188`（文档和 `s027` 的登记）。PR 22 在 `0b9d188` 上 CI 33 项全过（`gh pr checks 22` 核对的）。faults 7 分 56 秒、e2e 5 分 11 秒、gateway 测试 3 分 6 秒比平时长一些，原因没有查。cdc 的新镜像没有上线（集群上仍是 `07c0dcc`）。
  - **`s027` 内存验证**（压测 06:03:30 起；`r20261130-063402-93d3`，06:34:02 到 06:49:36 UTC；采样在 `tmp/p4-s023-1130/mem.log`）：没有告警，业务没有症状，恢复 181 秒，常驻核对和逐行对账差异 0。订单库 0 从库 1083 → 2063 MiB（上限 2560Mi 的 81%，上次 99%），主库 1600 → 1815（71%）。**结论：`MALLOC_ARENA_MAX=4` 没有让大事务涨上去的内存还回来**（主库 +212，上次 +208；从库的 +980 里约 570 是缓冲池填满，剩下约 +410，上次 +379；删库后 30 分钟不回落），第二轮几乎不再涨；**水位比上次低 500 到 600 MB，但其中多少是它的作用分不开**（Pod 03:08 才重启，没有对照）。表在 `chaos/scenarios/s027/truth.md` 最后一条。`expected_alerts` 清空了，没有标 `blind`。
  - **集群现在**（07:25 前后）：没有进行中的运行，压测停了，本机 compose 起着。镜像：order `d41d053-p4`，payment `1d3cb6d-p4`，gateway、inventory、orderindex `87c0ceb-p4`，cdc `07c0dcc`。在响的应当只有下单、支付的慢速燃烧。**SKU 用到 13343，下次从 13344 起。** Agent 的 webhook 仍然关着。
  - **下一步**：②订单库的内存过几天（12 月 3 日前后）看一眼基线爬不爬回去（主人定的：不做对照，只看基线；现在主库约 1815、从库约 2063 MiB，订单库 1 是 1660、1111）；`s027` 要不要标 `blind` 等主人定；③cdc 的新镜像上线（要主人说）；④恢复为什么要 901 秒（`s023` 两次）；⑤更早的“下一步”里没动的：`s020` 低流量情形、`make cluster-fault` 的 B、G、`s022` 重跑、B5 第三档、盲测。

- **2026-11-30 约 05:55 UTC（上一条；其中“没有提交”“下一步”到这里作废）**：**主人回“提交并推送，然后上线 order 再重跑 s023”，之后“给 cdc 的启动补上重试”。都做了；cdc 的改动和这一轮的文档没有提交。**
  - **提交并推送**：`d41d053`（`isServerRefusal` 认 1226）、`5c96122`（文档），提交前全仓库 `make lint test` 过了。PR 22 在 `5c96122` 上 CI 全过（主会话用 `gh pr checks 22` 核对的；`ci-watcher` 没等到结束就报回了）。**e2e 第一次失败、重跑通过**：cdc 启动读刚建好的位点 topic 时 Kafka 答 `NOT_LEADER_FOR_PARTITION`，cdc 直接退出。
  - **order 上线**：04:48 UTC 滚动到 `d41d053-p4`。**现在的镜像：order `d41d053-p4`，payment `1d3cb6d-p4`，gateway、inventory、orderindex `87c0ceb-p4`。**
  - **`s023` 重跑验了修复**（压测 04:48:42 起；`r20261130-051936-2725`，05:19:36 到 05:29:36 UTC，order 在 `d41d053-p4`；采样在 `tmp/p4-s023-1130/` 的 `samples2.log`）：order 的日志里没有 `INTERNAL`，**order 没有被摘除，`MeshEndpointEjected`、`ProbeFailing` 没有响，库 0 的受理和落库每秒 17 到 19（注入前约 17）**；库 0 的支付结果 5.6 到 8.8、关单 16.6 到 18.4；库 1 三个都停住；连接数停在 184，`MySQLDown` 不响，`MySQLConnectionsHigh` 337 秒响。恢复 901 秒（两次都是，11-29 是 306 秒，没有查），常驻核对和逐行对账差异 0。响过的 critical：`OrderLandingBreakerOpen`、下单和支付的快速与中速燃烧、`IngressGateway5xxHigh`。
  - **cdc 的重试（没有提交）**：`services/cdc/internal/capture/checkpoint.go` 的 `Load` 对 Kafka 标为可重试的错误用 `pkg/retry` 重试（100 毫秒到 2 秒，总时长仍由调用方的 30 秒时限管），新测试 `checkpoint_retry_test.go`；cdc 模块 `make lint test` 过了，全仓库的没有跑。没有上线（集群上的 cdc 仍是 `07c0dcc`）。
  - **改了没有提交的**：cdc 的两个文件，`s023` 的场景文件和 `truth.md`、`NOTES.md`，ADR-0044、ADR-0045，计划文件，本文件。
  - **集群现在**（05:50 前后）：没有进行中的运行，压测停了，本机 compose 起着。在响的应当只有下单、支付的中速和慢速燃烧（会自己消，没有再看一眼）。**SKU 用到 13323，下次从 13324 起。** Agent 的 webhook 仍然关着。
  - **下一步**：①主人说提交就提交这一批（先全仓库 `make lint test`）；②`s027` 验从库内存（要同意）；③恢复为什么要 901 秒；④更早的“下一步”里没动的：`s020` 低流量情形、`make cluster-fault` 的 B、G、`s022` 重跑、B5 第三档、盲测。

- **2026-11-30 约 04:20 UTC（上一条；其中“没有提交”“没有上线”“下一步”到这里作废）**：**主人回“现在就可以对三个MySQL release做helm upgerade，上线 order 和 payment，然后带负载重跑 s023”。三件都做了；重跑试出一个缺陷（order 不认 1226），代码改了，没有提交、没有上线、没有再验。**
  - **MySQL 的 `helm upgrade`**（03:08 到 03:10 UTC，`scripts/cluster/middleware.sh mysql`）：三个 release 到第 10 版，五个 Pod 都重启，主从追平、落盘方式没变，hook Job 成功（成功后 Job 被删，日志没有看到），`app` 的上限还是 180、380。只响了 `MeshEndpointEjected` 和 `SLOOrderCreateAvailabilityBurnSlow`（warning），`IngressGateway5xxHigh` 只到 pending。**集群上的 MySQL release 和仓库现在一致，再 `helm upgrade` 不会重启 Pod。**
  - **order、payment 上线**（03:10 到 03:11 UTC）：`GO_TAGS=faults IMAGE_TAG=1d3cb6d-p4`，只构建、滚动这两个。**现在的镜像：order、payment `1d3cb6d-p4`，gateway、inventory、orderindex `87c0ceb-p4`**（`recon-cron`、`probe` 默认取 order 的 tag 会找不到镜像的事仍然在）。
  - **`s023` 带负载重跑**（压测 03:11:56 起；`r20261130-034248-9f62`，03:42:48 到 03:52:48 UTC；采样在 `tmp/p4-s023-1130/`，不入库）：
    - 第 3 项验了：故障期间库 0 的支付结果每秒 3 到 7（注入前约 5）、关单 16 到 19（约 17），库 1 的是 0 和 0.2 到 0.5；积压只在库 1 的分区。表在 ADR-0044 最后。
    - 第 2 项验了：订单库 1 主库的连接数停在 184，`mysql_up` 一直是 1，**`MySQLDown` 没有响，`MySQLConnectionsHigh` 325 秒响**。
    - **试出的缺陷**：账号的上限答的是 **1226**，不是 ADR-0045 写的 1203（那是全局变量 `max_user_connections` 的）。order 的 `isServerRefusal` 不认，库 1 上的查询成了 `INTERNAL`，gateway 把 order 摘除，**库 0 的受理从每秒约 18 掉到 2 到 13，`ProbeFailing`（critical）响了**；上一次重跑时库 0 不受影响。也就是第 2 项上线到现在，ADR-0043 的保护在“应用连接顶满”时是失效的。
    - 修：`services/order/internal/service/shardread.go` 加 1226，新测试 `shardread_refusal_test.go`；order 模块 `make lint test` 过了（停压、`make up` 之后跑的）。**没有跑全仓库的 `make lint test`，没有提交，没有上线，没有重跑验证**（再跑一次 `s023` 要主人同意）。
    - 恢复（`WAIT_RECON=1`）901 秒回稳态（前两次 306 秒，慢在哪没有查），常驻核对和逐行对账差异 0。
    - 响过的 critical：`OrderLandingBreakerOpen`、下单和支付的快速、中速燃烧、`IngressGateway5xxHigh`、`ProbeFailing`，都发到了 Telegram（Agent 的开关关着）。
  - **文档**：ADR-0045 加了“更正”“验证”，ADR-0044 最后一节加了集群上量到的，ADR-0043、两份手册、chart 的注释里的 1203 改成 1226；`s023` 的 `expected_alerts`（`MySQLDown` 换成 `MySQLConnectionsHigh`，加了 `MeshEndpointEjected`、`CDCLagging`）和 `truth.md`、`NOTES.md`；计划文件登记和结果。`chaos-run.sh lint` 过了。
  - **没有做的**：第 1 项的内存验证（`s027`）。重跑后订单库的常驻内存：主库约 1590 MiB，从库约 900 MiB。
  - **集群现在**（04:16 看的）：15 个业务 Pod Running、重启 0，MySQL 五个实例 Ready；没有进行中的运行，压测停了，本机 compose 起着。在响的只有下单、支付的中速和慢速燃烧四条（会自己消）。**SKU 用到 13303，下次从 13304 起。** Agent 的 webhook 仍然关着。
  - **下一步**：①主人说提交就提交这一批（先全仓库 `make lint test`）；②上线 order（带 1226 的修复），主人同意后再重跑一次 `s023`，看库 0 的受理、`MeshEndpointEjected`、`ProbeFailing`，回头改 `expected_alerts`；③`s027` 验从库内存；④下一条“下一步”的④。

- **2026-11-30 约 01:40 UTC（上一条；其中“没有做”“等主人说”“下一步”到这里作废）**：**主人定了上一轮留下的三条，原话：“订单库设 mallocArenaMax: "4" 并滚动四个 Pod”“给 app 账号设连接上限”“支付结果和延迟关单的消费者也按库分区”。三条都做了；之后主人说“lint跑完后提交并推送”，提交并推送了（见“提交”一行）。第 2 条的 `helm upgrade`、第 3 条的上线没有做，等主人说。**
  - **①订单库的 `MALLOC_ARENA_MAX=4`（做完了）**：`deploy/cluster/mysql/mysql-order-{0,1}.yaml` 加了 `mallocArenaMax: "4"`。渲染结果和线上的比过，只多这一个环境变量。01:08:05 和 01:09:08 UTC 逐个 release 跑 `helm upgrade`（和 `middleware.sh mysql` 同样的参数，没有跑整个脚本，没有碰 `mysql-main`），StatefulSet 先滚从库再滚主库，每个 release 约 45 秒；之后 `durability.sh apply`（都没变）、`status.sh show`（主从角色对、复制追平）、`/proc/1/environ` 里有这个变量。
    - 影响：每个库的主库各不可写约 20 秒。`mysql_up` 三个实例各有一两个点是 0。**`IngressGateway5xxHigh`（critical）01:14:33 响了约一分钟**（01:09:33 起 pending；只有探针流量，5 分钟窗口里几个 503 就过 1%），发到了 Telegram（Agent 的开关关着，没有触发诊断）；`MySQLDown`、`OrderLandingBreakerOpen` 只到 pending。业务 Pod 没有重启。**没有看探针失败了几轮。**
    - 重启后常驻内存 760 到 815 MiB（重启前 2081 到 2434；缓冲池还没填满），**`ContainerMemoryNearLimit` 消了**，注入和恢复不用再带 `CHAOS_STEADY_SKIP=alerts`（下次注入前看一眼确认）。
    - **没有验的**：它对“大事务回放之后不还”管不管用。要等缓冲池填满（跑一轮稳态压测）之后重做 `s027`，看 `mysql-order-0-1` 涨多少、回不回落。
  - **②`app` 账号的连接上限（设了，helm 没升级）**：[ADR-0045](adr/0045-app-account-connection-cap.md)。`MAX_USER_CONNECTIONS = max_connections − 20`。chart：`deploy/charts/mysql/values.yaml` 的 `mysqld.reservedConnections`（默认 20）、`templates/accounts-job.yaml` 算出 `APP_MAX_USER_CONNECTIONS`、`files/accounts.sh` 多一条 `ALTER USER`。规则的注释、`MySQLDown` 的说明、两份手册跟着改了。
    - **01:19 UTC 用同一条语句直接在三个主库上执行了**（`kubectl exec` 进去 `. /scripts/lib.sh; rsql 127.0.0.1 -e "ALTER USER 'app'@'%' WITH MAX_USER_CONNECTIONS n"`）：订单库 180、`mysql-main` 380；两台从库查到同样的值，复制正常，`mysql_up` 都是 1。当时 `app` 的连接 6、5、15 个。
    - **`helm upgrade` 没有做，这是有意的**：`accounts.sh` 在 ConfigMap 里，Pod 模板带 `checksum/config`，升级会把五个 MySQL 的 Pod 再滚一遍（`mysql-main` 没有从库，约半分钟 inventory、payment 不可用）。主人只说了滚四个订单库的 Pod（第 1 条），主会话没有把它算成对再滚一遍的同意。**所以现在对任何一个 MySQL release 做 `helm upgrade`（包括 `middleware.sh mysql`、`make middleware-up`）都会重启它的 Pod。**
    - 查过的：按错误号区分 1040、1203 的 Go 代码只有 order 的 `isServerRefusal`，两个都认，别处原样往上返回，不用改代码。
    - **没有验的**：顶满时 `MySQLConnectionsHigh` 响、`MySQLDown` 不响、exporter 和 root 连得上（要重跑 `s023`，会响 critical，要主人同意）；hook Job 里的脚本没有在集群上跑过。
  - **③支付结果、延迟关单按库分区（代码写了，没有上线）**：ADR-0044 最后一节“支付结果和延迟关单也按库分区（2026-11-30）”。
    - 改动：`pkg/sharding`（`OrderPartition`、`Router.CheckPartitions`，`order.submit` 也改成调它）；`pkg/outbox`（`RelayConfig.Partition`，发送时由 topic 和 key 现算分区，outbox 表没有动）；`api/eventx`（`ParseOrderKey`）；`services/order`（`closePartition`、`Config.CloseDelayPartitions`；`main.go` 启动时读两个 topic 的分区数，延迟关单的交给 `service.New` 核对、支付结果的直接核对，不满足拒绝启动）；`services/payment`（`paymentEventsPartitioner` 接到中继上）。
    - 测试：`services/order/internal/service/shard_partition_test.go`（两个对着真的 Kafka、MySQL、Redis 的隔离测试，**反向验过**：关掉指定分区后好库的订单 30 秒内已支付 0/120、关单 14/120）、`pkg/sharding`、`pkg/outbox`、payment 的 `main_test.go` 各有新用例。
    - **没有做的**：没有上线（要提交后构建 order、payment 两个镜像并滚动，新旧并存是安全的，理由在 ADR 里）；没有在集群上量（要带负载重跑 `s023`，要主人同意）。
  - **验证**：`make lint test` 全过（lint 12 个模块 0 问题，测试 75 个包 ok，带 `-race`，本机 compose 起着、k6 没在跑）；`make rules-test` 过了，规则已下发（`monitoring.sh rules`，只改了注释和 `MySQLDown` 的说明文字）。
  - **提交**：`cd980b5`（订单库的 arena）、`0f8600e`（`app` 账号的上限）、`1d3cb6d`（两个 topic 按库分区）、`2f5e1fb`（文档），推送到 `phase-4b`。PR 22 在 `2f5e1fb` 上 CI 33 项全过（`ci-watcher` 报的，主会话用 `gh pr checks 22` 核对了）；耗时比平时长一些（faults 7 分 32 秒、e2e 6 分 7 秒、gateway 的测试 3 分 18 秒），没有查原因。之后是记录这一句的文档提交。`go.work.sum` 被工具改了 70 多行，和这次无关，还原了没有提交。
  - **集群现在**（01:20 看的）：15 个业务 Pod Running、重启 0；MySQL 五个实例 Ready（四个订单库的是 01:08 到 01:10 新起的）；没有进行中的运行，压测停了；本机 compose 起着。在响的应当只有 Watchdog；`SLOOrderCreateAvailabilityBurnSlow` 在 pending（第 1 条的重启留下的，会自己消）。Agent 的 webhook 仍然关着（下一条）。SKU 没有用，下次仍从 13284 起。
  - **下一步**：①（已提交）；②主人定什么时候 `helm upgrade` 三个 MySQL release（会滚动五个 Pod）；③提交后上线 order、payment（主人同意后），再带负载重跑 `s023`，一次验三件事：好库的支付和关单不受牵连、应用撞到的是 1203 且 `MySQLConnectionsHigh` 看得见、（另跑 `s027`）从库内存；④上一条的②到⑦里没有动的：`s020` 低流量情形、`make cluster-fault` 的 B、G、`s022` 重跑、B5 第三档、盲测。

- **2026-11-30 约 01:00 UTC（在下一条之后；只动了告警到 Agent 的开关，4b 的进度看下一条）**：**主人要求故障实验先不花 token，Alertmanager 发给诊断 Agent 的第二个地址关掉了**（00:51 UTC 生效，核对过 Alertmanager 加载的配置里没有 `agent.monitoring`）。告警照常发到 `alertsink` 和 Telegram；Agent 的 Pod 还在跑，`/ask` 照常能用。
  - **开关改成从 `.env` 读**（主人定的）：`.env` 里 `AGENT_WEBHOOK=0`（现在的值）或 `1`，改完运行 `scripts/cluster/monitoring.sh alertmanager` 生效；命令行上的环境变量仍然优先。没写等于 0，不是 0 或 1 脚本报错。这样重跑 `alertmanager` 或 `up` 不会把开关悄悄改回去。改了 `scripts/cluster/monitoring.sh`（`cmd_alertmanager`）和四处提到旧用法的注释、文档。已提交并推送（`49c3bd0`，之后是改这一句的文档提交）。
  - 验过的：`.env` 里是 0 时下发的结果是关；值是 2 时报错。**`.env` 里写 1 这条路没有在集群上走过**（会重新开始花 token）。
  - **要重新让告警触发诊断时**：把 `.env` 的 `AGENT_WEBHOOK` 改成 1 再运行上面的命令。4b 里盲测 Agent 的场景（`blind: yes`）在开关关着时不会产生诊断记录。

- **现在（2026-11-29 约 17:15 UTC，这一条最新；新会话从这里开始）**：**主人回了七条：问 DeepSeek 要不要接 Langfuse、问 tcmalloc、问 `MySQLConnectionsHigh` 该不该补；`RateLimitFallingBack` 可以触发验证；闸门 Redis 不做；ADR-0044 同意；提交并推送。后四条都做完了，前三条在对话里答了，等主人定。**
  - **提交并推送了三次**：`ebd2468`（上一条那一批，CI 35 项全过）、`7a34cfa`（ADR-0044 的实现）、`7362b3b`（场景 `s033`），PR 22 在 `7362b3b` 上 CI 33 项全过（`ci-watcher` 报的，主会话用 `gh pr checks 22` 核对了）。之后是记录这一轮的文档提交（看 `git log`）。主会话把“提交并推送”理解成这一轮做完的都提交。
  - **`RateLimitFallingBack` 真实触发了**：新场景 `s033`（gateway 到缓存 Redis 的网络不通 12 分钟，只有探针流量，`r20261129-155817-5fe9`，15:58 到 16:10 UTC）。退回比例到 1.0，告警注入后约 6 分钟响；没有 5xx、别的告警没响。标了 `blind: yes`（第一档的池 18 个）。设计 4b 第 5 节的这一项验完了。
  - **ADR-0044 实现、上线、验了**（B4 的第 2 处关了）：`order.submit` 的分区 = `slot % 分区数`。改动在 `pkg/kafkax`（`Record.PinPartition`、`Partition`，分区器包在 franz-go 默认的外面）和 `services/order`（`submitPartition`，`publish` 和 `landingQueue` 共用；`service.New` 核对分区数是库数的整数倍、不超过 slot 数）。测试 `TestSubmitPartitionsIsolateBrokenShard` 对着真的 Kafka、MySQL、Redis，反向验过（去掉指定分区，好库 120 单一张都落不了）。
    order 16:15 UTC 滚动到 `7a34cfa-p4`（**只滚了 order，另外四个服务仍是 `87c0ceb-p4`**；仓库里 `7a34cfa-p4` 只有 order 的镜像，以后 `recon-cron`、`probe` 默认取 order 的 tag 会找不到镜像，要另给 tag 或者整套重新构建）。
    带负载重跑 `s023`（`r20261129-164813-8981`，16:48 到 16:58）：库 0 的受理和落库每秒 23 到 25（改之前受理 7 到 8、落库 2 到 4），背压拒绝 0，积压只在库 1 的两个分区；恢复 306 秒，常驻核对和逐行对账差异 0。表在 ADR-0044。
  - **闸门 Redis 的 AOF 不动**（主人定的）。
  - **等主人定的三条（对话里给了建议）**：
    1. 从库内存：建议先给两个订单库设 `mallocArenaMax: "4"`（chart 已经支持，mysql-main 从 11-24 起就这样跑着），不换 tcmalloc（镜像里没有，要自己做镜像）。要滚动四个订单库的 Pod，主库重启期间那个库写不了，**没有做**。
    2. `MySQLConnectionsHigh`：建议补。每个实例上所有服务共用一个 `app` 账号，给它设 `MAX_USER_CONNECTIONS`（比 `max_connections` 少 20 上下）就行；要先查各服务撞到 1203 时的行为（现在只有 order 的 `hotRead` 认它），写一篇短的 ADR。**没有做**。
    3. Langfuse：建议现在不接。花费已经有指标和运行记录；这七天 1.87 美元是 69 次告警触发的诊断（故障实验带出来的），39 次到上限被截断。要省钱先在实验期间关掉告警触发、看截断的那些。等阶段的 Agent 开发开始、要比较提示词和做评测时再接。
  - **集群现在**（17:07 看的）：15 个 Pod Running、重启 0；没有进行中的运行；压测停了；本机 compose 起着。在响的：`ContainerMemoryNearLimit`（一直在）和 `s023` 留下的几条（`ConsumerDeadLettered`、两条 SLO 的中速和慢速燃烧，会自己消）。**SKU 用到 13283，下次从 13284 起。**
  - **（2026-11-30：“等主人定的三条”里的 1、2 和下一步的⑤主人定了，做的结果在最上面一条）**
  - **下一步**：①主人定上面三条；②e2e 里重跑 `s020` 的低流量情形（ADR-0043 还没验的那一项）；③`make cluster-fault` 的 B、G（期望值还是按 5 秒写的）；④`s022` 重跑看 `InventoryStockPendingBacklog` 响不响；⑤支付结果、延迟关单两个消费者有和 ADR-0044 同样的问题，定不定要改；⑥B5 第三档逐个登记；⑦盲测（主人说先不做）。

- **现在（2026-11-29 约 03:40 UTC，上一条；其中“没有提交”“等主人定”“下一步”到这里作废）**：**主人回了两次：先“先提交并推送”，再五条（查从库内存、补三处告警、问闸门 Redis 的收益、可以重跑 s018、可以先写第 2 处的设计和 ADR）。都做了，这一批改动没有提交。**
  - **提交并推送了**上一条那一批：`7e26819`，PR 22 在它上面 CI 33 项全过（`ci-watcher` 报的，主会话用 `gh pr checks 22` 核对了）。
  - **从库内存（只读地查了，没有动）**：不是 MySQL 没还。两台从库 `performance_schema` 的账一样（1548 MB），`mysql-order-0-1` 多的 320 MB 在 glibc 的线程 arena 里（大事务的行事件在复制的工作线程里分配、释放，glibc 不还给系统）。同样大小的事务再来多半不再涨，更大的会。**办法等主人定**：重启这台从库；设 `MALLOC_ARENA_MAX` 或换 jemalloc（要滚动五个实例）；调大上限或调小缓冲池。`ContainerMemoryNearLimit` 还在响，注入和恢复仍要带 `CHAOS_STEADY_SKIP=alerts`。
  - **三处告警**：
    - 加了 `InventoryStockPendingBacklog`（积压过一万持续 5 分钟，warning）：规则、两个单元测试、手册 `docs/runbooks/stock-pending-backlog.md`，**已下发到集群**（`monitoring.sh rules`）。`s022` 的 `expected_alerts` 加了它，没有重跑验证。
    - `MySQLConnectionsHigh`：查了 `s023`、`s028` 当时的序列，比值 30 秒内从 0.13 直接到 exporter 连不上，**光改规则补不上**。只写进了规则的注释、`MySQLDown` 的说明、两份手册。真要补是给应用账号设 `MAX_USER_CONNECTIONS`、把余量留给 exporter 和 root（应用撞到的错误从 1040 变成 1203，order 的 `hotRead` 已经认 1203，别的服务没有查），**等主人定**。
    - `RateLimitFallingBack`：规则没有问题，缺一次真实触发，要一次新的故障注入（让限流的 Redis 对 gateway 不可用 10 分钟以上），**没有做，等主人定**。
  - **闸门 Redis，更正**：量到 312、572 毫秒的 `redis-gate-1` 是从库（在 `k3s-agent-2`）；order 只连主库 `redis-gate-0`（在 `k3s-agent-1`），主库 `aof-write` 最大 192 毫秒，在 300 毫秒的时限以内。上一条第 3 点和计划文件里“比 order 的时限长”的说法错了。主库超过 300 毫秒的只有 11-26 的一次（AOF 重写收尾 384 毫秒）。
  - **`s018` 带负载重跑了**（03:10 到 03:21 UTC，`r20261129-031058-4afe`，登记在计划文件“第 1 处的验证”下面）：失败约 30% → 约 10%，摘除间隔 15 秒 → 约 41 秒，和 ADR-0042 的估计一致；告警照样响。恢复后常驻核对和逐行对账差异 0。ADR-0042 补了“上线之后量到的”。`make cluster-fault` 的场景 B、G 还没有重跑。
  - **第 2 处的设计写了**：[ADR-0044](adr/0044-submit-partitions-follow-shards.md)，状态“提议”。`order.submit` 的分区改成 `slot % 分区数`，一个分区只有一个库的订单；消费者和 handler 不动。**没有写代码，等主人看过。**
  - **改了没有提交的**（`git status`，16 个路径）：两份规则和一份规则测试、三份手册加索引、ADR-0042、ADR-0044 和索引、`s018`、`s022` 的场景文件、`NOTES.md`、计划文件、本文件。没有 Go 代码。`make lint test`、`make rules-test`、`chaos-run.sh lint` 都过了（压测停了之后跑的）。
  - **集群现在**（03:32 看的）：15 个 Pod Running、重启 0；没有进行中的运行；压测停了；本机 compose 起着。在响的应当只有 `ContainerMemoryNearLimit` 和 `s018` 留下的几条（`MeshEndpointEjected`、SLO 燃烧，会自己消；没有等到它们消）。**SKU 用到 13263，下次从 13264 起。**
  - **下一步**：①主人说提交就提交这一批；②主人看 ADR-0044，同意后实现（Fable 写），再带负载重跑 `s023` 验（要同意）；③主人定：从库内存的办法、应用账号的连接上限、`RateLimitFallingBack` 的注入；④e2e 里重跑 `s020` 的低流量情形（ADR-0043 还没验的那一项）；⑤`make cluster-fault` 的 B、G；⑥B5 第三档逐个登记；⑦盲测（主人说先不做）。

- **现在（2026-11-28 约 18:40 UTC，上一条；其中“没有提交”“要主人定的”“下一步”到这里作废）**：**主人回“提交并推送，第二步同意，先上线再做第三步”。三件都做完了：B5 的三步全部勾了，B4 的第 1、3 处上线了。没有进行中的运行，压测停了。**
  - **提交并推送了**上一条那一批（`64ec2e3`、`42c6c98`、`a61dd25`、`87c0ceb`）；PR 22 在 `87c0ceb` 上 CI 33 项全过（`ci-watcher` 报的，主会话用 `gh pr checks 22` 核对了）。**这之后的改动没有提交**（见下面）：主会话把“提交并推送”按上一批理解。
  - **B5 第二步**（12:49 到 13:27 UTC，细节在 `NOTES.md`“B5 第二步”）：五个都注入生效、撤得干净，三个改设置的验了“到时自己改回去”。**`s028` 第一次做出了事故**：把 mysql-main 的连接上限调到现有连接数以下之后 root 也连不进去，自动撤销和手工撤销都失败，mysql-main 的 Pod 掉 Ready，`MySQLDown`（critical）响了约 5 分钟（13:02 到 13:07），探针流量没有失败。主会话把 `recon-totals`、`recon-stock`、`recon-changes` 缩到 0 约一分钟腾出连接、改回 400、再缩回 1，**没有重启 mysql-main；这三个缩容不在登记的范围里，是当场定的**。脚本改成“一个会话从头占到尾”，本机验过、集群上重做通过。
  - **上线**（13:28 到 13:31 UTC）：`GO_TAGS=faults IMAGE_TAG=87c0ceb-p4` 构建推送（`images.sh all`，没有 chaos 的镜像）、`services.sh deploy` 滚动五个服务；六条 DestinationRule 的 `baseEjectionTime` 都是 30 秒。tag 是手工给的（当时工作区里没提交的只有场景、脚本和文档，服务的代码和 `87c0ceb` 一样）。
  - **B5 第三步**（13:31 到 18:31 UTC，两轮压测，表在 `NOTES.md`“B5 第三步”）：十一个都做了，恢复后常驻核对都无差异，等了逐行对账的四个差异 0，没有 Pod 重启。九个标了 `blind: yes`（**第一档的池现在 17 个，第二档 10 个**），`s027`、`s028` 没标。原来估计三个会让下单大面积失败，实际是两个（`s031`、`s023`）；六个基本安静，其中 `s022`、`s024`、`s029` 新配了 `report`。
  - **ADR-0043 在 `s023` 里起了作用**：坏库上的查询是 503 `ORDER_SHARD_UNAVAILABLE`、好库正常、order 没有被摘除；稳态下这个原因码一直是 0。**ADR-0042（30 秒）没有验**：带负载重跑 `s018` 没有做（主会话没有把它算进这次的同意里）。
  - **要主人定的**（计划文件 B5 第三步的最后一条也列了）：
    1. **订单库 0 从库的内存**：平时 2200/2560 MB（86%），`s027` 之后 2530 MB（99%）而且不回落，`ContainerMemoryNearLimit`（warning）一直在响。调大上限、重启从库放掉内存、还是先查是哪一块没还，没有动。它响着的时候稳态检查不过，注入和恢复要带 `CHAOS_STEADY_SKIP=alerts`。
    2. `MySQLConnectionsHigh` 在连接数真的顶到上限时不响（exporter 自己连不上、指标断了，`MySQLDown` 先响）；`RateLimitFallingBack` 仍然没有真实触发过；没有“库存增量积压”的告警。补不补。
    3. 闸门 Redis 的 `aof-write` 这次量到 312 和 572 毫秒（`redis-gate-1`），比 order 的 300 毫秒时限长：计划文件那一项的 b（调 AOF 重写）和看 `k3s-agent-1` 的盘，之前都在等主人。
    4. 16:02 没有故障时 order 摘除过 inventory 的端点 2 次（挨着整点的对账），原因没有查清，记进了 ADR-0042。
    5. B4 的第 2 处（落库的队头阻塞）在 `s023` 里重现了，还没有开始：先写设计和 ADR。
  - **改了没有提交的**（`git status`）：`s028` 的脚本、`chaos-lib.sh`（`CX_DURATION_OVERRIDE`）、十一个场景的 `scenario.yaml` 和 `truth.md`、`NOTES.md`、两篇 ADR（各补了上线后的一段）、计划文件、本文件。没有动 Go 代码。`chaos-run.sh lint` 32 个过了。k6 在跑的那几个小时没有在本机跑测试和 lint；这批改动不含 Go 代码，提交前仍然要 `make lint test`。
  - **集群现在**（18:31 看的）：五个服务 `87c0ceb-p4`，15 个 Pod Running、重启 0，MySQL 五个实例都 Ready、没有重启；mysql-main 的 `max_connections` 400；没有进行中的运行、没有 e2e、压测停了。在响的：`ContainerMemoryNearLimit`（上面第 1 条）、`ConsumerDeadLettered`（`s023` 里延迟关单的消息进了死信，按设计由 sweeper 兜底，会自己消）、三条 SLO 的中档慢档燃烧告警（实验留下的长窗口，会自己消）。**SKU 用到 13243，下次从 13244 起。** helm 和仓库差一行的事和之前一样。本机 compose 起着（`make up`）。
  - **走的弯路**（记下来免得再走）：e2e 用的镜像标签要七个镜像加 chaos 都有；e2e 里注入和恢复都要 `CHAOS_STEADY_SKIP="load"`；动从库的场景注入之前要等上一个的逐行对账（`WAIT_RECON=1`）；前台命令最长 10 分钟，采样的循环要放后台；k6 的 `k6_http_req_duration_p99` 是累计的；`mini` 就是本机。
  - **下一步**：①主人说提交就提交这一批（先 `make lint test`），推送后看 CI；②主人定上面五条；③上线后的两项验证：e2e 里重跑 `s020` 的低流量情形（要先有 `87c0ceb-p4` 的 chaos 镜像，或者另给标签），带负载重跑 `s018`（要同意）；④第 2 处的设计和 ADR；⑤B5 第三档逐个登记；⑥盲测（主人说先不做）；⑦`s027`、`s028` 进不进池（前者等内存的事，后者再做一次满时长的）。

- **现在（2026-11-28 约 12:30 UTC，上一条；其中“没有提交”“集群现在”“下一步”到这里作废）**：**主人回了三条：①“推送、提交、修 CI”；②“开始B5”；③“先不盲测，我要定哪 3 个设计？”，看了细节之后回“三处设计问题都按你的建议做”。**
  - **①做了**：上一条那一批分三个提交推送了（`efa14a7` 测试的修复、`eb95a82` B5 的场景和脚本、`5a02097` 文档）。提交前 `make lint test` 过了。**PR 22 在 `5a02097` 上 CI 33 项全过**（`ci-watcher` 报的，主会话用 `gh pr checks 22` 核对了；`faults` 6 分 31 秒、gateway 2 分 30 秒、order 4 分 24 秒、e2e 4 分 16 秒）。
  - **②“开始B5”主会话按第一步理解，做了**（计划文件 B5 第一步勾了，结果在那一项下面和 `chaos/scenarios/NOTES.md`“B5 第一步”）：在 `oppenheimer-e2e` 里六个场景各注入、恢复，都生效、撤得干净，`kubectl exec` 起的后台任务在 exec 结束后还活着；e2e 删了；长期运行的那一套没有被注入、没有重启（15 个 Pod Running、重启 0）。**第二步、第三步没有做**：它们动的是长期运行的那一套、会响告警，主会话没有把“开始B5”当成对这两步的同意，等主人明说。
    - 试出脚本的一个缺陷并改了（`scripts/cluster/chaos-lib.sh` 的 `cx_app_env`：前缀在 ConfigMap 里，原来只看 Deployment 的 env）。
    - 走的弯路：第一次起 e2e 用了 `IMAGE_TAG=cf5b130-p4`，这个标签没有 cdc、chaos 的镜像，`ImagePullBackOff`；换成 `babd50a-p4`。恢复时漏了 `CHAOS_STEADY_SKIP="load"`，白等了十分钟。
  - **③三处设计问题**（计划文件“B4：服务之间”第二步下面有逐项的 checkbox）：
    - **第 1 处（摘除圈不住慢副本）改了，没有下发**：`deploy/cluster/mesh/` 的 `baseEjectionTime` 5 秒改成 30 秒，[ADR-0042](adr/0042-longer-base-ejection-time.md)。**主会话写 ADR 时才看到的代价，建议时没有说**：`inventory.yaml` 的注释记过“两个副本一起被摘除”的事，误摘的后果现在是原来的 6 倍；所以它依赖第 3 处。主人看 ADR 的“代价”和“备选方案”，不同意的话改回去只是六个数。
    - **第 3 处（低流量时整个 order 被摘）代码和测试写了，没有上集群**：[ADR-0043](adr/0043-shard-read-degrade.md)，`services/order/internal/service/shardread.go`。比建议时说的大：除了改错误码，还加了按订单库的读熔断器和 800 毫秒的读时限（原因在 ADR 的“决定”第 1 条）。新的对外原因码 `ORDER_SHARD_UNAVAILABLE`（errx、OpenAPI、k6）。改了三个旧测试的期望（原来断言“订单库连不上是 Internal”）。`make lint test` 和 order 的 `lint-faults`、`test-faults` 都过了。
    - **第 2 处（落库的队头阻塞）没有开始**：要先读落库消费者的代码、写设计和 ADR 给主人看。
    - **上线之后要回头改的答案文件**：`s020`、`s023`（坏库、坏表上的查询会变成 800 毫秒后的 503 `ORDER_SHARD_UNAVAILABLE`）、`s018`、`s019`（摘除的周期变了），以及别的会让订单库主库的读变慢或者拿不到连接的场景（比如 `s024`、`s028`；主会话没有逐个核对已有的 21 个里还有哪些）。现在都没有改，等实测。
  - **改了没有提交的**（`git status`）：上面两处的代码、配置和两篇 ADR，`scripts/cluster/fault.sh`（场景 B 的恢复时限 20 秒放宽到 45 秒，没有重跑），`chaos-lib.sh`，六个 `truth.md` 和 `NOTES.md`（e2e 的实测），计划文件，`docs/adr/README.md`，本文件。
  - **集群现在**：五个服务仍是 `cf5b130-p4`；网格规则没有动（e2e 起的时候往 `oppenheimer-e2e` 下发过一次，随命名空间删了）；没有进行中的运行，没有 e2e。SKU 下次从 13204 起。helm 和仓库差一行的事和之前一样。本机 compose 起着。
  - **下一步**：①主人说提交就提交这一批，推送后看 CI；②主人明说同意之后做 B5 第二步（五个隔离不了的，各 3 到 5 分钟，顺序和要看的在 `NOTES.md`）；③同意之后做第三步（两轮约 7 小时）。**建议第三步之前先把第 1、3 处上线**（构建镜像、滚动五个服务、下发网格规则，要主人同意），这样十一个场景量到的是改完之后的行为，不用量两遍；④上线后在 e2e 里重跑 `s020` 的低流量情形、带负载重跑 `s018`（要同意）；⑤第 2 处的设计；⑥B5 第三档逐个登记；⑦盲测（主人说先不做）。

- **现在（2026-11-28 约 02:40 UTC，上一条；其中“等主人同意的三步”里的第一步、“没有提交”“下一步”到这里作废）**：**主人说“根据 PROGRESS.md 的进度继续”。主会话的理解：上一条的下一步里 ①（提交测试的修复）要主人说提交，②（盲测）③（三处设计问题）要主人在场，所以做 ④：B5（中间件）里不动集群的部分；要上集群的登记了，等同意。没有连集群，没有提交。**
  - **B5 第一、二档的场景写了**（计划文件新的一节“B5：中间件，第一、二档”，第一项勾了）：`s022` 到 `s032` 十一个（MySQL 七个、Redis 两个、Kafka 两个），都是 `script` 方式（第一次有这种方式的场景），都不带 `blind`。内容在 `chaos/scenarios/NOTES.md` 的表和“B5 的第一、二档”一节（主人不读）。答案文件是按代码和配置推的。`chaos-run.sh lint` 32 个过了，`DRY_RUN=1` 的 `chaos-inject` 走了一个。
  - **新文件 `scripts/cluster/chaos-lib.sh`**：这一类场景共用的函数（在中间件的 Pod 里起一个脱离终端、到时自己结束的后台任务；撤销靠停止文件和在库里 `KILL` 连接，因为 MySQL 的镜像里没有 `ps`、`pkill`）。约定写进了 `chaos/README.md`。主会话直接写的；`bash -n`、`shellcheck` 过了。
  - **在本机 compose 上验过脚本**（MySQL 一主两分片带从库、Redis、Kafka；用一个把 `kubectl exec` 转成 `docker exec` 的桩，桩在会话的临时目录里、没有入库）：十一个的注入、撤销、重复撤销都走了，注入的东西确实在（锁持有、别的会话被元数据锁挡住、复制延迟 180、连接上限 30、slowlog 里有记录、配额查得到、外来的消费者进了组），撤销之后确实没有了。本机留下的东西都清了（临时的 topic 和消费者组删了，`tmp_report` 删了，`max_connections` 回到 400，复制延迟回到 0）。
    **没有验的**：对业务的影响（本机没有起服务，一个都没有验）；集群特有的几处（`kubectl exec` 起的后台任务在 exec 结束之后是不是还活着、Strimzi 的镜像里有没有 `timeout`、Redis Cluster 下的 `redis-cli -c`、按 Service 找主库的 Pod）。
  - **事实是三个 Haiku 的检索子 Agent 查的**（各带行号），主会话只核对了和机制直接有关的：inventory 应用增量的加锁顺序、Kafka 的客户端号、订单表的列。连接池的数、告警规则的表达式没有逐个核对。
  - **设计 4b 第 1.3 节留给 B5 的两件读代码看了，结论都是不用改**（计划文件 B5 第一项下面）：inventory 主库不通时返回 `INTERNAL` 符合已有的设计；连接池的预算够。
  - **清单里没有做成场景的五类和理由**在 `NOTES.md`（缺索引和统计信息过期、闸门 Redis 内存写满、热 key、大量 key 同时过期、消息乱序）。其中“闸门 Redis 内存写满”主会话的意见是按接近第三档的办、和第三档一起登记；主人不同意哪一条再说。
  - **等主人同意的三步**（计划文件“B5：中间件”，各自写了影响和怎么撤）：①在 `oppenheimer-e2e` 里试能按名字隔离的六个；②隔离不了的五个，不带稳态压测在长期运行的那一套上各试 3 到 5 分钟（它们动的是实例一级的东西，在 e2e 里试是同一回事）；③带稳态压测十一个各做一次，两轮约 7 小时，**估计有三个会让下单大面积失败、critical 的告警会响、会触发 Agent 诊断，其中一个做之前要先看订单库 0 主从的盘**。
  - **测试的修复仍然没有提交**（上一条的 `stock_lastknown_test.go`），PR 22 上那个红的还在。
  - **改了没有提交的**（`git status`）：`scripts/cluster/chaos-lib.sh`（新）、`chaos/scenarios/s022/` 到 `s032/`（新）、`chaos/README.md`、`chaos/scenarios/NOTES.md`、计划文件（登记加一段面试考点）、本文件，加上上一条的测试文件。没有动 Go 代码（测试文件之外），没有跑 `make lint test`。
  - 集群、SKU（下次从 13204 起）、helm 和仓库差一行的事：和上一条一样，这次没有碰，也没有读。本机 compose 起着（`make up`）。
  - **检索时看到几处过期的注释，没有改**（`NOTES.md` 那一节最后）：`MySQLConnectionsHigh` 的注释还按 order 4 个副本算；`redis-gate.yaml` 写幂等键 TTL 24 小时（代码是 1 小时）；`protect.go` 的注释说 `order.submit` 集群上 8 个分区（`eventx` 是 4，集群上实际几个没有看）。
  - **下一步**：①主人说提交就提交这一批和测试的修复，推送后看 CI；②主人同意 B5 的第一步之后在 e2e 里试（先做最简单的一个验“后台任务在 exec 结束后还活着”，顺序在 `NOTES.md`）；③同意第二步、第三步之后接着做；④主人时间充足时做第一次盲测；⑤主人看 B4 的三处设计问题，定做不做；⑥B5 的第三档逐个登记。

- **现在（2026-11-27 约 16:40 UTC，上一条；其中“下一步”到这里作废）**：**主人回“提交并推送，其余都按建议”。**
  - 上一条那一批提交并推送了（`git log` 看，分支 `phase-4b`，PR 22；CI 派了 `ci-watcher`，结果没有写进来的话用 `gh pr checks 22` 看）。
  - **稳态检查改了**（上一条“流程上要定的一件”，按建议）：`chaos-steady.sh` 的告警查询不再把 SLO 的中档、慢档燃烧告警算进“有告警在响”（`burn!~"medium|slow"`），快档仍然算。用集群上当时在响的两条慢档告警核对过：检查通过。和上一批一起提交了。
  - **三处设计问题：没有动。** 主会话上一条只给了“先盲测再看还是现在看”的选择，没有给过做不做的建议，所以“按建议”在这里按不动的办（计划文件那一项下面写了）。主人看过 `NOTES.md` 那一节之后再定。
  - **闸门 Redis：没有动。** 建议是 b 不做；要不要看 `k3s-agent-1` 的盘主会话没有给建议，仍然等主人。
  - 集群和上一条一样，这次只读了告警。
  - **PR 22 在 `967c8b4` 上的 CI：33 项里 1 项失败**（`ci-watcher` 报的，主会话用 `gh pr checks 22` 核对了）：`faults` 的 `TestStockLastKnownVariant`（inventory，`Reserve took 78.75904ms while lookups took 124.735652ms, want Reserve not to wait for them`）。这次推送没有动 Go 代码。原因是测试自己的断言太紧：它拿 Reserve 的耗时和“查询总耗时的一半”（约 60 毫秒）比，而 Reserve 写的是真的 MySQL，CI 上带 `-race` 一次 79 毫秒就超了，和被测的那把锁没有关系。改成先量一次不排队的 Reserve，再比“开着开关时多出来多少”（只动了带 `faults` 标签的这一个测试文件）。本机 `make test-faults MODULES=$PWD/services/inventory GOFLAGS='-run=TestStockLastKnownVariant -count=8'` 过了，`make lint-faults` 0 个问题。**没有提交**，所以 PR 上那个红的还在。其余耗时：gateway 2 分 18 秒、order 3 分 56 秒、e2e 5 分 38 秒。
  - **下一步**：①主人说提交就提交测试的修复（一个测试文件加本文件），推送后看 CI；②主人时间充足时做第一次盲测；③主人看三处设计问题，定做不做；④B5（中间件）开始之前照例先登记。

- **现在（2026-11-27 约 16:30 UTC，上一条；其中“没有提交”“流程上要定的一件”到这里作废）**：**主人回“提交并推送，三步都同意”。上一条那一批提交并推送了（`67e47c9`、`53f49c7`，PR 22 的 CI 33 项全过：`ci-watcher` 报的，gateway 3 分 30 秒、order 3 分 54 秒、e2e 5 分 41 秒、faults 8 分 23 秒）；B4 登记的三步都做了，计划文件“B4：服务之间”四项都勾了。**
  - **第一步（e2e，13:10 到 13:50 UTC）**：五个场景都注入生效、撤得干净、Pod 不掉 Ready；`oppenheimer-e2e` 删了。
  - **第二步（带负载，稳态 13:48:36 到 16:15:47 UTC，570 请求/秒，SKU 13184 到 13203）**：`s017`、`s018`、`s020`、`s021`、`s019` 依次做，运行号和数在 `chaos/scenarios/NOTES.md`“B4 带负载”和各自的 `truth.md`。每个恢复后三个常驻核对和逐行对账差异 0；整段 [13:48:00, 16:17:00) 再对了一次：逐行对账差异 0，三个常驻核对越过结束时刻、没有不一致。**五个都标了 `blind: yes`：第一档的池现在 11 个，第二档 7 个。**
  - **“不雪崩”成立**（一个下游对调用方整体等不到时，不依赖它的接口和基线一样，调用方没有被拖垮）。
  - **试出三处设计上的问题，等主人定**：计划文件“B4：服务之间”第二步下面写了现象（不剧透），细节和可以考虑的方向在 `NOTES.md`“B4 试出来的三个问题”。主人可以先盲测再看。**都没有动代码、没有改网格的配置。**
  - **第三步（15:57 到 16:09 UTC）**：`OtelCollectorExportQueueFull` 单独响了，到时自己恢复；对象删了，`monitoring` 上 Chaos Mesh 的注解去掉了（`monitoring` 里留着三个 `PodNetworkChaos`，没有删）。
  - **闸门 Redis 的延迟监控有了第一个样本**（计划文件那一项下面）：`aof-write` 161 毫秒一次（14:38:07 UTC），是 AOF 的写被盘卡住；b 先不做，等主人定要不要看 `k3s-agent-1` 的盘。那一项仍然没有勾。
  - **流程上要定的一件**：实验留下的长窗口 SLO 告警（`BurnMedium`、`BurnSlow`）让 `recover` 等稳态超时、下一次注入被拒；这次第一个之后都用了 `CHAOS_STEADY_SKIP=alerts`。建议稳态检查只把快档的 SLO 告警算进“有告警在响”，没有改脚本。盲测一天连着做几个时会碰到。
  - **集群现在**：五个服务仍是 `cf5b130-p4`，各两个副本、没有重启，开关全关；没有 Chaos Mesh 的实验对象、没有 EnvoyFilter，没有进行中的运行；压测停了；在响的只有 `SLOOrderPayAvailabilityBurnSlow`、`SLOOrderCreateAvailabilityBurnSlow`（warning，这一轮实验留下的长窗口，会自己消）和 Watchdog（16:23 看的）。helm 和仓库差一行的事和之前一样。本机 compose 起着（`make up`）。**SKU 用到 13203，下次从 13204 起。**
  - **改了没有提交的**（`git status`）：五个场景的 `scenario.yaml`（`blind: yes`、`expected_alerts`）和 `truth.md`（实测）、`NOTES.md`、计划文件、本文件。没有动代码和脚本；`chaos-run.sh lint` 21 个过了。探测和采样的脚本、原始输出在 `tmp/p4-b4/`（不入库；`notes.txt` 是当时记的流水）。
  - **这次走的弯路**（记下来免得再走）：探测脚本里 `xargs -I{}` 会把请求体的 `{}` 换掉；本机的 `rm` 是 `trash` 的别名、不认 `-f`，写在 `&&` 链开头整条都不执行；`seq -s,` 在 macOS 上末尾多一个逗号（这次没有出事）；前台 `sleep` 被拦，等待要放后台。
  - **下一步**：①主人说提交就提交这一批；②主人定三处设计问题做不做、先盲测还是先看；③主人定稳态检查怎么对待长窗口的告警；④主人时间充足时做第一次盲测（第二档要 `CHAOS_STEADY_DURATION=4h`、20 个 SKU 每个 4 万；第一档的池里现在有会响 critical 的场景）；⑤B5（中间件）开始之前照例先登记。

- **现在（2026-11-27 约 13:50 UTC，上一条；其中“等主人同意的三步”“没有提交”到这里作废）**：**主人说“根据 PROGRESS.md 的进度继续”。主会话的理解：上一条的下一步里 ① 是看 CI，②④ 要等负载或者主人在场，所以做 ③（B4）里不动集群的部分；要上集群的登记了，等同意。没有连集群，没有提交。**
  - **CI**：PR 22 在 `c0ac957` 上 33 项全过（`ci-watcher` 报的，主会话用 `gh pr checks 22` 核对了）；`faults` 7 分 37 秒、e2e 5 分 36 秒、gateway 3 分 17 秒、order 3 分 48 秒。
  - **B4 的场景写了**（计划文件“B4：服务之间”第一项勾了）：`s017` 到 `s021` 五个，都不带 `blind`；一个 `istio` 方式的样例（EnvoyFilter，第二档），四个 Chaos Mesh（第一档）。内容在 `chaos/scenarios/NOTES.md` 的表和“B4”一节（主人不读）。答案文件是按代码和 1d 的设计推的。`chaos-run.sh lint` 21 个过了，`DRY_RUN=1` 的 `chaos-inject` 走了一个。
  - **脚本**：`chaos-run.sh` 加了占位符 `__SVC_IP:<命名空间>:<Service 名>__`（`render`、`lint_manifest`，`chaos/README.md` 写了）。主会话直接写的；`bash -n`、`shellcheck` 过了，`render` 用 kubectl 的桩验了三种情况。**没有对着集群渲染过。**
  - **查到、改变了做法的**：集群上 order 的读模式是 `primary`，所以“到从库的分区”没有写；稳态压测的客户端遇到 5xx 不重试；agent 那个 Collector 只有日志一条管线。事实是三个 Haiku 的检索子 Agent 查的（带行号），主会话只核对了其中和设计问题有关的那一处（order 的列表和错误映射）。
  - **读代码看到一处可能的设计问题**（和其中一个场景有关，内容在 `NOTES.md`“B4”）：没有实测，试跑时验，成立的话登记到计划文件、回到主人那里定。
  - **等主人同意的三步**（计划文件“B4：服务之间”，各自写了影响和怎么撤）：①在 `oppenheimer-e2e` 里五个各试一次注入和撤销；②带负载各试一次（约 3 到 3.5 小时，**有三个会让下单大面积失败 10 分钟、critical 的告警会响、会触发 Agent 诊断**）；③手工让 `OtelCollectorExportQueueFull` 单独响（要给 `monitoring` 加 Chaos Mesh 的注解，不走脚本）。
  - **改了没有提交的**（`git status`）：`scripts/cluster/chaos-run.sh`、`chaos/README.md`、`chaos/scenarios/NOTES.md`、新目录 `chaos/scenarios/s017/` 到 `s021/`、计划文件（登记加一段面试考点）、本文件。没有动 Go 代码，没有跑 `make lint test`。
  - 集群、SKU（下次从 13184 起）、helm 和仓库差一行的事：和上一条一样，这次没有碰。
  - **下一步**：①主人说提交就提交这一批；②主人同意 B4 的第一步之后在 e2e 里试（先看 `target` 加 `direction: to` 的延迟有没有让探针失败、`__SVC_IP` 渲染对不对、`grpc_status` 的中断生不生效）；③同意第二步之后带负载试，顺序和每个要看什么在 `NOTES.md`“B4”，做完顺带看闸门 Redis 的 `latency latest`；④主人时间充足时做第一次盲测（第二档要 `CHAOS_STEADY_DURATION=4h`、20 个 SKU 每个 4 万）。

- **现在（2026-11-27 约 13:05 UTC，上一条）**：**主人回“提交并推送”和“（闸门 Redis 那一项）按照你的建议做”。**
  - 上一条那一批提交并推送了（`7f2e63a`）；PR 22 在 `7f2e63a` 上 CI 33 项全过（`ci-watcher` 报的，主会话用 `gh pr checks 22` 核对了没有不通过的）；耗时：gateway 的测试 3 分 14 秒（前几次在 2 分 20 秒到 3 分 20 秒之间来回，这次只改了文档，当波动）、order 4 分 27 秒、e2e 4 分 12 秒。
  - **闸门 Redis 的延迟监控开了**（建议里的 a；细节和“怎么看”在计划文件“4b 实验清单”最后一项下面）：chart 加了 `redis.latencyMonitorThresholdMs: 100`；集群上两个节点 `CONFIG SET` 了，**没有 `helm upgrade`、没有重启**。**helm 的 release 和仓库差这一行**，下一次 `middleware.sh redis` 会带着它滚动重启闸门 Redis 和 Sentinel。b（调大 AOF 重写的最小体积）没有做，等有数据再定。
  - 这一批（`deploy/charts/redis-ha/` 的两个文件、计划文件、本文件）主人说提交并推送，做了（`git log` 看）；`helm lint` 过了。工作区干净。
  - **下一步**：①这次推送的 CI（派了 `ci-watcher`，结果没有写进来的话用 `gh pr checks 22` 看）；②下一次带负载的运行之后看 `redis-cli latency latest`，写回计划文件那一项；③B4（登记场景、拿同意；`istio` 方式用 EnvoyFilter 写样例场景）；④主人时间充足时做第一次盲测（第二档要 `CHAOS_STEADY_DURATION=4h`、20 个 SKU 每个 4 万）。
  - 集群其余的状态和上一条一样。

- **现在（2026-11-27 约 12:50 UTC，上一条）**：**主人说两件：开始做 Istio 故障注入的重试；排查早上那 20 次 `STOCK_GATE_UNAVAILABLE`。都做了。**
  - **Istio**（计划文件“B1”下面那一项勾了，表和理由在[设计 4b 第 9 节](design/4b-experiments.md)）：只在 `oppenheimer-e2e`（`E2E_KEEP=1 CHAOS_DELETE=0 E2E_SKIP_IMAGES=1 IMAGE_TAG=babd50a-p4 CHAOS_EXTRA_OVERLAY=tmp/p4-s016/overlay make cluster-chaos` 起的，做完 `e2e-down` 删了，没有带标签的对象留下）。另加同 host 的 VirtualService 不生效；改现有的生效；EnvoyFilter 生效。**定用 EnvoyFilter**。`istio` 方式的样例场景没有写，B4 里写（要先登记）。
  - **那 20 次**（计划文件“4b 实验清单”里新的一项，**等主人定**做不做 a、b）：全是下单的 Hold 撞到 300 毫秒时限，和采样没有关系。3 次是闸门 Redis 主库 AOF 重写收尾时主线程停了 384 毫秒（有日志的时间戳为证）；17 次那一簇主库日志里没有记录，原因没有定位。数据上没有后果。
  - **集群现在**：和上一条一样（`cf5b130-p4`、开关全关、没有实验对象、压测停着）；`oppenheimer-e2e` 不存在。本机 compose 起着。SKU 下次从 13184 起。
  - **改了没有提交的**（`git status`）：上一条的那一批（`s016` 的两个文件、`NOTES.md`、计划文件），加上设计 4b 第 9 节、本文件。没有动代码。探测用的清单和输出在 `tmp/p4-istio/`（不入库）。
  - **下一步**：①主人说提交就提交；②主人定闸门 Redis 那一项；③B4（登记场景、拿同意）；④主人时间充足时做第一次盲测（第二档要 `CHAOS_STEADY_DURATION=4h`、20 个 SKU 每个 4 万）。

- **现在（2026-11-27 约 12:30 UTC，上一条）**：**主人回“提交并推送”和“（`s016` 上集群的做法）可以”：上一条那一批提交并推送了，`s016` 在 e2e 和长期运行的那一套上都试了，进池了。计划文件“4b 实验清单”里今天登记的两项都勾了。**
  - **提交**：`2a0d90f`（`pkg/kafkax` 测试的修复）、`babd50a`（`soak`、`also: chaos-mesh`、`s016`、文档）。PR 22 在 `babd50a` 上 CI 33 个 job 全过（`ci-watcher` 没等到结束，主会话用 `gh pr checks 22` 看的；`test (./pkg)` 过了；gateway 2 分 20 秒、order 4 分 19 秒、e2e 4 分 49 秒）。
  - **`s016`**（细节在计划文件那一项下面和 `chaos/scenarios/s016/truth.md` 的“实测”）：e2e 里验了两步生效、撤得干净、熔断器不开、“只有延迟”的对照；带负载一次（运行 `r20261127-114955-3888`，不盲，11:49:55 到 12:03:33 UTC）：查库存 p50 0.6 → 16 毫秒、p99 7 → 97 毫秒，没有告警，对账差异 0。标了 `blind: yes` 和一句 `report`。**第二档里标了 `blind: yes` 的现在 6 个**（`s001`、`s009`、`s011`、`s012`、`s013`、`s016`），第一档 7 个。
  - **集群现在**：五个服务仍是 `cf5b130-p4`，采样开着，开关全关（`recover` 关的；恢复后查库存的延迟回到平时）；没有 Chaos Mesh 的实验对象；`oppenheimer-e2e` 删了（`services.sh e2e-down`）；压测 12:12 UTC 停了，没有进行中的运行，没有告警在响（12:11 看的）。仓库里的镜像多了一套 `babd50a-p4`（只在 e2e 里用过，长期运行的那一套没有换）。本机 compose 起着（`make up`）。**SKU 用到 13183，下次从 13184 起。**
  - 整段对账 [11:18:00, 12:13:00)：逐行对账差异 0，三个常驻核对越过结束时刻、没有不一致。
  - **改了没有提交的**（`git status`）：`chaos/scenarios/s016/`（`scenario.yaml`、`truth.md`）、`NOTES.md`、计划文件、本文件。没有动代码；`chaos-run.sh lint` 16 个过了。手工抓的剖析、k6 的脚本和输出、量指标的脚本在 `tmp/p4-s016/`（不入库）。
  - **这次试出来、没有改的**：①`make cluster-chaos` 默认的副本数在现在的集群上排不下（第二个 gateway `Pending`，CPU requests 77% 到 81%），要 `CHAOS_EXTRA_OVERLAY` 指一层把 gateway、payment 降到 1 个副本的 values（这次用的在 `tmp/p4-s016/overlay/`，没有入库）；②`ci-watcher` 的前台 `gh pr checks --watch` 超过 3 分钟会被挪到后台，它等不到结果；③`chaos-run.sh` 的 `lint` 不查 Chaos Mesh 清单里的 `duration` 有没有超过场景的。
  - **下一步**：①主人说提交就提交这一批；②B4 开始之前重试 Istio 的故障注入（要先登记做法、拿同意）；③主人时间充足时做第一次盲测（第二档要 `CHAOS_STEADY_DURATION=4h`、20 个 SKU 每个 4 万，见 `chaos/README.md`）；④有空时查 11 月 27 日早上那 20 次 `STOCK_GATE_UNAVAILABLE`。

- **现在（2026-11-27 约 11:00 UTC，上一条）**：**主人说“提交推送后按进度继续”：登记的那一批提交并推送了（`6f9eead`），然后做了两项登记里不用上集群的部分。都没有连集群。之后主人回“提交并推送”和“（`s016` 上集群的做法）可以”：这一批提交并推送了（`git log` 看），下面写着“没有提交”的几处到这里作废。**
  - **`soak` 写完了**（计划文件那一项勾了，细节在它下面）：`s009` 标了 `blind: yes`、`soak: 60m`、`report`。主会话直接写的，没有派 Sonnet（理由在计划文件）。
  - **叠加场景的本机部分写完了**（计划文件那一项没有勾，下面有一段“本机的部分写了”）：脚本支持 `also: chaos-mesh` 和 `__POD_IPS:...__` 占位符（Sonnet 写，主会话读了 diff），场景 `s016` 写了、不进池。**上集群（e2e、带负载）还要主人对登记的做法说一句。**
  - **第二档里标了 `blind: yes` 的是 5 个**（`s001`、`s009`、`s011`、`s012`、`s013`），不是之前记的 3 个（漏数了 `s001`）；第一档 7 个。**池里有 `s009` 之后第二档的盲测要 `CHAOS_STEADY_DURATION=4h`、20 个 SKU 每个 4 万**（`chaos/README.md`“怎么用”）。
  - **改了没有提交的**（`git status`）：`scripts/cluster/chaos-run.sh`、`chaos/README.md`、`chaos/scenarios/s009/scenario.yaml`、新目录 `chaos/scenarios/s016/`、`NOTES.md`、设计 4b 第 4 节、计划文件、本文件，加上 `pkg/kafkax` 的三个测试文件（见下一行）。没有动非测试的 Go 代码，没有跑全量的 `make lint test`；`chaos-run.sh lint` 16 个场景过了。
  - PR 22 在 `6f9eead` 上的 CI：**30 个 job 里 1 个失败**：`test (./pkg)` 的 `TestDelayConsumerConcurrentAfterDue`（`peak in-flight 1, want at least 2`）；这次提交只改了文档。原因是测试自己的毛病：记峰值用的是“读到比自己小再 `Store`”，两个 handler 同时在跑时后到的 1 会盖掉先到的 2（被测的代码确实并行了，同一个测试里前面等“两个在途”的那一步过了）。改成 CAS 的 `raisePeak`（`pkg/kafkax/helpers_test.go`，`delay_test.go` 和 `concurrent_test.go` 两处用），本机 `make test MODULES=$PWD/pkg` 只跑这几个用例 `-count=5` 过了，`make lint MODULES=$PWD/pkg` 0 个问题；**没有提交**，所以 PR 上那个红的还在，下次推送后再看。`pkg/worker/worker_test.go` 的 `TestNoConcurrentRounds` 有同类的写法（`peak.Store(max(peak.Load(), n))`），它丢更新只会让测试偏松、不会误报，没有改。耗时（`ci-watcher` 报的）：gateway 3 分 12 秒、order 4 分 35 秒、e2e 5 分 44 秒，持平。
  - 集群的状态、SKU（下次从 13164 起）、没查的那 20 次 `STOCK_GATE_UNAVAILABLE`：照旧，这次没有碰。
  - **下一步**：①主人说提交就提交这一批；②主人对叠加场景的做法说可以之后：`GO_TAGS=faults E2E_KEEP=1 make cluster-chaos` 起 e2e，在里面 `CHAOS_NS=oppenheimer-e2e` 注入 `s016`，看两步都生效（开关 `GET /fault`、`kubectl -n chaos-mesh get networkchaos`、inventory 到 Redis 的命令耗时多约 5 毫秒）、熔断器没开、恢复后都撤干净，再做“只有延迟”的对照；然后在长期运行的那一套上带稳态压测做一次；③B4 开始之前重试 Istio 的故障注入；④主人时间充足时做第一次盲测；⑤有空时查那 20 次。

- **现在（2026-11-27 约 09:50 UTC，上一条）**：**主会话对上一条里没给过建议的两件补了建议，主人回“两个都按建议，登记吧”，登记了，没有动手。**
  - 计划文件“4b 实验清单”加了两项 checkbox：①盲测加“注入后先放一段时间再通知”（`soak` 字段；不动集群，可以直接写，Sonnet 写、主会话读 diff）；②把稳态下没有症状的那个场景和一种第一档的故障叠成一个新场景（要改注入脚本支持一个场景两种方式；**上集群之前还要主人对登记的做法说一句**，主人这次同意的是登记）。场景的内容和参数在 `chaos/scenarios/NOTES.md` 最后一节。
  - 上一条里“按不动的办”到这里作废；其余（集群的状态、SKU 从 13164 起、没查的那 20 次）照旧。
  - PR 22 在 `8ac98b5` 上的 CI 全过（`ci-watcher` 报的 33 个 job，主会话用 `gh pr checks 22` 核对了没有不通过的）。耗时是它报的：gateway 的测试 3 分 20 秒、order 4 分 23 秒，持平；e2e 5 分 42 秒，比平时的 4 到 5 分半略长，这三个提交没有改 Go 代码，没有查。
  - 这次的登记（计划文件、`NOTES.md`、本文件）主人说提交并推送，做了（`git log` 看，分支 `phase-4b`，PR 22）。
  - **下一步**：①写 `soak`（不用等主人）；②主人对第二项的做法说可以之后，改脚本、在 e2e 里试、再带负载做；③B4 开始之前重试 Istio 的故障注入；④主人时间充足时做第一次盲测。

- **现在（2026-11-27 约 09:30 UTC，上一条）**：**主人说“先给 k3s-server 扩盘，然后第二次试跑”，两件都做了，之后主人说提交并推送，也做了。**
  - **扩盘**：`k3s-server` 的虚拟盘 60G → 100G，在线做的，没有重启：宿主机上 `virsh blockresize k3s-server vda 100G`，虚拟机里 `growpart /dev/vda 1`、`resize2fs /dev/vda1`。根分区 58G → 96G，做完剩 54G，`ServerDiskLow` 消了；这次试跑之后剩 49G。`scripts/cluster/cluster.env` 的 `NODES` 和 `docs/infra/hardware.md` 的虚拟机表改成了 100。`vm.sh resize` 只管内存，没有给它加改盘的功能。
  - **mutex、block 采样的对照**（05:52 到 06:54 UTC，三轮 mixed 阶梯 `p4a`、`p4b`、`p4c`，SKU 13081 到 13143）：结论是**常开**，吞吐不变、CPU 多 1.6% 到 2.8%、p99 的差别在一次运行的波动以内。`p4b` 作废（上一轮的关单叠在它上面）。表和教训在[设计 4b 第 8 节](design/4b-experiments.md)。三轮 `recon -since 120m` 差异 0；`verify` 只有 [17]（整库的 outbox，那时探针和稳态压测已经起来）不过。
  - **`mysql-main` 的 `MALLOC_ARENA_MAX=4`**：连接到 262，常驻内存 +95 MiB（没有它时 +300），仍然不回落。计划里那一项勾了。
  - **第二档剩下的三个**（稳态 07:09:13 到 09:01 UTC，570 请求/秒，SKU 13144 到 13163；运行 `r20261127-074012-9d6d`、`-082735-abed`、`-084408-6492`，都不盲）：`s011` 症状清楚，标了 `blind: yes` 带一句 `report`；`s009` 和答案一致但太慢，没有标；`s010` 稳态下基本没有症状，不进池。每次恢复后 181 秒左右回稳态，三个常驻核对和逐行对账差异 0。**第二档的池现在 3 个（`s011`、`s012`、`s013`），第一档 7 个。** 内容在 `chaos/scenarios/NOTES.md`“带负载试跑，第二次”和三个 `truth.md` 的最后一段。
  - 整段对账 [07:09:00, 09:19:00)：通过，三个常驻核对没有不一致，逐行对账差异 0（订单 227028 行）。
  - **集群现在**：五个服务仍是 `cf5b130-p4`，**采样开着**（清单里多了两个环境变量，10 个 Pod 是 06:08 UTC 前后滚动出来的，gateway 另外滚过两次）；gateway 的按地址限流恢复成平时的（阶梯时关过）；探针、两个对账 CronJob 都恢复了；开关全关（三次 `recover` 关的，没有另外逐个读 `/fault`）；只有 Watchdog 在响；压测停着，没有进行中的运行。本机 compose 起着（`make up`）。**SKU 用到 13163，下次从 13164 起。**
  - **改了没有提交的**（`git status`）：`cluster.env`、`hardware.md`、五个服务的 values（采样）、`s011/scenario.yaml`、三个 `truth.md`、`NOTES.md`、设计 4b、计划文件（勾了“pprof 工具”“`MALLOC_ARENA_MAX`”“六个新开关带负载”“第二次”四项，加了一段面试考点）、本文件。没有动 Go 代码，没有跑 `make lint test`；`chaos-run.sh lint` 过了。
  - **注入前的告警检查三次都跳过了**（`CHAOS_STEADY_SKIP=alerts`）：阶梯留下的 `SLOOrderCreateLatencyBurnSlow`（warning）在响，每次手工确认过只有它。
  - **看到、没有查的**：这一轮稳态里 k6 记到 `STOCK_GATE_UNAVAILABLE` 20 次（前两轮稳态是 1 次和 0 次；阶梯 `p4a` 0 次、`p4b` 7 次、`p4c` 31 次）。次数很少，对账没有差异，但和“采样开着”同时出现，没有查是不是巧合、发生在哪个时刻。
  - **主人回了“都按建议，提交并推送”**：提交并推送了（`git log` 看，分支 `phase-4b`，PR 22）。②③两件主会话当时没有给过建议，所以按不动的办：`s009` 不标、盲测脚本不加步骤，`s010` 不进池、不登记叠加的场景；主人要哪一种再说。原来的问题是：①提交不提交这一批；②`s009` 要不要给盲测加“先开一小时再叫人”；③`s010` 是和“缓存 Redis 变慢”叠成一个场景（要另行登记、拿同意），还是调稳态流量的配比，还是放弃。
  - **下一步**：①（CI 的结果见上一条）；②B4 开始之前重试 Istio 的故障注入；③主人时间充足时做第一次盲测；④有空时查上面那 20 次。

- **现在（2026-11-27 约 04:30 UTC，上一条）**：**主人回“两件都同意，提交并推送”，都做了：`s012` 换镜像带负载重试，触发了，进池了。**
  - 提交 `cf5b130` 推送，PR 22 的 CI 38 个 job 全过（gateway 的测试 3 分 30 秒，前两次约 2 分半，这次没有动 gateway，当波动）。
  - 五个服务 `cf5b130-p4`（`GO_TAGS=faults make deploy IMAGE_SERVICES="gateway order inventory payment orderindex"`），开关全关。
  - 稳态压测 03:42:10 UTC 起（570 请求/秒，SKU 13061 到 13080 每个 2 万），04:13:10 注入 `s012`（运行 `r20261127-041310-f011`，不盲）：两个副本约 1 分钟、1 分半先后卡死，`MeshEndpointEjected`、`IngressGateway5xxHigh` 响了，goroutine 剖析和答案一致。04:18 恢复，181 秒回稳态，对账差异 0。结果在 `chaos/scenarios/s012/truth.md` 最后。`s012` 标了 `blind: yes`。**盲测的池：第一档 7 个，第二档 2 个（`s012`、`s013`）。**
  - 压测 04:24 UTC 手工停了（结果见本条最后一行）。本机 compose 起着（`make up`）。SKU 用到 13080，下次从 13081 起。
  - **盘**：`k3s-server` 根盘 16.1 GB 起压，`ServerDiskLow`（warning，15 GiB）压测期间在响；注入、恢复用了 `CHAOS_STEADY_SKIP=alerts`（手工确认过只有它）。第二次试跑之前仍然要先看盘。
  - **都提交并推送了**（`phase-4b`，最后一个是本文件的收尾提交；`4f6e934` 是 `s012` 进池的记录）。工作区干净。
  - **盘可以扩（主人问的，2026-11-27 只读查过，没有动）**：`k3s-server` 虚拟机里没有未分配的空间（`vda` 60G，`vda1` 58.9G 已经占满，根分区用了 43G 剩 15G）；空间在宿主机上：`vmpool`（`/var/lib/libvirt/images`）590G 用了 123G、剩 468G，卷组 `ubuntu-vg` 另有 98.7G 没分。所以办法是把虚拟机的磁盘加大（比如 60G 到 100G）：宿主机上 `virsh blockresize`（或关机后 `qemu-img resize`），虚拟机里 `growpart /dev/vda 1` 加 `resize2fs /dev/vda1`，可以在线做、不丢数据。**等主人说做再做**；做完改 `docs/infra/hardware.md` 的虚拟机表和建虚拟机的脚本里的磁盘大小，并看 `ServerDiskLow` 消掉。这样第二次试跑不用清 Loki、Tempo。
  - **下一步**：①主人同意后给 `k3s-server` 扩盘（上一行）；②盘够了之后做第二次试跑（mutex、block 采样的阶梯对照，加 s010、s011、s009；主人的同意在，开始前说一声）；③B4 开始之前重试 Istio 的故障注入；④主人时间充足时做第一次盲测。
  - 整段对账 [03:42:00, 04:25:30)：通过，三个常驻核对没有不一致，逐行对账差异 0。停压后 `MeshEndpointEjected` 消了，04:33 UTC 时只有 Watchdog 和 `ServerDiskLow`（根盘 14.6 GB）在响。

- **现在（2026-11-27 约 02:20 UTC，上一条）**：**主人对上一条的四件事回了“都按建议，提交并推送”，都做了。**
  - ①失败的 Job `recon-hourly-29928607` 删了（主会话删的，主人同意后），`KubeJobFailed` 消了，现在只有 Watchdog 在响，`chaos-steady check` 不用再加 `CHAOS_STEADY_SKIP=alerts`。`kubectl` 要带 `KUBECONFIG=~/.kube/oppenheimer.yaml`。
  - ②盘：主会话在“等保留期”和“清 Loki、Tempo”之间没有给过建议，所以按不动数据的办：**不清，等保留期**。第二次试跑开始前先看 `k3s-server` 根盘剩多少，再跟主人说一声。
  - ③`s013` 进池了（`blind: yes`，第二档的池 1 个）。加了 `scenario.yaml` 的可选字段 `report`：注入之后终端打印一句“有人报了什么现象”，盲测也打印，给完全安静的场景一个入口（`chaos-run.sh` 的 `lint_scenario`、`do_inject`，`chaos/README.md` 的字段表）。`chaos-run.sh lint` 过了，`DRY_RUN=1` 走过；真注入时那一行没有对着集群看过。
  - ④提交并推送了（分支 `phase-4b`）。
  - ⑤CI：PR 22 在提交 `616cd95` 上 32 项全过。
  - **之后又做了两件，没有提交**（`git status` 三个文件加文档）：
    - `s012` 的故障代码改了（`services/orderindex/internal/service/list_firstpage.go` 和它的测试，都带 `faults` 标签；答案文件 `chaos/scenarios/s012/truth.md` 跟着改了）。`make test-faults`、`lint-faults`、`check-faults` 过了；本机模拟 8 次都触发（10 秒到 10 分 36 秒）。**还没有构建镜像、没有上集群**：换镜像和带负载重试登记在计划文件“B3 的准备”最后一项下面，等主人同意。
    - orderindex 的降级：核对之后的结论是**不改**。`errx.Degraded` 的注释和设计 1d 的 6.16 本来就写着主库连不上用 `INTERNAL`、`UNAVAILABLE`；索引库是 orderindex 唯一的库，被摘除没有连带损失。上一条里说的“设计缺口”说重了。计划文件那一项勾掉并写了理由，主人不同意就重新打开。
  - **下一步**：①主人说提交就提交这一批；②主人同意后换镜像、带负载试 `s012`（可以和第二次试跑合成一轮，先看盘）；③B4 开始之前重试 Istio 的故障注入；④主人时间充足时做第一次盲测（第一档的池 7 个，第二档 1 个）。

- **现在（2026-11-26 19:45 UTC，上一条）**：**带负载试跑的第一次做完了，第二次没有做（盘）；压测停了，没有进行中的运行。** 细节在 `chaos/scenarios/NOTES.md`“带负载试跑，第一次”和计划文件“B3 的准备”最后一项下面。
  - **做了的**（16:49 到 19:20 UTC，稳态 570 请求/秒，517 万请求）：`s007`、`s008`、`s013`、`s012` 依次注入、恢复。整段 [16:49:00, 19:20:30) 的 `recon-check` 通过：三个常驻核对没有不一致，逐行对账差异 0（订单 305315 行，主从、商家索引两边一致；已支付 81844 单对支付单、对库存预占一致）。
  - **结果**：`s007`、`s008` 按实测改了答案文件并标了 `blind: yes`（第一档的池 7 个）；`s013` 和答案一致、完全安静，**进不进池等主人定**；`s012` 29 分钟没有触发（触发概率估错了，原因的推断在它的 `truth.md` 最后），**要改故障代码再试**。
  - **发现并登记、没有改的**：orderindex 索引库连不上时返回 `INTERNAL`、不熔断不降级（计划文件“4b 实验清单”里一项新的 checkbox）；`recover` 等稳态会被故障结束后才响的告警卡满 900 秒；`wait-quiet` 在探针开着时等不到安静。
  - **集群现在**：五个服务 `847bb0c-p4`，order、orderindex 今晚各被滚动重启过（恢复的一步），开关全关；压测停着；**`KubeJobFailed`（warning）还在响**：指的是失败的 Job `recon-hourly-29928607`（`s008` 期间每小时对账把索引落后报成 613 处差异；积压追完后同一窗口重跑差异 0，手工复跑 `recon-hourly` 成功，`ReconFoundDifferences` 已经消了）。主会话想删这个 Job，被权限检查拦了，没有删；日志存在 `chaos/runs/r20261126-173553-0ef2/recon-hourly-29928607.log`。主人删：`kubectl -n oppenheimer delete job recon-hourly-29928607`。它不删的话 `chaos-steady check` 的告警一项不过（今晚后两次注入用了 `CHAOS_STEADY_SKIP=alerts`，每次先手工看过只有它在响）。
  - **`k3s-server` 的系统盘**：稳态压测下约每小时少 1 GB（6 小时前 19.4 GB，停压时 15.4 GB），`ServerDiskLow` 响过；停压 20 分钟后回到 16.2 GB，告警消了。**第二次试跑（两轮阶梯加约 3 小时稳态）之前要先定盘怎么办**：主人的同意还在（“两次都同意”），但那是不知道盘的情况时给的，开始前再说一声。
  - **盲测**：主人的第一次盲测改天做（主人时间充足时）；`r20261126-154649-1c4e` 一直密封，**不要揭晓**。今晚四次不盲的运行（`r20261126-171955-2f22`、`-173553-0ef2`、`-183118-fdfa`、`-184521-4896`）没有跑 `chaos-reveal`、没有生成复盘草稿（是试跑，不是实验）。
  - **本机**：compose 起着（`make up`）。SKU 用到 13060，下次从 13061 起。
  - **没有提交**：`git status` 里的九个文件（四个场景的答案和元数据、`NOTES.md`、计划文件、本文件）。没有动 Go 代码，没有跑 `make lint test`（`chaos-run.sh lint` 过了）。
  - **下一步**（都不用主人排查）：①改 `s012` 的故障代码（带 `faults` 标签的文件，Opus 写、主会话评审），改完要重新构建、滚动镜像（先登记、等同意）；②orderindex 的降级（先看 payment、inventory 是不是同样的写法，写设计给主人看）；③盘的事定了之后做第二次试跑；④B4 开始之前重试 Istio 的故障注入。

- **现在（2026-11-26 16:50 UTC，这一条最新；新会话从这里开始）**：**主人定了两件事，然后同意了下一批。** ①“晚一点”指先往后推进阶段任务，盲测等主人时间充足时再练；②这一次的答案不要揭晓（运行 `r20261126-154649-1c4e` 一直密封着，**不要对它跑 `make chaos-reveal`**，主会话没有读它的运行目录）。③主会话把“没进池的场景带负载试跑、mutex 和 block 采样的开销对照”登记进计划文件（“B3 的准备”最后一项下面，分两次），主人回“两次都同意，现在做，夜间 iPhone 会屏蔽消息”。
  - **上一轮压测（15:08:56 到 16:10:58 UTC）收尾了**：212 万请求；`recon-check` 对整段 [15:08:50, 16:11:10) 通过（三个常驻核对没有不一致，逐行对账差异 0，商家索引 125181 行两边一致）。`loadtest.sh wait-quiet` 等了 20 分钟没有等到安静：`order.order-close-delay` 的延迟一直在 900 上下。主会话的判断（没有核实）：常驻探针每秒下一单，每单有一条 15 分钟后才到期的关单消息，所以这个组常年有约 900 条没到期的；探针不停它就不会是 0，不是故障。
  - **计划文件勾了三项**（盲测脚本、30 分钟的闸、`recover` 的编排），各自补了一句今天对着集群走过的结果。
  - **第一次试跑在进行**：`make down`（本机 compose 停着，**压测在跑的时候本机不跑测试、lint、构建**）；SKU 13041 到 13060（每个 4 万）；稳态压测 16:49:03 UTC 起的（`started_at` 1795711743），570 请求/秒，4 小时（约 20:49 UTC 自己停）；闸 17:19:03 UTC 放行。之后依次 `make chaos-inject SCENARIO=` `s007`（恢复加 `WAIT_RECON=1`）、`s008`、`s013`、`s012`，每个恢复、对账过了再下一个；结果写 `chaos/scenarios/NOTES.md` 和各自的 `truth.md`。第二次（采样的阶梯对照，加 `s010`、`s011`、`s009`）还没有开始。接手时先 `make chaos-status`、`make chaos-steady ARGS=check`。下次备 SKU 从 13061 起。
  - **没有提交**：`docs/PROGRESS.md`、`docs/plan/phase-4-chaos.md`。

- **现在（2026-11-26 16:07 UTC，这一条最新；新会话从这里开始）**：**主人在注入后约 12 分钟说“现在我没有排查的思路，可以稍微晚一点再做盲测”，这一次盲测中止了，没有结论。** 主会话在 15:59:33 UTC 跑了 `make chaos-recover`：181 秒后回到稳态，三个常驻核对从注入到恢复没有不一致；逐行对账放在后台，16:09:45 UTC 之前跑完，退出码 0（`chaos/runs/r20261126-154649-1c4e/recon-rows.rc`；主会话只读了退出码，没有读 `recon.txt`）。**没有揭晓**（`make chaos-reveal` 没有跑，主会话也没有读这个运行目录和场景）：主人还要再做盲测，揭晓会废掉池里五个场景中的一个；要不要揭晓这一个当作讲解的材料等主人定。这次走通了的：`blind` 的抽取和终端不打印内容、30 分钟的闸（注入时压测跑了 37 分 51 秒）、恢复时逐行对账放后台；**计划里对应的三项还没有勾**（逐行对账的结果出来、主人认这一次算数再勾）。压测还在跑（约 17:09 UTC 自己停），停不停等主人说“晚一点”是多晚。下一条是注入之前和注入时写的。

- **现在（2026-11-26 15:10 UTC，这一条最新；新会话从这里开始）**：**主人说“根据 PROGRESS.md 的进度继续，可以做一次完整的盲测”，B2 的前置做了，稳态压测在跑。** 主会话把这句话当成对这一次发压和一次第一档盲测的同意。`make down`（本机 compose 停了，**压测在跑的时候本机不跑测试、lint、构建**）；备了 SKU 13021 到 13040（每个 2.5 万）；`make chaos-steady ARGS=start` 在 15:08:56 UTC 起的（`tmp/chaos-steady/started_at` 是 1795705736），570 请求/秒，**最长 2 小时，约 17:09 UTC 自己停**；30 分钟的闸在 **15:38:56 UTC** 之后放行。起压前：三个节点 Ready，五个服务 `847bb0c-p4` 各两个副本、没有重启，没有告警、探针和五个 SLO 正常、没有进行中的运行，发压机上没有 k6。**15:46:49 UTC 主人注入了**（运行 `r20261126-154649-1c4e`，摘要 `9904f34804856aa2a79b754aefb79cddc45ffb74b87f9e4503f9427e55786a90`，注入时压测跑了 37 分 51 秒、稳态检查通过），主人在排查，30 分钟的上限是 16:16:49 UTC；没有恢复的话先 `make chaos-status` 看。下面是注入之前写的流程：15:39 UTC 之后主人敲 `! make chaos-blind POOL=1`（记下运行号和摘要），流程按设计 4b 第 4 节：主人排查（最多 30 分钟，主会话不提示）→ `make chaos-recover` → `make chaos-reveal` → 复盘；做完勾计划里“盲测脚本”“30 分钟的闸”“后台逐行对账”三项；结束时 `make chaos-steady ARGS=stop`，等订单关完（没付款的 15 分钟后超时关闭）再看对账，然后 `make up`。SKU 13021 到 13040 用过了，下次从 13041 起。

- **现在（2026-11-26 约 15:05 UTC，这一条最新；新会话从这里开始）**：**主人说“提交并推送；可以安装后在 e2e 验证一下”。** 上一条说的没有提交的改动提交、推送了（`origin/phase-4b` 到 `15614c6`；没有开 PR，没有 CI 结果）。然后又起了一次 e2e（做完删了）：`recon-changes` 临时装进 e2e 重做 `s015`，`lagging` 945、`mismatch` 0，和逐行对账的 945 处差异对得上，修复后差异 0；`s014` 的恢复重跑了一次，脚本的误报没有了。长期运行的那一套没有被注入，结束时只有 Watchdog 在响、没有重启、没有进行中的运行。细节在 `chaos/scenarios/NOTES.md`“B3 在 e2e 里试出来的”。这之后的文档和 `s015` 的两个文件（答案的备注、`requires` 的一句）主人说提交后也提交、推送了（`git log -1` 看），工作区干净。 下一条里“改了之后没有再对着集群跑过”“没有提交”到这里作废；下一步不变（B2）。
- **现在（2026-11-26 约 15:00 UTC，上一条）**：**主人对三件动集群的事回了“1、2、3”，都做了。** ①五个服务滚动成 `847bb0c-p4`（八个开关全关，挂着可选的 Secret 卷），核对过；②改过的告警规则和大盘下发了，核对过；③在 `oppenheimer-e2e` 里试了 `s014`（重启后还在的开关）和 `s015`（数据竞争），两个都按答案发生、都恢复了，e2e 已经删掉（`services.sh e2e-down`），长期运行的那一套没有被注入，结束时只有 Watchdog 在响、没有重启。结果在计划文件“B3 的准备”和 `chaos/scenarios/NOTES.md`。**这之后的改动没有提交**（主人说的“提交并推送”是上一批）：`scripts/cluster/chaos.sh`（加了 `CHAOS_EXTRA_OVERLAY`：集群 CPU requests 用到 97%，e2e 的 chaos 那一层排不下，要把个别服务的副本调小）、`scripts/cluster/chaos-run.sh`（`persist` 的场景里崩溃中的 Pod 关不了开关不再算恢复失败；改完只跑了 `bash -n`、shellcheck、`lint`，没有再对着集群跑）、四个文档。本机 compose 仍然起着。**下一步**：B2（主人的第一次盲测，做法不变，见下面“4b：B3 的准备”的下一步第 1 项）；主人说提交之后提交这一批；B2 之后登记 `s009` 到 `s013` 带负载的试跑和 mutex、block 采样的阶梯压测。**注意集群的 CPU requests 已经接近占满**：再起 e2e 要用 `CHAOS_EXTRA_OVERLAY` 或者先想办法腾。
- **现在（2026-11-26 约 14:30 UTC，上一条）**：**主人说“都按建议，提交并推送”。** 做了：`OrderAdmitRateDropped` 改了（规则加四条单元测试，`make rules-test` 通过，**没有下发到集群**）；环境变量改名认了；11 月 24 日留下的两个锁着的 worktree 和分支删了（删之前核对过每个文件和分支上的一样）；`make test-faults` 从头到尾跑过一次全过；分五个提交推送到 `origin/phase-4b`（`git log` 看；仍然没有开 PR，没有 CI 结果）。**没有做、还要主人一句明确的话的**：计划文件“B3 的准备”里两条上集群的登记（重新构建并滚动镜像、在 e2e 里试 `s014` 和 `s015`）和把改过的规则、大盘下发到集群。主会话没有把“都按建议”当成对这三件动集群的事的同意。下一条里“全部没有提交”“改不改等主人定”“认不认”“删不删”到这里作废；下一步的第 1 项（B2）不变。
- **现在（2026-11-26 13:50 UTC，上一条）**：**主人说“根据 PROGRESS.md 的进度继续”。B2（主人的盲测）要主人有整段时间并同意发压，这次没有做；做的是不动集群的部分**：只读核对了 11 月 24 日那段中断压测的数据（差异 0）；用历史数据核对了 `OrderAdmitRateDropped` 的推断（成立）；B3 的三项准备在仓库里写完了（`f08` 数据竞争和 `s015`、重启后还在的开关、连接池指标的 `db.role`）。**全部没有提交，没有动集群（只读过），没有发压、没有注入。** 细节和下一步在下面“4b：B3 的准备”。本机 compose 是**起着的**（发压之前先 `make down`）。下一条里“没有跑对账”到这里作废。
- **现在（2026-11-24 15:56 UTC，上一条）**：**主人说“发压盲测先停了吧，时间有点长，我要出门了”：压测在 15:55 UTC 停了，没有注入，B2 没有做。** 这一段压测跑了 398 秒：22.7 万请求、失败比例 0、下单 p99 18 毫秒、受理 13417 单（结果在 `tmp/k6/20261124T154843-mixed`）。停的时候没有进行中的运行，发压机上没有 k6；**停之后没有等订单关完、没有跑对账**（没付款的订单 15 分钟后超时关闭）。SKU 13001 到 13020 用过了，下次备新的（13021 起）。本机 compose 是停的（`make down`），要跑测试先 `make up`。**下一步**：主人有一整段时间（预热 30 分钟加每个实验 40 到 60 分钟）时重做下一条的前置；想一次做三个的话 `CHAOS_STEADY_DURATION` 给长一些（默认 2 小时扣掉预热只够一两个），SKU 的库存跟着加。下一条写的“压测在跑”“约 17:48 自己停”“16:18:48 放行”到这里作废。
- **现在（2026-11-24 15:50 UTC，上一条）**：**主人说“根据 PROGRESS.md 的进度发压盲测”，B2 的前置做了，稳态压测在跑。** `make down`（本机 compose 停了，**压测在跑的时候本机不跑测试、lint、构建**）；备了 SKU 13001 到 13020（每个 2.5 万）；`make chaos-steady ARGS=start` 在 15:48:48 UTC 起的（`tmp/chaos-steady/started_at` 是 1795535328），570 请求/秒，**最长 2 小时，约 17:48 UTC 自己停**；30 分钟的闸在 **16:18:48 UTC** 之后放行。起压前：没有告警、探针和五个 SLO 正常、没有进行中的运行。`loadtest.sh preflight` 的 Kafka 延迟一项不过（`recon.cdc-orders` 常年十几到几十，是它一批等 10 秒再核对造成的，设计 3e；这一项是 3e 之前写的，没有改它，不挡故障实验）。**没有注入。** 下一步：16:19 UTC 之后主人敲 `! make chaos-blind POOL=1`，流程按设计 4b 第 4 节；做完勾计划里“盲测脚本”“30 分钟的闸”“后台逐行对账”三项；结束时 `make chaos-steady ARGS=stop`。下一条里“没有发压”到这里作废。
- **现在（2026-11-24 15:24 UTC，上一条）**：**主人说“提交并推送，同意重新构建并滚动镜像”，两件都做了。** `phase-4b` 推送到 `92d2426`（之后只有本文件和计划文件的改动，没有提交；仍然没有开 PR，没有 CI 结果）。五个服务滚动成 `92d2426-p4`，十个副本的 `/fault` 核对过：七个开关都在、全关；只有 Watchdog 在响。登记和结果在计划文件“4b：让新写的六个故障点进集群”。没有注入、没有发压。下一条里“没有提交”“还不在集群上”到这里作废。**下一步**：主人的第一次盲测（B2，设计 4b 第 3 节）：`make down`、确认 SKU、`make chaos-steady ARGS=start`（发压，要主人对这一次的同意）、满 30 分钟后主人敲 `! make chaos-blind POOL=1`；六个新开关带负载试一次（先登记）；`FAULT_FILE` 的 Secret 和 chart；两个锁着的 worktree 待清。
- **现在（2026-11-24 约 15:00 UTC，上一条；当时写的“约 15:30”估晚了）**：**主人说“都按建议，同意 B1，提交并推送”，三件都做了；之后又做了 B1 和六个 Go 故障点，这之后的改动没有提交。** 见下面“4b：确认之后”。分支 `phase-4b` 已推送到 `cafcc8a`（两个提交，没有开 PR，所以没有 CI 结果）。集群：e2e 那一套起过又删了，长期运行的那一套没有动（五个服务仍是 `afc5341-p4`，只有 `f01`）。**下一步**：主人说提交；登记并拿同意之后重新构建、滚动带故障代码的镜像；然后是主人的第一次盲测（B2）。
- **现在（2026-11-24 14:10 UTC）**：**4b 的 B0（不动集群的准备）做完了，停在等主人确认。** 主人说的是“根据 PROGRESS.md 的进度继续”。写了 4b 的设计 [design/4b-experiments.md](design/4b-experiments.md)（**第 2 节的八项等主人确认**）；补了 5 个第一档的场景（现在 8 个）；改了注入脚本的三处编排。**全部没有提交，没有动集群**（只读地 `kubectl explain` 过 Chaos Mesh 的 CRD）。细节和下一步在下面“4b 的 B0”。下一条里“下一条”指的三件已定的事，这次都动了手。
- **现在（2026-11-24 12:50 UTC）**：**4b 开始之前的三件事主人定了（“都按你的建议，记到计划文件里”）**：`s002` 留着当对照、另加一个硬杀的场景；给 Agent 的问题默认不说有压测，压测至少先跑 30 分钟再注入，带不带背景留给阶段 6 当评测的变量；逐行对账不优化，收尾时放到后台跑。决定和各自要做的 checkbox 在 `docs/plan/phase-4-chaos.md` 的“4b 实验清单”开头。分支 `phase-4b` 已从合并了 PR #21 的 `main` 开出（本地，没有推送）；**计划文件和本文件的这次改动没有提交**。“阶段 6 评测跑两遍”那一条也登记到了 `docs/plan/phase-6-agent.md`（同样没有提交）。下一条里“三件开始之前要主人定的”到这里作废，其余照旧。
- **现在（2026-11-24 12:30 UTC，这一条最新；新会话从这里开始）**：**4a 收尾了，PR #21 合并进 `main`（主人要求：“把 4a 处理完，提交并合并，然后我在新对话继续”）。** 合并提交用 `git log --merges -1 origin/main` 看；合并前最后一次推送只有文档，没有等它的 CI（上一次代码的推送 `afc5341` 是 33 项全过）。
  - **“处理完”是主会话的理解**：4a 里还没有勾的四项（第一次盲测、mutex 和 block 采样、`MALLOC_ARENA_MAX` 的验证、3c 和 3e 留下的告警验证）都要发压或者要主人亲自排查，没有在这次做，挪到了 4b 里，写在 `docs/plan/phase-4-chaos.md` 的“4b 实验清单”开头。主人要的如果是把它们也做掉，在新会话里说。
  - **下一步（新会话）**：从最新的 `main` 开分支 `phase-4b`。先读计划文件“4b 实验清单”开头的两段：四项 4a 留下的、三件开始之前要主人定的。然后先补场景（现在只有 `s001` 到 `s003`，主人不读 `chaos/scenarios/`），写 4b 的设计给主人确认。任何注入和发压先登记、先拿主人对具体做法的同意。
  - **集群现在的状态**（12:00 UTC 前后）：五个服务 `afc5341-p4`（带故障代码，开关全关；阶段 4 结束后换回平时的）；cdc `07c0dcc`；Agent `9dda461`（11 个工具，看不到 `chaos-mesh`，Alertmanager 发给它的第二个地址开着，真的告警会触发诊断、花 DeepSeek 的钱）；Chaos Mesh 装着，没有实验对象，没有命名空间能被注入；压测停着；SKU 12001 到 12020 是走通时建的。`make recon-cron` 要显式给 `RECON_IMAGE_TAG`（默认取 order 的 tag，现在是 `afc5341-p4`，没有这个 tag 的 recon 镜像）。本机 compose 是起着的。
  - **没有查的**：CI 的 e2e 连续两次约 5 分半（平时约 4 分钟）。
- **现在（2026-11-24 12:05 UTC，这一条最新）**：**主人两件都同意了，都做了**：整个仓库 `make lint test`、`make lint-faults test-faults check-faults` 通过后提交、推送（`afc5341`）；五个服务滚动成 `afc5341-p4`（11:57 UTC），十个副本的 `/fault` 都读过（只有 gateway 有 `f01`，关着）。滚动时 `KubePodNotReady`、`KubeContainerWaiting` 对一个新的 gateway Pod 进过 pending（Pod 随后就绪，没有等着看它消掉）。下一条里“没有提交”“没有动集群”“等主人的两件”到这里作废。**这之后只改了计划文件和本文件，没有提交。** `afc5341` 的 CI 33 项全过（子 Agent 报的，主会话用 `gh pr checks 21` 核对了没有不通过的项；耗时是它报的：e2e 5 分 27 秒，上一次 5 分 46 秒，平时约 4 分钟，连续两次偏长，没有查原因；`test (./services/agent)` 5 分 21 秒，上一次 3 分 38 秒）。集群：五个服务 `afc5341-p4`，cdc `07c0dcc`，Agent `9dda461`；本机 compose 是起着的。
- **现在（2026-11-24 12:00 UTC，这一条最新）**：**主人说“提交并推送，然后继续”：文档和复盘草稿提交、推送了（`b889931`）；走通时发现的问题按建议改了三处（tag 后缀 `-p4`、故障文件改名、恢复后先等 180 秒）；第 7 步的笔记写了（[notes/4a-chaos-prep.md](notes/4a-chaos-prep.md)）。这些改动没有提交，没有动集群。** 等主人的两件：提交；把集群上五个服务换成新 tag 的镜像（登记在计划文件“4a 准备”）。见下面“4a 收尾”。下一条里“等主人定”的六条：1、2、3 改了，4、5、6 留给 4b。`b889931` 的 CI 没有看（只有文档）。
- **现在（2026-11-24 11:30 UTC，这一条最新）**：**4a 的第 5、6 步做完了（主人同意后）：Agent 看不到注入工具，部署并核对了；长期运行的那一套第一次走通了两个场景（`s002` 杀 Pod、`s001` 故障开关），对账差异都是 0。** 见下面“4a 第 5、6 步”。第 5 步的代码已提交并推送（`9dda461`，PR #21 的 CI 33 项全过）；**之后的文档和两份复盘草稿没有提交**。集群：五个服务现在是 `9dda461-faults`（带故障代码，开关全关）。4a 只剩：第 7 步的阶段笔记；走通时发现的七个问题等主人定改哪些；mutex、block 采样；第一次盲测。
- **现在（2026-11-24 10:05 UTC，这一条最新）**：**集群里的 Agent 经告警触发跑通了一次**：高峰里留着的那条试跑告警在 10:00:00 UTC 自己开始诊断，70 秒、0.011 美元、结论正确（[设计 3d 第 9.6 节](design/3d-diagnosis-agent.md)）。3d 的“触发方式”勾了，“用 3c 的场景试跑几次”仍然不勾。PR #21 在 `c3250bd` 上 CI 全过（46 项）；这之后只有文档的提交。下面两条里“要到那时才知道”“还在等”到这里作废。**下一步不变**：4a 第 5、6 步，要动集群，先登记、先拿主人同意。
- **现在（2026-11-24 09:30 UTC，这一条最新）**：**4a 的第 3、4 步（pprof 工具、场景格式和注入脚本）由子 Agent 写完，主会话评审后合进了 `phase-4a` 并推送**；`pkg/cache` 的偶发用例按主人的决定改了（没有清零，见“阻塞项与待确认”）；开了 draft PR #21。细节在[设计 4a 第 6 节](design/4a-chaos-prep.md)“第 3 步”“第 4 步”。**会改集群的路径都没有跑过**：下一步是第 5 步（Agent 屏蔽 `chaos-mesh` 和 `Pod*Chaos` 事件；重新部署带 pprof 工具的 Agent、apply Role）和第 6 步（走通一遍），都要先登记、先拿主人同意。CI：第二轮只挂了 `pkg/kafkax` 的 `TestEachAttemptGetsItsOwnSpan`（这个包没有动过，像是偶发，没有查），之后的推送看 `gh pr checks 21`。主人答复了：高峰的处理方式不改。还在等：10:00 UTC 之后集群里那条留着的试跑告警（见下一条）。
- **现在（2026-11-24 08:55 UTC，这一条最新）**：**主人同意了三件事，都做了：提交并推送；装 Chaos Mesh 并冒烟（4a 第 1 步）；Agent 部署到集群验证。** 见下面“4a 第 1 步和 Agent 上集群”。下一条里“全部没有提交，没有动集群”“等主人的”到这里作废。分支 `phase-4a` 已推送，**没有开 PR，所以 CI 没有跑过**（CI 只在 PR 上跑；新加的 `faults` 那个 job 从来没有在 CI 上跑过）。集群上现在多了：命名空间 `chaos-mesh`（5 个 Pod，没有命名空间能被注入）、`monitoring` 里的 Deployment `agent`（DeepSeek）、Alertmanager 多发一份告警给 Agent。
- **现在（2026-11-24 07:10 UTC，这一条最新）**：**主人定了两件事，都动工了；全部没有提交，没有动集群。** ①“DeepSeek 的调用放在低谷价格处理”：Agent 的费用按时段算了，高峰里告警触发的诊断留到高峰结束再跑、手动提问要 `-force`（[设计 3d 第 10 节](design/3d-diagnosis-agent.md)）。②“4a 的设计待定项都按建议”：十项都定了，4a 第 2 步（`pkg/fault`、构建标签、检查、第一个故障点）做完了（[设计 4a 第 6 节](design/4a-chaos-prep.md)、[ADR-0041](adr/0041-two-fault-injection-paths.md)）。见下面“4a 动工”。**等主人的**：4a 第 1 步（装 Chaos Mesh、冒烟）的具体做法登记在计划文件里，要一句同意；提交也要主人说。
- **现在（2026-11-24 06:40 UTC，这一条最新）**：**用 DeepSeek（`deepseek-flash`）在本机把 Agent 对着真的集群跑通了三次**（主人要求；只读，没有部署）。结果在[设计 3d 第 9.5 节](design/3d-diagnosis-agent.md)。试跑查出一个问题并改了（模型写的工具参数不是合法 JSON 时的处理）。全部改动仍然没有提交。下一条里“没有对真的 API 跑过”对 DeepSeek 作废，对 OpenAI 和 Claude 仍然成立。
- **现在（2026-11-24 06:00 UTC，这一条最新）**：**诊断 Agent 的模型后端可换了（主人要求），代码、测试、文档都写了，没有提交，没有动集群，没有对真的 API 跑过。** 见下面“Agent 的模型后端可换”。主人说稍后用 DeepSeek 试跑：这同时解开了 3d“等 API 密钥”的阻塞（原来等的是 Claude 的密钥）。4a 的状态没有变：设计第 2 节的第 1 到 9 项仍然等主人确认。分支仍是 `phase-4a`。
- **现在（2026-11-24 04:00 UTC，这一条最新）**：**主人同意后重启了 `mysql-main`，带上了 `MALLOC_ARENA_MAX=4`（03:58 UTC）。** 见下面“mysql-main 的内存”。改动没有提交（chart 的模板和 values、`mysql-main.yaml`、文档）。**验证只做了一半**：环境变量到了进程里；它管不管用要有一次连接数的高峰才知道。**主人定了：不单独跑压测，等阶段 4 第一次发压时一起看**（登记在 `docs/plan/phase-4-chaos.md` 的“4a 准备”）。主人要求后提交并推送了（分支 `phase-4a`，`git log` 看；没有开 PR，CI 只在 PR 上跑，所以没有 CI 结果）。4a 的十项里第 10 项（主库内存）到这里算处理了，**另外九项仍然等主人确认**（下一条）。
- **现在（2026-11-24 03:20 UTC，这一条最新）**：**开始阶段 4 的 4a，只写了设计，没有动工、没有动集群。** 分支 `phase-4a`（从合并了 PR #20 的 `main` 开的，没有推送）。设计 [design/4a-chaos-prep.md](design/4a-chaos-prep.md)，**第 2 节的十项等主人确认**。（已随上一条提交。）另外有一条在响的告警要主人定怎么处理（`mysql-main-0` 内存只涨不降，到了 limit 的 90%，见下面“4a 设计写完”）。阶段 3 剩的两项没有变：3d 等 API 密钥（`.env` 里还没有），3c 的“放几天看误报”要等几天。**下一步**：见下面“4a 设计写完”。

## 分段的详细记录

### 4b：B3 的准备（2026-11-26 12:30 到 13:50 UTC；这一段最新，新会话先读这里）

- **主人说的**：“根据 PROGRESS.md 的进度继续”。主会话的理解：上一条的下一步（B2）要主人在场，所以做“4b：确认之后”下一步第 5 项里不动集群的部分。**没有任何一项是主人逐条点过的**，不合适就退。
- **只读核对的**：
  - 集群在线，三个节点 Ready，五个服务 `92d2426-p4` 各两个副本、没有重启，只有 Watchdog 在响。
  - 11 月 24 日 15:48 到 15:55 那段压测（停了之后没有对账）：`recon-check --metrics-only` 通过（钱、库存、变更都没有不一致，都核对到了之后）；之后的两次每天全量对账（`recon-daily`，11 月 25、26 日）差异都是 0。没有另起逐行对账的 Job。
  - `OrderAdmitRateDropped`：推断成立，右边是 0/0 的 NaN。表和改法的建议在[设计 3c](design/3c-slo-alerting.md) 第 8 节。**改不改规则等主人定**（建议改，一处表达式加一条单元测试）。
- **写了的（都在工作区，没有提交）**：
  - `pkg/mysqlx`：`Config.Role` 和 `db.role` 属性（主会话写）。order 的从库池、冷库池标了；`service.json` 大盘四个面板改了（没有下发到集群）。
  - `f08` 和 `s015`（Opus 在 worktree 里写，主会话逐行读了 `unmarshal_compact.go`、`unmarshal_default.go` 和对 `indexer.go` 的改动，用补丁合进来；两个测试文件和 `truth.md` 读了后者、没有逐行读前者）。内容在 `chaos/scenarios/NOTES.md`。
  - 重启后还在的开关（Sonnet 在 worktree 里写，主会话读了全部 diff）：chart 的 `startupOverrides`、`services.sh`（`GO_TAGS=faults` 时五个服务自动打开）、`chaos-run.sh` 的 `persist`、`s014` 标了 `persist: yes`。**环境变量从 `FAULT_FILE` 改名 `STARTUP_OVERRIDES_FILE`**（`pkg/fault` 的 `FileEnv`，主会话改的）：Agent 读得到 Pod 规格里环境变量的名字。这是主会话照“镜像 tag 不写 faults”的先例定的，主人没有确认过。
  - 文档：设计 3c、设计 4b 第 8 节末尾、计划文件“B3 的准备”（含两条等同意的登记）、`NOTES.md`。
  - 这次建的两个 worktree 和分支删了。**11 月 24 日留下的两个锁着的 worktree 仍然在**（没有动）。
- **验证**（本机，主会话跑的）：
  - 整个仓库 `make lint`、`make test`、`make lint-faults`、`make check-faults`：通过。`chaos-run.sh lint` 15 个场景通过。
  - `make test-faults`：`pkg`、gateway、inventory 通过；**order 的 `internal/service` 连着四次各挂了一个不同的用例**（`TestUnhealthyReplicaIsNotTouched`、`TestLandConcurrentWithCancel`、`TestCloseDueNotYetExpired`、`TestHoldRetriedByTheClientStillPublishes`），都是对本机 Redis 或 MySQL 的超时（`ping 127.0.0.1:6379: i/o timeout` 这一类）。之后单独跑这个模块（`make test MODULES=$PWD/services/order GOFLAGS=-tags=faults`）通过（217 秒），上一个提交上同样的命令也通过。这次的改动没有碰 order 带标签的代码。**主会话的判断是本机环境的偶发（容器刚起、几个测试进程挤在一起），没有查到根因**；Redis 容器本身是健康的，没有慢日志。所以“`make test-faults` 一次从头到尾全过”这次没有拿到：orderindex 带标签的是单独跑过的（带 `-race` 一次，不带 `-race` 让 `!race` 的用例执行了一次）。提交前再从头跑一次 `make test-faults`。
  - 重启后还在的那条路只用桩走过（子 Agent 报的四条路，主会话没有重跑桩）；chart 关着时渲染不变是子 Agent 核对的，主会话没有重跑。**没有对着集群跑过。**
- **子 Agent 报的、主会话认为成立的问题**（都记在 `NOTES.md` 或计划里，都没有改）：走文件的开关没有 ttl；写完 Secret 固定等 120 秒、没法确认同步到了；`recover` 收尾的 `recon-check` 不跟 `CHAOS_NS`（在 e2e 里做带对账的场景会核对错一套）；`s015` 要有积压才触发，脚本不支持“开开关之后重启另一个工作负载”；e2e 里派生数据的告警不会响（规则写死了命名空间）。
- **下一步**：
  1. **B2（主人的第一次盲测）不变**，做法在下一段的第 3、4 项和设计 4b 第 4 节：`make down`、备 SKU（13021 起）、`make chaos-steady ARGS=start`（要主人对这一次发压的同意）、满 30 分钟后主人敲 `! make chaos-blind POOL=1`。B2 不依赖这次写的东西，集群上现在的镜像就能做。
  2. 主人说提交之后：从头跑一次 `make test-faults`，提交、推送。还没有开 PR，要 CI 的话开 draft PR 派 `ci-watcher`。
  3. 等主人同意的两条登记（计划文件“B3 的准备”）：重新构建、滚动带故障代码的镜像；在 `oppenheimer-e2e` 里试 `s014` 的 `persist` 和 `s015`。
  4. 等主人定的：`OrderAdmitRateDropped` 改不改；环境变量改名认不认；两个锁着的旧 worktree 删不删（内容已经在 `a8f0b6d` 里）。

### 4b：确认之后（2026-11-24）

- **主人说的**：“都按建议，同意 B1，提交并推送”。主会话的理解：设计 4b 第 2 节八项都按建议；B1 按计划文件里登记的做法做；当时工作区里的改动提交并推送。**之后的改动主人没有说过提交**，所以留在工作区里。
- **提交之前改的**（确认了的三项）：`s002` 写成 `gracePeriod: 45`；`scenario.yaml` 加 `blind` 字段，`chaos-blind` 只抽 `yes` 的；`recover` 时比对目标的副本是不是注入时那一批，不是就写进复盘草稿。整个仓库 `make lint test` 通过后提交了两个（`586d2bd`、`cafcc8a`），推送了。
- **B1**（[设计 4b 第 7 节](design/4b-experiments.md)，细节在 `chaos/scenarios/NOTES.md`）：只动了 `oppenheimer-e2e`，做完 `services.sh e2e-down` 删了；结束时没有告警在响。
  - 第一档 5 个场景标成了能盲测；丢包、DNS 两个先不进池（第一次带负载由主会话带着做）。
  - **DNSChaos 对业务容器注入不了**（distroless），DNS 场景改成了挡 Pod 到集群 DNS 的包。
  - 盲测那条路、对账的闸（假结果）走通了。
  - **Istio 的故障注入没有试成**（探测请求被 gateway 的鉴权挡在 401），挪到 B4 开始之前，计划里加了一项。
  - 试跑生成的一份复盘草稿删了（不是真的实验）。`chaos/runs/` 里多了这次的几个运行目录（不入库）。
- **六个 Go 故障点**（[设计 4b 第 8 节](design/4b-experiments.md)）：`f02` 到 `f07`，场景 `s009` 到 `s014`，六个 Opus 子 Agent 各在一个 worktree 里写。主会话读了每一个带标签的故障文件和对不带标签文件的改动，用补丁合进工作区（没有 cherry-pick，因为主人没有说提交）。四个 worktree 和分支删了；**还有两个留着**（`.claude/worktrees/agent-a934b8d5efca44d87`、`agent-a9a12669a73eef70b`，`git worktree list` 显示 locked，主会话没有强行解锁；内容已经合进来了，可以用 `git worktree remove -f -f` 加 `git branch -D` 删）。**测试文件和各自的 `truth.md` 主会话没有逐行读**，只读了子 Agent 的报告。
  - 合并后的验证（主会话跑的，本机，约 15:20 UTC）：`make lint test`、`make lint-faults`、`make test-faults`、`make check-faults` 全部退出码 0；`chaos-run.sh lint` 14 个场景通过。`services/order/internal/service` 单独跑是 293 秒（带标签 341 秒）；几个子 Agent 同时跑的时候到过 12 分钟以上、超过默认的 10 分钟时限，是互相抢本机的库，不是代码变慢。
  - 没有做的：数据竞争那一类（`f08`）；panic 那一类要的 `FAULT_FILE` 的 Secret 和 chart 改动；带故障代码的镜像没有重新构建、部署（集群上还没有这六个开关）；六个都没有带负载试过，都没有标 `blind: yes`；有三个估计在稳态下症状太弱（设计 4b 第 8 节的问题 1）。
- **顺带改的小处**：跳过预热时提示里的 “unknowns” 字样。
- **下一步**：
  1. 主人说提交之后：提交、推送（验证已经跑过；之后只改了文档的话不用重跑）。要 CI 的话开 draft PR，派 `ci-watcher`，顺便让它报 e2e 的耗时（前两次约 5 分半，平时 4 分钟）。
  2. **重新构建、滚动带故障代码的镜像**（要先提交，tag 是提交号）：登记到计划文件，等同意。做法和 4a 那次一样（`GO_TAGS=faults make deploy IMAGE_SERVICES="gateway order inventory payment orderindex"`，滚动更新，不注入、不发压），之后核对十个副本的 `/fault`。
  3. **B2，主人的第一次盲测**：`make down`、备 SKU、`make chaos-steady ARGS=start`、等 30 分钟，主人敲 `! make chaos-blind POOL=1`。流程在设计 4b 第 4 节。这是压测那道 30 分钟的闸和后台逐行对账第一次对着真的集群跑，做完回去勾计划里那两项。
  4. B2 的同一轮压测里由主会话带着做丢包、DNS 两个（不盲，丢包的恢复加 `WAIT_RECON=1`），过了再标进池。
  5. B3 的准备：`FAULT_FILE`、mutex 和 block 采样的开销（要阶梯压测，先登记）、`f08`、六个新开关各带负载试一次。

### 4b 的 B0：设计、场景、脚本（2026-11-24 13:00 到 14:10 UTC）

- **主人说的**：“根据 @docs/PROGRESS.md 的进度继续”。主会话的理解：按上一条的“下一步”做不动集群的部分（补场景、写设计、做已经定了的三件事里的 checkbox），要动集群的先登记、等同意。
- **做了的**：
  - **设计** [design/4b-experiments.md](design/4b-experiments.md)：六批（B0 到 B6）、一次实验的流程、告警验证的对照。主人能读，不含场景的内容。**第 2 节八项等确认。**
  - **场景**：`s004` 到 `s008`（都是 Chaos Mesh、第一档；内容在 `chaos/scenarios/NOTES.md`，**主人不读**，接手的 Agent 先读它，里面还有 B1 要试的清单和七个故障点打算放在哪）。`chaos-run.sh lint` 通过。**都没有在集群上跑过**，答案里的证据是按设计推的。
  - **`s002` 的答案改了**：见下面“查到的”。
  - **脚本**（Sonnet 在 worktree 里写，主会话读了 diff 后用补丁合进工作区；worktree 已删）：`chaos-run.sh`、`chaos-steady.sh`、`recon-check.sh`、`Makefile`、`chaos/README.md`。改了什么和知道的问题在设计 4b 第 1.4 节。验证：`bash -n`、`shellcheck`（只有找不到 `cluster.env` 的提示）、`lint`、`blind --dry-run`、`status` 主会话重跑过；子 Agent 报用桩走了 94 项全过（主会话没有重跑那套桩）。**没有对着集群跑过**，计划里对应的两个 checkbox 没有勾。
  - 计划文件：加了 B1 的登记（等同意）、面试考点一段；`s002` 的 `truth.md` 那项勾了。
- **查到的、和计划的前提不一样的两件**（设计 4b 第 1.2 节）：
  1. `pod-kill` 的 `gracePeriod` 默认是 0（集群上 CRD 的说明）。`s002` 上次已经是立刻删，4a 写的“正常的 TERM、优雅停止把请求做完了”是推断，站不住；为什么没有失败没有查清。所以硬杀的场景没有按计划写成 `pod-kill` 加 `gracePeriod: 0`，写成了 `container-kill`。`s002` 要不要改成 `gracePeriod: 45` 等主人定（清单没有动）。
  2. `istio` 这种注入方式按设计 4a 的写法（另 apply 一个 VirtualService）大概走不通：五个服务各自已经有同名 host 的 VirtualService。按文档的理解，没有实测，B1 里试。
- **没有做的**：
  - 提交（主人没有说）。工作区里的改动：`git status` 看，都是这一件事的，加上上一条留下的三个文档。
  - 七个故障点（等设计第 2 节第 4 项）。
  - “新场景试过才能进盲测的池”要的字段和脚本改动（等第 2 节第 2 项）。**现在 `make chaos-blind POOL=1` 会从 7 个里抽，其中 5 个没有跑过：B1 做完之前不要让主人盲测。**
  - 整个仓库的 `make lint test` 没有跑（没有动 Go 代码）。
- **集群**：没有动，状态同下一条（五个服务 `afc5341-p4`，压测停着，Agent 的告警触发开着）。
- **下一步**：
  1. 主人确认设计 4b 第 2 节（可以一句“都按建议”，也可以逐条）。
  2. 主人同意 B1（计划文件“4b 实验清单”开头登记的做法：只动 `oppenheimer-e2e`，不发压）之后做 B1，结果写回各场景的 `truth.md`、`NOTES.md` 和设计。做 B1 之前先实现第 2 节第 2 项的字段（确认了的话）。
  3. 确认了第 4 项之后：读代码定七个接缝，派 Opus 并行写，主会话评审。
  4. 主人说提交之后：`make up`、整个仓库 `make lint test`（脚本和文档的改动不影响，但规矩是提交前跑）、提交。

### 4a 收尾（2026-11-24 11:40 到 12:00 UTC）

- **主人说的**：“提交并推送，然后继续”。主会话的理解：提交当时工作区里的文档；“继续”是按上一轮给的建议往下做不依赖别的决定的部分。**主人没有逐条说过改哪几条**，改的是主会话建议改的三条，不合适就退。
- **改了的**（细节在设计 4a 第 6 节“第 6 步”的“之后改了的”）：
  - `scripts/cluster/images.sh`：带故障代码的镜像 tag 后缀从 `-faults` 换成 `-p4`。没有去掉后缀：同一个提交号的两种构建共用一个 tag 的话后推的会盖掉先推的。
  - `services/gateway/internal/httpapi/stock_variant.go`（和它的测试）改名 `stock_deadline.go`；`pkg/fault/doc.go`、ADR-0041、`s001` 的场景和答案跟着改。
  - `scripts/cluster/chaos-run.sh`：`CHAOS_RECOVER_SETTLE`（默认 180 秒）。
  - `chaos/scenarios/s002/truth.md` 补了实测的一句（没有失败）。
  - 新文件 `docs/notes/4a-chaos-prep.md`；计划文件加了两项（换镜像的登记、阶段笔记）。
- **验证了的**：`make lint`（gateway、pkg）0 issues；`make test`（gateway）、`make lint-faults`、`make test-faults`、`make check-faults`、`chaos-run.sh lint` 都过。**整个仓库的 `make lint test` 没有重跑**（提交前要跑）。**新加的 180 秒等待没有真的跑过。**
- **没有做的**：提交；部署（集群上仍然是 `9dda461-faults`，文件名也是旧的）；上一段“没有做的”里除了第 7 步之外的各条。
- **下一步**：
  1. 主人说提交之后：`make up`、整个仓库 `make lint test`、`make lint-faults test-faults check-faults`，提交、推送，派 `ci-watcher` 看 PR #21。
  2. 主人同意换镜像之后按计划文件里的登记做。
  3. 4a 到这里只剩 mutex、block 采样和第一次盲测；PR #21 转正、合并由主人定。之后是 4b：先补场景（现在三个），`s002` 要不要改成不给宽限期的杀法、给 Agent 的问题里说不说有压测在跑，在那里定。

### 4a 第 5、6 步（2026-11-24 10:30 到 11:30 UTC；这一段最新，新会话先读这里）

- **主人说的**：“根据 PROGRESS.md 的进度继续”；主会话把第 5 步不动集群的部分写完、把要动集群的做法登记进计划文件后问了三件事，主人三件都同意：提交并推送、部署 Agent 和 Collector、走通一遍（注入加发压）。
- **第 5 步**（[设计 4a 第 6 节“第 5 步”](design/4a-chaos-prep.md)）：`tool.Hidden`（kube、prom、loki 三组工具把 `chaos-mesh` 当成不存在，事件按 API 组筛）；Collector 的 `filter/hidden_namespaces`。整个仓库 `make lint test` 通过后提交、推送（`9dda461`）；CI 33 项全过（子 Agent 报的：e2e 5 分 46 秒，比平时的约 4 分钟长，别的正常；主会话没有另外核对耗时）。部署后用 Agent 自己的身份核对过。
  - **和设计 3.5 不一样、主人没有逐条确认过的**：不是“拒绝”而是“当它不存在”；RBAC 没有收；Prometheus 的工具也筛。
- **第 6 步**（[设计 4a 第 6 节“第 6 步”](design/4a-chaos-prep.md)，时间线、量到的数、Agent 的表现都在那里）：两个场景都注入、恢复、对账差异 0、生成了复盘草稿（`docs/postmortems/2026-11-24-r20261124-*.md`，只有脚本填的部分，其余是空模板）。脚本没有改就通过了。Agent 在 `s001` 里用 pprof 找到了泄漏点，但把原因说偏了。
- **等主人定的（走通时发现的，都没有改）**，细节在设计“第 6 步”的“发现的问题”：
  1. 镜像 tag 的 `-faults` 后缀是泄漏（Agent 读到并写进了报告）。建议去掉后缀。
  2. 故障文件统一的 `_variant.go` 后缀出现在调用栈里。建议不用统一的后缀。
  3. 恢复后“等回到稳态”1 秒就过，应当先等一段固定的时间。建议改。
  4. `s002` 的 `truth.md` 里“会有一小簇失败”不成立（正常的 TERM 没有造成失败）。要不要改成 `kill -9` 式的，4b 定。
  5. 稳态的 mixed 有三成是设计好的 429，Agent 把压测当成了异常流量。给 Agent 的问题里要不要说明有压测在跑，是评测设计的事。
  6. 逐行对账在有负载时慢（8 分钟的窗口 160 秒）。先记着。
- **没有做的**：
  - 这之后的文档改动和两份复盘草稿没有提交（主人同意的那次提交是第 5 步的代码）。
  - 第 7 步（阶段笔记 `docs/notes/`；ADR-0041 已有）。
  - mutex、block 采样没有打开（要用 3b 的压测量开销，先登记）。
  - `blind`、`recover --all --restart`、`s003`、`istio` 和 `script` 两种注入方式没有真的跑过。
  - `mysql-main` 的 `MALLOC_ARENA_MAX=4` 仍然没有验证（这一轮连接最多 97 个）。
  - 关于 `chaos-mesh` 自己的告警发给 Agent 时没有筛。
- **集群现在的状态**（11:26 UTC）：五个服务 `9dda461-faults`、开关全关（总闸跑过一次）；cdc `07c0dcc`；Agent `9dda461`（11 个工具，Alertmanager 的第二个地址开着）；`otel-agent` 不收 `chaos-mesh` 的日志；压测停了；没有 Chaos Mesh 的对象和注入的注解；SKU 12001 到 12020 是这次建的。**`recon-cron` 默认取 order 的 tag，现在是 `9dda461-faults`，仓库里没有这个 tag 的 recon 镜像：下次要跑 `make recon-cron` 时显式给 `RECON_IMAGE_TAG`。** 本机 compose 是停的。
- **下一步**：
  1. 主人定上面六条改哪些；说提交之后提交文档和复盘草稿。
  2. 改完（第 1、2 条要重新构建、部署带故障代码的镜像）之后做第 7 步的笔记，4a 收尾，PR #21 转正与否由主人定。
  3. 然后是 4b：先补场景（现在只有三个），第一次盲测前把 `blind` 用 `DRY_RUN=1` 和 e2e 那一套走一遍。

### 4a 第 1 步和 Agent 上集群（2026-11-24 08:20 到 08:55 UTC；这一段最新，新会话先读这里）

- **主人说的**：“1. agent 的修改可以在集群部署验证 2. 可以安装 Chaos Mesh 并冒烟 3. 提交并推送”。
- **提交和推送**：提交前 `make up`，整个仓库 `make lint`、`make test`、`make lint-faults`、`make check-faults` 都过；`make test-faults` 第一遍挂了一个和改动无关的偶发用例（`pkg/cache`，登记在“阻塞项与待确认”），重跑通过。两个提交（Agent 的后端和高峰价；故障开关）推到了 `origin/phase-4a`。之后的改动（Chaos Mesh 的脚本、冒烟、文档）是另一个提交，`git log` 看。**没有开 PR**（主人只说了提交和推送）。
- **Chaos Mesh**：装了、冒烟过了，六类都能用。细节和发现在[设计 4a 第 6 节“第 1 步”](design/4a-chaos-prep.md)。要记住的一条：**NetworkChaos、IOChaos 会在目标命名空间里留下 `PodNetworkChaos` / `PodIOChaos` 对象和事件**，对盲测和 Agent 的评测都是泄漏，怎么处理没有定（第 4、5 步里定）。
  - 新文件：`deploy/cluster/chaos-mesh/values.yaml`、`scripts/cluster/chaos-mesh.sh`（`install|status|uninstall`）、`scripts/cluster/chaos-smoke.sh`；`make chaos-mesh`、`make chaos-smoke`；`cluster.env` 的 `CHAOS_MESH_VERSION`。
  - `chaos-mesh.sh uninstall` 没有运行过。
  - e2e 那一套（`oppenheimer-e2e`）用完删了。长期运行的 `oppenheimer` 没有被注入过。
- **Agent 上集群**（`make agent`，镜像 tag 是当时的提交 `355f2ea`）：
  - 起来了：日志里 `provider=deepseek model=deepseek-flash peak=defer peak_pricing=true tools=10`。Secret `agent-llm` 由脚本从 `.env` 建的（只有 `DEEPSEEK_API_KEY`）。`monitoring.sh agent` 这是第一次真的运行，没有改就通过了。
  - 高峰里手动提问被拒绝（`kubectl -n monitoring exec deploy/agent -- /app/agent ask -addr http://127.0.0.1:8080 "..."` 回 409，写明高峰到 10:00 UTC）。
  - **打开了 Alertmanager 发给 Agent 的第二个地址**（`AGENT_WEBHOOK=1 scripts/cluster/monitoring.sh alertmanager`）。这是主会话对“在集群部署验证”的理解：不打开就验不了“告警触发”这一段。**从此真的告警会触发诊断、花模型的钱**（有冷却、队列上限、每天的预算；高峰里的留到低谷）。要关：不带 `AGENT_WEBHOOK` 再跑一次 `scripts/cluster/monitoring.sh alertmanager`。
  - 打开时发现并改了一个缺陷：`scripts/alertmanager-test.sh` 的检查里“不发给 Agent”的两份渲染会继承调用方的 `AGENT_WEBHOOK=1`，于是带着这个变量下发时检查必然失败（这条路以前没有走过）。
  - 用 `amtool alert add` 加了一条试跑的告警（`alertname=AgentWebhookTrial severity=warning namespace=oppenheimer service=gateway`，10 分钟后自己恢复，不发 Telegram）。Agent 收到了（`queued=true`），因为在高峰里，留到 10:00 UTC（日志 `alert diagnosis held until peak pricing hours end`）。**10:00 UTC 之后它会不会按时跑、对 DeepSeek 调不调得通（Pod 里到 `api.deepseek.com` 的连通性）、集群里的工具好不好用，要到那时才知道**：结果看 `kubectl -n monitoring logs deploy/agent` 和 `/var/lib/agent/runs` 里的记录，补到[设计 3d 第 9.5 节](design/3d-diagnosis-agent.md)和 3d 的计划项里。
- **下一步**（4a，按设计第 4 节）：
  1. 第 3 步（`pprof_capture`，Opus）和第 4 步（`chaos/` 的格式、`chaos-run.sh`、`chaos-steady.sh`，Sonnet）现在可以并行派出去了（都已提交；worktree 从 `main` 建，任务说明里写明先快进到 `phase-4a`）。第 4 步要把上面“痕迹”那条考虑进去。
  2. 第 5 步（Agent 屏蔽 `chaos-mesh` 命名空间和 `Pod*Chaos` 的事件）、第 6 步（走通一遍）要动集群，先登记、先拿同意。
  3. 主人还没有答复的：高峰时段的两条理解（告警最晚推迟 4 小时、手动提问拒绝加 `-force`，见下一段）；要不要开 PR 让 CI 跑；`pkg/cache` 那个偶发用例改不改。

### 4a 动工（2026-11-24 06:45 到 07:10 UTC）

- **主人说的**：“1. 现在是 DeepSeek 的高峰价格，我想在相关的调用放在低谷价格处理 2. 4a 的设计待定项都按建议”。
- **第 1 件（Agent 躲开高峰价）**，细节在设计 3d 第 10 节：
  - `llm.Price` 可以带高峰时段，`CostOf` 按发请求的时刻算；DeepSeek 的高峰是 UTC 周一到周五 01:00 到 04:00、06:00 到 10:00，其余半价。
  - `agent serve -peak=defer`（默认）：高峰里告警触发的诊断留着、高峰结束再跑；`/ask` 回 409，`agent ask -force` 才跑。`-peak=run` 关掉。只对分时段计价的模型起作用。
  - **主会话自己定的、主人没有逐条确认过的**：告警的诊断最晚推迟 4 小时（那时 Pod 的状态和事件可能已经没了）；手动提问不是排队而是拒绝加 `-force`。主人要的是“放在低谷处理”，这两条是主会话对它的理解，不合适就改。
  - **之后主会话自己对真的 API 的试跑也排在低谷里**（北京时间工作日 12:00 到 14:00、18:00 以后，周末全天）。
- **第 2 件（4a）**：
  - 设计、计划的状态改成了“已确认”。ADR-0041 写了。
  - 第 2 步做完了（不动集群）：`pkg/fault`、五个服务挂 `fault.Register`、Dockerfile 和 `images.sh` 的 `GO_TAGS`、Makefile 的 `lint-faults`、`test-faults`、`check-faults`、CI 的两处、第一个故障点 `f01` 和它的场景目录 `chaos/scenarios/s001/`（**主人不读**）。
  - 验证：`pkg`、`services/gateway` 带标签和不带标签的 lint 都是 0 issues；`services/gateway` 的 `make test` 通过；带标签的 vet 和测试在不连依赖的情况下通过；`make check-faults` 通过；`order`、`inventory`、`payment`、`orderindex` 两种构建都编得过、`cmd` 的 lint 0 issues；`services/agent` 的 lint 和测试通过。**整个仓库的 `make lint test` 没有跑**：本机 compose 的 Redis 连不上（`pkg/cache` 的用例失败，和这次的改动无关，没有查原因），而且改动涉及的模块都单独跑过了。提交之前要把 compose 起好重跑一次。
- **没有做的 / 下一步**（按设计 4a 第 4 节的顺序）：
  1. **第 1 步，等主人同意**：装 Chaos Mesh 和六类冒烟。具体做法登记在 `docs/plan/phase-4-chaos.md` 的“安装 Chaos Mesh”下面。values 和脚本还没有写（可以先写，不动集群）。
  2. 第 3 步（`pprof_capture`，Opus）、第 4 步（`chaos/` 的格式、`chaos-run.sh`、`chaos-steady.sh`，Sonnet）可以并行，**但要先提交**：worktree 是从已提交的分支建的，现在工作区里有二十多个没提交的文件（Agent 的后端、高峰价、`pkg/fault`），子 Agent 看不到。第 3 步还会改 `services/agent/cmd/agent/serve.go`，和没提交的改动是同一个文件。
  3. 提交之前：`make up` 之后整个仓库 `make lint test`，再 `make lint-faults test-faults check-faults`。
  4. 第 5、6 步要动集群（部署带标签的镜像、Agent 屏蔽 `chaos-mesh`、走通一遍），到时再登记。走通时用的压测和对真的 DeepSeek 的调用排在低谷时段。
- **提醒**：`go build` 在模块目录里直接跑会改 `go.work.sum`（和这些改动无关的增删），主会话每次都 `git checkout go.work.sum` 还原了；提交前看一眼它不在改动里。

### Agent 的模型后端可换（2026-11-24 05:20 到 06:00 UTC；这一段最新）

- **主人说的**：“现在的 agent 只支持 Claude，是否可以做成组件式，支持 DeepSeek、OpenAI 等”；看了方案后：“修改吧，我稍后用 DeepSeek 尝试”。
- **做了的**（细节：[设计 3d 第 9 节](design/3d-diagnosis-agent.md)，决定：[ADR-0040](adr/0040-llm-providers-behind-one-interface.md)）：
  - `services/agent/internal/llm/openai.go`（OpenAI 兼容协议的适配器，手写，没有新依赖）、`provider.go`（四个后端的预设：`anthropic`、`deepseek`、`openai`、`openai-compatible`）、`price.go`（加 DeepSeek 的价和 `ParsePrice`）。
  - `agent serve` 加了 `-provider`、`-model`、`-base-url`、`-price`（也能用环境变量 `AGENT_PROVIDER` 等给）。不带参数时和原来一样（Claude、`claude-opus-5-5`）。
  - 部署：Secret 改名 `agent-llm`（键名就是环境变量名），`monitoring.sh agent` 从 `.env` 读 `AGENT_PROVIDER`、`AGENT_MODEL`、`AGENT_BASE_URL`、`AGENT_PRICE` 和几个密钥。**脚本只过了 `bash -n`，没有运行过；清单没有 apply 过**（和 3d 第 4 步一样）。
  - 循环、工具、报告、触发没有改。
- **验证了的**：`make lint MODULES=$PWD/services/agent` 0 issues；`make test MODULES=$PWD/services/agent` 全过（新加的用例对着 `httptest`：请求的形状、第二轮的请求体逐字节以第一轮为前缀、`reasoning_content` 和不认识的字段原样带回、用量的换算、各种结束原因、重试和不重试、失败不留历史）。本机起了一次二进制：写错的后端名、没有价的模型都在启动时失败，`AGENT_PROVIDER=deepseek` 能起来并打出“没有密钥”的 warn。**整个仓库的 `make lint test` 没有重跑**（只动了 `services/agent` 这一个模块和文档、脚本、清单）。
- **没有验证的**：对真的 DeepSeek、OpenAI 的 API 一次都没有跑过。DeepSeek 的事实是 2026-11-24 从它的文档查的；OpenAI 的一部分是子 Agent 的摘要，没有逐条核对到原文。
- **计划变更**：3d 的计划里加了一项“模型的后端可换”（已勾）；“试跑”那一项不再只等 Claude 的密钥，哪一家的密钥到了都能做。
- **下一步**：
  1. 主人在 `.env` 里放 `DEEPSEEK_API_KEY`（集群里跑再加 `AGENT_PROVIDER=deepseek`）。本机试跑的命令和第一次要看的五件事在设计第 9.3 节。
  2. 试跑的结果写回设计第 9 节；有 400、缓存不命中、报告被反复打回这类问题就地改适配器。
  3. 主人说提交之后提交（`git status` 里的全部改动都是这一件事的）。
  4. 回到 4a。
- **试跑之后（06:40 UTC）补**：
  - 主人把 DeepSeek 的默认模型改成了 `deepseek-flash`（`provider.go`），`.env` 里放了 `DEEPSEEK_API_KEY` 和 `AGENT_PROVIDER=deepseek`。
  - 本机跑了三次（做法和数见设计 9.5）：没有 400，缓存命中约 93%，一次约 0.03 到 0.05 美元、两分钟上下。第二次因为主会话把端口转发带掉了，不算数。
  - 改了的：`llm.ToolCall.Malformed`，循环对“参数不是合法 JSON”的调用不执行、不占报告的打回名额。`make lint`、`make test`（只 `services/agent`）通过。
  - **还没有做的**：集群里部署（`make agent`，要动集群，先登记、先拿同意）；经 Alertmanager 的 webhook 触发；Pod 到 `api.deepseek.com` 通不通。所以计划里“触发方式”“试跑”两项仍然不勾。
  - 试跑时 Agent 对 3c 留下的“`PrometheusErrorSendingAlertsTo...` 只到 pending”给了一个解释（设计 9.5 最后），没有另外核实。

### mysql-main 的内存（2026-11-24 03:10 到 04:05 UTC；这一段最新，新会话先读这里）

原因的分析（不是泄漏，malloc 的堆里约 700 MiB 是释放了没还的）在下一段“4a 设计写完”的“集群上只读看到的”里。

- **主人说的**：“查一下 mysql-main-0 内存为什么涨”，看了结论后“同意，按建议重启主库”。
- **改了的**：`deploy/charts/mysql` 加了一个值 `mysqld.mallocArenaMax`（空着就不设环境变量），只在 `deploy/cluster/mysql/mysql-main.yaml` 里设成 4。渲染结果和线上的 release 对比过：两个订单库没有差别，`mysql-main` 只多了这一个环境变量。
- **做了的**：03:58:13 UTC 只对 `mysql-main` 这一个 release 跑了 `helm upgrade`（和 `middleware.sh mysql` 里同样的参数，没有跑整个脚本，免得碰两个订单库），接着 `durability.sh apply`（主库 1/1，没有变）。**没有用 `make middleware-up`。** Pod 约 15 秒后就绪，在 `k3s-agent-2` 上；`/proc/1/environ` 里有 `MALLOC_ARENA_MAX=4`。重启后常驻内存约 790 MiB（缓冲池还没填满）。
- **重启的影响**（04:04 UTC 核对的）：`mysql_up` 有两个 15 秒的点是 0（约 30 秒）。探针 10 分钟里 582 轮全部成功，没有失败、没有不完整的；gateway 没有 5xx；业务 Pod 没有重启；`Aborted_connects` 是 0。告警：`MySQLDown`、`OrderLandingBreakerOpen` 只到 `pending`；**`MeshEndpointEjected` 响了**（warning，order 到 inventory 的端点 10 分钟里被摘除约 3 次），按规则的 10 分钟窗口约 04:09 自己恢复，**没有等着看**。重启后 6 分钟常驻内存 1564 MiB（缓冲池在回填），连接 16 个。旧的 `ContainerMemoryNearLimit` 随着重启消失了。
- **顺带看到、没有查的**：主库不在的 30 秒里 inventory 的端点被边车摘除，说明它对上游返回的是会被算成“这个服务坏了”的错误（或者超时），而规范要求“自己是好的、依赖坏了”返回 `errx.Degraded`。是超时还是返回码没有看。阶段 4“MySQL 主库宕机”的实验会再遇到，记在这里。
- **顺带核对的连接池**（读代码，没有改）：连 `mysql-main` 的有 inventory、payment（都用 `pkg/mysqlx` 的默认值 50，各 2 个副本，合计最多 200）、orderindex（2 个副本 × 2 个库，池的大小来自它自己的配置，**没有查是多少**）、order 连冷库（2 × 10）、三个常驻核对（2、2、8）、对账的 Job、exporter、备份。`max_connections` 是 400，历史最高 226。order 的 values 里有一条“(副本上限 + 1) × 连接池 ≤ max_connections − 40”的预算，**inventory、payment、orderindex 没有写过这样的预算**，滚动更新或扩副本时合计可能超过 400。
- **没有做的**：
  1. **验证**（主人定了等阶段 4 第一次发压时一起看）：比两件事：连接涨到 200 以上时常驻内存涨多少（上次 15 到 225 个连接 +300 MiB，之后不回落）；p99 和吞吐有没有变差（4 个 arena 的锁）。对照的数在下一段。
  2. inventory、payment、orderindex 的连接池预算。
- **下一步**：回到 4a（下一段），等主人确认设计第 2 节的第 1 到 9 项。第一次发压之后把内存的结果写进这里和 `mysql-main.yaml` 的注释（管用就留着，不管用就去掉这个值、把 limit 提到 3 Gi）。

### 4a 设计写完（2026-11-24 03:20 UTC）

- **做了的**：
  - 核对了 3e 的收尾：PR #19、#20 都已合并，`main` 在 `260269b`，工作区干净。
  - 写了 4a 的设计 `docs/design/4a-chaos-prep.md`：注入分两条路（Chaos Mesh 管外部的，`pkg/fault` 管代码缺陷），加 Istio 的故障注入和脚本；故障代码用构建标签 `faults` 隔离、放在业务包里、不露痕迹；Agent 的 `pprof_capture` 经端口转发连调试端口；场景目录 `chaos/` 和注入脚本（密封答案、到时恢复、总闸、结束后 `recon-check`）；稳态用 k6，要证明“不丢”的用带账本的发压工具。
  - 查了 Chaos Mesh：最新正式版 v2.8.8；k3s 的两个安装参数；**它支不支持 Kubernetes 1.37 没有查到**，装上后要逐类冒烟。还没有登记到 `versions.md`（安装时登记）。
- **集群上只读看到的**（kubeconfig 要先 `source scripts/cluster/cluster.env` 再 `export KUBECONFIG=$KUBECONFIG_OUT`）：
  - 三个节点 Ready，内存已用 52% 到 68%。
  - **`ContainerMemoryNearLimit` 在响**：`mysql-main-0` 常驻内存是 limit（2560 Mi）的 90.4%，从 11 月 23 日 22:44 UTC 起；过去 7 天这条告警只有它响过；四个订单库在 70% 到 75%。**没有动，只读查了原因（主人要求，2026-11-24 04:00 UTC 前后）**：
    - **结论：不是泄漏，是“涨到过的高点不还给系统”。** 匿名内存 2316 MiB 分三块（`/proc/1/smaps` 按映射分的）：缓冲池约 1000；`performance_schema` 约 350（两块大映射，启动时按 `max_connections=400` 分好的）；malloc 的堆约 970。`performance_schema` 记到的活着的分配一共约 1616 MB，扣掉缓冲池和它自己，malloc 的堆里活着的只有约 220。**堆里约 700 MiB 是 MySQL 已经释放、glibc 没有还给系统的。** `mysqld` 用 glibc 的 malloc；堆里有 80 多个 10 到 60 MiB 的映射（每个线程各用各的 arena）。
    - **每次上涨对着什么**（Prometheus，5 分钟一个点）：
      - 11 月 22 日 12:10 UTC，+790：缓冲池一次填满（`bp_data` 242 → 992 MiB）。正常，只有一次。
      - 11 月 23 日 02:30 到 03:05，**+300**：连接从 15 涨到 225，同时在跑的线程最多 206，每秒 6600 条语句（3c 的过载压测）。压测停了之后一点没有回落。
      - 之后两次同样的高峰（08:30、10:40 前后，都是 225 个连接）只涨了 +60、+45。**同样的高峰第二次涨得少得多，这是“高点不还”的特征，泄漏会每次涨一样多。**
      - 空闲时（15 个连接、每秒 1000 条）还有几次 +30 到 +45 的小台阶（22 日 23:35、23 日 22:10、22:45）。22:10 那次对着一次每秒 5.9 万行的扫描，另外两次没有对上是什么，**没有查清**。
    - **没有证实的一步**：没有进进程看 malloc 自己的统计（要 gdb 或 `malloc_info`），“堆里那 700 MiB 是空闲块”是从两边的账相减得出的。
    - **更正**：上一版这里写的“连接 226 个”读错了，那是 `Max_used_connections`（历史最高，11 月 23 日 08:40），现在是 16 个。“再来一两次高峰就 OOM”也说重了：同样大小的高峰只会再涨几十 MiB。真正的风险是**比 225 个连接更大的高峰**：按 +300 MiB 对 210 个新连接估，一个连接约 1.4 MiB，`max_connections` 是 400，连满要再多约 250 MiB，而现在离 limit 只剩约 240 MiB。阶段 4 的故障（重试、连接池重建）正好会造出这种高峰。
    - **另一件事**：不重启的话这条告警会一直响（内存不会自己降下来），等于废掉了。
    - **处理的选项（都要重启主库，要主人同意）**：A. 加环境变量 `MALLOC_ARENA_MAX=4`，重启后重跑一次 3c 的过载压测，看那 +300 变成多少（可能的代价是 200 个线程抢 4 个 arena 的锁，要看 p99）；B. 换 jemalloc（要改镜像）；C. limit 提到 3 Gi（不解决“不还”，只是按 400 个连接把余量留够）；D. 把 `max_connections` 和各服务连接池的总和降到实际需要的数。建议 A 加 D 里“核对连接池总和”这一步，A 没有效果再做 C。
  - 3c 的“放几天看误报”：过去 48 小时里的告警大多是 3c、3e 故意触发的，现在分不出误报，过几天安静的日子再看。`PrometheusErrorSendingAlertsTo...` 两条仍然只到 `pending`。
- **没有做的**：十项没有确认，所以代码、清单、脚本都没有写；ADR 没有写（确认后写）；没有提交。
- **下一步**：
  1. 主人确认设计第 2 节的十项（或改）。
  2. 主人定 `mysql-main-0` 的内存怎么处理（上面的选项；要重启主库）。
  3. 按设计第 4 节的顺序做。第 1 步（装 Chaos Mesh、冒烟）要动集群，先登记到计划文件、先拿同意。第 2 步（`pkg/fault`）不动集群，可以先做。
