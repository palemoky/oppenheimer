# 阶段 1（订单系统）的进度记录

> 从 `docs/PROGRESS.md` 原样搬来的历史记录（2026-12-02 拆出），是阶段 1c、1d 时写的“上次做到哪”和“下一步”。里面的“这一条最新”“新会话先读这里”“下一步”“集群现在”都是当时写的，**已经作废**；当前状态只看 [PROGRESS.md](../PROGRESS.md)。原文里的相对链接是按 `docs/` 写的，从这里点要在前面加 `../`。


## 上次做到哪

1c 分五步（设计文档 [design/1c-sharding.md](design/1c-sharding.md) 第 1 节）：分片、主从、CDC 索引表、跨分片查询与扩容、冷热归档。

**步骤一（分片）已完成**，阶段计划里前两个 checkbox 已勾：

- 布局（ADR-0012）：8 个 slot，`slot = user_id & 7`，`db = slot % 2`，表名带全局 slot 号（`orders_3`），每库一张 `outbox`。只拆 order。
- `pkg/sharding`（主会话写）：纯计算的路由。
- order 服务（Opus 子 Agent）：`mysqlx.MigrateTemplate` 按 slot 渲染迁移，迁移历史压缩成一个文件；store 的事务绑定 slot，跨 slot 返回 `ErrWrongShard`；每库一个中继（`order-0`、`order-1`）；sweeper 逐 slot 扫；落库消息基因不一致当毒消息。`MYSQL_DSNS` 取代 `MYSQL_DSN`（设了旧变量拒绝启动）。
- 脚本、Makefile、`test/load` 的 verify 和 wait-quiet（Sonnet 子 Agent）：建两个库，按 slot 汇总。
- 验证：`make lint test e2e` 通过，`make chaos` 两次 PASS。
- 实现中发现的问题记在设计文档 2.6（CHECK 约束名库级唯一、`payment_results` 主键只在 slot 内唯一、chaos 回收数偏高待复核）。

**Fable 评审（2026-11-13）**：1c 步骤一和 1b 遗留的背压代码没有一致性缺陷。发现并修掉了四个问题，细节在设计文档 1c 的 2.6.1 和 ADR-0011：

- 迁移没有锁（注释说有），也不可重入。`mysqlx` 用 `GET_LOCK` 实现了 goose 的会话锁，order 的建表改成 `IF NOT EXISTS`。
- order 两个连接池合计 100，加上其他服务超过 `max_connections`（151）。新增 `MYSQL_MAX_OPEN_CONNS`，每库默认 25。
- sweeper 没有按 slot 的时限，一个库挂起会拖住另一个库。新增 `SlotTimeout`，默认 10 秒。
- 背压在落库完全停住时周期性重新放行。`Claim` 记心跳，落库超过 `ADMIT_MAX_WAIT` 没有动静时只放进 `ADMIT_MAX_STALE + 1` 个探测订单。`Gate.Claim` 多了一个 `now` 参数。
- 分片布局改为只在 `pkg/sharding` 定义（`OrderSlots`、`OrderDBs`）。

前三项和布局由 Opus 子 Agent 实现，背压由 Opus 子 Agent 实现、Fable 逐行评审。合入后 `make lint test e2e` 通过，`make chaos` 两次 PASS（回收数都是 0）。

**chaos 回收数偏高与分片无关。** 旧日志显示分片前就有过 180 条（order 被杀 6 次）；回收只出现在 order 被杀之后，而且集中在其中一两次击杀上，和击杀次数的相关性弱。order 从启动到监听在分片前后都是冷启动约 1.4 秒、再启动 0.1 到 0.4 秒。推断的原因（没有直接量到）：`kill -9` 不会退出消费组，新实例要等旧成员的会话过期（10 秒）才分到分区，这段时间受理照常进行，而 chaos 把回收宽限期设成了 5 秒。chaos 的负载只有约 10 单/秒，队列到不了探测名额，所以这次的背压修复对它没有影响。chaos 里大量的 `claimed hold outlived twice the payment timeout` 是支付时限设成 5 秒造成的，对账通过。

## 下一步

**1c 步骤三（CDC 加商家索引表）已完成并推送（5 个提交，`400a97e` 到 `4b34bb7`，另有一个修 e2e 的提交）。** 设计在设计文档 1c 第 4 节，决定在 ADR-0014，实现中的发现在 4.13，结果在 4.14。`make lint test e2e` 通过，`make chaos` 两次 PASS。步骤一、二已推送，在 draft PR #6（`phase-1c`）里。

1. 下一步：
   - 步骤四已分 6 个提交推送（`baa80e3` 到 `e2a01c8`，在 draft PR #6 里），CI 的 24 项检查全部通过（2026-11-14）。
   - **CI 偶发失败，根因没有找到**：文档提交 `9a219ff` 的那次运行里，`test (./pkg)` 的 `TestMigrateConcurrentOnEmptyDB` 失败一次，8 个并发迁移中的一个报 `missing zero version migration`（goose 在版本表存在但没有 0 号记录时报这个错）。这次提交只改了文档，前一次运行（`e2a01c8`，代码相同）是通过的；本机带 `-race` 连跑 150 次没有复现。已经排除的：迁移锁的加锁、解锁和锁名（`pkg/mysqlx` 的 `getLockLocker`）读下来没有问题；goose v3.30.0 的 `up` 是先拿锁再建版本表、再读版本。一个没有证实的怀疑：MySQL 的建表会隐式提交，goose 把“建版本表”和“插入 0 号记录”放在一个事务里并带重试，如果插入那一步失败过一次，重试时看到表已存在就直接往下走，读到的是空表。再出现时先看失败的是不是第一个拿到锁的迁移。这关系到多实例同时在空库上启动，不只是测试问题。
   - 步骤四的结果在设计文档 5.11。最后一次 `make lint test e2e` 通过（2026-11-14，扩容之后）。`make chaos` 这次没有跑。
   - 商家索引这一半的造数报告已补（索引追平后量的，设计文档 5.11 的“商家索引”一段）。
   - **1c 步骤五（冷热归档）已完成并推送**（7 个提交，在 draft PR #6 里）。设计在设计文档 1c 第 6 节，决定在 ADR-0016，实现中的发现在 6.13，实测结果在 6.14。推送前 `make lint test e2e` 通过（2026-11-14），`make chaos` 没有跑。
   - 步骤五的要点：冷的定义是终态且订单号里的时间早于 90 天；读路径靠常量 `MinHotAge`（30 天）决定要不要查冷库，一律先热后冷；归档是读热、写冷、读回校验、在订单行锁里重读比对后删热；冷库是 `mysql` 实例上的 `order_archive_db`，压缩表按年分区。
   - **上线顺序是硬约束**：先给所有 order 实例配上 `ARCHIVE_DSN`，再第一次运行归档（设计文档 6.13）。`scripts/run-local.sh` 已经默认带上。
   - 步骤五留下、没有做的（设计文档 6.14 末尾）：
     - 大批量归档后冷库有碎片（多个 slot 并行、主键交错插入），这次手工 `REBUILD PARTITION` 了一遍，没有做进归档任务。
     - `GetOrder` 查冷库没有自己的时限，冷库不可用时没有降级（建议 1d）。
     - 归档任务没有进 `scripts/chaos.sh`；限速和等从库的路径没有自动化测试。
     - 用户列表落到冷库的比例没有量。
     - `load verify` 的第 4 到 15 项只读热库，长期运行的环境里会把已归档的真实订单当成不存在。
     - 面试笔记（`docs/notes/`）仍然没有写，考点已经补进阶段计划。
   - 步骤五推送后 CI 的 24 项检查全部通过（2026-11-14）。
   - 1c 的验收项都已满足。
   - **1d 步骤一（吞吐的欠账）进行中，改动都没有提交。** 设计在 [design/1d-protection.md](design/1d-protection.md) 第 2 节，决定在 ADR-0017（已采纳）。主人确认了：按步骤的顺序做、落库用分区内按 key 并发、商家索引先复用并发消费（达不到 1 万行/秒再做按批写）。
     - 主线已完成：`pkg/kafkax` 的 `Concurrency` 和 `MaxUncommitted`（`inflight.go`、`concurrent_test.go`）；order 的 `fetch` 改成先读占用再读订单行（`fetch_order_test.go`）。order 模块和 kafkax 的测试、lint 通过。
     - 三个子 Agent 的工作已验收合入：order 落库消费者开并发（`SUBMIT_CONCURRENCY`，默认 8）和并发落库测试，产品代码没有发现并发缺陷；orderindex 开并发（`INDEX_CONCURRENCY`，默认 16），测试库上约 7600 到 9000 条/秒见顶，瓶颈是每次提交的刷盘；压测工具的开环模式（`load run -mode open`）、`load poll` 子命令和 `scripts/bench.sh` 的 `BENCH_OPEN`、`BENCH_POLL`。
     - 共享的 `mysql` 实例的 `max_connections` 在 compose 里提到了 400（各服务的池加起来 164，超过默认的 151，服务开着时跑测试会报 1040）。
     - `make lint test e2e` 通过（2026-11-14）。以上改动已提交到本地的 `phase-1d`，**没有推送**。
     - 实测已做完，结果在设计文档 1d 的 2.10。`make chaos` 两次 PASS。要点：落库吞吐随并发度从 316 升到 686 单/秒就平了，`performance_schema` 显示瓶颈是 inventory 预占时 `sku_stock` 热门行的行锁（平均等 48 毫秒）加上每次提交约 7 毫秒；有查询压力时落库是没有时的 75%；商家索引在测试库上 7600 到 9000 行/秒见顶，瓶颈是提交刷盘。
     - 步骤一的前半已推送：draft PR #7（`phase-1d`），CI 的 29 项检查全部通过（2026-11-14，到提交 `9697914`）。
     - **步骤一的延续，进行中，都没有提交**（主人 2026-11-14 的决定）：
       - 商家索引按批写：设计在 1d 设计文档 2.11，ADR-0017 末尾有补充。要做 `kafkax.NewBatchConsumer`（Fable）和 orderindex 的改造（Opus）。
       - MySQL 侧库存扣减改成异步（方案 A：`stock_pending` 增量表加单个应用者合并更新）：设计在 1d 设计文档第 3 节，ADR-0018（已采纳）。主人接受了“MySQL 从阻止超卖变成发现超卖”的代价；方案 B（经 Kafka、order 不再调 Reserve）等 A 做完量过再定。产品代码由 Fable 写，测试铺开派 Opus，脚本和 verify 派 Sonnet（设计文档 3.6）。
       - 现状（2026-11-14）：两项都已实现、验收并实测，已提交并推送到 PR #7。`make lint test e2e` 通过，`make chaos` 两次 PASS（22 项）。
         - 商家索引按批写：测试库上批大小 500 时 4.8 万行/秒（带 `-race`），结果在设计文档 2.11。`INDEX_CONCURRENCY` 换成了 `INDEX_MAX_BATCH`。kafkax 的按批消费在暂时性错误时先整批重试 3 次再退回逐条。
         - 异步扣减：热点行的锁消失，落库吞吐在并发度 8 时从 642 到 789、16 时从 686 到 870；新的瓶颈是提交（每个订单三次，每次约 9 毫秒）。放宽刷盘后停在约 1050 单/秒，剩下的时间不在 MySQL 里，原因没有找到。结果在设计文档 3.9，测试铺开时发现并修掉的两个缺陷（超卖时预热失败、对账失效）在 3.8。
         - `load verify` 现在有 22 项，第 22 项是“库存增量都已应用”；wait-quiet 把 `stock_pending` 为空加进了静止条件。
         - 主人的决定（2026-11-14）：这一批提交并推送到 PR #7；**方案 B 先不做**，等有了埋点（步骤六）或上了集群再判断。步骤一的延续已分 6 个提交推送（`84b58d5` 到 `7b37be2`），PR #7 的 CI 30 项全部通过。
         - **1d 步骤二（网关限流）已实现、验收并实测，已提交并推送到 PR #7。** 设计在设计文档 1d 第 4 节，ADR-0019（已采纳），发现在 4.15、4.16，结果在 4.17。`make lint test e2e` 通过（e2e 18 个），`make chaos` 一次 PASS。
           - `pkg/ratelimit`（Fable）：进程内、Redis（Lua）、`Fallback`。网关的中间件、配置、客户端地址、规范（Opus，Fable 评审）。脚本、`bench.sh` 的 `BENCH_RATELIMIT`、e2e 用例（Sonnet）。
           - 各脚本的限流配置：`make run` 用默认值；e2e 关掉按 IP 的；chaos 和 bench 整体关闭。**从本机压网关而忘了关限流，现象是吞吐上不去或随机 429。**
           - 做限流时发现并修掉两个旧问题（设计文档 4.16）：受理的 `Hold` 被 Redis 客户端重试后不发落库消息、订单凭空消失（1b 起就有，`hold_retry_test.go` 钉住）；`redisx` 的客户端不遵守 ctx 的截止时间（已开 `ContextTimeoutEnabled`）。没改的：分布式锁的加锁脚本被重试时调用方以为没拿到锁。
           - 推送后 CI 失败两项，都已做根因分析并修掉（设计文档 3.10、4.16）：inventory 的应用者把“取到的增量先后不全”误报成超卖（设计漏洞：按 id 加锁扫描不是快照；改成被拒绝时用该 SKU 的全部增量重算，再用快照判断）；`pkg/lock` 的测试租期太短（`redisx` 的超时生效之后续期只有 100 毫秒）。应用者那个机制是推断的，本机没有复现。修复后的一轮 CI 里这两处都通过了，另有一个 kafkax 测试因为辅助函数查位点时遇到 `COORDINATOR_NOT_AVAILABLE` 而失败（测试辅助函数没有重试，不是被测逻辑），已改成重试到时限。
           - 步骤二最终的 CI：提交 `4db959f`，24 项检查全部通过。
         - **1d 步骤三（服务侧保护、超时与重试规范）已实现、验收并实测，改动没有提交。** 设计文档 1d 第 5 节，ADR-0020（已采纳），实测的 Envoy 行为和三个坑在 5.3，发现在 5.13，结果在 5.14。`make lint test e2e` 通过（e2e 18 个，经边车），`make fault` 五个场景全过，`make chaos` 一次 PASS。
           - 主人定的：不用 sentinel-go（停更五年）；服务之间的熔断和并发隔离用 **Envoy v1.40.2 边车，每个服务一个**；保护范围是全部下游调用；客户端断开时 gateway 返回 499。
           - 做了什么：五个边车的配置（`deploy/envoy/`）和 compose、`make envoy-validate`（进了 CI）；`grpcx.WithHopTimeout` 和 `grpcx.SidecarMargin`（进程里的时限 = 边车的路由超时 + 500 毫秒，三个服务各有测试核对）；`pkg/bulkhead`；order 的展示读并发上限（`READ_MAX_CONCURRENCY`，默认每库 16）、冷库上限和 1 秒时限、闸门调用 300 毫秒、从库读 500 毫秒；order 和 payment 的取消与超时映射；gateway 的热点参数限流（`RATE_LIMIT_HOT`、`RATE_LIMIT_HOT_ITEMS`）、499、按跳时限；`kafkax` 退避加抖动；`worker` 的 Guard 时限；`scripts/lib/sidecar.sh`（run-local、chaos、bench、fault 共用，`SIDECAR=off` 直连）；`scripts/fault.sh`（`make fault`）。
           - 实测：inventory 挂住时查库存前 5 次各约 3 秒、之后毫秒级 503，查订单和下单受理不受影响，解除后 5.5 秒恢复；同时 300 个请求时恰好 172 个被并发上限立刻拒绝；边车让受理延迟的 p50 多 0.7 毫秒、p99 多约 15 毫秒，落库吞吐不变。
           - 没做的（设计文档 5.13、5.14）：受理超时后清理和受理乱序留下的占用（要改闸门脚本）；`pkg/grpcx` 的日志拦截器对超时仍记 ERROR；预热被 1 秒封顶是否够用；按错误比例和慢调用比例的熔断（Envoy 单实例下没有）；`make fault` 没进 CI。
           - **本机现在多了五个 Envoy 容器**（`make up` 启动）。`make run`、e2e、chaos、bench 默认经过它们，它们没起来时脚本会提示先 `make up`。管理端口 19901 到 19905。
           - 已提交并推送（PR #7，HEAD `17cd38b`，五个提交），CI 25 项全部通过（新的 `envoy` job 17 秒；e2e 带五个边车 3 分 47 秒，是最长的 job）。第一次运行因私有仓库的 Actions 额度用完没有启动，主人把仓库改为公开后重跑通过。
         - **1d 步骤四（降级预案和优雅启停）已实现、验收并实测，已分 6 个提交推送到 PR #7（`5d30230` 到 `98ca954`），CI 25 项全部通过（2026-11-14；最长的是 e2e 3 分 42 秒，没有明显变慢的 job）。** 设计文档 1d 第 6 节，ADR-0021（已采纳），发现在 6.16，没做的在 6.17，结果在 6.18。`make lint test e2e` 通过（e2e 18 个），`make fault` 14 个场景全过，`make chaos` 一次 PASS（都是 2026-11-14）。
           - 主人定的：闸门的 Redis 不可用时**拒绝下单，不退回数据库扣减**（改了原计划）；开关在进程内、运行中可改；熔断器自己写；落库健康和列表的部分结果都做。
           - 做了什么：`pkg/breaker`、`pkg/degrade`、`pkg/app` 的 `/readyz`、`DRAIN_DELAY` 和第二次信号退出、`redisx.OpenLazy`、`mysqlx.OpenLazy`、`pkg/cache` 的熔断器和读时限、`lock.FailOpen` 的冷却、`errx.Degraded`；order 的闸门熔断器、落库健康（按订单库，受理时拒绝落不了库的订单）、回收任务在闸门恢复后等半个宽限期、从库健康探测、冷库的后台迁移和熔断、用户列表的部分结果（`archive_unavailable`）；order、inventory、payment 消费者对普通错误不设重试上限；inventory、payment 的启动和错误码；gateway 的降级错误映射（503 加 `Retry-After`）、三个开关和管理端口；`scripts/fault.sh` 的场景 F 到 N。
           - **新的约定（已写进 AGENTS.md）**：依赖坏了时返回 `errx.Degraded`（`FAILED_PRECONDITION` 加原因码），不返回 `UNAVAILABLE`，否则调用方的边车会把整个服务摘掉；消费者不设重试上限，handler 里重试无用的错误必须标 `Permanent`。
           - **本机的变化**：gateway 多了管理端口 `127.0.0.1:8089`（`ADMIN_ADDR`），降级开关在上面；其他服务的开关在各自的内部端口（8081 到 8084）的 `/degrade`。新的环境变量：`DEGRADE`（开关初始值，名字写错拒绝启动）、`DRAIN_DELAY`、`ORDER_READ_MAX_LAG`。`make fault` 会暂停本机共享的 Redis 和订单库的从库（结束时恢复，中途失败也会兜底恢复），跑它之前不要有别的东西在用。
           - 没做的见设计文档 6.17、6.18 末尾。要点：闸门脚本出错和 Redis 连不上分不开、payment 的扫描错误，这两种在数据损坏时会永久挡住分区；inventory 进程里的闸门没有熔断器；`Retry-After` 固定 5 秒；“Redis 暂停时还没被认领的订单恢复后落库”和回收任务的等待只有按模块的测试；`make fault` 没进 CI。
           - 一次没有解释的偶发失败：`pkg/cache` 的 `TestConcurrentColdKeyLoadsOnceInProcess` 在整包运行时失败过一次（回源 2 次，耗时 1.15 秒），之后重跑十几轮没有复现；耗时特征像本机容器网络的 1 秒停顿让一次读超时。order 的 `TestSubmitConcurrentWarmUpIsCoalesced` 也失败过一次，当时的输出没有留下，之后没有复现。
           - **1d 步骤五（对账）已实现、验收并实测，已分 4 个提交推送到 PR #7（`c8e8c9c` 到 `b09a74e`）**（2026-11-14）。设计文档 1d 第 7 节，ADR-0022（已采纳），实测结果在 7.12，发现在 7.15，没做的在 7.16。`make lint test e2e` 通过（e2e 18 个），`make chaos` 一次 PASS（`load verify` 和 `recon` 都通过）。
             - 主人定的（7.14）：摘要在数据库里算；节点摘要用行哈希的和，不是教科书式的 H(子节点)；闸门和 MySQL 的库存不纳入，维持 inventory 的 `reconcile`；只有商家索引可以自动修复。
             - 做了什么：`pkg/merkle`（`Digest`、规范编码和对应的 SQL 片段、订单号上的基数树、自上而下的 `Diff`）；新模块 `services/recon`（已进 `go.work`）：五对的投影（`replica`、`index`、`payment`、`stock`、`archive`，在 `internal/recon/pairs.go`）、数据源、比对、复查、报告、索引修复、命令行；`scripts/recon.sh`、`make recon`；`scripts/chaos.sh` 在 `load verify` 之后加跑 `recon -pairs payment,stock`，有差异时判失败。`pkg/merkle`、投影由 Fable 写，引擎由 Opus 写、Fable 评审后改了三处（修复改成按主键删、全量模式的分段、`archive` 改读主库）。
             - 用法：`ORDER_DBS=4 make recon`（默认比 `replica`、`index`、`payment`、`stock`，只读）；`RECON_ARGS="-pairs index -repair"` 修商家索引；归档的前后对比是三步：`RECON_ARGS="-pairs archive -snapshot-out F"`、归档、`RECON_ARGS="-pairs archive -against F"`，都要在归档任务不在跑的时候做。退出码 0 无差异、1 有差异、2 出错。
             - 实测要点（490 万行的 `index`）：无差异时树 4.8 秒、传约 1.7 万个摘要，全量归并 7.8 秒、545 MB；1 行差异多 0.3 秒；9612 行均匀散布的差异打中 95% 的节点，树比归并慢。交叉点取决于差异落在多少个节点里。
             - 推送后的 CI（`b09a74e`）：27 项里 26 项通过，新模块的 `lint (./services/recon)` 30 秒、`test (./services/recon)` 1 分 39 秒。失败的一项是 `envoy`（`make envoy-validate`）：前三个配置 OK，`deploy/envoy/orderindex.yaml` 那一次什么也没输出就失败了。这次推送没有改 `deploy/envoy/`，本机五个配置都通过。**根因没有找到**：原来的写法是 `docker run ... | tail -1 | grep OK`，失败时把校验器的输出丢掉了，日志里没有可看的东西。已把 `envoy-validate` 改成失败时打印 docker 的退出码和完整输出并重新推送；再出现时看那段输出（怀疑是 `docker run` 本身偶发失败，没有证据）。
             - 重新推送后（`1ac7c1c`）CI 27 项全部通过，`envoy` 这次也过了，所以那次失败的原因仍然不知道（最长的是 e2e 3 分 52 秒，其次 `test (./services/order)` 3 分 44 秒）。
             - **增量对账（窗口的下界）已加，已分 2 个提交推送到 PR #7**（2026-11-14，主人提出）：`recon -since 26h` 只比最近 26 小时的订单，和 `-settle` 合成一个窗口；`archive` 不支持。设计文档 7.17，ADR-0022 有补充。`make lint` 和 recon 模块的测试通过；本机 `index` 全量 4.7 秒、`-since 26h` 0.27 秒。改的文件：`services/recon/` 下的 `sql.go`、`source.go`、`rows.go`、`compare.go`、`report.go`、`cmd/recon/main.go` 和测试，`Makefile` 的帮助，三份文档。
             - 这次推送（`4e0f4ca`）的 CI 27 项全部通过（最长的是 `test (./services/order)` 4 分 1 秒和 e2e 4 分；`envoy` 没有再失败）。
             - **1d 步骤六（埋点）已实现、验收并实测，已分 6 个提交推送到 PR #7（`7826840` 到 `493e983`），CI 27 项全部通过**（2026-11-14；最长的是 `test (./services/order)` 4 分 27 秒、e2e 3 分 21 秒、`test (./services/gateway)` 3 分 13 秒，没有明显变慢的 job）。设计文档 1d 第 8 节，ADR-0023（已采纳），发现在 8.15，结果在 8.16，没做的在 8.17。`make lint`、`make test`（55 个包）、`make e2e` 通过，`make chaos` 一次 PASS（杀进程 18 次，`load verify` 和 `recon` 都通过）。
               - 主人定的（8.14，四项都按建议）：本机后端用 `grafana/otel-lgtm`（compose 的 `obs` profile）；`outbox` 加一列 `trace_context` 传递链路；异步一跳以父子为主，延迟关单和按批消费用 link；指标经 OTLP 推。
               - 做了什么：`pkg/otelx`（`Setup`、采样器、建指标和给 span 加属性的小工具）；`logx` 的日志带 `trace_id`、`span_id`；`grpcx`（`otelgrpc`）、`mysqlx`（`otelsql`）、`redisx`（`redisotel`）；`kafkax/telemetry.go`（生产和消费的 span、排队时长、重试和死信的计数）和分到分区的日志；`outbox` 的列加 order 的 `00004`、payment 的 `00003` 迁移（可重跑）；`breaker`、`degrade`、`cache` 的指标；gateway 入口的中间件（没有用 `otelgin`，原因在 8.4）、`X-Trace-Id`、限流和降级的指标；order、inventory、payment、orderindex、cdc 的业务指标和 span 属性；payment 的处理器在出结果处开一条链路（`payment.complete`）；e2e 的 `TestTraceSpansAllServices`（测试进程里起 OTLP 接收端）；`scripts/lib/obs.sh`、`make obs-up`、`make obs-down`。公共库和 payment 的那一处由 Fable 写；gateway、order、inventory 等四个服务派 Opus，order、inventory、payment 的 diff 由 Fable 逐行评审（只加观测，没有改行为）；公共库的测试、本机后端和脚本、e2e 用例派 Sonnet。
               - 实测要点：1% 采样的开销量不出来，全量采样落库吞吐低约 7%；一个订单是三条链路（下单到落库约 70 个 span、发起支付、支付结果），靠 span 上的订单号关联。**3.9 的悬案有了答案**：那 54 毫秒不在 order 进程里（子 span 没覆盖的时间中位数 0.15 毫秒），是“一次落库约 30 次往返乘以本机每次往返的代价”加上偶发的 200 毫秒 TCP 重传造成的长尾（中位数 27 毫秒、平均 55 毫秒）。
               - **新发现、没有查原因**：过载（开环每秒 2000 个请求）时，12 次运行里 5 次出现闸门的 Redis 调用成批超过 300 毫秒、熔断器打开、几百条消息重试，那一轮落库吞吐低 15% 到 25%，订单没有丢。和埋点无关（`always_off` 时也出现）。
               - **本机的变化**：`make obs-up` 启动 `otel-lgtm`（Grafana 在 http://127.0.0.1:3000 ，admin/admin；OTLP 4317/4318；内存上限 1.5 GiB，全量采样压测后到过 1.33 GiB）。它在运行时 `make run`、`bench.sh` 自动导出（`OBS=off` 关闭；`bench.sh` 默认 1% 采样）；e2e 把链路发给测试进程自己的接收端（14317），chaos、fault 不导出。**当前 `otel-lgtm` 容器在运行**，不用时 `make obs-down`。查链路和指标的命令在 8.10 之外另记在这里：Tempo 用 `curl -s -u admin:admin -G localhost:3000/api/datasources/proxy/uid/tempo/api/search --data-urlencode 'q={ resource.service.name = "order" }'`，Prometheus 用同样的前缀换成 `uid/prometheus/api/v1/query`。拆落库时间的脚本没有入库（在会话的临时目录里），压测的原始输出在 `tmp/bench/otel-overhead/`。
               - 新的约定（已写进 AGENTS.md 的“可观测”）：带 ctx 的日志；业务代码不手工建 span；指标的标签只能是有限的枚举；只有服务端故障标 Error；加指标不改行为、不新增查询。
               - 没做的见设计文档 8.17。要点：`sloglint` 没有打开；`order.gate.unclaimed_holds` 和 `inventory.stock_pending.backlog` 两个指标没有做；`make fault` 里指标对不对得上没有抽查；后端长时间不在时的表现没有跑过。
             - **阶段 1 收尾（2026-11-14，分支 `phase-1-wrapup`，从合并后的 `main` 开出）。已分 4 个提交推送（`a829857` 到 `7686015`），draft PR #8，CI 27 项全部通过（最长的是 `test (./services/order)` 4 分 20 秒、e2e 4 分 18 秒、`test (./pkg)` 3 分 14 秒；e2e 比 PR #7 的 3 分 21 秒慢了约 1 分钟，只看了这一次，没有查是波动还是变慢）。** PR #7 已合并进 `main`（合并提交 `d04e118`）。主人要求的四件事：
               - 合并 PR #7：已做。
               - 阶段计划里 1d 的四项旧条目（orderindex 按批写、落库性能、开环模式、1b 遗留的小问题）逐项在代码里核对过，已勾。1c 里有两项没勾的是有意留着的（读模式的定量对比等阶段 3；归档后自动重建分区没做）。
               - 面试笔记：`docs/notes/1c-sharding.md`（824 行）和 `docs/notes/1d-protection.md`（约 800 行，覆盖 104 条考点）由 Sonnet 写、主会话抽查。两份里按通用知识补充的段落都标了“通用知识”，设计文档里没有出处，面试前要对照官方文档核对。写笔记时查出的几处文档问题已改：**AGENTS.md 里边车时限的规则原来写反了**（“两处要一致”，实际是进程里的时限等于边车的数加 500 毫秒）；设计 1c 的 5.7、设计 1d 的 4.6 和 5.7、ADR-0014 里过时的内容加了注。
               - 8.17 里没做的，按收益做了三项：
                 - **过载时闸门调用成批超时，查到原因并修了**（设计文档 1d 的 8.18，ADR-0021 末尾的补充）。两个原因：查询把闸门的 Redis 连接池（原来 32）占满，排队的超时被算成闸门失败；一次约 300 毫秒的停顿让十几个在途调用同时失败，“连续 5 次”一下满足，熔断器打开 5 秒。修复：展示读读闸门占用要先占名额（`READ_GATE_MAX_CONCURRENCY`，默认 16），连接池可配置（`REDIS_POOL_SIZE`，默认 128）；`pkg/breaker` 加可选的 `MinFailureSpan`，闸门的熔断器设 1 秒。修后 6 轮压测熔断器没有再打开，重试从每轮 380 到 750 次降到 0 到 5 次；`make fault` 14 个场景全过。**那个约 300 毫秒的停顿本身来自容器网络还是 order 进程没有查到。**
                 - 两个积压量的指标（`order.gate.unclaimed_holds`、`inventory.stock_pending.backlog`），Opus 写、Fable 逐行评审。后者是全表扫描，见设计 8.17。
                 - `sloglint` 的 `context: scope` 已打开，作用域里有 ctx 的日志调用（约 66 处，九个模块）由 Sonnet 换成了带 ctx 的方法，主会话核对过 diff 里只有方法名和第一个参数的变化，没有加 `nolint`。
               - 一次没有解释的失败：`make e2e` 紧跟在 `make fault` 之后跑失败过一次，之后连跑 5 次通过。失败的输出被过滤掉了，不知道是哪个用例。再出现时把完整输出留下来。
               - 新的环境变量（order）：`REDIS_POOL_SIZE`、`READ_GATE_MAX_CONCURRENCY`。
               - 8.17 里仍然没做的：`make fault` 里抽查指标、后端长时间不在时的表现、压测工具用 `X-Trace-Id`、cdc 发 Kafka 没有 span、orderindex 的 `ListMerchantOrders` 错误映射。
               - 收尾的全部改动之后：`make lint` 各模块 0 issues，`make test` 全部通过，`make e2e` 通过，`make fault` 14 个场景全过（`make fault` 是在加指标和改日志之前跑的）。`make chaos` 这一轮没有跑。`pkg/lock` 的 `TestExperimentNaiveDelDeletesOthersLock` 在整仓库的 `make test` 里失败过一次，单独重跑通过，原因没有看。
               - 2026-11-15 进阶段 2 之前主人定的三件事（都只改了文档，见“计划变更记录”）：链路后端从 SkyWalking 换成 Tempo（ADR-0024）；Agent 的 Kubernetes 只读工具提前到 3d、pprof 工具提前到阶段 4；阶段 6 加 Gemini Decision 的对比实验。
               - 下一步：PR #8 已合并进 `main`（见“当前状态”）。阶段 1 的完成标准都满足了，可以进阶段 2（要先请主人开 Ubuntu 3900X 和 DS218+，装 helm）。
             - 动工前量过的数（本机冷库 482 万行）：行读到客户端 276 MB、7.3 秒；库里按 18.6 小时一个桶聚合 SHA-256 是 3115 个桶、8.5 秒；`CRC32` 5.0 秒；只 `COUNT(*)` 3.1 秒。MySQL 9.7 没有 `MD5()` 函数。
   - 步骤四留下、没有做的（都记在设计文档 5.11 末尾）：
     - 按用户的列表固定读主库，没有分流到从库（要在写路径上按用户再打一份读己之写标记）。
     - 造数的进度表不跟着 slot 走，扩容后不能用原参数续灌。
     - 多个 order 实例滚动切换没有验证（阶段 2）；CI 和 e2e 仍只跑 2 个库。
     - orderindex 消费者改成按批写，挂到了 1d。
     - 支付结果改成无限重试只有 `fence_test.go` 在 handler 层守着（返回可重试的错误），消费者配置本身（`MaxAttempts`）没有测试。
     - 面试笔记仍然没有写，考点已经补进阶段计划。
   - 步骤三留下、没有做的：
     - 把 CDC 和 orderindex 加进 `scripts/chaos.sh` 的击杀名单，并在对账前等索引追上（verify 的第 20 项现在在 chaos 里是跳过的）。“杀掉 CDC 再启动”目前只有 cdc 模块自己的集成测试覆盖。
     - 延迟的指标、告警和源库心跳，挪到阶段 3（见计划变更）。
     - `GET /orders/{id}` 不返回失败原因，多商家订单的 `MIXED_MERCHANTS` 只能从库里看到。
     - 多商家的订单在受理时不拒绝，落库预占时才失败（闸门里没有商家信息）。
     - 1c 的面试笔记（`docs/notes/`）还没有写，考点已经记在阶段计划里。
   - 步骤五（归档）动工前必须先定的两件事，记在设计文档 4.13：DELETE 在压缩的 topic 里怎么表示；行删除后同主键重插，版本从 0 重新开始。
   - 阶段 4 做故障切换时要验证：行版本号的正确性依赖 CDC 的源就是被提升的那个从库（ADR-0014 后果一节）。
2. 步骤一评审的遗留，没有做：
   - inventory 的 `00001_init.sql`（3 条建表）和 payment 的 `00002_outbox.sql`（建表后跟 `ALTER`）中途被杀后不可重入。并发启动已经由迁移锁解决。
   - 背压的第三项检查只管落库完全停住。消费者活着但落不了库（部分分区停住、极慢、认领后写库失败）时，原来的“触发、回收、重新放行”仍会出现，见 ADR-0011 的后果一节，建议 1d 处理。
   - `ListStaleCreating` 没有 `(status, updated_at)` 索引，决定不加：MySQL 没有 `ADD INDEX IF NOT EXISTS`，而 CREATING 的行很少。
   - 消费者没有“加入消费组、分配到分区”的日志，order 启动时也没有迁移耗时的日志，排查恢复耗时只能靠推断。
3. 步骤二（主从与读写分离）的结果见设计文档 3.10，决定见 ADR-0013。遗留：
   - CI 的按模块测试 job 改用 `make up-core`（只起 `mysql`、Redis、Kafka），只有 e2e job 用 `make up` 起主从。加主从后这些 job 各慢了 1 到 3 分钟，这是为了把时间降回去；本机 `make test` 同样只需要 `make up-core`。
   - 已知局限，建议 1d 和熔断降级一起做：从库整体落后时 `gtid` 模式的每次展示读先等满 100 毫秒再读主库；从库一直挂起时 sweeper 每轮约 1 分钟。
   - 定量的读模式对比挪到阶段 3（见计划变更）。

1b 步骤三遗留、仍未处理的两点（记在这里不丢）：

- `closed` 结局在正常时限下几乎不出现，CI 覆盖不到“支付对关单”的竞争，要稳定覆盖需要单独写一个用例。
- 支付时限从受理时刻起算，落库排队会挤占支付窗口。背压把排队限制在约 25 秒以内，影响变小了，但没有消除。

挂到后续阶段的（已写进对应计划）：落库串行与轮询拖垮落库、压测工具开环模式、几个小问题（1d）；集群上重测吞吐、Kafka 静态成员（阶段 2）。
