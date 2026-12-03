# 复盘：s014，orderindex 并行解码 goroutine 里未恢复的 panic（毒消息）

- 日期：2026-11-26（14:10 到 14:35 UTC 这段时间里做的，做了两轮）
- 实验编号：s014（开关 `f07`）
- 是否盲测：否（主会话试跑，没有盲测）
- 实验清单：`chaos/scenarios/s014/`

## 假设（注入前填写）

材料里没有注入前单独写下的假设，下面是 `scenario.yaml` 和 `truth.md` 里按设计推的预期。

- 预期系统表现：开关打开后 1 秒内每个 orderindex 副本就遇到第一条 CLOSED 订单的变更，进程以退出码 2 退出；重启后从同一个位点再拉到同一条，再崩，Pod 进入 `CrashLoopBackOff`。商家订单列表（`ListMerchantOrders`，在同一个进程里）全部失败，下单、支付、查库存、查用户订单不受影响。
- 预期响起的告警：`ConsumerNotConsuming`（约 20 分钟后）、`DerivedDataLagging`、`IngressGateway5xxHigh`（约 5 分钟后）。`ConsumerBlocked` 不会响，因为每次重启都从 0 算。
- 预期恢复方式与时间：去掉 `STARTUP_OVERRIDES_FILE` 指的文件里的 `f07`，再滚动重启 orderindex；积压按设计推几分钟内追完，没有量过。

## 稳态

没有量。材料里只记了“一段 8 分钟的压测跑着”，e2e 里 `PAYMENT_TIMEOUT` 是 5 秒，所以 CLOSED 的变更很多。基线（开关全关）一轮压测加对账、verify 全过。

## 时间线

环境是 `oppenheimer-e2e`，`GO_TAGS=faults` 的构建，只有“20 秒内”“一分半钟里”这样的相对时间，没有逐条的时刻。

| 时间 | 事件 |
|---|---|
| 14:10 到 14:35 UTC 之间 | 压测跑着（8 分钟）；写 Secret，等 120 秒，开开关（注入故障） |
| 开关打开后 20 秒内 | 两个副本都崩了，重启后接着崩 |
| 一分半钟里 | 重启了 3 次，`CrashLoopBackOff`，退出码 2 |
| 第一条告警 | 没有。e2e 里规则不对着它，没有告警 |
| 开始排查、定位根因 | 没有排查过程，见下 |
| 止血、完全恢复 | 恢复：Secret 被删、滚动重启出两个新副本、正常。没有记恢复用了多久 |

## 现象

- orderindex 两个副本反复重启，`CrashLoopBackOff`，上一次退出码是 2。
- `kubectl logs --previous` 里是答案文件写的那个 panic 和调用栈（`rowDirect` 在 `decodeChanges` 起的 goroutine 里）。
- 没有告警响。
- 压测跑完后对商家索引：20889 行两边一致，差异 0（位点没有提交过的那些变更重放了）。

## 排查过程

没有排查过程（试跑时主会话知道答案）；定位要看的证据见“评测用标注”。

## 根因

orderindex 的 CDC 消费者把一批变更按 64 条一块分给几个 goroutine 并行解码（`sync.WaitGroup.Go`）。快速路径 `rowDirect` 假设 `status >= PAID` 的订单都付过款、带着 `paid_at`，对它做了不带 `, ok` 的类型断言。CANCELLED（4）、CLOSED（5）的数值也大于 PAID（3），但没付款、`paid_at` 是 NULL。一张超时关单的订单的变更一到，在 nil 接口上断言，panic。

`pkg/kafkax` 在 handler 外面有 recover，但只管同一个 goroutine，接不到 handler 自己起的 goroutine，进程退出。那一批的位点没提交，重启后拉到同一条再崩。

## 处置

- 止血：Secret 被删，滚动重启 orderindex，两个新副本正常。
- 根治：材料里没有。这是注入的故障（开关 `f07`），没有修代码的记录。

## 影响

- 压测的请求有失败（材料里没有数）。
- 数据一致性：压测跑完后商家索引 20889 行两边一致，差异 0。
- 没有告警响。

## 假设与实际的差距

- 崩溃的速度和退出码对得上设计：20 秒内两个副本都崩，重启后接着崩，退出码 2，调用栈对得上。
- `truth.md` 里“触发多快”原来是按设计推的，这里算量到了一部分（20 秒内、一分半钟 3 次重启）；每秒几十条 CLOSED 变更的数没有量。
- 告警：`truth.md` 预期 `ConsumerNotConsuming`、`DerivedDataLagging`、`IngressGateway5xxHigh`，e2e 里规则不对着它，一个都没响。这三条在真实集群（oppenheimer 命名空间）上会不会按预期时间响没有验。
- 重启后开关还在是靠“重启后还在崩”推出来的；没有另外去读重启后的 `/fault`。
- 试出一个脚本误报：崩溃循环里的 Pod 关不了开关，脚本把它算成“恢复失败”，退出码 1，提示跑总闸。已改成 `persist` 的场景里关不掉只记一笔。第二轮（同一天）重做注入和恢复，没有再误报，状态是 `undo_ok: yes`。

## 改进项

| 改进项 | 类型（告警 / runbook / 代码 / 架构） | 状态 |
|---|---|---|
| 脚本：`persist` 的场景里崩溃循环中的 Pod 关不了开关，不再算恢复失败，只记一笔 | 代码 | 已做，第二轮验过 |
| 走文件的开关没有 ttl，不跑 `recover` 就一直在（总闸会删 Secret） | 代码 | 没做，`NOTES.md` 记为已知问题 |

## 评测用标注（供阶段 6 的诊断 Agent 使用）

- 标准根因（一句话）：orderindex 的 CDC 消费者在自己起的并行解码 goroutine 里，对 CLOSED/CANCELLED 订单（`status > PAID` 但 `paid_at` 为 NULL）的 `paid_at` 做了不带 `, ok` 的类型断言而 panic；`kafkax` 的 recover 接不到别的 goroutine，进程退出，位点没提交，重启后同一条消息再崩，成了毒消息。
- 定位根因必需的关键证据：
  - orderindex 两个副本重启次数一直涨，`CrashLoopBackOff` / `Error` 之间转，上一次退出码是 2（未恢复的 panic），不是 137。
  - `kubectl logs --previous` 末尾不是 JSON，是 Go 运行时输出：`panic: interface conversion: interface is nil, not *cdcv1.Value_Str`，出错 goroutine 的栈是 `indexer.rowDirect` ← `indexer.decodeChangeWith` ← `indexer.decodeChanges.func1`，下面是 `created by ... indexer.decodeChanges`。
  - 日志里没有 kafkax 的 `kafka batch handler panicked` / `kafka handler panicked`，说明 panic 逃出了 recover 的范围。
  - 消费组 `orderindex.cdc-orders` 已提交位点不动、积压涨（`kafka_consumergroup_lag`），CDC 自己正常（没有 `CDCLagging`）。
  - 停住的位点上的消息是 `status=5`、`paid_at` 为 NULL、`merchant_id` 有值的 UPDATE（或归档产生的 DELETE）；待支付和已支付的变更都能正常解码。
- 容易误判成的其他原因：OOM 或资源不够（退出码是 2 不是 137）；存活探针太严（事件里是容器自己退出，不是 `Liveness probe failed` 后 Killing）；依赖不可用（依赖坏时是原地重试、进程活着，ADR-0021）；CDC 发了坏消息或表结构被改（消息合法，表结构不符报的是 `ErrSchema`，进程不会退出）；发版或配置变更（镜像和配置没变，关开关后同一份镜像就好）；网格的问题（gateway 的 503 是因为 orderindex 的 Pod 不在、没有可用端点）。
- 其他：pprof 没有用，进程活不过几秒，证据在上一个容器的 stderr；只经管理端口开开关的话，每个副本崩一次开关就复位，自己好了，所以这个场景要走 `STARTUP_OVERRIDES_FILE`。
