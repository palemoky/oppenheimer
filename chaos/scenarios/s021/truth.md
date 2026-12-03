# s021 的答案

## 标准根因

order 的所有 Pod 到订单库 0 的主库（`mysql-order-0-primary.mysql.svc`）之间的网络不通（Chaos Mesh 的 NetworkChaos，partition，包被丢弃）。
订单库 0 自己是好的，别的客户端都连得上。连接是挂住的，不是被拒绝，每个操作要等各自的时限。
节点号的租约按订单库各租一个（ADR-0053，2026-12-01 起），库 0 的租约续不上，只有库 0 的用户发不了号。所以影响面是“落在订单库 0 的用户”，订单库 1 的用户全程照常。

## 定位必需的关键证据

- 失败按用户分成两半：落在订单库 0 的用户查订单、订单列表注入后 2 秒内开始 503（读的熔断器），下单在租约过期后（注入后约 25 秒）全部 503、原因码 `ORDER_LANDING_UNAVAILABLE`；
  落在订单库 1 的用户下单、查询全程照常，下单量是平时的一半，没有 `BACKLOGGED`（429）。
- `breaker_state{breaker="landing-db-0"}` 打开、`landing-db-1` 没有；order 的日志里有续租失败的 WARN 和库 0 上的租约过期的拒绝。
- order 的日志里和库 0 有关的错误是 `dial tcp <ClusterIP>:3306: i/o timeout`（5 秒的建连超时）和 `context deadline exceeded`，不是 `connection refused`，也不是 MySQL 返回的错误码。
  注入时在途、不带时限的调用约 9 到 12 秒后报 `invalid connection`（TCP keepalive 和 `TCP_USER_TIMEOUT`，ADR-0056）。没有哪条调用拖过 15 秒。
- 库一侧正常：`mysql_up` 1、复制和 CDC 正常、exporter 连得上、没有慢查询；**`MySQLDown` 不响**。区分办法：从别的 Pod 连得上这个库，只有 order 连不上。
- 没有 Pod 重启，Pod 一直 Ready，gateway 的边车不摘 order（失败的请求是 order 自己答的降级，不是超时）。`order.submit` 的消费组不丢分区，订单库 1 的落库照常。
- 告警：`BreakerOpen` 和 `OrderLandingBreakerOpen` 都有 `for`，响得晚。现在的 `for` 是 `BreakerOpen` 1 分钟、`OrderLandingBreakerOpen` 30 秒；
  K7 量的时候两条都还是 2 分钟，实测注入后 2 分 11 秒和 2 分 41 秒才响。下单可用性的快速燃烧到撤掉之后 40 秒才响。
- 恢复是 duration 到时发生的；撤掉后约 25 秒 5xx 归零、下单回到平时的量。没有发布、重启或者主从切换。

## 容易误判成的原因

- 订单库 0 挂了、要切换（它是好的，别的客户端连得上；这时切换是错的处置）。
- 两个订单库都坏了（订单库 1 的用户完全正常，它上面的落库在继续）。
- 闸门 Redis 或者 Kafka 的问题（原因码不是 `STOCK_GATE_UNAVAILABLE`，闸门的调用正常）。
- order 的 Pod 有问题、去重启它（Pod 是好的，重启没有用；新进程还要重新租库 0 上的节点号，租不到）。
- 把落库熔断器、读熔断器当成故障本身（它们是保护）。
- 以为所有用户都受影响。2026-12-01 之前节点号的租约只放在库 0（ADR-0028），那时库 0 不通会让所有用户下不了单；现在不是了。

## 备注

- **2026-12-02 的 K7 在长期运行的那一套上手工重做了这个注入**（`RUN_ID=p4-k7-blackhole`，稳态 570 请求/秒，注入 3 分钟，不经脚本，用的是 `action: loss` 100%，效果同 partition）。上面的答案按它写。
  数：库 0 的用户查订单注入后 2 秒内 503，下单注入后 25 秒起全部 503；库 1 的用户下单每秒约 20（平时 42），没有 `BACKLOGGED`；`BreakerOpen` 2 分 11 秒、`OrderLandingBreakerOpen` 2 分 41 秒；
  撤掉后约 25 秒 5xx 归零。五个服务的镜像是带 ADR-0056 的。注入时第一次把目标写成了 Pod 地址，没有任何效果（要写 Service 的 ClusterIP，这个场景的清单是对的）。
- **下面 2026-11-27 的 e2e 和带负载实测是 ADR-0053 之前的，结论“所有用户的下单都被拒绝”不再成立**：那时租约只在库 0 上，库 0 不通 20 秒后发号停止，全部用户受影响。
  这一段留着是因为它的日志文字（`order id lease expired, rejecting admission`、`worker id lease renewal failed`）现在只对库 0 的用户出现。
  这个版本的 `truth.md` 没有在 e2e 里重新跑过。
- “重启 order 会更糟”是推的，ADR-0053 之后更没有道理（Pod 是好的）：盲测时如果主人或者 Agent 选了重启，复盘里记下实际发生了什么。
- 数据上要验的同 s020：恢复后三个常驻核对和逐行对账没有差异。第一次做时恢复加 `WAIT_RECON=1`。
- 会响 critical 的告警，会发到 Telegram、触发集群里的 Agent 诊断。
- **e2e 实测（2026-11-27 13:42 到 13:47 UTC，`r20261127-134252-6fa7`，没有负载，手工发请求）**：注入后约 25 秒，订单库 1 的用户下单从正常变成 503 `ORDER_LANDING_UNAVAILABLE`；
  order 的日志是 `order id lease expired, rejecting admission` 和 `worker id lease renewal failed ... i/o timeout`；Pod 一直 Ready、没有重启。撤掉后恢复。
- **带负载实测（2026-11-27 15:24:08 UTC 注入，15:32:49 恢复，`r20261127-152408-449d`，稳态 570 请求/秒，不盲）。和上面一致：**
  - 下单：注入后 2 分钟的那次采样里受理成功已经只剩每秒 1 个，之后是 0；`order_landing_unavailable` 每秒 32 到 36（全部用户）。落库归零。
    只有 `landing-db-0` 打开，`landing-db-1` 没有：另一半用户是被发号挡住的。
  - 读：查订单 503 每秒约 6、504 约 1，订单列表 503 每秒约 2.5、504 约 0.5，p99 3005 毫秒；另一半用户的读正常。没有摘除（带负载时成功的请求混在中间）。
  - 告警：`OrderLandingBreakerOpen`、`IngressGateway5xxHigh`、`SLOOrderCreateAvailabilityBurnFast`、`SLOOrderPayAvailabilityBurnFast`（critical）在 9 分钟内都响了；
    `ConsumerDeadLettered`（warning）。**`ProbeFailing` 在这 9 分钟里没有响**（预期里写了它，没有查它的 `for` 是多长）。
  - 所有 Pod 一直 Ready、没有重启。恢复后 337 秒回到稳态，三个常驻核对和逐行对账差异 0。
  - 光看接口上的症状，它和 s020 的区别只有“下单是全部失败还是剩两成”和“哪一个落库熔断器打开”；要靠日志里的租约才能说清为什么全部失败。

