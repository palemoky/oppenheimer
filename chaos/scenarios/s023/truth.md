# s023 的答案

## 标准根因

订单库 1 的主库上，`orders_1` 这张表的元数据锁被堵住了。两个 root 会话（脚本造的）：
一个在没有提交的事务里读过 `orders_1`，一直占着共享的元数据锁；另一个随后对这张表要排他的元数据锁（`LOCK TABLES orders_1 WRITE`，对应线上最常见的情形：对一张有长事务的表做 DDL），拿不到，在排队。
排他的请求排在队里时，后面所有对这张表的读写都排在它后面。slot 1 的用户（`orders_1`）的每一条语句都挂在 `Waiting for table metadata lock`。

## 定位必需的关键证据

- 订单库 1 主库的 `processlist` 里大量 order 的语句状态是 `Waiting for table metadata lock`，全是 `orders_1` 上的；最早开始等的是那条 `LOCK TABLES orders_1 WRITE`。
- `sys.schema_table_lock_waits`（或者 `performance_schema.metadata_locks`）指出：排队的排他请求被一个持有 `SHARED_READ` 的会话挡着，那个会话在 `SELECT SLEEP(...)`、事务一直开着（`information_schema.innodb_trx`）。
- 只有 `orders_1` 受影响：同一个库的 `orders_3`、`orders_5`、`orders_7` 和订单库 0 起初是正常的。失败的用户集中在一个 slot（八分之一）。
- 库本身是好的：`mysql_up` 1、复制正常、CPU 不高、没有慢查询（语句根本没有开始执行）。
- 连接数一直涨：order 的请求到时限后放弃，库里的线程还挂着，占着连接。涨到 `max_connections`（200）之后新的连接被拒绝（1040），这时订单库 1 的其他 slot 也开始失败。
- 根治是结束占着共享锁的那个事务（不是 KILL 那些挂住的业务语句，也不是只 KILL 排队的那个：只 KILL 排队的，业务语句会恢复，但长事务还在，下一个 DDL 再来一遍）。

## 容易误判成的原因

- 订单库 1 挂了、要主从切换（库是好的；切换会把 CDC 的源也换掉）。
- 行锁等待、死锁（`data_lock_waits` 是空的，等的是表的元数据锁，不是行锁）。
- 慢查询、缺索引（语句没有在执行）。
- order 的连接池配小了、`max_connections` 配小了（都是被挂住的语句占满的，是结果）。
- 网络分区（和 s020 的样子很像：一部分用户失败、库自己正常；区别是这里连接是通的，语句在库里排队，`processlist` 一看就知道）。

## 备注

- **全部是按代码和 MySQL 的行为推的，没有在集群上跑过。** 本机 compose 上验过：另一个会话对 `orders_1` 的查询挂在元数据锁上、`orders_3` 不受影响、撤销之后放行。
- 用 `LOCK TABLES ... WRITE` 而不是真的 `ALTER TABLE`：两者排队时的表现一样，但前者拿到锁也不改任何东西；真的 DDL 一旦执行会经过复制和 CDC。脚本还让排队的那个比长事务早 15 秒超时，它永远拿不到锁。
- **没有把握的**：挂住的语句被客户端放弃之后，库里的线程会不会一直留着（留着的话连接数会顶到 200，影响从一个 slot 扩大到整个订单库 1）；
  落库的消费者里 slot 1 的消息无限重试会不会像 s020 那样拖住别的用户的落库（多半会：是同一个机制）。e2e 里先看前一件，带负载时看后一件。
- 订单库 1 不带节点号的租约，发号不受影响。
- 会响哪些告警没有把握：按 s020 的经验，`SLOOrderCreateAvailabilityBurnFast`、`IngressGateway5xxHigh` 一类的 critical 可能响；连接数顶到上限的话 `MySQLConnectionsHigh` 响，exporter 连不上的话 `MySQLDown` 也会响（那是误导）。
- **e2e 实测（2026-11-28，手工请求）**：只有 slot 1 的用户受影响，列表等满 3 秒后 503；同一个库里别的 slot 和另一个库正常。**被客户端放弃的语句留在库里**：约 30 次请求后 `Waiting for table metadata lock` 的线程 23 个，连接数 26 → 34，只涨不落。上面“没有把握的”前一件成立：带负载时连接数会顶到 200，影响扩大到整个订单库 1。恢复后挂住的线程立刻清掉。下单这一侧在 e2e 里没有验到（探测脚本写错了）。ADR-0043 上线后，这张表上的查询会变成 800 毫秒后的 503 `ORDER_SHARD_UNAVAILABLE`（库里留下线程这件事不变）。
- **带负载实测（2026-11-28，`r20261128-181248-29ab`，9 分钟；这时 ADR-0043 已经上线）**：最重。**订单库 1 的连接数顶到了上限**（延迟关单的日志里是 1040，`MySQLDown` 4 分钟响：exporter 连不上），所以受影响的不是一张表而是整个订单库 1：上面“没有把握的”两件都成立。
  读：`order-db-1-read` 熔断器打开，库 1 的查订单、订单列表全部是 503 `ORDER_SHARD_UNAVAILABLE`（每秒约 60）；库 0 的正常；**order 没有被摘除**。
  写：`landing-db-1` 熔断器打开，库 1 的用户下单 503 `ORDER_LANDING_UNAVAILABLE`（每秒 16）；库 0 的用户也被拖住（受理 7 到 8、背压拒绝 9 到 11、落库只有 2 到 4，应当有 16）：和 `s020` 是同一个队头阻塞。`order.order-submit` 的积压 1305 → 4177。
  告警：`ConsumerDeadLettered` 2 分钟内（延迟关单的消息重试 10 次后进死信，按设计由 sweeper 兜底，是噪声也是线索）；`MySQLDown`、`BreakerOpen`、`OrderLandingBreakerOpen` 4 分钟；`IngressGateway5xxHigh`、`SLOOrderCreateAvailabilityBurnFast`、`SLOOrderPayAvailabilityBurnFast` 6 分半；`CDCLagging` 9 分钟。
  恢复（`WAIT_RECON=1`）306 秒回稳态，连接数回到 30，常驻核对和逐行对账都无差异。标了 `blind: yes`。
- **ADR-0044 上线之后带负载重跑（2026-11-29，`r20261129-164813-8981`，16:48 到 16:58 UTC）**：订单库 0 的用户不再受牵连：受理和落库都是每秒 23 到 25，没有 `stale` 的 429；`order.submit` 只有订单库 1 的两个分区（1、3）停住。
  **所以“好库的落库也几乎停了”不再是这个场景的证据**；订单库 1 一侧的证据和告警不变。恢复 306 秒，常驻核对和逐行对账差异 0。
- **`app` 账号有了连接上限之后带负载重跑（2026-11-30，`r20261130-034248-9f62`，03:42:48 到 03:52:48 UTC；ADR-0045，支付结果和延迟关单也按库分区了）**：
  连接数停在 184（`app` 的 180），新连接报的是 **1226**（不是 1040，也不是 1203）；`mysql_up` 一直是 1，**`MySQLDown` 不再响，换成 `MySQLConnectionsHigh`**（325 秒）。上面“连接数涨到 `max_connections`（200）、1040”的证据要按这个读。
  订单库 0 的支付结果和关单不受牵连。但这一次 order 不认 1226，库 1 上的查询成了 `INTERNAL`，gateway 把 order 摘除了（`MeshEndpointEjected` 78 秒），库 0 的受理掉到每秒 2 到 13，`ProbeFailing`（critical，384 秒）响了：这是当时代码的缺陷，已经改了（`isServerRefusal` 加 1226），**改了之后没有重跑**，所以 `expected_alerts` 里没有写 `ProbeFailing`，`MeshEndpointEjected` 修了之后多半也不响，下次重跑时核对。
  其余告警的时刻：`ConsumerDeadLettered` 48 秒，`OrderLandingBreakerOpen` 142 秒，下单和支付的快速燃烧 203、223 秒，`IngressGateway5xxHigh` 348 秒，`CDCLagging` 408 秒。恢复 901 秒（2026-11-30 查了：这 901 秒等的是 `ConsumerDeadLettered`，不是系统恢复慢，见下面“恢复时间怎么读”），常驻核对和逐行对账差异 0。
- **order 认了 1226 之后带负载重跑（2026-11-30，`r20261130-051936-2725`，05:19:36 到 05:29:36 UTC，order 在 `d41d053-p4`）**：库 1 上的查询回到 503 `ORDER_SHARD_UNAVAILABLE`（日志里没有 `INTERNAL`），**order 没有被摘除，`MeshEndpointEjected`、`ProbeFailing` 都没有响**；订单库 0 的受理和落库每秒 17 到 19（注入前约 17），支付结果、关单照常。连接数仍停在 184、错误是 1226、`MySQLDown` 不响。
  告警：`ConsumerDeadLettered` 60 秒，`BreakerOpen`、`OrderLandingBreakerOpen` 154 秒，下单和支付的快速燃烧 245、265 秒，`MySQLConnectionsHigh` 337 秒，`IngressGateway5xxHigh` 360 秒，`CDCLagging` 390 秒。恢复 901 秒（同上），常驻核对和逐行对账差异 0。`expected_alerts` 按这一次的写。
- **恢复时间怎么读（2026-11-30 查运行目录的 `private.log`）**：11-30 两次的“901 秒”和 11-29 的“306 秒”量的不是同一件事。
  11-29 那次 `ContainerMemoryNearLimit` 一直在响，恢复带着 `CHAOS_STEADY_SKIP=alerts`，稳态检查只看流量、探针和五条 SLO，第 5 次检查通过（306 秒）。
  11-30 订单库重启之后不再跳过告警这一项。两次都是第 5 次检查起五条 SLO、探针、流量全部通过（日志里没有时刻，按 24 次检查均匀分布在 180 到 901 秒之间估，约 305 秒，和 11-29 一样），之后 19 次检查只剩一条 `ConsumerDeadLettered`（warning）。
  它的表达式是 `increase(...[15m]) > 0`：库 1 的延迟关单重试 10 次后进死信，一直产生到撤掉故障的那一刻，所以告警要到恢复后整 15 分钟才消，正好是 900 秒。**系统恢复用了约 5 分钟，三次一样。**
  当时 `CHAOS_RECOVER_WAIT` 默认也是 900，两次都是压着线过的（再晚一轮规则求值就会记成 `never`）；默认值改成了 1200。
