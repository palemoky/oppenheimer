# 故障速查：从现象出发

阶段 4 的验收项（[计划](../plan/phase-4-chaos.md)“验收标准”）：现象 → 可能原因 → 验证方法。

- **和别的 runbook 的分工**：这个目录里别的文件是按告警写的（告警响了，照着做）。这一份是反过来查的：手里只有现象（一个错误码、一条日志、几条不相干的告警一起响），不知道该翻哪一份。每一行最后给出处，细节在出处里，这里不重复。
- **内容从哪来**：只收**实际做过、主人知道内容的实验**里量到的东西：B5 第三档（T1 到 T6）、B6（K1 到 K9）和之后的验证（V1 到 V8），都在计划文件里按编号能搜到。**盲测池里的场景（`chaos/scenarios/`）一条都没有用**，这份文件盲测前可以读。
- **没有的**：计划清单里留给盲测的 24 类（Go 运行时的泄漏、死锁、锁竞争，MySQL 的慢查询和锁，Redis 的大 key、热 key，Kafka 的重平衡等）这里还是空的，见最后一节。盲测复盘之后补。
- 写着“推断”“没查”的是当时就没有证实的，照抄了，不要当结论用。数字是 mixed 570 请求/秒这一档下量的。

命令里的 `promql` 是 `scripts/cluster/monitoring.sh promql '<查询>'`，`alerts` 是 `scripts/cluster/monitoring.sh alerts`；手敲 `kubectl` 先 `export KUBECONFIG=$HOME/.kube/oppenheimer.yaml`。服务的日志超过几分钟的去 Loki 查（`{service_name="order"}`），`kubectl logs` 只留得住最近几分钟（order 每个请求一行）。

## 1. 先看的四样

1. `alerts`：**几条一起响时先数“是哪几类”**，再看第 3 节的组合表。没有一条告警会直接说“节点之间不通”“时钟偏了”“节点内存被吃光”。
2. `kubectl get nodes` 和 `kubectl get pods -A -o wide | grep -v Running`：有没有 NotReady、Pending、CrashLoopBackOff、落在 `k3s-server` 上的入口 Envoy。
3. 最近改过什么（[README](README.md) 总则）。
4. **数失败用原始计数或 k6 的账本，不要只信 `rate`/`increase`**：见第 7 节第一行。

## 2. 按错误码查

入口答的 5xx、429 都带原因码。先按原因码分，再看是全部用户还是一部分用户。

| 现象 | 可能原因 | 怎么验证 | 出处 |
|---|---|---|---|
| 下单 503 `STOCK_GATE_UNAVAILABLE`，**成簇、一两秒到十几秒**，查询正常 | 闸门 Redis 换主（Sentinel 6 到 9 秒，用户看到约 10 到 17 秒）；或者主库写盘卡了几百毫秒（AOF 重写收尾） | order 日志有没有 `hold outcome unknown`、`abandon hold failed, left for reaper`；`redis-cli -p 26379 sentinel master` 看主库换没换；主库日志里 AOF 重写 “terminated with success” 到 “finished successfully” 隔了多久 | T2、K6a；计划里“闸门 Redis 的停顿和 order 的 300 毫秒时限” |
| 下单 503 `STOCK_GATE_UNAVAILABLE`，**持续、全部下单**，查询正常 | ①闸门两个数据节点都够不着（Sentinel 没有可提升的，不切）；②闸门内存写满（`noeviction`） | ①`RedisDown`、`BreakerOpen`；②`OrderGateMemoryFull`（约 35 秒响），Redis 答 `OOM command not allowed when used memory > 'maxmemory'`，inventory 日志 `stock gate unavailable: stockgate: settle hold`。**写满不会自己好**：结清是会写的 Lua 脚本，也被拒，必须从外面腾内存 | T3 的 3b、T4；[redis-gate-memory.md](redis-gate-memory.md)、[order-gate-memory.md](order-gate-memory.md) |
| 下单 503 `ORDER_LANDING_UNAVAILABLE`，同时查订单 503 `ORDER_SHARD_UNAVAILABLE`，**只有一半用户** | 一个订单库的主库不在或者够不着（另一个库的用户照常，受理正好掉一半） | `OrderLandingBreakerOpen`（现在 `for` 30 秒）、`MySQLDown`（2 分半）。**`MySQLDown` 不响不代表库是好的**：库好、只是某个服务到它的路不通时 exporter 连得上（K7）；Pod 十几秒重启回来也够不着 2 分钟（T5 4a）。order 日志看 `dial ... i/o timeout`（连不上）还是 `context deadline exceeded`（连上了、语句等到时限） | T5、K7、K5；[mysql-down.md](mysql-down.md)、[breaker.md](breaker.md) |
| 下单 503 `ORDER_LANDING_UNAVAILABLE`，**只有一个 order 副本、两个库的用户都有** | 这个副本发不了号：墙上时钟往回拨（回拨多久停多久），或者时钟往前跳超过了节点号租约的上界（最多 10 秒，到下一次续租） | 这个副本的日志 `idgen: clock moved backwards`；它的日志和链路时间戳整体偏；`OtelCollectorExportFailing` 莫名其妙响（推断：偏的时间戳被后端拒收）。**没有一条告警指向时钟** | K2；[node-clock.md](node-clock.md) |
| 下单 503 `ORDER_QUEUE_UNAVAILABLE`，一次二三十个，**在 broker 重启回来之后几分钟** | 控制器的首选 leader 选举一次挪回 31 个分区，新 leader 单线程逐个接手，排在后面的分区两三秒没有 leader，卡在发布的 3 秒时限两边。**已知行为，主人定了不处理** | Kafka 控制器日志 `electPreferred generated 31 records` 的时刻对 order 日志 `publish order submission failed ... context canceled` 的时刻；Tempo 里 order 的发布 span 超过 300 毫秒的 | K6b、V4 |
| 下单 429 `BACKLOGGED`，受理掉下去，**库都是好的** | 落库停住了，闸门里没落库的占用到了上限。落库为什么停见第 4 节 | `promql 'max by (topic, partition) (kafkax_consumer_oldest_pending_age_seconds)'` 看 `order.submit` 哪个分区在涨；`order_gate_unclaimed_holds` | K5、K8；[order-backlog.md](order-backlog.md) |
| 大量 429，**刚好放过去每秒 200**，发生在只剩一个 gateway 副本时 | gateway 按客户端地址的限流是每个副本本地的桶（每秒 200），压测只有一个源地址。**是压测造成的，不是容量** | 两个副本时 570 请求/秒约三成 429 是常态；少副本的实验用 `LOADTEST=1` 部署 gateway | K5、K5b |
| 查库存、支付、商家订单列表 503（`INVENTORY_UNAVAILABLE`、`PAYMENT_UNAVAILABLE`、`ORDER_INDEX_UNAVAILABLE`），下单也停，查订单正常 | `mysql-main` 不在（这三个服务共用它）。有从库之后切换约 3 分钟，其中 2 分半在等告警 | `MySQLDown` 的 `instance`；查库存有没有在答旧数：`inventory_stock_stale_served_total` 在涨就是库不通、降级在起作用（ADR-0059） | T5 4a、K5b、K8 |
| 同上三个接口 503 慢慢变多，日志 `Error 1040: Too many connections` | `mysql-main` 的连接数顶到上限。`MySQLConnectionsHigh` **这时看不见**（exporter 自己也连不上，响的是 `MySQLDown`） | 服务日志里 1040 的条数；`kubectl exec` 进 `mysql-main-0` 之后连本机的管理端口 33062（不计入上限，V7 加的）看 `SHOW PROCESSLIST`、`@@max_connections` | V5、V8；[mysql-connections.md](mysql-connections.md) |
| 入口 5xx，访问日志的标志是 `UF`（连不上上游），**一半请求** | 一个 gateway 副本所在的节点没了或够不着，入口还在往它发。现在有被动摘除：每次约 2 秒，30 秒后放回试探再丢约 2 秒，直到端点被撤 | 入口 Envoy 的访问日志按秒数 `UF`；`kubectl get nodes` | K4、K8、K9；[ingress-gateway-5xx.md](ingress-gateway-5xx.md) |
| 入口大面积拒绝（`UO`），`IngressRejectingRequests`，连能通的那一半也失败 | 一半上游“连得上但不通”（包被丢，不是被拒绝），挂住的请求把并发上限占满 | 两个 gateway 副本各自的请求数差几十倍（K4：48101 对 1448） | K4；[mesh-overflow.md](mesh-overflow.md) |
| 支付或商家列表答 **409**，而日志里是库不通 | gateway 的镜像比下游旧，不认新的降级原因码 | 比 gateway 和下游的镜像 tag | T5 4a |

## 3. 几条告警一起响：先认出是哪一种

| 一起响的 | 多半是 | 怎么验证 | 出处 |
|---|---|---|---|
| `MeshEndpointEjected`（约 1 分 20 秒）→ `MySQLSemiSyncFellBack` → `MySQLDown`、`OrderLandingBreakerOpen`、下单快速燃烧（约 2 分半）→ `RedisDown`、`KafkaBrokerMissing`、`RedisSentinelDown` → `KubeNodeNotReady`（约 3 分 20 秒） | **一个工作节点没了**（断电）。带节点名的那条最后才到 | `kubectl get nodes`。接着做的事：cordon、提升那个节点上的主库的从库（[切换手册](../infra/mysql-switchover.md)第二节）；业务 Pod 的替身要等 300 秒才调度 | K5、K5b、K8、K9；[node-down.md](node-down.md) |
| `MySQLReplicaIOThreadStopped`、`MySQLSemiSyncFellBack`、`RedisReplicaLinkDown`、`RedisClusterUnhealthy`、`MeshEndpointEjected`、`IngressRejectingRequests`，**而节点全是 Ready、Pod 没有重建** | **两个工作节点之间不通**。每条告警指向一个受害者。下单会全停：两个 order 副本各缺一样必需的依赖 | `CrossNodeLinksDown`（K4 之后加的推断型告警）；从一个节点 ping 另一个；探针全 Ready 不说明问题（探针从本机来） | K4；[cross-node-links.md](cross-node-links.md) |
| `etcdInsufficientMembers`（3 分 42 秒），之后 `KubeAPIDown`；业务告警一条没有 | **控制面没了**（`k3s-server` 上的 k3s 停了）。业务不受影响：容器靠 shim 活着 | `kubectl` 连不上；envoy-gateway、keda-operator 的重启次数在涨（续不上租约自己退出，是正常的） | K1；[kube-api-down.md](kube-api-down.md) |
| 一个节点 NotReady，上面的 MySQL、Kafka、Redis 的告警跟着响，**内核没有 OOM 日志、kubelet 没有驱逐事件** | **节点内存被吃到悬崖以下，整机卡在回收里**（没有 swap；文件页约 0.9GB、`MemAvailable` 约 1.0GB 是悬崖）。kubelet 算的可用比 `MemAvailable` 高约 0.4GB，硬驱逐线够不着 | node-exporter 的 `MemAvailable` 和页缓存的构成（“可用 7.8GB”里只有 0.4GB 是空闲）；`NodeMemoryAvailableLow`。ssh 进不去时从宿主机 `virsh qemu-agent-command ... guest-exec` | K3 三轮、ADR-0051；[node-memory.md](node-memory.md) |
| 节点回来了，有状态的 Pod 却几分钟调度不上去 | 节点带着 `memory-pressure` 或 `DiskPressure` 污点（各 5 分钟），卷钉在这个节点上的 Pod 只能等 | `kubectl describe node` 的 Taints | K3 第二轮 |
| 节点回来了，五个服务只有一个副本，ReplicaSet 不补 | istiod 当时不在，边车注入的 webhook 调不通，控制器在退避 | ReplicaSet 的事件 `failed calling webhook "object.sidecar-injector.istio.io" ... no endpoints available`；给 ReplicaSet 加一个注解触发重新同步 | K3 第二轮 |
| `KafkaBrokerMissing`（3 分钟）、`KafkaUnderReplicatedPartitions`（5 分半），**没有 SLO 告警** | 一个 broker 不在。对用户不可见（三副本、`min.insync.replicas=2`、`acks=all` 加幂等，客户端自己重试）；再坏一个写入就停 | k6 和 gateway 的 5xx 是 0；operator 缩过再放回的话 Pod 最多 5 分钟后才建回来（Strimzi 的重同步周期，推断） | T1、K6b；[kafka-brokers.md](kafka-brokers.md) |
| `BreakerOpen`、`RedisDown`、稍后 `RateLimitFallingBack`，**没有请求失败**，查询 p99 从 10 毫秒到 30 多毫秒 | 缓存集群整个不通。缓存是可选依赖：熔断后直接读库，限流退回进程内 | 节点上 `cluster_state:fail`；通了之后一分钟内自己消 | T3 的 3a、K6c；[redis-cluster.md](redis-cluster.md) |
| `PaymentTotalsMismatch`，之后 `ReconFoundDifferences`、`ReconRunFailed` 一直响 | 主从切换丢了已经答复的事务（异步复制，或者半同步退回了异步的那一段）：付了钱、订单却被关单 | 旧主库回来后先设只读，`SELECT GTID_SUBTRACT(<旧主的 gtid_executed>, <新主的>)`；有差就用 `mysqlbinlog --include-gtids` 导出来逐个看。**系统能发现，但没有任何东西会自己修回来** | T5 4b、ADR-0048、ADR-0049；[payment-totals.md](payment-totals.md) |

## 4. 受理了但没落库、落库停住

`load verify` 的第 15 条“已受理、库里没有、也没有占用”是允许的结局（占用一分钟后被回收），**但对用户来说是拿到过 202 的订单没了**。它的张数是个信号：几十张是故障那一刻在途的，几百上千张说明落库停了很久。

| 现象 | 可能原因 | 怎么验证 | 出处 |
|---|---|---|---|
| `order.submit` 全部分区停两三分钟，日志每分钟几十条 `kafka commit failed: UNKNOWN_MEMBER_ID`，之后 `mysqlx: commit: invalid connection` | **对端断电，连接成了黑洞**：一条在途的 `COMMIT` 挂住（`Commit` 不带 ctx），消费者要等它返回才能重新入组。修之前挂 150 秒（Go 默认的 keepalive），ADR-0056 之后约 10 秒 | 那条 `invalid connection` 离故障开始多少秒；同进程别的消费组几秒就重新分到分区，只有这个组没有 | K5、K7、K8、ADR-0056 |
| `order.submit` **一个分区**一直涨，活着的副本对同一张订单反复 `insert order: context deadline exceeded`，而那个库是好的 | **客户端断电，MySQL 不知道**：死掉的副本留下一个没提交的事务，行锁一直挂着，重投的消息插同一个主键等锁（推断，锁的现场没留下）。ADR-0060 之后服务端约 15 秒清掉；连接上有没被确认的数据时 keepalive 不管，那种由 ADR-0083 管（约 25 秒，2026-12-23 用锁的探针看到过现场） | 当时只有日志和 `kafkax_consumer_oldest_pending_age_seconds`。下次碰到时趁现场还在看 `information_schema.innodb_trx` 里有没有开了很久的事务、`performance_schema.data_lock_waits` 谁在等谁（这一步没有做过）。落库熔断器是按库算的，这时不会打开 | K8、K9、ADR-0060 |
| 时钟偏了的副本受理的订单，几十毫秒后被回收（`orphan hold returned`） | 回收任务只比时间戳，偏的副本刚受理的占用看上去“已经超过 1 分钟” | 订单号里的时间加上偏差，对回收日志的时刻。ADR-0052 之后占用的年龄用 Redis 的钟 | K2 |
| inventory 日志 `worker round failed: apply pending: ... context deadline exceeded`，`InventoryStockPendingBacklog` | 秒杀这类高写入下，应用增量的那一批在等锁：取行追着队尾等没提交的插入，`DELETE` 选了全表扫描。对外的库存数不错（读的时候加上了没应用的增量） | `EXPLAIN` 那条 `DELETE` 是不是 `type=ALL`；`inventory_applier_duration_seconds`、`inventory_stock_pending_backlog`。**改过了，秒杀那一档还没验** | K6a、V2；[stock-pending-backlog.md](stock-pending-backlog.md) |
| cdc 不动了，`CDCPipelineMissing` 或 `CDCPipelineFailing`，日志 `binlog after checkpoint ... has been purged` | 它读的从库被重建了（CLONE），位点续不上 | 临时把源换成主库部署一次，十几秒追平再换回（行版本号在行上，不跟着源走） | K5 到 K9；[cdc.md](cdc.md) |
| cdc 日志 `row updated without bumping version` | 有人不经状态机改了行。T5 4b 里是 binlog 回放把“失败”盖成了“待支付” | 从 binlog 里列出这张订单的每次变更 | T5 4b 之后的调查、ADR-0050 |

## 5. MySQL、Redis：恢复时会碰到的

| 现象 | 可能原因 | 怎么验证 | 出处 |
|---|---|---|---|
| Pod 12 秒就回来了，业务却失败了 50 秒 | 下游答 `INTERNAL` 被调用方的边车摘除（基础摘除 30 秒）。三个服务改成答降级错误之后不再被摘 | `MeshEndpointEjected`；`promql 'sum by (cluster_name) (increase(envoy_cluster_outlier_detection_ejections_enforced_total[10m]))'` | T5 4a、ADR-0047；[mesh-ejection.md](mesh-ejection.md) |
| 写入报 1114 `The table ... is full`、3675，读正常，Pod Ready | 主库盘满：立刻报错，不挂住、不退出 | [mysql-disk-full.md](mysql-disk-full.md) 第 3 步的查询 | T6 |
| 从库延迟一直涨，复制线程却是 ON、错误号 0，Pod Ready | 从库盘满：线程在 `Waiting for disk space`，60 秒重试一次，**不报错**。`MySQLReplica*ThreadStopped` 都不响，只有 `MySQLReplicaLagHigh` 和节点磁盘告警 | 错误日志 `Disk is full writing ... Waiting for someone to free space`。**不要用 `SHOW REPLICA STATUS`、`SHOW BINARY LOGS`，会挂住**；`PURGE BINARY LOGS` 也挂，先在文件系统上 `rm` 一个旧 binlog | T6；[mysql-disk-full.md](mysql-disk-full.md) |
| 切换时 `middleware.sh mysql` 像是卡住了 | 它对每个 release 等 `rollout status`，旧主库的 Pod Pending 时要等满 30 分钟。Service 其实在 `helm upgrade` 那一刻就改了 | 只对这一个 release `helm upgrade --no-hooks`，核对用 `status.sh show` | T5 4b、K5；[切换手册](../infra/mysql-switchover.md) |
| 旧主库回来了 | 它是可写、没配复制的，就绪探针会放行，`-replica` 会指着它 | 守着它，能连上的那一刻设只读；再比 GTID。半同步下多出来的只能是没答复过的（四次断电里三次是 0，一次 5 个、都被新主库重做了） | T5 4b、K5 到 K9 |
| `MySQLReplicaMetricsMissing` 在切换之后响 | 切换的副作用，切回就消 | 看主库现在在哪个序号 | T5 |
| 断电之后闸门 Redis 的一个节点起不来 | AOF 增量文件尾部是 0（四次断电四次都有） | 照 [redis-down.md](redis-down.md) 把 `appendonlydir`、`dump.rdb` 挪走重建 | K5 到 K9 |
| 缓存集群 `cluster_state:ok`、16384 个槽，但 `RedisReplicaLinkDown` | 一个从库还连着主库的旧 IP（六个 Pod 一起重建时）。`replica-watch` 现在约一分钟内自己改 | 从库 `master_link_status`，主库 `connected_slaves` | T3 |
| 缓存恢复或者节点回来之后，两个主库在同一个节点上 | 恢复的那一刻从库赢了选举（为什么没查） | `scripts/cluster/redis-cache-pairing.sh check`，报 ANOMALY 就 `CLUSTER FAILOVER` | T3、K4、K6c |
| 入口的一个 Envoy 在 `k3s-server` 上 | 节点没了时替身放不下，落到了控制面节点 | `IngressEnvoyOnServerNode`；照 [ingress-placement.md](ingress-placement.md) 删掉重建 | K3、K5 到 K9 |

## 6. 排查时会被骗的

| 看到的 | 实际上 | 出处 |
|---|---|---|
| `rate`/`increase` 说 5xx 很少或者没有 | 一条序列出生时带着的值不算增量：Pod 刚滚动过、这种错误第一次出现时，头一批是看不见的（K6c：`increase` 数出 525，k6 是 1120）。V3 开了 Prometheus 的补 0 和各服务按序列的起始时间（只在 gateway 上验过一次）。**数失败仍以原始计数逐 Pod 相加或 k6 的账本为准** | K6b、K6c、V3 |
| 探针全 Ready | 探针从本机来。节点之间不通时一半副本够不着依赖，照样 Ready | K4 |
| 复制线程 `Running: Yes` | 盘满时是卡着的（上一节） | T6 |
| `cluster_state:ok` | 不代表每个分片都有活着的从库 | T3 |
| kubelet 说节点可用内存还有好几 GB | 大部分是页缓存里正在用的文件页，吃掉就是悬崖 | K3 |
| Chaos Mesh 的对象 `AllInjected=True` | 不代表规则碰得到流量：经 Service 访问的依赖，`externalTargets` 要写 ClusterIP，写 Pod 地址没有任何效果 | K7 |
| `mysqlbinlog \| mysql` 回放没有报错 | 有主键的表回放只按主键找行，不核对前镜像：只有 1062、1032 会报，状态被悄悄盖掉不报 | T5 4b、ADR-0050 |
| `load verify` PASS | 第 15 条（受理了、没落库、占用被回收）不算违规，要自己看张数 | K2、K8 |
| 延迟对比“改之后慢了几十毫秒” | 落库延迟每一轮都随时间往上爬（盘从快档掉到慢档、第 15 分钟起关单开始）。**比延迟要对齐阶段，取第 18 分钟以后** | T5 的半同步对照 |
| 一个 Pod 删掉之后别人连它连了十来秒才报错 | 名字以 `.svc` 结尾、记录暂时不在时曾被上游代理解析成 `198.18.x.x`。路由器上改过了（2026-12-03），“删一次 broker 看还连不连假地址”没验 | V4、`docs/infra/hardware.md` |

## 7. 故障多久之后才有人知道

量到的第一条通知的时间，从故障开始算。想知道“这个故障会不会被漏掉”时查这里。

| 故障 | 第一条有用的告警 | 备注 |
|---|---|---|
| 订单库主库不在 | `OrderLandingBreakerOpen` 约 60 到 90 秒；`MySQLDown` 约 2 分半 | 手工切换本身只要几秒，不可用的三分钟里大半在等告警 |
| 主库 Pod 被杀、十几秒自己回来 | 没有专门的；约 3 分钟后 SLO 快速燃烧 | 50 秒全失败在 5 分钟窗口里是 17% |
| 一个库对一个服务不通 | `BreakerOpen` 2 分 11 秒（K7 时；之后 `for` 调短了，没重新量） | `MySQLDown` 不响 |
| 节点断电 | `MeshEndpointEjected` 约 1 分 20 秒；`KubeNodeNotReady` 约 3 分 20 秒 | |
| 控制面没了 | `etcdInsufficientMembers` 3 分 42 秒 | `k3s-server` 整台不在时没有任何通知（监控也在它上面） |
| 闸门内存写满 | `OrderGateMemoryFull` 约 35 秒 | 73%、83% 两档提前约 6 分钟、2 分半响 |
| 闸门换主 | `RedisDown` 约 2 分半（那时已经切完了） | 用户看到的是十几秒的 503 |
| 受理掉下去 | `OrderAdmitRateDropped` 约 3 分 40 秒 | |
| cdc 的一条流水线失败 | `CDCPipelineFailing` 约 5 分半 | |
| 时钟偏移、节点之间不通（K4 当时）、节点内存吃光（K3 当时） | 没有直接的 | 之后补了 `CrossNodeLinksDown`、节点内存的两条，节点时钟用 chart 自带的两条；都没有用原来的故障重验 |

## 8. 还没有的

下面这些类别在计划的清单里没勾，主人定了留给盲测，这里不提前写。盲测复盘之后按同样的三栏补进来：

- **Go 运行时**：goroutine 泄漏、内存泄漏、死锁、锁竞争、CPU 飙高、连接泄漏。
- **服务**：随机杀 Pod、CPU 打满和 OOM、服务间的延迟与错误、下游变慢的级联。
- **网络**：延迟和丢包、服务与数据库之间的分区、DNS 故障。
- **MySQL**：从库延迟、慢查询、死锁、锁等待与长事务、连接池耗尽。
- **Redis**：大 key、热 key、慢命令、内存打满与淘汰。
- **Kafka**：重平衡和积压、重复投递和乱序。
