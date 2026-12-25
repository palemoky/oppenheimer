# 领券第二版：丢券、落库慢、占用没结清

覆盖的告警：`CouponClaimLost`（critical）、`CouponLandingSlow`（warning）、`CouponGateHoldsStuck`（warning）

规则：[business.yaml](../../deploy/cluster/monitoring/rules/business.yaml) 的 `business.pipeline` 组。出处：[ADR-0072](../adr/0072-coupon-claim-gate-then-batch-landing.md)、设计 [8b（五）](../design/8b-coupon-claim-v2.md)。

## 这条告警在说什么

批次是 `gated` 时，领券不直接写库。流程是：

1. 请求在 Redis 闸门（redis-gate，键前缀 `coupon:`）上放行，占住一个名额。
2. 发一条消息到 Kafka 的 `coupon.claims`（8 个分区，等于券的 slot 数），同步答 200。
3. coupon 自己用消费者组 `coupon.claims` 按批消费，一个事务写一批券，提交之后结清占用。
4. 回收任务（日志里的 `gate-reaper`，10 秒一轮）还掉放行后超过宽限期（1 分钟）仍没被认领的占用。落库最近 60 秒里失败过、或者刚落的消息排了超过 `CLAIM_MAX_WAIT` 时它这一轮不回收（ADR-0082；日志 `coupon landing is failing or working through a backlog`，指标 `coupon_gate_reap_deferred_total`）：断库期间放行的人的占用留着，等库恢复再落。

用户在第 2 步已经拿到 200。所以第 3 步没写出券，就是“用户得到过 200、最后没有券”。

- **`CouponClaimLost`**：`coupon_claim_lost_total` 在 10 分钟里有增加（按 `reason`）。平时应当是 0，没有 `for`，一次就响。`reason` 的含义：
  - `hold_gone`：落库时闸门里的占用已经不在，券也不在库里。占用被回收任务还掉了（消息排队超过宽限期），或者 redis-gate 丢了数据（主从切换最后几百毫秒的写入没复制过去，或整个实例的数据没了）。同一条消息重复投递时这个值可能多记。
  - `no_stock`、`user_limit`、`duplicate_key`：占用还在，但库拒掉了。库里这个 slot 的配额不够、这个用户已到上限、或者幂等键早已有一张券。原因是闸门里的数偏了（Redis 丢过数据之后装载，闸门多放了人），库是最后一道关，所以拒掉。
- **`CouponClaimUnavailable`**：领券被答成 `503 COUPON_UNAVAILABLE` 的速率超过每秒 1 次，持续 1 分钟（`coupon_claim_rejections_total{reason="COUPON_UNAVAILABLE"}`）。coupon 自己是好的，依赖坏了。gated 的批次请求路径上没有 MySQL，库不通时库的熔断器不会打开、`BreakerOpen` 不响，断库期间只有这一条能响；`CouponClaimLost`、`CouponLandingSlow` 都要等恢复之后。
- **`CouponLandingSlow`**：`coupon_land_delay_seconds`（从放行到写进库）的 p99 超过 15 秒，持续 2 分钟。15 秒是回收宽限期（1 分钟）和背压等待上限（`CLAIM_MAX_WAIT`，默认 30 秒）的一半，意思是队尾的消息离被回收已经不远。阈值是拟的，等第二版压测量到真实的落库延迟后再定。平时没有 gated 批次的流量，没有观测值，不响。
- **`CouponGateHoldsStuck`**：`coupon_gate_claimed_holds`（闸门里已认领、还没结清的占用数，回收任务每轮读一次）大于 0，持续 15 分钟。平时接近 0。回收任务只还未认领的占用，不会动已认领的，所以它们要人看。

## 影响

- `CouponClaimLost`：**有用户拿到过 200 而没有券**。数量不会超过偏差本身，不会超发、不会超过每人的限领。当天看，响了就开始查。
- `CouponLandingSlow`：用户已经得到 200，但券晚些才进“我的券”。再慢下去就变成 `hold_gone`。有 gated 批次在抢时现在就看。
- `CouponGateHoldsStuck`：用户的券多半已经在库里，影响的是闸门的计数（占着一个名额没结清）。当天看。

## 先看什么

1. 哪个原因、多少：
   `scripts/cluster/monitoring.sh promql 'sum by (reason) (increase(coupon_claim_lost_total{k8s_namespace_name="oppenheimer"}[1h]))'`
2. 放行了多少、落库了多少、被回收了多少，三个数对得上吗（放行减落库约等于还在路上的加丢的）：
   `scripts/cluster/monitoring.sh promql 'sum(increase(coupon_claim_admitted_total{k8s_namespace_name="oppenheimer"}[1h]))'`
   `scripts/cluster/monitoring.sh promql 'sum(increase(coupon_claimed_total{k8s_namespace_name="oppenheimer"}[1h]))'`
   `scripts/cluster/monitoring.sh promql 'sum(increase(coupon_gate_reaped_total{k8s_namespace_name="oppenheimer"}[1h]))'`
3. 落库延迟和每批条数、被背压拒绝的情况：
   `scripts/cluster/monitoring.sh promql 'histogram_quantile(0.99, sum by (le) (rate(coupon_land_delay_seconds_bucket{k8s_namespace_name="oppenheimer"}[5m])))'`
   `scripts/cluster/monitoring.sh promql 'histogram_quantile(0.99, sum by (le) (rate(coupon_land_batch_size_bucket{k8s_namespace_name="oppenheimer"}[5m])))'`
   `scripts/cluster/monitoring.sh promql 'sum by (rule) (increase(coupon_claim_backlogged_total{k8s_namespace_name="oppenheimer"}[10m]))'`
4. 闸门里现在有多少占用：
   `scripts/cluster/monitoring.sh promql 'max(coupon_gate_unclaimed_holds{k8s_namespace_name="oppenheimer"})'`（等着落库的）
   `scripts/cluster/monitoring.sh promql 'max(coupon_gate_claimed_holds{k8s_namespace_name="oppenheimer"})'`（已认领没结清的）
5. 消费者的滞后和有没有被挡住：
   `scripts/cluster/monitoring.sh promql 'sum by (partition) (kafka_consumergroup_lag{consumergroup="coupon.claims"})'`
   `scripts/cluster/monitoring.sh promql 'max by (messaging_consumer_group_name) (kafkax_consumer_oldest_pending_age_seconds{k8s_namespace_name="oppenheimer",messaging_consumer_group_name=~".*coupon.claims"})'`
6. redis-gate 有没有换过主：看 `RedisDown`、`RedisSentinelDown` 有没有响过，再查 Sentinel：
   `KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n redis exec redis-gate-sentinel-0 -c sentinel -- redis-cli -p 26379 sentinel get-master-addr-by-name gate`
   换主的日志和时间见 [redis-down.md](redis-down.md)、[redis-sentinel.md](redis-sentinel.md)。
7. coupon 的日志：`{service_name="coupon"} | json | level=~"WARN|ERROR"`，关键词 `gate-reaper`、`unclaimed coupon hold returned`、`claimed coupon holds were never settled`。
8. 开关 `coupon_gate` 有没有被关：`scripts/cluster/degrade.sh coupon`。
9. gated 的领券全是 503 而上面都正常：看是不是闸门的内存到了 70% 的水位（ADR-0073）：
   `scripts/cluster/monitoring.sh promql 'sum(rate(coupon_claim_gate_full_total{k8s_namespace_name="oppenheimer"}[5m]))'`，大于 0 就是。按 [redis-gate-memory.md](redis-gate-memory.md) 处理；已经放行的照常落库。

## 常见的原因和各自的处理

**`CouponClaimUnavailable` 响了：先分清是哪个依赖**

- coupon 的日志里是 `worker id lease expired`、`coupon id generator cannot issue ids now`：**到分片库不通**。券号的节点号租约在库里，续不上约 20 到 35 秒后过期，之后所有领券被拒，库通了几秒内自己恢复。看 coupon 到 `mysql-main` 的网络和主库（[mysql-down.md](mysql-down.md)）。恢复之后盯着 `CouponClaimLost`：断库超过回收宽限期时，断库前放进来的人可能丢券（ADR-0082 之后回收任务会等落库，12-23 重做时一个没丢）。
- `coupon_claim_gate_full_total` 在涨：闸门的内存到了 70% 的水位（ADR-0073），照“先看什么”第 9 步处理。
- 都不是：落库的消息发不出去（Kafka），或者调闸门超时（`redis-gate` 过载，阶段 8 小结第 8 节）。

**库断过之后又通了，落库却迟迟不动，日志里是 `lock coupon batch <批次>: context deadline exceeded`**

- 断库那一刻正在要配额的连接还在 MySQL 那头活着、拿着 `coupon_db.coupon_batch` 那一行的锁（2026-12-23 抓到的）。**ADR-0083 之后它在断库后约 25 秒自己消失**（MySQL 的 Pod 设了 `tcp_retries2=6`，同一天验过）；还碰到这个现象的话先看那个 sysctl 还在不在（`kubectl -n mysql exec mysql-main-0 -c mysql -- cat /proc/sys/net/ipv4/tcp_retries2`，应当是 6）。改之前它要等到断库后约 205 秒、325 秒……的某一次 TCP 重传。
- 确认：在 `mysql-main-0` 里查 `performance_schema.data_lock_waits` 连 `data_locks`，持锁的线程号明显比等锁的那几个小；不想等就 `KILL` 它对应的连接（`performance_schema.threads` 里查 `PROCESSLIST_ID`）。
- 这段时间占用不会被回收（ADR-0082），不用抢救；看 `coupon_gate_reap_deferred_total{reason="landing_behind"}` 在涨就是回收任务在等。

**过载时领券大量 503（`COUPON_UNAVAILABLE`），coupon 日志里是调闸门超时**

- 先看 redis-gate 主库所在节点的 CPU（`node_cpu_seconds_total`）。节点 95% 以上时 `redis-gate` 的容器抢不到 CPU（它的 requests 只有 100m）：在主库的容器里 `redis-cli --latency-history -i 5` 对本机的往返到十几毫秒就是这个（空闲时 0.1 毫秒）。Redis 自己的 CPU 用量这时并不高，慢查询日志也是空的。
- 改大 coupon 的连接池（`REDIS_POOL_SIZE`）没有用，2026-12-22 试过。能做的只有降负载；`redis-gate` 的 requests 提不上去的原因见阶段 8 计划“按建议做的四件”的第 2 条。

**`CouponClaimLost`**

- **`hold_gone`，同时 `coupon_gate_reaped_total` 在涨。** 消息排队超过了宽限期，被回收任务还掉。带 ADR-0082 的版本里，这只在落库整整 60 秒没有报过失败、也没有落过排了很久的消息之后才会发生（消费者进程整个不在，或者恢复之后积压消化得太慢）；`coupon_gate_reap_deferred_total{reason="landing_behind"}` 在涨说明回收任务正在等落库。落库太慢，按下面“落库慢”处理；已经丢的券无法补（用户拿到的 200 里有券号，可以用券号去库里核对是否真的没有）。要降低再发生的概率，先降背压的上限（`CLAIM_MAX_QUEUE`、`CLAIM_MAX_WAIT`），这两个值压测之后再定。
- **`hold_gone`，`coupon_gate_reaped_total` 没涨。** 多半是 redis-gate 丢了数据：第 6 步确认有没有换主，或者实例重启过。丢的人数不超过当时还在路上的消息数。闸门重新装载之后会把这些名额放给后来的人，不超发。不需要补救，记下发生的时间和数量。
- **`no_stock`、`user_limit`、`duplicate_key`。** Redis 丢过数据，闸门多放了人，库拒掉了。这是设计内的结果，**会自己收敛**：每拒一笔，闸门的偏差就小一份，丢的人数不会超过偏差本身。**不要手工改 Redis 里的数。**
- **不是 Redis 的事而一直在涨。** 查日志里这几条拒绝的细节（批次、用户），可能是代码或数据的问题，交给开发者。

**`CouponLandingSlow`（落库慢）**

- **消费者跟不上或不在。** 第 5 步的滞后在涨、位点不动：看 coupon 的 Pod（`KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer get pods`）、有没有在再均衡；同时 `ConsumerNotConsuming`、`ConsumerBlocked` 会响，按 [consumer-blocked.md](consumer-blocked.md) 处理。
- **每批条数很小。** `coupon_land_batch_size` 的 p50 一直是 1 到 2，说明每批的开销摊不开，往往是消息在各分区上很分散或消费者被别的事拖着。
- **分片库慢。** 一批是在一个事务里写的，库慢整批都慢：见 [mysql-locks.md](mysql-locks.md)、[mysql-connections.md](mysql-connections.md)；全局库的配额行争用也会拖慢（向全局库要配额时）。
- **redis-gate 慢。** 落库要逐条认领占用，每条一次往返：看 Redis 的延迟，见 [redis-down.md](redis-down.md)、[redis-gate-memory.md](redis-gate-memory.md)。
- 处理不了时，用开关停掉新的受理，见下面。

**停掉受理（开关 `coupon_gate`）**

- 关掉：`scripts/cluster/degrade.sh coupon coupon_gate off`。关掉之后 gated 批次的领券答 503 `COUPON_UNAVAILABLE`，**已经放行的照常落库**，不是 gated 的批次不受影响。
- 恢复：`scripts/cluster/degrade.sh coupon coupon_gate auto`。
- 开关在进程内存里、每个 Pod 各管各的，脚本会逐个 Pod 改并打印各 Pod 的当前值；之后新起的 Pod 回到初始值。关着超过 1 小时会响 `DegradeSwitchLeftOff`，见 [degrade.md](degrade.md)。
- 关掉受理之后，消费者追上、`coupon_gate_unclaimed_holds` 回到 0 再看别的。

**`CouponGateHoldsStuck`（已认领的占用没结清）**

- **落库的消息进了死信。** `ConsumerDeadLettered` 同时响（topic `coupon.claims`）：按 [consumer-dead-letter.md](consumer-dead-letter.md) 看死信里是什么消息、为什么不对。
- **提交之后结清一直失败。** 日志里有 `settle <条数> holds in slot <号>`（结清，一批一次）或 `finish hold <券号>`（拒绝）开头的错误（消费者把落库函数返回的错误记下来），或者 `coupon gate breaker changed`：先恢复 redis-gate，下一次投递会再结清（结清对不存在的占用什么都不做）。
- **人工核对。** 回收任务在日志里报 `claimed coupon holds were never settled`，带第一个券号。列出已认领的占用（只读）：
  `KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n redis exec redis-gate-0 -c redis -- redis-cli zrange coupon:gate:claimed 0 20 withscores`
  （redis-gate-0 不一定是主库，读用哪个都行；密码以集群清单为准，现在没有设。）每个券号到两个分片库里查：
  `SELECT user_coupon_id, user_id, batch_id, status FROM user_coupon WHERE user_coupon_id = <券号>;`（在 `coupon_db_0` 和 `coupon_db_1` 上各查一次，有一边会有。）
  - **券在库里。** 用户拿到了券，只是闸门里的占用没清。记下券号。这时批次的剩余数在闸门里是对的（数量不加回），只有“已认领”的记录留着，不影响放行。**不要手工删 Redis 里的键。**
  - **券不在库里。** 这是丢了一张，按 `CouponClaimLost` 记下批次、用户、券号，交给开发者。
  对库的操作先向主人确认。

## 怎么确认恢复了

- `CouponClaimLost`：`sum(increase(coupon_claim_lost_total[10m]))` 回到 0，告警在 10 分钟后自己恢复。丢掉的券不会回来，要把时间、批次、数量记在“历史”里。
- `CouponLandingSlow`：落库延迟的 p99 回到 15 秒以下，`coupon.claims` 的滞后回到 0。
- `CouponGateHoldsStuck`：`coupon_gate_claimed_holds` 回到 0 附近。
- 开关改过的：`scripts/cluster/degrade.sh coupon` 里 `coupon_gate` 回到 `auto`。
- 放行数、落库数和回收数重新对得上（第 2 步）。

## 怎么人为触发它

`CouponLandingSlow`、`CouponClaimLost` 在压测和故障实验里真的响过（见“历史”），`CouponGateHoldsStuck` 没有验证过。故障注入动手前要先登记到阶段计划（[phase-8-coupon.md](../plan/phase-8-coupon.md)），并先拿到主人对具体做法的同意：

- `CouponLandingSlow`：压测抢 gated 批次时把 coupon 缩到 1 个副本或给分片库加压，让落库延迟升到 15 秒以上；或者只验证规则本身（`make rules-test` 的 cs1、cs2）。
- `CouponClaimLost`：对 redis-gate 做一次主从切换（见 [redis-down.md](redis-down.md)）同时有 gated 批次的领券在路上；或者把回收宽限期（`CLAIM_REAP_GRACE`）调得比落库延迟还短。规则本身的验证见 `make rules-test` 的 cl1、cl2。
- `CouponGateHoldsStuck`：让一条 `coupon.claims` 的消息进死信（handler 标 `Permanent` 的数据错误），15 分钟后响；规则本身见 ch1、ch2。

## 历史

- 2026-12-21 02:03 到 02:17 UTC，`CouponLandingSlow`：第二版第一次上集群压测（G1、G2）。落库的语句逐条发，一个 slot 每秒只落 86 到 100 张。之后落库改成一批八条多行语句（PR #48），每秒 2000 人次时落库延迟 p99 0.5 秒。
- 2026-12-21 03:51 到 04:00 UTC，`CouponClaimLost`（`hold_gone`）：故障实验 F3，压测途中把 `coupon:gate:*` 的键全删了。丢了 7 个人（得到过 200、最后没有券），零超发，批次自己重新装载。没有做补救。
- 2026-12-21 约 07:10 UTC：“先看什么”里的命令在集群上逐条试过，都能用。那时闸门的主库在 `redis-gate-1`。
- 2026-12-22 15:48、12-23 00:41 和 01:44 UTC 三次断库实验（coupon 到 `mysql-main` 主库丢包 3 分钟）：断库期间领券每秒约 1200 次全部被拒，**没有一条告警在这 3 分钟里响**。12-26 查了：`BreakerOpen` 不响是设计如此（gated 的请求路径不碰库，库的熔断器只包请求路径），当时的预期写错了；被拒的原因码落在 `other` 里，没有规则看它。补了 `CouponClaimUnavailable` 和单列的原因码，规则 12-25 20:16 UTC 下发了，带这个原因码的 coupon 镜像（`54a41b4-p4`）20:54 UTC 上了集群；**上了之后还没有真的出现过一次这样的拒绝，这条告警没有在集群上响过**。
- 过程都在[阶段计划](../plan/phase-8-coupon.md)“视压测结果做领券第二版”一项。
