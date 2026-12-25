# 风控的留痕和事件特征

覆盖的告警：`RiskBlockedTrailLost`（warning）、`RiskTrailDropping`（warning）、`RiskFeatureLagging`（warning）、`RiskConsumerBehind`（warning）；`ConsumerNotConsuming` 的清单里也有 `risk.decisions` 和 `risk.features`（见 [consumer-blocked.md](consumer-blocked.md)）

规则：[business.yaml](../../deploy/cluster/monitoring/rules/business.yaml) 的 `business.risk` 组。出处：设计 [9a](../design/9a-risk.md) 第 7 节、[9b](../design/9b-risk.md) 第 2 节、[ADR-0077](../adr/0077-risk-event-features-and-replay.md)。阈值都是先定的，没有压测依据。

## 这条告警在说什么

风控有两条异步的 Kafka 链路，都不在决策的路径上：

- **留痕**：每次决策一条记录（请求、每个特征的值、命中的规则、结果、规则集版本）。发到 `risk.decisions`，风控自己用消费者组 `risk.decisions` 按批写进 `risk_db.decision`。**通过的**走进程里的有界队列异步发，队列满了就丢；**被拦的**（拒绝、要求验证）同步发、等确认（最多 50 毫秒），发不出去就把整条记录打进日志兜底。理由：通过的是绝大多数、丢几条不影响什么；被拦的人会来问“为什么拦我”，不能丢。
- **事件特征**：消费 `order.events`、`payment.events`（订单支付成功、失败、取消等），写成 `redis-risk` 里的滑动窗口计数，消费者组 `risk.features`。规则里“下单失败率”“支付失败次数”这类特征靠它。

指标 `risk_trail_records_total` 的 `outcome`：`sent` 发出去了；`dropped_full` 队列满（只会是通过的）；`send_error` 发送出错；`sent_late` 被拦的决策没在 50 毫秒里等到确认、之后发成功了（日志里一条、库里也一条，不用补）；`logged` 被拦的决策没发出去，只在日志里。

- **`RiskBlockedTrailLost`**：`outcome="logged"` 有新增，没有 `for`。平时是 0。**被拦的决策的留痕只在日志里**，库里没有，按决策号查不到，回放也看不到。
- **`RiskTrailDropping`**：`dropped_full` 加 `send_error` 占全部留痕的比例超过 5%（并且每秒超过 0.5 条），持续 10 分钟。偶尔丢是设计内的；比例高是留痕大面积在丢。
- **`RiskFeatureLagging`**：`risk_feature_delay_seconds`（事件发生到被处理）的 p99 超过 60 秒，持续 5 分钟。特征比事实晚这么多，计数偏少，频控偏松。这个直方图只在有事件被处理时有观测值，消费者完全停了时没有新值，由下一条和 `ConsumerNotConsuming` 发现。
- **`RiskConsumerBehind`**：Kafka Exporter 量的 `risk.features` 积压超过 5000 条，或者 `risk.decisions` 超过 50000 条，持续 5 分钟。`risk.features` 落后直接让计数偏少；`risk.decisions` 落后只是留痕晚落库，不影响决策，所以阈值宽。

## 影响

- 留痕丢了：**对用户没有影响，决策的结果不变。** 丢的是事后的东西：回放的分母偏小、按决策号查不到、审计缺一块。被拦的丢了（`RiskBlockedTrailLost`）比通过的丢了更要紧，用户报“为什么拦我”时查不到。
- 事件特征落后：频控偏松：下单失败率、支付失败次数这类计数少于事实，该拦的没拦。不会误杀（计数只会偏少）。当天看。

## 先看什么

1. 留痕的去向和速率：
   `scripts/cluster/monitoring.sh promql 'sum by (outcome) (rate(risk_trail_records_total{k8s_namespace_name="oppenheimer"}[5m]))'`
   落库的速率（应当接近 `sent`）：`scripts/cluster/monitoring.sh promql 'sum(rate(risk_trail_stored_total{k8s_namespace_name="oppenheimer"}[5m]))'`
2. 两个组的积压和位点：
   `scripts/cluster/monitoring.sh promql 'sum by (consumergroup) (kafka_consumergroup_lag{consumergroup=~"risk\\.(features|decisions)"})'`
   被挡住的消息有多久：`scripts/cluster/monitoring.sh promql 'max by (messaging_consumer_group_name) (kafkax_consumer_oldest_pending_age_seconds{k8s_namespace_name="oppenheimer",service_name="risk"})'`
3. 事件特征的延迟和处理结果：
   `scripts/cluster/monitoring.sh promql 'histogram_quantile(0.99, sum by (le) (rate(risk_feature_delay_seconds_bucket{k8s_namespace_name="oppenheimer"}[5m])))'`
   `scripts/cluster/monitoring.sh promql 'sum by (event, outcome) (rate(risk_feature_events_total{k8s_namespace_name="oppenheimer"}[5m]))'`（`skipped_late` 多说明在追很老的消息）
4. Kafka 好不好：`KafkaBrokerMissing`、`KafkaPartitionsOffline` 有没有响（[kafka-brokers.md](kafka-brokers.md)、[kafka-partitions.md](kafka-partitions.md)）。
5. redis-risk 和 `risk_db`：写事件特征要写 redis-risk，留痕落库要写 `risk_db`。
   `KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n redis get pods -l app.kubernetes.io/name=redis-risk`；`MySQLDown`、`MySQLReplicaLagHigh`。
6. risk 的日志：`{service_name="risk"} | json | level=~"WARN|ERROR"`。被拦的决策兜底打进日志的那些行可以搜 `blocked decision not confirmed by the trail topic in time`（带 `decision_id` 和整条记录）；发送出错的是 `decision records not sent`，捞出来可以手工补进库。
7. risk 的 Pod 数和 CPU：`KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer top pods -l app.kubernetes.io/name=risk`。队列满多半是发得比决策生产得慢。

## 常见的原因和各自的处理

- **Kafka 不可用或慢。** 被拦的决策同步发会等满 50 毫秒然后放手：只是慢的话之后记成 `sent_late`（不响），发送最终失败（5 秒）才记 `logged`；通过的 `send_error` 变多。恢复 Kafka（[kafka-brokers.md](kafka-brokers.md)）。恢复前被拦的留痕只在日志里。
- **消费者跟不上或不在。** 看 risk 的 Pod；Pod 在而位点不动，看 `ConsumerBlocked`、`ConsumerNotConsuming`、[consumer-blocked.md](consumer-blocked.md)。风控的消费者对普通错误不设重试上限（让分区停住等依赖恢复），所以依赖（redis-risk、`risk_db`）一坏分区就停，**恢复依赖后自己追上**，积压会短时间很大。
- **redis-risk 不可用。** 事件特征写不进去，分区停住等它恢复（普通错误不进死信）。恢复后追上，追的这段时间 `risk_feature_events_total` 里 `skipped_late` 会多（太早的事件按设计跳过）。redis-risk 不落盘，重启后计数从头数。见 [redis-down.md](redis-down.md)。
- **落库慢（`risk_db`）。** 留痕按批写库，库慢只让 `risk.decisions` 积压，不影响决策。见 [mysql-locks.md](mysql-locks.md)、[mysql-connections.md](mysql-connections.md)。
- **决策流量远超预期（队列满）。** 压测时 `dropped_full` 高是预期内的：通过的留痕允许丢。如果回放需要完整的分母，压测期间要接受分母偏小，或者调大队列（先看代码里队列的大小）。
- **事件格式不对、数据本身有问题。** 这种消息 handler 会标成 `Permanent` 进死信（不会挡住分区）；看 [consumer-dead-letter.md](consumer-dead-letter.md)。

## 怎么确认恢复了

- `risk_trail_records_total` 里 `dropped_full`、`send_error` 的速率回到 0，`logged` 不再增长；`risk_trail_stored_total` 的速率回到和 `sent` 一致。
- `risk.features`、`risk.decisions` 的积压回到 0 附近；`risk_feature_delay_seconds` 的 p99 回到几秒以内。
- `ConsumerNotConsuming`、`ConsumerBlocked` 没有在响。
- 有过 `logged` 的：把日志里兜底的记录补进库（手工，目前没有工具），或者在“历史”里记下这段决策没有留痕。

## 怎么人为触发它

要动集群的先登记到 [phase-9-risk.md](../plan/phase-9-risk.md) 并拿到主人的同意。待定，建议：

- `RiskConsumerBehind`、`RiskFeatureLagging`：把 risk 缩到 0（`kubectl -n oppenheimer scale deploy/risk --replicas=0`）几分钟，同时有订单事件在产生（探针或压测），再缩回；追的时候 `risk_feature_delay_seconds` 会很大。积压阈值要 5000 条，量小时不一定到，延迟那条（p99 超过 60 秒）更容易触发。
- `RiskTrailDropping`：压测打到队列满（`dropped_full`），或者让 risk 够不着 Kafka（e2e 命名空间里）。
- `RiskBlockedTrailLost`：让 risk 够不着 Kafka 的同时有被拦的请求（攻击脚本）。

## 历史

- 2026-12-22 09:22 到 09:26 UTC（10 条）、2026-12-23 02:13 和 02:15 UTC（各 1 条）：`RiskBlockedTrailLost` 响过，都在压测里。12-26 查了 12-23 的两条（决策号 923397862287867907、923398264811028484）：日志是“等了 50 毫秒没有确认”，**两条都在 `risk_db.decision` 里**，后台的那次发送之后成功了。那时的代码等不到就记 `logged`，告警说“库里没有”是误报。12-26 改成等不到的由发送的结果定（`sent_late` 或 `logged`），`logged` 只剩真的没发出去的。12-22 的 10 条没有逐条核对。**带这个改动的 risk（`54a41b4-p4`）12-25 20:52 UTC 上了集群**；更早的镜像上这条告警响了，先照上面按决策号查一下库。
