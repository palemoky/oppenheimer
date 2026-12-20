# coupon 的过期任务落后或出错

覆盖的告警：`CouponExpireStalled`（warning）、`CouponExpireFailing`（warning）

规则：[business.yaml](../../deploy/cluster/monitoring/rules/business.yaml) 的 `business.pipeline` 组。出处：[ADR-0069](../adr/0069-coupon-expiry-lazy-check-plus-sweeper.md)、设计 [8b](../design/8b-coupon-expiry.md)。

## 这条告警在说什么

coupon 有两个后台任务，只把库里的状态落实：

- **过期任务**（日志里的 `coupon-expirer`）：每分钟一轮，把过了有效期还标着 `AVAILABLE` 的券改成 `EXPIRED`。用户的券分片之后（设计 8b（四））一轮是逐个分片库做的：在每个分片库上各取一次 MySQL 的 `GET_LOCK`（锁名 `coupon-expirer:<库名>`，即 `coupon-expirer:coupon_db_0`、`coupon-expirer:coupon_db_1`），拿到的那个库逐 slot 扫。多个副本靠这把锁互斥，一个副本在**所有**分片库上都没拿到锁时这一轮才记 `skipped`；两个副本时常见的是一个全拿到、另一个 `skipped`，或者各做一个库，都正常。一个库出错不挡另一个库，这一轮记 `error`。
- **到期提醒**：到期前 24 小时按用户合并写一条事件到本地消息表（outbox），再由中继发到 Kafka 的 `coupon.events`。

告警：

- **`CouponExpireStalled`**：`coupon_expire_lag`（每一轮开始时，最早该过期而没过期的券已经超期多少秒；没有时是 0）取各实例的最大值，超过 900 秒持续 10 分钟。没轮到的实例记 0，所以必须取 max，不能看平均或单个实例。
- **`CouponExpireFailing`**：10 分钟里 `coupon_expire_rounds_total{result="ok"}` 没有增长（各实例合起来看），持续 10 分钟。出错、每个实例每一轮都是 `skipped`、开关被关掉（一轮都不记）都会让它响。
- **`CouponExpireShardIdle`**（带标签 `db`，分片库的序号）：10 分钟里 `coupon_expire_db_runs_total{db="N"}` 没有增长（各实例合起来看），而同时 `coupon_expire_rounds_total{result="ok"}` 在涨，持续 10 分钟。意思是“过期任务整体在跑，但这一个分片库没有任何实例做完过一遍”，多半是这个库的互斥锁被卡住的连接占着。整体都不行时它不响，那是 `CouponExpireFailing`。到期提醒和过期任务共用每个库的这把锁，所以它响的时候这个库的提醒也停着。

## 影响

用户不受影响。券能不能用，是下单锁券、试算和“我的券”读的时候拿有效期和当前时间比出来的，不靠 `status` 已经是 `EXPIRED`。过期任务停了，过了期的券在库里还标着 `AVAILABLE`，但用户用不了它。受影响的只是直接读库里状态的东西（流水、统计、对账）。所以当天看，不需要半夜处理。

## 先看什么

1. 是哪一条，哪个实例：
   `scripts/cluster/monitoring.sh promql 'max by (k8s_pod_name) (coupon_expire_lag{k8s_namespace_name="oppenheimer"})'`
   `scripts/cluster/monitoring.sh promql 'sum by (k8s_pod_name, result) (increase(coupon_expire_rounds_total{k8s_namespace_name="oppenheimer"}[10m]))'`
2. lag 在降吗（大量券同一时刻到期、正在分批消化时 lag 先升后降）：
   `scripts/cluster/monitoring.sh promql 'max(coupon_expire_lag{k8s_namespace_name="oppenheimer"})'`，看过去一小时的趋势；过期的速率看看板“优惠券”那一行的“券过期的速率”。
3. coupon 的日志，搜 `coupon-expirer`：
   `KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer logs deploy/coupon --tail=200 | rg coupon-expirer`；Loki：`{service_name="coupon"} | json | level=~"WARN|ERROR"`。正常的一轮会打 `coupons expired`（有券被改成过期时），带 `expired`、`lag`、`more`（还有没处理完的）。
4. 开关有没有被人关掉：`coupon_expire`（过期任务）、`coupon_remind`（到期提醒）。通过 coupon 内部端口的 `GET /degrade` 看，只在本进程生效、重启回到环境变量的值，两个副本要逐个看：`scripts/cluster/degrade.sh coupon`。开关关着时这一轮什么都不做，轮数不记、lag 停在关掉之前最后一次的值上：响的是 `CouponExpireFailing`（没有一轮成功），关满 1 小时还有 `DegradeSwitchLeftOff`。关了多久见 [degrade.md](degrade.md)。
5. 手工跑一轮：`KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer exec deploy/coupon -- /app/coupon expire`（镜像里没有 shell，直接执行二进制；**这条在集群上还没有实际跑过**），打印 `{"expired":N}`。它和循环用同一把 `GET_LOCK` 互斥锁，不等锁：循环正在做的那几秒里它直接报错 `another instance is running the expiry job`，隔一会儿再试；一直报这个错就是锁被卡住的连接占着（见下面）。能跑通并且 N 大于 0，说明库和逻辑是好的，问题在循环那一侧。

## 常见的原因和各自的处理

- **库不可用或慢。** `result="error"` 增长，日志里是连接或超时错误。处理：见 [mysql-down.md](mysql-down.md)、[mysql-connections.md](mysql-connections.md)、[mysql-locks.md](mysql-locks.md)；库恢复后下一轮自己追上，不需要人工补。
- **互斥锁被一个卡住的连接占着。** `GET_LOCK` 是连接级的：持锁的连接没断但进程已经不在做事（实例挂了而连接没被库回收、连接池里一个卡住的连接）时，别的实例每一轮都拿不到锁，全部记 `skipped`，没有 `ok` 也没有 `error`；没轮到的实例 lag 记 0，所以 `CouponExpireStalled` 不响，响的是 `CouponExpireFailing`。只有一个分片库的锁被占着时，另一个库照常做，每一轮仍然是 `ok`，前两个告警都不响，响的是 `CouponExpireShardIdle`（`db` 标签是哪个库）；那个库的券不落库（读的时候仍然按时间算成过期，见上），那个库的到期提醒也不发。查谁占着：对每个分片库执行 `SELECT IS_USED_LOCK('coupon-expirer:<库名>')`，返回持有者的连接号，再 `SHOW PROCESSLIST` 找到它。处理：重启持有它的 coupon Pod，或在库里 `KILL <连接号>`（对库的操作先向主人确认）。
- **同一时刻到期的券很多，在分批消化。** 每一轮有处理量上限，日志里 `more=true`；lag 先升后降，看 lag 是不是在降、`coupon_expired_total` 是不是在涨。在降就不用管，告警会在追上后自己恢复。一直不降说明处理速度低于到期速度，要看批量和间隔（`EXPIRE_INTERVAL`）。
- **开关被关掉。** 见上面第 4 步；是实验留下的就改回 `auto`：`scripts/cluster/degrade.sh coupon coupon_expire auto`。
- **coupon 整个不在。** 同时会有 `ServiceMetricsMissing`，先按 [service-metrics-missing.md](service-metrics-missing.md) 处理。注意：实例死了之后它的 `coupon_expire_lag` 序列消失，`CouponExpireStalled` 会恢复，哪怕任务其实没人在做；这种情况靠 `ServiceMetricsMissing` 和 Pod 状态发现。

## 到期提醒

提醒写 outbox，发得慢看 [outbox.md](outbox.md)（`OutboxRelaySlow`，coupon 的中继也在其中）。提醒的速率在看板同一行的“到期提醒的速率”；`coupon_remind` 关掉期间不发，打开后补发还没到期的。

## 怎么确认恢复了

- `max(coupon_expire_lag)` 回到 0 附近，`coupon_expire_rounds_total{result="ok"}` 在涨（单副本）或每一轮有一个实例是 `ok`（两个副本）。
- `CouponExpireShardIdle`：`sum by (db) (increase(coupon_expire_db_runs_total[10m]))` 每个库都大于 0。
- 手工跑 `coupon expire` 返回 `{"expired":0}`。
- 告警在条件消失后自己恢复。

## 怎么人为触发它

都没有验证过：

- `CouponExpireFailing`：把开关关掉，`scripts/cluster/degrade.sh coupon coupon_expire off`，约 20 分钟后响（10 分钟的窗口里没有一轮成功，再加 10 分钟的 `for`）；改回 `auto` 后下一轮成功就恢复。或者从库里占住互斥锁：在 `mysql-main` 上开一个会话执行 `SELECT GET_LOCK('coupon-expirer:coupon_db_0', 0), GET_LOCK('coupon-expirer:coupon_db_1', 0)` 并保持连接（两个分片库的锁都要占，只占一个不够），各实例每一轮都是 `skipped`。
- `CouponExpireShardIdle`：只占一个库的锁，例如 `SELECT GET_LOCK('coupon-expirer:coupon_db_1', 0)` 并保持连接，约 20 分钟后响（`db="1"`）；断开连接后下一轮恢复。
- `CouponExpireStalled`：需要有券超期 15 分钟以上而任务在跑却追不上，正常的数据量下造不出来；可以先关掉开关、等一批券到期超过 15 分钟，再打开开关并把每轮的量压得很小（现在没有这个配置项）。更简单的是只验证规则本身（`make rules-test` 的 c1、c2）。

故障注入动手前要先登记到阶段计划（[phase-8-coupon.md](../plan/phase-8-coupon.md)）。

## 历史

（还没有真的响过）
