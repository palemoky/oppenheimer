# 阶段 8（优惠券）的进度摘要

2026-12-19 开始，主体 12-21 做完，12-22、12-23 补做了留下的问题。做的是券服务：单券整条链路（8a）和叠加、退款、过期、分片、抢券（8b）。
逐次会话的断点没有保留，要查用 `git log -- docs/PROGRESS.md`。每一项做了什么看[计划文件](../plan/phase-8-coupon.md)。

## 做成了什么

- **8a 单券链路**（[设计 8a](../design/8a-coupon.md)，[ADR-0066](../adr/0066-coupon-as-third-resource.md)）：领券、锁定、核销、释放，order 接入、对账、e2e，部署到集群。
  - 订单对外给出失败原因码 `Order.fail_reason`。
- **叠加与最优券**（[设计](../design/8b-coupon-stacking.md)，[ADR-0067](../adr/0067-coupon-stacking-by-layer.md)）：店铺、平台两层，每层最多一张；几张券一个事务全锁或全不锁；推荐是只读的试算，最优组合用枚举。
- **退款分摊**（[设计](../design/8b-coupon-refund.md)，[ADR-0068](../adr/0068-refund-as-entity-cumulative-proration.md)）：退款是订单下的独立实体，订单和支付单状态不动。
  - 金额按“累计应退减已退”算；钱走事件，各方按 `refund_id` 幂等；整单退完时退券，不回库存。
- **过期与提醒**（[设计](../design/8b-coupon-expiry.md)，[ADR-0069](../adr/0069-coupon-expiry-lazy-check-plus-sweeper.md)）：能不能用仍读时判断，任务只把状态落成 `EXPIRED`；提醒经本地消息表发出。
- **用户券表分片**（[设计](../design/8b-coupon-sharding.md)，[ADR-0070](../adr/0070-coupon-sharding-batch-quota-per-slot.md)）：8 个 slot、2 个分片库加 1 个全局库。
  - 只有领券跨库：批次库存按 slot 分配额，领券仍是本地事务。迁移时停写 32 秒。
- **抢券三版**（[小结](../notes/8b-coupon-claim.md)），每秒领到：
  - 第一版（每张券一个事务）200 到 330，先到头的是每个 slot 的配额行，不是 CPU；对照组（改全局行）只有 16 到 32。
  - 第二版（[设计](../design/8b-coupon-claim-v2.md)，[ADR-0072](../adr/0072-coupon-claim-gate-then-batch-landing.md)，Redis 闸门放行、Kafka、批量落库）逐条语句 690 到 800，瓶颈是往返次数。
  - 改多行语句后 2000 到 2300，瓶颈移到入口。
  - 全部轮次和故障实验零超发。
- **故障实验**（每秒 400 人次）：
  - 杀 coupon 的 Pod 零错误零丢失；`redis-gate` 切主约 12 秒 503、零丢失。
  - 清闸门的键丢 7 人、零超发。
  - 核销途中断库、断 Kafka：恢复后一分半钟内追上，对账差异 0。
- **闸门内存**（[ADR-0073](../adr/0073-coupon-gate-memory-watermark-and-unload.md)）：70% 停止受理 gated 批次（低于 order 的 85%，先停领券）；领取结束 1 小时后卸掉批次。
  - 集群上核对过卸载：内存从 66.9% 回到 17.8%。
- **补做的三个问题**（小结第 8 节）：
  - 过载时调闸门慢，是 `redis-gate` 在满载节点上抢不到 CPU；改大连接池没有用。给它提 requests 放不下，主人定了不动。
  - 强杀闸门主库仍是零丢失（切换 7.4 秒）。
  - gated 批次断库 3 分钟丢 10921 人，改后重做一个没丢（[ADR-0082](../adr/0082-coupon-reaper-waits-for-landing.md)、[ADR-0083](../adr/0083-mysql-tcp-retries2.md)）。
- **本机测试**：`make test` 改用内存盘上的 `mysql-test`（端口 3307），order 的 `internal/service` 包从 814 秒降到 38 秒。

## 发现的问题和教训

- **过载悬崖**：gateway 到 coupon 的并发上限调高后，过了每秒 2000 放行塌到 550 到 975 且不恢复。
  - 根因是正反馈：闸门调用超时但 Redis 已执行，留下孤儿占用，触发背压；被拒请求照样跑受理脚本。
  - 修法：超时 1 秒后核对，占用在、没被认领就补发消息。不选“归还”，否则带同一个键重试的人会丢券。
  - 代价：有 27751 个收到 503 的人其实领到了券。
- **闸门丢数据后的偏差要能收敛**：库拒掉的占用用 `Reject` 而不是 `Abort`，否则放行和拒绝没有尽头。
- **分片配额**：要在落库事务里数清楚条数后，按累计目标值去要；事前估会多要，留在某个 slot 上发不出去。
- **并发领券死锁**：没有配额时事务回滚，撤掉了 `INSERT ... ON DUPLICATE KEY` 插入的行；领券改成快慢两条路。
- **`mysqlx.InTx`**：时限在事务中间或提交前到期时错误里没有超时，服务答 `INTERNAL`，会被边车数着摘除；改答降级错误。
- **节点号租约过期答成 500**：断库 20 秒后两个副本被边车摘掉；改答降级错误。
- **迁移锁**：多实例在空库上同时迁移报 `missing zero version migration`；锁改为包住整个 goose 的 `Up`（原因是读源码定的，本机没有复现）。
- **镜像构建不了**：`go.work` 里加了模块，Dockerfile 没有复制它的 `go.mod`。
- **时限要逐跳放宽给调用方**：order 到 coupon 的预算必须长于 coupon 访问库的时限（ADR-0047），改成 3 秒。
- **消费者没有重试上限**：等券服务的一笔订单会停住整个分区，所以 order 给券服务加了熔断器，连续失败 5 次后带券订单直接 `FAILED`。
- **告警的盲区**：断 Kafka 3 分钟上万笔订单的券状态落后，没有告警响；之后加了 `CouponSettleLagging`（[runbook](../runbooks/consumer-blocked.md)）。
- **熔断器停在半开会一直响**：`BreakerOpen` 对 `coupon` 只看“打开”。
- **查日志**：`kubectl logs` 只给当前日志文件，压测时几分钟就轮转；按时间段查要去 Loki。
- **对账代价**：`refund/paid` 在支付单一侧是全表扫描（573 万行约 4 秒），设计里没有预见到。

## 留下没做的事

- 背压的另外两个改法没有做（`stale` 只在落库心跳也停了时才算、判断挪到脚本前面）。
- `CLAIM_MAX_QUEUE` 默认 2000 按逐条语句时的吞吐偏大，多行语句后没有依据去定。
- 第一版批次上的杀 Pod 没有做。
- 退款对账没有做的几条见[设计 8b（二）](../design/8b-coupon-refund.md)第 8 节。
- `scripts/cluster/loadtest.sh recon` 不带券的库，跑不了 `-pairs coupon`。
- 没有在集群上验证过：
  - `CouponSettleLagging`、`CouponExpireShardIdle` 真的触发。
  - 闸门内存水位真的拒绝。
  - 滚动途中新旧版本并存时的带券订单和退款。

## 主人定过、以后仍然要遵守的决定

- 券服务不在时领券答 503 `UNAVAILABLE` 不改（gateway 对所有下游一致）。
- 熔断器打开时那条消息多等一次退避（分区停 3.6 秒）不改。
- 没配 `COUPON_ADDR` 时带券的订单保持受理时拒绝。
- 券服务的熔断器保留（ADR-0066 的补充）。
- 删集群上的旧表这类破坏性操作，动手前在计划里登记并和主人说一声。
