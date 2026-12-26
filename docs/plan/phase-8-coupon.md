# 阶段 8：优惠券

**目标**：加入优惠券业务，练习更复杂的多资源一致性（订单、库存、券三方）。
**说明**：2026-12-19 细化过一次，分成 8a 和 8b；8b 的各项动工前再细化。

## 任务

2026-12-19 细化成两段（[设计 8a](../design/8a-coupon.md)，主人 12-19 确认，八件事都按建议）。原来的十条里程碑都还在，只是分到了两段里。

### 8a 单券的整条链路

- [x] 设计经主人确认，取舍写 ADR（[ADR-0066](../adr/0066-coupon-as-third-resource.md)，2026-12-19）
- [x] proto 和 OpenAPI（主线上串行改）：`coupon.v1`；下单请求和 `Order` 加券号、优惠金额；gateway 的“领券”“我的券”（2026-12-19）
  - `coupon.v1` 有五个 RPC：`Claim`、`ListUserCoupons`、`Lock`、`Redeem`、`Release`。后两个平时由订单事件触发，RPC 留给对账的修复和测试。
  - 订单：下单请求和 `order.submit` 的消息加 `user_coupon_id`；`Order` 加 `user_coupon_id`、`discount`，明细加每行的 `discount`。
  - gateway：`POST /api/v1/coupon-batches/{batch_id}/claim`、`GET /api/v1/coupons`；coupon 是可选的下游（没配 `COUPON_ADDR` 时这两个接口答 503 `FEATURE_DISABLED`，和 location 同一个做法），各有一个开关和默认的按用户限额。下单只是把券号带给 order。gateway 模块的 `make lint test` 通过。
  - 和设计不一样的一处：券不能用的订单，`FAILED` 的原因直接用券服务给的那一个（`COUPON_NOT_FOUND`、`COUPON_ALREADY_USED`、`COUPON_EXPIRED`、`COUPON_NOT_APPLICABLE`），不合并成一个。`COUPON_UNAVAILABLE` 这个名字留给“券服务不可用”的降级原因码，和别的服务的 `*_UNAVAILABLE` 一致。
- [x] `services/coupon` 骨架：模块、迁移、`coupon_db` 进本机 compose 和 `Makefile`（2026-12-19）
  - 模块 `services/coupon` 进了 `go.work`；迁移 `migrations/00001_init.sql`（六张表）。
  - 进程入口 `cmd/coupon`：gRPC（默认 `:9088`）、内部端口（`:8088`）、`order.events` 的消费者（组 `coupon.order-events`，普通错误一直重试、死信只收标成永久的）、券号的节点号（没设 `WORKER_ID` 时从自己的库里租）。
  - `make up-core` 建 `coupon_db`；`scripts/run-local.sh` 启动它（`WORKER_ID=4`）。
  - 本机冒烟：用子命令建了一个“满 100 减 20”的模板和一个 2 张的批次，起服务，三个用户各领一次：两个领到、第三个 `COUPON_SOLD_OUT`，第一个用户同一个键再领拿到同一张；锁定算出减 2000（两行摊 1500 和 500），“我的券”显示锁定和订单号，释放后回到可用。库里 `claimed` 2、券 2 行。
  - **本机的 gateway 和 order 还没有配它的地址**（边车的出站路由和 `COUPON_ADDR` 在 order 接入时一起加），所以经 gateway 的两个接口在本机答 503 `FEATURE_DISABLED`。
- [x] 数据模型：券模板、券批次、用户券、每人限领的计数、锁定记录、流水（设计第 3 节）（2026-12-19，`migrations/00001_init.sql`、`internal/store`）
  - 模板建好之后不改（用户的券按 `template_id` 读规则），所以服务里缓存模板和批次不用失效。
  - `user_coupon.claim_key` 用二进制的排序规则（`utf8mb4_0900_bin`）。测试里撞出来的：库默认的规则不分大小写，`kA` 和 `ka` 会被唯一键当成同一个幂等键，第二个请求拿到第一个键的券。**订单表的 `idempotency_key` 是默认规则，有同样的隐患**（闸门里按字节比、库里不分大小写），没有动，记在这里。
- [x] 券类型：满减、折扣、无门槛；适用范围与有效期；建模板和批次的命令行工具（2026-12-19）
  - 三种类型、三种范围、两种有效期（固定起止、领取后若干天）在规则、表和服务里都有。
  - `coupon template ...`、`coupon batch ...`（`cmd/coupon/admin.go`），输出一行 JSON。只能建，不能改也不能删：模板改了等于改了已经发出去的券。金额的单位是分。
- [x] 金额计算与分摊（设计第 6 节），完整的表驱动测试（2026-12-19，`services/coupon/internal/rule`）
  - 纯计算，不碰数据库。优惠取三个数里最小的：规则给的（面额，或按比例向下取整再封顶）、适用商品的金额、整单减 1 分；结果不大于 0 算不适用。
  - 分摊用最大余数法，余数相同的前面的行先得。乘法用 128 位（`math/bits`），接近 `int64` 上限的金额也不溢出。
  - 测试：33 个成功的用例（门槛边界、封顶、取整、余数、三种范围），9 个不适用，5 个订单不合法，规则自洽性 8 正 22 反；另有两万组随机的规则和订单核对五条恒等式（分摊之和等于总优惠、每行不超过自己的金额、范围外的行为 0、总优惠在 0 和整单之间、不低于门槛）。带 `-race` 通过，lint 0 问题。一次计算约 100 纳秒。
  - 定下来的一个行为：无门槛券的面额比订单大时不拒绝，减到“整单减 1 分”为止。
- [x] 领券第一版：MySQL 条件更新防超发、每人限领，幂等，Redis 预筛；并发测试（带 `-race`）零超发、不超限领
  - **Redis 的预筛定了不单独做**（2026-12-22 补记，勾掉这一项）：领券第二版的设计（[8b（五）](../design/8b-coupon-claim-v2.md) 第 8 节“这次不做”，主人 2026-12-20 确认的）里写明“8a 留下的 Redis 预筛不再单独做：`gated` 就是它的完整版；`direct` 的批次照旧不碰 Redis”。第一版没有它时热点行撑到每秒 200 到 330 张（8b 压测），第二版到每秒 2000 出头。
  - 做了的（12-19，`internal/service/claim.go`）：一个事务里五步：锁住用户在这个批次的计数行、按幂等键查重、用户的已领数条件加一、插券和流水、批次的已领数条件加一。**批次那一行放在最后**，热点行的锁只占一条更新加提交的时间。
  - 并发测试（带 `-race`，关掉死锁重试，连跑 5 遍通过）：200 人抢 50 张正好 50 人领到；一个人 40 个键同时领、上限 3 张正好 3 张；同一个键 30 次同时发只领到一张。每个测试都核对 `coupon_batch.claimed` 等于券的行数。
  - 和设计不一样的一处：领完之后“不进数据库”没有用 Redis，而是进程里记一个“这个批次领完了”的标记。已领数只增不减，领完不可逆，这个标记不会错，也不用同步。领完之前的那一段（所有请求都进数据库、在批次那一行上排队）没有预筛。
  - 没做的：Redis 的预筛（只对领完之前的那一段有用）。建议留到 8b 压测之后：先看没有它的时候热点行撑到多少，那才是要和库存闸门比的数。
- [x] 锁定、核销、释放：`coupon.Lock`（按订单号幂等、空回滚、防悬挂），订单事件的消费者（2026-12-19；消费者对着真的 `order.events` 是在 e2e 里跑通的，见下面 e2e 那一项）
  - 做了的（12-19，`internal/service/lock.go`、`events.go`）：三个操作都先拿订单的锁定记录（`coupon_lock`）的行锁，再动券，次序固定。`Lock` 被拒绝时事务回滚，不留记录；`Release` 找不到记录时留一条“已释放”挡住迟到的 `Lock`。核销和释放的条件更新里带着订单号，只有占着券的那笔订单能动它。
  - 并发测试（带 `-race`，关掉死锁重试，连跑 5 遍通过）：30 笔订单抢一张券正好一笔成功；同一笔订单 20 个 `Lock` 同时到拿到同一个结果；`Lock` 和 `Release` 抢同一笔订单 40 轮，结局都是“已释放、券可用”；核销和释放抢同一笔订单 40 轮，两张表的结局一致。
  - 和设计不一样的一处：**订单事件加了 `user_coupon_id`**（设计里写的是“订单事件不用改”）。没有它的话，券服务要为每一笔没用券的订单查一次库，还要给每一笔取消和关单的订单留一条“已释放”的记录。order 发事件时要带上它（order 接入那一项）。
  - 消费者在进程入口里接到了 Kafka 上；还没有对着真的 `order.events` 跑过（order 还不发带券号的事件）。`Lock` 和 `Release` 的竞态测试里 `Lock` 先到的只占 40 轮里的 1 轮（`Lock` 多一次读），两个方向都覆盖到了，但不均匀。
- [x] order 接入：`advance` 里锁券，`MarkReserved` 写优惠和券号，新的原因码；订单表和归档表加列，归档和 CDC 的列清单跟着改（2026-12-19）
  - **表**：热库迁移 `00006_coupon.sql`（`orders_S` 加 `user_coupon_id`、`discount_amount`，`order_items_S` 加 `discount_amount`，都写明 `ALGORITHM=INSTANT`，做不到就报错、不悄悄重建表）；冷库迁移 `migrations_archive/00002_coupon.sql`（压缩行格式不支持 `INSTANT`，会重建表）。归档的 bundle 和摘要带上新列（摘要的版本从 v1 换成 v2，摘要不落盘，不用迁移）；对账的两处列清单（热对冷的 `pairs.go`、CDC 映像对从库和冷库的 `changes/targets.go`）加了新列。CDC 自己按列名带出整行，不用改。
  - **受理**：券号算进请求哈希（同一个幂等键换了券是 `IDEMPOTENCY_KEY_REUSED`），`order.submit` 带券号。受理不查券，只挡三种“明知道落库会失败”的：没配 `COUPON_ADDR` 或开关 `coupon` 关着（503 `FEATURE_DISABLED`）、券服务的熔断器开着（503 `COUPON_UNAVAILABLE`）。
  - **落库**（`internal/service/coupon.go`）：`Reserve` 成功、定好价之后调 `coupon.Lock`。券不能用走 `failAdvance`，原因是券服务给的那一个；应付写“商品金额减优惠”，优惠和每行的分摊一起写。order 不重算优惠，只核对答复（是这张券、同一个币种、优惠在 0 和商品金额之间且不取两端、每行都有分摊且不超过这一行、加起来等于总优惠），不满足的进死信。
  - **事件**：订单的每一条状态事件都带券号。`paid` 从事务里锁住读出的订单行取；取消、关单、置为失败这三个是不先读订单的条件更新，更新成功后在同一个事务里按主键读一次券号（`Tx.UserCouponID`），统一在 `transition` 里做，不靠各个调用方记得填。
  - **边车和时限**：本机 `deploy/envoy/order.yaml` 加 `to_coupon`（15185，3 秒）、`gateway.yaml` 加 `to_coupon`（15086，3 秒），`scripts/lib/sidecar.sh`、`run-local.sh`、compose 的端口跟着加。进程里是 3 秒加 500 毫秒；测试核对两处一致，并且 `Reserve` 和 `Lock` 两跳都等满之后在一条消息的 10 秒时限里还剩至少 3 秒。**order 到 coupon 这一跳起先写的是 2 秒，部署前改成了 3 秒**：coupon 访问自己的库的时限是 2 秒，调用方的路由必须比它长（ADR-0047），否则库挂住时边车先截断，coupon 被算成 5xx 摘除。原来没有测试核对这一条，现在 coupon 有了（`TestDBTimeoutIsShorterThanRoutes`，读集群的 `mesh/coupon.yaml`）。
  - **和设计不一样的一处：券服务有一个熔断器**（ADR-0066 的“2026-12-19 补充”）。设计第 5 节写“`Lock` 结果不明时订单留在 `CREATING` 等重试”，又写“coupon 挂了只影响带券的订单”。这两句在现有的消费者上不能同时成立：落库的消费者对普通错误没有重试上限，一条消息原地重试时整个分区是停住的，后面不带券的订单也跟着等；而且失败会喂给落库健康，几次之后所有下单都被拒绝。现在的做法：熔断器关着时照设计重试（抖一下的订单重试一两次就过去）；连续失败 5 次打开之后不再调用，带券的订单直接置为 `FAILED`（`COUPON_UNAVAILABLE`），分区继续走，受理同时开始拒绝带券的请求；结果不明不报给落库健康。打开时把订单置为失败是安全的：`failed` 事件带着券号，券服务据此释放，没有锁定记录就留下标记挡住迟到的 `Lock`。
  - **没有做 / 要知道的**：
    - 还没落库的订单（从闸门的占用合成的 `CREATING`）查出来不带券号：占用里没有存它。落库之后就有了。
    - 订单表没有给优惠加 `CHECK` 约束（加约束不是 `INSTANT`）。
    - 受理和落库不在同一个实例上时，熔断器各看各的：没有分到分区的实例不会在受理时拒绝，那些订单落库时被置为失败。
    - **部署的先后**：新的 order、recon、归档任务都会读新列，表要先加列。order 启动时自己跑迁移（热库是 `INSTANT`，只要一次很短的元数据锁）；冷库的那一份会重建表，集群上执行前先看表的大小。gateway 的这一版要等 order 的这一版上了之后再部署，否则带券的下单请求里的券号会被旧的 order 忽略。这些都在“部署到集群”那一项里，先登记、先问。
  - 测试（带 `-race`）：`coupon_test.go` 17 个用例，覆盖成功和金额、支付时按应付核对、取消和关单后退券、五种券不可用、结果不明后重试（三种）、`Lock` 成功但订单超时失败、释放先于锁定、熔断器的打开和恢复、十二种不合法的答复；并发四组（24 笔订单各用各的券乱序重复投递、16 笔订单抢同一张券正好一笔成功、同一条消息 8 路同时处理券只锁一次、取消和重复投递抢同一笔订单）。store 层补了新列的读写和归档摘要。order、recon 两个模块 `make lint test` 通过。
- [x] 把券纳入对账：订单对券、券对订单、批次计数（设计第 7 节），差异可修（2026-12-19，`services/recon/internal/recon/coupon.go`、`pairs.go` 的 `coupon()`）
  - 用法：`make recon RECON_ARGS="-pairs coupon"`（要 `COUPON_DSN`，`scripts/recon.sh` 已经带上）；修复加 `-repair`，要 `COUPON_ADDR`。这一对不在默认的几对里（集群上还没有券服务），要显式给出。
  - **设计里的两对合成了一个比对**（`coupon`），写法和库存那一对一样：订单侧只取带券的 `PENDING_PAYMENT`、`PAID`（热库加冷库），券侧只取 `coupon_lock` 里 `LOCKED`、`REDEEMED` 的，两侧都把“已释放”投影成“没有这一行”。“只在左”是订单占着券而券服务里没有；“只在右”是券被一笔不存在或者已经结束的订单占着（“订单取消了券没退”）；“两边不同”是付了款没核销，或者券号、金额、用户对不上。
  - 多加一个比对 `coupon/held`：券服务自己的两张表（`coupon_lock` 对 `user_coupon`）。用户看到的是 `user_coupon`，上一个比对看的是 `coupon_lock`。`user_coupon` 上没有订单号的索引，这一侧每一层是一次全表扫描（框架本来就支持）。
  - **计数核对**：批次的已领数对券的张数、对总量；每人的已领数对他的券的张数、对每人限领；有券而没有批次或者计数行。四条聚合语句在同一个只读的可重复读事务里跑，看到同一个快照，正在进行的领取不会被报成差异。代价和券的总数成正比，8b 压测时看要不要改成只核对最近有领取的批次。
  - **修复**（`CouponRepairer`）：只修订单对券那一个比对里复查后确认的差异，读主库上订单此刻的状态，已支付的重放核销，已取消、已关单、下单失败的重放释放。**走券服务的 gRPC，不直接写它的库**。不修、写进报告留给人看的：订单库里没有这笔订单（可能是连错了库，释放不可逆）；订单还在待支付而券服务里没有锁定；券服务拒绝（已支付而锁定已释放、已取消而券已核销）；金额或券号对不上。
  - 测试：比对 17 种改动（三种做法各比一遍）、修复 4 组、计数 8 组，带 `-race` 通过。**对着真的券服务演练过一次**（本机，e2e 留下的数据）：把一笔已支付订单的券改回“锁着”、把一笔已关单订单的券改回“被它占着”，对账报 `mismatch=1 only_right=1`，`-repair` 之后 `redeemed=1 released=1 fixed=2 remaining=0`，流水里各多一条核销和释放。
  - 没做：常驻的核对（`watch-*` 那一类，报成指标）没有加券；集群上的 `recon-daily` 2026-12-20 带上了这一对（主人定的；`deploy/cluster/recon/cronjob.yaml` 加 `coupon` 和 `COUPON_DSN`，`recon-hourly` 不带）。两个 CronJob 的镜像跟着换成 `b08e397-p4`（原来是 `4cf911d`）。下发后手工跑了一遍全量：4 分 55 秒，八个比对和券的计数差异都是 0，订单对券那一遍 20 秒。
- [x] e2e：带券下单后支付、取消、关单、券不可用四条路径（2026-12-19，`test/e2e/coupon_test.go`，`make e2e` 全部通过，走的是边车）
  - 五个用例：支付（应付是减后的数、支付单按它扣款、券核销、核销后的券再用会失败）；取消（券被占着时第二笔订单失败、取消后券退回并且真的能再用）；关单；券不可用三种（不到门槛、别人的券、不存在的券；库存和券都不留占用）；同一张券同时下 4 笔正好成 1 笔。每个用例的终点都核对订单、库存、券三方。
  - 模板和批次用 `coupon` 可执行文件的子命令建（`E2E_COUPON_BIN`、`E2E_COUPON_DSN`，`scripts/e2e.sh` 设）；没有设时这些用例跳过，所以集群上的 e2e 在券服务部署之前不受影响。
  - 顺带修了一处：`scripts/e2e.sh` 没有建 `e2e_coupon_db`，券服务合进来之后 `make e2e` 其实起不来。
  - **订单对外给出失败的原因码**（12-19 主人同意后加的）：`Order` 多一个 `fail_reason`（proto 的字段 11、OpenAPI 的 `Order.fail_reason`），只在 `failed` 时出现，取值和错误响应里的 `reason` 是同一套码。先答 202、后来才失败的订单，客户端靠它知道是库存不足还是券不能用。用例改成从查询接口核对原因码，不再读订单表。
- [x] 部署到集群（chart、`coupon_db`、边车的路由和时限、订单表在线加列）（2026-12-19，主人同意后做的）
  - **清单**（都入库）：`deploy/cluster/services/coupon.yaml`（两个副本，资源先照 payment 的数，没有压测过）；`deploy/cluster/mesh/coupon.yaml`（gateway 和 order 到 coupon 的路由都是 3 秒、不重试，并发上限和摘除照 payment 的）；`mesh/security/policies.yaml` 加 `coupon-callers`（只放行 gateway 和 order）；`mysql-main.yaml` 的 `databases` 加 `coupon_db`；order 和 gateway 的 values 加 `COUPON_ADDR: coupon:9088`；`services.sh` 的服务清单加 coupon（排在 order 前面），`images.sh` 加 coupon 的镜像。e2e 那一套也跟着有了 coupon（`e2e_coupon_db`、`e2e/coupon.yaml`、`loadtest-empty/coupon.yaml`），集群上的 e2e 这次没有跑。
  - **次序**（每一步做完核对再做下一步）：
    1. 动之前只读地看：冷库三张表是空的（0 行），重建表是瞬间的事；现在跑的镜像（`289bbed-p4`）是本分支的祖先。
    2. `mysql-main` 的 release 升级一次，只为了让建库的 hook 建出 `coupon_db` 并授权。升级前用 `helm template` 和 `helm get manifest` 比，确认 StatefulSet 没有变化、不会滚动。
    3. 构建镜像：coupon、order、gateway、recon，带 `GO_TAGS=faults`（tag 带 `-p4`，和集群上现在的一样；部署时不带 `GO_TAGS`，不挂启动开关的 Secret）。
    4. `services.sh deploy coupon order gateway`：脚本按依赖顺序先 coupon、再 order、最后 gateway，滚动前先下发流量规则和访问控制。order 的新 Pod 启动时自己跑迁移：热库是 `ALGORITHM=INSTANT`，只要一次元数据锁；冷库由后台的迁移任务做。滚动期间旧的 order 还在读写同一批表，它的语句都写明了列名，多出来的列不影响它。gateway 最后上，保证带券的请求不会落到不认识券号的 order 上。
    5. 核对：两个订单库和冷库的新列都在；coupon 两个副本就绪、消费者组在消费 `order.events`；探针的下单没有中断；从入口走一遍“领券、带券下单、支付、券核销”和“带券下单、取消、券退回”。
  - **回退**：gateway 和 order 的 values 里删掉 `COUPON_ADDR` 再滚动（带券的请求答 503 `FEATURE_DISABLED`，不带券的照常），或者把镜像退回 `289bbed-p4`。新加的列留着：旧版本的语句写明了列名，不受影响。`coupon_db` 和 coupon 的 release 留着无害。
  - **这次不做**：`recon-daily` 带上券这一对、coupon 的看板和告警、8b 的压测。
  - **结果**（12-19 13:00 到 13:15 UTC）：
    - `mysql-main` 升级后只有建库的 hook 和备份的库清单变了，StatefulSet 没有滚动；`coupon_db` 和授权在主库和从库上都在。
    - 镜像 `ee89a38-p4` 构建通过：Dockerfile 补的那一行（复制 `services/coupon/go.mod`）是对的。
    - coupon 先上，两个副本就绪后分到了 `order.events` 的分区。order 滚动时新 Pod 自己跑了迁移：两个订单库各 12 个新列（4 张订单表各 2 列、4 张明细表各 1 列），主库和从库都在；冷库 3 个新列，迁移用了 2 秒。gateway 最后上。渲染结果和线上的 release 比过，只差镜像 tag 和 `COUPON_ADDR`；流量规则和访问控制只有新增。
    - 滚动期间探针每分钟 60 次下单都成功，三个服务的日志里没有新的警告和错误，告警只有 Watchdog。
    - 从入口冒烟（`api.oppenheimer.test`，用户 88000001，SKU 1002，满 100 减 20 的券）：领券后是 `available`；带券下单应付 10900、优惠 2000，券 `locked`；支付后订单 `paid`、券 `redeemed`。第二张券下单后取消，券回到 `available`。拿已核销的券再下单，订单 `failed`，`fail_reason` 是 `COUPON_ALREADY_USED`。第三次领券答 409 `COUPON_CLAIM_LIMIT_REACHED`。
    - 没有验证的：券服务挂掉时熔断器在集群上的行为（要做故障注入，另行登记）；带券下单的吞吐（8b）。
- [x] 在集群上验证券服务的熔断器（2026-12-19；主人定了保留熔断器，同意做这次验证）
  - **做法**：把 coupon 的 Deployment 缩到 0 个副本（`kubectl scale`），几分钟后缩回 2。不用 Chaos Mesh，不发压，只有手工发的几笔带券订单受影响；探针的订单不带券。告警只发给 `alertsink`，诊断 Agent 的 webhook 关着，不会触发它（不花模型的钱）。
  - **要看到的**：券服务不在时，带券的订单先重试几次、熔断器打开后被置为 `failed`（`COUPON_UNAVAILABLE`），之后带券的请求在受理时被拒绝（503）；同一段时间里不带券的订单照常落库（探针每分钟 60 次不掉）。缩回去之后带券下单恢复，失败订单占过的券是可用的。
  - **没有覆盖的**：“活着但慢”（每次等满 3 秒）这种情况要注入延迟，这次不做。
  - **结果**（13:21:14 到 13:21:59 UTC，coupon 不在约 40 秒）：
    - 头两笔带券的订单各落在一个 order 实例上：先答 202，各重试 5 次（退避从 0.1 秒到 1.8 秒），3.6 秒后变成 `failed`，`fail_reason` 是 `COUPON_UNAVAILABLE`。两个实例的日志里各有一行 `dependency breaker opened`（`coupon`）。
    - 之后的 5 笔带券请求：4 笔在受理时被拒绝（503 `COUPON_UNAVAILABLE`，提示“不带券下单或者用同一个幂等键重试”），1 笔先答 202、0.5 秒后失败。这一笔正是 ADR 里写的代价：受理它的实例熔断器正在半开，落库的实例熔断器开着。
    - 同一段时间里每 1.5 秒发一笔不带券的订单，共 10 笔，全部在 0.52 到 0.55 秒内落库，和平时一样；探针每分钟 60 次没有失败。
    - 缩回 2 个副本之后第一笔带券的订单就成功了（应付 10900、优惠 2000）。失败的那三笔订单用过的券都是 `available`。除 Watchdog 外没有告警。
    - 看到的两件小事，没有改：熔断器是第 5 次失败时打开的，但那条消息还要等完自己的退避（1.8 秒）才被置为失败，所以分区停了 3.6 秒而不是 1.8 秒；券服务不在时领券接口答的是 503 `UNAVAILABLE`（边车的原话 `no healthy upstream`），不是带原因码的降级错误。
    - 测试用的订单都取消了。库里多了用户 88000002、88000003 各两张可用的券（批次 1，12-20 过期）。
    - **验证之后留下一条在响的告警，下一次会话才发现**（12-19 14:00 UTC）：`BreakerOpen`（order 的 `coupon`）从 13:23 响到 14:01。一个 order 实例（`68b45`）的熔断器 13:21:59 进了半开，之后 39 分钟没有闭合。原因：半开是受理那一侧的 `admitCoupon` 申请放行时触发的（拿到名额立刻按 `Ignored` 还回去），而探测的结果要等一笔带券的订单**落库落在这个实例上**才有；恢复后的那一笔落在了另一个实例上，之后再没有带券的订单。半开时受理是放行的，所以这段时间带券下单没有受影响，只是告警一直响（规则写的是状态大于等于 1）。
    - 处理：14:01 UTC 用用户 88000002、88000003 各下一笔带券的订单再取消，其中一笔落在 `68b45` 上，熔断器闭合；四张券仍然是可用的。**没有改代码和规则**，要不要改见进度文件“等主人定的”：流量很少的依赖，半开可以停很久。

- [x] coupon 的看板和告警（2026-12-19，主人同意后提交并下发到集群）
  - `ServiceMetricsMissing` 的服务清单加了 coupon（这条规则按清单显式地查，加服务时要跟着加，8a 部署时漏了），测试的输入跟着加。
  - 业务总览加了一行“优惠券”四个面板：领券（领到与拒绝的原因）、锁定核销释放、锁券拒绝的原因、锁定的优惠金额。指标名对着集群上的 Prometheus 核对过三个（`coupon_locked_total`、`coupon_released_total`、`coupon_discount_locked_total`）；领券和核销的那几个集群上还没有序列（部署之后没有发生过），名字是按同一个规则推的。
  - `ConsumerNotConsuming` 的消费组清单加了 `coupon.order-events`（这条按组名写死；漏了的话券服务的消费者停了没有告警，券既不核销也不释放），两篇 runbook 里的查询跟着改。
  - 别的告警不用加：`BreakerOpen`、`ConsumerBlocked`、`ConsumerDeadLettered` 都不按服务写死，coupon 自动在里面（`BreakerOpen` 12-19 已经因为它响过）。
  - **`BreakerOpen` 对 `coupon` 只看“打开”不看“半开”**（主人 12-19 定的，起因见上面“在集群上验证券服务的熔断器”那一项的末尾）：条件是“此刻是打开的，或者最近 5 分钟里转到打开的次数在涨”。第一版写的是用子查询数状态等于 1 的采样点，规则测试里就错了：打开和半开来回切时，采样点可以正好都落在半开上。只看次数也不行：计数器在进程第一次打开时才出现，`increase` 看不到从无到 1 的那一下。两个测试（停在半开不响、来回切一直响），runbook `breaker.md` 加了一段。
  - 下发（14:18 UTC，`scripts/cluster/monitoring.sh rules` 和 `dashboards`）：三条规则在 Prometheus 里是 `ok`、没有在响；看板的 ConfigMap 里有“优惠券”那一行。
  - **下发后核对时看到 9 条 `DegradeSwitchLeftOff` 在响（gateway，14:09 UTC 起），和这次下发无关**：都是配送和骑手的开关（`nearby_stores`、`delivery_query`、`rider_offline`、`dispatch_accept` 等）。13:08 部署的 gateway 是第一个带阶段 10a 代码的版本，集群上没有 location 服务、没配 `LOCATION_ADDR`，gateway 启动时自己把这些开关关上（阶段 10 计划里写的做法），关满 1 小时告警就响，会一直响下去。没有处理，等主人定（进度文件）。

### 8b 规则、退款、过期、分片、压测

- [x] 下单用券：多券叠加与互斥规则、最优券推荐（2026-12-20 部署到集群后做完）
  - 设计经主人确认（12-19，[设计 8b（一）](../design/8b-coupon-stacking.md)第 10 节八件事都按建议），取舍在 [ADR-0067](../adr/0067-coupon-stacking-by-layer.md)。
  - [x] `rule` 的纯计算：`CheckStack`、`ApplyStack`、`Best`（2026-12-19，`services/coupon/internal/rule/stack.go`）
    - 表驱动：能不能一起用 16 组；逐层计算 9 组（先后次序、折扣算在减过之后的金额上、各层各自分摊、一行被减到 0、不减到 0 元）；用不上 5 组（指出是哪一张）；最优 13 组（贪心的反例、只能单独用的券、三级平局）。
    - 随机：两万组券和订单核对恒等式（各券的分摊之和、各券之和等于总优惠、每行不超过金额、总优惠在 0 和整单之间、一张券时等于 `Apply`、和传入的次序无关）；四千组对着不剪枝的穷举核对 `Best`。带 `-race` 通过，lint 0 问题。
    - 最坏的情形（两层各 50 张都能用，2600 个组合）一次 0.7 毫秒。
    - 和设计不一样的一处：`Best` 里单独用不上的平台券也不进组合（设计只写了店铺券）。它在组合里看到的各行金额只会更少，不会反而能用；对着穷举核对过。
  - [x] proto 和 OpenAPI（主线上串行，2026-12-19）
    - `coupon.v1`：`CouponLayer`，`CouponRule` 加 `layer`、`exclusive`；`LockRequest` 加 `user_coupon_ids`（原来的 `user_coupon_id` 留着当“只有一张”的写法），`LockResponse` 加每张券各自的优惠；新的 `Quote`（指定的那一组不能用不是 RPC 错误，写在 `selected_error` 里）；新原因码 `COUPON_NOT_STACKABLE`（`errx` 里的常量等 coupon 那一步加）。
    - `inventory.v1`：`GetPrices`（一组 SKU 的单价和商家，最多 100 个）。
    - order：下单请求加 `user_coupon_ids`，`Order` 加 `coupons`（每张券和各自的优惠）。事件：`OrderEvent`、`OrderSubmitted` 各加 `user_coupon_ids`，`user_coupon_id` 仍然填券号小的那一张。
    - OpenAPI：下单请求的 `user_coupon_ids`、`Order.coupons`、券的 `layer` 和 `exclusive`、`POST /api/v1/coupons/quote`。
    - **这几个 RPC 和字段现在只有定义，服务端还没有实现**（`Quote`、`GetPrices` 答 `UNIMPLEMENTED`；coupon 不填 `layer`，对外显示 `unspecified`）。gateway 为了不让规范说的和实际做的不一样，先做了三件事：一张券写在 `user_coupon_ids` 里时照样按 8a 的字段带给 order；两张券答 503 `FEATURE_DISABLED`（现在的 order 不认识新字段，带下去会被悄悄忽略、订单按不用券成交）；试算接口登记了开关（`coupon_quote`）和限额，handler 先答 503 `FEATURE_DISABLED`。order 接入和试算实现时把这两处换掉。
  - [x] coupon：迁移 `00002`（模板加 `layer`、`exclusive`，新表 `coupon_lock_item` 并回填）、`Lock` 多券、`Quote`；并发测试（2026-12-19）
    - **`Lock`**（`internal/service/lock.go`）：券号从两个字段里取（只能给一个，1 到 2 张，不重复），排成从小到大。一个事务里先拿订单的锁定记录，再**按券号从小到大**逐张加锁、检查，然后 `rule.ApplyStack`，都过了才把每张券改成 `LOCKED`、写 `coupon_lock`（合计）和 `coupon_lock_item`（每张券一行，带它在各行上的分摊）。有一张不过，事务回滚，一张都不锁、不留记录。
    - **请求摘要**：只有一张券时写出的字节和 8a 完全一样（升级前锁的订单重放时对得上）；`user_coupon_id` 和只有一个元素的 `user_coupon_ids` 是同一个请求。
    - **核销、释放**：拿到锁定记录之后读明细，按券号从小到大逐张改，有一张对不上就整个回滚。**没有明细的锁定记录**（迁移之后、旧实例退出之前旧版本写的）按“只有 `coupon_lock.user_coupon_id` 那一张”处理，重放也是。
    - **`Quote`**（`quote.go`）：只读，不开事务。取最先到期的 100 张可用的券（多取一张判断 `truncated`），每张单独算、`rule.Best` 出推荐；指定的一组单独读（它可能已经被占或者排在 100 张之外），不能用时答 `selected_error`。“券此刻能不能用”（`unusableReason`）和“`ApplyStack` 的错误是哪个原因码”（`stackError`）两个函数 `Lock` 和 `Quote` 共用；测试里把试算说不能用的每一组交给 `Lock`，原因码相同。
    - **命令行**：`coupon template` 加 `-layer shop|platform`（不给时限一个商家的是店铺券，其余是平台券）、`-exclusive`。
    - 并发测试（带 `-race`，关掉死锁重试，连跑 5 遍通过）：两笔订单要同一对券、次序相反，40 轮每轮正好一笔成功、两张券都在它名下；三笔订单两两共用一张券，成功的订单占的券互不重叠、失败的一张没占；同一笔两张券的订单 20 个 `Lock` 同时到（次序一半相反）每张券只锁一次；`Lock` 和 `Release` 抢同一笔订单 30 轮，结局都是两张券可用。
  - [x] inventory 的 `GetPrices`（2026-12-19，`internal/service/prices.go`）
    - 一条按主键的 `IN` 查询直接读库，答复的次序跟请求走。**不经过库存查询的缓存**（那个缓存存的是 `GetStock` 的答复，里面没有商家），所以库不通时答降级、不答旧数：`stale` 现在恒为 `false`。压测时如果试算的量大，再看要不要给它加缓存。
  - [x] order 接入：请求和哈希、`advance`、订单表加 `coupons` 列、事件（2026-12-19）
    - **表**：热库 `00007_coupons.sql`（`orders_S` 加 `coupons JSON NULL`，`ALGORITHM=INSTANT`）；冷库 `migrations_archive/00003_coupons.sql`（压缩行格式，会重建表）。归档的 bundle 带上这一列，摘要的版本换成 v3。
    - **`coupons` 列怎么读**（`store.orderCoupons`）：落库时写券号（优惠是 0），锁券成功时改成按计算的先后、带各自的优惠。`NULL` 而 `user_coupon_id` 不是 0 的行是旧数据，按“只有那一张、优惠是 `discount_amount`”读。**只有一张券时一律用 `discount_amount`，不看 JSON 里记的**：升级途中新实例落的库、旧实例做的锁券，JSON 里的优惠会停在 0。
    - **受理**：`user_coupon_id` 和 `user_coupon_ids` 只能给一个，最多 2 张、不重复；算哈希前排序，一张券的哈希和 8a 一样。`order.submit` 两个字段都填。
    - **落库**：一张券时发给券服务的仍然是 8a 的字段（还没升级的券服务也认得）。`checkLocked` 多核对：答复里的券正是请求的那几张、不重复，每张减的大于 0，加起来等于总优惠；券服务没有给按券的明细而只有一张券时（旧版本）按总优惠算。`COUPON_NOT_STACKABLE` 和别的“券不能用”一样把订单置为失败。
    - **事件**：`transition` 和 `paid` 都带全部券号（从小到大），`user_coupon_id` 是最小的那张。
    - **部署的先后是 coupon、order、gateway**：两张券的请求由 gateway 放进来，那时 order 必须已经全部是新版本（旧的 order 落库时只认 `user_coupon_id`，会只锁一张）；order 发两张券的 `Lock` 时 coupon 必须是新版本（旧的会答参数不合法，订单进死信）。
    - 测试（带 `-race`）：`coupon_stack_test.go` 8 组（落库和金额、支付后两张都核销、取消后两张都退回并能再用、四种“有一张不能用”、受理的参数、哈希、八种不自洽的答复、六种不合法的消息、12 笔订单消息重复投递的同时取消）；store 层补了两张券的读写和事务里读券号。
  - [x] gateway 的试算接口、recon、e2e（2026-12-19）
    - **gateway**：`POST /api/v1/coupons/quote` 向 inventory 要单价和商家、算出各行金额、交给 `coupon.Quote`；不同商家的商品是 400；`payable` 是商品金额减总优惠。两张券的下单请求原样用 `user_coupon_ids` 带给 order（一张的仍然用 `user_coupon_id`）。
    - **recon**：订单对券多比一列“券号:优惠”的列表（订单侧从 `coupons` 展开，券侧从 `coupon_lock_item` 聚合，两侧没有明细的旧行都退回行上的券号和总优惠）；热对冷的列清单加 `coupons`。`coupon/held` **和设计不一样**：设计写“左边换成 `coupon_lock_item`、一张券一行”，实际键仍然是订单号，右边把 `user_coupon` 按订单号聚合成一行（券号列表；几张券状态不一样或者不是同一个用户的时 `state` 是 0）。这样没有明细的旧行不会被报成差异，修复按订单重放的做法也不用动。新增 6 种两张券的改动，都报得出来。
    - **recon 没做的**：CDC 映像对从库和冷库的那一处列清单（`changes/targets.go`）没有加 `coupons`。映像里 JSON 列的文本和从库里读出来的文本不一定逐字节相同，没有核实过，先不比这一列。
    - **e2e**（`test/e2e/coupon_stack_test.go`，`make e2e` 全部通过）：试算说的应付就是订单的应付，两张券一起锁、支付后一起核销、支付单按应付扣款；取消后两张都退回并能再一起用；同一层的两张，试算答 `COUPON_NOT_STACKABLE`、下单整笔失败、库存和券都不留占用；有一张被别的订单占着，整笔失败、另一张没被占。
  - 顺带修的：**几个实例同时在空库上迁移会报 `missing zero version migration`**（PR #36 的 CI 上 `TestMigrateConcurrentOnEmptyDB` 失败了一次）。goose v3.30.0 的 `Up` 先不加锁地查一次有没有没应用的版本，这一步会建版本表再插 0 号版本；MySQL 的 DDL 隐式提交，两步之间表是空的，拿着迁移锁的另一个实例读到空表就报错。改成迁移锁包住整个 `Up`（`pkg/mysqlx` 的 `migrate`），代价是锁和迁移不在同一条连接上，连接池至少要两条连接。**本机 40 遍没有复现出原来的失败**，原因是读 goose 的源码定的；改完之后迁移的测试连跑 15 遍通过。
  - [x] 部署到集群（`coupon_db` 的迁移和订单表加列）（2026-12-19 23:56 到 12-20 00:02 UTC，主人同意后做的）
    - **登记**（2026-12-20，主人同意按这个次序做）。清单没有改动：新的两个方法走已有的默认路由（gateway 到 inventory、gateway 和 order 到 coupon），访问控制按服务不按方法。
    - **次序**（每一步做完核对再做下一步）：
      1. 动之前只读地看（已看）：冷库三张表 0 行，重建表是瞬间的事；`coupon_db` 只有 1 个模板、9 条锁定记录、6 张用户券；集群上现在的镜像（`ee89a38-p4`、`ba71933-p4`、`289bbed-p4`）都是本分支的祖先。
      2. 构建 coupon、inventory、order、gateway、recon 的镜像，提交 `b08e397`，带 `GO_TAGS=faults`（tag `b08e397-p4`；部署时不带 `GO_TAGS`，和现在一样不挂启动开关的 Secret）。
      3. 一次滚动一个服务，先 `render` 和线上的 release 比，只应该差镜像 tag：coupon（新 Pod 启动时跑 `00002`：模板表加两列、建 `coupon_lock_item` 并回填；滚动途中旧实例新写的锁定记录没有明细，新版本读的时候退回行上的券号）→ inventory → order（热库 `orders_S` 加 `coupons` 列，`INSTANT`；冷库由后台的迁移任务做）→ gateway。
      4. 核对：迁移的版本和新列在主库、从库上都在；探针的下单没有中断；日志没有新的错误；告警只有 Watchdog。
      5. 从入口冒烟：建一个店铺层的模板和批次（`coupon admin`），测试用户领一张店铺券、一张平台券，试算、两张券下单、支付，看两张券都核销；再走一遍取消退券和同层两张被拒绝。用新的 recon 镜像只读地跑一次订单对券（一次性的 Job，不改两个 CronJob）。
    - **回退**：四个服务的镜像各自退回现在的 tag，次序反过来（gateway → order → inventory → coupon）。新加的列和表留着：旧版本的语句写明了列名。回退之前已经用两张券下的单，旧的 coupon 只认 `coupon_lock` 行上的那一张，所以回退前先把这些订单走到终态。
    - **这次不做**：两个 CronJob 和 `recon-changes` 换镜像、带券的压测。
    - **结果**：
      - 镜像 `b08e397-p4`（构建时工作区里只多了本文件的登记，代码就是 `b08e397`）。四个服务的渲染结果和线上的 release 比过，只差镜像 tag。
      - coupon 23:56 滚动：`00002` 在 23:56:06 应用，主库和从库上都在；已有的模板是平台层、可叠加；9 条锁定记录里有券的 5 条都回填了明细，券号和优惠与行上的一致。inventory 23:57、order 23:57（两个订单库各 4 张订单表、冷库 `orders_archive` 的 `coupons` 列主从都在，冷库的迁移不到 1 秒）、gateway 23:58。每个服务的滚动约 20 秒。
      - 滚动期间和之后探针每分钟 60 次下单都成功；四个服务新 Pod 的日志里没有错误，警告只有启动时原来就有的两条；告警只有 Watchdog（00:02 UTC）。
      - 从入口冒烟（SKU 1002，12900 分；新建模板 3、批次 3：商家 1 的店铺券，满 100 减 10，总量 100，每人 3 张，领后 1 天有效）：
        - 用户 88000002 领店铺券；试算不选券时 `best` 就是“店铺券加平台券”，优惠 3000、应付 9900，选这两张时 `selected` 是同样的数，`stale` 是 `false`。
        - 用这两张券下单：订单优惠 3000、应付 9900，`coupons` 是店铺券 1000、平台券 2000，`user_coupon_id` 是券号小的那张；两张券 `locked`。支付单的金额 9900，支付后订单 `paid`，两张券都是 `redeemed`。
        - 用户 88000003：两张平台券一起，试算答 `selected_error` `COUPON_NOT_STACKABLE`，下单后订单 `failed`、`fail_reason` 相同；店铺券加平台券下单再取消，两张都回到 `available`；只带一张券（旧的 `user_coupon_id` 字段）下单再取消，照常。
      - 用新的 recon 镜像一次性只读地跑订单对券（从 `recon-daily` 的模板起的 Job，加 `COUPON_DSN`，`-pairs=coupon -settle=1m`，跑完删了）：`coupon`、`coupon/held` 两边各 2 行、根相同，批次和已领数差异 0。**量到的耗时**：订单那一侧的第一遍用了 20 秒（25 条语句）。两个订单库的订单表合计约 2650 万行、6.4 GB（`information_schema` 的估计值），这一侧按“带券”过滤没有索引，是每张表一次全表扫描；`coupon/held` 那一遍 5 毫秒。`recon-daily` 带上券的代价就是每天多这 20 秒的全表扫描（在主库上）。
      - 没有验证的：滚动途中新旧版本并存时的带券订单（那一分多钟里没有带券的请求）；带券下单和试算的吞吐；有一张券被别的订单占着的情况在集群上没有走（e2e 里有）。
      - 留在库里的：模板 3、批次 3；88000002 一笔已支付的订单（SKU 1002 又卖出 1 件）、两张已核销的券；88000003 三笔失败或取消的订单，三张券都可用。
- [x] 部分退款时的券与金额分摊（2026-12-20 部署到集群后做完，PR #38）
  - 设计草稿写了（2026-12-20，[设计 8b（二）](../design/8b-coupon-refund.md)），主人 12-20 确认第 10 节的八件事都按建议，取舍在 [ADR-0068](../adr/0068-refund-as-entity-cumulative-proration.md)。
  - 写的时候用脚本核对过的（脚本没有入库）：“累计应退减已退”在随机的退款和失败次序下不多退、退完一分不差（20 万组）；设计第 4 节里两个反例的数。
  - [x] 本机实现（2026-12-20，`phase-8b-refund`，没有提交）：`pkg/prorate`；order 的受理和消费 `refund_completed`（迁移 `00008`）；payment 消费 `refund_requested`（迁移 `00004`）；coupon 消费 `refunded`、整单退完时退券（迁移 `00003`）；gateway 两个接口；recon 的 `refund` 对和 `coupon` 对认 `RETURNED`；`scripts/expand.sh`。和初稿不一样的地方在设计第 12 节。
    - 验证：`make lint` 0 问题；各模块 `make test` 通过（order 要带 `GOFLAGS='-timeout=40m'`，`internal/service` 包本机 820 秒，`main` 上是 704 秒）；`make e2e` 通过，含 `TestRefundInTwoStepsReturnsEverything`（两张券的订单 5197 分分两次退，1732 加 3465，退完两张券回到可用、订单和支付单状态不变、库存不退）和 `TestRefundRefusals`；`make test-faults` 通过（第一次 `readmark` 的 `TestStampConcurrent` 失败，那个包没有改过，单独重跑 10 次都过，其余模块重跑通过）。
    - 测试抓到的：0 分的退款走条件更新时 MySQL 报影响 0 行，被当成了“超过收的钱”（改成不走那条语句）。自查发现的：`refunded` 先于 `paid` 到券服务时会进死信（改成先补核销）。
    - 没有做的：对账里 order 库内的三条不变式、“整单退完时补贴等于优惠”、`refund` 差异的修复（设计第 8 节）；主从对账（`replica`）没有带两张退款表；集群上的 e2e。
  - [x] 部署到集群（三个库的迁移，五个镜像，`recon-daily` 加 `refund`）（2026-12-20 05:32 到 05:36 UTC，主人同意后做的）
    - **登记**（2026-12-20，主人 12-20 说“部署到集群”，次序是之前报给主人的 coupon、payment、order、gateway）。服务的清单没有改动：新的 `RequestRefund`、`ListRefunds` 走 gateway 到 order 已有的默认路由，访问控制按服务不按方法；三个消费者订阅的 topic 都没有变。
    - **次序**（每一步做完核对再做下一步）：
      1. 动之前只读地看（已看）：`coupon_db` 迁移到 2、`payment_db` 到 3；`payments` 约 573 万行，加 `refunded_amount` 写明了 `ALGORITHM=INSTANT`；两个订单库各 4 个槽，`00008` 只建表（每个库 8 张）；`coupon_db` 的 `00003` 建一张表、改两处列注释，`coupon_lock` 只有 13 行。集群上现在的镜像（`b08e397-p4`、`289bbed-p4`）都是本分支的祖先。
      2. 构建 coupon、payment、order、gateway、recon 的镜像，带 `GO_TAGS=faults`（tag 是提交号加 `-p4`；部署时和现在一样不挂启动开关的 Secret）。
      3. 一次滚动一个服务，先 `render` 和线上的 release 比，只应该差镜像 tag：coupon（`00003`）→ payment（`00004`；滚动途中旧实例的语句都写明了列名，新列有默认值）→ order（`00008`）→ gateway。退款的入口在 gateway，它最后上，所以前三步途中不会有退款的事件；旧版本的消费者也就不会见到不认识的事件。
      4. 核对：迁移的版本和新表新列在主库、从库上都在；探针的下单没有中断；日志没有新的错误；告警只有 Watchdog。
      5. 从入口冒烟：测试用户用两张券下单、支付，分两次退完，看退款单、支付单的 `refunded_amount`、券的补贴记录和两张券的状态；再走一遍被拒绝的（超过件数、没支付的订单）。
      6. `recon-daily` 的 `-pairs` 加 `refund`，两个 CronJob 换成新的 recon 镜像（`make recon-cron`）；用新镜像一次性只读地跑 `-pairs=refund,coupon`（从 `recon-daily` 的模板起的 Job，跑完删掉）。
    - **回退**：镜像各自退回现在的 tag，次序反过来（gateway → order → payment → coupon）。新加的表和列留着：旧版本的语句写明了列名。回退之前先让已受理的退款走完（`refunds_N` 里没有处理中的）；旧的 coupon 不认识 `RETURNED`（4），整单退完的订单在旧版本的对账里会报差异，所以 recon 的镜像不往回退。
    - **这次不做**：`recon-changes`、`recon-stock`、`recon-totals` 换镜像；退款的压测和故障注入。
    - **结果**：
      - 镜像 `27a2035-p4`（`27a2035` 就是登记这一段的那个提交）。四个服务的渲染结果和线上的 release 比过，只差镜像 tag。
      - coupon 05:32:02 滚动，`00003` 在 05:32:07 应用；payment 05:32:35，`00004` 在 05:32:41 应用（`payments` 573 万行，加列是瞬间的事）；order 05:33:04，两个订单库的迁移到 8、各多 8 张退款表；gateway 05:33:37。版本、新表、新列在主库和从库上都在。每个服务的滚动约 20 秒。
      - 滚动期间和之后探针每分钟 60 次下单都成功（05:25 到 05:36 的 12 分钟都是 60 成功、0 失败）；四个服务新 Pod 的日志里没有错误，警告只有启动时原来就有的三条；告警只有 Watchdog（05:36 UTC）。
      - 从入口冒烟（用户 88000003，SKU 1002 三件，店铺券 1000 加平台券 2000，订单 `922361296070705155`，应付 35700）：
        - 退 4 件答 409 `REFUND_QUANTITY_EXCEEDED`；别的用户来退答 404。
        - 先退 1 件：受理时答 202、金额 11900、`processing`，同一个幂等键再提交答同一张；3 秒后是 `succeeded`，支付单的 `refunded_amount` 是 11900、状态仍是 `succeeded`，两张券仍是 `redeemed`。
        - 再退 2 件：金额 23800，合计 35700 等于收的钱；订单仍是 `paid`；两张券回到 `available`，`coupon_lock` 的状态是 4。再退 1 件答 409（剩 0 件）。
        - `coupon_refund` 四行：平台券 666 加 1334 等于 2000，店铺券 333 加 667 等于 1000。库存没有退（SKU 1002 卖出从 2 变成 5）。
      - `make recon-cron`：两个 CronJob 换成 `27a2035-p4`，`recon-daily` 的 `-pairs` 多了 `refund`。用新镜像一次性只读地跑 `-pairs=refund,coupon -settle=1m`（从 `recon-daily` 的模板起的 Job，跑了两次，第一次的截止时间比冒烟的订单早 20 秒、没有比到它；两个 Job 都删了）：`refund` 两边各 2 行、`refund/paid` 各 1 行、`refund/coupon` 各 2 行、`coupon` 各 3 行、`coupon/held` 各 2 行，根都相同，差异 0。
      - **量到的耗时**：`refund/paid` 的第一遍 3.9 到 4.2 秒，其余两个比对几毫秒。慢的是支付单那一侧：按 `refunded_amount > 0` 过滤没有索引，是 `payments`（573 万行）一次全表扫描，读的是主库。每天一次可以接受；这一点设计里没有预见到。
      - CI（PR #38）：order 的测试 job 5 分 23 秒（加退款之前 4 分 16 秒）。
      - 没有验证的：没支付的订单来退（e2e 里有）；滚动途中新旧版本并存时的退款（gateway 最后上，那段时间没有入口）；整单退完时券已过期的情况在集群上没有走（单测里有）；退款的吞吐。
      - 留在库里的：88000003 一笔已支付、已退完的订单，两张退款单，`coupon_refund` 四行；它的三张券都可用（两张平台券 12-20 13:20 UTC 过期）。
- [x] 券过期处理：批量过期任务、到期提醒（2026-12-20 部署到集群后做完；一条真的提醒 12-21 10:23:57 UTC 发到了 `coupon.events`，见下面“一条真的提醒发出去了”）
  - 设计经主人确认（2026-12-20，[设计 8b（三）](../design/8b-coupon-expiry.md)第 8 节六件事都按建议），取舍在 [ADR-0069](../adr/0069-coupon-expiry-lazy-check-plus-sweeper.md)。
  - [x] proto：`event.v1` 的 `CouponEvent`、`CouponsExpiringSoon`；`api/eventx` 的 `TopicCouponEvents`、`UserKey`、编解码（2026-12-20）
  - [x] 本机实现（2026-12-20，`phase-8b-expiry`，PR #39）
    - **过期**（`internal/service/expire.go`）：`ExpireRound` 先拿 `GET_LOCK('coupon-expirer:<库名>', 0)`，拿不到这一轮跳过；一批先不加锁按 `(status, valid_until)` 找 500 个候选，再在事务里走主键、按券号加锁、重新核对、改成 `EXPIRED`（顺手清 `remind_at`）、每张一条流水。一轮最多 200 批，批间停 20 毫秒。不经过请求路径的熔断器。
    - **提醒**（`remind.go`）：领券时算 `remind_at`（到期前 24 小时；从能用到到期不满 48 小时的是 `NULL`）。`RemindRound` 按 `(remind_at, user_id)` 找到了时间的用户，每个用户一个事务：锁住他到了时间的券、全部清掉 `remind_at`、其中还可用没到期的合成一条 `CouponEvent` 写进本地消息表。
    - **迁移 `00004`**：`remind_at` 列（`INSTANT`）、索引（`INPLACE, LOCK=NONE`）、按同一条规则回填、`outbox` 表（有测试核对它和 `pkg/outbox.Schema` 一致）。
    - **进程**：一个 `worker.Loop`（`EXPIRE_INTERVAL`，默认 1 分钟）先后做过期和提醒；开关 `coupon_expire`、`coupon_remind`（coupon 第一次有 `/degrade`）；Kafka 生产者和 outbox 中继（不加互斥）；启动时建 `coupon.events`。命令行 `coupon expire`。
    - **测试**（带 `-race`，并发的几组关掉死锁重试）：过期 7 组（只动可用的、任务前后 `Lock` 和“我的券”的答案一样、分批和上限、互斥锁被占时跳过、绕过互斥锁 8 个任务同时做 60 张每张一条流水、任务和“两笔订单按相反次序要同一对券”30 轮、任务和 `Release` 30 轮）；提醒 6 组（`remind_at` 的 8 种算法、领券写对、一个用户一条且锁着的不进、到期的不提醒、分批不拆用户、绕过互斥锁 8 个任务同一个用户只发一条）；`coupon expire` 子命令。`make lint` 0 问题，coupon 模块 `make test` 通过。
    - 和初稿不一样的七处在设计第 10 节。
  - [x] 指标、告警、看板、runbook；e2e（2026-12-20，告警和看板是 Sonnet 子 Agent 做的，主会话验收时改了一条规则）
    - 告警（`business.yaml`，都是 warning）：`CouponExpireStalled`（各实例里最大的延迟超过 900 秒持续 10 分钟）、`CouponExpireFailing`（10 分钟里没有一轮成功）。规则测试 c1 到 c7，`make rules-test` 通过。
    - **验收时改的**：子 Agent 写的第二条是“有出错的轮、没有成功的轮”。互斥锁被一个卡住的连接占着时每个实例每一轮都是 `skipped`、延迟都记 0，两条都不响。改成“没有一轮成功”，出错、全是 `skipped`、开关关掉都算。
    - 看板“优惠券”一行多三个面板（过期的速率、延迟、提醒的速率）；[runbook](../runbooks/coupon-expire.md)；`scripts/cluster/degrade.sh` 认 coupon（8088）。
    - **指标在 Prometheus 里的名字是按约定推的**（`coupon_expire_lag`、`coupon_expire_rounds_total` 等），没有在真的 Prometheus 里见过，部署后核对。runbook 里 `kubectl exec ... /app/coupon expire` 也没有在集群上跑过。
    - e2e：`TestCouponExpires`（几秒后到期的模板；到期后“我的券”是 `expired`、带它下单 `COUPON_EXPIRED`，手工跑一轮过期任务前后答案一样）。`make e2e` 通过。
  - [x] 部署到集群（只动 coupon；2026-12-20 09:21 到 09:28 UTC，主人 12-20 说“过期处理部署到集群”）
    - **登记**（2026-12-20）。只换 coupon 一个服务的镜像，values 不改；另外下发告警规则和看板。
    - **动之前只读地看过的**：三个节点 Ready；coupon 现在是 `27a2035-p4`、2/2；`coupon_db` 迁移到 3，`user_coupon` 8 行（5 张可用，没有一张已经过了有效期）；`app` 账号对 `coupon_db` 有全部权限（加列、加索引、建表都行）；集群的 Kafka 关了自动建 topic、没有开鉴权，服务启动时用管理接口建 topic（`order.events` 就是这样建的），所以 coupon 建和写 `coupon.events` 不用另外配。
    - **次序**（每一步做完核对再做下一步）：
      1. 镜像 `c358108-p4`（合并了 PR #39 的 `main`，带 `GO_TAGS=faults`；部署时和现在一样不挂启动开关的 Secret）。已经构建并推送。
      2. `render` 和线上的 release 比，只应该差镜像 tag；然后 `IMAGE_TAG=c358108-p4 scripts/cluster/services.sh deploy coupon`。新 Pod 启动时跑 `00004`：`user_coupon` 加 `remind_at`（瞬间）、加索引（8 行）、回填、建 `outbox`；建 topic `coupon.events`。滚动途中旧实例的语句都写明了列名，新列可以为空；旧实例领的券没有 `remind_at`（不提醒，不补）。
      3. 核对：迁移版本和新列、新索引、新表在主库和从库上都在；`coupon.events` 在；两个 Pod 的日志没有错误；`/degrade` 里有两个开关；探针的下单没有中断；告警只有 Watchdog。
      4. 下发告警规则和看板（`scripts/cluster/monitoring.sh rules`、`dashboards`）；在 Prometheus 里核对新指标的名字（`coupon_expire_rounds_total`、`coupon_expire_lag` 等），和规则里写的不一样就改规则。
      5. 冒烟：建一个两分钟后到期的模板和批次，测试用户领一张，到期后等一轮，看库里它是 `EXPIRED`、有一条过期流水，“我的券”里是 `expired`；手工跑一次 `/app/coupon expire`。再建一个 49 小时有效的模板、领一张，看 `remind_at` 是到期前 24 小时（它的提醒 25 小时之后才到，下次会话看 `coupon.events` 里有没有那一条）。
    - **回退**：coupon 的镜像退回 `27a2035-p4`。新加的列、索引、`outbox` 表和 topic 留着：旧版本的语句写明了列名，不读它们。已经落成 `EXPIRED` 的券旧版本本来就认（读时判断的结果一样）。
    - **这次不做**：造一条到了时间的提醒（要手工改库里的 `remind_at`）；过期任务的压测；`recon` 的镜像不换（没有改）。
    - **结果**：
      - 渲染结果和线上的 release 比过，只差镜像 tag。09:21:20 开始滚动，20 秒做完；`00004` 在 09:21:25 应用。版本 4、`remind_at` 列、索引 `(remind_at, user_id)`、`outbox` 表在主库和从库上都在；原有的 8 张券回填后没有一张带 `remind_at`（有效期都不够长）。
      - `coupon.events` 建好了（4 个分区、3 副本、`min.insync.replicas=2`）。两个新 Pod 的日志没有警告和错误；`scripts/cluster/degrade.sh coupon` 列出 `coupon_expire`、`coupon_remind`，都是 `auto`。
      - 滚动期间和之后探针每分钟 60 次下单都成功（09:19 到 09:27 的 8 分钟）；告警只有 Watchdog（09:28 UTC）。
      - 告警规则和看板下发了。**新指标在 Prometheus 里的名字和规则里写的一样**：`coupon_expire_rounds_total{result}`、`coupon_expire_lag`、`coupon_expired_total`（`coupon_reminders_total`、`coupon_reminded_total` 要到第一次有提醒才出现）。两个实例的轮次错开约 10 秒，头几轮都是 `ok`，没有 `skipped`。
      - 冒烟（用户 88000003，模板 5、批次 5：09:26:08 到期；模板 7、批次 7：49 小时有效）：
        - 短命的那张 09:23:43 领到，`remind_at` 是空的；09:26:08 到期，09:26:25 的那一轮把它改成 `EXPIRED`（日志 `coupons expired`，`expired` 1、延迟 17.6 秒），多一条过期流水，“我的券”里是 `expired`。
        - 手工 `kubectl exec ... /app/coupon expire` 跑得通，打出 `{"expired":0}`。
        - 49 小时的那张 `remind_at` 是 12-21 10:23:38 UTC（到期前 24 小时），“我的券”里是 `available`。`outbox` 现在是空的。
      - **一条真的提醒发出去了**（12-21 10:33 UTC 只读核对的，这时 coupon 是 `ddbf7b1-p4`）：`coupon_reminders_total` 从没有变成 1（3 小时的 `increase` 是 1）；`coupon_db_1.outbox` 的第 1 行，topic `coupon.events`、键 `88000003`，`created_at` 10:23:57.106、`published_at` 10:23:57.157（中继 51 毫秒）；`coupon.events` 分区 2 位点 0 有这一条，时间 10:23:57.113，带 `event-id: coupon-1:1` 和 `traceparent`，内容是 `expiring_soon`（消息体里是第 10 号字段）。没有消费者读它，只看到“发出去了”。
      - 没有验证的：`skipped` 的轮；两条新告警真的响；滚动途中新旧版本并存时的领券（那 20 秒里没有领券的请求）。
      - 留在库里的：模板 5、7 和批次 5、7；88000003 多两张券（一张 `EXPIRED`，一张可用、12-22 10:23 UTC 到期）。
- [x] 用户券表的分片方案（下面各项 2026-12-20 都做完并部署了；这个勾是 2026-12-22 同步文档时补的）
  - 设计初稿 2026-12-20 写了（[设计 8b（四）](../design/8b-coupon-sharding.md)），主人 12-20 确认第 10 节的七件事都按建议，取舍在 [ADR-0070](../adr/0070-coupon-sharding-batch-quota-per-slot.md)。
  - 代码 2026-12-20 在 `phase-8b-sharding` 上写完、测试通过，没有提交。实现时和初稿不一样的七处在设计文档第 11 节。
  - [x] `pkg/`：`sharding.CouponLayout`；`shard_meta` 的核对提到 `pkg/sharding/shardmeta`，order 的 `store.EnsureShardMeta` 改成转调它（2026-12-20）
  - [x] 迁移：全局库 `00005`（`allocated`、`coupon_batch_slot`）、`00006`（`allocated` 的 CHECK，单独一个版本：加 CHECK 做不到 `INSTANT`）；分片库的模板迁移 `migrations_shard/00001_init.sql`（2026-12-20）
  - [x] `store` 按 slot 路由（`InSlotTx`，`Tx` 绑定 slot）；领券的配额（`IncSlotClaimed`、`GrantQuota`、`RaiseQuota`、`service.refill`）；过期、提醒逐库取锁、逐 slot 扫；每个分片库一个 outbox 中继（`coupon-0`、`coupon-1`）；每个库一个熔断器；`MYSQL_SHARD_DSNS`、`COUPON_GRANT_MAX`（2026-12-20）
    - 第一次跑并发测试时出了两个问题，领券因此改成快慢两条路（见设计文档第 11 节第 1 条）：同一个用户并发首次领券**死锁**（事务因为没有配额回滚，撤掉了 `INSERT ... ON DUPLICATE KEY` 插入的计数行，等着的几个事务同时拿到间隙锁再各自插入）；一份配额只有一张时要到配额的请求回头发现已经被别人领走。现在不知道有没有配额的请求先按（批次, slot）排队，一次一个去“要配额、做事务”，最多 5 次，之后答 503（`COUPON_UNAVAILABLE`），客户端带同一个幂等键重试。
    - `Lock` 多一条校验：订单号和用户不在一个 slot 的请求答 `INVALID_ARGUMENT`。
    - 过期任务的互斥锁现在每个分片库一把（到期提醒共用）。只有一个库的锁被卡住的连接占着时，每一轮仍然记 `ok`、延迟只取做了的那个库，`CouponExpireFailing` 和 `CouponExpireStalled` 都不响。**补上了**（2026-12-20，主人同意）：指标 `coupon.expire.db.runs`（标签 `db`，每轮先加 0 让序列一直在）、告警 `CouponExpireShardIdle`（某个库 10 分钟没有做完过一遍，而整体有 `ok`；整体不行时不重复响）、规则测试 c8 到 c10、runbook。
    - 新指标 `coupon.quota.grants`（全局那一行被改的次数）。
  - [x] `coupon migrate-shards [-truncate]`（`cmd/coupon/migrate.go`，2026-12-20）：分片库各一个事务里插入并读回来比摘要，提交后写全局的配额账，最后一条 `RENAME TABLE`。
  - [x] 现有的测试改成新的 `store.New(global, shards)`、订单号带用户基因；新测试（`internal/service/shard_test.go`、`cmd/coupon/migrate_test.go`，2026-12-20）
    - 测试的环境是全局库加两个分片库，另有一个只放 `UNION ALL` 视图的库给断言读；`batchClaimed` 每次都核对四条关系，所以原有的领券测试也都在核对。
    - 新的：400 个用户抢 100 张（`GRANT_MAX` 取 1 和 500，正好 100 张、`allocated` 等于总量）；要配额的两步之间崩溃后同一个 slot 上再领时补上；`RaiseQuota` 重复、乱序；两个 `Service` 实例抢同一个 slot；行落在按用户算出的 slot；`Tx` 拒绝别的 slot 的用户、券号、订单号。
    - 搬迁：每张表的行原样到了该在的 slot（含 JSON 列和带 0 字节的二进制列）、配额账和张数一致、旧表改了名、再跑一次什么都不做；目标不空时拒绝、`-truncate` 后重跑；旧 outbox 有没发的消息时拒绝；旧的 `claimed` 和张数对不上时照搬并报出来。
    - 本机 `make e2e` 通过（真的服务连三个库走领券、下单、退款、过期）。
  - [x] recon 的券的几对；脚本、集群的 values、runbook（2026-12-20，recon 是 Opus 子 Agent 做的，主会话读过 diff；values 只改了文件，**没有下发**）
    - recon：`COUPON_DSN` 仍是全局库，新增 `COUPON_SHARD_DSNS`；`coupon`、`coupon/held`、`refund/coupon` 三个比对的券那一侧读各 slot 的表（锁定记录用 `LEFT JOIN LATERAL` 连本 slot 的明细）；计数核对重写成设计第 6 节的几条（全局 `allocated` 对 slot 配额之和、分片配额对全局配额、`claimed` 对张数、每人已领数、指向不存在的批次、总张数不超过总量）。“分片落后于全局”先读分片后读全局，隔 2 秒重读还落后才报。连上分片库后用 `shardmeta.Check`（只读）核对身份，DSN 顺序配反直接报错。
    - recon 里没有做的：计数的差异都只报告、不修；“分片落后”的手工补法写在 `runbook/recon.md`。每人限领是在核对开始时读进来的，之后才建的批次这一轮不核对限领。
    - 脚本：`make up-core` 建 `coupon_db_0`、`coupon_db_1`；`run-local.sh`、`e2e.sh`、`recon.sh` 传分片库的 DSN；e2e 调 coupon 子命令时带 `MYSQL_SHARD_DSNS`。
    - 集群：`deploy/cluster/services/coupon.yaml`（及 e2e、loadtest-empty 两份）加 `MYSQL_SHARD_DSNS`；`mysql-main.yaml` 的库清单加两个库（建库、授权、备份都读这份清单）；`recon-daily` 加 `COUPON_SHARD_DSNS`；`e2e-lib.sh` 的库清单。
    - 验证：全仓库 `make lint`、`make test`（分两段，见 PROGRESS）、本机 `make e2e`；用 e2e 留下的数据跑 recon 的 `coupon`、`refund` 两对和计数核对，差异 0。
  - [x] 部署到集群（2026-12-20 13:47 到 13:59 UTC；停写 32 秒；主人 12-20 说“可以部署到集群”）
    - **登记**（2026-12-20）。动 coupon 一个服务、`mysql-main` 的 release（只加两个库）、两个对账 CronJob、告警规则。阶段 10 的会话已经跑完，不在动集群。
    - **动之前只读地看过的**（13:55 UTC 前后）：三个节点 Ready；coupon 是 `c358108-p4`、2/2，没有自动伸缩；`coupon_db` 迁移到 4，`user_coupon` 10 行、`user_batch_claim` 7、`coupon_lock` 14、`coupon_lock_item` 12、`coupon_refund` 4、`coupon_flow` 41，`outbox` 是空的；四个批次的 `claimed` 和券的张数一致（6、2、1、1）；券号、带用户的锁定记录的订单号的基因都和用户一致。`mysql-main` 新 values 渲染出来和线上的 release 只差库清单（备份的 CronJob 和建库的 hook），StatefulSet 不变，不会重启。
    - **次序**（每一步做完核对再做下一步）：
      1. 构建并推送 coupon、recon 的镜像（分支 `phase-8b-sharding` 的提交，带 `GO_TAGS=faults`，和现在一样不挂启动开关的 Secret）。
      2. `helm upgrade mysql-main`（只这一个 release，不跑 `middleware.sh mysql`：它会把三个 release 都过一遍）。hook 建 `coupon_db_0`、`coupon_db_1` 并给 `app` 授权。核对两个库在、`app` 有权限、主从复制正常。
      3. `kubectl -n oppenheimer scale deploy/coupon --replicas=0`，等 Pod 都没了。**停写从这里开始**：领券和“我的券”答 503，带券的订单明确失败，核销、释放、退款的事件留在 Kafka 里。探针的订单不带券，不受影响。
      4. 跑一次性的 Job（`deploy/cluster/coupon/migrate-shards-job.yaml`，新镜像）：新版本的迁移、搬数据、核对、旧表改名。看它打印的 JSON：行数要等于上面看到的，四个批次是 6、2、1、1，没有 `claimed_mismatch`。
      5. `render` 和线上的 release 比（应该只差镜像 tag 和 `MYSQL_SHARD_DSNS`），`IMAGE_TAG=<新 tag> scripts/cluster/services.sh deploy coupon`。**停写到两个新 Pod 就绪为止。**
      6. 核对：两个 Pod 的日志没有错误；两个分片库的 `shard_meta`；全局库的旧表都是 `moved_*`；从库上也一样；`coupon.events` 的中继在两个分片库上各有一个；告警只有 Watchdog。
      7. `RECON_IMAGE_TAG=<新 tag> scripts/cluster/services.sh recon-cron`（旧的 recon 读的是已经改名的表，今晚 21:30 UTC 的 `recon-daily` 之前必须换）；手工跑一次 `recon-daily`，差异应该是 0。
      8. 下发告警规则（`monitoring.sh rules`），在 Prometheus 里核对 `coupon_expire_db_runs_total{db}` 的名字。
      9. 冒烟：88000003 领一张新批次的券（看它落在 slot 3、`coupon_db_1`，全局的 `allocated` 和 slot 配额跟着变）；“我的券”里旧的券都在；用一张旧券下单、支付（核销）；再下一单取消（释放）。
    - **回退**：第 4 步改名之前，把 coupon 缩回 2 个副本（旧镜像）即可，新建的库和表留着。改名之后、新版本没写过数据时：把七张表从 `moved_*` 改回去，起旧版本。新版本写过数据之后不退，往前修。
    - **这次不做**：集群上的 e2e、压测（下一项）；`recon-changes` 等三个常驻的 recon Deployment 不换（不读券）。
    - **结果**：
      - 镜像 `51ffeb9-p4`（coupon、recon）。`mysql-main` 的 release 到 revision 40，两个 Pod 没有重启；`coupon_db_0`、`coupon_db_1` 建好，`app` 有全部权限，从库同步。
      - **停写 13:51:12 到 13:51:44 UTC（32 秒）**：缩到 0；Job `coupon-migrate-shards` 8 秒跑完，打印的行数和动之前看到的一样（`user_batch_claim` 7、`user_coupon` 10、`coupon_lock` 14、`coupon_lock_item` 12、`coupon_refund` 4、`coupon_flow` 41），四个批次 6、2、1、1，没有 `claimed_mismatch`；新版本 13:51:44 两个 Pod 就绪。渲染结果和旧 release 只差镜像 tag 和 `MYSQL_SHARD_DSNS`。
      - 核对：`shard_meta` 是（0, 2, 8, `0,2,4,6`）和（1, 2, 8, `1,3,5,7`）；全局库迁移到 6，七张旧表都是 `moved_*`（含 `moved_outbox`），从库上也是；全局的 `allocated` 是 6、2、1、1，slot 配额之和与它相等；两个 Pod 的日志没有警告和错误；告警只有 Watchdog。
      - 对账：两个 CronJob 换成 `51ffeb9-p4`；手工跑一次 `recon-daily`（`recon-check-1797774726`），11 个比对加券的计数核对，**差异 0**，用时 5 分 03 秒（12-19 那次 4 分 20 秒）。
      - 告警规则下发了。新指标在 Prometheus 里的名字和规则里写的一样：`coupon_expire_db_runs_total{db="0"|"1"}`（两个库都在涨）、`coupon_quota_grants_total`。过期任务 5 分钟里 10 轮都是 `ok`。
      - 冒烟（模板 9、批次 9：减 1 元，总量 20，每人 2 张）：
        - 88000003（slot 3，`coupon_db_1`）和 88000004（slot 4，`coupon_db_0`）各领一张：全局 `allocated` 变成 2，slot 3、4 各拿到一份（一份 1 张：20/16 取整后不小于 1），分片里 `quota` 1、`claimed` 1；同一个幂等键重放拿回同一张。
        - “我的券”：88000001、88000002、88000003 搬过来的旧券都在，状态和订单号没变。
        - 88000003 用新券下单并支付（订单 `922486764241420291`）：券变成 `redeemed`、记着这笔订单。88000004 用新券下单后取消（订单 `922486764420726788`）：券回到 `available`。
      - 没有验证的：`CouponExpireShardIdle` 真的响；配额用完、领完时的行为（集群上没有并发领券）；集群上的 e2e；一条真的提醒（12-21 10:24 UTC 之后，现在会写进 `coupon_db_1.outbox`）。
      - 留在库里的：模板 9、批次 9；88000003 多一张已核销的券和一笔已支付的订单，88000004 一张可用的券和一笔取消的订单；SKU 1002 又卖出 1 件。全局库里的七张 `moved_*` 表没有删（主人 12-20 定的：等下一项的压测做完再删）。完成的 Job `coupon-migrate-shards` 一天后自己删掉。
- [x] 压测与故障实验：抢券场景、核销过程中注入故障（**动集群，登记后先问主人**）
  - 做完之后删 `coupon_db` 里的七张 `moved_*` 旧表（主人 2026-12-20 定的；删之前登记）。
  - 2026-12-20 细化（分支 `phase-8b-loadtest`）。先做压测，故障实验等压测的数出来之后另外细化、另外问主人。
  - **要回答的四个问题**：
    1. 抢券时零超发、不超过每人限领（验收标准第一条）。
    2. 领券第一版（分片加配额）在集群上撑到每秒多少张，先到头的是哪里（gateway、coupon 的 CPU、分片库的提交、gateway 到 coupon 的 128 个并发）。
    3. 分配额省了多少：`COUPON_GRANT_MAX=1`（每张券改一次全局库的批次行）和默认的 500 比。
    4. 要不要做领券第二版（以 Redis 为准、异步落库）。事先写下判断的办法：第二版拿掉的是请求路径上那一次 MySQL 提交。拐点处先到头的是分片库的写入、而且拐点明显低于 gateway 自己的容量（3b 混合读写的拐点是 1907 请求/秒）时它才有用；先到头的是 gateway 或者节点的 CPU 时它帮不上。数出来之后由主人定。
  - [x] 准备（2026-12-20，都在本机，没有动集群）：
    - k6 场景 `test/k6/claim.js`（说明在 `test/k6/README.md`）；两个包装脚本认 `claim`；`loadtest-round.sh` 的服务端指标加了领到的张数、按原因的拒绝、要配额的次数；对照组的一层 values `deploy/cluster/services/loadtest-grant1/coupon.yaml`（`LOADTEST_GRANT1=1` 部署 coupon 时叠上，渲染过）。
    - 本机冒烟：300 张的批次、每秒 100 人次 10 秒、一成的人点两次：正好领到 300 张，918 个“领完了”、31 个“到上限”，`recon -pairs coupon` 的计数核对差异 0。
    - 本机试了两组的爬坡（不重试，各 15 秒一档；**本机的数只说明脚本和对照组能用，不是容量**）：默认配置 200、400、800、1200 人次/秒，领到 29603 / 31492（94%）；`GRANT_MAX=1` 200、400、800 人次/秒，领到 7957 / 16499（48%），全局的 `allocated` 正好等于领到的张数。没领到的几乎都是 gateway 的边车对 coupon 的并发上限（128）拒掉的 `UNAVAILABLE`，不到 2 毫秒就答了。
    - **本机爬坡时抓到一个问题，改了**（`pkg/mysqlx`）：时限正好在事务的最后一条语句和提交之间到期时，`database/sql` 已经自己回滚了事务，`Commit` 报 `sql.ErrTxDone`，里面没有超时的错误；`Guard.Do` 认不出这是超时，coupon 把它答成 `INTERNAL`（本机第一次爬坡 17 万个请求里 1 次）。`INTERNAL` 在调用方的边车那里算这个服务的失败，连续 5 次就摘除 30 秒（ADR-0047 要避免的事）。现在 `InTx` 在这种情形下把 ctx 的错误包进返回值，`Guard.Do` 就把它算成库超时，服务答降级错误。这时事务确定没有提交。加了测试 `TestInTxReportsContextErrorWhenCommitFindsTxDone`。`pkg/mysqlx` 是各服务共用的，集群上要等各自下一次构建镜像才带上。order 的 `bundle.go`（归档删除）和 inventory 的 `pending.go`（应用增量）自己调 `Commit`，都是后台任务、出错只是下一轮重做，没有改。
  - [x] 集群上的压测（2026-12-20 做完，六轮；结论在本项最后“四个问题的答案”）
    - **登记**（2026-12-20 写的，还没有动）。阶段 10 的会话已经收尾（PR #45），不在动集群。只读地看过（16:50 UTC）：三个节点 Ready、CPU 用了 7% 到 17%；没有不正常的 Pod；coupon 是 `51ffeb9-p4`、两个副本各在一个工作节点上、CPU 申请 100m、没有 CPU 上限；gateway、order 各 2 个副本（KEDA）；`mysql-main` 的盘用了 59G、空 86G。
    - **要动的地方**：
      1. gateway 用 `LOADTEST=1` 重新部署（只关按地址的限流，镜像不变），压完不带它再部署一次。gateway 滚动之后入口有约 40 秒的 503（阶段 10 七次都有，没查出来），每次滚动之后等 2 分钟再发压。gateway、order 的副本数用 `loadtest.sh pin` 钉在 2，压完 `unpin`。
      2. coupon 换一次镜像：带 `pkg/mysqlx` 那处修改的新镜像（要先提交，tag 才是提交号）。第 1 轮先在现在的镜像上跑，看这个问题在集群上出不出现。
      3. 对照组：coupon 用 `LOADTEST_GRANT1=1` 再部署一次，压完恢复。
      4. 每一轮建一个新的模板和批次（`kubectl exec` 到 coupon 的 Pod 里跑 `/app/coupon template`、`/app/coupon batch`）。
      5. 从 Mac mini 发压（`make k6 SCENARIO=claim`）。发压前本机 `make down`，k6 在跑的时候本机不跑测试、lint、构建。
      6. 探针不停（每分钟 60 单，不带券）：它和券共用 `mysql-main`（库存、支付），抢券时它的成功率就是“抢券拖不拖累下单”的读数。告警可能会响（Agent 的 webhook 关着）。
    - **轮次**（每一轮一个新批次，用户号都从 2^39 起，各批次之间互不影响；找拐点的几轮不重试）：
      | 轮 | 配置 | 批次 | 发压 | 看什么 |
      |---|---|---|---|---|
      | 0 冒烟 | 现在的镜像 | 1000 张、每人 1 张 | 每秒 100 人次 20 秒 | 路走得通、限流关了、指标在 |
      | 1 粗找拐点 | 现在的镜像 | 200 万张（领不完） | 3 分钟从 0 匀速升到每秒 2000 | 拐点大致在哪；有没有 `INTERNAL`、有没有被摘除 |
      | 2 阶梯 | 新镜像 | 200 万张 | 拐点的 0.5、0.75、1、1.25、1.5 倍，各 2 分钟；拐点那一档抓 gateway、coupon 的 pprof | 每一档的耗时、拒绝、CPU、库的提交耗时、盘的刷盘耗时；先到头的是哪里 |
      | 3 对照 | 新镜像加 `GRANT_MAX=1` | 200 万张 | 先同第 1 轮的匀速爬坡（升到第 2 轮拐点为止），再照它自己的拐点跑同样五档 | 和第 2 轮比 |
      | 4 抢券 | 新镜像，默认配置 | 2 万张、每人 1 张 | 第 2 轮拐点的 1.5 倍 60 秒，`USER_COUNT=50000`、两成的人点两次、重试 2 次 | 正好 2 万张、每人不超过 1 张；多久领完；领完之后的请求的耗时（每个仍然要读一次分片库） |
      | 5 抢券 | 同上 | 2 万张、每人 2 张 | 同上，`USER_COUNT=15000` | 正好 2 万张、每人不超过 2 张 |
    - **每一轮之后的核对**：这个批次的全局 `allocated`、各 slot 的配额之和、各 slot 的 `claimed` 之和、券的张数、每人最多几张（只读的 SQL）；和 k6 数到的“领到”比（有超时的请求时库里可以多，不能少）。第 4、5 轮之后和全部做完之后各手工跑一次 `recon-daily`（券的计数核对加原有的 11 个比对），差异应该是 0。
    - **留下的数据**：最多约 150 万张券（连流水、每人的计数行，估计 1 GB 以内；盘空 86G），都是 2^39 起的用户号。不清：`recon-daily` 的计数核对会因此变慢，量一下慢多少。
    - **回退**：gateway 不带 `LOADTEST=1` 再部署；coupon 用 `IMAGE_TAG=51ffeb9-p4` 不带 `LOADTEST_GRANT1` 再部署（新镜像只多了 `pkg/mysqlx` 那一处，没有迁移）；`loadtest.sh unpin gateway order`。任何一轮里探针的下单成功率掉下来而且停压之后 2 分钟不恢复，就停下来查，不接着跑下一轮。
    - **主人 2026-12-20 同意了**（压测，以及提交、推送、开 PR、用这个提交构建 coupon 的新镜像）。
    - **做了的**（2026-12-20）：
      - 16:55 UTC gateway 用 `LOADTEST=1` 部署（和线上的 release 比过，只多 `RATE_LIMIT_IP: "off"`），gateway、order 钉在 2 个副本。建了模板 11（减 1 元，领后 1 天有效）、批次 11（1000 张）、批次 13（200 万张）。本机 `make down`。
      - 预检有一条不过：`recon.cdc-orders` 有约 40 条稳定的消费延迟（探针没停，变更核对本来就延后消费），和券无关，之后各轮带 `ROUND_SKIP_PREFLIGHT=1`。
      - 新脚本 `scripts/cluster/coupon-batch-check.sh <批次号>`（只读）：全局的账、各 slot 的配额和已领数、张数、每人最多几张，八条关系逐条判。
      - **第 0 轮**（`8b-r0-smoke`，17:14 UTC）：2250 人次，领到 1000、“领完了”1250，没有失败；领到的请求 p50 17 毫秒、p99 161 毫秒。批次核对八条都成立。
      - **第 1 轮**（`8b-r1-ramp`，17:16 到 17:20 UTC，现在的镜像，3 分钟从 0 升到每秒 2000，不重试）：199982 人次只领到 53639。
        - **领到的速率升到每秒 320 到 340 张就平了**（到达速率约每秒 450 时到头，之后一直是这个数），多出来的都被拒：gateway 的 503 从每秒 59 涨到 1722，几乎全是边车的并发上限拒的 `UNAVAILABLE`。
        - **先到头的是每个 slot 的配额行，不是 CPU**：平台期 coupon 两个 Pod 各用 0.5 核，三个节点的 CPU 用了 34% 到 62%，盘一次刷盘 2 到 4 毫秒。coupon 的提交耗时 p50 是 28 毫秒、p90 46 毫秒；别的语句 p50 不到 1 毫秒，`exec` 的 p90 是 188 毫秒（在等行锁）。领券事务最后一步改 slot 的配额行，行锁要到提交做完才放，所以同一个 slot 上的领券是一个接一个提交的：8 个 slot 除以 28 毫秒约是每秒 290 张，和量到的对得上。组提交帮不上：同一个 slot 的事务排在同一把行锁后面，凑不到一组里。
        - 两个分片库的连接池（每个副本每个库 20 条）都占满了，每秒各有 165 次等连接：连接都被等行锁的事务占着。
        - **`INTERNAL` 在集群上确实出现**：每秒 2 到 13 次（gateway 答 500），就是 `pkg/mysqlx` 修的那一种情形；这一轮没有看到 coupon 被摘除（没有连续 5 次）。
        - 探针这 5 分钟的 300 次下单全部成功：抢券压到这个程度没有拖累不带券的下单。告警多响了一条 `MeshConcurrencyLimitOverflow`（预期内）。
      - 所以后面几轮的档位按拐点每秒 330 张定：165、250、330、415、500。
      - 提交（`8b20531`、`51aa378`）、推送、开了 PR #46，CI 全部通过（order 的测试 job 7 分 10 秒，比平时长一两分钟，没有查）。17:40 UTC coupon 换成 `51aa378-p4`（带 `pkg/mysqlx` 的修改；和线上的 release 只差镜像 tag）。
      - **第 2 轮**（`8b-r2-stages`，17:41 到 17:51 UTC，新镜像，批次 15，五档各 2 分钟，不重试）：

        | 到达（人次/秒） | 领到（张/秒） | gateway 的 503（次/秒） | 领券 p50 | 提交 p50 | 等连接（次/秒，每个库） | 刷盘（毫秒，三个节点） |
        |---|---|---|---|---|---|---|
        | 165 | 165 | 0 | 18 毫秒 | 14 毫秒 | 0 | 2.0、1.4、2.6 |
        | 250 | 207 | 9 | 59 毫秒 | 没有取 | 40 | 3.0、2.4、3.6 |
        | 330 | 202 | 95 | 743 毫秒 | 没有取 | 121 | 4.3、2.9、6.2 |
        | 415 | 203 | 180 | 507 毫秒 | 37 毫秒 | 122 | 4.4、3.1、6.1 |
        | 500 | 207 | 263 | 143 毫秒 | 没有取 | 125 | 4.4、3.0、6.1 |

        - **这一轮每秒 205 张就平了，比第 1 轮的 330 低**。差别在提交的耗时：不忙的时候（165 那一档）提交 p50 是 14 毫秒，平台期是 37 毫秒（第 1 轮平台期是 28 毫秒），刷盘的耗时也比第 1 轮高（6 毫秒对 3.7 毫秒）。8 个 slot 除以 37 毫秒是每秒 216 张，仍然对得上。所以**上限约等于 slot 数除以一次提交的耗时，这套盘上在每秒 200 到 330 张之间**，跟着盘当时的快慢走（3b 记过宿主机的盘有快慢两档）。
        - coupon 的 CPU 平台期每个 Pod 0.33 核，不是 CPU。过了拐点之后领到的速率不掉（一直是 205 上下），多出来的被拒掉，没有越压越少。
        - 批次核对八条都成立：库里 117421 张，k6 数到 117411 张，多的 10 张是超时的请求里其实提交了的（客户端带同一个键重试会拿回这一张）。全局 `allocated` 121000，没领的 3579 张配额留在各 slot 手里。
        - **`pkg/mysqlx` 的修改起作用了**：提交时发现事务已经回滚的 324 次都答成了降级错误，gateway 的 500 从每秒 2 到 13 次降到 0.1 次上下。**剩下的是同一类问题早一步的情形**：时限在事务中间到期，下一条语句拿到的也是 `sql.ErrTxDone`（日志 `increase claim count ...: sql: transaction has already been committed or rolled back`，两个 Pod 40 分钟里 2 条）。`InTx` 对 `fn` 返回的这种错误也该包上 ctx 的错误，压测做完之后改了、加了测试 `TestInTxReportsContextErrorWhenStatementFindsTxDone`，集群上的镜像没有带（这次压测不再换镜像）。
        - k6 数到 12988 个 `COUPON_UNAVAILABLE`，而 coupon 的日志里“库不可用、降级”只有 968 条，两个数为什么差这么多没有查（没有看熔断器有没有打开过）。
      - **第 3 轮，对照组**（`8b-r3-grant1`，17:54 到 18:01 UTC，coupon 带 `LOADTEST_GRANT1=1`，批次 17，五档各 90 秒，不重试）：

        | 到达（人次/秒） | 领到（张/秒） | 改全局批次行（次/秒） | gateway 的 503（次/秒） |
        |---|---|---|---|
        | 20 | 20 | 20 | 0 |
        | 40 | 32 | 31 | 1 |
        | 60 | 24 | 24 | 30 |
        | 100 | 16 | 16 | 63 |
        | 200 | 27 | 27 | 150 |

        - **每张券都改一次全局批次行时，上限是每秒 16 到 32 张，是分配额之后（205 到 330）的十分之一上下**。而且过了拐点领到的速率往下掉（32 掉到 16），分配额的那一版是平的。批次核对八条都成立：`allocated` 11222，正好等于券的张数。
      - 18:02 UTC coupon 恢复成默认配置（ConfigMap 里没有 `COUPON_GRANT_MAX` 了）。
      - **第 4 轮，抢券**（`8b-r4-rush1`，18:03 UTC，批次 19：2 万张、每人 1 张；每秒 500 人次 150 秒，5 万个用户号、两成的人点两次、重试 2 次）：
        - **库里正好 20000 张，20000 个用户每人 1 张，`allocated` 等于总量；八条都成立。**k6 数到领到 19998（另 2 张是超时的请求里提交了的）、“领完了”48568、“到上限”3374。
        - 约 65 秒领完（有货的时候每秒领到 345 到 362 张，同时每秒 370 到 530 个 503）。**领完之后每秒 500 个请求全部答 409，503 是 0**；全部请求的耗时中位 4 毫秒。重试 18893 次，重试用完仍然没有结果的 4036 人次。
      - **第 5 轮，抢券**（`8b-r5-rush2`，18:07 UTC，批次 21：2 万张、每人 2 张；1.5 万个用户号，其余同上）：**库里正好 20000 张，12933 个用户，每人最多 2 张；八条都成立。**k6 数到领到 19999、“领完了”48469、“到上限”1964。约 65 秒领完，领完之后同样没有 503。
      - **探针**：17:16 到 18:11 UTC 的 55 分钟里 3300 次下单全部成功。
      - **收尾**（18:11 UTC）：gateway 不带 `LOADTEST=1` 重新部署（ConfigMap 里没有 `RATE_LIMIT_IP` 了），gateway、order 的暂停注解去掉了；coupon 留在 `51aa378-p4`、默认配置。手工跑了一次 `recon-daily`（Job `recon-daily-manual-1797790310`）：11 个比对加券的计数核对，**差异 0**，用时 5 分 09 秒（多了约 26 万张券，分片之后那次是 5 分 03 秒，没有变慢）。18:20 UTC 告警只剩 Watchdog。
    - **四个问题的答案**：
      1. 零超发、不超限领：两轮抢券和四轮找拐点的批次，八条关系全部成立。客户端数到的比库里少的几张，都是超时而实际提交了的。
      2. 第一版的上限是每秒 200 到 330 张，等于“slot 数除以一次提交的耗时”。先到头的是每个 slot 的配额行：行锁拿到提交做完，同一个 slot 的领券只能一个一个提交。CPU、gateway 都远没有到头。
      3. 分配额把上限提高了十倍上下（每秒 16 到 32 张对 205 到 330 张），而且让过载时的吞吐不往下掉。
      4. 按事先写的办法，第二版有用：先到头的是分片库的写入，而且拐点只有 gateway 容量（每秒 1907 个请求）的六分之一到九分之一。**做不做、怎么做等主人定**，三条路：
         - **甲、以 Redis 为准、异步落库**（计划里的第二版）：请求路径上没有 MySQL 提交，上限到 gateway 和 Redis 那一层。要回答 Redis 丢数据时怎么办，要加一条落库的消费链路和它的对账；和库存闸门是同一个形状，可以对着比。
         - **乙、把配额再往下分到进程**：进程一次从 slot 的配额行取一段（比如 50 张），在内存里发，领券的事务不再碰配额行。同一个 slot 的事务不再互相等，组提交能起作用。进程崩溃时手里没发完的那一段要有办法还回去或者核销掉（少发，不会超发）。改动小，正本还在 MySQL。能到多少要量。
         - **丙、不做**：记下每秒 200 到 330 张这个数和原因，把 slot 数（现在 8）当成调节的旋钮。
    - **这一轮看到、没有查的**：`COUPON_UNAVAILABLE` 的数和日志对不上（第 2 轮）；第 4、5 轮各有 2、3 个 500；过载时超过一半的拒绝来自边车的并发上限（128），gateway 到 coupon 的并发上限和 coupon 的连接池（每个库 20 条）该是多少没有调过。
  - [x] 故障实验：领券途中杀 coupon 的 Pod、要配额的两步之间崩溃、核销（消费 `order.events`）途中断开 coupon 和库或者 Kafka；做法在压测之后细化，逐个问主人
    - **登记：核销途中断库（R1）、断 Kafka（R2）**（2026-12-21 约 07:20 UTC 写的，**还没有动，等主人看做法**）。只读地看过：三个节点 Ready，在响的只有 Watchdog，Chaos Mesh 的五个 Pod 都在、没有残留的 `NetworkChaos`，`oppenheimer` 命名空间没有注入的注解。
      - **底下的压测**：新场景 `test/k6/couponorder.js`。每次迭代一个新用户：领一张券，带这张券下单，等订单落库，随机等 0 到 60 秒，一半支付、一半取消。每秒 50 人次（约每秒 250 个请求，远低于领券第一版的上限每秒 200 张），10 分钟；第 4 分钟注入，不通 3 分钟，留 3 分钟看恢复。等的那 0 到 60 秒是有意的：任何时刻都有约 1500 笔已经锁了券、还没有结局的订单，故障的 3 分钟里它们照常支付和取消（支付和订单不依赖券服务），所以**核销和释放的事件是在券服务够不着依赖的时候到的**，这才是要验的。
      - 场景本机冒烟过（2026-12-21，**本机的数不是容量**）：1000 张的 direct 批次（无门槛减 1 元），每秒 10 人次 30 秒，`SETTLE_DELAY_MAX=10`：270 人次全部领到、带券下单、落库，125 笔支付、145 笔取消，没有一步失败；`recon -pairs coupon -settle 10s` 两个方向各 125 行、差异 0。默认的 `MAX_VUS`（50）在等的时候不够用，丢了 54 次迭代：上集群时 `MAX_VUS` 给到 3000。
      - 准备：一个新的 direct 批次（平台券，无门槛减 1 元，总量 8 万，两个实验共用；direct 是为了领券那一步的表现简单，gated 的见下面“不验的”）；20 个新 SKU（14347 到 14366，每个 4 万件，SKU 下次从 14367 起）；用户号另取一段，不和领券压测的 2^39 起那一段重叠。gateway `LOADTEST=1`、gateway 和 order 钉 2 个副本（和前几轮一样），本机先 `make down`；探针照常开着（它下的是不带券的订单，正好对照）。
      - **R1 coupon 到 `mysql-main` 不通 3 分钟**。Chaos Mesh 的 `NetworkChaos`（对象建在 `chaos-mesh`，选 `oppenheimer` 里 coupon 的两个 Pod，`direction: to`，`externalTargets` 写 `mysql-main-primary` 的 ClusterIP `10.43.240.213`，丢包 100%，`duration: 3m`；和阶段 4 的 K7 同一个做法，那次的教训是要写 Service 的虚拟地址）。动手前给 `oppenheimer` 加注入的注解，做完去掉。inventory、payment、location 连同一个 `mysql-main` 不受影响（只动 coupon 的出向）。注入前的假设：
        1. 领券全部失败（direct 的领券在请求里写库），答 503；这 3 分钟里没有新的带券订单进来。券号的节点号是从全局库租的，租约过期之后领券也发不出券号，结果一样。
        2. 已经锁了券的那约 1500 笔订单照常支付、取消，订单的状态照常变。coupon 消费 `order.events` 时写不了库，**原地重试、不进死信**（库不通不是 `Permanent`），`coupon.order-events` 的滞后涨到一两千；这些订单的券停在 `LOCKED`。
        3. 注入那一刻正在落库的少数带券订单：`Lock` 超时，order 里 coupon 的熔断器打开，之后带券的订单直接 `FAILED`（`COUPON_UNAVAILABLE`），库存释放。不带券的订单（探针）全程不受影响，落库的分区不堵。
        4. coupon 的两个 Pod 不重启，边车不摘它（答的是降级，不是 `UNAVAILABLE`）。**这一条没有把握**：就绪探针和租约过期之后进程怎么表现没有在集群上见过，要看。
        5. 撤掉之后一分钟内：消费者追上，已支付的订单的券变 `REDEEMED`，已取消的变 `AVAILABLE`，滞后回 0；领券恢复，熔断器合上。
        6. 告警：`BreakerOpen`（order 里的 coupon）会响；`ConsumerBlocked`、`ConsumerNotConsuming`、`CouponExpireFailing` 的 `for` 是 5 到 10 分钟，3 分钟的故障来不及响；`MySQLDown` 不响（库是好的）。
        7. 静下来之后 `recon -pairs coupon` 差异 0（两个方向：券用了订单没成、订单成了券没核销；订单取消了券没退），`coupon-batch-check.sh` 的八条成立。
      - **R2 coupon 到 Kafka 不通 3 分钟**。同样的 `NetworkChaos`，`externalTargets` 写 `kafka-kafka-bootstrap` 的 ClusterIP（`10.43.111.192`）加三个 broker 的 Pod 地址（客户端拿到元数据之后直连 broker；现在是 `10.42.3.133`、`10.42.0.25`、`10.42.1.252`，注入前重新读一遍）。9092 不经过边车。注入前的假设：
        1. 领券、`Lock` 都照常（只碰 MySQL），带券的订单照常落库、支付、取消。用户这 3 分钟看不出任何问题。
        2. coupon 收不到 `order.events`：这 3 分钟里结了局的订单（约 50 × 180 = 9000 笔）的券都停在 `LOCKED`。消费者被踢出消费组，恢复之后重新加入、从提交的位点接着读；重复投递的那几条影响 0 行。
        3. coupon 自己的 outbox（`coupon.events`）攒着发不出去，恢复之后补发。
        4. 撤掉之后一两分钟内滞后回 0，券的状态全部跟上。
        5. 告警：多半一条都不响（`ConsumerNotConsuming` 的 `for` 是 10 分钟）。**3 分钟里券的状态落后于订单而没有告警，这个结果本身要记下来。**
        6. 对账和 R1 的第 7 条一样。要专门看的一处：取消了的订单的券在这 3 分钟里是 `LOCKED`，用户这时拿它再下一单会被拒（`COUPON_ALREADY_USED`）；场景里每人只下一单，碰不到，记为没有验。
      - **每个实验之后**：等滞后回 0，`coupon-batch-check.sh`、`recon -pairs coupon`；两个都做完手工跑一次 `recon-daily`。
      - **影响和回退**：R1 的 3 分钟里用户领不了券、带券下单失败；R2 用户无感。撤：删 `NetworkChaos` 对象（到时它自己也撤），去掉命名空间的注解。撤掉之后探针 2 分钟不恢复、或者 coupon 的 Pod 在重启，就停下来查，不接着做下一个。
      - **不验的**：gated 的批次遇到断库。按代码看，落库停住超过回收的宽限期（1 分钟）之后，排着队的占用会被回收任务还掉，那些人得到过 200、最后没有券（`hold_gone`），个数约等于背压生效之前放进来的人数。这是第二版设计里写明的代价，要不要另做一轮去量它，等主人定。
    - **R1、R2 做了的**（2026-12-21 UTC，主人同一天同意了登记的做法）。和登记不一样的两处：SKU 用的是 14437 到 14456（14347 到 14436 阶段 10 已经用了，PROGRESS 里记的起始号是旧的）；模板 13、批次 47。07:40 gateway `LOADTEST=1`、钉副本，08:07 恢复、放开；注入的注解和两个 `NetworkChaos` 对象都去掉了。预检里 `recon.cdc-orders` 有 40 多条滞后（探针的流量，一直在动），带 `ROUND_SKIP_PREFLIGHT=1` 跑的。清单在 `tmp/8b-redeem/`，结果在 `tmp/k6/8b-r1-dbcut`、`tmp/k6/8b-r2-kafkacut`（都不入库）。
      - **R1 断库**（压测 07:43:17 起，07:47:01 注入，07:50:01 到期）。k6：领到 18253，带券下单受理 18151，落库 18063，支付 8809，取消 8846；领券失败 10311 次，下单 503 共 102 次，落库后 `failed` 88 笔。
        - 假设 1 成立，**但答的不全是 503**：断库 3 分钟里领券每秒约 50 次全部失败，其中 275 次是 **500**。原因：券号的节点号租约过期（`idgen: worker id lease expired`）在 coupon 里没有被当成降级，答成了 `Internal`。order 的受理在阶段 4 的 K2 之后专门处理过这个错误，coupon 写的时候漏了。
        - **假设 4 不成立：边车把 coupon 摘了**（`MeshEndpointEjected` 响了）。`Internal` 被调用方的边车算成 coupon 的失败，连续几次就摘。k6 看到的原因码里 `UNAVAILABLE`（边车没有可用的端点）8848 次，coupon 自己答的 `COUPON_UNAVAILABLE` 只有 1292 次。Pod 没有重启。**已经改了**（`Service.nextID`：租约过期、时钟回拨都答 `COUPON_UNAVAILABLE` 的降级错误），本机测试过，还没有上集群。
        - 假设 2 成立：`coupon.order-events` 的滞后涨到 2603，日志里是 `kafka handler failed, retrying`（`redeem coupon of order …`、`release coupon of order …`：`breaker: open`），没有进死信。
        - 假设 3 成立：注入时在路上的带券订单 102 笔受理时 503、88 笔落库后 `failed`；order 里 coupon 的熔断器打开。
        - 假设 5 成立，比预想的快：到期后 45 秒内滞后回 0、领券恢复到每秒 50。
        - 假设 6：`BreakerOpen` 响了三条（order 里的 `coupon`，coupon 里的 `coupon-db-0`、`coupon-db-1`），外加没有料到的 `MeshEndpointEjected`；别的没有响。
        - 压完库里：已核销 8811、可用 9036、锁定 406（压测结束时还在等的那些订单，15 分钟后超时关单释放）。9036 正好是取消 8846 加下单失败的 102 加 88；已核销比 k6 数的多 2，是结束时被打断的迭代。批次核对成立。
      - **R2 断 Kafka**（压测 07:56:03 起，07:59:51 注入，08:02:51 到期）。k6：领到 28553，全部受理、全部落库，支付 14041，取消 14130；整轮只有 1 个失败的请求（领券，`UNAVAILABLE`）。
        - 假设 1 成立：断开的 3 分钟里客户端只看到 200 和 202，速率没有变。
        - 假设 2 成立：滞后涨到 14237（`order.events` 里每笔订单不止一条事件，比估的 9000 多），到期后约一分半钟回 0。
        - 假设 5 成立：**3 分钟里上万笔订单的券状态落后，一条告警都没有响**。`ConsumerNotConsuming` 的 `for` 是 10 分钟；要更早知道得另加一条看滞后的规则。**主人定了加，加了**（2026-12-21）：`CouponSettleLagging`，`coupon.order-events` 的积压过 1000 持续 2 分钟，warning；阈值的来历写在规则的注释里（平时不超过 30；R1 断库 40 秒、R2 断 Kafka 15 秒过 1000），规则测试 q2，runbook 并在 [consumer-blocked.md](../runbooks/consumer-blocked.md)。08:59 UTC 应用到集群，Prometheus 里是 `ok`、`inactive`。没有在集群上真触发过。
        - 假设 3（outbox 攒着）没有看到数：查的指标名不对，没有再查。
        - coupon 的 Pod 没有重启。批次核对成立（两轮共 46806 张）。
      - **对账**：手工的 `recon-daily` 跑了两次。第一次（08:23 到 08:30 UTC）只核对到 07:53:17 之前建的订单（它有 30 分钟的沉淀期），盖住了 R1：差异 0。第二次（08:38 到 08:45 UTC）核对到 08:08:06，两个实验都盖住了：“订单对券”两个方向各 22856、22855 行，根相同，计数核对差异 0，全部各对差异 0。压测结束时还锁着的那些券在订单超时关单后都释放了：批次 47 最后是已核销 22852（8811 加 14041）、可用 23954、锁定 0。08:45 在响的只有 Watchdog。
      - **验收标准第二条在这两个实验里成立**：没有“券用了订单没成”，没有“订单取消了券没退”。
      - 留下的数据：一个模板、一个批次，约 4.7 万个用户各一张券、一笔订单；`oppenheimer`、`chaos-mesh` 里各多几个空的 `PodNetworkChaos` 对象（Chaos Mesh 的痕迹）。
    - 2026-12-21：杀 Pod 在第二版上做了（F1，见下面第二版的记录），第一版的批次没有做；“两步之间崩溃”只有测试覆盖；**核销途中断库、断 Kafka 没有做**，所以这一项没有勾。
- [x] 视压测结果做领券第二版（以 Redis 为准、异步落库），和第一版以及库存闸门的做法比
  - 主人 2026-12-20 定了：做，走“以 Redis 为准、异步落库”（压测一项“四个问题的答案”第 4 条的甲）；PR #46 合并（`e636475`）。分支 `phase-8b-claim-v2`。
  - [x] 设计 [8b（五）](../design/8b-coupon-claim-v2.md)，主人 2026-12-20 确认第 10 节的八件事都按建议；取舍在 [ADR-0072](../adr/0072-coupon-claim-gate-then-batch-landing.md)。要点：复用 `pkg/stockgate`（批次当 SKU、券号当订单号），放行后发 `coupon.claims`、同步答 200，coupon 自己按批消费、一个事务落一批；MySQL 的条件更新和唯一键仍是最后一道；`gated` 的批次配额要多少给多少。
  - [x] 实现（设计第 9 节的 1 到 5，2026-12-21，都在本机，没有提交）
    - 改了的地方：全局库迁移 `00007`（`coupon_batch.claim_mode`）、`coupon batch -gated`；`api/proto` 加消息 `CouponClaim`、topic `coupon.claims`（8 个分区，等于 slot 数）；`store` 加 `GrantUpTo`、`Tx.SlotQuotaForUpdate`、`RaiseSlotQuota`、`AddSlotClaimed`、`DecUserClaim`、`ExistingCoupons`；`service` 加 `gated.go`（受理）、`land.go`（按批落库）、`gatereaper.go`（回收）；`cmd` 接上 Redis（`redisx.OpenLazy`）、批消费者、回收任务、开关 `coupon_gate`；`pkg/stockgate` 加 `Reject`、`Idempotency`。新的环境变量：`REDIS_ADDR`、`REDIS_PREFIX`、`CLAIM_MAX_QUEUE`（2000）、`CLAIM_MAX_WAIT`（宽限期的一半）、`CLAIM_MAX_STALE`（16）、`CLAIM_REAP_GRACE`（1 分钟）、`CLAIM_REAP_INTERVAL`（10 秒）、`CLAIM_LAND_MAX_BATCH`（200）。
    - **实现时发现设计里没有想到的三件事**（设计文档已经照着改了，第 3、4.2、5 节）：
      1. **被库拒掉的占用不能用 `Abort`**。闸门是因为丢了数据才多放的，`Abort` 把这笔占用扣的数量和已领数原样加回去，下一个人照样被放行、照样被拒，只要还有人来就没有尽头。加了 `stockgate.Reject`：库说没有配额的，数量不加回；库说到上限或者这个键早有一张券的，用户的已领数不减。每拒一笔偏差就小一份。
      2. **配额不能在事务之前按消息的条数去要**。第一版写法是事务前估一个数去要，测试里立刻出了问题：重复投递的、被每人限领拒掉的那些多要了配额，留在那个 slot 上，另一个 slot 的最后一张就要不到（一个人丢了，一张券永远发不出去）。改成事务里先过“锁用户、查重、已领数加一”，数出准数，再去全局库要（`GrantUpTo`，带的是累计的目标值，同一批重做不会再分一次），提上来、写券。全局那一步自己先提交，不是跨库事务；它提交了、落库的事务没提交时，消息重新投递到同一个 slot、要的是同一个目标值。
      3. **Redis 整个丢了时，丢的是“放行了还没落库”的那些人**，不是后来多放进来的人：他们的占用没有了，落库认领不到。这和回收是同一条路（认领和回收互斥，占用不在就不写）。所以 `coupon.claim.lost` 多了一个原因 `hold_gone`（占用不在、券也不在库里），和库拒绝的三种（`no_stock`、`user_limit`、`duplicate_key`）分开记。
    - 还有两处和设计不一样：落库时逐条认领（每条一次 Redis 往返），没有做成一次往返发一串，压测时看它占落库多少时间再说；重放遇到还没被认领的占用时把消息再发一遍才答 200（上一次可能在放行之后、发消息之前崩溃了）。
    - 测试（`gated_test.go` 13 个，闸门对着真的 Redis，Kafka 用内存里的队列代替，带 `-race`）：300 人抢 50 张正好 50 张、全局分出去的正好 50；一个人 40 个键限领 3 张；同一个键 20 次并发；落库每一步之后崩溃再投递；发消息失败撤销受理；回收孤儿；回收和落库抢 200 笔（落库的加回收的等于 200，丢失数等于回收数，闸门剩的加库里的等于总量）；放行之后清掉 Redis；库拒绝的三种各一次并且偏差收敛；领取时间过后的重放；按 slot 的背压；闸门用不了时答降级错误。`pkg/stockgate` 加了两个。`make lint`、`make test`（coupon、pkg、api 三个模块）通过。
    - 本机端到端（`make up`、`make run`，真的 Kafka 和 Redis；**本机的数不是容量**）：300 张的 gated 批次、每秒 100 人次 10 秒、一成的人点两次：领到 300、“领完了”927、“到上限”23，库里 300 张、`allocated` 300、闸门 `avail` 0 `held` 0，`recon -pairs coupon` 差异 0，领到的请求 p99 5.3 毫秒。每秒 1500 人次 30 秒、10 万张的批次：48747 人次全部领到，p99 18.5 毫秒（第一版本机爬到 1200 时领到 94%）；发完时队列里 1644 笔，2 秒内排空；库里 48747 张，等于 `allocated`、各 slot 的配额和已领数之和；coupon 没有 ERROR、WARN 日志。
    - 没有做、记在这里的：已认领却没有结清的占用（落库的消息进了死信）只报出来，不自动处理；落库的事务里一条消息四五条语句、逐条执行，没有合成多行插入。
  - [x] 集群：values、告警、看板、runbook，部署（登记后问主人）
    - 文件备好了（2026-12-21，Sonnet 写、主会话读过 diff，**没有下发、没有部署**）：`deploy/cluster/services/coupon.yaml` 加 `REDIS_ADDR`（和 order 一样指向 `redis-gate` 的哨兵；`redis-gate` 没有密码和 ACL，没有 NetworkPolicy，6379、26379 不经过边车，不用加别的）；`business.yaml` 加 `CouponClaimLost`（critical，10 分钟里有增加就响）、`CouponLandingSlow`（落库延迟 p99 超过 15 秒持续 2 分钟，阈值是拟的，压测后定）、`CouponGateHoldsStuck`（已认领的占用 15 分钟没结清），`ConsumerNotConsuming` 的清单加 `coupon.claims`（没有流量时滞后是 0，不会误报；`ServiceMetricsMissing` 里 coupon 本来就在）；六个规则用例，`make rules-test` 通过；看板 `business-overview.json` 加一行七个面板；runbook `docs/runbooks/coupon-claim-gate.md`（七节，`TestParseRealRunbooks` 通过）。
    - `scripts/cluster/coupon-batch-check.sh` 加了一条对闸门的只读核对：静下来之后“闸门里还能放的 + 放行了还没结清的 + 库里的张数”等于总量；闸门里没有这个批次时跳过（在集群上对 direct 的批次 21 试过，八条照旧成立、这一条跳过）。
    - 还没做：runbook 里的 `redis-cli` 命令没有在集群上试过。
    - **登记：部署和压测**（2026-12-21 01:45 UTC 写的，还没有动。主人 12-21 说了：提交、推送、开 PR（#47，`9505bf9`），上集群，压 gated 的批次，故障实验，小结）。只读地看过（01:42 UTC）：三个节点 Ready、CPU 6% 到 14%；没有不正常的 Pod；闸门主库在 `redis-gate-0`。
      - **要动的地方**：
        1. 用 PR #47 的提交构建 coupon 的镜像（CI 通过之后），部署 coupon：values 多 `REDIS_ADDR`；启动时全局库迁移 `00007`（`ALGORITHM=INSTANT` 加一列）、建 topic `coupon.claims`（8 个分区）和它的死信 topic、消费者组 `coupon.claims`；`redis-gate` 上多出 `coupon:` 前缀的键（和 order 的库存闸门同一个实例）。别的服务不动。
        2. 下发告警规则和看板（`monitoring.sh rules`、`dashboards`）。
        3. 压测和上一次一样：gateway 用 `LOADTEST=1` 部署（只关按地址的限流），gateway、order 钉在 2 个副本，压完恢复；每轮新建一个 gated 的批次（模板 11）；从 Mac mini 发压，发压前本机 `make down`；探针不停，它的下单走同一个 `redis-gate`，它的成功率就是“抢券拖不拖累下单”的读数。
      - **轮次**（用户号从 2^39 起；找拐点的不重试）：
        | 轮 | 批次 | 发压 | 看什么 |
        |---|---|---|---|
        | G0 冒烟 | 1000 张、每人 1 张 | 每秒 100 人次 20 秒 | 路走得通、九条核对（多了闸门那一条）、指标在 |
        | G1 粗找拐点 | 200 万张 | 3 分钟从 0 匀速升到每秒 2000（和第 1 轮一样） | 拐点；先到头的是 gateway、coupon 的受理、Kafka、还是落库（背压按哪一条拒） |
        | G2 阶梯 | 200 万张 | 按 G1 的结果定五档，各 2 分钟，中间一档抓 pprof | 每档的耗时、落库延迟、每批条数、`redis-gate` 和分片库的负载、探针 |
        | G4 抢券 | 2 万张、每人 1 张 | 每秒 500 人次 150 秒、5 万个用户号、两成的人点两次、重试 2 次（和第 4 轮一样） | 正好 2 万张；多久领完；领完之后的请求的耗时（第二版不读库） |
        | G5 抢券 | 2 万张、每人 2 张 | 同上，1.5 万个用户号 | 正好 2 万张、每人不超过 2 张 |
      - 每轮之后 `coupon-batch-check.sh`（等队列排空）；`coupon_claim_lost_total` 应当没有；做完手工跑一次 `recon-daily`。
      - **回退**：coupon 用 `IMAGE_TAG=51aa378-p4` 再部署（迁移只加了一列，旧版本不读它；**退回之后 gated 的批次会被旧版本当成 direct 来领，退回之前先让它们的领取时间结束或者不再打它们**）；gateway 不带 `LOADTEST=1` 再部署，`loadtest.sh unpin gateway order`。探针的下单成功率掉下来、停压 2 分钟不恢复就停下来查。
      - **做了的**（2026-12-21 UTC）：CI 全过（`8662c92`）。01:54 coupon 换成 `8662c92-p4`（渲染结果和线上的比过，只差镜像 tag 和 `REDIS_ADDR`）：迁移到 `00007`，`coupon.claims` 8 个分区、3 副本；告警规则和看板下发了。01:55 gateway 用 `LOADTEST=1` 部署、gateway 和 order 钉在 2 个副本；本机 `make down`。各轮带 `ROUND_SKIP_PREFLIGHT=1`（理由同上一次）。02:21 gateway 恢复平常的配置、放开副本数。
      - **结果**（模板 11；结果在 `tmp/k6/8b-g*`，不入库）：
        | 轮 | 批次 | 人次 | 领到 | 其余 | 领到的请求 p50 / p99 | 第一版同一轮 |
        |---|---|---|---|---|---|---|
        | G0 冒烟 | 23 | 2249 | 1000 | “领完了”1249 | 7 / 50 毫秒 | 17 / 161 毫秒 |
        | G1 爬坡到 2000 | 25 | 199989 | 128849 | 背压的 429 共 71140，没有 503 | 18 / 73 毫秒 | 领到 53639，其余是 503 |
        | G2 阶梯 350 到 1040 | 27 | 373798 | 371883 | 429 共 1915（都在最后一档） | 12.5 / 51 毫秒 | 平台期每秒 205 张 |
        | G4 抢券，每人 1 张 | 29 | 76248 | 20000 | “领完了”52540、“到上限”3708 | 9.6 / 20 毫秒 | 正好 2 万张 |
        | G5 抢券，每人 2 张 | 31 | 76248 | 20000 | “领完了”54427、“到上限”1821 | 10.2 / 22 毫秒 | 正好 2 万张 |
        - **每一轮：零超发，`coupon.claim.lost` 一次都没有，回收任务没有还掉过占用**；`coupon-batch-check.sh` 九条都成立（第九条：闸门里还能放的加没结清的加库里的张数等于总量）。探针 35 分钟里 2100 个周期全部成功。coupon 没有 ERROR、WARN 日志。
        - **G2 各档**（每档最后 90 秒）：
          | 人次/秒 | 放行/秒 | 落库/秒 | 落库延迟 p50 / p99 | 每批条数 p50 / p99 |
          |---|---|---|---|---|
          | 350 | 350 | 349 | 0.08 / 0.44 秒 | 6 / 19 |
          | 520 | 462 | 462 | 0.13 / 0.49 秒 | 15 / 39 |
          | 690 | 632 | 631 | 0.15 / 0.50 秒 | 23 / 50 |
          | 860 | 802 | 797 | 0.25 / 0.96 秒 | 41 / 112 |
          | 1040 | 958 | 803 | 5.4 / 19.5 秒 | 150 / 199 |
          批是自己变大的：不忙的时候一批几条，延迟和逐条一样；忙起来一批一两百条。
        - **第二版的上限是落库，每秒 690 到 800 张**（G1 平台期 690，G2 最后一档 803），第一版是 200 到 330。受理没有到头：G1 里 gateway 每个 Pod 0.8 核、coupon 0.8 到 1.4 核、`redis-gate-0` 0.45 核、`mysql-main-0` 1.7 核，没有 503。
        - **落库慢在哪**（G1 平台期）：不是提交（每秒 7 次，p99 69 毫秒）。一批 200 条消息的语句是一条一条发的，每秒 2770 次执行、740 次查询，驱动每条语句先 prepare 一次（每秒 3500 次 prepare，p99 4.8 毫秒），再加每条消息两次 Redis 往返（认领、结清，每秒 3080 次脚本）。一个 slot 每秒落约 86 到 100 张，就是“一条消息十来毫秒的往返”。**提交从瓶颈里拿掉之后，下一个瓶颈是往返的次数。**下一步该做的是把一批的语句合成多行的（一批六七条语句），以及一次往返认领一串；没有在这次压测中途改，等主人定。
        - **`CLAIM_MAX_QUEUE` 的默认值 2000 太大**：一个 slot 每秒落 86 张时，队列满了要等 23 秒（G1 平台期落库延迟 p50 22 秒、p99 30 秒；闸门里未认领的占用最多 15895，就是 8 条队列都满了）。没有人丢券（宽限期是 60 秒），但领完马上下单会用不了券。按“每个 slot 的落库吞吐乘允许的等待”，现在的吞吐下等 5 秒是 400 到 500。新加的 `CouponLandingSlow`（p99 超过 15 秒）在 G1 里响了，是对的。
        - 做完手工跑了一次 `recon-daily`（结果见下一条）。留下的数据：批次 23、25、27、29、31，约 54 万张券。
      - 02:22 到 02:27 UTC 手工的 `recon-daily`（`recon-daily-manual-1797819721`）：5 分 23 秒，差异 0。02:28 在响的告警只有 Watchdog。
    - **落库改成多行语句**（2026-12-21，主人定的：做，先于故障实验，在实验里一起验证；PR #47 同一天合并了）。分支 `phase-8b-land-multirow`。
      - 改了什么：落库的事务从“每张券四五条语句”改成一批固定的八条（锁配额行；一条多行的 `INSERT … ON DUPLICATE KEY UPDATE` 锁住所有用户的计数行；读已领数；按幂等键查已有的券；给已领数加上去；多行插券；多行插流水；改一次 slot 的已领数）。判断挪到内存里，靠的是前两把锁；更新仍然带条件，改到的行数不对就整个回滚。闸门的认领、结清各一条管道（`stockgate.ClaimMany`、`SettleMany`，脚本不在时自己装载再重发）。
      - **改的时候发现原来的一个错**：同一批里同一张券的消息出现两次（受理时的重放会把消息再发一遍，两条多半在同一批里），每人限领不止 1 张时，逐条的那一版两条都去插入，第二条撞唯一键，整批被标成 `Permanent`。压测的批次重放的都是每人 1 张的，没有撞上。现在同一批里的重复在内存里认出来，有测试（`TestGatedLandingRepeatsWithinOneBatch`、`TestGatedLandingSameKeyTwoCouponsInOneBatch`）。
      - 多行插入撞唯一键时分两种：券号已经在库里（对着另一个键，数据不对，`Permanent`）；券号不在（幂等键被别的事务抢先写了，重来）。
      - 查询计划看过（本机 MySQL 9.7.4）：两个行构造的 `IN` 都是索引范围扫描。`make lint`（coupon、pkg）0 个问题，coupon 模块和 `pkg/stockgate` 的测试通过。
      - **登记：上集群复压**。构建 coupon 的新镜像并部署（没有迁移，values 不变；回退用 `8662c92-p4`）。gateway 再用 `LOADTEST=1` 部署、钉副本，本机 `make down`。重跑 G1（爬坡到 2000）和 G2 同样的五档，和上面的表比；然后接着做下面的故障实验，全部做完再恢复 gateway。
    - **登记：故障实验**（2026-12-21 02:30 UTC 写的，主人 12-21 看过，同意按这个做法做；在多行语句的镜像上做）。
      - **底下的压测**：每个实验一个新的 gated 批次（200 万张），每秒 400 人次（落库上限的一半）、重试 2 次、约 4 分钟，第 60 秒注入。gateway 再用 `LOADTEST=1` 部署、钉副本，做完恢复。探针不停。
      - **F1 落库途中杀 coupon 的 Pod**：`kubectl -n oppenheimer delete pod <coupon 的一个 Pod>`（不强制），60 秒后再删另一个。预期：零超发；被删的 Pod 手里那一批重新投递，认出已经写过的券；`coupon.claim.lost` 是 0（重新投递远在 60 秒的宽限期之内）；客户端看到短暂的 503 后重试成功。
      - **F2 闸门的 Redis 主从切换**：`kubectl -n redis delete pod redis-gate-0`（现在的主库），哨兵把 `redis-gate-1` 提成主库。**它同时是 order 的库存闸门**，探针的下单在切换的十几秒里会失败（阶段 4 做过同样的事）。预期：切换期间 gated 的领券答 503；切换丢掉的最后一段写入表现为 `coupon.claim.lost`（`hold_gone` 或者库拒绝的几种），数出来；零超发；做完看第九条核对偏了多少。
      - **F3 清掉闸门里领券的键**：在 `redis-gate` 的主库上只删 `coupon:gate:*` 的键（`redis-cli --scan --pattern 'coupon:gate:*'` 逐个 `DEL`；order 的键没有这个前缀，不碰）。预期：正在排队的那些人丢券（`hold_gone`，个数约等于当时的队列长度）；批次自动重新装载，之后的人正常领；每人限领、幂等键没了之后多放进来的被库拒掉；零超发；`CouponClaimLost` 会响（Agent 的 webhook 关着）。
      - 每个实验之后：`coupon-batch-check.sh`、`recon -pairs coupon`；三个都做完手工跑一次 `recon-daily`。
      - **回退**：F1 不用；F2 的主库留在切过去的那一边（两边是对等的），要切回来另说；F3 丢掉的只是压测批次在 Redis 里的状态，库里的券不受影响。任何一个实验之后探针 2 分钟不恢复就停下来查。
      - 这三个实验之外，计划里原来写的“两步配额之间崩溃”已经由测试覆盖（`TestGatedLandingIsRedeliverable`、第一版的 `TestRefillHealsAfterCrashBetweenTheTwoSteps`），“核销时断库、断 Kafka”是 8a 的路径，没有排进这一次。
    - **多行语句的镜像上集群复压和故障实验，做了的**（2026-12-21 UTC）：PR #48 CI 全过。03:18 coupon 换成 `1feb8f3-p4`，gateway 用 `LOADTEST=1`、钉副本，本机 `make down`；03:58 gateway 恢复、放开副本数。结果在 `tmp/k6/8b-m*`、`8b-f*`（不入库）。
      - **M1 爬坡到每秒 2000**（批次 33，和 G1 同样的发压）：
        | | 逐条语句（G1） | 多行语句（M1） |
        |---|---|---|
        | 领到 / 人次 | 128849 / 199989 | 199974 / 199991 |
        | 背压的 429 | 71140 | 0 |
        | 最后一分钟每秒落库 | 690 | 1688 |
        | 落库延迟 p50 / p99 | 22 / 30 秒 | 0.18 / 0.49 秒 |
        | 每秒语句执行 / prepare / 提交 | 2770 / 3500 / 7 | 219 / 394 / 55 |
        | 领到的请求 p50 / p99 | 18 / 73 毫秒 | 31 / 92 毫秒 |
        提交反而多了（一批小了，每批照样一次提交），语句少了一个数量级。
      - **M2 阶梯**（批次 35）。和登记的不一样：每秒 2000 没有找到拐点，所以没有重跑 350 到 1040 那五档，改成 1000 到 3000。
        | 人次/秒 | 放行/秒 | 落库/秒 | 落库延迟 p50 / p99 | 每批条数 p50 / p99 |
        |---|---|---|---|---|
        | 1000 | 999 | 1000 | 0.14 / 0.49 秒 | 35 / 50 |
        | 1500 | 1317 | 1318 | 0.17 / 0.50 秒 | 42 / 99 |
        | 2000 | 1815 | 1818 | 0.21 / 0.51 秒 | 76 / 183 |
        | 2500 | 2296 | 2302 | 0.25 / 0.79 秒 | 112 / 198 |
        | 3000 | 1833 | 1839 | 0.28 / 0.96 秒 | 141 / 199 |
        - **落库不再是上限**：每秒 2300 张时延迟 p99 不到 1 秒，背压没有触发过。`mysql-main-0` 不到 1 核，`redis-gate-0` 0.6 核，coupon 每个 Pod 0.8 到 1.1 核。
        - **新的上限在 gateway 到 coupon 之间**：最高一档 gateway 每秒答 182 个 503（整轮 17983 个 `UNAVAILABLE`，M1 里也有 17 个），coupon 自己只见到成功和业务拒绝。和边车对 coupon 的并发上限对得上（`deploy/cluster/mesh/coupon.yaml` 的 `http2MaxRequests: 128`，注着“8b 压测之后再定”）；gateway 两个 Pod 各到 1 核。边车的溢出计数没有直接看到（标签被裁掉了），是推出来的。**没有动这个上限。**
        - 最高一档放行数低是发压的问题：k6 默认的 100 万个用户号用完了，79977 个请求是同一个人再领，被“到上限”拒掉。
        - 批次核对成立，没有丢失，探针 1500 个周期全部成功。
      - **F1 落库途中杀 coupon 的 Pod**（批次 37，每秒 400，03:39:03 删一个、03:40:04 删另一个）：96999 人次全部领到，客户端一个错误都没有（不用重试），`coupon.claim.lost` 是 0，九条核对成立。和预期一样，比预期好的是连 503 都没有（优雅退出加边车摘除）。
      - **F2 `redis-gate` 主从切换**（批次 39，03:44:29 删 `redis-gate-0`，主库切到 `redis-gate-1`，之后没有切回）：
        - 约 12 秒里 gated 的领券答 503 `COUPON_UNAVAILABLE`（12908 次；4199 人次重试两次仍然没有结果，k6 的重试间隔比切换短）。熔断在 03:44:41 半开、恢复。
        - 落库在这 12 秒里停着重试（`claim 1 holds … breaker: open`，退避到 5 秒），恢复后接着落。
        - **零超发，零丢失，第九条核对分毫不差**（1907367 + 0 + 92633 = 2000000）：这一次切换没有丢写入。和预期“会丢最后一段”不一样：Pod 是正常删的，Redis 收到 SIGTERM 之后从库是跟上的。要看到丢写入得用强杀或者断网，没有做。
        - 探针约 10 个周期没完成（下单走同一个闸门），之后恢复。
      - **F3 清掉闸门里 `coupon:gate:*` 的键**（批次 41，03:51:01 开始，`--scan` 配 `UNLINK`，194 万个键删了 23 秒）：
        - 用户看到的：96990 人次得到 200，库里 96983 张，**丢了 7 个人**（`hold_gone` 7 次，日志和指标对得上），另有 9 个 429。零超发，每人最多 1 张。`CouponClaimLost` 响了。批次自动重新装载，之后的人照常领。
        - **闸门和库偏了 34**：静下来之后闸门里 `avail` 1903105、`held` −54，加库里的 96983 是 2000034。原因是这种删法不是一瞬间的：批次被重新装载（可放数量 = 总量 − 库里已领的）的时候，还有占用没被删到的消息在路上，它们后来照常落库，库里多了，闸门没有再扣。`held` 是负的同理（结清的是装载之前的占用）。**这正是设计第 5 节说的“闸门偏大”**：偏出来的那些人会在批次尾声被库拒掉（`no_stock`），每拒一个偏差小一份。真的丢数据（主从切换丢最后一段）也是这个形状。
        - 还留下 28 个没有内容的占用索引（`gate:holds` 4 个、`gate:claimed` 24 个，占用本身被删了）：`CouponGateHoldsStuck` 进了 pending。这是逐个删键才有的半截状态。03:58 在没有流量的时候把 `coupon:gate:*` 又清了一遍（66343 个键），索引干净了。
        - `coupon-batch-check.sh` 的第九条原来只认非负的数，`held` 是负的时候当成“没有装载”跳过了，改成了认负数（会报 FAIL）。
      - **看日志的办法错了一次**：前面几轮说“coupon 没有 ERROR、WARN 日志”用的是 `kubectl logs`。它只给当前这个日志文件，而 coupon 每个请求一行 INFO，每秒几百上千人次时几分钟就轮转一次，早先的行看不到。F3 的 7 条 ERROR 就是这样没查到的，改从 Loki 按时间段查才有。前面几轮“没有丢失”的依据是 `coupon_claim_lost_total` 和批次核对，结论不变；但“没有 WARN”那句没有依据，G、M 各轮的日志没有回头从 Loki 查。coupon 的日志一小时 1.3 GiB，Loki 一次查询的上限是 1 GiB，要按两分钟一段查。
      - 做完手工跑了 `recon-daily`（结果见 PROGRESS）。留下的数据：批次 33、35、37、39、41，约 147 万张券。
    - **登记：调高 gateway 到 coupon 的并发上限再压一轮；删全局库的七张旧表**（2026-12-21 约 04:30 UTC 写的；主人同一天说了：#48 合并，上限可以调高再跑一轮，旧表可以删了）。分支 `phase-8b-claim-ceiling`。
      - **并发上限**：`deploy/cluster/mesh/coupon.yaml` 里 gateway 到 coupon 的出站 128 改 512，coupon 的入站 512 改 1024（和 order 那一组一样）。`services.sh deploy` 会应用。回退：改回去再应用。
      - **这一轮（C1）**：gateway `LOADTEST=1`、gateway 和 order 钉 2 个副本（和前面一样，好比）；一个 400 万张的 gated 批次，`USER_COUNT=4000000`（上一轮 100 万个用户号不够用）；阶梯 2000、3000、4000、5000、6000，各 2 分钟，不重试。看先到头的是哪里。最多留下约 240 万张券。做完恢复 gateway、跑 `recon-daily`。
      - **删旧表**：全局库 `coupon_db` 里的 `moved_coupon_flow`、`moved_coupon_lock`、`moved_coupon_lock_item`、`moved_coupon_refund`、`moved_outbox`、`moved_user_batch_claim`、`moved_user_coupon`（分片迁移时改名留下的，共 86 行，数据早已在分片库里）。删之前 `mysqldump` 到本机 `tmp/`（不入库）。在主库上 `DROP TABLE`，从库跟着删。**删了之后不能再退回分片之前的镜像**（本来也不能）。
    - **做了的**（2026-12-21 UTC）：PR #48 合并了。
      - 04:20 七张 `moved_*` 表删了（先导出到本机 `tmp/8b-moved-tables/moved-2026-12-21.sql`，20 KB，不入库）；主库、从库上 `coupon_db` 都只剩 `coupon_batch`、`coupon_batch_slot`、`coupon_template`、`goose_db_version`、`idgen_worker`。
      - 04:21 并发上限生效（`DestinationRule gateway-to-coupon` 512，`Sidecar coupon` 入站 1024），gateway `LOADTEST=1`、钉副本；04:36 gateway 恢复、放开副本数。
      - **C1 阶梯 2000 到 6000**（批次 43，结果在 `tmp/k6/8b-c1-stages`）：215.9932 万人次，领到 663748，429 共 1159100，503 共 337084（`COUPON_UNAVAILABLE` 104475、gateway 自己答的 `UNAVAILABLE` 13186、没有原因码的 5xx 219423）。零超发，`coupon.claim.lost` 是 0，九条核对成立；探针 840 个周期里失败 1 个。
        | 人次/秒 | 放行/秒 | 落库/秒 | 429/秒（规则） | 503/秒 | 落库延迟 p99 |
        |---|---|---|---|---|---|
        | 2000 | 2000 | 1993 | 0 | 0 | 0.50 秒 |
        | 3000 | 549 | 534 | 1765（stale） | 23 | 0.95 秒 |
        | 4000 | 602 | 308 | 2657（stale） | 156 | 1.6 秒 |
        | 5000 | 975 | 810 | 2477（stale） | 366 | 2.0 秒 |
        | 6000 | 889 | 889 | 2963（stale） | 326 | 1.9 秒 |
        - **调高上限有用的那一半**：每秒 2000 那一档 2000 个全部放行、没有 503（M2 同一档放行 1815）。
        - **过了每秒 2000 多之后不是持平，是塌下去**：放行从 2000 掉到 550 到 975，一直到这一轮结束都没有回来。落库是好的（延迟 p99 不到 2 秒），拒绝的是背压的 `stale` 那一条（“排队超过等待时限的占用太多”）。
        - **原因是一条正反馈**：① 过载时 coupon 调闸门变慢（3000 那一档 `evalsha` p99 0.38 秒，受理路径的时限是 300 毫秒，每秒约 23 次超时；Redis 自己只用 0.4 核，慢在调用方这一头，这台节点 CPU 84%，具体慢在哪没有查）。② 超时的那些调用，脚本在 Redis 里其实执行了：占用登记了，coupon 却以为没成，答 503，也不发消息。这些占用没有人认领，要等回收任务过 60 秒的宽限期来还（这一轮回收了约 7900 个）。③ `stale` 这条规则的门槛是“超过 30 秒没被认领的占用多于 16 个”（`CLAIM_MAX_STALE`），它本来是用来发现落库停了的，这里被孤儿占用触发了，于是几乎所有人都被拒。④ 被拒的请求照样要跑一次受理的脚本（背压是在脚本里判的），所以拒绝并没有让闸门那一头的负载降下来，超时继续、孤儿继续，规则一直亮着。
        - **所以现在的上限是每秒 2000 出头，而且过了它是个悬崖**。这是第二版的一个设计问题，不是参数问题，没有在这一轮里改。能做的（等主人定）：受理时闸门调用超时之后，对这个券号补一次“没认领就归还”（券号是调用之前就生成的）；`stale` 只数“落库的心跳也停了”时的；把背压挪到脚本前面的一次便宜的读上。
        - **这一轮服务端的数要打折看**：压完 `OtelCollectorRefusing` 在响（日志、链路、指标三种都被采集器拒收过），所以上表里 3000 以上各档从 Prometheus 取的速率可能偏低。k6 自己数的（领到 663748，和库里的张数一样）和各种状态码的个数不受影响，“塌下去”的结论靠的是它们。压到每秒几千人次时采集器先扛不住，是另一个没查的问题。
        - 手工的 `recon-daily`（04:36 UTC）见 PROGRESS。留下的数据：批次 43，约 66 万张券。
    - **修 C1 的悬崖**（2026-12-21，主人定的：按建议做第一条）。
      - **做法和当时建议的不一样，改之前想清楚的**：建议的是“闸门调用超时后，对这个券号补一次没认领就归还”。它和客户端的重试打架：客户端收到 503 会带同一个键重试，重试在闸门里是重放，重放看到占用在、没被认领，会把消息发出去并答 200；这时再把占用还掉，那条消息落库时认领不到，一个得到过 200 的人就没有券了（`hold_gone`）。归还和重放是相反的两件事，要分清先后得在 Redis 里再加一把锁。
      - **改成了补发**：超时之后等 1 秒去看那笔占用（`Service.finishUnknownAdmission`），在、没被认领就把消息发出去，这张券照常落库。它和重放做的是同一件事，做两遍无害（同一批里的重复落库认得出来，上一个 PR 刚补的）。代价：没有重试的人也领到了一张；超时本来就是“不知道成没成”，这里定成“成了”，和第一版提交超时一样。尽力而为：同时在等的最多 2048 个，失败了留给回收任务。
      - 指标 `coupon.claim.unknown_admissions{outcome}`（sent、absent、claimed、failed、dropped），加进了 `loadtest-round.sh` 的快照。测试三个：回复丢了的受理会落库、重试先到时不丢人、没执行的不补发（用一个 go-redis 的 hook 让脚本执行、回复出错）。`make lint`、coupon 模块的测试通过。
      - 没有做的另外两条（`stale` 只在落库的心跳也停了时才算；背压挪到脚本前面）：先看这一条够不够。
      - **登记：上集群再压一轮（C2）**：构建 coupon 的新镜像并部署（没有迁移；回退用 `1feb8f3-p4`）；其余和 C1 完全一样（gateway `LOADTEST=1`、钉副本、400 万张、400 万个用户号、阶梯 2000 到 6000）。看放行还塌不塌、`stale` 还响不响、`unknown_admissions` 各结果有多少、有没有丢失。做完恢复 gateway、跑 `recon-daily`。
      - **C2 做了的**（2026-12-21 UTC，主人同一天同意了这个做法和这一轮）：PR #49 CI 全过。06:38 coupon 换成 `23e461d-p4`，gateway `LOADTEST=1`、钉副本，本机 `make down`；06:53 gateway 恢复、放开副本数。批次 45，结果在 `tmp/k6/8b-c2-stages`。
        | 人次/秒 | C1 放行/秒 | C2 放行/秒 | C2 的 429/秒 | C2 的 503/秒 | C2 落库延迟 p99 |
        |---|---|---|---|---|---|
        | 2000 | 2000 | 2004 | 0 | 0 | 0.50 秒 |
        | 3000 | 549 | 2185 | 0 | 306 | 1.4 秒 |
        | 4000 | 602 | 1948 | 0 | 981 | 2.6 秒 |
        | 5000 | 975 | 1776 | 0 | 1185 | 2.6 秒 |
        | 6000 | 889 | 1604 | 0 | 1135 | 2.8 秒 |
        - **悬崖没有了**：过载时放行留在每秒 1600 到 2200（C1 是 550 到 975），`stale` 整轮只拒了 54 次（C1 是 115.9 万次），回收任务只还了 4 个占用（C1 约 7900 个）。k6 数到领到 1144962（C1 是 663748）。
        - **补发的代价量出来了**：库里 1172713 张，比 k6 得到 200 的多 27751 张，就是那些“答了 503、其实放行了、事后补发”的（指标上 `sent` 约 28200）。零超发，`coupon.claim.lost` 是 0，九条核对成立。
        - **还不是平的**：负载越高放行越低（2185 降到 1604），503 涨到每秒 1100 多。原因还是 coupon 调闸门超时（`evalsha` p99 0.5 到 0.9 秒，每秒 350 到 1050 次超时）。事后核对里 `absent` 有 37 万次而 `sent` 只有 2.8 万次：**绝大多数超时的调用根本没有在 Redis 里执行**，Redis 自己只用 0.5 核。所以慢在 coupon 这一头发出去之前，多半是连接池在排队（`pkg/redisx` 的默认池大小），没有证实，没有改。`dropped` 约 490 次（同时在等的超过了 2048）。
        - 探针 840 个周期里失败 6.5 个（C1 是 1 个）：过载时放行的多了，同一个 `redis-gate` 和 gateway 上的下单受的影响也大了一点。
        - 服务端的数同样要打折看：压完 `OtelCollectorRefusing` 又在响。上面“领到”“库里的张数”不受影响。
        - 手工的 `recon-daily`（06:53 UTC）7 分 21 秒，差异 0。留下的数据：批次 45，约 117 万张券。
    - **runbook 的命令在集群上试了一遍；顺带看到压测留下的键把 `redis-gate` 占到了 66%**（2026-12-21 约 07:10 UTC，全是只读的，什么都没有改）。
      - [coupon-claim-gate.md](../runbooks/coupon-claim-gate.md) 里的命令逐条跑过：问哨兵主库、`zrange coupon:gate:claimed`、`degrade.sh coupon`、十一条 PromQL 都能用，指标名都对得上。主库现在在 `redis-gate-1`，runbook 里写的 `redis-gate-0` 是从库，读没有问题。
      - **内存量出来了**（设计 8b（五）第 8 节留的“先量内存”）：券的第二版上集群之前 `redis-gate` 用 130 MiB，C1 之后 267 MiB，C2 之后 **505 MiB，上限 768 MiB 的 65.6%**。`RedisGateMemoryHigh` 的线是 70%，没有响过；**order 在 85%（653 MiB）停止受理下单**（ADR-0034），还差 148 MiB。
        - 多出来的 375 MiB 是批次 43、45 的 183.6 万个领到券的人留下的，**每人约 204 字节**：一个幂等键 `coupon:gate:idem:<用户>:<键>`（约 150 字节，TTL 是“到领取结束再加 1 小时”，批次 45 的要到 12-22 约 07:40 UTC 才过期，批次 43 的早两个多小时），加 `coupon:gate:bought:<批次>` 这个 hash 里的一项（约 53 字节，**没有 TTL，没有任何代码删它**，现在两个 hash 共 93 MiB）。
        - 03:51 UTC 内存回到过 132 MiB，是 F3 把 `coupon:gate:*` 全删了，不是它自己降的。
      - **这说明三件事**：
        1. **再压一轮 C2 那么大的（多 238 MiB）就过 85%，下单会停**。coupon 受理时不看闸门的内存（order 看），它会一直写到 100%，那时闸门上所有的写入都失败，就是 3b 第 2 轮那一次事故。**清掉这些键之前不要再打 gated 的批次。**
        2. 一个真的 400 万张的批次领完要 4000000 × 204 字节，约 780 MiB，单独就超过了上限。
        3. `bought` 只增不减：批次结束之后它一直留着。
      - **没有动手的、等主人定的**（建议做前两条）：
        1. coupon 受理时照 order 的做法采样闸门的内存、到水位就答 503（`COUPON_UNAVAILABLE`）。水位定得比 order 低（比如 70%），内存紧的时候先停的是领券，不是下单。
        2. 批次的领取结束、宽限期过了、没有占用之后，把它从闸门里卸掉（`gate:sku:<批次>`、`gate:bought:<批次>`、`gate:skus` 里的那一项；大 hash 用 `UNLINK`）。幂等键自己会过期。
        3. 给券单独一个 Redis 实例，和下单的闸门隔开。最干净，但多一组主从加哨兵，节点内存要算。
        4. 缩短幂等键的 TTL（比如 10 分钟）。现在不能直接缩：领取期间键过期之后的重放会在闸门里撞上每人限领，答成“到上限”而不是原来那张券，要在这条拒绝的路上补一次按幂等键读库。
      - **主人 2026-12-21 定了**：键不删，等幂等键自己过期；做前两条。
      - **前两条做了**（2026-12-21，本机，[ADR-0073](../adr/0073-coupon-gate-memory-watermark-and-unload.md)；**12-21 08:57 UTC 上了集群**，镜像 `ddbf7b1-p4`，PR #50 合并之后从 `main` 构建的；和线上的渲染结果只差镜像和版本号；两个副本起来后日志里没有 WARN、ERROR，`gate-memory`、`gate-reaper` 都启动了，探针全通，在响的只有 Watchdog）：
        - `pkg/stockgate` 加 `Unload`：没有占用的 SKU 连同每人已购数量、登记一起拿掉（大 hash 用 `UNLINK`），有占用时不动。
        - coupon 加 `gatememory.go`（和 order 的同名文件一个做法）：每个副本一秒采样一次闸门的内存，gated 的批次受理前看，到 70% 答 503 `COUPON_UNAVAILABLE`；环境变量 `CLAIM_GATE_MEMORY_WATERMARK_PERCENT`。指标 `coupon.claim.gate_full`。
        - 回收任务每分钟看一遍：领取结束超过 1 小时的批次调 `Unload`。指标 `coupon.gate.unloaded`。卸掉之所以安全：领取结束之后受理不再对这个批次调 `Hold`，只答重放。
        - 测试：`TestUnload`（`pkg/stockgate`）、`TestGatedMemoryWatermark`（到水位拒绝且什么都不写、已放行的照常落库、采样过期后照常受理、降下来恢复）、`TestGatedReaperUnloadsEndedBatches`（没结束的、没过等待期的、有占用的都不动；卸掉之后重放照旧、新请求是“不在领取时间”、另一个批次的每人已领数不受影响）。
        - **还要看的（12-22）**：闸门里现在登记着的只有批次 43、45。43 的领取到 12-22 04:21:57 UTC 结束，约 05:22 被卸；45 到 06:39:02 结束，约 07:39 被卸。那之后 `coupon:gate:skus` 应当是空的，两个 `bought` 的 hash（93 MiB）没有了，`coupon_gate_unloaded_total` 是 2（这个计数器第一次加之前在 Prometheus 里查不到，是正常的）。上线时闸门的内存是 514 MiB（66.9%），离 70% 的水位只差 3 个点：**幂等键过期之前 gated 的批次很可能一打就被水位拒掉**，这正是它该做的。
        - **12-22 核对了，两个批次都卸掉了**（07:46 UTC，只读）：coupon 的日志里两条 `batch unloaded from the coupon gate`，批次 43 在 05:22:15、批次 45 在 07:39:16，都是领取结束后 1 小时零十几秒；`coupon:gate:skus` 空了，两个 `bought` 的 hash 都没有了，`coupon_gate_unloaded_total` 是 2。闸门的内存 137 MiB（17.8%），库里剩 7738 个键，回到了压测之前的底数（130 MiB）；比估的 31% 低，是因为幂等键和 hash 一起没了（31% 只算了幂等键过期）。中途 06:51 时是 390 MiB（50.7%）：批次 43 卸了，批次 45 的 117 万个字段和幂等键还在。这 4 小时里 coupon 两个副本没有 WARN、ERROR，在响的只有 Watchdog。**没有验证的**：水位真的拒绝（`coupon_claim_gate_full_total` 没有出现过，内存没有到过 70%）；有占用时不卸（只有单元测试）。
  - [x] 同样的轮次压 `gated` 的批次，和第一版比；故障实验并进上一项一起细化
- [x] 阶段 8 留下的三个问题：过载时 coupon 调闸门慢在哪、gated 的批次遇到断库丢多少人、F2 用强杀再做一次（主人 2026-12-22 说“可以做阶段 8 留下的三个问题”）
  - **登记**（2026-12-22 约 14:30 UTC 写的，还没有动集群）。只读地看过：三个节点 Ready；在响的只有 Watchdog；没有残留的 `NetworkChaos`、`PodChaos`，`oppenheimer` 没有注入的注解；闸门主库在 `redis-gate-1`（`k3s-agent-2`），内存 148 MiB / 768 MiB，从库 `redis-gate-0` 的链路是 up；`mysql-main` 主库在 `mysql-main-0`（`10.42.3.135`，Service `10.43.240.213`，和 R1 那次一样）。
  - **三轮共用的**：gateway 叠 `LOADTEST=1` 部署、gateway 和 order 钉 2 个副本、两个对账 CronJob 暂停，全部做完再恢复；本机 compose 停着；探针不停（它的下单走同一个 `redis-gate`）。每轮一个新的 gated 批次（模板 11），`-claim-until` 给到开始后 40 分钟：领取结束 1 小时后闸门自己把它卸掉（ADR-0073），不用等一天。三轮最多往闸门里写约 330 MiB，加上现在的 148 MiB 是 62%，在 coupon 的水位（70%）和 order 的水位（85%）以下；每轮之前看一眼内存，过 60% 就不跑下一轮。每轮之后 `coupon-batch-check.sh`，全部做完 `recon -pairs coupon`、手工的 `recon-daily`。次序是下面的一、二、三：三会把闸门主库切到另一个节点，放在最后，免得一和 C2 比的时候多一个变量。
  - **一、调闸门慢在哪**。
    - **先从 C2 留在 Prometheus 里的数查的**（12-21 06:41 到 06:51 UTC，只读）：
      - **连接池是满的**。coupon 开闸门的 Redis 用的是 `pkg/redisx` 的默认池子，每个 Pod 32 条。3000 那一档起两个 Pod 的 64 条全部在用（`db_client_connections_usage{state="used"}` 顶在 64），每秒约 3100 次调用要等连接（`db_client_connections_waits`），等的时间合计每秒 570 到 770 秒，**平均一次调用等约 0.2 秒**，而受理的时限是 300 毫秒。这就是“超时的调用绝大多数没有在 Redis 里执行”（`absent` 每秒 800 到 1100，`sent` 每秒 66 到 87）：它们是在池子上等到了时限，命令根本没发出去。go-redis 自己的 `pool_timeout` 是 0：等连接的时限（2 秒）比请求的时限长，先到的是请求的 ctx，所以指标上是 `timeout` 而不是 `pool_timeout`，当时没认出来。order 在 1d 撞过同一件事（设计 1d 的 8.18），之后它的池子是 128；coupon 写的时候没有带上。
      - **池子满是结果，起因是每次往返变慢了**。`evalsha` 的中位数：空闲时 0.28 毫秒，2000 那一档 8.3 毫秒（那时 64 条连接只用到 15 到 17 条，没有排队），过载时按“64 条连接每秒做完约 2800 次”算是每次约 23 毫秒。脚本本身是几十微秒，`redis-gate-1` 只用了 0.4 到 0.56 核。同一时间 **`k3s-agent-2`（闸门主库、一个 coupon、一个 gateway 都在上面）的 CPU 是 92% 到 97%**，另一个工作节点 71% 到 79%；`k3s-agent-2` 上的那个 coupon 只拿到 0.8 核，另一个节点上的拿到 1.3 核。coupon 没有 CPU 上限（没有被限流的记录），coupon 和 `redis-gate` 的 CPU requests 都是 100m：节点抢 CPU 时按 requests 分，它们排在后面。这和阶段 9 的结论是同一件事（风控那一跳的 40 毫秒在两头抢 CPU 上，ADR-0080）。
      - **没有直接量到的**：这 8 到 23 毫秒里 coupon 这一头（goroutine 等调度）和 Redis 那一头（进程等 CPU）各占多少。coupon 没有导出调度延迟的指标，`redis-gate` 没有按命令的服务端耗时。
    - **再压一轮（C3）验证**：coupon 加环境变量 `REDIS_POOL_SIZE`（不设就是原来的 32），构建一个带它的镜像，values 里设 128 部署；其余和 C2 完全一样（400 万张的 gated 批次、`USER_COUNT=4000000`、阶梯 2000 到 6000 各 2 分钟、不重试、中间抓 coupon 的 pprof）。压完 coupon 退回 `ddbf7b1-p4`（`main` 上的那一版），再做二和三。
    - **预期**：等连接的次数降到接近 0；`evalsha` 自己的耗时还是几十毫秒甚至更长（同时在途的多了，节点还是满的）；超时不会消失，但会从“没执行”（`absent`）变成“执行了、回复晚了”（`sent`，也就是答 503 之后补发的那种）；放行的速率比 C2 高不了多少。如果放行明显高了（比如 4000 那一档从 1948 到 3000 以上），那池子才是上限，默认值该改；如果只是 `absent` 变成了 `sent`，那小池子其实在替 Redis 挡并发，改大反而多出“答了 503 其实领到”的人。
    - **回退**：`IMAGE_TAG=ddbf7b1-p4 scripts/cluster/services.sh deploy coupon`（没有迁移，values 不带 `REDIS_POOL_SIZE`）。
    - **C3 做了的**（2026-12-22 UTC；批次 51，15:27:27 到 15:37:30，结果在 `tmp/k6/8b-c3-pool128`，不入库）。15:25 起 gateway 叠 `LOADTEST=1`、gateway 和 order 钉 2 个副本、两个对账 CronJob 暂停；coupon 换成 `3556722-dirty-20261222152318-p4`（工作区构建的，带 `REDIS_POOL_SIZE`），叠 `deploy/cluster/services/loadtest-pool128/`（`LOADTEST_POOL128=1`，渲染结果和线上只差镜像和这一个变量）；15:40 退回 `ddbf7b1-p4`，清单和实验前逐行相同。215.99 万人次，k6 数到领到 691386，库里 713512 张（多的 22126 张是答了 503 之后补发的），零超发，九条核对成立。
      | 人次/秒 | C2 放行/秒（池子 32，没有风控） | C3 放行/秒（池子 128，有风控） | C3 的 503/秒 | C3 结果不明的受理：没执行 / 补发 |
      |---|---|---|---|---|
      | 2000 | 2004 | 1864 | 133 | 4704 / 980 |
      | 3000 | 2185 | 1461 | 约 1100 | 24650 / 6192 |
      | 4000 | 1948 | 1160 | 约 2100 | 17312 / 3287 |
      | 5000 | 1776 | 399（另有 `stale` 拒 865） | 约 2000 | 29193 / 3805 |
      | 6000 | 1604 | 1054 | 约 1900 | 33452 / 4828 |
      - **这一轮和 C2 不是只差一个池子，登记时漏了**：阶段 9 之后领券前面多了风控那一跳（gateway 先问 risk，问不到就按预案拒绝）。这一轮 139.9 万次没领到里 **62.8 万次是 `RISK_UNAVAILABLE`**，`COUPON_UNAVAILABLE` 只有 15 万次（C2 是 39.5 万次）。risk 和它的边车一共用掉 1.1 到 1.5 核，2000 那一档两个工作节点的 CPU 已经是 90% 和 96%（C2 同一档是 72% 和 92%）。所以**表里两列不能直接比**。
      - **顺带量出来的一件事：风控接进来之后，领券的容量从每秒 2000 出头降到了 2000 以下**。2000 那一档就有每秒 133 个 503 和 68 次闸门调用超时，C2 同一档两个数都是 0。阶段 9 的压测里领券只有每秒 20 次的背景流量，没有量过这个。
      - **预期里对的一半**：改大池子没有让放行变多。**错的一半**：等连接没有消失（每秒 350 到 1300 次，合计每秒等 50 到 340 秒），`absent` 也没有变成 `sent`。原因是往返比 C2 慢得多：每秒不到 2000 次调用时 `evalsha` 的中位数就是 39 到 87 毫秒（C2 的 2000 档是 8 毫秒），之后到 70 到 270 毫秒；在用的连接最多到 236 条（两个 Pod 共 256 条）。**每秒不到两千次调用占着一两百条连接，每条各自等几十上百毫秒，而 `redis-gate-1` 只用了 0.28 到 0.45 核、coupon 每个 Pod 0.5 到 0.75 核**：两头都没有在算，是在等。池子大小不是原因，改大只是让更多的调用同时在等。
      - **还是没有分开的**：等的是哪一头。coupon 的 goroutine 快照没有符号（镜像带 `-s -w`），而且抓的那一刻只有 165 个 goroutine，看不出来；CPU 剖析里 coupon 只有 0.43 核，两成在系统调用上。
    - **补一轮短的把两头分开（C4，登记）**：`main` 上的镜像（池子 32，就是现在线上的样子，风控照常在路上），一个新的 gated 批次，每秒 3000 人次 3 分钟、不重试（约放行 30 万张，闸门多 60 MiB 上下）。发压期间从三个位置同时量延迟：① 在 `redis-gate-1` 的容器里对本机 `redis-cli --latency-history`（每 10 毫秒一个 `PING`，只读；量的是 Redis 进程自己多久答一次，不含网络和 coupon）；② 在 `redis-gate-0` 的容器里（另一个节点）对主库做同样的事（多了跨节点的网络）；③ coupon 自己记的 `evalsha` 耗时。①就是几十毫秒，那是 Redis 进程在节点上抢不到 CPU（requests 100m）；①②都是一毫秒上下而③是几十毫秒，那慢在 coupon 这一头（等连接、等调度）。
    - **C4 做了的，慢在 Redis 那一头**（批次 53，15:42:24 到 15:45:31 UTC，`tmp/k6/8b-c4-latency`，探针的原始输出在 `tmp/p8-left/c4-lat-*.txt`，都不入库）。每秒 3000 人次里领到 216264（每秒约 1200），没领到的 331219 次里 `RISK_UNAVAILABLE` 229329、`COUPON_UNAVAILABLE` 47061。
      | 每 10 毫秒一个 `PING` | 空闲时 | 发压的 3 分钟（每 10 秒一段的平均值 / 各段的最大值） |
      |---|---|---|
      | ① `redis-gate-1` 容器里对本机 | 平均 0.10 毫秒，最大 1.7 | **10 到 25 毫秒** / 70 到 340 毫秒 |
      | ② `redis-gate-0` 容器里（另一个节点）对主库 | 平均 0.25 毫秒，最大 1.4 | 11 到 25 毫秒 / 73 到 356 毫秒 |
      | ③ coupon 记的 `evalsha`（中位数 / p99） | 0.25 / 0.5 毫秒 | 44 到 276 毫秒 / 0.46 到 0.9 秒 |
      - **①和②几乎一样，都比空闲时慢两个数量级**：跨节点的网络只多 0.2 到 0.5 毫秒，慢的是 Redis 所在的那个容器。连一个 `PING` 都要等十几毫秒。
      - **不是 Redis 在忙**：这 3 分钟 `redis-gate-1` 用了 0.31 到 0.49 核；`evalsha` 的服务端耗时平均 91 微秒、`PING` 1.8 微秒（`INFO commandstats`）。按每秒两千多次脚本算，主线程四成时间在干活，排队等它不该超过一毫秒。**也不是盘**：`aof_delayed_fsync` 从启动到现在只有 1，节点的 iowait 3%。
      - **是容器等 CPU**：`k3s-agent-2` 这 3 分钟 CPU 96%，`redis-gate` 的 CPU requests 是 100m。节点满的时候内核按 requests 的比例分时间片，它要的只有半个核，但每次醒来都要排在别人后面；Redis 是单线程的，它晚醒十毫秒，所有客户端的往返都多十毫秒。要说明的一处：探针（`redis-cli`）和 Redis 在同一个容器里，它自己被晚调度也算在这十几毫秒里，所以量到的是“这个容器多久能轮到”，结论不变。
      - **③比①多出来的那一截**（几十到两百多毫秒）是 coupon 这一头叠上去的：往返从 0.3 毫秒变成十几毫秒之后 32 条连接不够用（在用的 21 到 64 条），一次调用在池子上平均再等 0.07 到 0.24 秒。C3 把池子改成 128 没有用，是因为源头在 Redis 那一头：连接多了，同时压在 Redis 上的命令也多了，它醒一次要处理的更多。
      - **所以三句话**：过载时调闸门慢，是 `redis-gate` 这个容器在满载的节点上抢不到 CPU，往返从 0.3 毫秒涨到十几毫秒；coupon 的连接池把它放大成每次调用等 0.2 秒，贴着 300 毫秒的时限；超时的调用大多没发出去。**改大连接池没有用**（C3）。能做的、等主人定：① 给 `redis-gate` 提 CPU requests（比如 500m：和阶段 9 给 risk 提 requests 是同一个做法，ADR-0080；要动 StatefulSet、会切一次主库，而且 `k3s-agent-1` 上“一个节点坏了时受理路径的替身”只余 45m，得重新算那笔账）；② 让闸门主库不和 `mysql-main` 的主库、一个 gateway 挤在同一个节点上；③ 不动：记下“领券的上限是节点的 CPU，先倒下的是闸门那一跳”。`REDIS_POOL_SIZE` 这个变量留着（默认 32，行为没有变），`loadtest-pool128` 那一层也留着，以后改了 requests 可以再量。
    - **三的速率因此从每秒 1500 改成 1000**：容量已经不到 2000，1500 离拐点太近，切换之外的 503 会混进来；闸门的内存也要留给 C4（现在 290 MiB，C4、二、三之后估计 430 MiB，56%）。
  - **二、gated 的批次遇到断库**。200 万张的 gated 批次，每秒 400 人次、重试 2 次、330 秒；第 60 秒注入和 R1 同一个 `NetworkChaos`（coupon 的两个 Pod 发往 `mysql-main` 主库的 Service 地址和 Pod 地址的包 100% 丢，3 分钟；清单照 `tmp/8b-redeem/r1-networkchaos.yaml` 改名，注入前重新读一遍两个地址），留 90 秒看恢复。动手前给 `oppenheimer` 加注入的注解，做完去掉。预期：
    1. 断库后受理不会马上停：请求路径上没有 MySQL，放行照旧、消息照发、答 200，落库停住（库的熔断器打开，原地重试）。
    2. 什么时候开始拒绝，没有把握，两条里先到的那一条：背压的 `stale`（一个 slot 上排队超过 30 秒的占用多于 16 个，429）；券号的节点号租约过期（503 `COUPON_UNAVAILABLE`，R1 之后改的）。在那之前放进来的约是每秒 400 乘二三十秒，**一万上下**。批次和模板是不是每次请求都读库没有核对，是的话断库后几秒就全是 503，放进来的会少得多。
    3. 放行满 60 秒没被认领的占用被回收任务还掉（每 10 秒一轮、一轮最多 1000 个）。**回收任务不知道落库是因为库不通才停的**，所以断库超过一分钟时，断库期间放进来的人全部丢券：他们得到过 200，恢复之后消息落库时认领不到占用（`coupon.claim.lost{reason="hold_gone"}`）。还掉之后 `stale` 的计数降下来，可能又放一批人进来、再丢一批：有没有这样的循环要看。
    4. 恢复后一两分钟内落库追上，领券恢复；零超发，`coupon-batch-check.sh` 九条成立（丢的人不在库里、占用也还了，账是平的）。
    5. 告警：`BreakerOpen`（coupon 里的 `coupon-db-0`、`coupon-db-1`）、`CouponClaimLost`（critical，会发通知）、`CouponLandingSlow` 会响；`MeshEndpointEjected` 不该响（R1 里它响是因为节点号租约过期被答成 500，已经改了，这次顺带验）。
    - **影响和回退**：3 分钟里用户领不了券（direct 的批次同样，带券下单的落库会失败）；下单、支付不受影响。撤：删 `NetworkChaos`（到时它自己也撤），去掉注解。撤掉之后探针 2 分钟不恢复、或者 coupon 的 Pod 在重启，就停下来查，不做三。
    - **做了的**（2026-12-22 UTC；批次 55，压测 15:47:34 起、15:53:04 止，15:48:34 注入、15:51:34 到期；`tmp/k6/8b-gated-dbcut`、清单 `tmp/p8-left/a-networkchaos.yaml`，不入库）。做完删了 `NetworkChaos`、去掉了注解；coupon 的两个 Pod 没有重启。
      - **丢了 10921 个人**：k6 得到 200 的 67170 人，库里 56249 张，差的就是“答过 200、最后没有券”的。指标上回收任务还掉约 1.11 万个占用、`coupon.claim.lost{reason="hold_gone"}` 约 1.16 万（`increase` 外推的数，偏大百分之几）。零超发，每人最多 1 张，九条核对成立（1943751 + 0 + 56249 = 2000000）：丢的人的占用还回了闸门，账是平的，批次没有少。
      - **预期 1、3 成立**：断库后放行照旧（每秒 400），落库停住；15:49:35 起回收任务每轮还约 1000 个，到 15:51:45 还完。
      - **预期 2：先到的是节点号的租约，不是背压**。两个 Pod 的租约在断库后约 20 秒和 35 秒过期（日志 `idgen: worker id lease expired`，第一条 15:48:55），之后全部答 503 `COUPON_UNAVAILABLE`，一直到恢复；`stale` 的背压在断库期间一次都没有拒过。放进来的就是这二三十秒里的约 1.09 万人。批次和模板不是每次请求都读库（否则几秒就会全拒）。**没有第二波**：占用还掉之后没有再放人进来，因为拒绝的是租约，和占用的个数无关。
      - **没有料到的一处：恢复时落库比受理晚了约 45 秒**。丢包 15:51:34 撤掉，领券 15:51:40 就恢复了（租约续上），但落库的消费者上一次重试失败是 15:51:30，下一次在 15:52:01（退避），那一次八个 slot 里有几个锁批次行超时（`lock coupon batch 55: context deadline exceeded`，原因没有查），又退避了一轮，15:52:20 前后才开始落。这 40 多秒里新放进来的 1.22 万人排着队，**离 60 秒的回收线只差一二十秒**；`stale` 的背压这时候起了作用，拒了 5364 次（429）。这一波没有丢人，但是是险的：落库的退避再长一点，恢复之后还会再丢一批。
      - **预期 5**：`CouponClaimLost` 响了。`MeshEndpointEjected` 在这一轮之前就因为 C3、C4 的过载在响，不能用它判断；改看 k6 的原因码：整轮 `UNAVAILABLE`（边车没有可用端点）是 0 次，R1 那次是 8848 次，**coupon 没有被摘除，R1 之后“租约过期答降级”的修改生效了**。`BreakerOpen` 在这 7 分钟里没有进入 firing（R1 里响了三条），没有查是没到 `for` 还是熔断器没有打开。
      - **另外看到的**：租约过期之后每个请求打一条 WARN（`coupon id generator cannot issue ids now, degrading`），每秒一千多条；断库期间 k6 的重试把请求量放大到三倍（每秒 1200）。
      - **这个代价有多大、能怎么改（等主人定）**：断库（或者落库因为别的原因停住）超过 60 秒，停住之前那二三十秒放进来的人全丢，每秒 400 人次时是一万人，和速率成正比。回收任务只看占用的年龄，不看落库是不是活着。能做的：① 回收任务在“落库没有动静”（库的熔断器开着，或者最近一个宽限期里一批都没有落成）时先不回收未认领的占用，等落库恢复再过半个宽限期才动（闸门恢复之后已经是这么做的，`GateReaper.RunOnce`）；代价是真正的孤儿占用在断库期间也多留一会儿，批次暂时少几张。② 落库的重试退避封顶在几秒（现在看到的是 30 秒；**这一条写错了，见下面“按建议做的四件”的第 3 条**：退避本来就封顶在 5 秒，那 30 秒是一个事务的时限）。③ 不动，把“断库超过一分钟会丢多少人”写进 runbook。建议做 ①，它正好对着这次丢人的原因；②顺带做。
  - **三、F2 用强杀再做一次**。200 万张的 gated 批次，**每秒 1000 人次**（F2 是 400：复制的落后是亚毫秒的，在途的写入少就量不到丢失，所以把速率提高；登记时写的是 1500，C3 之后改成 1000，理由见一的最后一条）、重试 2 次、240 秒；第 60 秒 `kubectl -n redis delete pod <当时的主库> --grace-period=0 --force`（进程收到的是 SIGKILL，没有机会等从库追上）。预期：
    1. 哨兵十几秒内把从库提成主库，这期间 gated 的领券答 503，探针的下单失败十来个周期（同一个闸门）。
    2. **丢的是主库已经答了成功、还没发给从库的最后一小段**，估计 0 到几十条命令。表现成哪一种看丢的是什么：占用丢了、消息已经发了的，落库时 `hold_gone`（得到过 200 的人没有券）；结清丢了的，闸门里多出占用、第九条核对偏；每人已领数或者可放数量丢了的，闸门偏大，尾声被库拒掉。零超发。也可能还是 0 条（复制落后不到一毫秒），那就如实记下，并说明要稳定地看到丢失得用断网（主库和从库、哨兵隔开而客户端还连着它）。
    3. order 的库存闸门在同一个实例上，探针刚好在那一毫秒下单的话它的占用也会丢，由 order 自己的回收和 `recon-stock` 管，做完看 `recon -pairs stock`。
    4. 被杀的 Pod 重启后做从库。AOF 是 `everysec`，SIGKILL 不丢已经写进内核的数据，尾部最多截断半条命令，Redis 自己能载入；起不来就照 K8、K9 的做法把坏的 AOF 挪到卷里的 `broken-<实验号>/` 再重建（挪，不删）。
    - **影响和回退**：十几秒里领券 503、下单失败。主库留在切过去的那一边（两边对等）。探针 2 分钟不恢复就停下来查。
    - **做了的**（2026-12-22 UTC；批次 57，压测 15:55:56 到 15:59:56，15:56:55.3 强制删除 `redis-gate-1`；`tmp/k6/8b-f2-kill`，不入库）。
      - **又是零丢失**：k6 领到 231789，库里 231789 张，第九条核对分毫不差（1768211 + 0 + 231789 = 2000000），`coupon.claim.lost` 0，回收任务一个占用都没有还。预期 2 里“也可能还是 0 条”的那一支。
      - **切换用了约 7.4 秒**（F2 正常删是约 12 秒）：从库 15:56:57.6 发现连接断了，哨兵 15:57:01.2 判主观下线（`down-after-milliseconds` 5 秒）、15:57:02.3 客观下线、15:57:02.6 切到 `redis-gate-0`。这期间领券答 503 `COUPON_UNAVAILABLE`（25444 次，另有 `RISK_UNAVAILABLE` 5660 次），9959 人次重试两次仍然没有结果；探针 11 个周期没完成，之后恢复。
      - **被杀的 Pod 自己起来了**：13.7 秒载完 AOF（没有损坏，不用挪文件），15:57:10.8 先以主库的身份开始接连接，**2 秒之后**（15:57:12.8）才被哨兵改成从库，全量同步到 15:57:35 完成。这 2 秒里它是一个带着旧数据的“主库”；客户端都是问哨兵要地址的，15:57:02 就换到新主库了，没有人写它，但这是一个要知道的窗口。
      - **为什么强杀也量不到丢失（推断，没有另外证实）**：Redis 在同一轮事件循环的末尾把回复写给客户端、把命令流写给从库，写进去的是内核的套接字缓冲区；进程被 SIGKILL 之后，内核照样把缓冲区里的数据发完才断开连接。所以“客户端已经收到成功、从库却收不到”要的是内核或者网络没了，不是进程没了：节点断电（阶段 4 的 K5b、K8、K9 里 order 的占用就是这样丢的）、或者主库被网络隔开而客户端还连着它。杀进程能丢的只有那一轮事件循环里还没写出去的回复，而那些客户端也没有收到成功。复制位点对不出更细的结论：重启的旧主库从 AOF 恢复出来的位点（34458109446）比从库被提升时的位点（34458110164）还小 718 字节，说明从库至少不比旧主库的盘旧。
      - **所以这个问题的答案**：在这套部署上，进程级的故障（正常删、强杀）切换闸门的主库不丢领券的写入；会丢的是节点级的故障，而那时丢多少、表现成什么，F3（清键）量过形状：占用没了的是 `hold_gone`，数偏了的在批次尾声被库拒掉，零超发。要专门量节点断电或者断网时丢几条，得另做一轮（断网要把主库和哨兵、从库隔开而让 coupon 还连着它，比这次的做法重），等主人定，建议不做。
      - **结果不明的受理**在这一轮里 `failed` 约 2.4 万、`absent` 约 2300、`sent` 0：切换期间闸门连不上，1 秒后去核对也连不上，按设计留给回收任务，而它们的占用本来就没有登记上。
    - **三轮之后的收尾**（2026-12-22 约 16:02 UTC）：gateway 去掉 `LOADTEST=1` 重新部署、gateway 和 order 放开副本数、两个对账 CronJob 恢复；没有残留的 `NetworkChaos`，`oppenheimer` 的注解去掉了；coupon 在 `ddbf7b1-p4`。**闸门主库现在在 `redis-gate-0`（`k3s-agent-1`）**，没有切回。闸门内存 393 MiB（51%）：批次 51、53、55、57 的领取分别在 16:06、16:22、16:27、16:35 UTC 结束，各自 1 小时后被卸掉。留下的数据：批次 51（71.4 万张）、53（22.1 万张）、55（5.6 万张）、57（23.2 万张），用户号 2^39 起。
    - **对账**（2026-12-22 UTC）：`loadtest.sh recon -since 60m`（16:02）四对差异 0（探针的订单，payment、stock 各 3218 行，replica、index 各 3576 行；盖住了强杀的那 7 秒，库存闸门没有留下对不上的占用）。手工的 `recon-daily`（`recon-daily-manual-1797955396`，16:03 到 16:12，8 分 47 秒）全部各对差异 0。四个批次的 `coupon-batch-check.sh` 九条都成立。`wait-quiet` 没有跑（探针开着等不到，理由同阶段 9）。16:02 在响的告警：`CouponClaimLost`（二里丢的那一万人，10 分钟的窗口过了自己消）、`MeshEndpointEjected`（过载留下的）、Watchdog。
- [x] 收尾的小项（2026-12-22，主人说的“做下小项”；都没有提交）
  - **`recon-changes` 换成 `51ffeb9-p4`**（约 15:24 UTC，`RECON_CHANGES_IMAGE_TAG=51ffeb9-p4 scripts/cluster/services.sh recon-changes`；原来是 `6b115e4`）。下发前的 diff 只有镜像和版本标签；Pod 起来、分区分到、日志干净。`recon-stock`（`6b115e4`）、`recon-totals`（`4cf911d`）没有换，它们不读券。
  - **集群上的 e2e 带上了 coupon、location、risk，跑过了**（16:14 到 16:19 UTC，`run 1797956117`，镜像 `3556722-dirty-20261222160317`）：59 个用例过、1 个跳过、0 个失败；券 11 个、风控 9 个、配送 4 个都是真的跑了。跳过的是 `TestRiskUnavailableFallsBackByScene`（要对本机的 risk 进程发 SIGSTOP，集群上没有这个手段；这件事集群上由阶段 9 的 R1 验过）。跑完命名空间删了、订单从库的应用线程恢复了。改了的：
    - `scripts/cluster/e2e.sh` 的镜像清单加三个服务；服务起来之前多一个 Job `e2e-seed`（`deploy/cluster/e2e/seed-job.yaml`：用 e2e 镜像里的 `/app/risk rules publish` 发一份基线规则集，用 location 镜像里的 `/app/location-e2e-seed` 灌门店和骑手）。
    - `deploy/docker/e2e.Dockerfile` 多编 `/app/coupon`、`/app/risk`、`/app/archiver`，带上 `test/e2e/testdata`；`test-job.yaml` 多 `E2E_COUPON_*`、`E2E_RISK_*` 五个变量；`e2e/risk.yaml` 把规则的刷新间隔设成 200 毫秒（和本机一样）。
    - `e2e/common.yaml` 把内存 requests 降到 32Mi：两个工作节点按内存 requests 已经是 92%、94%，九个服务照原来的数放不下。只影响调度，上限没有变。
    - 脚本是 Sonnet 子 Agent 写的，主会话读过 diff。它报告、**没有改的**：`chaos.sh`、`fault.sh`、`bench.sh` 的镜像清单同样缺这三个服务，也不灌基线数据；`e2e_clean_redis` 不清 `redis-geo`、`redis-risk` 里 `e2e-*` 的键（这次留下的没有去数）；`test/e2e/risk_test.go`、`delivery_test.go` 文件头的注释过时了。
  - **领券第一版的 Redis 预筛**：不单独做，见上面“领券第一版”那一项的说明。
- [x] 按建议做的四件（主人 2026-12-23 对上面留下的四处说的“都可以按建议做”）
  - [x] **4. `chaos.sh`、`fault.sh`、`bench.sh` 带上三个新服务**（Sonnet 子 Agent 写的，主会话读过 diff；**只做了静态检查，三个脚本没有在集群上跑过**）。镜像清单各加 `coupon location risk e2e`；灌基线数据的函数挪到 `e2e-lib.sh`（`e2e_seed_data`），四个脚本共用；`e2e_clean_redis` 多清 `redis-geo`、`redis-risk`；两个测试文件头过时的注释改了。子 Agent 报告、没有处理的：
    - **资源多半放不下**：chaos、bench 把 inventory、payment、orderindex 调成 2 个副本，再加发压的 Pod，而两个工作节点按内存 requests 只剩约 1.7 GiB（e2e 那一层已经把每个服务降到 32Mi，这一条要到跑的时候才知道）。
    - bench 的 1a、1b 对比里 1b 多了风控这一跳，文件头“两边不对等的地方”没有写；要不要在 bench 里关掉 `RISK_ADDR` 没有定。
    - `chaos.sh` 的受害者清单（`DEPLOYS`）还是原来六个；它的 `wait-quiet`、`verify` 盖不盖新服务的消费组没有核对。
    - **在集群上各跑一遍（登记，2026-12-26；主人当次说“chaos.sh 和 bench.sh 可以在集群上跑一遍”）**：`make cluster-chaos`、`make cluster-bench`，都用脚本的默认参数（chaos：120 秒、50 个虚拟用户、每 5 秒正常删一个 gateway、order、inventory、payment 的 Pod；bench：先 1a 后 1b，并发 50、200、800 各两轮 60 秒），都只动 `oppenheimer-e2e`（跑完脚本自己删掉）和共用的中间件，发压的 Pod 在集群里。一个跑完再跑下一个，不和 SSE 的测量同时。放不下时只用 `CHAOS_EXTRA_OVERLAY`、`BENCH_1B_REPLICAS=1` 这类脚本已有的开关把副本数调小，不动长期运行的那一套。
    - **chaos 跑了（2026-12-26 03:52 到 04:19 UTC）：全套副本放不下，降了三个服务的副本数之后通过。**
      - 第一次（03:49）没有碰到集群：构建镜像时 Docker Hub 握手超时。重跑。
      - 第二次（run `1798257154`，默认参数）：九个服务里前八个都起来了，**最后部署的 gateway 两个 Pod 一直 Pending**（`0/3 nodes are available: 1 Insufficient cpu, 1 Insufficient memory`，优先级类不抢占），`helm --wait` 等满 10 分钟失败，脚本收了日志、删了命名空间和 `e2e_*` 库。当时长期运行的那一套是每个服务 2 个副本，两个工作节点的内存 requests 已经是 91%、94%，CPU 75%、72%。也就是子 Agent 当初说的“资源多半放不下”属实：差的正好是最后两个 Pod。
      - 第三次（run `1798258374`，`CHAOS_EXTRA_OVERLAY` 把 gateway、payment、orderindex 降到 1 个副本，那层 values 在 `tmp/cluster-runs-20261226/overlay-small/`，不入库；镜像用第二次推上去的 `a52a86f-dirty-20261226035234`）：**通过**。120 秒里正常删了 21 个 Pod（order 7、inventory 7、gateway 4、payment 3），没有意外重启；受理 451 单、落库 451 单（PAID 180、CLOSED 163、CANCELLED 108），三个 SKU 各卖完 60 件；`recon` 0 差异，`verify` 第 1 到 22 项通过（21 按设计跳过），死信 0，闸门修正 0。gateway 只有 1 个副本、被删了 4 次，所以 5xx 多（下单 22014 次），判定标准是数据一致不是零报错。脚本自己清了现场（`redis-risk` 里清掉 500 个 `e2e-*` 的键，说明带风控那一跳是通的）。
      - 没有核对的还是原来那一条：受害者清单仍是四个服务，coupon、location、risk 的 Pod 没有被删过。
    - **bench 跑了（2026-12-26 04:19 到 04:42 UTC，run `1798258775`）：跑通了，条件和以前不一样，数不能和阶段 2 的比。**
      - 带了两个脚本已有的开关，都是因为放不下：`BENCH_LOAD_CPU=1`（发压 Pod 默认要 2 核 requests、钉在 `k3s-agent-1` 上，那个节点只剩约 1.8 核）、`BENCH_1B_REPLICAS=1`（上面 chaos 已经看到全套副本排不下）。其余默认：先 1a 后 1b，并发 50、200、800 各两轮 60 秒，经入口。镜像同 chaos。
      - 结果（每档两轮的平均；1a、1b 都是每个服务 1 个副本，长期运行的那一套每个服务 2 个副本同时在同样的节点上）：

        | 并发 | 1a 下单/秒 | 1a p50/p99（毫秒） | 1b 受理/秒 | 1b p50/p99（毫秒） | 1b 落库/秒 | 积压排空（秒） |
        |---|---|---|---|---|---|---|
        | 50 | 216.6 | 200 / 652 | 320.1 | 58 / 134 | 272.5 | 10.7 |
        | 200 | 260.1 | 647 / 2757 | 289.3 | 92 / 249 | 235.2 | 14.1 |
        | 800 | 266.3 | 1693 / 4868 | 264.2 | 285 / 623 | 215.1 | 14.1 |

        吞吐上两边差不多（1b 的落库在高并发时是 1a 的八到九成），差别在延迟：1a 的并发一高，p99 到几秒，1b 靠受理和背压把 p99 留在几百毫秒。阶段 2 的结论（没有数量级的提升、短板在落库）在这组条件下没有变。1b 的 800 并发第一轮有 9 单受理了没有落库在统计窗口里（16087 对 16078），没有查。
      - 1b 带着风控那一跳（`redis-risk` 里清掉 6.4 万个 `e2e-*` 的键），“bench 里要不要关掉 `RISK_ADDR`”仍然没有定，文件头“两边不对等的地方”也还没有写这一条。
      - 原始输出在 `tmp/cluster-bench/1798258775/`、`tmp/cluster-runs-20261226/`（不入库）。跑完脚本自己删了命名空间、`e2e_*` 和 `bench1a_*` 库、topic、消费组和键。这三次跑的前后，长期运行的那一套没有告警（90 分钟里只有 Watchdog）。
  - [x] **3. 回收任务在落库跟不上时不回收**（[ADR-0082](../adr/0082-coupon-reaper-waits-for-landing.md)，设计 8b（五）的 4.5；主会话写的）。
    - 做法：落库的一批没落成（重试可能成功的那种），或者手里的消息已经排了超过 `CLAIM_MAX_WAIT`，就在闸门里记一个带时刻的记号（`stockgate.MarkLandingBehind`，键 `gate:behind_at`）；回收任务看到最近 60 秒里有记号，这一轮不回收（`GateReaper.landingBehind`）。读不到记号也不回收。新指标 `coupon.gate.reap.deferred`（按原因分）。
    - 测试：`pkg/stockgate` 两个；coupon 三个，其中 `TestGatedReaperWaitsWhileLandingFails` 是断库实验的缩小版（40 个人排着、消费者连不上分片库、时钟走过 3 分钟，一个都不能被回收；恢复后全部落库；安静 60 秒后真正的孤儿照样回收）。把回收任务的改动拿掉，两个用例失败（1 分 01 秒时还掉 36 个），说明用例测的是这件事。
    - **建议里“把落库的重试退避封顶在几秒”是我看错了，没有东西要改**：消费者的退避本来就封顶在 5 秒（`RetryMax`）。恢复时那 30 秒是这样来的：丢包撤掉的那一刻（15:51:31 到 35），八个 slot 各自的下一次尝试都连上了库，然后**全部卡在全局库批次行的 `SELECT ... FOR UPDATE` 上，等满一个事务的时限（`landTxTimeout`，30 秒）才失败**（15:52:01 到 05，两个 Pod、八个分区无一例外）；再等 5 秒，下一次尝试才成功。八个都在等同一行、没有一个拿到，说明持锁的是第九个会话。它是谁没有查出来：按推算，断库之初留在服务端的会话会在约 19 秒后被 MySQL 的 keepalive（10、3、3）清掉，断库期间连不上、建不出新会话。要查得在恢复的那几十秒里看 `performance_schema.data_lock_waits`，也就是把实验重做一遍。
    - **没有做的**：新镜像没有上集群，集群上没有重做断库实验（重做是一次故障注入，要主人另外同意；重做时顺带抓上面那把锁）。order 的库存闸门的回收任务是同一个形状，没有改（ADR-0082 的“后果”）。没有加告警。
  - [x] **2. `redis-gate` 的 CPU requests：算下来放不下，按建议不动，只记录。**
    - 账（2026-12-23 约 00:10 UTC 重新读的）：两个工作节点可分配各 7500m，已申请 5675m（`k3s-agent-1`）、5425m（`k3s-agent-2`），和 ADR-0080 写的一样。`redis-gate` 的两个 Pod 一边一个，各 100m。提到 300m 是每个节点多 200m：`k3s-agent-1` 剩 1625m，而另一个节点坏掉时受理路径的替身要 1780m（gateway 710、order 610、inventory 460），差 155m。**在不破坏这一条的前提下最多只能提 45m（到 145m）**，不值得动一次 StatefulSet。
    - 所以结论是③：**领券在过载时的上限是节点的 CPU，先倒下的是闸门那一跳**（`redis-gate` 抢不到 CPU，往返从 0.3 毫秒到十几毫秒）。记在了 [notes/8b-coupon-claim.md](../notes/8b-coupon-claim.md) 第 8 节和 runbook `coupon-claim-gate.md`。
    - 顺带的一个事实：做完三（强杀）之后闸门主库在 `redis-gate-0`（`k3s-agent-1`），和 `mysql-main` 的主库不在一个节点上了，等于②碰巧成立了一半。它有没有用没有量（要再压一轮，不在这次说好的范围里）。
    - 以后要真的解决：得先在 `k3s-agent-1` 上腾出 CPU requests（比如重新量 gateway、order 的 requests），或者加节点。
  - [x] **1. 提交、开 PR**：分支 `phase-8-leftovers`（从 `main` 的 `d186c61` 起，另一个会话的 PR #58 在这之前合并了），[PR #59](https://github.com/palemoky/oppenheimer/pull/59)，2026-12-23 开的，没有合并。提交前 `make lint`、`make test-faults`、`make e2e` 过；`make test` 第一遍 order 有两个已知偶发的用例失败（本机 Redis 超时），从 order 起重跑全过。
- [x] ADR-0082 上集群，重做一次断库实验（主人 2026-12-23 说的“都按建议”：部署带 ADR-0082 的 coupon，重做 coupon 到 `mysql-main` 丢包 3 分钟、每秒 400 人次领券）
  - **登记**（2026-12-23 约 00:40 UTC，只读的检查）：三个节点 Ready，没有 Chaos Mesh 的对象；coupon 在 `ddbf7b1-p4`；`mysql-main` 主库是 `mysql-main-0`（`k3s-agent-2`），Service `mysql-main-primary` 10.43.240.213、Pod 10.42.3.135（和 12-22 一样）；闸门主库 `redis-gate-0`，内存 147 MiB（19%，12-22 的四个批次都卸掉了）。
  - **做法**（和 12-22 的“二”逐项相同，只多第 1、5 步）：
    1. 构建 `GO_TAGS=faults scripts/cluster/images.sh all coupon`（PR #59 的头 `da41fd3`），`services.sh render coupon` 和线上的清单比过之后 `deploy coupon`。没有迁移。
    2. 两个对账 CronJob 暂停；gateway 带 `LOADTEST=1` 部署（关按地址的限流）；gateway、order 固定 2 个副本。本机 compose 已经停了。
    3. 新建 200 万张的 gated 批次，`claim` 每秒 400 人次、重试 2 次、330 秒（`RUN_ID=8b-gated-dbcut-2`）。
    4. 第 60 秒注入 `NetworkChaos`（清单照 `tmp/p8-left/a-networkchaos.yaml` 改名，coupon 的两个 Pod 发往上面两个地址的包 100% 丢，3 分钟）；动手前给 `oppenheimer` 加注入的注解，做完删对象、去注解。
    5. 丢包到期前 15 秒起，在 `mysql-main-0` 里每 2 秒读一次 `performance_schema.data_lock_waits` 连同持锁、等锁两边的会话（`tmp/p8-left/lock-probe.sh`，只读，root 的密码用 Pod 里的环境变量，不出现在命令行里），读 90 秒：抓恢复时卡住八个 slot 的那把锁。
    6. 收尾：`coupon-batch-check.sh`；k6 领到的人数对库里的张数；恢复 gateway、副本数、CronJob；`loadtest.sh recon -since`。
  - **预期**：
    1. 断库后二三十秒照常放行，之后租约过期全部 503（没有改这一段）。
    2. 断库满 60 秒起，回收任务每轮记一次 `coupon_gate_reap_deferred_total{reason="landing_behind"}`，`coupon_gate_reaped_total` 不涨；未认领的占用停在一万上下不降。
    3. 恢复之后积压落库，`coupon.claim.lost` 是 0，**k6 得到 200 的人数等于库里的张数**（上次差 10921）。
    4. 恢复之后的几十秒里新请求多半被背压的第二条挡住（429 `BACKLOGGED`）：一万多个排了三分钟的占用还在，比上次（5364 次）多。
    5. 如果八个 slot 又在批次行上等满 30 秒：这次占用不会被回收（落库每次失败都续上记号），只是晚 30 多秒开始落；锁的持有者从第 5 步的输出里读。
  - **影响和回退**：只碰测试用的批次和用户（2^39 起）；探针的下单不经过 coupon 的库。改动不如预期（又丢人）：实验照常做完、照实记下，coupon 退回 `IMAGE_TAG=ddbf7b1-p4 scripts/cluster/services.sh deploy coupon`（没有迁移；闸门里多出来的键 `gate:behind_at` 一小时后自己过期，旧版本不读它）。探针 2 分钟不恢复就停下来查。
  - **做了的**（2026-12-23 UTC；coupon `fd7ba26-p4` 00:39 部署，清单和线上只差镜像；批次 59，压测 00:40:57 到 00:46:27，丢包 00:41:57 到 00:44:57；`tmp/k6/8b-gated-dbcut-2`、`tmp/p8-left/a2-networkchaos.yaml`、`a2-locks.txt`，不入库）。做完删了 `NetworkChaos`、去掉了注解；coupon 的两个 Pod 没有重启；探针全程没有失败。
    - **一个人都没有丢**：k6 得到 200 的 66788 人，库里 66788 张（12-22 差 10921）。`coupon.claim.lost` 0，回收任务还掉的占用 0，九条核对成立（1933212 + 0 + 66788 = 2000000）。预期 3 成立。

      | | 12-22（`ddbf7b1-p4`） | 12-23（`fd7ba26-p4`，带 ADR-0082） |
      |---|---|---|
      | 得到 200 的人 | 67170 | 66788 |
      | 库里的券 | 56249 | 66788 |
      | 得到 200 却没有券 | 10921 | 0 |
      | 回收任务还掉的占用 | 约 1.11 万 | 0 |
      | 回收任务没有回收的轮数（`landing_behind`） | 没有这个指标 | 33 |
      | 断库期间未认领的占用 | 涨到 1.09 万，之后被还到 0 | 涨到 1.04 万，一直留着 |
      | 响的告警 | `CouponClaimLost` | `CouponLandingSlow` |

    - **预期 1、2 成立**：断库后约 35 秒照常放行，之后租约过期全部 503；断库满 60 秒起回收任务每轮记一次“没有回收”，未认领的占用停在 10380 一动不动，直到恢复。
    - **预期 4 错了，查出背压的一个洞**：恢复之后租约一续上（00:45:00）就照常放人，30 秒里又放进 1.18 万人，未认领的占用涨到 22227，背压到 00:45:30 才开始拒绝（429 共 4678 次，比上次还少）。原因：`Hold` 在数排队的占用之前，先把每条队列的索引里早于 `IndexHorizon`（两倍宽限期加一轮，130 秒）的条目当成残留删掉，注释里的理由是“未认领的占用过了宽限期就被回收，比那还老的只会是残留”。**这个前提被 ADR-0082 打破了**：现在落库跟不上时占用可以活过 130 秒，它们从索引里被删掉，背压的前两条（队列长度、排队超时的个数）就看不见它们。这次没有造成损失（落库一恢复 20 秒就把 2.2 万条消化完了），但它意味着：库长时间不通而受理又没有被别的东西挡住时（比如只坏了一个分片库，租约在全局库上是好的），背压会每 130 秒松开 30 秒，积压一直涨到闸门的内存水位。**没有改，等主人定**；建议把 coupon 的 `IndexHorizon` 改长（比如一小时，和幂等键多留的时间一样）：它防的“旧版本不认识索引留下的残留”在 coupon 上不存在（领券第二版从第一天起就带索引）。
    - **恢复时卡住八个 slot 的那把锁抓到了**（预期 5）。恢复后前 30 秒（00:44:58 到 00:45:28）每次采样都一样：八个新会话在 `coupon_db.coupon_batch` 批次 59 那一行上排队，**拿着锁的是线程 177590，一个比它们早建一百多号的旧会话**，就是断库那一刻正在要配额（`GrantUpTo`，事务开着、行锁拿着）的那条连接。它在服务端活过了整个断库，00:45:28 到 31 之间才消失，之后八个 slot 轮流拿到锁，落库恢复。
      - **为什么 MySQL 的 keepalive（10、3、3）没有在 19 秒时清掉它（推断，两次实验的时刻都对得上，没有在连接上直接看到）**：断库那一刻服务端刚把 `SELECT ... FOR UPDATE` 的结果发给客户端，客户端的 ACK 被丢了。服务端手里有**没被确认的数据**，这条连接归重传定时器管，不归 keepalive 管（Linux 的 keepalive 只在两边都没有在途数据时才探测）。重传按指数退避：约 0.2、0.6、1.4、3、6、13、25、51、102、205、325 秒……`mysql-main-0` 的 `tcp_retries2` 是默认的 15，要十几分钟才放弃。
      - **为什么是恢复后 30 秒**：不是 30 秒，是**断库后约 205 到 212 秒的那一次重传**。两次实验断库的时刻不同（15:48:34、00:41:57），锁被放掉都在断库后 207 到 216 秒、210 到 214 秒。那一次重传到达时网络已经通了，对端早就没有这条连接，回一个 RST，服务端这才回滚、放锁。断 3 分钟（180 秒）正好落在 102 和 205 之间，所以多等约 30 秒；**断 110 秒的话要多等 95 秒**，最坏接近两分钟。
      - 这段时间里落库一条都落不了（每次尝试等满 `landTxTimeout` 30 秒），占用继续变老。没有 ADR-0082 的话这就是第二批丢的人。
      - **能做的（没有做，等主人定）**：① 给三组 MySQL 的 Pod 加 sysctl `net.ipv4.tcp_retries2`（比如 6，约 25 秒放弃；要先确认 kubelet 的允许清单里有它，现在放行的是 keepalive 那三个），这是对着原因的；② 把 `innodb_lock_wait_timeout`（50 秒）调短帮不上，等锁的人早点失败，拿锁的幽灵还在；③ 不动，写进 runbook。建议 ①，它对所有服务的“断网之后行锁被幽灵连接拿着”都有效，不只是 coupon。
    - **收尾**（00:48 UTC）：gateway 去掉 `LOADTEST=1`、gateway 和 order 放开副本数、两个对账 CronJob 恢复；`recon -since 20m` 六组比较差异 0；在响的告警只有 `CouponLandingSlow`（恢复时落库延迟的 p99，会自己消）和 Watchdog。**coupon 留在 `fd7ba26-p4`**（和 `main` 一致）。留下的数据：批次 59（6.7 万张）。
- [x] 重做实验留下的四件（主人 2026-12-23 第二次说的“都按建议”）
  - [x] **实验的记录提交、开 PR**：提交 `24bc1a6`，和下面两项的代码在同一个 PR 里。
  - [x] **背压数不到活过 130 秒的老占用**：`IndexHorizon` 改成一小时（coupon 的 `DefaultGateIndexHorizon`、order 的 `DefaultBacklogIndexHorizon`，原来的“两倍宽限期加一轮”留作下限）。测试 `TestGatedBacklogCountsHoldsKeptPastTheGrace`：同一个场景，旧值放人、新值拒绝。理由和代价在 ADR-0082 最后一节。**coupon 的上了集群**（`203bb57-p4`，12-23 01:19 UTC；CI 43 个检查全过之后从 PR 分支的提交构建，清单只差镜像，两个 Pod 就绪、没有 WARN 和 ERROR）；没有领券的流量走过新镜像，改了之后的断库实验没有重做（要主人另外同意）。order 的没有上。
  - [x] **order 的库存闸门的回收任务照 ADR-0082 改**：`SubmitHandler` 在落库没落成（重试可能成功的）和落的订单排了超过 `ADMIT_MAX_WAIT` 时往闸门里记一笔，`Reaper` 看到就先不回收；新指标 `order.gate.reap.deferred{reason}`。三个新测试；把回收任务里的检查去掉，其中两个失败（“1m10s into the outage the reaper returned 3 holds”）。顺带：两个回收任务的宽限期不能超过一小时（记号在 Redis 里留的时间），装配时检查。`make lint`、`make test`（pkg、coupon、order）通过。order 的 12-23 01:34 上了集群（下一项）。
  - [x] **给 MySQL 的 Pod 加 `net.ipv4.tcp_retries2`**（主人后来同意了改 kubelet，做了，见下一项和 ADR-0083）。当时的记录：卡在 kubelet 上，等主人定。用一个一次性的 Pod 试过（`default` 命名空间，试完删了）：`SysctlForbidden: forbidden sysctl: "net.ipv4.tcp_retries2" not allowlisted`。它按网络命名空间隔离，但不在 Kubernetes 的安全名单里（keepalive 那三个在，ADR-0060）。要放行得给两个工作节点的 kubelet 加 `allowed-unsafe-sysctls=net.ipv4.tcp_retries2`（`deploy` 里 k3s 的 `agent.yaml` 加一行 `kubelet-arg`，`scripts/cluster/k3s.sh` 同步之后会重启两个节点的 `k3s-agent`），然后才是 chart 加一项、三组 MySQL 滚动重启。重启 `k3s-agent` 不重建 Pod，但这是节点一级的改动，主人同意的那句话里没有它。另一条路是给 MySQL 的 Pod 加一个特权的 init 容器去写这个值，不用动节点，代价是 chart 里多一个特权容器；不建议。
- [x] PR #60 之后的四件（主人 2026-12-23 第三次说的“都按建议”，问的是“合并 PR #60、把 order 的新镜像部署到集群、重做一次 coupon 到 `mysql-main` 丢包 3 分钟（每秒 400 人次领券）的断库实验，并修改两个工作节点的 kubelet 参数、重启它们的 `k3s-agent`、再滚动重启三组 MySQL”）
  - **登记**（动手之前写的）。顺序：合并 → order 上集群 → kubelet → MySQL → 断库实验。把 MySQL 的改动放在实验前面，是让一次实验同时验两件事。
    1. 合并 PR #60。
    2. order 从 `main` 的合并提交构建（`-p4`，`GO_TAGS=faults`），清单和线上比过再部署。影响：order 滚动更新一次。回退：部署回原来的镜像，没有迁移。
    3. **kubelet 放行 `net.ipv4.tcp_retries2`**：`deploy/cluster/k3s/agent.yaml` 加一行 `allowed-unsafe-sysctls`（k3s 默认放行的两项要一起写，这个参数是整体覆盖），`scripts/cluster/k3s.sh install` 同步后重启两个工作节点的 `k3s-agent`。影响：kubelet、kube-proxy、容器运行时的守护进程重启，Pod 不重建。回退：去掉那一行再同步一次。做完看每个节点的 `configz` 和节点、Pod 的状态。
    4. **MySQL 的 Pod 加 `tcp_retries2=6`**（chart 的 `tcpRetries2`，ADR-0083）：`middleware.sh mysql`，三组六个实例滚动重启。影响：每组的主库重启的那几十秒里这组库不可写，order、coupon 的落库会重试，探针可能有失败；做之前暂停两个对账 CronJob，做完恢复。回退：values 里设成 `null` 再部署一次。
    5. **断库实验**（故障注入）：和 12-23 那次同一套做法（见上面“ADR-0082 上集群”一项的“做法”），新批次，`NetworkChaos` 名 `c-8b-gated-dbcut-3`，同一个锁探针。影响和回退同那一项。
  - **预期**（做之前写的）：
    1. 丢的人数仍然是 0，九条核对成立。
    2. 断库后约 25 到 30 秒，MySQL 那头拿着批次行锁的连接消失（原来约 210 秒）。所以恢复时落库不再卡在那把锁上，库一通就落。
    3. 恢复之后背压的第二条（`stale`）马上开始拒绝：断库期间留下的约一万个占用都排了超过 30 秒，每个 slot 上远多于 16 个。未认领的占用**不再涨到两万**，而是从一万往下掉；429 的次数比上次（4678）多得多，持续到积压消化完。
    4. 回收任务照旧不回收（`landing_behind`），`coupon.claim.lost` 为 0。
  - **做了的**（2026-12-23 UTC，都按登记的顺序）：
    1. **PR #60 合并**（01:32，merge commit `3dd027c`；CI 两次都是 43 个检查全过）。
    2. **order 上集群**（`3dd027c-p4`，01:34；原来是 `27a2035-p4`，12-20 的）。清单只差镜像。镜像里除了这次的改动，还带着 12-20 之后进 `main` 的 `pkg` 的改动和 `shard_meta` 检查挪进 `pkg/sharding/shardmeta` 的重构（都过了 CI 和 12-22 的集群 e2e）。两个 Pod 就绪、没有重启，探针下单没有失败。
    3. **kubelet 放行**（01:35:53 到 01:36:07）。动手前核对过：server 节点上的配置和仓库一致（同步不会重启它），两个 agent 上的和改之前的模板一致。`k3s.sh install` 只重启了两个 `k3s-agent`。之后两个节点的 `configz` 里 `allowedUnsafeSysctls` 是三项（k3s 默认的两项加 `net.ipv4.tcp_retries2`），驱逐线没有变；没有 Pod 重建，没有容器重启；带着这个 sysctl 的一次性 Pod 起得来，里面读到 6（试完删了）。
    4. **MySQL 滚动重启**（01:37:36 到 01:39:53，`middleware.sh mysql`，先暂停了两个对账 CronJob）。三组的清单和线上只差这一项。六个实例里 `tcp_retries2` 都是 6、keepalive 仍是 10，主从角色没有变，从库的复制线程都在跑。**影响**：三分钟里探针失败 5 单、16 单没有在时限内完成（01:38 到 01:40），01:41 起恢复；order 因为落库健康拒绝了约 15 次受理；没有订单的占用被回收（`hold_missing` 0），order 的回收任务没有触发过“先不回收”（每组主库不可写不到一分钟，没有过了宽限期的占用）。
    5. **断库实验**（批次 61，压测 01:43:36 到 01:49:06，丢包 01:44:36 到 01:47:36；`tmp/k6/8b-gated-dbcut-3`、`tmp/p8-left/a3-networkchaos.yaml`、`a3-locks.txt`，不入库）。做完删了 `NetworkChaos`、去掉了注解；coupon 的 Pod 没有重启；探针全程没有失败。

      | | 12-22（改之前） | 12-23 第一次（ADR-0082） | 12-23 第二次（加上索引一小时、`tcp_retries2=6`） |
      |---|---|---|---|
      | 得到 200 的人 | 67170 | 66788 | 67155 |
      | 库里的券 | 56249 | 66788 | 67155 |
      | 得到 200 却没有券 | 10921 | 0 | 0 |
      | 拿着批次行锁的旧连接在断库后多久消失 | 约 210 秒 | 约 210 秒 | **26 到 28 秒** |
      | 库通了之后落库多久开始动 | 30 到 45 秒 | 30 到 45 秒 | **2 秒以内** |
      | 恢复之后未认领的占用最高到 | （已经被还掉了） | 22227（断库时是 10380） | **9153（就是断库时的数，没有再涨）** |
      | 恢复之后积压多久消化完 | （占用已经被还掉，认领不到） | 约 60 秒 | 约 30 秒 |
      | 背压拒绝（429） | 5364 | 4678 | 2701 |

    - **预期 1、4 成立**：一个没丢，九条核对成立（1932845 + 0 + 67155 = 2000000）；回收任务 27 轮没有回收，还掉的占用 0，`coupon.claim.lost` 0。
    - **预期 2 成立**：锁探针每 2 秒一次。断库那一刻（01:44:36）批次行上一个会话拿着锁、五个在等，一直到 01:45:02 都是这六个；01:45:04 起一个都没有了，直到恢复。恢复后 2 秒（01:47:38）就是新的会话在轮流拿锁，没有再出现“一个旧会话拿着、新的全在等”。（等锁的那五个是一起消失的：它们的连接早被 keepalive 判了死，但线程卡在等锁上不知道；拿锁的那个一断，它们依次拿到锁、往已经没了的连接上写结果、失败、回滚。这一句是推断。）
    - **预期 3 对了一半**：背压的第二条在恢复的那一刻就开始拒绝，未认领的占用从 9153 一路往下掉，没有再涨（上次涨到 22227）。**“429 比上次多得多”说错了**，反而少（2701 对 4678）：落库不再卡 30 秒，积压 30 秒就消化完了，背压只需要挡这么久。
    - 探针的小毛病：新探针里读 `innodb_trx` 的那一条在有流量时大多数采样都报错（没有查），锁的两条是好的。
    - **收尾**（01:51）：gateway 去掉 `LOADTEST=1`、副本数放开、两个对账 CronJob 恢复；`recon -since 30m` 六组比较差异 0（这 30 分钟包含 MySQL 重启的那几分钟）；在响的告警只有 `CouponLandingSlow`（恢复时的落库延迟，会自己消）和 Watchdog。留下的数据：批次 61（6.7 万张）。
- [x] 在集群上验 order 的回收任务：order 到订单库 0 主库丢包 3 分钟（主人 2026-12-23 说的“可以合并 PR61，故障实验可以做”；问的是“要不要在集群上做一次对着 order 回收任务的实验，比如 order 到订单库断 3 分钟”）
  - **登记**（动手之前写的，故障注入）。PR #61 先合并（`9d1828f`）。
  - **基线**：阶段 4 的 K7（2026-12-02）是同一个断法：带账本的 mixed 570 请求/秒，两个 order 副本发往订单库 0 主库的包 100% 丢 3 分钟。那次 **254 张受理了没落库、占用被回收**（`load verify` 的第 15 条）。当时的回收任务只看年龄。
  - **做法**：
    1. 暂停两个对账 CronJob；gateway 叠 `LOADTEST=1`；gateway、order 钉在 2 个副本；本机 compose 停着。
    2. `loadtest.sh skus 14519 20 40000` 建一批新的 SKU。
    3. `RUN_ID=p8-order-dbcut`，`mixed` 场景 570 请求/秒 10 分钟（K7 是 20 分钟，这里只留断之前 3 分钟、断 3 分钟、之后 4 分钟）。
    4. 第 3 分钟：`NetworkChaos`（`c-p8-order-dbcut`，建在 `chaos-mesh`，选 `oppenheimer` 里的 order，`direction: to`，目标是 `mysql-order-0-primary` 的 ClusterIP 和主库 Pod 的地址，丢包 100%，3 分钟，到点自己撤）。命名空间临时加 `chaos-mesh.org/inject=enabled`，做完去掉。
    5. 压完：`wait-quiet`（没付款的订单要等 15 分钟的支付超时）、`recon`、`loadtest.sh verify`。
  - **预期**（做之前写的）：
    1. `verify` 的第 15 条（受理了、不在订单库、占用被回收）是 **0**（K7 是 254）。
    2. 断满 60 秒起回收任务每轮记一次“没有回收”（`order.gate.reap.deferred{reason="landing_behind"}`），日志里的 `candidates` 是几百；`order.sweeper.reclaimed{kind="orphan_hold"}` 不涨，落库结局里没有 `hold_missing`。
    3. 和 K7 一样：库 0 的用户下单在租约过期后 503，库 1 的用户全程照常；没有 Pod 重启，边车不摘 order。
    4. 恢复之后排着的订单落进去（排了三分多钟，离 15 分钟的支付时限还远，落成待支付）；库 0 的分区上背压的第二条会拒绝一小会儿（429 `BACKLOGGED`，K7 没有，因为那时老占用已经被还掉了）。
    5. `wait-quiet`、对账、`verify` 都过。
  - **影响和回退**：库 0 的用户 3 分钟不能下单、查单；探针会有失败。撤：删 `NetworkChaos` 对象（或等它到期）。只动 order 的出向，MySQL、别的服务、cdc、复制都不受影响。
  - **做了的**（2026-12-23 UTC；order `3dd027c-p4`；压测 02:06:40 到 02:16:40，丢包 02:09:38 到 02:12:38；`tmp/k6/p8-order-dbcut`、`tmp/p8-order-dbcut/`，不入库；SKU 14519 到 14538）。做完删了 `NetworkChaos`、去掉了注解；order 的 Pod 没有重启。

    | | K7（2026-12-02，回收任务只看年龄） | 这次（带 ADR-0082 的 order） |
    |---|---|---|
    | 受理的订单 | 36723（20 分钟） | 15531（10 分钟） |
    | 在订单库里 | 36469 | 15531 |
    | **受理了、不在订单库、占用被回收**（`verify` 第 15 条） | **254** | **0** |
    | 回收任务还掉的孤儿占用 | （没有单独记） | 0 |
    | 回收任务没有回收的轮数（`landing_behind`） | 没有这个机制 | 13 |

    - **预期 1、2 成立**：`verify` 通过（22 条里跳过限定范围不适用的 4 条），第 15 条是 0。断库 25 秒后（租约过期）库 0 的用户不再被受理，这之前放进来的里有 **202 张**排在消费者手里那几条后面，一直没人认领。断满 60 秒起回收任务每 10 秒记一次 `not reaping unclaimed holds yet`，`candidates=202`，共 13 轮；`order.sweeper.reclaimed{kind="orphan_hold"}` 没有涨。**这 202 张就是改之前会被还掉的。**
    - **预期 3 成立**：库 0 的用户断库 25 秒后下单 503（`ORDER_LANDING_UNAVAILABLE` 约每秒 7 次），库 1 的用户全程照常（受理和落库都是每秒约 7 到 8 单）；没有 Pod 重启。探针在 02:10 到 02:13 有 81 单没在时限内完成、10 单失败。
    - **预期 4 成立**：恢复后约 20 秒内未认领的占用从 202 到 0（10 秒一个采样：02:12:40 是 202，:50 是 153，02:13:00 是 0），落库回到每秒约 15 单；背压的第二条拒绝了 38 次（429 `BACKLOGGED`，只在恢复的那十几秒）。
    - **预期 5 两条成立、一条没有等到**：对账（`recon -since 40m`，六组）差异 0；`verify` 通过。`wait-quiet` 等满 20 分钟没有报静止，退出码 1：剩下的是探针自己每秒一单留下的关单提醒（`order.order-close-delay` 约 900 条，就是 15 分钟的量）和它当时在途的一两单，不是这一轮的。这一轮的 15531 张在 `verify` 里都是终态（已关闭 9483、已支付 6047、失败 1）。
    - **失败的那一张，不是回收任务的事，是另一条路**：它在断库那一刻已经预占成功，只差“标成已预占”那一步写不进库，消费者重试了 14 次。恢复后 02:12:39 清扫任务按创建超时把它置为失败（库存随之释放），消费者的下一次重试 02:12:43 才到，认领不到、丢弃。用户看到的是订单失败，账是平的。**清扫任务的创建超时不看“落库跟不上”**，库一恢复它和消费者抢，这次抢赢了一张。没有改，等主人定；建议不急着改：只影响断库那一刻正好做到一半的订单（每条 lane 最多一张），用户看到明确的失败、可以重下。**2026-12-26 改了**（主人说的“按照收益顺序做优化”）：清扫任务置失败之前也看这个记号，读不到记号时照常置失败（和回收任务相反），见 [ADR-0082](../adr/0082-coupon-reaper-waits-for-landing.md) 的 12-26 补充；带这个改动的 order（`54a41b4-p4`）12-25 20:55 UTC 上了集群，滚动前后下单没有 5xx；“落库跟不上时清扫任务让开”这条路在集群上没有被触发过（要再做一次断库实验才看得到）。
    - **告警**：按 30 秒一个采样看：`OrderLandingBreakerOpen` 断库后 1 分钟到 1 分半响（K7 是 2 分 41 秒，之后调快过），`BreakerOpen` 1 分半到 2 分钟，下单可用性的快速燃烧约 3 分钟（恢复前后）。`RiskBlockedTrailLost` 02:14 起响过一段，没有查，和这次的改动看不出关系（mixed 场景里有 8543 次风控拒绝）。**2026-12-26 查了，是误报**：那两条拒绝的留痕都在库里，只是没在 50 毫秒内等到确认；留痕的结果多了一种 `sent_late`，见 [runbook](../runbooks/risk-trail-and-features.md) 的“历史”。
    - **收尾**（02:18 恢复 gateway 和副本数，02:39 恢复对账 CronJob）：在响的告警是下单、支付可用性的中速和慢速燃烧（断库 3 分钟烧掉的，会自己消）和 Watchdog。命名空间里留着三个空的 `PodNetworkChaos` 对象（Chaos Mesh 的痕迹，两个是早上领券实验留的，`chaos/README.md` 说过，没有删）。

## 验收标准

- 抢券压测零超发、不超过限领数。
- 任何故障场景下不出现「券用了订单没成」或「订单取消了券没退」，对账可发现并修复差异。
- 金额计算有完整的表驱动测试。

## 面试考点

多资源的分布式事务编排；金额分摊与精度；规则引擎的初步设计；营销系统的防刷。

8b（三）过期处理做下来的几条（设计文档 8b（三）第 9 节有更全的）：

- **过期的两层**：读时判断管正确性，后台任务只管把状态落库（Redis 的惰性删除加定期删除是同一个结构）。能讲清各自单独为什么不够。
- **批量任务怎么不和在线事务死锁**：先不加锁按二级索引找候选，再走主键、按在线事务同样的次序（券号）加锁并重新核对。沿二级索引扫着加锁的次序是到期时间，和 `Lock` 的券号次序相反。
- **互斥锁是省事还是正确性的一部分**：这里去掉 `GET_LOCK` 结果不变（测试里绕过它 8 个任务同时做，每张券一条流水）。
- **定时做一件事的三种做法**：延迟消息、扫“下一次处理时间”的索引、读时判断。超时关单用延迟消息，券到期提醒用扫表：延迟不固定、晚了没后果、写入不该加在抢券的热路径上。
- **扫描的索引要让处理过的行离开扫描范围**（`remind_at` 置 `NULL`），否则同一秒到期一百万张时每一轮都重扫。
- **一个数报不出“查询本身失败”**：延迟的指标来自任务自己的查询，库不通时它不更新，所以另要一条“一直出错”的告警。

8b（二）退款做下来的几条（设计文档 8b（二）第 11 节有更全的）：

- **分摊的取整按累计算**：3 件 100 分，每次退 1 件各自取整是 33、33、33，少 1 分；按“累计应退减已退”是 33、33、34。能讲清它为什么对失败的退款也成立（减的是已经记下的，不是按件数该有的）。
- **三方分一笔钱时各方各自取整**：用户的现金、店铺券、平台券各按自己的金额算，不凑“每一次三方加起来等于这几件的价格”。能举出反例说明凑的做法会多退（单价 1 分买 3 件、两张券各减 1 分）。
- **往终态后面加动作**：不改订单状态机，挂一个有自己状态的退款单。`PAID` 仍然是终态，缓存、归档、对账的不变式都不用动。
- **同一个约束两道闸**：件数在订单库的行锁里核对，金额在支付库用一条条件更新兜底，两个库互不依赖对方算对。
- **“影响 0 行”不等于“条件不满足”**：MySQL 报的是改了的行数。0 分的退款加 0，被当成了条件不满足；这是测试抓到的，不是想到的。
- **事件里带累计值而不是增量**：`refunded` 带每一行累计退成功的件数，券服务乱序、重复收到都算得出同一个总和。

8b（一）做下来的几条：

- **一次锁几样东西怎么不死锁**：给资源定一个全序（券号从小到大），所有事务都按它加锁。两笔订单要 {A, B} 和 {B, A} 时都先去拿小的那张，后到的在它上面等，不会各拿一张等另一张。能讲清为什么“靠死锁检测加重试”是兜底而不是方案（重试放大负载，而且测试里关掉重试才证明得了没有死锁）。
- **滚动升级时新旧版本并存要想哪些事**：请求的摘要不能变（一张券的摘要和旧版本逐字节相同）；新字段加在旁边、旧字段继续填（`user_coupon_id` 填券号最小的那张）；新版本要读得了旧版本刚写的行（没有明细的锁定记录、`coupons` 是 `NULL` 的订单）；有先后依赖的功能靠部署次序把关（coupon、order、gateway）。
- **试算和下单为什么不会各算各的**：两边调同一个纯函数（`rule.ApplyStack`），判断“券能不能用”也是同一个函数；试算不作数，下单不核对“期望的应付”。数不一样只可能是输入变了（价格或者券的状态）。
- **最优组合为什么不能贪心**：店铺券减得越多，平台券的门槛越难满足（110 元的订单：店铺券减 20 之后满 100 的平台券就用不上了）。组合最多 2600 个，直接枚举。
- **“先不加锁地看一眼，再加锁去做”的坑**：goose 的 `Up` 就是这样，看一眼的那一步自己有副作用（建表），而且在 MySQL 里不是原子的。

8a 做下来的几条：

- **TCC 的三个老问题在这里各是哪一行代码**：幂等（三个动作都按订单号）、空回滚（`Release` 找不到锁定记录也成功）、防悬挂（空回滚留下“已释放”的标记，迟到的 `Lock` 撞上它被拒绝）。能讲清“为什么占这一步的任何不确定，都可以用一条一定会到的释放来收尾”。
- **没有协调者的 Saga 靠什么保证最终一致**：订单的状态变更和事件在一个本地事务里（outbox），事件至少送到一次，下游的动作幂等。第三方加进来不需要新机制。
- **可选的依赖不能拖住必需的链路**：消费者原地重试、没有上限时，一条等券服务的消息会停住整个分区，不带券的订单跟着等（队头阻塞）。解法是熔断器加“打开后明确失败”，以及为什么这里可以失败（上一条）。和库存不可用时“停住等它”对比着讲。见 ADR-0066 的补充。
- **边车的熔断和进程里的熔断管的不是一件事**：前者决定“要不要把请求发给这个下游”，后者决定“这笔业务还等不等”。
- **谁算钱**：优惠只由券服务算，订单只核对答复自洽。两边各算一遍，取整或范围的判断迟早不一致，而不一致在这里就是钱。
- **在线加列**：MySQL 的 `ALGORITHM=INSTANT` 能做什么、不能做什么（压缩行格式、加 `CHECK` 约束都不行）；为什么显式写出算法，让它做不到时报错而不是悄悄重建表；新旧版本并存时的部署次序。
- **对账的不变式怎么写**：两侧都把“已释放”投影成“没有这一行”，一个比对的两个方向就是“券用了订单没成”和“订单成了券没核销”。修复走服务的幂等接口而不是直接改库；哪些差异不该自动修（不可逆、可能是连错了库）。
- **防超发的两道**：条件更新（`WHERE claimed < total`）和 `CHECK` 约束；热点行放在事务的最后。

8b 领券第二版做下来的几条：

- **Redis 当场决定、MySQL 最后一道，各管什么**：Redis 决定“现在放不放”，丢了数据只会多放或者丢掉在途的；MySQL 的条件更新和唯一键保证不超发、不超限领。能讲清丢数据时丢的是谁（占用没了的是先放行的人，数偏了的是后放进来的人）、上限是多少、怎么量（`coupon.claim.lost` 按原因）。
- **被正本拒绝的占用为什么不能原样退回去**：预扣是因为丢数据才偏的，退回去等于把偏差还回去，下一个人接着被放行、被拒。要按“哪个数是错的”少退一样，偏差才收敛。
- **按批落库为什么快**：第一版的上限是 slot 数除以一次提交的耗时（热点行的锁拿到提交）；一批一次提交、热点行一批改一次之后，上限不再由提交决定。什么样的消费者适合按批（成本在提交上），什么样的不适合（每条要等一次下游往返，比如下单的落库）。
- **配额要多少给多少，而且要在事务里数清楚再要**：预先估的数会多要，多要的留在一个分片上就是别的分片的人要不到。跨库的两步靠“带累计的目标值”做成可以重做的，而不是靠分布式事务。
- **同步答 200 还是 202 加轮询**：看答复需要的东西在放行那一刻定没定。券定了（券号、模板、时间），订单没有（价格、能不能预占）。
- **放行和发消息之间崩溃**：占用成了孤儿，回收任务按宽限期还掉；认领和回收在 Redis 里互斥；重放时遇到没被认领的占用要把消息补发出去再答成功。
- **提交从瓶颈里拿掉之后，下一个瓶颈是往返的次数**（8b 第二版）：按批落库的第一版一批只提交一次，但语句还是逐条发，一个 slot 每秒只落 86 到 100 张；改成一批八条多行语句、Redis 用管道之后到每秒 2300 张还没有到头。怎么看出来的：提交每秒 7 次，prepare 每秒 3500 次。
- **把逐条判断挪到内存里要补上什么**：先把相关的行都锁住再读；更新仍然带条件并核对改到的行数；同一批里前后两条之间的关系（同一个幂等键出现两次）数据库不再替你看见，要自己认。
- **缓存层丢了一半数据比全丢更难对付**：全丢时在路上的都被认出来丢掉，账是平的；丢一半（或者重新装载的时候还有在路上的）时闸门会偏大，靠正本的条件更新在尾声收敛。实验里偏了 34 张，零超发。
- **`kubectl logs` 只给当前的日志文件**：每个请求一行日志的服务在压测时几分钟轮转一次，查“有没有报错”要去日志系统按时间段查，或者看指标。
- **“以为没成、其实成了”的调用会留下孤儿，孤儿会骗过按孤儿计数的保护**（8b 第二版的 C1）：调 Redis 超时不等于没执行。超时留下的占用触发了“排队超时的太多”这条背压，背压又不减轻 Redis 这一头的负载，吞吐从每秒 2000 塌到 600 并且不恢复。过载保护要问两件事：它数的东西有没有别的来源；它拒绝之后，触发它的那个负载降下来了没有。

阶段 8 留下的三个问题做下来的几条（2026-12-22）：

- **Pod 里能设哪些 sysctl**：按命名空间隔离的才能在 Pod 上设（`securityContext.sysctls`），其中 Kubernetes 认为不会影响邻居的一小部分是“安全的”，直接能用（keepalive 三项、`ip_local_port_range` 这些）；其余按命名空间隔离的是“不安全的”，要节点的 kubelet 用 `allowed-unsafe-sysctls` 逐个放行，否则 Pod 被拒绝（`SysctlForbidden`）；不按命名空间隔离的只能在节点上设。这次的 `tcp_retries2` 是第二类。k3s 自己默认放行了两项，这个参数是整体覆盖，漏写会把它们顶掉。
- **一个故障实验能不能当证据，看有没有“改之前会怎样”**：验 order 的回收任务时没有再跑一遍旧版本，用的是两样：十二月初同一个断法的记录（254 张被回收），和这次日志里回收任务自己报的 `candidates=202`（它列出来、按旧规则会还掉、这次没有还的占用数）。让被验的机制自己说出“我本来会做什么”，比只看结果是 0 可信。
- **TCP keepalive 管不了“我发的数据对方没确认”的连接**（2026-12-23 重做断库实验抓到的）：断网那一刻服务端刚好发过数据、ACK 没回来，这条连接就归重传定时器管，按指数退避重传十几分钟（`tcp_retries2`），keepalive 根本不探测。MySQL 上它是一个开着事务、拿着行锁的会话。能讲清三样的分工：keepalive（两边都空闲时探测对端还在不在）、重传超时（有在途数据时）、`TCP_USER_TIMEOUT`（给后者设一个上限，gRPC 的 keepalive 就是靠它）；以及为什么“网络恢复了”和“这条连接知道网络恢复了”之间能差出两分钟（下一次重传的时刻是断网那一刻定的，和恢复的时刻无关）。
- **给一个机制加了例外，要回头查谁依赖着原来的规律**：回收任务从“过了宽限期一定还”改成“落库跟不上时不还”，本机的测试全过，上集群才发现背压在清理索引时写死了“没人认领的占用活不过宽限期”。同一类：改超时、改重试次数、改 TTL 之前，先搜一遍谁的注释里写着“因为那边最多多久”。

- **节点满的时候，谁先慢取决于 CPU requests，不是谁用得多**：`redis-gate` 只用半个核，但 requests 是 100m，节点 96% 时它每次醒来都排在后面，连对本机的 `PING` 都要 10 到 25 毫秒。单线程的中间件晚醒十毫秒，所有客户端的往返都多十毫秒。能讲清 requests 在调度（放不放得下）之外还决定什么（抢 CPU 时的权重），以及为什么“没有 limits 就不会被节流”不等于“不会慢”。
- **怎么把一次往返的时间分给两头**：在服务端自己的容器里对本机量、在另一个节点上量、看客户端自己记的，三个数一减就知道是服务端、网络还是客户端。只看客户端的直方图和服务端的 CPU 用量，会得出“两头都不忙”这种没有用的结论。
- **连接池是放大器，不是原因；改大它为什么没有用**：往返从 0.3 毫秒变成十几毫秒，32 条连接就从“每秒十万次”变成“每秒两千次”，排队的时间比往返本身长十倍。改成 128 条之后同时压在服务端的命令更多，它醒一次要做的更多，等的总时间没有少。先找到往返为什么变慢，再决定池子要不要动。
- **超时回收要问一句：没人认领，是因为没人要了，还是处理的人暂时不在**：回收孤儿占用的任务只看年龄。落库因为断库停了三分钟，停之前半分钟放进来的一万人全被当成孤儿还掉，他们都得到过 200。同类的东西（延迟关单、锁的过期、租约）都有这个问题：下游停摆的时候，“超时”不再说明原来以为它说明的事。
- **恢复不是故障撤掉的那一刻**：库通了之后受理 6 秒恢复，落库因为重试的退避晚了 45 秒，这中间又排起一万多人，离回收线只差一二十秒。退避的上限、熔断器半开的节奏、回收的宽限期要放在一起看。
- **杀进程不等于丢数据**：写进套接字缓冲区的数据，进程死了内核照样发完。主从复制要丢尾巴，得是内核或者网络没了（断电、被隔开）。所以“强杀主库”验的是切换要多久、客户端怎么表现，验不了丢写入。
- **重启的旧主库有一小段时间还以为自己是主库**（这次 2 秒）：靠的是客户端都去问哨兵，而不是它自己知道。能讲清为什么要这样（它没法区分“我重启了”和“别人都不见了”），以及客户端如果写死地址会怎样。
- **给一条路加了一跳之后，原来量的容量就不作数了**：风控接进领券之前每秒 2000 出头，接进去之后 2000 那一档已经在丢请求，而阶段 9 的压测里领券只有每秒 20 次。新的同步依赖上线，要在最热的那条路上按原来的拐点重压一次；做对照实验之前，先核对两轮之间路上多了什么。

