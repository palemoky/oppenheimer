# 10b 设计：LBS 接入下单链路和派单

状态：**主人 2026-12-03 确认，第 9 节的八条都按建议定了。**

本文是阶段 10b 的实现规格。10a（[设计 10a](10a-lbs.md)）做完时 `services/location` 能独立运行，没有任何服务调用它。10b 把它接到现有的系统上：对外的接口、下单时校验配送范围、付款后派单。派单的状态放在哪、骑手的占用怎么保证见 [ADR-0064](../adr/0064-dispatch-state-and-rider-occupancy.md)。

## 1. 范围

| 10b 做 | 不做 |
|---|---|
| gateway 上的门店和骑手接口 | 骑手的登录和鉴权（用请求头代替，和 `X-User-Id` 一样） |
| 下单带配送信息，受理时校验配送范围，降级开关 | 退款（派单失败之后钱怎么退） |
| 派单：就近匹配、占用与释放、超时改派 | 一个骑手顺路带多单；路径规划；预估到达时间 |
| 上集群、压测、两个故障实验 | 长连接推送（骑手靠上报的应答得知有单，见 5.6） |
| 批量匹配（可选，贪心做完并有基线之后） | 地理围栏、按地理位置分片（阶段计划里的候选方向，10b 不排） |

**两个贯穿全文的约束**：

1. **不带配送信息的订单走的路和现在完全一样。** 现有的压测、故障场景、阶段 6 的评测集都是不带配送信息的订单，它们的行为和延迟不能变：order 不为这些订单调 location，事件里不多字段，派单不为它们建任何记录。
2. **一个骑手同一时刻最多有一个进行中的派单；付了款的配送订单不会永远没人管。** 这是阶段的验收标准，第 5 节的每个决定都对着它。

## 2. 总体

```
用户 ─GET /stores/nearby──────▶ gateway ─▶ location.NearbyStores
用户 ─POST /orders(带 delivery)▶ gateway ─▶ order.SubmitOrder ─▶ location.CheckDelivery（新的一跳）
                                              │ 之后和现在一样：闸门、Kafka、落库、支付
                                              ▼
                                        order.events: paid（带 delivery）
                                              │
                                              ▼
                              location 里的派单（消费者组 location.dispatch）
                                  建派单 → 找附近空闲的骑手 → 占用 → 等他接
骑手 ─POST /rider/location────▶ gateway ─▶ location.ReportRiderLocation（应答里带“你有单”）
骑手 ─GET  /rider/dispatch────▶ gateway ─▶ location.GetRiderDispatch
骑手 ─POST …/accept|reject|complete ─────▶ location.AcceptDispatch 等
用户 ─GET /orders/{id}/delivery▶ gateway ─▶ location.GetDispatch
```

新增的依赖方向：gateway → location、order → location、location 消费 `order.events`。location 不调任何服务。

## 3. 对外接口（gateway，先改 OpenAPI）

| 方法和路径 | 谁调 | 对应 |
|---|---|---|
| `GET /api/v1/stores/nearby?lat=&lng=&radius_m=&limit=` | 用户 | `NearbyStores` |
| `GET /api/v1/stores/{store_id}/deliverable?lat=&lng=` | 用户（下单前先问一次，省得白填单） | `CheckDelivery` |
| `POST /api/v1/orders`，请求体多一个可选的 `delivery: {store_id, lat, lng}` | 用户 | `SubmitOrder` |
| `GET /api/v1/orders/{order_id}/delivery`（10d 起带门店、收货地址和骑手的位置，ADR-0086） | 用户 | `GetDispatch` |
| `POST /api/v1/rider/location`，`POST /api/v1/rider/offline` | 骑手 | `ReportRiderLocation`、`SetRiderOffline` |
| `GET /api/v1/rider/dispatch` | 骑手 | `GetRiderDispatch` |
| `POST /api/v1/rider/dispatches/{dispatch_id}/accept`、`/reject`、`/complete` | 骑手 | `AcceptDispatch` 等 |

- **骑手的身份（上生产前必须补）**：现在是直接信任的请求头。任何人遍历骑手号调 `GET /rider/dispatch` 就能拿到收货坐标（用户的住址），还能替别的骑手接单、送达；`X-User-Id` 被冒用暴露的是订单，这里暴露的是人住在哪。主人 2026-12-03 定：这个项目里不加令牌，但在补上真正的骑手凭证之前，`/api/v1/rider/` 的路由不暴露到集群的公网入口。
- 请求头是 `X-Rider-Id` 和 `X-Rider-City`，直接信任。这是 10a 留的问题“`city_id` 从登录态里取”的替身：系统里没有登录，`X-User-Id` 也是这样处理的。规范里写明它不是鉴权。
- 错误映射沿用现有的：`RIDER_LOCATION_UNAVAILABLE` 已经登记成降级原因码（503 加 `Retry-After`）；`STORE_NOT_FOUND`、`CITY_NOT_FOUND` 是 404；新的 `OUT_OF_DELIVERY_RANGE` 用 `FAILED_PRECONDITION`，对外是 409，和 `INSUFFICIENT_STOCK` 同一类（请求合法、业务上不成立）。
- 每个路由在 gateway 的降级表里登记开关（现有的 `features`）。
- gateway 的 `LOCATION_ADDR` 是可选的：没有配时这些路由答 503 `FEATURE_DISABLED`。这样 10b 的代码合进 `main`、location 还没上集群的那段时间，gateway 照样能发布。
- **位置上报经不经过 gateway 的按地址限流**：压测时 5 万名骑手是从一个地址发出来的，现在的限流会挡掉大半。这是压测那一步的事（步骤 6），做法先记两个：压测时对 `/rider/` 的路由按 `X-Rider-Id` 限流而不是按地址；或者压测直接打 location 的 gRPC。前一个更接近真实，倾向前一个。

## 4. 下单时校验配送范围

### 4.1 订单多了什么

`SubmitOrderRequest` 多一个可选的 `delivery`：门店号和收货坐标。不带就是现在的订单。

- 带了的订单，这三样跟着订单走到底：`OrderSubmitted` 消息里带着，落库时写进订单库的新表 `order_delivery_{分片}`（`order_id` 主键、`store_id`、`lat`、`lng`、`zone_version`、`checked`），和订单行在同一个事务里。单独成表而不是给 `orders` 加列：不带配送的订单不多占一个字节，现有的查询和归档的 SQL 不用动。归档时跟着订单一起搬（归档按订单号搬，多搬一张表）。
- `request_hash`（幂等键对应的请求内容）把 `delivery` 算进去：同一个幂等键换了收货地址是另一个请求，答 `IDEMPOTENCY_KEY_REUSED`。
- 收货坐标是用户的住址：进订单库和 Kafka（都是内部的存储），**不进 span、不进日志、不进指标**（10a 第 10 节第 10 条的规矩）。

### 4.2 在哪一步校验

三个位置：

| 位置 | 好处 | 代价 |
|---|---|---|
| **受理时（`SubmitOrder` 里、`Hold` 之前）** | 用户当场知道送不到；被拒的请求还没碰闸门，没有东西要撤 | 受理路径多一次 gRPC 往返（location 里是纯内存的 48 纳秒） |
| 落库时（消费 `order.submit`） | 受理路径不变 | 用户轮询才看到 `FAILED`；闸门的占用要走一遍归还；秒杀时白占库存 |
| gateway 里先问 location 再调 order | order 不依赖 location | order 没法相信“已经校验过”，绕过 gateway 的调用方不受约束 |

**选受理时。** 1b 把受理路径做成“只碰内存和顺序写的日志”，这一跳没有破坏它：location 判断时不做 I/O。多的是一次经过边车的本机往返，实测值要在步骤 6 量（10a 的数是进程内的）。

顺序：参数校验 → `CheckDelivery` → `Hold` → 发消息。校验放在 `Hold` 前面，被拒时什么都没发生。幂等重放（同一个幂等键再来）也会再校验一次，结果可能和第一次不同（范围刚改过）：以闸门里已有的订单为准，`Hold` 认出重复之后照旧返回原来的订单。为了不让重放先被新的范围拒掉，**先 `Hold` 认重复、不是重复才校验**的顺序更对，但那样被拒时要撤占用。取舍：重放时范围刚好变了是极少数，被拒的重放用户再查一次订单就能看到它还在；不为它把顺序倒过来。这一条写进测试，作为已知行为。

### 4.3 门店和商家对得上吗

订单的商家是 SKU 决定的（预占成功时才知道），门店属于某个商家。`CheckDeliveryResponse` 多带 `merchant_id` 和 `city_id`，随 `OrderSubmitted` 带到落库：预占成功、知道了订单的商家之后比一次，不一致就转 `FAILED`（原因 `STORE_MERCHANT_MISMATCH`），走已有的失败路径（写 `failed` 事件，库存服务释放）。受理时比不了：那时还没碰库存服务。

### 4.4 location 不可用时

order 到 location 这一跳的预算写在 order 的边车上：**路由超时 200 毫秒**，进程里 700 毫秒兜底（加 `grpcx.SidecarMargin`）。正常是亚毫秒，200 毫秒已经是出了问题；它排在闸门的 300 毫秒前面，两个加起来仍在 gateway 给 order 的 3 秒以内。

这一跳失败（超时、`UNAVAILABLE`、被边车摘除）时两条路：

| | 拒单（答降级的 503） | **放行，记下“没校验”** |
|---|---|---|
| location 挂了的后果 | 所有带配送的订单下不了 | 这段时间范围外的单也接了 |
| 错一单的代价 | 少一笔收入 | 一次远距离配送（骑手是按门店附近找的，仍然派得出去） |

**建议放行。** 配送范围是“愿不愿意送”的业务规则，不是库存那样“有没有”的硬约束；客户端的门店列表本来就来自 `NearbyStores`，范围外的单是少数。放行的订单 `checked=false`，有计数的指标，事后能查出是哪些。

降级开关 `delivery_check` 登记在 order 的 `pkg/degrade` 里，自动（这一跳失败）和人工（关掉开关，不再调 location）走同一条路，都是放行并记 `checked=false`。**开关只管“问不到”；问到了、答的是不在范围里，一律拒。**

location 答 `STORE_NOT_FOUND`（门店不存在或者没有配送范围）是明确的答复，拒单，不算问不到。

### 4.5 范围变更后的 5 秒

10a 留的问题：范围缩小后最多 5 秒里，各副本的答案不一样，仍会接到范围外的单。**建议不处理**：订单上记着判断时用的 `zone_version`，事后说得清“这一单是按哪一版范围接的”。让变更带生效时间能把窗口变成零，代价是写范围的接口、缓存、增量拉取都要懂“未来的版本”；为了 5 秒里的几单不值得。

## 5. 派单

### 5.1 放在哪个进程

派单要在一个本地事务里同时改“骑手有没有被占”和“这一单派给了谁”（不用 XA），所以这两样必须在同一个库里。骑手的表在 `location_db`。

| | **放在 location 的进程里**（独立的包和 proto 服务） | 新开一个 `dispatch` 服务 |
|---|---|---|
| 集群 | 不多一组 Pod 和边车（集群的内存已经是按 N-1 抠出来的，ADR-0061） | 多两个副本加边车 |
| 隔离 | 每秒上万次的位置上报和派单在一个进程里，互相影响 | 互不影响；“派单进行中杀掉服务”的实验更干净 |
| 派单取附近的骑手 | 进程内调用 | 多一跳 gRPC |

**建议放在 location 里**，代码上分开：包 `internal/dispatch`，proto 里是单独的 `DispatchService`，表有自己的前缀。以后要拆，搬的是包和表，接口不变。

### 5.2 状态和表

派单的状态**不并进订单状态机**，单独成表，理由在 ADR-0064。订单的 `PAID` 仍然是终态。

```
              paid 事件
                 │
                 ▼
            ┌─────────┐  找到空闲的骑手并占上   ┌─────────┐   骑手接单    ┌──────────┐  送达   ┌───────────┐
            │ PENDING │──────────────────────▶│ OFFERED │────────────▶│ ACCEPTED │───────▶│ DELIVERED │
            └────┬────┘◀──────────────────────└─────────┘             └──────────┘        └───────────┘
                 │        骑手拒绝 / 超时未接（轮次加一，释放骑手）
                 │ 超过总时限仍没人接
                 ▼
            ┌────────┐
            │ FAILED │  可查的失败状态，发 dispatch.events
            └────────┘
```

| 表（`location_db`） | 主要的列 | 说明 |
|---|---|---|
| `dispatches` | `order_id`（主键）、`user_id`、`store_id`、`city_id`、门店和收货的坐标、`status`、`attempt`、`rider_id`、`offer_expire_at`、`deadline_at`、`next_match_at` | 一笔订单一行。主键是订单号，`paid` 事件重复投递时插入冲突，什么都不做 |
| `dispatch_attempts` | `order_id`、`attempt`、`rider_id`、`outcome`（接了、拒了、超时） | 每一轮派给了谁、结果如何。改派时排除问过的骑手；也是事后查“这一单为什么派了三次”的依据 |
| `riders` 加一列 | `current_order_id`（可空） | **骑手的占用**。空就是空闲 |

所有转换都是带前置条件的更新，和订单状态机一个做法。三个关键的事务：

**占用（PENDING → OFFERED）**，一个事务：

```sql
UPDATE riders SET current_order_id = :order
 WHERE id = :rider AND current_order_id IS NULL AND status = 1;             -- 影响 0 行：他被别的单占了，换下一个候选
UPDATE dispatches SET status = 'OFFERED', rider_id = :rider, offer_expire_at = :t
 WHERE order_id = :order AND status = 'PENDING' AND attempt = :attempt;     -- 影响 0 行：这一单已经被别人推进了，回滚
INSERT INTO dispatch_attempts ...;
```

两个匹配器同时看中同一个骑手时，第一条更新只有一个成功，数据库保证；输的那个回滚、换下一个候选。这和库存扣减的 `WHERE available >= n` 是同一件事。

**改派（OFFERED → PENDING）**，超时任务或骑手拒绝触发，一个事务：

```sql
UPDATE dispatches SET status = 'PENDING', rider_id = NULL, attempt = attempt + 1, next_match_at = now
 WHERE order_id = :order AND status = 'OFFERED' AND attempt = :attempt;     -- 影响 0 行：他刚好接了，什么都不做
UPDATE riders SET current_order_id = NULL WHERE id = :rider AND current_order_id = :order;
UPDATE dispatch_attempts SET outcome = ...;
```

**接单（OFFERED → ACCEPTED）**：`WHERE order_id = :order AND status = 'OFFERED' AND rider_id = :rider AND attempt = :attempt`。

“超时改派”和“骑手踩着点接单”互斥，靠的是两条更新都带 `status = 'OFFERED' AND attempt = :attempt`：先提交的那个改掉了状态或轮次，后一个影响 0 行。`attempt` 是必须的：没有它，骑手 A 超时被改派、又轮回到 A 时，A 上一轮迟到的“接单”会接上这一轮的。

**送达（ACCEPTED → DELIVERED）** 和 **失败（PENDING → FAILED）** 同一个事务里释放骑手（失败时没有骑手可放）。

接口的幂等：接单、拒绝、送达都带 `(order_id, rider_id, attempt)`。已经是目标状态、而且是同一个骑手同一轮，答成功；否则答 `DISPATCH_NOT_OFFERED`（不是你的，或者已经过期）。

### 5.3 匹配

**先做贪心：一单一单地找最近的空闲骑手。**

1. 取门店的位置和城市。
2. `NearbyRiders` 从 500 米查起，不够就翻倍，到 4 公里为止（10a 量过：一次查 10 公里会让 Redis 停 1 毫秒）。排除两种人：忙的（5.4）、这一单问过的（`dispatch_attempts`）。
3. 按距离从近到远试着占用，占上一个就停。
4. 一个都没占上：留在 `PENDING`，`next_match_at` 往后推（1 秒起、翻倍、最多 15 秒，带抖动）。
5. 超过 `deadline_at`（付款后 10 分钟，拟的）仍是 `PENDING`：转 `FAILED`。

**谁来推进**：

- `paid` 事件的消费者只做一件事：插入 `dispatches`（`PENDING`，`next_match_at = now`），然后当场试一次匹配。失败不重试消息，留给下面的任务。
- **匹配任务**：每 500 毫秒取 `status = 'PENDING' AND next_match_at <= now` 的一批，逐个匹配。
- **超时任务**：每秒取 `status = 'OFFERED' AND offer_expire_at <= now` 的一批，逐个改派。
- 两个任务每个实例都跑，不选主：每一步都是带前置条件的更新，两个实例撞上只是其中一个白做。（位置的清理任务也是这样。实例多了以后想少做无用功，再加 `pkg/lock` 的 leader 锁。）

**超时为什么扫表、不用延迟消息**：关单用延迟消息是因为待支付的订单很多、时限以分钟计，扫表每一轮要翻过大量没到期的行。派单在途的行数有上限（不超过骑手数），时限 15 秒，`(status, offer_expire_at)` 的索引上每秒扫一小段，够用，少一条链路。

**消息有问题时**：`paid` 事件带的门店在 `stores` 表里找不到，重试也不会好，标成 `kafkax.Permanent` 进死信（否则挡住分区）。数据库不通是普通错误，分区停住等它恢复。

**贪心的问题和批量匹配**（可选的后半段）：高峰时很多单同时看中同一个最近的骑手，只有一个占上，其余的白跑一趟再找下一个；而且“每一单各自最近”加起来不是“总距离最短”。批量匹配是每个城市攒一小段时间（比如 2 秒）的订单和空闲骑手，一起算分配。10b 先把贪心做对、量出高峰时的占用冲突率和平均派单距离，作为基线；批量匹配做不做、做到多细，看基线再定。

### 5.4 忙的骑手怎样不被查出来

占用的事实在 MySQL。但 `NearbyRiders` 查的是 Redis，它不知道谁忙：商圈里最近的 20 个骑手可能全是忙的。

Redis 里多一个有序集合 `rider:busy:{city}`（骑手号 → 占用的时间），`NearbyRiders` 的脚本里把它过滤掉（和过期的过滤放在一起，10a 已经有“不够就翻倍重查”）。

**它只是提示，不是事实**，两边不一致时都不会出错，只是变慢：

| 不一致 | 后果 | 怎样收敛 |
|---|---|---|
| Redis 说闲、MySQL 说忙 | 查出来的候选占不上，换下一个 | 下一次写会补上 |
| Redis 说忙、MySQL 说闲 | 这个骑手接不到单 | 对账任务 |

- 写的顺序：**MySQL 提交之后再改 Redis**，占用和释放都是。中间崩溃就是上表的两种不一致之一。
- 对账任务每 10 秒把 `rider:busy` 和 `riders.current_order_id IS NOT NULL` 对一遍，以 MySQL 为准改 Redis。占用时间在 10 秒以内的不动（可能是正在进行的写）。
- Redis 整个丢了（`redis-geo` 不持久化）：位置几秒内由上报补回来，`rider:busy` 由对账任务补回来，这期间只是占用冲突变多。

这和库存闸门是同一个结构（Redis 挡在前面、MySQL 兜底），区别是闸门偏小会少卖，所以闸门有严格的先后顺序；这里偏哪边都只是慢，所以顺序可以简单。

### 5.5 Redis 不可用时的派单

`NearbyRiders` 不可用，匹配做不了：单子留在 `PENDING`，按 `next_match_at` 重试，超过总时限才失败。已经 `OFFERED`、`ACCEPTED` 的不受影响（接单、送达只碰 MySQL）。降级开关 `rider_location` 关掉时同样。不从 MySQL 里另找一条“没有位置也能派”的路。

### 5.6 骑手怎么知道有单

- 上报位置的应答多一个 `has_dispatch`：上报的脚本顺手看一眼自己在不在 `rider:busy` 里（同一个脚本、同一个槽，不多一次往返）。
- 为真时骑手调 `GetRiderDispatch`（按主键读 `riders` 再读 `dispatches`）取详情。

这样 5 万名骑手不用各自每几秒轮询一次 MySQL。代价是得知的延迟最多一个上报间隔（5 秒），所以接单的时限（15 秒，拟的）要明显长于它。长连接推送能把延迟降到零，10b 不做，记在面试考点里。

### 5.7 对外的事件

location 新发一个 topic `dispatch.events`（经 `pkg/outbox`，和状态转换在一个事务里）：`accepted`、`delivered`、`failed`。10b 里没有消费者（退款、通知用户都不做），发它是为了让“失败”有地方可接，也让对账有据可查。**如果主人觉得没有消费者的 topic 不该先建，这一条可以去掉**，失败状态仍然在表里可查。

### 5.8 对账

“付了款的配送订单都有一条派单”跨了两个库，靠事件传递，要有东西核对：

- 订单库里 `PAID` 且有 `order_delivery` 的订单，付款超过 1 分钟的，在 `dispatches` 里都有一行。
- `dispatches` 里没有停在 `PENDING`、`OFFERED` 超过总时限的行。
- `riders.current_order_id` 指向的派单确实是 `OFFERED` 或 `ACCEPTED`，并且 `rider_id` 是他；反过来也成立。

前一条接进现有的 `recon`（它已经在跨库核对），后两条是 location 自己库里的 SQL，同时做成测试里的不变量检查（每个并发测试结束时跑一遍）。

## 6. 指标

按现有的规范（标签只有有限的枚举）：

- order：`order.delivery_check`（结果：在范围内、不在、没校验；没校验的再分开关关着、问不到）。
- location：派单各个转换的次数（按转换）、占用冲突的次数、一次匹配试了几个候选（直方图）、付款到有人接的时长（直方图）、`PENDING` 和 `OFFERED` 的在途数量（可观测的 gauge，读内存里上一次扫表的结果，不为它多查库）、`rider:busy` 对账改了几个。
- 订单号、骑手号、门店号在 span 上（`otelx.SetOrder`、`SetRider`、`SetStore`，后两个 10b 的准备步骤里加了）。

## 7. 上集群

- `location` 的 chart values、边车配置（入站，和出站到无）；order 和 gateway 的边车各加一条到 location 的出站路由（order 200 毫秒；gateway 3 秒，和别的下游一样）。有测试核对边车的数和进程里的数（已有的那个测试加两行）。
- `redis-geo`：单实例、不持久化、`noeviction`。`location_db` 放在 `mysql-main` 上。
- **动工前先核对余量**（`ROADMAP.md` 的要求）：location 两个副本加边车、一个 Redis，按 ADR-0061 的算法看两个工作节点还放不放得下 N-1。放不下时 location 先上一个副本。
- **和阶段 6 的关系**：评测的基线跑的是现在集群上的系统。10b 上集群会重新部署 order 和 gateway（新的出站路由、新代码）。按第 1 节的约束，不带配送的订单行为不变，但“行为不变”要验证而不是假设：上集群之后先跑一轮现有的稳态压测和基线对一下延迟。**什么时候上由主人定**（第 9 节第 7 条），在那之前 10b 的代码都只在本机跑。

## 8. 测试重点

涉及占用和状态的代码由 Fable 写，不下放。

- **一个骑手只被占一次**：N 个匹配器并发地为不同的订单抢同一个骑手，恰好一个成功。把 `current_order_id IS NULL` 去掉，测试必须失败（变异检查）。
- **超时改派和接单互斥**：两者并发，结果只能是“接了”或“改派了”之一，骑手的占用和派单的状态对得上。去掉 `attempt` 的条件，“上一轮迟到的接单”那个用例必须失败。
- **重复投递**：同一个 `paid` 事件投 N 次、并发地投，只有一条派单、最多占一个骑手。
- **每一步之后崩溃**：占用的事务提交了、Redis 没改；释放的事务提交了、Redis 没改；对账任务把它们收敛回来。
- **没人接**：全部骑手都拒绝或者不在线，到总时限转 `FAILED`，没有骑手被占着。
- **不变量**（5.8 的后两条）在每个并发测试结束时检查。
- order：不带配送的请求不调 location（用会让调用失败的桩来证明）；带配送的三种结果；location 不可用时放行并记 `checked=false`；开关关掉时不发起调用；门店和商家不一致转 `FAILED`。
- 端到端（`make e2e`）：下一单带配送的订单，付款，模拟的骑手上报、接单、送达，查到 `DELIVERED`。

## 9. 主人定了的（2026-12-03，八条都按建议）

| # | 事情 | 建议 | 在哪一节 |
|---|---|---|---|
| 1 | 派单的状态并进订单状态机还是单独成表 | **单独成表**，订单的 `PAID` 仍是终态 | ADR-0064 |
| 2 | 派单放在 location 的进程里还是新开服务 | **放在 location 里**，包和 proto 分开 | 5.1 |
| 3 | 配送范围在哪一步校验 | **受理时、`Hold` 之前** | 4.2 |
| 4 | location 不可用时带配送的订单 | **放行，记下没校验** | 4.4 |
| 5 | 范围变更后的 5 秒窗口 | **不处理**，订单上记 `zone_version` | 4.5 |
| 6 | 匹配先做哪种 | **先贪心**，量出基线再定批量匹配做不做 | 5.3 |
| 7 | 什么时候上集群 | 阶段 6 的基线和判分做完之后；上之前先问 | 第 7 节 |
| 8 | 没有消费者的 `dispatch.events` 建不建 | 建（失败有地方可接）；不同意就去掉 | 5.7 |

拟的几个数（可改）：接单时限 15 秒、派单总时限 10 分钟、匹配半径 500 米到 4 公里、order 到 location 的预算 200 毫秒。

## 10. 步骤

和计划文件里 10b 的 checkbox 对应。

1. **准备**（不依赖第 9 节）：`pkg/errx` 登记三个原因码、`pkg/otelx` 加 `SetStore` 和 `SetRider`。（2026-12-03 做完。）
2. **gateway 的只读路由**（不依赖第 9 节）：附近的门店、能不能送。OpenAPI 先行。
3. 下单带配送信息：proto、`order_delivery` 表、受理时校验、降级开关、落库时核对商家。（等第 3、4、5 条。）
4. 派单：proto、表、占用和状态转换、匹配、超时改派、`rider:busy`、对账。（等第 1、2、6、8 条。）
5. gateway 的骑手路由和查配送状态；端到端测试；模拟骑手的压测脚本。
6. 上集群、压测、故障实验。（等第 7 条；要在 Mac mini 上做。）
7. 可选：批量匹配。

## 11. 实现时和上面不一样的地方

写代码时定的，每条都是和前面的章节有出入或者前面没写到的。

**下单带配送信息（第 4 节），2026-12-03**

1. **`order_delivery` 不搬进冷库**（4.1 写的是“归档时跟着订单一起搬”）。它唯一的读者是支付成功时写 `paid` 事件的那个事务；付款之后配送的记录在 location 的 `dispatches` 里。归档时这一行在删热库的同一个事务里跟着订单删掉，冷库的表结构、摘要、对账都不用动。代价：归档之后从订单库查不到一笔没付款的订单当初要送到哪里。
2. **新表牵动的地方比设计估计的多**：迁移（每个 slot 一张）、归档的删除和回收（`HotTables` 从三张变四张）、扩容脚本 `scripts/expand.sh`（搬表的名单、校验时按订单表算排除名单）。**扩容脚本的改动没有演练过**，只是照 `order_items` 的写法加的。
3. **门店所属的商家是配送范围缓存顺带装进来的**（4.3 没写从哪来）：`ZonesAfter` 联了 `stores` 表，`CheckDeliveryResponse` 多一个 `merchant_id`。它跟着范围刷新，范围不变就不刷新；门店的商家按“写入后不改”处理。门店表里没有这家门店时是 0，order 看到 0 不核对。
4. **商家不一致是在预占成功之后判断的**，订单走和“被库存拒绝”同一条路（置为 `FAILED`、写 `failed` 事件、库存服务释放）。原因码 `STORE_MERCHANT_MISMATCH`。放行的订单（没问到 location）不核对。
5. **`paid` 事件只带门店号和收货坐标**，不带城市和范围版本：城市派单自己从 `stores` 查，版本留在订单库。
6. **支付成功的事务里多一次按主键的读**（读 `order_delivery`），不带配送的订单也有，读到的是空。这是“不带配送的订单行为不变”的唯一例外，记在这里。
7. **问 location 的过程中下单请求自己被取消或到了时限时不放行**，答取消或超时（4.4 没写）。往下走闸门也是同样的结果，而且不该把“调用方走了”算成“location 问不到”。
8. **location 答 `INVALID_ARGUMENT` 时拒单**，不透传它的错误信息（可能带坐标）。order 自己先校验了坐标的范围，正常走不到。location 的错误信息里也不再写坐标的值。
9. **问不到 location 时不记日志**，只有指标（`order.delivery_checks{result="unchecked_unavailable"}`）：location 坏着的时候每个配送订单都会走到这里。
10. **`LOCATION_ADDR` 对 order 也是可选的**：没配时和开关关着一样（放行、不校验），`/degrade` 里 `delivery_check` 显示为降级。
11. **查订单的接口不返回配送信息**（`Order` 的 proto 和对外的响应都没加）。配送的进展走 `GET /orders/{id}/delivery`。
12. 对外的请求体是 `delivery: {store_id, destination: {lat, lng}}`（第 3 节写的是平铺的 `lat`、`lng`），和门店接口的 `Point` 用同一个结构。

**派单（第 5 节），2026-12-03**

代码在 `services/location/internal/dispatch`（`store.go` 是 SQL 和一致性，`engine.go` 是匹配和后台任务，`server.go` 是 `DispatchService`），骑手索引的改动在 `internal/rider`（`busy.go` 和两个 Lua 脚本）。

1. **事务里先改派单的行、再改骑手的行**（5.2 的占用写的是先骑手后派单）。所有事务都按这个顺序拿锁，改派、送达也是先锁派单再放骑手，所以不会互相死锁。占用输了的那个仍然是整个事务回滚。
2. **除了占用，别的转换都是先 `SELECT … FOR UPDATE` 锁住派单的行、在锁里核对状态、轮次、骑手，再做带前置条件的更新**。这样才分得清“重复的请求”（答成功）和“晚了一步”（答 `DISPATCH_NOT_OFFERED`）。锁里核对过之后更新却影响 0 行，说明有不经过行锁的写入或者占用和状态对不上了：回滚并报错，不带着坏掉的不变量往下走。
3. **接单不看 `offer_expire_at`**：过了时限、超时任务还没来得及改派时，骑手仍然接得上。裁决的是状态和轮次，不是两边的时钟。超时任务在锁里会再看一遍时限（它是在锁外读到“过期了”的）。
4. **失败只从 `PENDING` 走**：到了总时限时正派给某个骑手等他答复（`OFFERED`）的不动，他接了就照常送，没接就改派回 `PENDING` 再失败。所以 5.8 的不变量“没有超过总时限仍是 `OFFERED` 的”要放宽一个接单时限（15 秒）。
5. **总时限从付款时间（事件的 `occur_time`）算起**，不从事件到达算起：消费积压了几分钟的话，用户已经等了几分钟。
6. **表比 5.2 多了几列**：`match_tries`（这一轮没找到骑手的次数，决定退避；改派时清零）、`fail_reason`、`paid_at`（量“付款到接单”的时长）、`dispatch_attempts` 的 `offered_at`、`closed_at`。`location_db` 多了 `outbox` 表。
7. **这一单问过的骑手不再问，包括超时没答复的**。后果：商圈里的骑手都拒过或者超时过之后，这一单只能等新的骑手进圈，等不到就在总时限失败，哪怕问过的人后来空着。没有做“过一阵再问一遍”。
8. **一次查附近取满了就不再放大半径**：取满说明这个圈里还有没看到的人，更远的这一轮先不找，退避之后再试。只有取回来不足数（圈里的人都看过了）才翻倍。
9. **`NearbyRiders`（10a 的接口）现在不返回忙的骑手**。这是对已有接口的行为变更，接口的注释改了。
10. **`has_dispatch` 在接单之后、送达之前也是真**（5.6 没说清）：`rider:busy` 记的是“被占着”，不分等他接还是在送。骑手端以 `GetRiderDispatch` 的答复为准。骑手下线不清掉它，过期清理也不碰它。
11. **对账两个方向都改**（5.4 只说了去掉多的）：MySQL 说忙而 Redis 里没有的补上（NX），Redis 说忙而 MySQL 说闲、并且占上超过 10 秒的去掉（脚本里再看一眼分数，刚占上的不删）。补的那个方向有一个空子：读完 MySQL 之后骑手被释放了，他会多“忙”十几秒，下一轮改回来。
12. **占用冲突时不往 `rider:busy` 里补**：冲突大多是“赢的那个刚提交、还没来得及改 Redis”的那一小段，赢的那个马上会补；这里补的话，候选其实是被停用的骑手时会留下一条错的。
13. **消费者组叫 `location.order-events`**（设计写的是 `location.dispatch`），和别的组的命名一致。
14. **Kafka 在 location 启动时要连得上**，和别的服务一样。这让“附近的门店”“配送范围判断”的启动也依赖 Kafka（运行中 Kafka 不可用不影响它们）。没有做成“Kafka 连不上时只关掉派单”。
15. **中继每个实例各跑一个，不抢锁**：location 手边没有适合放锁的 Redis。两个中继同时发同一行只会多发一次。`DispatchEvent` 多带了 `attempt`，消费者按 `(order_id, attempt, 事件的种类)` 去重。
16. **派单没有自己的降级开关**：它找骑手靠位置索引，`rider_location` 关着时派单留在 `PENDING`，和 Redis 不可用是同一条路。接单、拒绝、送达、查进展只碰 MySQL，开关关着也照常。
17. **`GetDispatch` 不返回坐标**（门店的和收货的都不带），`user_id` 不是下单的人时答 `DISPATCH_NOT_FOUND`。骑手的 `GetRiderDispatch` 带两个坐标。**2026-12-25 改了（10d，[ADR-0086](../adr/0086-user-rider-tracking.md)）：`GetDispatch` 现在给下单的人带门店和收货地址的坐标，状态是 `ACCEPTED` 时再带骑手最新的位置；归属的判断没有变，坐标仍然不进日志、span、指标。**
18. **还没报送达之前不能跳过接单**：`OFFERED` 时调送达答 `DISPATCH_NOT_OFFERED`。
19. **`paid` 的消费者里当场那一次匹配失败不算消息失败**：派单已经建好了，匹配任务会接着做。
20. **5.8 的后两条不变量只在测试里查**（`Store.Violations`，每个用例结束时跑；乱序并发的那个用例运行中不停地跑）。运行时没有任务定期跑它，也没有接进 `recon`；第一条（订单库里已支付的配送订单都有派单）还没做，放在下一项。

验证：`internal/dispatch` 的测试对着真的 MySQL 和 Redis；`cmd/location` 的测试让一条 `paid` 事件经过真的 Kafka 走到送达，并等中继把事件发出去。变异检查做了三个，都被测试抓到：占用去掉 `current_order_id IS NULL`（并发抢同一个骑手的用例和乱序并发的用例失败）、接单去掉轮次（迟到的接单那个用例失败）、超时改派不看状态和时限（四个用例失败）。
