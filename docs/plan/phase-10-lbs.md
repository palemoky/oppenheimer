# 阶段 10：LBS（可选）

**目标**：给订单系统加上“位置”这个维度，练习空间索引、高频位置写入和就近匹配。场景定为同城即时配送：用户找附近的门店下单，订单按距离派给骑手。
**说明**：可选阶段，只到里程碑粒度，动工前再细化。依赖阶段 1 的服务和阶段 3 的压测、指标；和阶段 7、8、9 互相没有依赖，排在哪里都可以。门店和骑手都是灌进去的模拟数据，不做门店管理、骑手端、路径规划和真实地图（见 `GOALS.md` 的非目标）：距离先用球面直线距离，要不要接路网在动工时定。

**为什么是同城配送而不是打车**（2026-11-18，主人问过）：两者共有“移动对象的位置上报”和“就近派单”，这两块做哪个都一样。区别在其余的部分：

- 同城配送接在现有的系统上：门店、库存、下单、支付都已经有了，只是在下单链路上加位置。打车没有门店和库存，“订单”是一段行程，等于另起一套系统，阶段 1 的东西基本用不上。
- 同城配送多出“附近的门店”（静止的点、读多写少）和“配送范围”（点在多边形内）这两类空间问题，打车只有移动的点。空间索引的几种做法在配送场景里能比得更全。
- 打车独有的是按轨迹计费、动态调价（供需比）、行程中的实时位置共享和预估到达时间。这些更偏业务和算法，其中预估到达时间和调价离不开路网和真实数据，在这个项目里做不出有说服力的结果。

打车特有的考点（司机和乘客的双向匹配、调价）记在下面的面试考点里，只要求讲得清，不实现。

## 候选方向（动工时选定，前三个是主线）

- **附近的门店（读多写少）**：按“坐标加半径”或“坐标加配送范围”查门店。对比几种空间索引：GeoHash 前缀（MySQL 普通索引就能做）、Redis GEO（有序集合加 GeoHash）、MySQL 的空间索引（R 树）、Google S2 或 Uber H3 的格子编号。重点弄清 GeoHash 的边界问题（相邻的两个点前缀可以完全不同，要查周围 8 个格子）和格子大小怎样选。
- **配送范围的判断**：门店的配送范围是多边形，下单时判断收货地址在不在范围里（点在多边形内），放进下单链路要守住现有的延迟预算。范围变更后缓存怎样失效。
- **骑手位置上报（写多）**：每个骑手几秒上报一次，是这个阶段的高并发部分。位置只保留最新值还是留轨迹、上报走 HTTP 还是长连接、要不要先进 Kafka 再落到索引、过期的位置怎样清掉（骑手下线后不能再被派单）。
- **派单**：订单付款后在附近的骑手里选一个。从“最近的空闲骑手”做起，再看批量匹配（攒一小段时间的订单和骑手一起分配）。**一个骑手不能同时被派两单，这是和库存扣减同一类的一致性问题**，按 `AGENTS.md` 由 Fable 编写或评审；派单的状态并进订单状态机还是单独成表，写 ADR。
- **地理围栏**：骑手进入门店或收货地址的范围时触发事件（到店、送达），流式地判断“进入”和“离开”。
- **按地理位置分片**：位置数据按城市或格子分片，热点区域（商圈）的倾斜怎样处理；和 1c 按用户分片的订单库怎样配合。

## 任务

2026-11-30 拆成两段（原因见 [计划变更记录](../progress/plan-changes.md)）：10a 不碰现有的服务、不上集群，和 4b 并行；10b 等 4b 的带负载实验做完。10a 的规格在 [设计 10a](../design/10a-lbs.md)。

### 10a：独立部分（分支 `phase-10a`，在 MacBook 上开发）

- [x] 设计文档和 ADR 经主人确认（[设计 10a](../design/10a-lbs.md)、[ADR-0046](../adr/0046-spatial-index.md)；2026-11-30 主人确认，第 9 节的六件事都按建议）
- [x] proto、`services/location` 的骨架、迁移、`go.work`；门店、配送范围、骑手的模拟数据生成器（位置分布要有商圈式的聚集，均匀分布测不出热点）（2026-11-30；自己写的 GeoHash 也在这一步做了，因为灌数据要算 `geohash` 列）
- [x] 附近的门店：全表扫描和 GeoHash 前缀，对拍测试；再加 MySQL 空间索引、H3、Redis GEO 三种对比实现和基准（2026-11-30；三种对比实现和基准由 Opus 子 Agent 写，主会话读过代码、复跑了对拍和 3 公里、10 公里两档基准）
- [x] 配送范围判断：点在多边形内，进程内缓存和按版本的增量刷新（2026-11-30；实测 10 万个范围占 23 MB，一次判断 48 纳秒）
- [x] 骑手位置上报的写入链路、位置索引、过期清理，`NearbyRiders`（2026-11-30）
- [x] 指标和链路按现有规范接入（坐标、门店号、骑手号不进指标标签）（2026-11-30；有测试核对每个指标的标签名）
- [x] 基准的数字填进 ADR-0046，面试考点补进本文件，写清 10b 要接的点（2026-11-30；**ADR 里“重新评估”的第二条被触发，有一条建议等主人定**）

### 10b：接入和上集群

2026-12-03 动工（主人：阶段 6 在等基线，继续推进阶段 10），细化成下面几步。规格在 [设计 10b](../design/10b-lbs.md)，派单的状态和骑手的占用见 [ADR-0064](../adr/0064-dispatch-state-and-rider-occupancy.md)。分支 `phase-10b`，断点在本文件最后的“10b 断点”。

- [x] 准备：`pkg/errx` 登记 `RIDER_LOCATION_UNAVAILABLE`（降级）、`STORE_NOT_FOUND`、`CITY_NOT_FOUND`；`pkg/otelx` 加 `SetStore`、`SetRider`；location 改用它们（2026-12-03）
- [x] 设计文档 10b 和 ADR-0064 经主人确认（2026-12-03，设计第 9 节的八条都按建议）
- [x] gateway 的只读路由：附近的门店、能不能送（OpenAPI 先行；`LOCATION_ADDR` 可选）；本机 `make run` 带上 location（2026-12-03；Opus 子 Agent 写，主会话读过 diff、复跑了 gateway 的 lint 和测试。**整套 `make run` 没有起来验过**，只把 location 和 gateway 两个进程直连起来 `curl` 过）
- [x] 下单带配送信息：proto、`order_delivery` 表、受理时校验配送范围、降级开关 `delivery_check`、落库时核对门店和商家、`paid` 事件带上配送信息、gateway 的下单请求体（2026-12-03，主会话写；和设计不一样的 12 处在设计 10b 第 11 节。`make lint test` 全仓库通过，`make envoy-validate` 通过；**`make e2e` 和扩容脚本的改动没有跑过**）
- [x] 派单：proto、表、占用和状态转换、贪心匹配、超时改派、`rider:busy`、对账，全流程幂等（2026-12-03，主会话写；和设计不一样的 20 处在设计 10b 第 11 节，做了三个变异检查。`make lint test` 全仓库通过。**订单库那一侧的核对（已支付的配送订单都有派单）还没接进 `recon`，并进下一项**）
- [x] gateway 的骑手路由和查配送状态（2026-12-03；Opus 子 Agent 写，主会话读过 handler、身份头和限流的改动，复跑了 gateway 的 lint 和测试。它指出的设计问题记在“10b 断点”，**有两条等主人定**）
- [x] 端到端测试：e2e 的环境起 location、灌一小份门店和骑手，五个配送的用例（2026-12-03；Sonnet 子 Agent 写，主会话读过脚本的改动、复跑 `make e2e` 全过。这也是整套服务第一次在本机一起跑通带配送的链路）
- [x] `recon` 核对“已支付的配送订单都有派单”（2026-12-03，主会话写；新的一对 `dispatch`，不在默认的几对里；只在本机验过，集群上和 10b 一起验）
- [x] 模拟骑手的压测脚本（2026-12-03，主人同意走 gateway 加 `X-Forwarded-For` 的做法；Sonnet 子 Agent 写，主会话核对了结果文件和库里的数、复跑了 location 的 lint 和测试。本机 2000 名骑手、每秒 5 单跑通；**5 万名骑手的规模和集群上都没跑过**）
- [x] 上集群（2026-12-20 10:09 到 10:18 UTC，主人同意后做的，结果在本项最后一个子项）：chart 的 values、边车的出站路由和时限、`redis-geo`；先核对两个工作节点的余量（等第 7 条；在 Mac mini 上做，上之前先问主人）。**`/api/v1/rider/` 的路由不暴露到公网入口**（骑手身份是直接信任的请求头，见设计 10b 第 3 节）；`recon -pairs dispatch` 在集群上跑一遍（要给 recon 配 `LOCATION_DSN`）
  - **2026-12-20 登记（动集群之前写的）。** 分支 `worktree-phase-10b-cluster`（工作树 `.claude/worktrees/phase-10b-cluster`），没有提交。
  - **余量**（12-20 10:00 UTC 只读看的，按 ADR-0061 的算法；业务服务只能调度到两个工作节点）：

    | 节点 | CPU requests | 内存 requests | 还空着 |
    |---|---|---|---|
    | `k3s-agent-1` | 5125m / 7500m | 11840Mi / 13254Mi（89%） | 2375m、1414Mi |
    | `k3s-agent-2` | 5075m / 7500m | 11696Mi / 12246Mi（95%） | 2425m、550Mi |
    | `k3s-server` | 2055m / 3500m | 7324Mi / 11748Mi（62%） | 1445m、4424Mi |

    - 六个服务（加了 coupon）各一个替身现在是 2230m、800Mi。**“关掉 `k3s-agent-1`、替身全放到 `k3s-agent-2`”在内存上现在就已经放不下**（空 550Mi，要 800Mi）：ADR-0061 验证时 `k3s-agent-2` 是 91%，之后多了 coupon（128Mi）和别的约 420Mi（没有查是谁，`strimzi-cluster-operator` 的 384Mi 现在在这个节点上）。这是上 location 之前就有的，不是它带来的。
    - location 一个 Pod 是 150m、192Mi（服务 100m、128Mi，边车 50m、64Mi）。两个副本各落一个节点之后，两个方向的 CPU 都超一点（放到 `agent-1` 是 7655m，放到 `agent-2` 是 7605m，上限 7500m）；只上一个副本时是 7505m 和 7455m。
    - 放不下的后果：gateway、order、inventory 的优先级是 100，先调度；剩下优先级 0 的（payment、orderindex、coupon、location）里有一个替身 Pending，那个服务在节点回来之前只有一个副本，不是不可用。
    - `redis-geo`（100m、128Mi）清单里写的是优先放 `k3s-server`，不占工作节点的余量。
  - **写好的清单**（都入库）：`deploy/cluster/services/location.yaml`（两个副本；资源是拟的）；`deploy/cluster/mesh/location.yaml`（gateway 到 location 3 秒、order 到 location 0.2 秒、都不重试，并发上限和摘除照 coupon 的）；`mesh/security/policies.yaml` 加 `location-callers`（只放行 gateway 和 order）；`mysql-main.yaml` 的 `databases` 加 `location_db`；`deploy/cluster/redis/redis-geo.yaml`（单实例的 Deployment 加 Service，不持久化、`noeviction`、64mb）和 `middleware.sh redis-geo`；gateway 和 order 的 values 加 `LOCATION_ADDR`；`redis-exporter` 多一个抓取目标；`business.yaml` 的 `ServiceMetricsMissing`、`ConsumerNotConsuming` 两份清单加了 location；`recon-hourly` 多一对 `dispatch` 和 `LOCATION_DSN`（不放 `recon-daily`：全量跑时已归档的配送订单会报成“只在右”）；`services.sh`、`images.sh`、`degrade.sh`、`e2e-lib.sh` 的服务清单。
  - **骑手的路由不对外**：chart 加了 `route.blockedPrefixes`，gateway 的 values 里是 `/api/v1/rider/`，入口对它直接答 404（Envoy Gateway 的 `HTTPRouteFilter`，集群上有这个 CRD）。e2e 那一套清空了（配送的用例经入口调骑手的路由）。**压测要经入口打骑手的路由时也得清空**，那是压测那一项动工时要定的。
  - **验证过的**：`make rules-test`；gateway 的 `TestHopTimeoutMatchesMesh`（多了 location）、order 新加的 `TestLocationHopTimeoutMatchesMesh`；两个模块的 lint；`make envoy-validate`；`helm template` 渲染 location 和 gateway；网格规则、访问控制、`redis-geo`、带 404 规则的 `HTTPRoute` 对集群做了服务端 dry-run，都被接受。**没有验证的**：Envoy Gateway 对“只有过滤器、没有后端”的规则实际生成的配置（dry-run 只过了 CRD 的校验），上线后用一个骑手的路径实测。
  - **拟的步骤**（主人同意后做；每一步之前 `render` 和 `helm get manifest` 比过再动）：
    1. 只构建 location 的镜像（`GO_TAGS=faults`，tag 带 `-p4`）。order 和 gateway 不换镜像：集群上的 `27a2035-p4` 已经带着 10b 的代码（12-03 合进 `main` 的），这次只改它们的 values。
    2. `mysql-main` 的 release 升级一次，只为了让建库的 hook 建出 `location_db`（和 coupon 那次一样，先确认 StatefulSet 不会滚动）。
    3. `middleware.sh redis-geo`。
    4. `IMAGE_TAG=<新 tag> services.sh deploy location`（带着网格规则和访问控制）：迁移 `00001`、`00002`，建 topic `dispatch.events`，消费组 `location.order-events` 开始消费。
    5. `IMAGE_TAG=27a2035-p4 services.sh deploy order`，再 `deploy gateway`（多 `LOCATION_ADDR`，gateway 的 `HTTPRoute` 多一条 404 的规则）。
    6. 下发告警规则和 `redis-exporter`。
    7. 冒烟：用镜像里的 `/app/location-e2e-seed` 往 `location_db` 灌 8 家门店和 16 名骑手（一次性的 Pod）；经入口查附近的门店、能不能送；经入口调骑手的路径应答 404；从操作端 `port-forward` 到 gateway 走一遍上报、下配送订单、付款、接单、送达；`recon -pairs dispatch` 手工跑一次。探针这期间不应该有失败（不带配送的订单行为不变）。
    8. `services.sh recon-cron`（`recon-hourly` 带上 `dispatch`）。
  - **回退**：gateway 和 order 的 values 删掉 `LOCATION_ADDR` 再部署（门店和骑手的路由答 503 `FEATURE_DISABLED`，带配送的订单照常受理、记没校验）；`recon-hourly` 去掉 `dispatch`；location 的 release 和 `redis-geo` 可以留着也可以删，`location_db` 留着无害。
  - **没有做的**：集群上的 e2e 带 location（`scripts/cluster/e2e.sh` 要在起服务之前灌 `e2e_location_db`，只建了库名和 values）；设计 10b 第 7 节说的“上集群之后跑一轮现有的稳态压测和基线对延迟”要发压，和另一个会话错开，单独问主人；收货坐标会不会进入口和网格的访问日志（第一段留下的）上线后看。
  - **结果（2026-12-20 10:09 到 10:18 UTC，主人同意：两个副本、`redis-geo` 放 `k3s-server`，按拟的八步）**：
    - 镜像 `location:4452d97-p4`（工作树里有未提交的改动，tag 是手工指定的：location、`pkg`、`api` 的代码和 `4452d97` 一样）。order、gateway 仍是 `27a2035-p4`，只多了 `LOCATION_ADDR`。
    - `mysql-main` 升级到 revision 39：渲染结果只有备份的库清单和建库的 hook 变了，两个 Pod 没有重启；`location_db` 和 `app` 的授权主从都在。`redis-geo` 在 `k3s-server` 上。location 两个副本各在一个工作节点，迁移到 `00002`，topic `dispatch.events` 和它的死信建好了。
    - **消费组 `location.order-events` 是从最早的位点开始的**：上线时积压约 330 万条（`order.events` 保留 24 小时），五分钟之内追平，都是不带配送的订单、不产生派单。没有告警。
    - 入口的 `HTTPRoute` 被接受（`Accepted`、`ResolvedRefs` 都是 True）；经入口调 `/api/v1/rider/dispatch`、`/api/v1/rider` 答 404，`/api/v1/riders` 不受这条规则影响。
    - **gateway 滚动之后，从操作端经入口的请求有约 40 秒到 1 分半答 503 `no healthy upstream`**（10:13:53 到 10:14:29 UTC 入口记了 12 条 `UH`，全是我手工发的；之后恢复）。记这些的是 `k3s-agent-2` 上的那个入口 Envoy；探针这期间每分钟 60 次全部成功，另一个 Envoy 一条都没记。像是 chart 注释里写过的那件事（没有流量的 Envoy 每 60 秒才探一次上游，gateway 的 Pod 换了之后它要等下一次探测），**没有证实，也没有排除是新加的 404 规则让入口重建了上游**。压测之前不要刚滚动完 gateway 就发压；要查的话不改路由、只滚动一次 gateway 对照。
    - 冒烟：用一次性的 Pod 跑 `/app/location-e2e-seed`（8 家门店、8 个范围、16 名骑手，城市 1），SKU 14326 给了商家 770000。经入口：附近的门店查到 880000，范围内可送、范围外不可送。经 `port-forward`：用户 88000004 下配送订单 `922432459793891332`、付款，派单 `pending`；骑手上报后派给 660000，接单（重复接单也是 204）、送达，用户查到 `delivered`，库里没有骑手还被占着。
    - **城市的列表只在启动时读**：数据是 location 起来之后灌的，骑手上报先答了 404 `CITY_NOT_FOUND`，`rollout restart` 之后才通。压测灌数据之后也要重启一次 location（“10b 要接的点”里记过这条限制）。
    - `recon -pairs dispatch -since=1h -settle=1m`（从 `recon-hourly` 起的一次性 Job，跑完删了）：两边各 1 行，差异 0。`recon-hourly` 换成带 `dispatch` 的了，第一次定时跑是 11:07 UTC：成功，七对的差异都是 0，`dispatch` 两边各 1 行（窗口 09:07 到 10:37 UTC）。
    - 告警规则和 exporter 下发了（`monitoring.sh exporters` 把 `mysqld-exporter` 也重新 apply 了一遍，没有看它有没有重启）；`redis_up{cluster="redis-geo"}` 是 1，location 的指标在报。上线前后在响的都只有 Watchdog。
    - 上线后的 requests：`k3s-agent-1` CPU 5275m（70%）、内存 12032Mi（90%）；`k3s-agent-2` 5225m（69%）、11888Mi（**97%**）；`k3s-server` 2155m、7452Mi（63%）。
    - **没有做的**：和基线对延迟的那一轮稳态压测（要发压，等主人定）；收货坐标会不会进入口和网格的访问日志；集群上的 e2e。
  - **上线后和基线对延迟（2026-12-20 登记，主人当天同意发压）**：`make chaos-steady` 的那条稳态（k6 `mixed`，570 请求/秒，不带配送），跑 25 分钟，SKU 14327 到 14346（各 2 万件）。对照是 12-19 留出集期间同一条稳态在 Prometheus 里的数（gateway 各路由 5 分钟窗口的 p50、p99，取各窗口的中位数，故障注入的窗口占少数）。本机 compose 不停（另一个会话共用），所以这不是正式的一轮，只看“不带配送的订单延迟有没有变”。
    - **结果（10:33:31 到 10:58:37 UTC，855001 个请求，570.0 请求/秒，没有丢迭代）：延迟和基线持平，不带配送的订单没有变慢。** gateway 自己量的各路由延迟（毫秒；本次取 10:38 到 10:58，基线取 12-19 01:00 到 04:30 UTC，都是各 5 分钟窗口的中位数）：

      | 路由 | 基线 p50 / p99 | 本次 p50 / p99 |
      |---|---|---|
      | `POST /orders` | 6.9 / 32.6 | 6.8 / 31.3 |
      | `POST /orders/:id/pay` | 76.3 / 198.2 | 64.1 / 197.3 |
      | `POST /orders/:id/cancel` | 92.2 / 197.6 | 87.1 / 197.6 |
      | `GET /orders/:id` | 5.6 / 18.1 | 5.5 / 17.4 |
      | `GET /orders` | 4.0 / 19.0 | 4.0 / 19.4 |
      | `GET /skus/:id/stock` | 3.2 / 14.0 | 3.1 / 10.0 |
      | `GET /merchants/:id/orders` | 3.5 / 11.8 | 3.5 / 10.0 |

      支付和取消的 p99 贴着 200 毫秒是直方图的桶边界，看不出差别。k6 这一侧下单 p99 24.5 毫秒，两条阈值都过。
    - 探针 28 分钟里 1680 次全部成功；压测前后在响的告警都只有 Watchdog。
    - **10 个 503，都在下单上**：10:37:12 到 10:37:15 UTC 有 9 个 `ORDER_SHARD_UNAVAILABLE`，10:45:32 有 1 个 `STOCK_GATE_UNAVAILABLE`，占全部请求的 0.001%。那几秒 order 的日志里没有告警级别的条目，熔断器没有状态转换。**没有查出原因**；基线那 3 个半小时里这两个码也有（14810 和 23 次），但那段时间有故障注入，不能当作平时就有的证据。
    - 约 3 成请求是 429，是 gateway 按地址的限流，和基线一样（PROGRESS 里记的常态）。
    - **第一次起压只跑了 40 秒就被误停**（10:32:32 UTC 起；等它结束的脚本读错了 pid 文件名，立刻返回，接着执行的 `chaos-steady.sh stop` 把它停了）。重起时用的是同一批 SKU，那 40 秒受理了约 1700 单。pid 文件是 `tmp/chaos-steady/k6.pid`。
    - SKU 14327 到 14346 用掉了，**下次从 14347 起**。
    - **同一天把 `strimzi-cluster-operator` 挪到了 `k3s-server`**（主人同意；`middleware.sh` 里给 chart 加了“优先放控制面节点”的 affinity，只升级了 operator 的 release 到 revision 5，三个 broker 没有重启，`Kafka` 是 Ready）。`k3s-agent-2` 的内存 requests 从 97% 到 93%（空约 740Mi）。六个服务加 location 各一个替身要约 990Mi，`k3s-agent-1` 不在时仍然差约 250Mi。
- [x] 压测（2026-12-20 做完，三轮加两个故障实验；可选的 gRPC 直打对照没有做）：附近查询的读压测、位置上报的写压测、高峰期派单（量占用冲突率和平均派单距离，作为批量匹配的基线）；故障实验：位置索引所在的 Redis 不可用、派单进行中杀掉服务（先在本文件登记）
  - **细化（2026-12-20，主人说了“继续细化压测”；下面每一轮发压和每个故障实验动之前各自登记、各自问主人）。**
  - **先说清楚的三个约束**（都是读代码和现有数据得出的，带“没有实测”的要在准备阶段验）：
    1. **5 万名骑手、每秒 1 万次上报在这套集群上经 gateway 打不到。** 混合读写的拐点是 1907 请求/秒（3b），那时 gateway 每个 Pod 0.75 核加边车 0.28 核、入口 Envoy 0.73 核，gateway 的副本上限是 2；1 万次/秒要的 CPU 是两个工作节点全部的量级。所以写压测改成**按骑手数走阶梯找拐点**，量出“这套集群经入口能带多少骑手”，5 万作为目标不达标照实写。location 自己的上限（绕过 gateway 直接打 gRPC）作为可选的对照，放在最后。
    2. **假地址要 gateway 多信一个地址才生效。** gateway 从 `X-Forwarded-For` 最右边往左找第一个不受信任的地址（`clientaddr.go`）；集群上只信 Pod 网段，入口 Envoy 把发压机的真实地址追加在最右边，于是所有请求都算成发压机一个地址，脚本写的假地址被忽略。压测那一层 values 把发压机的地址加进 `TRUSTED_PROXIES` 之后，往左一个就是脚本写的假地址，按地址的限流照常按“每个骑手一个地址”工作。**入口是追加而不是覆盖客户端写的头，没有实测**，准备阶段用一个请求验（看 gateway 的限流键或日志）。
    3. **骑手的路由现在在入口上是 404**，压测那一层 values 要清空 `route.blockedPrefixes`，压完恢复。这段时间骑手的路由对局域网是开着的。
  - [x] **准备一：脚本和清单**（2026-12-20，进展和没验证的在本项最后的“准备一的进展”）（不动集群；k6 脚本、values、看板按分工派给 Sonnet，主会话验收）
    - `scripts/cluster/k6.sh` 认 `rider` 和下面新加的 `nearby`：场景名单、透传的变量名单（照 `k6-local.sh`），数据文件随脚本一起同步到发压机。
    - 新场景 `test/k6/nearby.js`（读压测）：`GET /stores/nearby` 和 `GET /stores/{id}/deliverable` 按比例混合；查询点取自数据文件里的门店坐标加抖动（商圈和郊区自然按门店的密度分布），半径按 500 米、3 公里、10 公里的比例取；每个请求带用户号算出的假地址；速率用 `STAGES` 走阶梯。
    - `rider.js` 支持 `ORDER_RATE=0`（只有骑手、没有订单，写压测用；现在 0 会让订单场景的到达率不合法）。
    - 压测那一层 values：`deploy/cluster/services/loadtest-rider/gateway.yaml`（`TRUSTED_PROXIES` 加发压机的地址、清空 `blockedPrefixes`），`services.sh` 加一个开关把它叠上（照 `LOADTEST=1` 的写法）。不用现成的 `LOADTEST=1`：那一层是把按地址的限流整个关掉。
    - 往集群的 `location_db` 灌数据的脚本：从操作端 `port-forward` 到 `mysql-main` 的主库跑 `location-seed`（默认规模：10 万家门店、5 万名骑手，`-merchants 3`，同时 `-k6-out` 写出 k6 的数据文件，保证骑手号和门店号对得上），灌完 `rollout restart` location（城市列表只在启动时读）。冒烟留下的 8 家门店和 16 名骑手不删（`location-seed` 不删多出来的行，那几名骑手不上报就不会被派单）。
    - 一块 location 的看板：上报速率和结果、三个骑手接口的降级次数、`redis-geo` 的命令耗时和内存、派单各个转换的速率、占用冲突、一轮匹配试了几个候选、派单距离、付款到接单的时长、`PENDING` 和 `OFFERED` 的在途数、消费组 `location.order-events` 的积压。
    - 跑完核对用的两条 SQL 做成脚本：没有骑手同时占着两单、每个 `current_order_id` 都对得上一条进行中的派单（`Store.Violations` 现在只在测试里跑）。
  - [x] **准备二：集群上的一次性动作**（动集群，先问）：灌数据并重启 location；备 30 个新 SKU（14347 到 14376，商家 1、2、3 各 10 个，各 5 万件；不用探针的 3001：所有配送订单压在一个 SKU 的一行上，量到的会是那一行的争用）；用压测那一层重新部署 gateway，验第 2 条约束；2000 名骑手、每秒 5 单跑 2 分钟的冒烟（本机 12-03 跑过的规模）。
    - **登记（2026-12-20 11:56 UTC，主人 12-20 说了等阶段 8 本机的测试跑完再跑；那边的 `make test` 11:55 UTC 结束，本机没有测试进程）**：按次序做：灌数据并重启 location、备 SKU 14347 到 14376、下发看板、`LOADTEST_RIDER=1` 重新部署 gateway 并验假地址、`make down`、冒烟；冒烟正常就接着跑第 1 到 3 轮。全部结束后不带 `LOADTEST_RIDER` 重新部署 gateway、`make up` 恢复本机的依赖（停之前是整套 `make up` 起着的）。
    - **做到哪（12:03 UTC）**：
      - 灌数据：`scripts/cluster/location.sh seed` 跑通，库里 100008 家门店、100008 个配送范围、50016 名骑手（多的 8 和 16 是上线冒烟留下的）；location 重启后四个 Pod 报的 `location_zones_loaded` 都是 100008，占内存约 52Mi。数据文件 `tmp/k6data/rider-cluster.json`（5 万名骑手、5000 家门店、商家 1/2/3）。
      - SKU 14347 到 14376 备好：商家 1、2、3 各 10 个，各 5 万件。看板已下发（还没在 Grafana 里看过）。
      - gateway 用 `LOADTEST_RIDER=1` 重新部署（11:57:26 UTC，镜像没变，和线上的清单只差 `TRUSTED_PROXIES` 和那条 404 规则）。**滚动后入口又答了 41 秒 503**（11:57:26 到 11:58:07，每 2 秒一次的探测 21 次全是 503，之后全是 200），和上线那次一样：这次是有请求在持续打的，所以“没有流量的 Envoy 探得慢”这个推断不成立，原因还是没查。
      - 假地址生效：带 `X-Forwarded-For: 203.0.113.77` 经入口发的请求，gateway 的 span 上 `client.address` 记的就是 `203.0.113.77`（Tempo 里查的 trace `00720a4c…`）。也就是入口的 Envoy 是把发压机的地址**追加**在右边的，约束 2 里没实测的那一点成立。骑手的路由经入口通了（`GET /api/v1/rider/dispatch` 答 200）。
      - **主会话的失误**：12:01 UTC 把“查本机有没有测试进程”和 `make down` 写在了同一条命令里，而阶段 8 那边两分钟前刚起了 `make test-faults`，它的依赖被停掉了。12:02:48 UTC `make up` 恢复，那边重新起了一遍。之后查进程和停依赖分成两步，并且要连续 90 秒没有测试、lint、构建的进程才往下走。
      - **现在的状态**：集群上 gateway 是压测那一层（骑手的路由对局域网开着）；本机依赖是起着的；冒烟和三轮都还没跑，在等阶段 8 那边的 `test-faults` 结束。
    - **冒烟（12:05:02 到 12:08:00 UTC，`p10-smoke-1205`，本机依赖 12:04 UTC 已 `make down`）**：2000 名骑手每 5 秒上报、每秒 5 单、2 分钟。77496 个请求，失败 0，429 为 0（假地址对每个骑手生效），没有丢迭代。上报 400.0/s，p99 7.8ms；取单 p99 8.7ms；下单 p99 19.2ms。600 单全部落库、付款、被接，送达 599（最后一单结束时还在 ACCEPTED，占着一名骑手，留着）。付款到接单中位数 3.5 秒、p95 20 秒。`location.sh check`：不变量成立。
    - **登记：第 1 轮（12:09 UTC 起，约 16 分钟）**：`STAGES=250:3m,500:3m,1000:3m,1500:3m,2000:3m scripts/cluster/k6.sh nearby`，其余用默认值。
    - **第 1 轮的结果（12:08:19 到 12:23:21 UTC，`tmp/k6/p10-nearby-1208`）：到 2000 rps 没有出现拐点。**
      - `ramping-arrival-rate` 在两档之间是线性爬的，不是台阶：这一轮实际是 15 分钟里从 0 匀速爬到 2000 rps（平均 875/s），没有哪一档稳住过 3 分钟。要某个速率下的稳态数字得另跑恒定速率的。
      - 787491 个请求，失败 0，429 为 0，没有丢迭代，`vus_max` 1000。
      - 客户端量的：附近的门店 p50 7.9ms、p99 29.2ms、最大 175ms；三档半径几乎一样（p99 27.4 / 31.6 / 31.4ms），因为返回的条数被 `limit=20` 截住了（平均 18.8 条，没有一次是 0 条）。配送范围 p50 4.3ms、p99 17.2ms，`deliverable=true` 是 100%（300 米的抖动都在配送范围里）。
      - 最后一分钟（约 1880 rps）gateway 自己量的 p99：附近的门店 46ms，配送范围 20ms。
      - CPU（最后一分钟）：location 两个 Pod 的业务容器 1.56 核和 1.13 核（申请的是 100m，没有上限所以没有被限流），边车 0.43 和 0.35 核；gateway 两个 Pod 各约 0.9 核，边车各约 0.4 核。也就是每 1000 rps 的附近查询 location 要约 1.4 核：**申请的 100m 和实际用量差了一个数量级**，调度器按申请算余量，高峰时这 2.7 核是从节点上别的服务那里抢的。
      - gateway 的自动扩缩已经到上限 2 个副本（指标是目标的 185%），没法再扩。告警只有 Watchdog。
      - 汇总里“半径 500m（0 次）”的次数是 0 而耗时有值：脚本取次数用的键不对（耗时的子指标没有 count），是显示的问题，待改。
    - **登记：第 2 轮（12:26 UTC 起，约 17 分钟）**：`ORDER_RATE=0 DURATION=3m`，`RIDERS` 依次 2500、5000、10000、15000、20000（每 5 秒上报一次，即 500 到 4000 rps），五次独立的运行；某一次失败比例超过 5% 或丢迭代就不再往上。
    - **第 2 轮的结果（12:24:04 到 12:40:39 UTC，`tmp/k6/p10-riders-<骑手数>-*`）：到 2 万名骑手（4000 次上报/秒）没有出现硬的拐点，延迟从 1 万名起开始弯。** 五次都是恒定速率各 3 分钟，没有丢迭代，429 都是 0，上报被接受的比例都是 100%。

      | 骑手数 | 上报/秒 | p50 | p95 | p99 | 最大 | 失败 |
      |---|---|---|---|---|---|---|
      | 2500 | 500 | 3.5ms | 5.4ms | 6.9ms | 16ms | 0 |
      | 5000 | 1000 | 3.6ms | 6.0ms | 7.8ms | 19ms | 0 |
      | 10000 | 2000 | 4.7ms | 8.8ms | 11.9ms | 29ms | 0 |
      | 15000 | 3000 | 6.3ms | 13.7ms | 19.7ms | 58ms | 0 |
      | 20000 | 4000 | 9.7ms | 25.7ms | 41.9ms | 135ms | 72（0.010%） |

      - 2 万名那一档最后两分钟的 CPU：gateway 两个 Pod 的业务容器 1.45 和 1.33 核、边车各约 0.6 核；location 0.98 和 0.70 核、边车 0.81 和 0.53 核；redis-geo 0.30 核（每秒约 2.4 万条命令，即每次上报 6 条；内存 2MB）。**先吃紧的是 gateway**（每 1000 次上报约 0.7 核，加边车 0.3 核），location 自己约 0.4 核；redis-geo 是单线程的，按这个比例一个核大约到 1.3 万次上报/秒（外推，没有实测）。
      - 72 个失败都是 gateway 答的 503（k6 记成 `UNAVAILABLE`），集中在 12:39:30 到 12:39:45 这十几秒，两个 gateway 的 Pod 都有。location 的 gRPC 服务端没有记到非 OK 的应答，`location_rider_degraded_total` 没有增加，网格的指标里也没查到带应答标志的请求；gateway 的日志已经被冲掉了。**原因没有查出来。**
      - `ORDER_RATE=0` 时汇总里“取单耗时”那一行显示的是 0（没有样本），是显示的问题，待改。
    - **登记：第 3 轮（12:45 UTC 起，约 27 分钟）**：`RIDERS=12000`（第 2 轮没有找到拐点，取测过的最高一档的六成），`ORDER_RATE` 依次 5、10、20、40，`DURATION=5m`，SKU 14347 到 14376，四次独立的运行；某一次失败比例超过 5% 或丢迭代就不再往上。每次之后跑 `location.sh check`。
    - **第 3 轮的结果（12:42:08 到 13:07:32 UTC，`tmp/k6/p10-peak-<单数>-*`）：1.2 万名骑手（2400 次上报/秒）下，每秒 20 单正常，每秒 40 单垮了。** 每次 5 分钟订单加收尾，每次之后不变量都成立。

      | 订单/秒 | 下单 | 被接 | 送达 | 付款到接单 p50 / p95 | 失败比例 | 备注 |
      |---|---|---|---|---|---|---|
      | 5 | 1501 | 1501 | 1501 | 3.6s / 17.3s | 0 | |
      | 10 | 3001 | 3001 | 3000 | 3.6s / 17.4s | 0 | |
      | 20 | 6001 | 6001 | 6001 | 4.8s / 19.1s | 0.007% | 60 个 503、1 个 5xx |
      | 40 | 11630 | 5949 | 5014 | 32s / 56s | 20.2% | 丢了 371 个迭代；抽样跟踪的 2129 单里 1863 单到 60 秒还没人接 |

      每秒 40 单时发生了什么（按指标还原的，因果链里标了“推断”的没有证实）：
      1. **派单的建立跟不上**：订单每秒 40 个，`dispatch_transitions_total{transition="created"}` 一直只有每秒 13 到 14 个，消费组 `location.order-events` 的积压每分钟涨约 3000 条，5 分钟涨到 1.4 万。骑手的流量一停，建立的速率马上到了每秒 35 到 55 个。推断：消费是每个分区串行的（4 个分区），而接单、拒单、送达这几个写库的方法 p99 在每秒 20 单时就有 330 到 400 毫秒；一条消息的事务要是也在 300 毫秒上下，4 个分区正好是每秒 13 条。写库为什么这么慢没有查。
      2. **轮询把并发上限占满**：订单付了款而派单还没建，跟踪配送进展的轮询一直拿到 404（6 分钟 16.8 万次），`GetDispatch` 到了每秒 520 次。
      3. **gateway 到 location 的并发上限溢出**：这一跳的上限是 128 个并发请求（`deploy/cluster/mesh/location.yaml`），所有方法共用。6 分钟里溢出 24.4 万次（应答标志 `UO`），gateway 答 503：骑手上报 17.7 万次、查配送进展 5.8 万次、取单 4000 次、接单和送达各约 760 次。告警 `MeshConcurrencyLimitOverflow` 响了。到达 location 的上报 p99 从 15 毫秒涨到 71 毫秒。
      4. 没有数据不一致：没有重复派单，占用冲突 6 分钟只有 4 次，三条不变量成立。location、gateway、redis-geo 都没有重启。
      也就是**这一轮量到的上限不是找骑手，而是“订单事件到建立派单”这一段的吞吐（约每秒 13 单），以及一个读接口的轮询能把写接口挤掉**（并发上限没有按方法分）。这两条都值得改，改之前先问主人。
    - **收尾（13:08 到 13:14 UTC）**：gateway 不带 `LOADTEST_RIDER` 重新部署（13:08:48 UTC），`TRUSTED_PROXIES` 回到 `10.42.0.0/16`，经入口调骑手的路由又是 404；本机 `make up` 恢复。积压 13:11 UTC 追平。告警剩 Watchdog 和 3 条 `OtelCollectorRefusing`（`otel-gateway-agent` 拒收过 span、指标点、日志；规则的窗口是 10 分钟，要等它过去）。**也就是每秒 40 单那一次有一部分遥测被丢了，上面从 Prometheus 读的次数可能偏小**；k6 那一侧的数字不受影响。
    - **留在库里的**：`location_db` 里 936 条 ACCEPTED 的派单和它们占着的 936 名骑手（骑手下线了，不会有人送达）；没人可派的 PENDING 在自己转成 FAILED（13:14 UTC 5677 条，13:18 UTC 剩 3460 条）。**再压之前要清**（清库里的数据要先问主人）；订单库里对应的订单是已付款的，没有动。SKU 14347 到 14376 用过了，下次从 14377 起。
    - **清理（2026-12-20 13:30 UTC 前后，主人同意）**：936 条 ACCEPTED 的派单没有直接改库，而是经 gateway（`kubectl port-forward` 到 gateway 的 Pod，绕过入口的 404）以各自骑手的身份调“送达”，936 次都答 204。之后库里 17053 条 DELIVERED、5681 条 FAILED，没有骑手被占，outbox 发完，redis-geo 是空的，不变量成立。
    - **写库为什么慢（2026-12-20 查的，只读指标和配置，没有动集群）**：
      - 慢的是 `COMMIT`，不是语句。每秒 20 单时 location 的 `sql.tx.commit` 平均 81ms、p99 199ms；语句里查询平均 1.8ms，写语句平均 12ms（p99 167ms，没有细查是哪一条，可能是等行锁）。
      - 不是 location 自己的问题：同一时刻 order 的提交 55ms、inventory 82ms、payment 77ms、orderindex 77ms，三套 MySQL 都一样。
      - 提交的耗时跟着**全集群每秒的提交数**涨：

        | 时刻（UTC） | 全集群提交/秒 | location 提交 | order 提交 | agent-2 的盘每次 flush |
        |---|---|---|---|---|
        | 12:06（冒烟，5 单/秒） | 46 | 12ms | 10ms | 2.2ms |
        | 12:45（5 单/秒，1.2 万骑手） | 63 | 33ms | 27ms | 5.6ms |
        | 12:52（10 单/秒） | 110 | 54ms | 41ms | 7.3ms |
        | 12:59（20 单/秒） | 205 | 81ms | 55ms | 8.8ms |
        | 13:05（40 单/秒） | 308 | 117ms | 80ms | 10.2ms |

      - 配置是完全持久的：`sync_binlog=1`、`innodb_flush_log_at_trx_commit=1`、半同步 `AFTER_SYNC`（状态 ON，一个从库）。一次提交要主库刷 redo 和 binlog，再等从库收到并答复。
      - 六个 MySQL 的 Pod（三套各一主一从）全在两个工作节点上，每个节点一块虚拟盘（`local-path`）：agent-2 上是 main 的主库、order-1 的主库、order-0 的从库，agent-1 上是另外三个。每套的主库和从库正好分在两块盘上，所以**每一次提交两块盘都要刷**。
      - agent-2 的盘每秒完成的 flush 一直在 215 到 245 次之间，空闲时和高峰时一样；高峰时每秒累计的 flush 等待时间是 2.1 秒（大于 1，说明 flush 在排队），空闲时 0.1 秒。agent-1 高峰时 1.3 秒。
      - 所以结论是：**提交排在两块共用的虚拟盘的 fsync 后面**，这是集群存储的上限，不是派单的代码慢。没有做的验证：没有把半同步等待和本地刷盘各占多少分开量；写语句 p99 167ms 是不是行锁没有查；agent-2 空闲时那 215 次/秒的 flush 是谁在刷没有查清（按容器的写次数，最多的是 main 的主库和 order-1 的主库）。
      - 对派单的含义：一条订单事件要提交几次（建派单、派给骑手各一次事务），location 的消费没有设 `Concurrency`，每个分区串行、共 4 个分区，提交 80 到 117ms 时算出来就是每秒十几单，和量到的 13 到 14 对得上。单独测派单（别的服务不提交）会比这个数高。
      - **方向①做了（2026-12-20，主人同意；只改了代码，还没有上集群、没有复测）**：`services/location/cmd/location/main.go` 给订单事件的消费者加了 `ORDER_EVENTS_CONCURRENCY`（默认 4，分区内按订单号并行）。为什么安全、上限怎么算写在 `defaultOrderEventsConcurrency` 的注释里；并发找骑手不重复占人已有 `TestConcurrentMatchingNeverDoubleBooksARider` 盖着。本机 `make lint`、`make test` 的 location 模块通过。要验证效果得重新构建镜像、部署 location、再跑一次每秒 40 单，先问主人。
      - **登记：复测（2026-12-20，主人同意）**：构建 `location:0a657dd-p4`（`GO_TAGS=faults`，和现在集群上的一样）并只部署 location；`LOADTEST_RIDER=1` 部署 gateway；备 SKU 14377 到 14406；本机 `make down`；跑一次 `RIDERS=12000 ORDER_RATE=40 DURATION=5m`；之后核对不变量、把没送完的单走完、恢复 gateway、`make up`。回退：`IMAGE_TAG=4452d97-p4` 重新部署 location。
      - **复测的结果（14:20:37 到 14:26:35 UTC，`tmp/k6/p10-peak-40c4-1420`，`location:0a657dd-p4`）：派单的建立跟上了，但整体的失败比例没有降，瓶颈换了地方。**

        | | 改之前（13:01） | 改之后（14:20） |
        |---|---|---|
        | 派单建立 | 13 到 14 条/秒 | 39 条/秒 |
        | 消费积压 | 5 分钟涨到 1.4 万 | 约 300，不涨 |
        | 下单 / 被接 / 送达 | 11630 / 5949 / 5014 | 11936 / 11917 / 11465 |
        | 抽样跟踪里 60 秒没人接 | 1863（共 2129） | 224（共 2251） |
        | 付款到接单 p50 / p95 | 32s / 56s | 7.9s / 32s |
        | 查配送进展拿到 404 | 16.2 万 | 4000 |
        | 失败比例 | 20.2% | 19.6% |
        | gateway 到 location 溢出（UO） | 24.4 万 | 21.8 万 |
        | 骑手上报 p99（k6 量的） | 没记 | 505ms |

        - 剩下的失败还是那 128 个并发溢出：骑手上报 18.2 万次 503，查配送进展 1.6 万，取单 1.1 万，接单和送达各约 2100。
        - 新的瓶颈在 location 的数据库连接池：两个 Pod 都开满了 50 个连接，每秒 63 次等连接；location 的提交平均 127ms（全集群每秒 394 次提交，比改之前的 308 更多，因为派单真的都在走了）。接单、拒单、送达的 p50 是 165ms、p99 500ms；只读库的取单和查配送进展 p99 也到了 100ms；到达 location 的上报 p99 80ms。location 的 CPU 没有满（0.87 和 0.50 核），redis-geo 0.2 核，占用冲突每秒 0.08 次。
        - 推断（没有证实）：每秒 40 单时每单四五次提交、每次 127ms，在途的事务加上等行锁的把 50 个连接占满，读接口排队等连接，延迟一高并发就过 128。也就是这套集群上每秒 40 单带配送的订单，卡的是共用的盘上的提交，并行消费只是把它从“积压”变成了“连接池排队”。
        - 不变量成立。收尾：452 条 ACCEPTED 的单以骑手的身份走完送达；gateway 恢复平常的配置（骑手的路由 404）；本机 `make up`。库里 28970 条 DELIVERED、5681 条 FAILED、19 条 PENDING（会自己转 FAILED），没有骑手被占。location 留在新镜像 `0a657dd-p4` 上。SKU 14377 到 14406 用过了，下次从 14407 起。告警剩 Watchdog 和 3 条 `OtelCollectorRefusing`（这一次压测里采集器又拒收过）。
      - **动手改之前又查了一步，上面“新的瓶颈在连接池”的推断不完整：复测时两个工作节点的 CPU 已经用满了。**（2026-12-20，只读指标）
        - 14:24 UTC 节点的 CPU 忙的比例：agent-2 98%、agent-1 91%、server 78%（iowait 只有 2% 到 4%）。每秒 20 单时是 90%、78%、66%；第 2 轮只有 2 万名骑手上报时是 63%、52%、54%。
        - 同一时刻 gateway 调 location 的耗时，三处量的差得很远：location 进程里 p50 4.5ms、p90 34ms；location 的边车 p50 28ms、p90 152ms；gateway 的边车 p50 36ms、p90 200ms。时间不是花在 location 的代码或数据库上，而是花在进出边车和等 CPU 上。并发上限溢出是这个的后果。
        - 谁在用 CPU（两个工作节点，各 8 核）：gateway 两个 Pod 1.71 和 1.39 核，location 1.41 和 0.81 核，入口的 Envoy 1.14 核，mysql-main 的主库 1.27 核，order 两个各约 0.55 核，Kafka 两个 broker 各约 0.45 核；全集群的边车加起来 2.2 核。agent-1 上容器合计 6.2 核，agent-2 上 7.0 核。**也就是每秒 2400 次骑手上报这条路（入口、gateway、location 和它们的边车）自己就要六个核左右**，再加每秒 40 单的下单、支付、派单，这套集群装不下。
        - 所以主人同意的那两处改动（并发上限按读写分开、建派单和第一次派单合成一个事务）**都没有做**：它们治不了 CPU 不够，按读写分开甚至帮不上骑手上报（它慢是因为等 CPU，不是被读接口挤）。主人同意收口（2026-12-20）：**这套集群在“1.2 万名骑手每 5 秒上报”的配比下，带配送的订单稳定的是每秒 20 单；每秒 40 单是容量上限，不再为它改代码。**那两处改动不做，记在“可以改的方向”里。
        - 下一步（主人同意）：给 gateway 和 location 在骑手上报的负载下各取一次 CPU 剖析，看每 1000 次上报 gateway 约 0.7 核花在哪。两个服务的调试端口在集群上是开着的（`DEBUG_ADDR=127.0.0.1:6060`，`kubectl port-forward` 取）；剖析要有流量才有内容，所以要发一次压，做法先问主人。顺带看到 gateway 和 location 常开着 mutex、block 剖析的采样（`DEBUG_MUTEX_FRACTION=100`、`DEBUG_BLOCK_RATE=1ms`，阶段 4 留下的），它们自己的开销也在这 0.7 核里，剖析时一起看。
        - **登记：取剖析（2026-12-20，主人同意了具体做法）**：`LOADTEST_RIDER=1` 部署 gateway；本机 `make down`；`RIDERS=10000 ORDER_RATE=0 DURATION=3m`；压测进行中从一个 gateway 的 Pod 和一个 location 的 Pod 各取 30 秒 CPU 剖析；之后恢复 gateway、`make up`。
        - **剖析的结果（15:02 到 15:06 UTC，`p10-prof-*`；压测 36 万次请求、2000 次/秒、失败 0、p99 11.9ms；剖析文件在 `tmp/pprof/p10-{gateway,location}-rider-2000rps.cpu`，不入库）**：没有哪一处是大头，CPU 是摊在一条请求要走的三段网络上的。
          - gateway（一个 Pod 约 1000 次/秒，30 秒里采到 22.6 秒，即 0.75 核）：限流那一次 Redis 调用（`limitUserAndRoute`，一次 EVALSHA 到 redis-cache 集群）18.6%；调 location 的 gRPC 14%（其中链路埋点 `otelgrpc` 约 3%）；读请求和写应答约 12%；访问日志（slog）3.8%；span 结束和导出约 5%；调度（`runtime.schedule`）13%；内存分配 8%，GC 约 2%。按系统调用看，写 socket 占 15%、读 4.5%。
          - location（30 秒里采到 16.0 秒，即 0.53 核）：上报的 Redis 脚本（`rider.Index.Report` 的 EVALSHA）29%；每次调用一条的日志 6%；链路埋点和导出约 10%；调度 12%；写 socket 20%。
          - mutex、block 剖析的采样几乎不占（location 上 `blockevent` 0.5%，gateway 上没有进前几百项）：**开头怀疑的“常开的采样很贵”不成立。**
          - 能省的：gateway 上限流的那一次 Redis 往返是最大的单项（约五分之一），骑手上报按骑手限流，可以改成进程内的令牌桶或者对这条路由放宽；location 和 gateway 每个请求各打一条 INFO 日志，高频的上报可以抽样。两项加起来估计省两到三成，不会改变“每秒 40 单装不下”的结论。都没有做。
          - 收尾：gateway 恢复平常的配置（骑手的路由 404），本机 `make up`，这次没有下单所以库里没有新的派单。
      - 可以改的方向（其余三个没有做，要主人定）：①location 的消费设 `Concurrency`（`pkg/kafkax` 已经支持分区内按 key 并行），让多个事务并行提交、吃到组提交；②建派单和第一次派给骑手合成一次事务，少一次提交；③给 `binlog_group_commit_sync_delay` 一个几百微秒的值，换更大的组提交；④存储上把从库或 binlog 挪到另一块盘。①、②是代码上的，③、④影响所有服务。
  - [x] **第 1 轮，读压测（附近的门店）**（2026-12-20 做了，结果在“准备二”这一项下面）：`nearby` 阶梯 250、500、1000、1500、2000 请求/秒，每档 3 分钟。量每档的 p50 和 p99（gateway 和 location 两侧）、错误和 429 的比例、gateway 和 location 的 CPU、`mysql-main` 的 QPS 和 CPU（门店查询读的是它）。拐点的判据沿用 3b 的（p99 或错误率越线的前一档）。产出“附近查询的延迟和吞吐的基线”（验收标准第 4 条的一半）。
  - [x] **第 2 轮，写压测（位置上报）**（2026-12-20 做了，结果在“准备二”这一项下面）：`rider` 带 `ORDER_RATE=0`，骑手数阶梯 2500、5000、10000、15000、20000（每 5 秒一次，即 500 到 4000 次/秒，另有取单的请求），每档 3 分钟。量上报的 p50 和 p99、被接受的比例、丢的迭代、gateway 多出来的那次限流 Redis 调用的耗时（按骑手号限流，12-03 记的顾虑）、`redis-geo` 的 CPU 和命令耗时、gateway 到 location 那一跳有没有顶到并发上限 128（`UO`）。产出“位置上报的延迟和吞吐的基线”和“这套集群经入口带得动多少骑手”。
  - [x] **第 3 轮，高峰期派单**（2026-12-20 做了，结果在“准备二”这一项下面）：骑手数固定在第 2 轮拐点的六成，订单速率阶梯 5、10、20、40 单/秒（上限按“每单占一名骑手约 25 秒、空闲骑手要够”和落库的拐点 125 单/秒定，第 2 轮之后再算），每档 5 分钟。量占用冲突率（`dispatch.offer.conflicts` 比上派出的次数）、派单距离的均值和分位数（`dispatch.offer.distance`）、一轮匹配试了几个候选、付款到接单的时长、匹配任务一轮要多久和 `PENDING` 的在途数会不会涨（12-03 留的：一轮最多 200 条、逐条串行）。跑完：`recon -pairs dispatch`、上面两条不变量、没有骑手还被占着。这是批量匹配的基线，“可选：批量匹配”做不做看这一轮的冲突率和距离。
  - [x] **故障实验一：`redis-geo` 不可用**（2026-12-20 做了，结果在下面“实验一的结果”）（故障注入，做法要主人明确同意）：第 3 轮中间一档的负载下，把 `redis-geo` 的 Pod 删掉（新 Pod 是空的）；另做一次停 2 分钟（副本数改 0 再改回）。预期：骑手的三个接口降级（503 带原因码，不是 `UNAVAILABLE`，location 不被边车摘掉），附近的门店、配送范围、不带配送和带配送的下单都照常；恢复后位置几秒内由上报补回来，`rider:busy` 由对账任务补回来，这期间只是占用冲突变多；始终没有骑手同时占两单。
  - [x] **故障实验二：派单进行中杀掉 location**（2026-12-20 做了，结果在下面“实验二的结果”）（同上，要明确同意）：同样的负载下先杀一个副本，再两个一起杀。预期：已支付的配送订单一单不丢（`paid` 事件由消费组重新投递，派单事件在本地消息表里），杀掉期间 order 受理带配送的订单时问不到、放行并记没校验，恢复后超时的单被改派；`recon -pairs dispatch` 差异 0，不变量成立。
    - **两个实验的具体做法（2026-12-20 拟，主人当天同意了下面的时间表和动作）**：
      - 共同的：`LOADTEST_RIDER=1` 部署 gateway、等入口恢复；确认本机没有测试进程后 `make down`；负载是 `RIDERS=12000 ORDER_RATE=10`（第 3 轮里量过是稳的，节点 CPU 约八成；不用每秒 20 单，是不想让容量不够的现象和故障的现象混在一起），SKU 从 14407 起备 30 个；每个实验一次独立的运行，`DURATION=10m`；每次结束后 `location.sh check`、一次性的 `recon -pairs=dispatch`、把没送完的单以骑手的身份走完、看告警。两个实验都做完再恢复 gateway、`make up`。
      - 实验一（一次运行，两个动作）：第 2 分钟 `kubectl -n redis delete pod <redis-geo 的 Pod>`（Deployment 马上起一个空的）；第 5 分钟 `kubectl -n redis scale deploy/redis-geo --replicas=0`，第 7 分钟改回 1；之后再跑 3 分钟看恢复。回退：副本数改回 1。
      - 实验二（一次运行，两个动作）：第 2 分钟 `kubectl -n oppenheimer delete pod <location 的一个 Pod> --grace-period=0 --force`；第 5 分钟两个 Pod 一起同样地删；之后再跑 5 分钟看恢复。回退：不用（Deployment 自己拉起来）；拉不起来就 `rollout restart`。
      - 都不删 PVC、不清库、不动 MySQL 和 Kafka。会留下的：实验期间的订单和派单（照前几次的办法收尾）、可能响的告警（`ServiceMetricsMissing`、`ConsumerNotConsuming`、网格的摘除类告警，实验结束后应当自己消）。
    - **实验一的结果（15:17:14 到 15:28:12 UTC，`tmp/k6/p10-fault1-1517`）：和预期一致。**
      - 动作：15:19:19 删 Pod；15:22:19 副本数改 0；15:24:19 改回 1。
      - 删 Pod（新的 Pod 是空的）：上报失败了约 5 秒（那 30 秒里 503 平均每秒 358 次，约 1 万次），之后自己恢复，派单没有停。
      - 停 2 分钟：骑手上报全部答 503（每秒 2400 次，共约 32 万次），location 那一侧是 `FAILED_PRECONDITION`（降级，原因 `breaker_open` 32.2 万次、`failed` 574 次），**不是 `UNAVAILABLE`，location 没有被 gateway 的边车摘掉**（网格里只有 276 次并发溢出）。这两分钟里没有新的派单派出去（匹配 5999 轮是 `unavailable`），订单照常受理、落库、付款（5924 单全部成功，下单 p99 44ms）。
      - 恢复：改回 1 之后约 40 秒（15:25:00 那一格）上报回到每秒 2400 次全部成功，积下的派单以每秒 24 条派出去，一分半钟追平。`rider:busy` 由对账任务补了 605 条、删了 58 条；占用冲突全程 21 次。
      - 结果：5924 单全部被接，送达 5923（最后一单收尾时走完）；派单失败 0；抽样跟踪里 247 单过了 60 秒才有人接（都落在停的那两分钟）；不变量成立；告警只有 Watchdog（`redis_up` 掉了两分钟但没有到告警的时限）。
      - k6 记的失败比例 19%，就是那 32 万次降级的 503；另有 550 次 `UNAVAILABLE`、丢了 76 个迭代（下单 5924 而不是 6000）。
      - 一次性的对账（从 `recon-hourly` 起的 Job）七对差异 0，但它的窗口只到 14:58 UTC（留了 30 分钟的沉淀期），盖的是 14:20 复测的 11936 单，**没有盖到这次实验的订单**；两个实验做完后用短的沉淀期再跑一次。
    - **实验二的结果（两次运行：`tmp/k6/p10-fault2-1529` 15:29:49 到 15:40:47 UTC，`tmp/k6/p10-fault2b-1541` 15:41:02 到 15:49:00 UTC）：和预期一致。**
      - 杀一个副本（15:31:54，`--grace-period=0 --force`）：那 10 分钟里 165 万次请求失败比例 0.000%，没有丢迭代；6000 单全部被接，抽样跟踪的 1178 单都在 60 秒里有人接，付款到接单 p50 3.6 秒、p95 11.9 秒。看不出影响。
      - 第一次运行里“两个一起杀”**没有执行**：主会话把两个 Pod 名放进一个变量，zsh 不拆未加引号的变量，kubectl 报错退出，两个 Pod 一直在跑。所以另跑了第二次，改成按标签删。
      - 两个一起杀（15:43:07）：10 秒内两个新的 Pod 都是 Running。骑手上报答了 16501 次 503（按每秒 2400 次算约 7 秒），查配送进展 154 次，取单 5 次；k6 那边失败比例 1.35%。杀掉期间 order 受理带配送的订单时有 69 单问不到 location、放行并记了没校验（`order_delivery_checks_total{result="unchecked_unavailable"}`），其余 4235 单照常校验。4201 单全部落库、付款、被接、送达；抽样跟踪的 884 单都在 60 秒里有人接；派单失败 0；超时改派 252 次。
      - 三次运行（实验一、实验二的两次）之后的一次性对账（`-pairs=dispatch -since=1h -settle=1m`，窗口 14:49 到 15:48 UTC）：带配送的已付款订单 16125 行，派单 16125 行（5924 + 6000 + 4201），差异 0。每次运行之后三条不变量都成立。
      - 告警：全程只有 Watchdog（两个副本没了的那几秒没有到任何告警的时限）。
      - 收尾（15:52 UTC 前后）：gateway 恢复平常的配置（骑手的路由 404），本机 `make up`，库里没有骑手被占、没有进行中的派单（45095 条 DELIVERED、5700 条 FAILED）。SKU 14407 到 14436 用过了，下次从 14437 起。
  - [ ] 可选的对照：绕过 gateway 直接打 location 的 gRPC，量它自己的上限（要另找发压工具，没有选）。
  - **每一轮共同的规矩**：发压之前在这里登记并问主人；gateway 滚动之后至少等 3 分钟、先从操作端经入口发几个请求再起压（12-20 上线时那一分钟的 503）；阶段 8 的会话那时不在本机跑测试、lint、构建；要当容量数字用的那一轮之前 `make down`（本机 compose 是两个会话共用的，要先和那边说好），只看趋势的冒烟不用；每轮用新的 `RUN_ID`，结果在 `tmp/k6/`，结论写进 `docs/notes/`（照 3b 各轮的样子）并在本项下面留一句话和链接。
  - **主人定了的（2026-12-20）**：①5 万名骑手打不到，写压测走阶梯找拐点；②假地址用“gateway 多信发压机一个地址”；③要当容量数字用的几轮等阶段 8 那边本机的测试跑完再跑（主会话自己看进程，跑之前 `make down`，跑完 `make up-core` 恢复）。两个故障实验的做法到时候另问。
  - **准备一的进展（2026-12-20）**：主会话写了 `deploy/cluster/services/loadtest-rider/gateway.yaml` 和 `services.sh` 的开关 `LOADTEST_RIDER=1`（渲染对过：带上之后 `TRUSTED_PROXIES` 多一个地址、404 的规则没有了）、`scripts/cluster/location.sh`（`seed`、`check`、`counts`；后两个只读的在集群上跑过，不变量成立；`seed` 还没有跑过）。k6 的两个场景和看板是两个 Sonnet 子 Agent 写的，主会话验收后摘了提交（`86982dc` 和它前面一个）：
    - k6：`scripts/cluster/k6.sh` 认 `rider`、`nearby`，数据文件单独同步到发压机的 `~/oppenheimer-k6/data/`，路径和 sha256 记在 `conditions.txt`；`rider.js` 支持 `ORDER_RATE=0`；新场景 `test/k6/nearby.js`。请求名用的是 OpenAPI 的 operationId（`listNearbyStores`、`checkDelivery`）。主会话读过 `k6.sh` 的改动和 `nearby.js`；子 Agent 用 `k6 inspect` 查过选项合法。**没有发过一个请求**：汇总的输出、集群上的整条流程要到准备二的冒烟才验。
    - 看板 `deploy/cluster/monitoring/dashboards/location.json`（46 条表达式）：主会话把每一条拿到集群的 Prometheus 上跑过，没有报错；13 条现在没有数据（冲突、降级、近 5 分钟的骑手请求这类空闲时本来就没有的）。改了一处：在途派单数两个 Pod 报的都是库里的全量，求和会翻倍，改成取最大值。**还没有下发到集群，没有在 Grafana 里看过。**
- [x] 可选：批量匹配：**不做**（主人 2026-12-21 定）。依据是 2026-12-20 的基线：1.2 万名骑手、每秒 40 单时占用冲突每秒 0.08 次，贪心几乎不撞车。

### 10c：运维看的骑手地图（2026-12-25 加的，[ADR-0085](../adr/0085-ops-rider-map.md)）

主人问“可以用 OpenStreetMap 显示骑手位置吗”，在“运维看的全局图”和“用户看的订单追踪”里选了先做前一个。用户看的那个没有排进来，要做时另写 ADR（对外接口、订单归属、推送方式）。

- [x] 位置索引的两个只读操作（`services/location/internal/rider/view.go`）：`View` 给一个城市在一个矩形里的骑手（多时按格子计数，少时逐个）、`Extent` 给一个城市的骑手在哪一块。按 Redis GEO 的分数区间做，没有改上报的路径，没有新的键。
- [x] `service.Riders` 上给它们包一层 `peek`：看开关和熔断器，但不参与熔断。
- [x] 管理端口上的页面和接口（`services/location/internal/opsmap`，路径 `/ops/map`）；Leaflet 1.9.4 内嵌，底图的地址可配。
- [x] 测试：编码和 Redis 对拍、格子计数和逐个列出都和暴力算的一致、并发读写、熔断隔离、接口的应答。`make test MODULES=$PWD/services/location` 和 `make lint MODULES=$PWD/services/location` 通过（2026-12-25）；**全仓库的 `make lint test` 没有跑**（只动了 location 一个模块）。
- [x] 本机在浏览器里看过（2026-12-25）：单独起一个 location（演示用的库 `opsmap_demo_location_db`，Redis 和 Kafka 带前缀 `opsmapdemo`），`location-seed` 灌 2 万名骑手，一个一次性的脚本按键的格式直接往 `redis-geo` 写位置。看到的：全城是格子和计数，放大到约 2000 人以内变成逐个的点（空闲蓝、有单橙，悬停有骑手号和多久前上报的），切城市自动定位，关掉降级开关页面上显示降级。数字在 ADR-0085 的“后果”。**上报的那条真实路径（经 gateway 的 `rider.js`）没有配着地图跑过。**
- [x] 提交、开 PR、上集群（2026-12-25，主人说的“可以”）：全仓库的 `make lint`、`make test` 通过后提交 `1fea6bc`，PR [#63](https://github.com/palemoky/oppenheimer/pull/63)（分支 `phase-10c-rider-map` 从 `phase-11-rust-targets` 起，所以带着它的三个文档提交）。`IMAGE_TAG=1fea6bc-p4 GO_TAGS=faults scripts/cluster/images.sh all location`，`services.sh render location` 和 `helm get manifest location` 只差镜像的 tag，14:14:29 UTC `services.sh deploy location`，14:14:57 UTC 两个副本就绪（release 的 revision 3；退回用 `0a657dd-p4`，没有迁移）。经 `port-forward` 核对：页面 200，`/ops/map/config` 给出城市 1、2、3，`/ops/map/extent` 三个城市都是 `found:false`，`/ops/map/riders` 是 0 人。**集群的位置索引是空的**（`redis-geo` 的 `dbsize` 是 0：没有压测在跑，没有人上报），所以没有看到骑手。
- [x] 在集群上看有骑手时的样子，量一次 `redis-geo` 上 `ZCOUNT`、`ZMSCORE` 的耗时：要先跑骑手场景的压测（`LOADTEST_RIDER=1` 重新部署 gateway、本机 `make down`、`scripts/cluster/k6.sh rider`，做完恢复）。
  - **登记（2026-12-25 15:26 UTC，主人对下面五步说了“可以”）**：① 收拾本机的演示（单独起的 location、模拟脚本、演示用的库、键、topic），确认本机没有测试、lint、构建的进程后 `make down`；② `LOADTEST_RIDER=1 scripts/cluster/services.sh deploy gateway`（镜像不变；前两次这样滚动入口各答了约 41 秒 503），等入口恢复、骑手的路由经入口通了再往下；③ `DATA_FILE=~/oppenheimer-k6/data/rider-cluster.json RIDERS=12000 ORDER_RATE=0 DURATION=10m scripts/cluster/k6.sh rider`（每秒 2400 次上报，不下单，库里不会有新的派单；数据文件是 12-20 灌库时生成的那一份，仓库的 `tmp/k6data/` 里已经没有了，用发压机上留着的）；④ 压测期间 `kubectl port-forward` 到 location 的管理端口看地图，压测前后各取一次 `redis-geo` 的 `INFO commandstats`，按差值算 `zcount`、`zmscore`、`zrange` 的耗时（不 `CONFIG RESETSTAT`）；⑤ 结束后不带 `LOADTEST_RIDER` 再部署一次 gateway、验骑手的路由回到 404，本机 `make up-core`（停之前起着的是 `make up-core` 那几个）。
  - **结果（15:27 到 15:42 UTC，`RUN_ID=p10c-map-12000`，结果在 `tmp/k6/p10c-map-12000/`，不入库）**：
    - **地图**：三个城市的总数是 5956、3636、2408，合起来正好 12000；全城视野是格子计数（上海 26 位的格子，非空的 228 个，最密的一格 1477 人），放大到人民广场一带（缩放级别 15）是 606 个点，全是空闲的（没有下单）。在浏览器里看过这两种视野。压测结束后一分钟内再看，三个城市都是 0 人（过期清掉了）。**这是 `rider.js` 经入口、gateway、location 写进去的位置，本机演示里没有走到的那条真实路径补上了。**
    - **耗时**：接口的和 `redis-geo` 的数在 [ADR-0085](../adr/0085-ops-rider-map.md) 的“后果”。整次运行里 `redis-geo` 的命令时间 74% 是上报的脚本（144 万条，平均 25 微秒），地图用的 `ZCOUNT`（16.7 万条，0.65 微秒）和 `ZMSCORE`（340 条，平均 0.19 毫秒；1700 个成员的那 120 条是 0.30 毫秒）加起来 0.3%。
    - **上报这一侧**：1440003 次、每秒 2400 次，p50 4.2 毫秒、p95 7.9 毫秒、p99 10.6 毫秒、最长 201 毫秒（发压机走有线），阈值都过了。**失败 90 次（十万分之六），全是 `UNAVAILABLE`，都在开头第一秒（15:28:59 UTC，Prometheus 里第一个采样点就是 90，之后没有再涨）**，那时地图的 `port-forward` 还没有开，和地图无关；gateway 自己的日志里没有 5xx，所以是入口或边车答的，**原因没有查**（gateway 是 35 秒前刚滚动完的）。15:30 UTC 两个工作节点 CPU 是 48%、56%，gateway 每个 Pod 1.2 核，location 每个 Pod 1.1 核，`redis-geo` 0.19 核。
    - **gateway 的两次滚动这次没有看到 503**：`LOADTEST_RIDER=1` 那次 15:28:08 开始、15:28:24 完成，恢复那次 15:40:12 开始、15:40:32 完成；每 2 秒探一次入口的 `/healthz` 和骑手的路由，第一次探了 25 秒（13 次）、第二次探了 50 秒（25 次），`/healthz` 全是 200，骑手的路由都在第二次探测时就换了（404 变成能调、再变回 404）。前两次（12-20）各有约 41 秒的 503，这次为什么没有，没有查（**12-26 查清了**：12-20 那两次滚动同时改了路由里的规则条数，入口的上游集群换了名字；这次没有改路由。见 [ADR-0054](../adr/0054-ingress-connect-timeout-and-active-health-check.md) 的第二个补充）；第一次探测在滚动完成后 9 秒就停了，更晚的窗口看不到。
    - **收尾**：恢复后 `helm get manifest gateway` 和压测前逐字相同（release 的 revision 是 101）；`port-forward` 关了；本机 `make up-core` 起回来了；`location.sh check` 三条不变量成立，没有骑手被占，派单还是 50795 条；`redis-geo` 是空的；在响的是 `MySQLBackupStale` 三个（压测前就在响，等 19:00 UTC 的备份）和 Watchdog。本机的演示收拾干净了（两个进程、演示库、`opsmapdemo` 的键、四个 topic 和消费组）。
- [x] 可选：在同一张图上叠门店、配送范围、在途派单的连线（2026-12-26 做了，主人当次说“可以做一下”；Opus 子 Agent 写的，主会话读过 diff、跑过 `make lint` 和 location 的测试、在浏览器里看过三个图层。两个新接口 `/ops/map/stores`、`/ops/map/dispatches`，取舍和已知的不足在 [ADR-0085](../adr/0085-ops-rider-map.md) 的补充里。**2026-12-26 09:11 UTC 上了集群**，主人当次说“69和70上集群”：location 换成 `f1a822f-p4`（release 第 6 版，退回用 `a52a86f-p4`，没有迁移）。经 `port-forward` 核对：页面 200；`/ops/map/stores` 城市 1 在上海市中心 ±0.005 度的框里 280 家、每家带着范围的顶点，±0.01 度以上的框答 `truncated`；`/ops/map/dispatches` 是空的、`riders_available:true`；两个接口都在 10 毫秒内答完。集群上没有人上报、没有在途的派单，所以骑手和连线两层没有东西看）。

### 10d：用户看骑手在哪（2026-12-25 加的，[ADR-0086](../adr/0086-user-rider-tracking.md)）

主人问“现在能做用户看骑手在哪吧”，更新的方式选了“先轮询，再加 SSE”。分两步，各一个 PR。

**第一步：配送进展带上位置，页面轮询**

- [x] proto：`GetDispatchResponse` 多 `rider_location`（位置和上报时间）；`GetDispatch` 的答复带门店和收货地址的位置。`make proto`。
- [x] 位置索引加一个只读操作 `Locate`（一个骑手最新的位置和上报时间，过期的不算；一个事务里 `GEOPOS` 加 `ZSCORE`）；`service.Riders` 上包一层（走 `do`，参与熔断）。
- [x] location 的 `GetDispatch`：归属通过、状态是 `accepted` 时读骑手的位置；位置索引降级或者骑手不在线时照常答进展、不带位置。加一个指标数“给了、不在线、降级”各多少次。
- [x] OpenAPI：`Delivery` 多 `store_position`、`destination`、`rider_location`。`make openapi`，改 gateway 的转换和测试（日志里仍然没有坐标）。
- [x] 测试：别人的订单不读位置索引；`pending`、`offered`、`delivered`、`failed` 不带位置；`accepted` 带；骑手过期不带；降级时 200 不带位置；调用方取消时返回它的错误；位置和上报时间在并发上报下对得上；`Locate` 参与熔断。e2e 的 `TestDeliveryFullFlow` 里走了一遍（接单后看得到、骑手挪了位置跟着变、送达后没有）。
- [x] 给主人看的页面：`services/location/cmd/track-demo`（本机的小工具，不部署）。页面每 5 秒调真的用户接口；在地图上点一下，它替你找门店、下单、付款，并扮演一名骑手上线、接单、到店、送达、下线。`/api/` 只转发配送进展和附近的门店两个只读接口。Leaflet 的文件挪到了 `internal/leaflet`，运维地图和它共用。
- [x] 本机在浏览器里看一遍（2026-12-25 16:17 到 16:23 UTC，`make up`、`location-seed -merchants 2 -stores 2000 -riders 2000`、`make run`、`track-demo`）：走了三单。看到的：付款前 404“还没有派单”、`offered` 不给骑手、接单后骑手的点每次轮询往前挪并留下轨迹、送达后点消失；第三单骑到一半把 location 的开关 `rider_location` 关掉，页面上状态还是“骑手正在送”、骑手的点变淡、提示这一次没有给位置，开关恢复后位置回来，这一单照常送达。`make e2e` 通过（37.9 秒）。
- [x] 全仓库的 `make lint test`（2026-12-25 约 16:35 UTC）：17 个模块 lint 都是 0 个问题，测试全部通过。`make test-faults` 没有跑。
- [x] 提交、开 PR：主人 2026-12-25 说可以。提交 `bd5467e`，PR [#64](https://github.com/palemoky/oppenheimer/pull/64)（对 `main`；分支建在 #63 上，#63 合并之前这个 PR 的差异里带着它的提交）。
- [x] 看板：`deploy/cluster/monitoring/dashboards/location.json` 的“派单”一行加了“用户查进展时骑手的位置（按结果）”（同一行的两块从 12 格改成 8 格）。**没有下发到集群，表达式也没有在集群的 Prometheus 上跑过**：这一版没有部署，集群上还没有这个指标；指标名是照同一个文件里别的计数器的写法（`dispatch_track_locations_total`）写的。部署之后跑 `scripts/cluster/monitoring.sh dashboards` 并核对有数据。

**第二步：SSE**（第一步合并之后；动工前补设计：连接在哪一层、多副本怎么扇出、断线重连、入口和边车的超时）

- [x] 设计和 ADR（2026-12-26）：[ADR-0087](../adr/0087-delivery-stream-sse.md)。四个问题的答案：连接只到 gateway，gateway 到 location 不开流；每个副本自己攒成批去问（`TrackDispatches`，每 2 秒、200 个一批），副本之间不通信；事件是整份状态，重连重新给一份，不认 `Last-Event-ID`；入口给 `/api/v1/streams/` 单独一条规则和一份流量策略（不设请求超时、并发上限分开算），边车上这一跳不变（仍然是 3 秒的一问一答）。
- [x] 实现和本机的测试（2026-12-26）。
  - **location**（Opus 子 Agent 写，主会话逐行看过）：proto 加 `TrackDispatches`；`Store.GetMany`（一条 `IN` 查询）；`Index.LocateMany`（一个事务里 `GEOPOS` 加 `ZMSCORE`，`Locate` 改成调它，在线的规则只有一份）；`Riders.LocateMany`（走 `do`，参与熔断，降级指标多一个 `op=locate_many`）。每一项的规则和 `GetDispatch` 一样，测试是逐项和 `GetDispatch` 的答复比。网格和本机边车都不用改：到 location 的路由不分方法，访问策略也不分方法。
  - **gateway**（主会话写）：`internal/stream` 的 hub（登记表、轮询、只发变化、每条连接只留最新一份、上限）；`GET /api/v1/streams/orders/{order_id}/delivery`（规范先行）；开关 `delivery_stream`；按用户限流每秒 1 次、桶 5；这条路由不过 5 秒的总时限；退出时 hub 先于 HTTP 服务停；`STREAM_MAX_CONNECTIONS`；五个指标。
  - **入口**：chart 的 `route.streams`（`HTTPRoute` 多一条有名字的规则，排在通往服务的那条后面；第二个 `BackendTrafficPolicy` 用 `sectionName` 对着它）。渲染看过；`kubectl apply --dry-run=server` 集群接受（没有落地）。
  - **演示页**：`track-demo` 的代理多转发推送这一条（用户号从查询参数换成头，`EventSource` 带不了头），页面先轮询到有派单再换成订阅，被拒绝或者收到 `disabled`、`gone` 就接着轮询。**在浏览器里走了一单**（2026-12-25 19:32 到 19:34 UTC，本机 `make run` 加新编的 `track-demo`，听 8098）：页面轮询了两次（都是 404“还没有派单”），第三次查到派单后换成订阅，标题从“每 5 秒查一次”变成“服务端推送，变了才发”；之后只有一条开了 94 秒的 `EventSource` 请求，骑手的位置每 5 秒随事件更新；送达后收到 `end`，连接关掉，没有重连，也没有再轮询。gateway 的访问日志里这条路由是一条 200、耗时 94.3 秒。做完把自己起的服务和演示都停了。没有试的：订阅被拒绝退回轮询、`degraded`、断线重连（这三条在 handler 的测试里有，页面上没有看）。
  - **测试**：hub 18 个用例（带 `-race`；轮询间隔、一批的时限用 `synctest`；一个并发用例是连接来去、轮询、取事件同时进行，最后登记表必须是空的）；handler 12 个用例（真的 HTTP 服务上读事件流：第一份和轮询的接口一字不差、没变化的二十轮不发、终态、别人的订单 404、两种 429、不受总时限管、心跳、到最长时间不发 `end`、`gone`、`degraded` 和恢复的先后、开关、hub 停了之后 503、流结束后同一条 TCP 连接接着能用）；e2e 的 `TestDeliveryStream`（下单、付款、订阅、骑手接单、移动、送达，经过 gateway、它的边车、location、MySQL、Redis）。
  - **写的过程中改的两处**：① hub 恢复时原来是先交状态、后说“恢复了”，页面上“暂时没有更新”的提示会盖在已经更新的状态上，handler 的测试查出来的，改成先说恢复；② 连接满了原来打算答 503，改成 429（规范里“系统忙”的拒绝一直是 429，见 ADR 第 7 节）。
  - **没有做的**：看板和告警（等集群上有数再定）。
  - **补了慢客户端的测试，顺带查出一处记错的原因（2026-12-26，PR #67）**：`TestStreamDeliveryCutsAClientThatDoesNotRead` 用真的 TCP 连接，客户端连上之后一个字节也不收，两头的缓冲区在握手之前调小，每毫秒推一份新状态，约 1.3 秒后 `Write` 卡住，50 毫秒的写时限把连接断开。第一次跑出来：连接确实被断开了，但原因记的是 `client` 不是 `slow`。gin 的 `ResponseWriter` 实现的是没有返回值的 `Flush`，`http.ResponseController.Flush` 先认它，写不出去的错误在那里被吞掉；handler 看不到错误，是 net/http 因为写失败取消了请求的 ctx 才退出的。`eventWriter` 改成自己往里找能报错的 `FlushError`。变异检查：去掉写的时限，用例超时；换回 `rc.Flush`，`slow` 不增加。全仓库的 `make lint`、`make test`、`make test-faults`、`make e2e` 通过。**集群上的 `b46741e-p4` 没有这个修复**：那里慢客户端照样会被断开，只是 `gateway_stream_closed_total` 里算在 `client` 上。
- [x] 上集群，量连接数和入口的行为（2026-12-26 做了：部署和冒烟在 02:01 到 02:07 UTC，连接数在 03:32 到 03:48 UTC，结果在下面“量了”一条）（**要主人同意**）：部署 location 和 gateway 的新镜像、chart 的两处改动（这次的 `route.streams`，和 12-26 把通往服务的规则挪到第一条的那一处，后者第一次部署会让入口的集群名变一次，做法见 ADR-0054 的第二个补充）。要量的：入口上对着规则的流量策略是不是真的取代了对着路由的那一份（看 Envoy 的 `config_dump` 里 `rule/1` 那个集群的超时和上限）；开 2000 条连接时 gateway 的内存和入口的连接数；流开着的时候普通接口的在途请求上限有没有被占；滚动一个 gateway 副本时重连的那一波；`redis-geo` 上 `ZMSCORE` 换掉 `ZSCORE` 之后的耗时。
  - **部署和冒烟做了（2026-12-26 02:01 到 02:07 UTC，主人当次同意的是“部署并冒烟，不发压”）；下面“还没有量的”做完再勾。**
    - 镜像 `b46741e-p4`：从 `main`（PR #65、#66 合并之后）带 `GO_TAGS=faults` 构建。部署时不带 `GO_TAGS`（集群上这两个 release 本来就没有挂启动开关的 Secret），事先比过 `helm get manifest` 和渲染结果：location 只差镜像标签；gateway 差镜像标签、多出的 `streams` 规则和 `gateway-streams` 这份流量策略。
    - location 02:01:10 到 02:01:35 UTC（release 第 4 版），gateway 02:03:07 到 02:03:29 UTC（第 103 版）。全程从操作端经入口每秒各发一次库存查询和附近门店（后者经过 location）：341 轮全是 200，gateway 滚动那一段最慢 23 毫秒。新 Pod 的日志里没有 INFO 以外的。退回：location `1fea6bc-p4`、gateway `e50dbfc-p4`，都没有迁移；只退 gateway 的镜像时 `streams` 那条规则还在，旧镜像对它答 404。
    - **流量策略确实是取代不是合并**（入口 Envoy 的 `config_dump`）：`rule/1` 的集群 `max_requests` 4096、`max_connections` 8192，连接超时 1 秒，健康检查和被动摘除同 `rule/0`；路由上 `timeout` 0 秒、`idle_timeout` 60 秒、`max_stream_duration` 900 秒。`rule/0` 没有变（1024、5 秒）。骑手的 404 规则成了 `rule/2`。
    - **新集群第一次滚动有 35 秒没有健康的上游**（每秒读两个入口 Envoy 管理端口上的健康标记）：`rule/0` 上新副本 4 到 5 秒就健康了；`rule/1` 是刚建的、没走过流量的集群，两个新副本的第一次检查都失败，60 秒后才重试（ADR-0054 第二个补充说的 `no_traffic_interval`），分别到 02:04:09、02:04:20 才健康，而旧副本 02:03:34 就摘掉了。02:03:34 到 02:04:09 之间两个 Envoy 上 `rule/1` 都没有健康的上游，这时来订阅会是 503。当时没有人订阅，第一个请求是 02:05:42 发的。带着入口地址的那个 Envoy 上 `rule/1` 现在走过流量了；另一个上没有走过，下次滚动 gateway 它还会这样。
    - **入口待命的那个 Envoy**：两个 Envoy 的 `rule/0` 都走过几万个请求（没有查另一个的请求是哪里来的），所以这次滚动没有看到“待命的那个 40 秒没有健康的上游”，也就没有给“要不要开 EnvoyPatchPolicy”添新的依据。
    - **走了一单**（用户 88000004，SKU 14326，门店 880000，骑手 660000，订单 `924483041706180612`；用户的请求经入口，骑手的请求经 `port-forward`，入口对骑手的路径答 404）：付款之前订阅是 404 `DISPATCH_NOT_FOUND`，别的用户订阅也是；付款后 1 秒有派单，订阅连上先收到 `offered`；骑手接单后 1 秒收到 `accepted` 和他的位置；骑手约 30 秒没有再上报之后收到一份不带位置的；骑手再上报，1 秒后收到新位置；每 15 秒一行心跳；送达后收到 `delivered` 和 `end`，连接关闭；再订阅是一份状态加 `end`。最后骑手下线。
    - 指标在 Prometheus 里有了（`gateway_stream_opened_total`、`closed_total`、`connections`、`events_total`、`polls_total`）。`polls_total` 数的是轮数：没有人在看的时候每 2 秒也加一，但不调 location。
    - **还没有量的**：2000 条连接时 gateway 的内存和入口的连接数、普通接口的在途上限有没有被占、滚动时重连的那一波（都要发压，要主人另外同意）；`ZMSCORE` 的耗时；`make cluster-e2e` 没有跑。看板 03:01 UTC 下发了，location 看板上 12-25 加的“用户查进展时骑手的位置”有数（冒烟那一单：`shown` 15 次、`offline` 2 次）。

  - **量连接数（登记，2026-12-26；主人当次说“可以继续 SSE 剩下的测量”“PR 67 和 68 的改动可以上集群”）。做法：**
    - 在长期运行的那一套上做，不改任何配置（不叠压测那一层 values）。客户端在操作端（Mac mini）上，`tmp/sse-measure/`（不入库）。操作端只开连接、每秒几个请求，不跑 k6。
    - 数据：500 个用户（88200000 起）各下一笔带配送的订单并付款（每秒 4 笔，经入口；SKU 3001、商家 3 的一家上海的门店），所以库里多 500 笔订单。500 多名骑手（数据文件里城市 1 的头一批）经 `kubectl port-forward` 到 gateway 上线，每 8 秒上报一次、有单就接；量完之后把单都送达、骑手下线。**不让派单超时失败。**
    - 订阅：每个用户 4 条（上限），每秒新开 50 条，分三档停住：500、1000、2000 条，每档约 2 分钟。看：gateway 两个副本的内存（工作集、Go 堆）、协程数、`gateway.stream.connections`；入口 Envoy 上 `rule/1`、`rule/0` 两个集群的活跃连接和在途请求、下游连接数；期间经入口的探测（库存、附近的门店，每秒各一次）有没有受影响。
    - 滚动：2000 条开着的时候部署 gateway 的新镜像（`a52a86f-p4`，本来就要部署的那一次，`helm upgrade`，一次换一个副本），看断开和重连的那一波、有没有 429（一个副本的上限是 2000）、另一个副本的内存。别的六个服务在开始之前先部署。
    - 收尾：骑手送达全部订单，订阅应当各收到 `delivered` 和 `end` 后自己结束；骑手下线；停端口转发和探测。退回：gateway `b46741e-p4`。
  - **量了（2026-12-26 03:32 到 03:48 UTC，照上面登记的做法；原始记录在 `tmp/sse-measure/run1/`，不入库）。**
    - 准备：520 名骑手 03:32 上线（每秒 65 次上报，全程 5.3 万次，滚动 gateway 时端口转发断了一下，157 次失败）；500 笔订单 03:32:43 到 03:34:49 下完、付完，0 失败，加上先试的一笔共 501 笔，全部被接单。门店 81，SKU 3001，用户 88200000 到 88200499 和 88199999。
    - **每条连接约 70 KiB（gateway 容器的工作集）**：

      | 连接数（两个副本合计） | 每个副本 | gateway 容器工作集（MiB，两个副本） | 入口 Envoy 工作集（MiB，带地址的那个） |
      |---|---|---|---|
      | 0 | 0 | 38.7、37.4 | 133.5 |
      | 500 | 252、248 | 58.1、52.8 | 144.4 |
      | 1000 | 500、500 | 76.1、68.5 | 172.8 |
      | 2000 | 1001、999 | 114.1、105.0 | 229.1 |

      按这个斜率，一个副本到上限 2000 条时约 180 MiB，内存上限是 512 MiB（`GOMEMLIMIT` 460 MiB），放得下。入口 Envoy 每条约 48 KiB（下游、上游各一条连接），另一个 Envoy 没有流量、没有变（115.6 MiB）。gateway 的 CPU：一个副本 90m 左右（骑手的端口转发落在它上面），另一个 12m 到 22m，1000 条订阅自己的开销看不出来。连接断开后工作集没有马上降（03:49 一个副本还是 110 MiB，另一个降到 62 MiB）。**Go 的堆和协程数没有取到**：Prometheus 里 `go_*` 这一组不是业务服务的。
    - **入口**：外面来的流量全部落在带地址的那个 Envoy 上（`externalTrafficPolicy: Local`）。2000 条时它上面 `rule/1` 的活跃连接 2000、在途请求 2000，没有排队、没有溢出；**`rule/0`（普通接口）的在途请求一直是 0、连接 16 条**，舱壁是起作用的。下游连接 2001。连接在两个 gateway 副本之间是均的（1001、999）。
    - **普通接口不受影响**：全程经入口每秒各一次库存和附近的门店，1016 轮全是 200，最慢 21 毫秒（包括滚动那一段）。
    - **滚动（03:42:34 到 03:42:56，`helm upgrade` 到 `a52a86f-p4`，第 104 版）**：03:42:51 第一个旧副本关闭，断开 1001 条；客户端按 `retry:` 等 2 到 5 秒，03:42:53 到 03:42:56 全部连回（每秒 125 到 333 条）。03:43:01 第二个旧副本关闭，断开 1109 条（它自己的 999 条加上一波里连到它上面的 110 条），03:43:06 全部连回。**一共 2110 次重连，全部是 200，没有 429、没有 503**；重连之后两个新副本上是 997 和 1003 条。gateway 记的关闭原因全是 `shutdown`。最坏的情形没有出现：第一个旧副本的连接没有全压到第二个旧副本上（新副本已经就绪，入口按在途请求少的分），所以没有碰到一个副本 2000 条的上限。
    - **待命的那个 Envoy 上 `rule/1` 仍然有 ADR-0054 第二个补充说的现象**：滚动后 45 秒看，它上面一个新副本还是 `failed_active_hc`（那个集群没走过流量，60 秒才重试），`rule/0` 上两个都健康。外面的流量不经过它，所以这次没有后果。
    - **看板要注意的一处**：旧 Pod 没了之后，`gateway_stream_connections` 上它们的序列还留着最后的值几分钟（03:45:35 四个序列加起来是 4000，实际 2000）。做看板和告警时按现在还在的 Pod 过滤，或者用 `opened - closed`。
    - 收尾：03:45:48 骑手开始送达，03:45:56 送完 501 单、全部下线；2000 条订阅 03:45:58 之前各收到 `delivered` 后结束，0 条异常断开。`location.sh check` 三条不变量成立；在响的只有 Watchdog；新的 gateway Pod 日志里没有 INFO 以外的。采样、端口转发、探测都停了。
    - **没有量的**：一个副本真的到 2000 条上限时的 429（要开 4000 条）；`ZMSCORE` 单独的耗时（`redis-geo` 启动以来累计 6119 次、平均 17.6 微秒，没有取这一段前后的差）；`make cluster-e2e` 没有跑。

## 验收标准

- 附近查询的结果正确：和“全表逐个算距离”的结果对比，没有漏掉边界附近的门店。
- 任何压测和故障场景下，一个骑手同一时刻最多有一个进行中的派单；没有“订单已付款却永远没人接”的单子（超时会改派或进入可查的失败状态）。
- 几种空间索引的对比有实测数据（查询延迟、写入吞吐、内存）。
- 附近查询和位置上报各有延迟和吞吐的基线。

## 面试考点

GeoHash 的原理、精度和边界问题；Redis GEO 的实现（有序集合、52 位的 GeoHash）和 `GEOSEARCH` 的复杂度；R 树、四叉树、S2、H3 各自的特点和适用场景；“附近的人”怎样设计；海量位置上报的写入链路；派单的并发控制与全局最优（贪心和批量匹配的取舍）；地理围栏；按地理位置分片与热点区域；打车和配送在派单上的区别（司机接完一单才空闲，骑手可以顺路带多单）；动态调价的思路（按格子统计供需比）。

### 10a 做下来补的（2026-11-30，每条都有代码或者测试对应）

- **GeoHash 为什么要查周围 8 格**：位交错是把二维编号沿 Z 字形拉成一维，一维相邻则二维相邻，反过来不成立。赤道和本初子午线交点四周相距 1 米的四个点，GeoHash 连第一个字符都不同（`geo` 包的测试里有）。
- **格子的长度不能查固定的表**：格子的经度跨度是固定的度数，换成米要乘 cos(纬度)。5 位的格子在赤道宽 4.9 公里，北纬 60 度只有 2.4 公里。圆在经度方向伸出去的角度是 asin(sin(r/R)/cos(纬度))，不是 r/(R·cos(纬度))，后者在高纬度会漏。圆盖住极点时没有够用的格子，退化成全表扫描。
- **“最近的 k 个”不要先取出圆里的全部**：商圈中心 10 公里的圆里有 3.4 万家门店，取出来只留 20 家要 13 毫秒，换哪种索引都一样。从 100 米查起、不够就把半径翻倍、够了就停，只碰 143 行，0.22 毫秒。正确性的依据：用半径 r 查到了 k 家，最近的 k 家就在其中。代价在稀疏的地方（多几次往返）。排名时要按这一轮的半径过滤，按调用方的半径过滤会把没取全的外圈拿来排名。
- **基准里“谁慢”要先看是不是在比同一件事**：第一轮 H3 比 GeoHash 慢一倍，原因是 H3 的索引没有带坐标要回表；补成覆盖索引后两者持平。MySQL 空间索引慢 15 倍，大部分是地理坐标系（SRID 4326）上的球面计算，换成平面坐标系是 22 毫秒对 150 毫秒。
- **回表比全表扫描还慢**：商圈里一次查询的候选占全表三成（2.9 万行）。只有 `geohash` 一列的索引要回表 2.9 万次，14.9 毫秒；全表扫描 12.5 毫秒；覆盖索引 3.9 毫秒。所以没有覆盖索引时优化器在最忙的格子上会放弃索引，而且只在那几个格子上发生。
- **三种地球半径**：自己算用 6371008.8，MySQL `ST_Distance_Sphere` 默认 6370986，Redis GEO 是 6372797.56，10 公里上差 3 米。索引给的距离只能当候选，过滤要用同一个公式。
- **增量拉取要求提交顺序等于序号顺序**：用自增列或 `MAX+1` 取号时，先取号的事务后提交，拉取方的水位已经越过它，那次变更永远拉不到。解法是取号的行锁持有到提交（配送范围写入因此串行）。第一版并发测试查不出这个问题：反复改同一批门店，漏掉的变更被后面的盖住了；批的大小差不多时提交顺序又几乎总和取号顺序一致。
- **射线法的两个边界**：射线穿过顶点（一头用大于、一头用不大于的半开规则，让顶点只算在一条边上）、射线和水平的边重合（半开规则下自动跳过，也避开了除以零）。落在边上要留容差，否则共用一条边的两个范围之间有缝。自相交的多边形要在入库前挡住：射线法对它也给答案，但那是奇偶规则下的答案。
- **经纬度当平面坐标是定义不是近似**：5 公里的东西向的边，直线和大圆弧在北纬 31 度差 0.3 米。只要画范围的一方也是用直线连顶点，就没有误差可言。
- **读写锁在多核下不是免费的**：10 万个范围的 map，单线程一次判断 48 纳秒，10 个核同时读 85 纳秒（读锁的计数在同一条缓存行上）。离目标差三个数量级所以没换；要换就是原子指针加写时复制。
- **“只留最新值”也要处理乱序**：用服务端的到达时间分不出先发后到，要用骑手端的时间戳；用了骑手端的时间戳就要防时钟快的设备（位置不过期、之后的上报全被当成旧的）。
- **下线后晚到的上报**：删掉记录之后，下线之前发出的上报比“没有记录”新，会把人放回来。要留一个下线时间的标记，留多久由“多旧的上报本来就不要”决定。
- **有序集合的成员不能单独设 TTL**：过期分两层，查询时过滤保证正确，后台清理只管不让键变大。`GEOSEARCH` 的 `COUNT` 在过滤之前截断，所以过滤要和查询放在一个脚本里。
- **`GEOSEARCH` 带 `COUNT` 不带 `ANY` 并不省事**：它仍然要把圆里的全部成员找出来排序。商圈中心 10 公里的查询实测 p50 约 1 毫秒（500 米的是 0.17 毫秒），Redis 是单线程的，这 1 毫秒里别的命令都在等；同时在后台按每秒 1 万次上报，这一档实际只发出约 9700 次，别的档都在 9950 以上。派单应该从小半径查起、不够再放大，而不是一次查 10 公里取前 20 个。
- **降级错误用 `FAILED_PRECONDITION`**：Redis 坏了只有骑手的三个接口降级，附近的门店和配送范围照常；答 `UNAVAILABLE` 的话调用方的边车会把整个 location 摘掉。调用方自己取消、参数错误都不计入熔断器（一个时钟不准的骑手不应该熔断掉所有人的上报）。

### 10b 做下来补的（2026-12-03）

- **可选的依赖失败时放行还是拒绝，看它守的是什么**：库存闸门坏了必须拒单（放行会超卖）；配送范围是“愿不愿意送”的规则，location 坏了放行，订单上记着没校验。开关只管“问不到”，问到了说不行的不能被开关放过去。
- **校验放在扣减之前**：被拒时什么都没发生，没有东西要撤。代价是幂等重放也会再校验一次，范围刚好缩小时重放被拒而原订单还在；倒过来（先认重复再校验）要在被拒时撤占用。
- **“调用方走了”和“下游问不到”要分开**：都表现为调用返回错误，前者不能当成降级放行，也不该记进降级的指标。看的是自己的 ctx 有没有结束。
- **把一个 nil 的具体类型塞进接口，接口就不是 nil 了**：可选的客户端要声明成接口类型的变量、只在配置了的时候赋值，否则“有没有配置”的判断永远为真，第一次调用时空指针。
- **加一张按分片拆的表，牵动的是所有枚举表名的地方**：迁移、归档的删除和回收、扩容时搬表和校验、测试里按表名核对的断言。能不进冷库的数据就不进（这张表只在付款时读一次）。
- **占用和扣库存是同一个问题**：`UPDATE riders SET current_order_id = ? WHERE id = ? AND current_order_id IS NULL`，影响 0 行就是被别人占了。Redis 里的 `rider:busy` 只是让查询少查出忙的人，裁决在 MySQL。和库存闸门的区别：闸门偏小会少卖，所以写的先后是严格的；这里偏哪边都只是慢（多试一个候选，或者某个骑手晚十几秒接到单），所以“MySQL 提交之后再改 Redis、错了由对账改回来”就够了。
- **状态会回到原处时，光带状态的前置条件不够**：订单状态机只往前走，`WHERE status = ?` 就能挡住迟到的请求。派单会从 `OFFERED` 回到 `PENDING` 再到 `OFFERED`，骑手上一轮迟到的“接单”带着同样的状态和骑手号，只有轮次（`attempt`）能把它认出来。这就是 ABA，轮次是版本号。变异检查里去掉轮次，对应的用例失败。
- **两个互斥的动作赛跑，谁赢都行，但只能有一个赢**：超时改派和骑手踩着点接单。不比两边的时钟（骑手过了时限也接得上，只要改派还没发生），都去抢同一行的锁，后到的在锁里看到状态变了就退出。
- **固定拿锁的顺序**：所有事务都是先派单的行、后骑手的行。占用如果先改骑手，就和“先锁派单再放骑手”的改派形成相反的顺序，两个事务各拿一把等另一把。
- **幂等要分清“重复的请求”和“晚了一步的请求”**：前者答成功，后者答 `DISPATCH_NOT_OFFERED`。只做条件更新、看影响的行数分不出来（都是 0 行），所以先锁住读出来再判断。
- **后台任务不选主的条件**：每一步都是带前置条件的更新，两个实例撞上只是一个白做。匹配、超时改派、对账都是这样。选主是为了省无用功，不是为了正确。
- **通知用“搭便车”代替轮询**：骑手每 5 秒本来就要上报位置，应答里带一位“有你的单”（同一个 Lua 脚本里顺手看一眼），5 万人不用各自轮询 MySQL。代价是得知的延迟最多一个上报间隔，接单的时限要明显长于它。更好的是长连接推送。
- **贪心匹配的两个问题**：高峰时很多单看中同一个最近的骑手，只有一个占上（占用冲突，有指标 `dispatch.offer.conflicts`）；每一单各自最近加起来不是总距离最短。批量匹配（攒一小段时间的单和骑手一起算）解决后一个，代价是每一单多等一个攒批的窗口。
- **问过的人不再问的代价**：拒过或者超时过的骑手被永久排除在这一单之外，商圈里的人都问过一遍之后只能等新人进圈。真实的系统会让排除有期限。
- **事件里带状态还是让消费者回查**：`paid` 事件带上门店和收货坐标，派单不用回头调订单服务，订单服务挂了不影响已经付款的单子派出去。代价是住址进了 Kafka，以及事件的字段成了两个服务之间的契约。

### 10c 做下来补的（2026-12-25，运维地图，ADR-0085）

- **Redis GEO 就是有序集合，所以有序集合的命令都能用在它上面。** 分数是 52 位的 GeoHash（经度、纬度各 26 位交错，经度在高位），前缀相同就是在同一个格子里，一个格子是分数上连续的一段。“这个格子里多少人”是一条 `ZCOUNT`（两次跳表查找，实测 0.43 微秒），不用 `GEOSEARCH` 把成员取出来。为什么是 52 位：有序集合的分数是双精度浮点数，53 位以内的整数才精确。
- **Redis 的格子和标准 GeoHash 的格子对不齐**：纬度范围是 ±85.05112878（Web 墨卡托的边界），不是 ±90。所以 `GEOHASH` 命令返回的字符串要重新按 ±90 算一遍，不是直接把 52 位切成 5 位一组。
- **给人看的读不该和请求共用熔断器的计数。** 熔断器数的是“依赖坏没坏”，一个本来就慢的运维查询超时不是这个信号；让它计数，开着页面就能把上报拖进降级。反过来它要看熔断器的状态：依赖坏着的时候不去添乱，半开时不占探测的名额。
- **聚合放在读的一侧还是写的一侧**：写的一侧（上报时维护每格的计数）读起来是 O(1)，但每秒上万次的路径上多一次写，还要处理过期、下线、换格子时的减；读的一侧（这里的做法）写路径不动，每次读多花几百条 O(log N) 的命令。读的人只有一两个、写是每秒上万次的时候选读的一侧。
- **大量的点怎么画**：按视野查、缩小时聚合成格子、放大到够少再给点（这里的阈值是 2000）；点在动，所以是轮询整份视野，不是增量。地图库的 canvas 渲染能画几千个点，再多要 WebGL 或者服务端出瓦片。
- **量一条命令让 Redis 停多久，看服务端的 `INFO commandstats`，不看客户端的延迟。** 客户端测到的是网络加排队；`commandstats` 给的是每种命令执行的次数和总微秒数，压测前后各取一次相减，就是这段时间里的平均值，不用 `CONFIG RESETSTAT`（那会把别人在看的数清掉）。集群上量到的：`ZCOUNT` 0.68 微秒，带 1700 个成员的 `ZMSCORE` 0.30 毫秒。后一条是 O(N) 的，Redis 是单线程，它执行的时候别的命令都在等，所以“一条命令带多少个成员”要有上限（这里是 2000）。
- **坐标系**：这里全程是 WGS84，和 OpenStreetMap 一致。国内的商业底图（高德、腾讯）用 GCJ-02，百度用 BD-09，换底图时点会偏几百米，要在一处统一转换。

### 10d 做下来补的（2026-12-25，用户看骑手在哪，ADR-0086）

- **“谁能看到什么”放在事实所在的那一层判断，而且每次请求都重新判断。** 骑手的位置只给这一单的下单人、只在 `accepted` 的时候给：归属和状态都在 location 的 MySQL 里，所以规则在 location 里守，gateway 只是再挡一道。不发“可以看这名骑手”的长期凭证：送达的那一刻起，下一次请求就拿不到了，不用另做撤销。
- **可选的依赖坏了，答少一点，不要答不了。** 配送进展的事实在 MySQL，骑手的位置在 Redis。Redis 降级时接口照常 200，只是没有 `rider_location`；答 503 的话是把一个锦上添花的字段变成了整个接口的必要条件。和“依赖坏了返回 `Degraded`”那条规矩的分界：调用方要的东西给不了才是降级错误，附带的东西给不了就省掉它。
- **同样是读 Redis，为什么一个参与熔断、一个不参与**：用户轮询的这一次是请求路径上的轻读（两条 O(log N) 的命令），它失败说明 Redis 有问题，而且流量是持续的，坏着的时候要靠熔断器挡住；运维地图的读又重又少，它超时说明的是“这个查询重”，让它计数会把正常的上报拖进降级（ADR-0085）。看的是“这次失败能不能代表依赖的健康”。
- **读两个键要不要原子**：位置和上报时间在两个有序集合里，上报是一个 Lua 脚本一起改的。分两条命令读，中间可能插进一次上报，读到“新位置配旧时间”。用 `MULTI` 包起来就不会（Redis 单线程，事务里的命令不被别的命令插队；两个键带同一个哈希标签，在集群里是同一个槽）。只读的事务不用 `WATCH`，也不用为它写脚本。
- **轮询的代价是随“在看的人数”线性涨的读**：每笔在送的订单每 5 秒一次，1 万笔就是每秒 2000 次，绝大多数拿回来的和上一次一样。这是换成推送（SSE、WebSocket）的理由，不是新鲜度：骑手本身就是 5 秒上报一次，推送也快不了。面试里被问“为什么不用 WebSocket”时先说清楚要省的是什么。
- **轨迹是页面自己攒的**：服务端只有最新的位置（ADR-0046），页面把每次查到的点连起来。要回放、要算里程，才需要把位置的历史存下来，那是另一条写路径。

## 10b 要接的点

10a 结束时 `services/location` 能独立运行，没有任何服务调用它。10b 动工前先看这一节。

**先在 `main`（或者 4b 的线）上做的**，都是 10a 因为不改 `pkg/` 而留在 location 里的：

1. `pkg/errx`：把 `RIDER_LOCATION_UNAVAILABLE` 登记成降级原因码（现在 `errx.IsDegraded` 不认识它，gateway 不会映射成 503）；`STORE_NOT_FOUND`、`CITY_NOT_FOUND` 也挪过去。现在在 `services/location/internal/service` 的常量里。
2. `pkg/otelx`：加 `SetStore`、`SetRider`（现在是 `service/metrics.go` 里的 `setSpanInt`）。
3. `Makefile` 的两处改动和 `docker-compose.yml` 的 `redis-geo` 变基时可能和 4b 冲突。

**接入时要定的**：

- **下单时校验配送范围**：order 调 `CheckDelivery`。它在 location 里是纯内存的（48 纳秒），多出来的是一次 gRPC 往返；按 1d 的做法给这一跳在边车上设预算。location 不可用时是拒单还是放行，登记一个降级开关（设计 10a 第 9 节第 6 条留的问题：范围缩小后 5 秒里仍会接范围外的单，要不要让变更带生效时间）。
- **`city_id` 的来源**：骑手的三个接口现在信调用方传的城市。接骑手端的接入层时从登录态里取。
- **派单**：`NearbyRiders` 只回答“附近有谁在线”，不管骑手是不是已经有单。占用和释放是 10b 的事，而且是和库存扣减同一类的一致性问题（由 Fable 写）。查的时候从小半径起步逐步放大。
- **删除配送范围**：10a 不支持（增量拉取看不到删除），要加软删除的标记列。
- **城市的列表**现在是启动时读的，加城市要重启。
- **上集群**：chart 的 values、边车的路由和时限、`redis-geo` 的清单；location 的内部端口 8087、gRPC 9087。位置索引上 Redis Cluster 时一个城市是一个槽上的热点，要按更小的区域拆键（ADR-0046 的“后果”里记了）。
- **压测**：10a 的数都是 MacBook 上进程内或者对着本机容器量的，不是经过 gRPC 和边车的端到端的数。

## 10a 断点

10a 和 4b 并行，`docs/PROGRESS.md` 由 4b 的线更新，10a 的断点只写在这里。接手的 Agent 先读 `AGENTS.md`，再读这一节和 [设计 10a](../design/10a-lbs.md)。

**规矩**

- **在 MacBook 上做**（主人 2026-11-30 定的：Mac mini 要发压，不和它抢资源），分支 `phase-10a`。不改 `services/` 下现有的服务、`pkg/`、`api/openapi/gateway.yaml`、`deploy/cluster/`、`chaos/`、`docs/PROGRESS.md`；`deploy/compose/docker-compose.yml` 只加 `redis-geo` 一个服务。要给 `pkg/` 加东西时停下来，在 4b 的线上加（已知的一处：`pkg/errx` 里 location 的降级原因码）。
- MacBook 上没有 k6，“k6 在跑时不跑测试”的规矩在这里不适用。依赖用 MacBook 自己的 compose（`make up-core`；它 11-21 之后没有再用过，数据卷是旧的，起不来就 `make down-volumes` 重建，这台机器上没有要保留的数据）。只验证这个模块：`make test MODULES=$PWD/services/location`。`./bin` 不入库，先 `make tools`。
- **10a 不碰集群**：MacBook 上不运行 `scripts/cluster/` 下的东西、不 `kubectl`、不推镜像。集群的操作端是 Mac mini，4b 的实验在那边进行。
- 基准的数字写明是 MacBook（M5，32GB）上量的。
- 分支是从 `phase-4b` 开的（基于 `2f5e1fb`）。要 4b 的新提交时 `git fetch` 后变基到 `origin/phase-4b`；PR 22 合并后变基到 `main`。
- ADR 的号取之前先 `git fetch`，看 `origin/phase-4b` 上用到了几号（0045 就是这样被 4b 先占的）。

**2026-11-30 约 01:50 UTC**

- 做了：主人确认把 10a 提前；开了 worktree 和分支（基于 `2f5e1fb`）；写了设计文档和 ADR-0046 的草稿、ADR 索引的一行、本文件的拆分。`phase-4b` 的工作区里改了 `PROGRESS.md`（指针和计划变更）和 `ROADMAP.md`（状态列）。**都没有提交。**
- 查过的版本：`uber/h3-go` v4.6.0（发布说明写主包是纯 Go 的；导入路径和最低 Go 版本没有核对）、`mmcloughlin/geohash` v0.10.0、`golang/geo` 只有伪版本。还没有登记到 `versions.md`（引入时登记）。
- 约 02:10 UTC 主人回：六条都按建议做；10a 改在 MacBook 上开发。设计文档、ADR（已采纳）、本文件跟着改了。
- 停在：设计确认了，代码一行没写。（这一段是当时的状态，已经被下面一段取代。）

**2026-11-30 约 02:50 到 03:40 UTC（在 MacBook 上）**

- 做了第 2、4、5、6 项和第 3 项的主体，**都没有提交**（工作区里是未提交的改动，主人说提交再提交）：
  - `api/proto/oppenheimer/location/v1/location.proto` 和 `api/gen` 里生成的代码；`go.work` 加了 `services/location`。
  - `services/location`：`internal/geo`（球面距离、自己写的 GeoHash）、`internal/gen`（数据生成器）、`internal/store`（SQL）、`internal/storeindex`（附近的门店：全表扫描、GeoHash 前缀，对拍测试的框架）、`internal/zone`（点在多边形内、内存缓存、增量刷新）、`internal/rider`（位置索引的四个 Lua 脚本）、`internal/service`（五个接口、开关和熔断、指标）、`cmd/location`、`cmd/location-seed`。
  - `deploy/compose/docker-compose.yml` 加了 `redis-geo`（宿主机 6381）；`Makefile` 的 `up-core` 多起它、多建 `location_db`；`docs/infra/versions.md` 登记了 `h3-go` 和 `mmcloughlin/geohash`。
  - 设计文档第 10 节记了 10 处和设计不一样或者设计没写到的地方，**主人还没有看过**。
- 本机的 `location_db` 已经灌好全量数据（`go run ./services/location/cmd/location-seed`，14 秒）。
- 验证：`make lint MODULES=$PWD/services/location` 0 问题；`make test MODULES=$PWD/services/location` 全过。关键的一致性逻辑都做过变异检查（把保护去掉，确认测试会失败）：配送范围的取号、GeoHash 的邻格和选长度、位置上报的四条规则。
- 量到的数（MacBook M5，32GB；Redis 和 MySQL 在本机的 OrbStack 容器里）：
  - 配送范围：10 万个占 23 MB；一次判断单线程 48 纳秒、10 核并发 85 纳秒。
  - 位置上报：80 个并发时每秒 4.4 万次，p50 1.6 毫秒、p99 4.1 毫秒；5 万名骑手两个键各 3.6 MB。
  - `NearbyRiders`（后台每秒 1 万次上报，`limit` 20）：商圈中心 500 米 p50 0.17 毫秒 / p99 0.47 毫秒，3 公里 0.62 / 1.2，10 公里 0.97 / 1.9；郊区 500 米 0.08 / 0.31，10 公里 0.54 / 1.2。
- 第 3 项里的三种对比实现（MySQL 空间索引、H3、Redis GEO）和门店的基准是 Opus 子 Agent 写的（`internal/storeindex/` 下的 `mysqlspatial.go`、`h3.go`、`redisgeo.go`、各自的测试和 `bench_test.go`）。约 04:10 UTC 验收完：主会话读了三份实现，对拍在三份数据上都过（`redis_geo` 在极点那份上按纬度上限跳过），lint 0 问题，3 公里和 10 公里两档基准复跑一致。数字和结论在 ADR-0046 的“实测”一节。
- 10a 的七项都勾了。
- 约 04:20 UTC 主人回：ADR 末尾的建议照做，做完提交。做了：`storeindex.GeoHash` 由近到远、够了就停（`WithOneShot` 保留一次查满的做法给基准用），`idx_stores_h3_cell` 补成覆盖索引（迁移是直接改的 `00001_init.sql`，还没有上过任何环境；本机的 `location_db` 已经删掉重灌）。对拍、变异检查（按调用方的半径而不是这一轮的半径排名，对拍会失败）、基准都重跑了，数字更新进了 ADR-0046。
- 主人同时问了 GEO 是不是用 Postgres 更好。答复和结论记在 ADR-0046“对照重新评估”的末尾：10a 不引入，阶段 6 确实要用 Postgres 时把 PostGIS 加成第五种对比实现。主人随后定了阶段 6 用 Postgres 加 pgvector，已经补进 `phase-6-agent.md` 的 6b。**`PROGRESS.md` 的“计划变更”里还缺这一笔**（10a 的线不改它），下次在 4b 的线上补。
- 提交并推送了，开了 PR（基于 `phase-4b`：这个分支是从它开的，PR 22 还没有合并；PR 22 合并后把这个 PR 的目标改成 `main`）。CI 的结果看 PR。
- **没查清的一件事**：提交前连着跑两遍整个模块的测试时，第二遍 `internal/rider` 的 `TestNearbyAgreesWithBruteForce` 失败了一次，当时只留下了 `--- FAIL` 这一行，没有留下错误信息。之后单独跑 40 次、整个模块跑 12 次都没有再出现。测试的数据是固定种子的，所以不像是逻辑上的问题；它连的是开着 AOF 的 `redis`（6379），4b 查到过这个实例会有停顿，一次超时也会让测试失败，但这只是猜测，没有证据。再遇到时先把完整的输出留下来。CI 上如果偶发，看的就是这一条。
- **等主人的**：设计文档第 10 节的 11 处出入是按“主人同意”提交的，主人回来有不同意的再改。
  - 2026-11-30 约 05:00 UTC 主人回：第 10 节看过了，没有疑问。这一条关了。
- **不依赖主人的后续**：`pkg/errx` 登记 `RIDER_LOCATION_UNAVAILABLE` 等三个原因码、`pkg/otelx` 加门店和骑手的 span 辅助函数，要在 4b 的线或者 `main` 上做（见“10b 要接的点”）。4b 的线上还没有人知道这件事，下次在 Mac mini 上的会话要带过去。
- 子 Agent 还报了几处没有处理的：`geohash` 的实现没有像空间索引那样用测试核对执行计划；`redis_geo` 取精确坐标多一次往返，可以用 Lua 合成一次；MySQL 空间索引想公平地比，要另建一列 SRID 0 的点。都是对比实现上的事，不影响主实现。
- 2026-11-30 约 05:20 UTC：PostGIS 的第五种对比实现跟着 6b 的检索一起提前做了（本机的 Postgres 是那边引入的），分支 `phase-6b-retrieval`，任务和断点在 [phase-6-agent.md](phase-6-agent.md) 的“6b 检索”。

### 压测和故障实验做下来补的（2026-12-20，数字和出处在 [docs/notes/10-load-and-faults.md](../notes/10-load-and-faults.md)）

- **消费者的吞吐上限 = 分区数 × 分区内并发 ÷ 每条消息的处理时间**：处理时间里最大的一块常常是提交。4 个分区串行、每条两次提交、每次 100 毫秒，就是每秒 20 条封顶。并行消费的前提是按 key 保序、handler 幂等、提交“连续完成的前缀”（ADR-0071）。
- **提交的耗时看的是全库（甚至全盘）的提交数，不是自己的**：`sync_binlog=1`、`innodb_flush_log_at_trx_commit=1` 加半同步时，一次提交是主库两次刷盘加从库落盘再答复。几套库共用一块盘时，一个服务慢是因为别的服务在写。组提交把并发的提交合进一次刷盘，所以“并行提交”比“串行提交”便宜得多。
- **修掉一个瓶颈，量到的可能是下一个**：消费并行之后派单建立快了三倍，整体的失败比例却没有变，因为下一层是连接池和节点的 CPU。每次只能说“这一层不再是限制”，不能说“问题解决了”。
- **同一个请求在三处量到的耗时差 8 倍**：进程里 4.5 毫秒，自己的边车 28 毫秒，调用方的边车 36 毫秒。差的是等 CPU 的时间。只看服务自己的指标会得出“下游很快”的错误结论；节点的 CPU 使用率要和服务的延迟一起看。
- **并发上限不按方法分，读可以挤掉写**：查配送进展的轮询在派单没建好时一直重试，和骑手上报共用 128 个并发。客户端的轮询要有退避，服务端的隔离要按重要性分开。
- **CPU 申请和实际用量差一个数量级时，调度器的余量是假的**：location 申请 100m、高峰用 1.5 核，没有上限所以不被限流，但它的 CPU 是从同节点别的服务那里拿的。
- **降级和不可用要让调用方分得清**：`redis-geo` 没了，location 答 `FAILED_PRECONDITION` 加原因码，边车不把它算成失败，location 不会被摘掉，别的接口照常。答 `UNAVAILABLE` 的话连续 5 次整个服务就没了。
- **被杀的消费者不丢消息靠三样东西**：位点只提交处理完的、handler 幂等、自己发出去的事件在本地消息表里。两个副本一起 `kill -9`，对账还是 0 差异。
- **贪心匹配在什么密度下才需要换成批量匹配**：1.2 万名骑手、每秒 40 单时占用冲突每秒不到 0.1 次。冲突率是先要量的东西，量出来很低就不值得做批量匹配。

## 10b 断点

**2026-12-20 15:55 UTC（分支 `phase-10-peak-fixes`，只改了本文件，没有提交）**

- PR #43 合了（`58bfc98`）。之后：查出每秒 40 单时两个工作节点的 CPU 是满的，收口为“1.2 万名骑手下稳定的是每秒 20 单”，原先同意的两处改动不做；取了 gateway 和 location 在 2000 次上报/秒下的 CPU 剖析（没有大头，最大的单项是 gateway 限流的那次 Redis 往返）；两个故障实验都做了，都和预期一致，对账差异 0、不变量成立。**阶段 10 的必做项都勾了。**
- 已补：ADR-0071（分区内并行消费）、“面试考点”里“压测和故障实验做下来补的”一节、小结 `docs/notes/10-load-and-faults.md`。还没做的收尾：`docs/PROGRESS.md` 和 `ROADMAP.md` 里阶段 10 的状态（归主线的会话改，要补的在下面 10:20 那条里，另加：location 现在是 `0a657dd-p4`，带 `ORDER_EVENTS_CONCURRENCY`）。
- 留着没查的：gateway 滚动后入口约 40 秒的 503（今天七次都有）；2 万名骑手时的 72 个 503；压测高峰时采集器拒收遥测；集群上的 e2e 没接 location；k6 汇总的两个显示问题；location 的 CPU 申请 100m 偏小。
- 集群现在：gateway 是平常的配置；location 是 `0a657dd-p4`；库里没有骑手被占；本机依赖起着。

**2026-12-20 14:35 UTC（PR #43，分支 `phase-10-loadtest`；下面 13:20 那条之后做的）**

- 清了压测留下的派单和占用；查了写库为什么慢（提交排在两块共用的盘的 fsync 后面）；location 的订单事件消费改成分区内并行（`ORDER_EVENTS_CONCURRENCY`，默认 4），集群上 location 是 `0a657dd-p4`；复测每秒 40 单：派单建立从每秒 13 条到 39 条、积压不涨，但失败比例仍是两成，瓶颈换成了 location 的连接池和提交的耗时。都记在“压测”一项的“写库为什么慢”下面。
- 等主人定的：①下一步治哪里（按方法分并发上限或给轮询退避、合并事务少提交、组提交延迟、存储）；②两个故障实验的做法；③PR #43 合不合。
- 集群现在：gateway 是平常的配置；location 是新镜像；库里没有骑手被占；本机依赖起着。

**2026-12-20 13:20 UTC（压测三轮跑完，分支 `phase-10-loadtest`，除两个子 Agent 的提交外都没有提交）**

- 做了：准备一、准备二、冒烟、第 1 到 3 轮，过程和数字都在“压测”一项的“准备二”下面。结论：附近的门店到 2000 rps 没有拐点（那一轮是匀速爬坡不是台阶）；位置上报到 4000 次/秒没有硬拐点，先吃紧的是 gateway；1.2 万名骑手下每秒 20 单正常、每秒 40 单垮了，卡在“订单事件到建立派单”约每秒 13 单，查配送进展的轮询又把 gateway 到 location 的 128 个并发占满，骑手上报被挤成 503。没有数据不一致。
- 集群现在：gateway 是平常的配置（骑手的路由经入口是 404）；location 的库里是 10 万家门店、5 万名骑手，其中 936 名被没送完的单占着；看板 `location` 已下发。本机依赖 `make up` 起着。
- 等主人定的：①要不要改那两处（建立派单的吞吐、并发上限按方法分或给轮询退避），改之前要先查写库为什么 300 多毫秒；②清 `location_db` 里压测留下的派单和占用；③两个故障实验的做法；④未提交的改动要不要提交。
- 没查出来的：gateway 滚动后入口 40 秒左右的 503（四次都有）；第 2 轮 2 万名骑手时那 72 个 503。写库慢查到了：提交排在两块共用的虚拟盘的 fsync 后面（“写库为什么慢”一条）；压测留下的派单和占用已经清了。
- 待改的小问题：`nearby.js` 汇总里各半径档的次数显示 0；`rider.js` 在 `ORDER_RATE=0` 时“取单耗时”显示 0；location 的 CPU 申请 100m 和实际用量差一个数量级。

**2026-12-20 10:20 UTC（并行线，在 Mac mini 上，工作树 `.claude/worktrees/phase-10b-cluster`，分支 `worktree-phase-10b-cluster`）**

- 做了：location 上了集群并冒烟通过（清单、步骤、结果、回退都在上面“上集群”那一项下面，已勾）。**改动都没有提交**，主人说提交再提交；合进 `main` 之前集群上跑的配置只在这个工作树里有。
- 之后（到 11:00 UTC）：提交、开了 PR #41（CI 39 项全过）；`strimzi-cluster-operator` 挪到了 `k3s-server`；跑了一轮稳态压测和基线对延迟，持平（都记在“压测”那一项下面）。
- **下一步**（12-20 11:40 UTC 起分支 `phase-10-loadtest`，PR #41 已合并）：压测那一项已经细化成两步准备、三轮压测、两个故障实验（上面“压测”那一项下面），有三件事等主人定；定了之后先做“准备一”（不动集群）。
- **等主人定的**：`k3s-agent-1` 不在时 `k3s-agent-2` 的内存仍然差约 250Mi，要不要再处理。
- **`docs/PROGRESS.md` 的“集群现在”这条线不改，主线合并时要补的**：镜像多 location `4452d97-p4`（退回：gateway、order 的 values 删掉 `LOCATION_ADDR` 再部署）；`mysql-main` 多 `location_db`（迁移到 `00002`，备份带上了它），revision 39；命名空间 `redis` 多一个 `redis-geo`（Deployment，在 `k3s-server`）；网格里多 location 的路由、两条并发上限和访问控制 `location-callers`；入口对 `/api/v1/rider/` 答 404；Kafka 多 `dispatch.events`、消费组 `location.order-events`；`recon-hourly` 多一对 `dispatch`；库里有冒烟留下的 8 家门店、16 名骑手、一条已送达的派单和用户 88000004 的一笔已支付订单；**SKU 用到了 14346，下次从 14347 起**；`strimzi-cluster-operator` 在 `k3s-server` 上（release revision 5）。
- 知道的小毛病：gateway 滚动后入口那一分钟的 503（见上）；zsh 里循环变量别叫 `path`（它绑着 `PATH`，循环里所有命令都找不到）。

**2026-12-20：从这一天起阶段 10 的收尾（上集群、压测）是并行线，和阶段 8 的会话同时进行。**这条线的断点写在本节最上面，不改 `docs/PROGRESS.md` 的“上次做到哪”；并行的四条约定（各用一个检出、同一时刻只有一个会话动集群或发压、本机 compose 共用、共享的代码先在一边合进 `main`）在 `docs/PROGRESS.md`“当前状态”的“并行线”。接手时先核对两个工作节点的内存余量，上集群之前登记并问主人。

10b 和阶段 6a 并行，`docs/PROGRESS.md` 由 6a 的线（分支 `phase-6a`）更新，10b 的断点只写在这里。接手的 Agent 先读 `AGENTS.md`，再读这一节和 [设计 10b](../design/10b-lbs.md)。

**规矩**

- 分支 `phase-10b`，2026-12-03 从 `main`（`0ce73cc`）开的，在 MacBook 上做。MacBook 上没有 k6，“k6 在跑时不跑测试”在这里不适用；本机 compose 的依赖是起着的。
- **不碰集群**：集群的操作端是 Mac mini；2026-12-03 09:25 到约 17:25 UTC 那边在跑阶段 6 的基线（8 小时稳态压测加 20 个故障场景）。上集群那一步要等主人同意，并且在 Mac mini 上做。
- **不带配送信息的订单行为不能变**（设计 10b 第 1 节）：现有的压测、故障场景、阶段 6 的评测集都靠它。
- 不改 `docs/PROGRESS.md`（`main` 上的那份是旧的，新的在 `phase-6a` 上）。ADR 的号取之前先 `git fetch` 看 `origin/phase-6a` 用到了几号（0062 是它的）。
- 只在主人说提交时提交。2026-12-03 主人要求后提交了七个（`89c5131` 到 `b7a0eb0`：契约、location 的派单、order、gateway、recon、测试、文档），**没有推送**。

> **这一节里 2026-12-03 的钟点不可靠。** 做完派单时核对了系统时钟：是 07:12 UTC（15:12 +08）。下面三段原先标的“05:45 到 07:00”“07:40 到 09:10”“09:10 到 11:10”是估的，和这个时刻对不上，已经改成只标先后。上面“规矩”里基线的起止（09:25 到约 17:25 UTC）是从别处抄来的，同样没有核对过，可能是本地时间：**上集群之前以 Mac mini 上的实际状态为准，不要按这个钟点推算基线跑没跑完。**

**2026-12-03 第一段**

- 做了：准备那一项（`pkg/errx`、`pkg/otelx`、location 跟着改，`make lint test MODULES="$PWD/pkg $PWD/services/location"` 通过）；设计文档 10b 和 ADR-0064 的草稿；本文件 10b 的细化。
- 第一次跑 `make test` 时有一个包失败，输出被截掉了没有看到是哪个，原样重跑全过。和这次的改动（原因码常量换了个包、span 的辅助函数换了个包）看不出关系，像是 `PROGRESS.md` 里登记过的偶发失败之一，但**没有证据**。再遇到时把完整输出留下来。
- 设计 10b 第 9 节的八条主人都按建议定了。
- 之后：gateway 的两个只读路由做完（`GET /api/v1/stores/nearby`、`GET /api/v1/stores/{store_id}/deliverable`）。`deploy/envoy/gateway.yaml` 多一条到 location 的出站（15085，3 秒），compose 的 `envoy-gateway` 多发布这个端口（**容器要重建才生效**：`make up` 一次）；`scripts/run-local.sh` 多起 location。`make lint test MODULES=$PWD/services/gateway`、`make envoy-validate` 通过。
- 没配 `LOCATION_ADDR` 时：gateway 启动时把 `nearby_stores`、`delivery_check_query` 两个开关关上（`/degrade` 里看得到，请求在限流之前被挡），handler 里另有兜底。2026-12-19 起用 `degrade.Set.Absent` 关：开关同样是关的，但 `degrade.switch.off` 报 0，`DegradeSwitchLeftOff` 不为没部署的功能响（那天集群上 9 条一起响了）。`main.go` 里这几行没有单独的测试。
- **留下没做的**：
  - `scripts/e2e*`、`chaos.sh`、`bench.sh`、`fault.sh` 都 source `scripts/lib/sidecar.sh`，那里的 gateway 现在带着 `LOCATION_ADDR` 但没有人起 location：门店的两个接口在那些环境里答 503 `UNAVAILABLE`，别的接口不受影响。e2e 起 location、加门店的用例放在“端到端测试”那一项。
  - 两个接口沿用全局的 `X-User-Id`（和 `getStock` 一样）。附近的门店该不该允许不带用户号，没有定。
  - 响应里的距离和坐标是原样的浮点，没有舍入。
  - **收货坐标会不会进日志**：gateway 自己不记查询串（访问日志只有路由模板，有测试）。两处没有处理：集群入口的 Envoy 和网格的访问日志默认记完整的 URL；location 的错误消息里会写不合法的参数值，gateway 在 500 时把下游的错误消息记进日志。上集群那一步要看。下单的收货坐标在请求体里，没有这个问题。

**2026-12-03 第二段**

- 主人定了：设计第 9 节八条都按建议。
- 做了“下单带配送信息”那一项，改动在：`api/proto`（order、event、location 三个文件，`api/gen` 重新生成）、`pkg/errx`（`OUT_OF_DELIVERY_RANGE`、`STORE_MERCHANT_MISMATCH`）、`services/location`（`CheckDelivery` 带回门店的商家）、`services/order`（迁移 00005、`internal/store`、`internal/service/delivery.go`、`submit.go`、`service.go` 的 `advance`、`payment.go`、`cmd/order/main.go`）、`services/gateway`（规范和 `CreateOrder`）、`deploy/envoy/order.yaml`（到 location 的出站，15184，0.2 秒）、compose（`envoy-order` 多发布 15184）、`scripts/lib/sidecar.sh`、`scripts/run-local.sh`、`scripts/expand.sh`。
- 验证：`make lint test`（全仓库）和 `make envoy-validate` 通过。order 的测试在 `internal/service/delivery_test.go`（不带配送的订单不调 location、三种拒绝、五种问不到都放行、开关、调用方取消、幂等、商家不一致、日志里没有坐标）和归档、迁移的测试里。**没有做变异检查。**
- **没有跑的**：`make e2e`（本机的订单库 0、1 和边车容器没有起）；`scripts/expand.sh` 的改动；集群的网格配置（`deploy/cluster/mesh/`）里 order 到 location 的路由还没有写，在“上集群”那一项。
- **上集群时要注意的顺序**：order 要先于归档任务（`bin/archiver`）部署，归档会删 `order_delivery_N`，表是 order 启动时的迁移建的。
- 之后做完了派单，见下一段。

**2026-12-03 第三段（做完时是 07:12 UTC）**

- 做了“派单”那一项。改动在：`api/proto`（`location.proto` 加 `DispatchService` 和 `ReportRiderLocationResponse.has_dispatch`，`events.proto` 加 `DispatchEvent`；`api/gen` 重新生成）、`api/eventx`（`TopicDispatchEvents`、`GroupLocationOrderEvents`、两个编解码函数）、`pkg/errx`（`DISPATCH_NOT_FOUND`、`DISPATCH_NOT_OFFERED`）、`services/location`：迁移 `00002_dispatch.sql`（`dispatches`、`dispatch_attempts`、`riders.current_order_id`、`outbox`）、`internal/dispatch`（新包）、`internal/rider`（`busy.go`，上报和查附近两个 Lua 脚本，`Report` 的返回值从 `bool` 改成 `rider.Reported`）、`internal/service/riders.go`（给派单用的四个方法，走同一套开关和熔断器）、`cmd/location/main.go`（消费者、中继、三个后台任务、注册 `DispatchService`；新的环境变量 `KAFKA_BROKERS`、`KAFKA_PREFIX`）。
- 拟的数都是包里的常量（`internal/dispatch/engine.go` 开头）：接单时限 15 秒、总时限 10 分钟、半径 500 米翻倍到 4 公里、一次取 8 个候选、退避 1 秒翻倍到 15 秒、对账每 10 秒且不动 10 秒以内占上的。没有做成环境变量，压测要调时再加。
- 验证：`make lint test`（全仓库）通过。变异检查三个，都被抓到（设计 10b 第 11 节末尾）。
- **没有做的、没有跑的**：
  - `make e2e`、整套 `make run` 仍然没有跑。`scripts/run-local.sh` 起的 location 会继承 `KAFKA_BROKERS`、`KAFKA_PREFIX`，没有实际起来看过。
  - `scripts/e2e*`、`chaos.sh`、`bench.sh`、`fault.sh` 仍然没有人起 location。
  - gateway 还没有骑手的路由和 `GET /orders/{id}/delivery`：派单现在只能经 gRPC 用。
  - `recon` 没有核对“已支付的配送订单都有派单”；location 自己库里的两条不变量只在测试里查，运行时没有任务跑。
  - `dispatch.events` 没有消费者。派单失败之后订单仍然是已支付，没有退款。
  - 没有量过性能：匹配任务一轮最多 200 条、逐条串行（每条一次 Redis 查询加一到几个事务），高峰时一轮要多久不知道，留给压测那一项。
  - location 的 chart、集群网格里的配置都还没有（“上集群”那一项）；上集群时 location 要能连 Kafka。

**2026-12-03 第四段：gateway 的骑手路由和查配送状态**

- 七条路由（规范先行，`oas.gen.go` 重新生成）：`POST /api/v1/rider/location`、`POST /api/v1/rider/offline`、`GET /api/v1/rider/dispatch`、`POST /api/v1/rider/dispatches/{order_id}/accept|reject|complete`、`GET /api/v1/orders/{order_id}/delivery`。handler 在 `services/gateway/internal/httpapi/rider.go`。`make lint test MODULES=$PWD/services/gateway` 通过。
- 身份：中间件 `requireUser` 换成 `identify`，按路由表里的 `caller` 分流。骑手的路由校验 `X-Rider-Id`、`X-Rider-City`（缺了或不合法答 400），别的路由照旧校验 `X-User-Id`（401）。`caller` 和规范里每个接口的 `security` 有测试核对。
- 限流：按“用户加接口”的那一层在骑手的路由上改成按骑手号分桶（键的前缀 `rd:`），否则所有骑手落在同一个桶里。按地址的那一层没有动。
- 开关从 5 个变成 12 个（每条路由一个），`LOCATION_ADDR` 没配时启动就全关上。
- 实现时定的：下线、接单、拒绝、送达答 204 没有响应体；响应里的时间是 RFC 3339，上报请求里的 `reported_at_ms` 是毫秒；用户查配送进展时，骑手号只在已接单和已送达时给（派出去还没接的不给）；上报的请求体缺 `position`、`lat`、`lng` 答 400（不让它悄悄变成 (0, 0)）。
- **等主人定的两条**：
  1. **信任 `X-Rider-Id` 会泄露住址**。任何人遍历骑手号调 `GET /rider/dispatch` 就能拿到收货坐标，还能替别的骑手接单、拒绝、送达。`X-User-Id` 被冒用暴露的是订单，这里暴露的是人住在哪。这个项目没有登录，设计第 3 节写明了“不是鉴权”；要不要至少加一个接入层签发的令牌（或者在文档里把它列成“上生产前必须补”的一条），主人定。在定之前这些路由**不该暴露到集群的公网入口**。
  2. **压测时位置上报怎么过按地址的限流**。默认每个地址每秒 200 次，5 万名骑手从一个地址发出来会被挡掉九成九。设计第 3 节记了两个做法（对 `/rider/` 的路由不按地址而按骑手号限流；或者压测直接打 location 的 gRPC），倾向前一个；这是压测那一项动工前要定的。另外按骑手号限流让每次上报多一次限流 Redis 的调用，满载时是每秒一万多次。
- 记下来、现在不处理的：`X-Rider-City` 每次请求可以不一样（在 A 城上报、在 B 城下线，A 城会留一个最多 30 秒的影子）；派单号就是订单号（骑手看得到用户的订单号，一笔订单只能有一条派单）；接单不返回派单的内容（骑手端要再取一次）；`offer_expire_time` 是服务端的绝对时间（骑手端的时钟不准会算错剩余时间）；查配送进展时“还没付款或者事件没到”和“这一单不带配送”都是 404，客户端分不清该不该接着轮询；每条路由一个开关太细（单独关掉送达会让骑手卡在一单上）。

**2026-12-03 第五段：端到端测试**

- `scripts/e2e.sh` 多建 `e2e_location_db`，在起服务之前运行 `bin/location-e2e-seed`（新命令 `services/location/cmd/location-e2e-seed`，只给 e2e 用）：8 个互相隔约 11 公里的片区，每个片区一家门店、一个配送范围、两名骑手。片区之间比派单的最大半径远，用例可以并行、互不抢骑手。片区的常数在 seed 和 `test/e2e/delivery_test.go` 里各有一份，要一起改。
- 用例：附近的门店和能不能送；范围外下单被拒且库存没被占；下单到送达的整条路；拒绝之后改派给第二名骑手、旧轮次的接单被拒；不带配送的订单没有派单。
- `make e2e` 全过（主会话复跑了一遍，测试本身约 18 秒）。**之前一直没跑过的 `make e2e` 和“整套服务一起起来”这次都验了**；`make up` 也重建过容器，15085、15184 两个端口生效了。`scripts/expand.sh` 的改动仍然没有演练。
- e2e 没有覆盖的：15 秒不答复的超时改派、30 秒不上报算离线、`STORE_MERCHANT_MISMATCH`、派单失败（`NO_RIDER`）、location 不可用时放行。这些在各自包的测试里有。
- 看到一条没查的现象：location 退出时日志里有 `telemetry shutdown did not finish cleanly ... context deadline exceeded`。没有比过别的服务是不是也有。
- 集群上的 e2e（`scripts/cluster/`）没有动：上集群时要在测试 Job 之前灌数据、给 location 配 e2e 的库。

**2026-12-03 第六段：主人定的三条和 recon**

- 主人定了：
  1. 骑手身份现在不加令牌，文档里列成“上生产前必须补”，在那之前骑手的路由不暴露到集群的公网入口（写进了设计 10b 第 3 节和上面“上集群”那一项）。
  2. 压测怎么过按地址的限流：主人问直接打 location 的 gRPC 是不是更接近生产。答的是不是（生产里骑手走公网入口和 gateway，直接打 gRPC 绕过了限流、身份校验、编解码和边车）；建议走 gateway、每个骑手带不同的 `X-Forwarded-For`、gateway 配 `TRUSTED_PROXIES`，不改代码，按地址的限流照常工作；gRPC 那一轮作为可选的对照，量 location 自己的上限。**这个建议还没得到主人的确认。**
  3. `recon` 的核对现在在本机做，集群上以后和 10b 一起验。
- `recon` 多了一对 `dispatch`（`services/recon/internal/recon/pairs.go`）：左侧是热库里已支付并且有 `order_delivery` 的订单，右侧是 `location_db.dispatches`，比用户号和门店号。环境变量 `LOCATION_DSN`，`scripts/recon.sh` 已经带上。**不在默认的几对里**，要写 `-pairs dispatch`：集群上现有的 recon 不受影响。
  - 订单已支付而没有派单是“只在左”（`paid` 事件丢了、进了死信、location 的消费停住）；有派单而订单不是已支付是“只在右”。
  - 不比派单走到哪一步，也不比收货坐标（报告会打出差异行的列值，坐标是住址）。
  - **要带 `-since` 或 `-from` 跑，窗口短于归档的年龄**：`order_delivery` 不进冷库，已归档的配送订单在左侧没有行，全量跑时它们的派单会报成“只在右”。这是“`order_delivery` 不归档”那个决定的代价，当时没有想到。
  - 验证：`make lint test MODULES=$PWD/services/recon` 通过（八种改坏的情况）；对着 e2e 留下的库实跑了一遍（两笔配送订单，两边一致），手工删掉一条派单之后报出“只在左”一条。
  - 没有做的：常驻的核对（`watch-*` 那一类，报成指标）；location 自己库里的两条不变量（`Store.Violations`）仍然只在测试里跑。

**2026-12-03 第七段：模拟骑手的压测脚本**

- 主人同意：压测走 gateway，每个骑手和用户带不同的 `X-Forwarded-For`，gateway 配 `TRUSTED_PROXIES`。
- 改动：`test/k6/rider.js`（新场景，骑手和订单两路同时跑）、`test/k6/lib/`、`scripts/k6-local.sh`（场景 `rider`，数据文件挂进容器）、`test/k6/README.md`；`location-seed` 加 `-merchants`（商家数，压测时取很小的数让 SKU 配得上门店）、`-k6-out`、`-k6-stores`（导出 k6 读的骑手和门店），`gen.Config.Merchants`（0 时默认数据不变，有测试）。
- 怎么跑（细节在 `test/k6/README.md`）：`location-seed -merchants 2 -stores 2000 -riders 2000 -k6-out tmp/k6data/rider.json` → 起服务时 gateway 带 `TRUSTED_PROXIES=127.0.0.1,::1`（本机 k6 容器经 OrbStack 到 gateway，远端地址是回环）→ `DATA_FILE=... RIDERS=2000 ORDER_RATE=5 DURATION=150s scripts/k6-local.sh rider`。
- 本机的数（结果在 `tmp/k6/rider-proxy2/`，不入库）：
  - 不带 `TRUSTED_PROXIES`：约 47% 的请求被按地址限流。带上之后 0。
  - 上报 400 次每秒，全部被接受，p50 1.0 毫秒、p99 3.8 毫秒；取单 p99 3 毫秒。
  - 750 笔带配送的订单全部落库并付款；接单 790、拒绝 90、送达 806。
  - 付款到有人接单（抽样 154 笔）：p50 3.5 秒、p90 5.0 秒、p99 20.3 秒。中位数主要是“骑手下一次上报才得知”的等待（上报间隔 5 秒），长尾是被拒和不理的单等 15 秒超时改派。
  - `scripts/recon.sh -pairs dispatch -settle 30s`：两边各 818 行，没有差异。跑完库里没有骑手还被占着。
  - 这些数是 MacBook 上发压和服务同机跑的，只说明链路通、量级正常，**不能当容量数字用**。
- 发现的：
  - 骑手稀的地方订单找不到人：2000 名骑手分在 3 个城市，约 750 笔里有 1 笔 2 分钟还在 `PENDING`（4 公里内没有骑手）。符合设计（10 分钟后失败），但满载时骑手的密度要够，否则失败率是数据造成的。
  - 不带 `TRUSTED_PROXIES` 的那次有 13 个脚本不认识的原因码（记成 `OTHER`），在支付、接单、送达上；**没有追查是什么码**。带上之后没有再出现。
  - 后台起的 `scripts/run-local.sh` 收到 `INT` 不退出，要用 `TERM` 停，否则旧的一套服务还占着端口（子 Agent 因此白跑了一轮）。写进了 README。
  - 本机的订单库现在是 4 个（之前的扩容演练留下的），起服务和跑 recon 要带 `ORDER_DBS=4`。
- 场景失真的地方（读结果时要记着）：骑手只在原地附近抖动，不去门店也不去收货地址；送达固定 20 秒（真实是十几到几十分钟），骑手被占的时间短得多，派单偏乐观；所有骑手一直在线；接、拒、不理是固定的比例；收货地址都在门店 80 米以内。
- 在集群上跑还缺的（都没有做）：`scripts/cluster/k6.sh` 的场景名单和变量名单要加 `rider` 这一组，数据文件要带到发压机上；集群的 `location_db` 要用同一个种子和规模灌（否则骑手号和门店号对不上）；SKU 用 3001（商家 3，库存够），`-merchants 3`；集群的 gateway 要信任入口的地址，并且要核对入口的 Envoy 对客户端自己写的 `X-Forwarded-For` 是追加还是覆盖；5 万名骑手是每秒 1 万次上报，发压机要原生跑 k6。

**10b 在本机能做的到这里做完了。** 剩下三项（上集群、压测和故障实验、可选的批量匹配）都要在 Mac mini 上、等阶段 6 的基线和判分做完、先问主人。改动已经提交在 `phase-10b` 上，没有推送。

### 10d 做下来补的（2026-12-26，SSE，每条都有代码或者测试对应）

- **长连接放在最外面一层，里面的每一跳保持一问一答**：gateway 对 location 开流的话，每条流在边车眼里是一个一直在途的请求，并发上限（128）就成了“最多多少人在看”，而且和别的方法抢；那一跳的时限也得关掉。把连接停在 gateway，后面攒成批去问，1 万个人在看是每秒 25 次调用，原来轮询是每秒 2000 次。
- **推“状态”和推“事件”是两种设计**：推的是整份现在的状态，就不需要序号、历史和 `Last-Event-ID`，重连重新给一份就行；慢的客户端也不用排队，每条连接一个格子，新的覆盖旧的。推的是“发生过的事”（消息、流水）才需要续传和有界的队列。先问清楚客户端漏掉中间几份有没有损失。
- **多副本的扇出不一定要发布订阅**：每个副本只管自己手里的连接、自己去问，副本之间没有共享状态。能这样做的前提是“问”足够便宜（攒成批），而且数据源是可以随时问的最新值（位置索引、订单行），不是只来一次的消息。
- **广播的人不能等任何一个听的人**：hub 往连接上交东西是“改一个格子、往容量 1 的通道里塞一个信号，塞不进就算了”，从不阻塞；真正的写在每条连接自己的协程里，有写的时限。否则一个不收数据的客户端会卡住所有人。
- **长连接要有自己的舱壁**：入口对 gateway 的在途请求上限是 1024，一条开着的流就是一个在途请求。合在一起的话一千个人开着追踪页，下单就被入口拒绝。单独一条路由规则就是单独一个上游集群，上限各算各的。
- **超时要一层一层过一遍**：入口的请求超时（5 秒，对这条规则关掉）、入口的流空闲超时（60 秒，所以要心跳）、gateway 自己的总时限中间件（5 秒，这条路由跳过）、`http.Server` 的写超时（没配；自己在每次写之前设、结束时清）、优雅退出（`Shutdown` 会等流，所以先断流）。漏一层的表现都是“连上几秒就断”或者“发版卡住”。
- **连接要定期换**：扩容之后旧连接不会自己挪到新副本上，限流和开关也只在建立时过一遍。每条连接 10 分钟上下（带抖动）主动断一次，靠客户端自己重连重新分布。重连的间隔也要带抖动，一个副本退出时它上面的连接是一起断的。
- **下游不通时不要断开长连接**：断了它们会一起重连，而重连的第一步就是去问那个下游，正好打在它恢复的时候。留着连接、告诉客户端“暂时没有更新”，恢复后先说恢复、再给状态。
- **`EventSource` 的三个坑**：带不了自定义的请求头（身份要靠 cookie 或者前面的接入层）；遇到非 200 不会自己重连（所以建立之前的拒绝要答普通的错误，客户端退回轮询）；服务端正常关连接它会当成断线重连（所以“看完了”要发一个 `end` 事件让客户端自己关）。
- **写的时限设在连接上，连接会被下一个请求复用**：`SetWriteDeadline` 设的是底下那条 TCP 连接的，流结束后不清掉，keep-alive 上的下一个请求会在几秒后写失败。测试是“流结束后等过时限，在同一条连接上再发一个请求”，并且核对连接确实是复用的。

### 10d 之后查清的两件（2026-12-26）

- **入口滚动时的 41 秒 503**：Envoy Gateway 按“规则在路由里的序号”给上游集群起名；路由里多一条或少一条规则，通往服务的那条序号就变，入口的 Envoy 看到的是一个全新的集群。没有走过流量的集群，健康检查失败之后要等 `no_traffic_interval`（60 秒）才重试，而滚动中新副本的第一次检查都落在进程开始监听之前。所以“改路由”和“滚动”同时发生时有约 40 秒没有健康的上游。顺带发现盯着 `rule/0` 写死的告警从那天起是瞎的。见 [ADR-0054](../adr/0054-ingress-connect-timeout-and-active-health-check.md) 的第二个补充。教训：排查间歇的故障，先找“这次和没出事的那次差在哪”（12-25 的两次滚动没有改路由，所以没有复现）。
  - **路由这一处 2026-12-25 19:55 UTC 下发了**（主人同意的第一步，只动路由）：从 `post-10d-optimizations` 用集群上现有的镜像 `e50dbfc-p4` 跑 `services.sh deploy gateway`，事先比过 `helm get manifest` 和渲染结果，只差路由里两条规则的先后；脚本顺带应用的优先级、网格规则、访问控制事先 `kubectl diff` 过，没有差异。`helm upgrade` 用了 2 秒，没有滚动 Pod（两个副本还是 4 小时前的）。从操作端每秒一次经入口的请求，前后 240 秒全是 200；`/api/v1/rider/location` 仍然是 404；Prometheus 里 `rule/1` 的请求数停了，`rule/0` 接上，3 分钟里两个名字下都只有 2xx；告警表达式里的分母重新有数（每秒 2.6）。待命的那个 Envoy 在 `rule/0` 上没有走过流量，下一次 gateway 滚动时它那 40 秒的窗口还在。
- **“等了 50 毫秒没等到”不等于“丢了”**：风控的拒绝留痕同步等 50 毫秒，等不到就交给后台接着发。原来在放弃等待的那一刻就记成“只剩日志这一份”，告警响了，去库里一查两条都在。改成后台那次发送有了结果才定性（`sent_late` 或者 `logged`）。等的人和发的人谁来报结果，用一次原子的比较交换定，测试里两边各赢过。
