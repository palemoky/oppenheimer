# 10a 设计：LBS 的独立部分

状态：**主人 2026-11-30 确认，第 9 节的六件事都按建议定了。** 开发在 MacBook 上做（主人定的，避免和 Mac mini 上的压测抢资源）。

本文是阶段 10a 的实现规格。阶段 10 的场景是同城即时配送（理由在 [计划文件](../plan/phase-10-lbs.md)）。10a 只做不碰现有服务的部分，和 4b 的故障实验并行；接入下单链路、派单、上集群在 10b。空间索引的取舍见 [ADR-0046](../adr/0046-spatial-index.md)。

## 1. 范围

| 10a 做 | 10b 做（4b 的带负载实验做完之后） |
|---|---|
| location 服务（只有 gRPC） | gateway 的路由（先改 OpenAPI） |
| 附近的门店，几种空间索引的对比 | 下单时校验配送范围、降级开关 |
| 配送范围判断（点在多边形内） | 派单（骑手的占用与释放、改派） |
| 骑手位置上报、位置索引、过期清理 | 上集群、压测、故障实验 |
| 模拟数据生成器、本机基准 | 地理围栏、按地理位置分片 |

10a 期间不改的：`services/` 下现有的服务、`pkg/`、`api/openapi/gateway.yaml`、`deploy/cluster/`、`chaos/`。`deploy/compose/docker-compose.yml` 只加 `redis-geo` 一个服务。

**10a 结束时的样子**：`services/location` 在本机能起来，三组接口有测试和基准，没有任何服务调用它。

## 2. 服务和接口

新模块 `services/location`，布局照 `services/inventory`。proto 在 `api/proto/oppenheimer/location/v1`。

| 接口 | 用途 | 读写 |
|---|---|---|
| `NearbyStores(lat, lng, radius_m, limit)` | 附近的门店，按距离升序 | 读 MySQL（或对比用的别的索引） |
| `CheckDelivery(store_id, lat, lng)` | 收货地址在不在门店的配送范围里 | 读进程内的缓存 |
| `ReportRiderLocation(rider_id, lat, lng, reported_at)` | 骑手上报位置 | 写 Redis |
| `SetRiderOffline(rider_id)` | 骑手下线，立刻从索引里去掉 | 写 Redis |
| `NearbyRiders(lat, lng, radius_m, limit)` | 附近在线的骑手，10b 的派单用 | 读 Redis |

约束：

- `radius_m` 上限 10 公里，`limit` 上限 100，超过的答 `INVALID_ARGUMENT`。没有上限的半径查询等于全表扫描。
- 坐标用 WGS84 的度，`double`。纬度不在 ±90、经度不在 ±180 以内的答 `INVALID_ARGUMENT`。
- 距离用球面直线距离（haversine），不接路网。
- 指标的标签只有结果、原因码和索引的种类；坐标、门店号、骑手号放在 span 上。

## 3. 数据

| 表 | 主要的列 | 说明 |
|---|---|---|
| `stores` | `id`、`merchant_id`、`city_id`、`lat`、`lng`、`geohash`、`h3_cell`、`pos`（`POINT SRID 4326`） | 一张表带三种索引用的列，几种做法对着同一份数据比 |
| `delivery_zones` | `store_id`、`version`、`vertices`（JSON 的顶点数组）、外接矩形的四个数 | 一个门店一个多边形；`version` 每次变更加一 |
| `riders` | `id`、`city_id`、`status` | 只有身份，**位置不进 MySQL** |

- `stores` 上三个索引：`geohash` 的普通索引、`h3_cell` 的普通索引、`pos` 的空间索引。
- 库用本机 compose 的 `mysql` 实例，新建 `location_db`。不分片（门店的量级是十万）。

**模拟数据**（生成器在 `services/location/cmd/seed`）：

- 3 个城市，共 10 万家门店、5 万名骑手。数量是我拟的，可改。
- 位置按“商圈”聚集：每个城市若干个中心点，门店按到中心的距离呈正态分布，另有一成均匀撒在全城。均匀分布测不出格子的倾斜。
- 配送范围是以门店为中心的不规则多边形（6 到 12 个顶点，半径 2 到 5 公里，带凹的）。
- 随机种子固定，同一个种子生成同一份数据，基准才能重复。

## 4. 附近的门店

同一个接口后面放几种实现，用配置选一种对外服务，其余的只在对拍测试和基准里跑。

```go
type StoreIndex interface {
    Nearby(ctx context.Context, center Point, radiusM float64, limit int) ([]StoreHit, error)
}
```

| 实现 | 做法 | 角色 |
|---|---|---|
| 全表扫描 | 每家门店算一次距离 | 对拍的基准，不对外 |
| GeoHash 前缀 | 按半径选格子的长度，查中心格和周围 8 格（`geohash LIKE 'xxxxx%'` 共 9 个前缀），再按真实距离过滤 | **主实现（提议）** |
| MySQL 空间索引 | 外接矩形走 R 树（`MBRContains`），再用 `ST_Distance_Sphere` 过滤 | 对比 |
| H3 | 按半径选分辨率，`gridDisk` 取中心格周围的格子，`h3_cell IN (...)`，再按距离过滤 | 对比 |
| Redis GEO | 门店也写一份进 Redis，`GEOSEARCH` | 对比 |

所有实现都是两步：先用索引取出一个比圆大的候选集，再按真实距离过滤、排序、截断。索引只决定候选集有多大。

**GeoHash 自己写，不用库**：编码、解码、求相邻格子加起来几十行，是这个阶段最该弄懂的部分。`mmcloughlin/geohash` 的最新版是 2020 年的 v0.10.0，只拿它在测试里对拍。

**正确性**：对拍测试用固定种子生成几千个查询，每种实现的结果和全表扫描逐项相同。专门的用例：

- 查询点紧挨着格子的边、格子的角。
- 跨赤道、跨 180 度经线、高纬度（GeoHash 的格子在高纬度变窄）。
- 半径恰好等于一个格子的边长。
- 门店恰好在半径上。

**基准**（`b.Loop()`，在 MacBook 上跑，结果里写明机器；和 Mac mini、集群上的数不能直接比）：四种实现在同一份数据上量查询延迟的 p50 和 p99、候选集的大小、索引占的空间。半径取 500 米、3 公里、10 公里；查询点分商圈中心和郊区两种。结果填进 ADR-0046。

## 5. 配送范围判断

- 射线法判断点在多边形内，先用外接矩形挡掉大部分。把经纬度当平面坐标：配送范围只有几公里，误差远小于一米，写进注释。
- 点落在边上算在范围内，这一条有专门的测试。
- 多边形全部放在进程内（10 万个多边形，每个十来个顶点，约几十 MB，动工时量）。**判断不做任何 I/O**，目标是进程内 p99 在 100 微秒以内，这样 10b 接进下单链路时只多一次 gRPC 往返。
- **失效**：每 5 秒按 `version` 增量拉一次变更。变更后最多 5 秒内，不同副本的答案可能不一样。10b 接入时要看这个窗口对下单意味着什么（范围缩小后的 5 秒里仍然接了范围外的单），在那里定要不要让变更带生效时间。
- 测试是表驱动的：凸的、凹的、点在顶点上、点在边上、射线正好穿过顶点、退化的多边形（少于 3 个点、自相交的拒绝入库）。

## 6. 骑手位置上报

**只保留最新值，直接写 Redis，不经过 Kafka，不留轨迹。**

- 最新值的覆盖是幂等的，丢一次上报，几秒后的下一次就补上了。
- 经过 Kafka 会多出延迟和乱序，派单看到的位置更旧，而换来的“不丢”在这里没有价值。
- 轨迹（计费、回放）是另一条链路，那时再让上报另发一份到 Kafka。10a 不做。

**Redis 里的结构**（每个城市一组键，键名带 `{city}` 的哈希标签，以后上 Cluster 时同一个城市的键在一个 slot）：

| 键 | 类型 | 内容 |
|---|---|---|
| `rider:geo:{city}` | GEO（有序集合） | 骑手号 → 位置 |
| `rider:seen:{city}` | 有序集合 | 骑手号 → 上报的时间戳 |

一次上报是一个 Lua 脚本，原子地做三件事：

1. 读 `rider:seen` 里这个骑手的时间戳，上报的时间戳不比它新就丢掉（乱序、重复的上报）。
2. `GEOADD` 更新位置。
3. `ZADD` 更新时间戳。

**过期**：有序集合的成员不能单独设 TTL，所以分两层。

- 查询时过滤：`NearbyRiders` 取出候选之后，用 `rider:seen` 去掉超过 30 秒没有上报的。**正确性靠这一层**，不靠清理任务跑得及时。
- 后台清理：每 10 秒用 `ZRANGEBYSCORE` 找出过期的，从两个键里一起删。它只管不让键无限变大。
- `SetRiderOffline` 立刻从两个键里删。

**Redis 实例：新开一个 `redis-geo`**（不持久化、`noeviction`）。

- 不放进 `redis`（闸门）：它开着 AOF，位置上报是持续的高频写入，会拖慢库存闸门。闸门的停顿和 order 的 300 毫秒时限本来就挨得近（4b 查过）。
- 不放进 `redis-cache`：它是 `allkeys-lru`，内存紧的时候整个城市的位置键可能被一次淘汰掉。
- 位置丢了不用恢复，骑手几秒内会重新报上来，所以不持久化。

这要在 `deploy/compose/docker-compose.yml` 里加一个容器（主人同意了）。Redis 的版本和另外两个实例用同一个镜像。

**Redis 不可用时**：上报和 `NearbyRiders` 答 `errx.Degraded`（`FAILED_PRECONDITION` 加原因码），不答 `UNAVAILABLE`；用 `pkg/breaker` 熔断，`redisx.OpenLazy` 让它挡不住启动。`NearbyStores` 和 `CheckDelivery` 不依赖 Redis，照常服务。

**基准**：5 万名骑手每 5 秒上报一次是每秒 1 万次写。量上报的吞吐和延迟、同时有上报时 `NearbyRiders` 的延迟、键占的内存。

## 7. 依赖的库

| 库 | 版本 | 用在哪 | 查到的 |
|---|---|---|---|
| `uber/h3-go` | v4.6.0 | H3 的对比实现 | 发布页标着最新。发布说明里写主包从这一版起是纯 Go 的实现，不再要 cgo。**导入路径和要求的最低 Go 版本没有核对**，引入时看它的 `go.mod` |
| `mmcloughlin/geohash` | v0.10.0（2020-04-03） | 只在测试里对拍自己写的 GeoHash | pkg.go.dev |
| `golang/geo`（S2） | 不引入 | — | 没有正式的版本号，只有伪版本（最新 2026-11-06）。S2 和 H3 在这里回答的是同一个问题，只留 H3 |

版本在引入的那一步登记到 `docs/infra/versions.md`。

## 8. 复用现有的东西

`pkg/app`（启动和停止）、`pkg/otelx`（`Setup`、指标）、`pkg/grpcx`、`pkg/mysqlx`（`OpenLazy`、迁移）、`pkg/redisx.OpenLazy`、`pkg/breaker`、`pkg/errx`；测试用 `pkg/testdb`、`pkg/testredis`。

**一处要动 `pkg/` 的**：降级的原因码如果登记在 `pkg/errx` 里，location 的两个新原因码要加进去。这一步不在 `phase-10a` 上做，写到那里时停下来，在 4b 的线上加。

## 9. 主人定了的（2026-11-30，六条都按建议）

1. **主实现用 GeoHash 前缀**，其余三种只做对比。理由和放弃了什么在 ADR-0046。基准的结果如果和预期相反（见 ADR 的“什么时候重新评估”），回来改。
2. **骑手位置只留最新值、直接写 Redis、不经过 Kafka、不留轨迹**（第 6 节）。
3. **新开 `redis-geo` 容器**，并允许 10a 改 `deploy/compose/docker-compose.yml`（只加这一个服务）。不同意的话，退一步是放进 `redis-cache` 并接受被淘汰的风险。
4. **数据规模**：3 个城市、10 万家门店、5 万名骑手、每 5 秒上报一次。
5. **S2 不做**，只用 H3 代表“格子编号”这一类。
6. **配送范围变更后最多 5 秒不一致**，10a 先这样，10b 接入下单时再看要不要收紧。

## 10. 步骤

和计划文件里 10a 的 checkbox 一一对应。

1. 本文和 ADR-0046 经主人确认（2026-11-30 做完）。
2. proto、模块骨架、迁移、`go.work`；数据生成器。
3. 附近的门店：全表扫描和 GeoHash，对拍测试；再加另外三种实现和基准。
4. 配送范围判断。
5. 骑手位置上报、过期清理、`NearbyRiders`。
6. 基准的数字填进 ADR-0046，面试考点补进计划文件，写 10b 要接的点。
