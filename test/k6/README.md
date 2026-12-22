# k6 压测脚本

对网关的对外接口做压测（订单的 8 个接口，加上骑手和配送的接口，见“rider 场景”；位置的两个读接口见“nearby 场景”）。k6 固定 v2.4.0，本机用 Docker 镜像 `grafana/k6:2.4.0` 跑，不需要装 k6。

## 运行

```sh
# 本机（网关在 127.0.0.1:8080，容器里自动换成 host.docker.internal）
RATE=30 DURATION=20s scripts/k6-local.sh order
FLASH_SKU=1001 RATE=50 DURATION=20s scripts/k6-local.sh flash
BATCH_ID=2 RATE=100 DURATION=10s scripts/k6-local.sh claim
BATCH_ID=2 SKUS=1001 RATE=20 DURATION=30s scripts/k6-local.sh couponorder
RATE=50 DURATION=20s scripts/k6-local.sh mixed
A_RATE=200 B_RATE=50 DURATION=20s scripts/k6-local.sh ratelimit

# 阶梯：每档 3 分钟
STAGES=100:3m,125:3m,156:3m scripts/k6-local.sh order

# 额外参数原样传给 k6
scripts/k6-local.sh order --quiet
```

## 在集群上跑（发压机）

```sh
SKUS=3001 RATE=30 DURATION=20s make k6 SCENARIO=order     # 等价于 scripts/cluster/k6.sh order
```

`scripts/cluster/k6.sh` 把本目录 rsync 到发压机（Mac mini，ssh 别名 `mini`）的 `~/oppenheimer-k6/scripts/`，在上面原生运行 k6（调高 `ulimit -n`，用 `caffeinate` 防睡眠），`BASE_URL` 默认 `http://$LB_GATEWAY_IP`、`HOST_HEADER` 默认 `api.oppenheimer.test`，其余环境变量和上面一致。结果拉回 `tmp/k6/<RUN_ID>/`，结构相同，`conditions.txt` 里多记发压机的主机、系统、`ulimit -n` 和网络接口。发压机走 Wi-Fi 时终端会有醒目提示：客户端延迟不可信。Ctrl-C 会让发压机上的 k6 收尾退出，结果照常拉回。

指标同时 remote write 到集群的 Prometheus（`-o experimental-prometheus-rw`，经入口的 `/api/v1/write`），每条序列带标签 `testid=<RUN_ID>`；趋势类指标按 `K6_PROM_TREND_STATS`（默认 `p(50),p(95),p(99),max`）各输出成一条序列，如 `k6_http_req_duration_p99`。`K6_PROM=off` 关掉。

结果在 `tmp/k6/<RUN_ID>/`：

- `summary.json`：k6 的完整汇总（含自定义指标、阈值结果、`load_config`）
- `orders.jsonl`：每个被受理的订单一行，`{"run","user_id","order_id","idempotency_key","sku_id","quantity","accepted_at"}`，行数等于受理数
- `conditions.txt`：这次运行的环境变量、k6 版本、开始和结束时间（UTC）、k6 退出码
- `k6.log`：终端输出（含简短汇总）

阈值不通过时 k6 退出码是 99，包装脚本原样返回。

## 环境变量（都有默认值）

| 变量 | 默认 | 含义 |
|---|---|---|
| `BASE_URL` | `http://127.0.0.1:8080` | 网关地址 |
| `HOST_HEADER` | 空 | 要带的 `Host` 头，集群上用 `api.oppenheimer.test` |
| `RUN_ID` | `<开始时间UTC>-<场景名>`，如 `20261117T150600-order` | 运行号；进幂等键、`X-Load-Run` 头、结果目录名 |
| `USER_BASE` | 549755813888（2^39） | 用户号 = `USER_BASE + [0, USER_COUNT)` |
| `USER_COUNT` | 1000000 | 用户数 |
| `SKUS` | `1001,1002` | 逗号分隔的 SKU |
| `MERCHANTS` | `1,2` | 逗号分隔的商家号（混合场景查商家订单列表用） |
| `RATE` | 20 | 每秒到达（开始）的迭代数 |
| `DURATION` | 30s | 持续时间 |
| `STAGES` | 空 | 阶梯，如 `100:3m,125:3m,156:3m`（速率:时长）；给了就用 ramping-arrival-rate，`RATE`/`DURATION` 不再起作用 |
| `MAX_VUS` | 峰值速率 x 2（至少 50） | 虚拟用户上限 |
| `PRE_VUS` | 峰值速率 / 2（至少 20） | 预分配的虚拟用户数 |
| `POLL_INTERVAL_MS` | 200 | 轮询订单状态的第一个间隔 |
| `POLL_BACKOFF` | 2 | 每次轮询之后间隔乘以它；1 是固定间隔（2026-11-21 之前的轮次是固定 100 毫秒，要和它们比时用 `POLL_INTERVAL_MS=100 POLL_BACKOFF=1`） |
| `POLL_MAX_INTERVAL_MS` | 2000 | 间隔的上限。收到 429 时另外至少等 `Retry-After` |
| `POLL_TIMEOUT_MS` | 10000 | 轮询超时，从受理算起 |
| `PAY_RATIO` | 0.5 | order 场景：落库成功后支付的比例 |
| `CANCEL_RATIO` | 0.2 | order 场景：取消的比例（其余不动，等超时关单） |
| `REQ_TIMEOUT` | 10s | 单个请求的超时，超时算失败 |
| `FLASH_SKU` | 必填 | flash 场景抢的 SKU |
| `RAMP` | 5s | flash 场景速率从 0 升到 `RATE` 的时间（给了 `STAGES` 时不起作用，按阶梯走） |
| `BATCH_ID` | 必填 | claim、couponorder 场景领的批次 |
| `DUP_RATIO` | 0 | claim 场景：这一比例的迭代用上一个迭代的用户号、带不同的幂等键（同一个人几乎同时点两次） |
| `CLAIM_RETRIES` / `CLAIM_RETRY_BASE_MS` | 2 / 200 | claim 场景：5xx、超时之后带同一个幂等键最多再试几次；退避的基数（每次翻倍，带抖动）。找容量拐点时设 0，发出去的量才等于 `RATE` |
| `QUANTITY` | 1 | couponorder 场景：每单买几件 |
| `SETTLE_DELAY_MAX` | 0 | couponorder 场景：落库之后随机等 0 到这么多秒再支付或取消；等的时候占着虚拟用户，`MAX_VUS` 至少 `RATE` × 它 ÷ 2 |
| `ZIPF_S` | 1.1 | mixed 场景的 Zipf 指数 |
| `A_USERS` / `A_RATE` / `B_RATE` | 10 / 500 / 50 | ratelimit 场景：A 组用户数、A 组合计速率、B 组速率 |

**用户号范围限制**：`USER_BASE + USER_COUNT` 不能超过 2^40（1099511627776）。对账工具把用户号 >= 2^40 的订单当作造数排除，超出的话压测的订单不会被对账。脚本（`lib/config.js` 和 `k6-local.sh`）会直接报错退出。

## 约定

- 全部是开环：按到达速率发起迭代，虚拟用户只是上限。如果虚拟用户不够，k6 会丢弃迭代（`dropped_iterations`），汇总第二行会显示，并标出“结果不可当作目标速率下的结果”。出现时调大 `MAX_VUS`。
- 幂等键 `lt-<RUN_ID>-<虚拟用户号>-<序号>`，全局唯一。每个请求带 `X-Load-Run: <RUN_ID>`。
- 失败 = 5xx、超时、连接错误，以及意外的 400/401/404。2xx、409、429 是预期结果，不进 `http_req_failed`，按原因码计入 `lt_reason`。
- 请求的 `name` 标签是 operationId（`createOrder` 等），URL 不进标签。
- 阈值：`http_req_duration{name:createOrder}` p99 < 200ms；`http_req_failed` 比例 < 0.1%。
- 带 `count>=0` 的阈值是占位：k6 只为有阈值的子指标（带标签的指标）统计，加上它们才能在汇总里看到按原因码、按接口的计数。它们永远通过，汇总输出里不显示。

## 自定义指标

| 指标 | 含义 |
|---|---|
| `lt_accept_ms` | 受理耗时：下单请求本身（只记 202） |
| `lt_landing_ms` | 落库耗时：从下单返回到轮询看到订单离开 `creating`。精度受轮询间隔限制（偏大；间隔退避之后落库越慢偏得越多，最多 2 秒），落库耗时以服务端的指标为准 |
| `lt_create` | 下单请求总数（不论结果） |
| `lt_reason{reason}` | 非 2xx 或失败的原因码计数；取值是 `lib/metrics.js` 里 `REASONS` 的有限集合，不认识的记 `OTHER` |
| `lt_accepted` / `lt_landed` / `lt_order_failed` | 受理 / 落库成功（`pending_payment`）/ 落库失败（`failed`） |
| `lt_paid` / `lt_cancelled` | 支付被受理（202）/ 取消成功（200） |
| `lt_poll_timeout` | 轮询超时仍是 `creating` |

## 场景量的是什么

- **order 普通下单**：一次购买的完整链路：受理耗时、落库耗时、落库成功率，支付和取消的可用性。每个迭代含轮询，迭代时间约等于落库耗时，所需虚拟用户数约为 速率 x 迭代时间。
- **flash 秒杀**：单个 SKU 上的热点：先查库存再下单，受理和落库的数量，库存不足（`INSUFFICIENT_STOCK`）的数量，闸门和落库在突发流量下的表现。汇总末尾有“秒杀”一行。
- **mixed 混合读写**：读写混合权重（文件顶部常量：查库存 50、查订单 25、订单列表 10、商家订单列表 5、下单 8、支付 2），用户和 SKU 按 Zipf 分布，少数用户和商品被反复访问，看热点上的限流（`RATE_LIMITED`，包括 `hot` 维度）和读名额（`READ_BUSY`）。不轮询。查订单、支付用本虚拟用户最近受理的 20 个订单；没有可用的时退化成下单。支付只选受理超过 1 秒的订单，避免打到还没落库的订单上。Zipf：SKU 这类小集合预先算好累积分布；用户（默认 100 万）用连续分布的反函数近似，免得每个虚拟用户背一张几 MB 的表。
- **claim 抢券**：所有人领同一个批次。第 i 次迭代的用户是 `USER_BASE + (i mod USER_COUNT)`：迭代数不超过 `USER_COUNT` 时每个人只来一次（批次总量给够，量到的是“每个请求都是一次写入”的吞吐）；超过之后转回来的人按每人限领得到 `COUPON_CLAIM_LIMIT_REACHED`。领完之后的请求得到 `COUPON_SOLD_OUT`。5xx 和超时按接口规范带同一个幂等键重试。汇总末尾有“抢券”一行；`lt_claim_ok_ms` 只记领到的那一次请求（409 走的路短得多，混在一起看不出写入的耗时）。批次用 `coupon template`、`coupon batch` 两个子命令建。gateway 按地址的限流要关掉（本机 `RATE_LIMIT_IP=off make run`，集群上 `LOADTEST=1` 部署 gateway）。发完之后的核对：`recon -pairs coupon` 的计数核对（配额账、张数、每人已领数、不超过总量）。
- **couponorder 领券、用券下单、支付或取消**：给券服务的故障实验（切断券服务的库或 Kafka）当背景流量。一次迭代是一个新用户（`USER_BASE + (迭代序号 mod USER_COUNT)`）：领一张 `BATCH_ID` 的券，带它（`user_coupon_id`）买 `QUANTITY` 件、SKU 从 `SKUS` 里均匀挑，轮询到落库，然后按 `PAY_RATIO`（默认 0.5）支付（券核销），其余取消（券退回）；不做 `CANCEL_RATIO` 那种“不动等超时”的分支。速率用 `RATE`、`DURATION`、`STAGES`、`RAMP`，和 claim 一样。**前提由调用方保证**：SKU 单价 x `QUANTITY` 要达到券的门槛（否则订单落库时变成 `failed`，券不受影响，汇总里记为 `poll/failed`），批次的券要够每次迭代一张（领不到时记为 `claim` 步的 `status_409`）。汇总里的“流程”一行是各步的成功数，“失败 <步>”一行按有限的结果类别（`status_409`、`status_5xx`、`timeout`、`failed`、`poll_timeout` 等）计数，不带任何用户号、订单号、券号。故障实验里请求失败是预期的，所以阈值只放宽到 `http_req_failed < 100%`，不拿它判通过；通过与否看事后的对账（券用了订单没成、订单取消了券没退都不应出现）。gateway 按地址的限流要关掉（同 claim）。
- **ratelimit 限流验证**：A 组（`A_USERS` 个用户合计 `A_RATE`/s）远超单用户限额，B 组（`B_RATE`/s，大量用户）正常。指标按 `load_group=A/B` 拆开。汇总里每组有：下单请求数、受理比例、`RATE_LIMITED` 比例、`BACKLOGGED` 比例、下单耗时和受理耗时。看 A 组被限流的比例，以及 B 组的耗时和成功率是否被 A 组拖累。两组都只下单、不轮询。

## 订单号清单怎么出来的

k6 脚本不能写文件（`handleSummary` 只能在结束时写一次）。办法：下单被受理时 `console.log` 一行 JSON，运行时用 `--console-output=/out/console.log` 把 console 输出写到文件（用 `--log-output=file=...` 也行，但它混着 k6 自己的日志，这里用专门的 console 输出）。k6 2.4 写出的每行是 logfmt：`time=... level=info msg="<转义的 JSON>"`，包装脚本用 `jq` 取出 `msg` 还原，写成 `orders.jsonl`；清单以外的 console 输出（如果有）留在 `console-other.log`。

开销：每个受理的订单一次 `console.log`，由 k6 写文件，每条约 250 字节，本机 50 次/秒的冒烟里测不出差别。高速率（上千/秒）下的开销没有实测（推断：日志写入在 VU 的 JS 线程之外，但会占一些 CPU 和锁）；要测的话对比有无 `console.log` 时的 `lt_accept_ms` 和 `dropped_iterations`。受理数和 `orders.jsonl` 行数不一致时以 `lt_accepted` 为准，并怀疑日志丢失。

## 内存

一个虚拟用户占几 MB 是官方说法。本脚本在本机实测（`PRE_VUS=MAX_VUS=50` 对 500，`RATE=1`，看 `docker stats`）：每个虚拟用户约 0.33MB（空闲时容器内存 35MB -> 183MB）。负载下会高一些（响应体、GC）。迭代里的轮询会拉长迭代时间、增加需要的虚拟用户数；不需要响应体的请求（列表、查库存、支付、取消、查支付）用 `responseType: 'none'` 丢弃。

## rider 场景：模拟骑手

一次运行里两个场景同时跑：**riders**（`RIDERS` 名骑手各自每 `REPORT_INTERVAL_S` 秒上报一次位置，有单就取、按比例接和拒、接了一阵子送达）和 **orders**（每秒 `ORDER_RATE` 个带配送的订单：下单、轮询到落库、支付；抽样继续轮询配送进展到有人接单）。骑手的状态以服务端的答复为准，k6 不在虚拟用户之间存状态：骑手轮转取，每次上报应答里 `has_dispatch` 为真才取单，`offered` 的单按单号加轮次和骑手号算出固定的决定（接、拒、不理），所以“不理”的单下次上报还是不理，等 15 秒超时改派；`accepted` 的单按答复里的 `update_time` 算，过了 `DELIVER_S` 就送达。

### 1. 灌数据

骑手和门店来自 `location-seed`（同一个种子同一份数据）。压测用很小的商家数：订单的门店所属商家必须等于 SKU 所属商家，商家数少，任何一个压测 SKU 都能配上很多家门店。

```sh
# 本机小规模：2 个商家、2000 家门店、2000 名骑手（-k6-out 写 k6 要的数据，tmp/ 不入库）
(cd services/location && go run ./cmd/location-seed -merchants 2 -stores 2000 -riders 2000 \
    -k6-out "$PWD/../../tmp/k6data/rider.json")
```

`location-seed` 会覆盖同名的门店、范围、骑手，但不删多出来的：换了规模要先清空 `location_db` 的 `stores`、`delivery_zones`、`riders`。`-k6-stores`（默认 2000）是数据文件里门店的个数，在全部门店里均匀取样。文件格式：`{"riders":[[id,city,lat,lng],...],"stores":[[id,merchant,lat,lng],...]}`，骑手全部，门店取样。`scripts/k6-local.sh rider` 默认读 `tmp/k6data/rider.json`，`DATA_FILE` 可以改（宿主机路径，只读挂进容器的 `/data`）。

### 2. SKU 和商家

`SKU_MERCHANTS`（默认 `1001:1,1002:1`）写明每个 SKU 属于哪个商家，脚本只用商家有对应 SKU 的门店。默认值取自本机 `make seed`（`inventory_db.sku_stock`：1001、1002、1003 属于商家 1，2001 属于商家 2）和 `scripts/cluster/seed.sh`（同样四个，外加商家 3 的探针 SKU 3001，库存 1 亿）。1001、1002 在本机被压测灌过很多库存，集群上只有 100 和 500，不够压：集群上用 3001 并且灌数据时 `-merchants 3`，`SKU_MERCHANTS=3001:3`。SKU 的库存要够这一轮下的单数（每单 1 件）。

### 3. 限流：每个骑手、每个用户一个假地址，gateway 信任压测机

gateway 按客户端地址限流，默认每个地址每秒 200 次；所有骑手从一个地址发出来会被挡掉一半。做法：脚本给每个请求带 `X-Forwarded-For`（骑手号算出 `11.x.y.z`，用户号算出 `12.x.y.z`：不在回环、链路本地、私网、容器网段里，只是头里的字符串，不会被连接），gateway 配 `TRUSTED_PROXIES` 信任压测机的地址。只有远端地址在受信任列表里才取这个头（`services/gateway/internal/httpapi/clientaddr.go`），不改 gateway 代码。另外按骑手号还有一层：上报位置每个骑手每秒 2 次（突发 10），取单每秒 5 次，脚本每个骑手每 5 秒一次，在范围内。

本机（OrbStack）：容器里的 `host.docker.internal` 是 0.250.250.254，由 OrbStack 转给宿主机，gateway 看到的远端地址是 `::ffff:127.0.0.1`（还原成 IPv4 就是 127.0.0.1）。所以：

```sh
ORDER_DBS=4 TRUSTED_PROXIES=127.0.0.1,::1 scripts/run-local.sh     # 本机的订单库扩成 4 个时才要 ORDER_DBS=4
```

注意 `run-local.sh` 起在后台时用 `pkill -TERM -f scripts/run-local.sh` 停，`-INT` 对后台进程无效，旧的一套会继续占着端口，新起的那套就没生效，现象是 `TRUSTED_PROXIES` 设了却仍被限流。验证：`ps -E -p <gateway 的 pid> | tr ' ' '\n' | grep TRUSTED`。不信任（没设 `TRUSTED_PROXIES`）时，`X-Forwarded-For` 被忽略，所有请求算一个地址。集群上要信任入口 Envoy 或发压机的地址，见 `scripts/cluster/e2e.sh` 开头的说明。

### 4. 运行

```sh
RIDERS=2000 ORDER_RATE=5 DURATION=2m scripts/k6-local.sh rider
```

| 变量 | 默认 | 含义 |
|---|---|---|
| `RIDERS` | 2000 | 骑手数；到达率是 `RIDERS` 个迭代 / `REPORT_INTERVAL_S` 秒，第 i 次迭代取第 `i % RIDERS` 名骑手，数据文件里至少要有这么多 |
| `REPORT_INTERVAL_S` | 5 | 每名骑手上报的间隔（秒） |
| `ACCEPT_RATIO` / `REJECT_RATIO` | 0.85 / 0.1 | 看到 `offered` 的单：接的比例、拒的比例，其余不理（等超时改派） |
| `DELIVER_S` | 20 | 接单多久之后送达（按 `update_time` 算，实际在这之后的下一次上报才送） |
| `ORDER_RATE` | 5 | 每秒下几单带配送的订单（开环）。0 表示不建订单场景，只跑骑手（见下） |
| `TRACK_RATIO` | 0.2 | 付款后继续轮询配送进展的订单比例 |
| `TRACK_TIMEOUT_S` / `TRACK_INTERVAL_MS` | 60 / 500 | 跟踪的时限（从付款算）和轮询间隔 |
| `SKU_MERCHANTS` | `1001:1,1002:1` | 见上 |
| `DATA_FILE` | `tmp/k6data/rider.json` | 数据文件（操作端本机的路径；`k6-local.sh` 挂进容器，`scripts/cluster/k6.sh` 同步到发压机） |
| `ORDER_START_S` | `REPORT_INTERVAL_S` | 订单场景晚多久开始，让骑手先上线 |
| `DRAIN_S` | `DELIVER_S + 3 x REPORT_INTERVAL_S + 15` | 订单停了之后骑手再多跑多久，让最后的订单被接、被送 |
| `DURATION`、`MAX_VUS`、`BASE_URL`、`RUN_ID`、`USER_BASE`、`USER_COUNT` | 同上 | 订单场景的持续时间；`MAX_VUS` 同时用于两个场景（默认按速率估算）；用户号范围同上 |

`ORDER_RATE=0`：只跑骑手场景，不建订单场景（`constant-arrival-rate` 的速率必须大于 0，所以脚本整个不建它）。这时 `ORDER_START_S`、`DRAIN_S` 不起作用，骑手只跑 `DURATION`；订单专属的阈值和汇总里订单、跟踪那几行也不出现。用来单独压骑手上报和取单（骑手没有单可取，`has_dispatch` 基本是假）。已用 `k6 inspect` 看过 `ORDER_RATE=0` 时选项合法，没有真正跑过。

在集群上跑（发压机原生跑 k6，指标 remote write 到集群的 Prometheus，见上面“在集群上跑”）：

```sh
RIDERS=50000 ORDER_RATE=0 DURATION=5m scripts/cluster/k6.sh rider
SKU_MERCHANTS=3001:3 SKUS=3001 RIDERS=2000 ORDER_RATE=5 DURATION=2m scripts/cluster/k6.sh rider
```

数据文件在操作端本机生成（上面第 1 步，集群上用 `-merchants 3` 并对着集群的库灌），默认读 `tmp/k6data/rider.json`，`DATA_FILE=...` 可改；文件不存在时脚本报错退出。脚本把它单独 rsync 到发压机的 `~/oppenheimer-k6/data/`（不放进 `scripts/`，因为同步脚本目录用了 `--delete`），再给 k6 导出 `DATA_FILE` 为发压机上的绝对路径；`conditions.txt` 里记本机的路径和文件的 sha256，用来核对两轮用的是不是同一份数据。gateway 要信任发压机的地址（`TRUSTED_PROXIES`），否则会被限流，见第 3 节。这一段没有在集群上实际跑过（只做了 `bash -n`、`shellcheck` 和拼出的 `DATA_FILE` 导出行的转义检查）。

### 5. 结果怎么读

汇总里：

- 上报次数、每秒数（应当等于目标 `RIDERS/REPORT_INTERVAL_S`）、`accepted` 的比例（重复和乱序才会是 false，正常接近 100%）、上报和取单的耗时。`dropped_iterations` 不为 0 说明虚拟用户不够，结果不能当作目标速率下的结果。
- 骑手动作：取单、接单、拒绝、不理（看到的次数，同一单被看到几次数几次）、送达、`DISPATCH_NOT_OFFERED`（接晚了，被改派或超时，正常现象，不算失败）。
- 订单：下单、落库、付款受理（带配送）。抽样跟踪：有人接单、派单失败、到时限仍没人接；`lt_pay_to_accept_ms` 是付款被受理到轮询看到 `accepted`，精度受 `TRACK_INTERVAL_MS` 限制，长尾来自被拒和不理的单（15 秒超时才改派）。
- 原因码计数，`RATE_LIMITED` 和 `OTHER` 按接口拆开，末行是 429 占全部请求的比例：配置对了应当是 0，不是 0 就是限流没绕开（先看 `TRUSTED_PROXIES`）。`DISPATCH_NOT_FOUND`（404）是付款后派单还没建好时的正常结果，计入原因码，但 `getDelivery` 的 404 不算失败。
- 阈值只有 `http_req_failed` 比例 < 1% 和上报 p99 < 2 秒，小规模试跑不会因为它们失败。

跑完核对：`location_db.dispatches` 各状态的行数（`status`：1 找骑手、2 等接单、3 已接单、4 已送达、5 失败），以及 `ORDER_DBS=4 scripts/recon.sh -pairs dispatch -settle 30s`（已付款的配送订单都有派单）。k6 停了之后骑手不再上报，还在 1、2、3 的单是停在半路的，不是卡住。

### 6. 5 万名骑手满载

数据：`location-seed` 默认规模（5 万名骑手、10 万家门店）加 `-merchants 3 -k6-out ... -k6-stores 5000`。参数：`RIDERS=50000 REPORT_INTERVAL_S=5`（上报 1 万次/秒，加取单），`ORDER_RATE` 按要测的订单量定（骑手 5 万、每单占用一名骑手约 25 秒，订单 500/秒时约有 1.25 万名骑手在送，空闲的骑手要够多），`SKU_MERCHANTS=3001:3`，`TRACK_RATIO` 酌情调低（跟踪的订单一直占着虚拟用户到接单为止）。1 万次/秒的上报要用发压机原生跑 k6（集群上的 `scripts/cluster/k6.sh`），本机容器和同机的服务互相抢 CPU，量出的延迟不可信。

## nearby 场景：附近的门店（读压测）

位置服务的两个读接口，按比例混合：`GET /api/v1/stores/nearby`（默认 80%）和 `GET /api/v1/stores/{store_id}/deliverable`（默认 20%）。用来量空间查询在不同半径、不同门店密度下的延迟，以及配送范围（多边形）判断的延迟。不创建订单，不需要 SKU、库存。

查询点：从数据文件的 `stores` 里随机取一家门店，坐标在它周围 `JITTER_M` 米（圆盘内均匀）内抖动，所以商圈（门店密）和郊区（门店稀）的访问量按门店数量自然分布，不是均匀撒点。`deliverable` 查的就是取到的那家门店，点是抖动后的坐标；抖动出了配送范围时 `deliverable=false`，是正常结果，不算失败。`nearby` 的半径按 `RADIUS_MIX` 取，`limit` 用 `NEARBY_LIMIT`（默认 20，也是接口的默认值）。

### 运行

数据文件和 rider 场景是同一份（`location-seed -k6-out`，见 rider 场景第 1 步；只用 `stores`，不要求 SKU 对应的商家，也不用骑手）。门店要灌得和要压的规模一致：门店太少时 `nearby` 大多返回很少的门店，量不出空间索引的代价。

```sh
# 本机
RATE=200 DURATION=1m scripts/k6-local.sh nearby
# 集群（发压机）
RATE=2000 DURATION=3m scripts/cluster/k6.sh nearby
# 阶梯
STAGES=500:2m,1000:2m,2000:2m scripts/cluster/k6.sh nearby
```

gateway 限流和 rider 场景一样（每个请求带按用户号算出的 `X-Forwarded-For`，gateway 要信任压测机，见 rider 场景第 3 节），否则大量 429。

| 变量 | 默认 | 含义 |
|---|---|---|
| `RATE` / `DURATION` / `STAGES` | 20 / 30s / 空 | 开环的到达速率（每秒迭代数，每个迭代一个请求）、时长、阶梯（同上，给了 `STAGES` 就用 `ramping-arrival-rate`） |
| `DELIVERABLE_RATIO` | 0.2 | `deliverable` 请求的比例，其余是 `nearby` |
| `JITTER_M` | 300 | 查询点离取到的门店最远多少米 |
| `RADIUS_MIX` | `500:0.6,3000:0.3,10000:0.1` | `nearby` 的半径（米，(0, 10000]）和权重，权重不必加起来是 1。半径档是指标的标签，只写几档 |
| `NEARBY_LIMIT` | 20 | `nearby` 的 `limit`（1 到 100） |
| `DATA_FILE` | `tmp/k6data/rider.json` | 数据文件，同 rider 场景 |
| `USER_BASE`、`USER_COUNT`、`MAX_VUS`、`PRE_VUS`、`BASE_URL`、`HOST_HEADER`、`RUN_ID`、`REQ_TIMEOUT` | 同上 | 请求带的 `X-User-Id` 从用户号范围里均匀取 |

### 结果怎么读

- 请求的 `name` 标签是 operationId：`listNearbyStores`、`checkDelivery`。`nearby` 请求另带标签 `radius`（取值是 `RADIUS_MIX` 的几档，如 `500m`），汇总按档分别给出耗时分位数。门店号、用户号、坐标不进标签。
- 汇总里：两个接口各自的耗时（avg、med、p90、p95、p99、max）、`nearby` 按半径的耗时、`nearby` 返回门店数为 0 的比例（`lt_nearby_empty`；大半径的耗时通常更长，但返回条数被 `limit` 截住，所以大半径看的是“找”的代价，不是“传”的代价）、`deliverable=true` 的比例（只反映抖动距离和配送范围，不是对错指标）。
- 返回门店数为 0 的比例高，说明数据文件的门店太稀、或者抖动点落到了城市外，耗时偏乐观，不能代表有门店时的查询。
- 失败 = 5xx、超时、连接错误和意外的 4xx（包括 `deliverable` 对没有配送范围的门店的 404）；429 不算失败，单独在原因码里数，末行是 429 占全部请求的比例。阈值只有 `http_req_failed` 比例 < 1%，延迟没有阈值，自己看数。
- `dropped_iterations` 不为 0 说明虚拟用户不够，结果不能当作目标速率下的结果，调大 `MAX_VUS`。
- 没有验证过的地方：脚本只用 `k6 inspect` 检查过能被解析、选项合法（含 `STAGES`），没有对着真实的 gateway 跑过，所以汇总输出的格式、`lt_nearby_*` 指标在 summary.json 里的样子、集群上 remote write 的序列名还没看过。

## 攻击场景：模拟刷单、薅券、支付试探（给风控用，设计见 `docs/design/9b-risk.md` 第 5 节）

三个脚本模拟三种攻击流量，用来验证风控的规则能不能拦住、会不会误杀正常流量。**跑之前要问主人**（发压；不要自己起）。脚本只做过 `k6 inspect`（解析脚本和选项），没有对着 gateway 跑过。

| 脚本 | 模拟的行为 | 该被哪类规则拦 |
|---|---|---|
| `attack-order.js` | 少数账号（`ATTACKERS`，默认 20，每个账号一台固定设备）连着下单、不支付 | 请求喂的计数（每分钟下单数）；事件喂的计数（24 小时里关掉的订单数） |
| `attack-claim.js` | 每次迭代一个新账号、只有 `DEVICES`（默认 5）个设备号，每个账号领一张 `BATCH_ID` 的券 | 设备上不同账号的个数 |
| `attack-pay.js` | 少数账号（`ATTACKERS`）反复下单，再对每笔订单发 `PAYS_PER_ORDER`（默认 3）次带 `{"outcome":"failure"}` 的支付 | 事件喂的计数（10 分钟里失败的支付单数）；请求喂的计数 |

脚本里的原则：被拦（403）不重试，5xx、超时也不重试，攻击者拿到拒绝就换下一个请求。

### 号段

攻击的账号都在 `ATTACK_USER_BASE`（默认 9000000000）起的 100 万个号里，正常流量的脚本不用这个范围（普通脚本默认 `USER_BASE` 是 2^39，约 5.5 千亿）。三个脚本用互不重叠的一段，事后可以拿号段当标签：

| 脚本 | 偏移 | 默认号段（含两端） |
|---|---|---|
| `attack-order.js` | [0, 10 万) | 9000000000-9000099999 |
| `attack-claim.js` | [10 万, 90 万) | 9000100000-9000899999 |
| `attack-pay.js` | [90 万, 100 万) | 9000900000-9000999999 |

`attack-claim.js` 每个迭代一个新账号，速率 x 时长不要超过 80 万，超过后账号转回头重领，得到 `COUPON_CLAIM_LIMIT_REACHED`（409）。`ATTACK_USER_BASE + 100 万` 不能超过 2^40。

### 用法

本机用 `scripts/k6-local.sh attack-order` 这样跑（它认这三个场景名，`ATTACK_USER_BASE`、`ATTACKERS`、`DEVICES`、`PAYS_PER_ORDER` 会传进去，结果照常放在 `tmp/k6/<RUN_ID>/`）；集群上用 `scripts/cluster/k6.sh attack-order`（2026-12-22 起认这三个场景和这四个变量）。下面的例子直接用 k6（这三个脚本不读数据文件），变量用 `-e` 传，和其他场景同名的（`RATE`、`DURATION`、`STAGES`、`MAX_VUS`、`BASE_URL`、`HOST_HEADER`、`RUN_ID`、`REQ_TIMEOUT`、`SKUS`）含义不变。

```sh
# 刷单：20 个账号，共 10 次/秒，跑 2 分钟
ATTACKERS=20 RATE=10 DURATION=2m k6 run test/k6/attack-order.js
# 薅券：批次 9，5 台设备，20 次/秒，每个请求一个新账号
BATCH_ID=9 DEVICES=5 RATE=20 DURATION=1m k6 run test/k6/attack-claim.js
# 支付试探：20 个账号，每秒 5 笔订单，每笔发 3 次失败的支付
ATTACKERS=20 PAYS_PER_ORDER=3 RATE=5 DURATION=2m k6 run test/k6/attack-pay.js
```

| 变量 | 默认 | 含义 |
|---|---|---|
| `ATTACK_USER_BASE` | 9000000000 | 攻击号段的起点 |
| `ATTACKERS` | 20 | order、pay：攻击账号数（不超过 10 万） |
| `DEVICES` | 5 | claim：设备号个数 |
| `PAYS_PER_ORDER` | 3 | pay：每笔订单发几次支付 |
| `BATCH_ID` | 必填 | claim：领的批次（总量要够，每人限领不低于 1） |

支付失败是造得出来的：`payOrder` 的请求体可以带 `{"outcome":"failure"}`（`gateway.yaml` 的 `PayOrderRequest`、`SimulatedOutcome`，“指定模拟支付的结果，仅用于测试”），`attack-pay.js` 就是用它。注意一笔订单只有一张支付单：对同一笔订单再次支付拿到的是已有的那张，不会产生第二次失败，所以失败的支付单数要靠多笔订单攒（脚本每次迭代下一笔新订单），同一笔订单上的重复支付只喂请求数的计数。

### 和 mixed.js 一起跑

分两个进程，各自的 `RUN_ID`，用户号段不重叠（`mixed.js` 用 `USER_BASE`，默认 2^39 起，攻击用 9000000000 起）：

```sh
RATE=50 DURATION=5m RUN_ID=mix-1 scripts/k6-local.sh mixed &
BATCH_ID=9 RATE=20 DURATION=5m RUN_ID=atk-claim-1 k6 run test/k6/attack-claim.js
wait
```

攻击进程不写 `tmp/k6/<RUN_ID>/`（不走包装脚本）；被受理的订单照常 `console.log` 一行，要的话加 `--console-output=...` 自己收。两个进程共用一个 gateway，本机的按地址限流（见下）会让两边互相挤占。

### 结果怎么读

每个请求按结果记一次 `lt_attack{op,outcome}`，`op` 是接口（`createOrder`、`claimCoupon`、`payOrder`），`outcome` 取值：

| outcome | 含义 |
|---|---|
| `pass` | 2xx，通过 |
| `rejected` | 403 `RISK_REJECTED` |
| `verify` | 403 `RISK_VERIFY_REQUIRED` |
| `unavailable` | 503 `RISK_UNAVAILABLE`（风控不可用且预案是拒绝；支付接口在风控不可用时照常受理，所以 `payOrder` 没有这一项） |
| `rate_limited` | 429 |
| `other_error` | 其余（409 领完了、到上限，5xx，超时，意外的 4xx）；原因码另见 `lt_reason` |

风控的 403 是这三个脚本的预期结果，不进 `http_req_failed`（请求带自己的 `responseCallback`，其他场景不受影响）；5xx、超时仍算失败，`RISK_UNAVAILABLE` 的 503 也算（k6 的 `responseCallback` 只能按状态码分，分不出 503 的原因码；风控不可用的那一类单独看 `lt_attack` 的 `unavailable`）。mixed 这类正常流量的脚本没有把 403 声明成预期，被风控拦的请求会进它们的 `http_req_failed`，阈值还是 `http_req_failed` 比例 < 0.1%。汇总按接口一行给出六类的计数和耗时。`lt_reason` 里新增了 `RISK_REJECTED`、`RISK_VERIFY_REQUIRED`、`RISK_UNAVAILABLE` 三个原因码。

跑完用 `risk replay -attack-users <号段>`（号段见上表，含两端）算拦截率和误杀率，实际的流量以 `risk replay` 读到的事件为准，k6 的计数只是发出去的量。

### 限流会先于风控出现

本机 gateway 默认按地址（每秒 200）和按用户加接口限流。这三个脚本不带 `X-Forwarded-For`，所有请求算一个地址；账号又很少（order、pay 只有 `ATTACKERS` 个），按用户的限额也会先到。现象：汇总里 `rate_limited` 很多、`lt_reason{reason:RATE_LIMITED}` 不为 0，风控的拒绝反而少，这时量到的是限流不是风控。要看风控，把限流放开：按地址的限流用 `RATE_LIMIT_IP=off`（本机 `RATE_LIMIT_IP=off make run`，集群上 `LOADTEST=1` 部署 gateway，和 claim 场景一样）；按用户的限额用 `RATE_LIMIT_USER` 按接口覆盖（格式 `operationId=速率/桶,...`，值可以是 `off`，如 `createOrder=off`），或者调低 `RATE`/`ATTACKERS` 到限额以内。这样做之后，限流在生产里该不该先于风控是另一个问题，这里只是为了单独看风控。

本机造不出地址的维度：gateway 不信任客户端写的 `X-Forwarded-For`，一台发压机只有一个地址（见设计文档 9b 第 5 节）。
