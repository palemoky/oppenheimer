# 进度与断点

新会话先读这里。**本文件只写“现在”**，历史在 [progress/](progress/) 里。

怎么更新（每次会话结束时）：

- “上次做到哪”“等主人定的”“下一步”“集群现在”四节**整节改写成现在的样子**，不在上面叠新的一条。
- 改写之前，把旧的“上次做到哪”原样贴到 `progress/phase-N.md` 的“按时间的断点”最上面（新的在前）。
- 实验的过程和结果写在阶段计划的那一项下面，设计上的取舍写 ADR，这里只留一句结论和链接。
- 计划变更记在 [progress/plan-changes.md](progress/plan-changes.md)。

## 当前状态

| | |
|---|---|
| 阶段 | 4b（故障实验），在做 B6 的 K 系列。计划：[plan/phase-4-chaos.md](plan/phase-4-chaos.md) |
| 分支 | `phase-4b`，draft PR #22（CI 看 `gh pr checks 22`） |
| 做完的 | K1 到 K5、K5b、K7 都勾了 |
| 没做的 | K6、第一和第二档的盲测 |
| 并行线 | 阶段 10 的 10a，在 MacBook 上、分支 `phase-10a`。断点在那个分支的 `docs/plan/phase-10-lbs.md` 的“10a 断点”一节，不写在这里。10a 不改现有的服务、`pkg/`、`api/openapi/gateway.yaml`、`deploy/cluster/`、`chaos/`，不上集群（ADR-0046，[plan-changes](progress/plan-changes.md) 2026-11-30） |

## 上次做到哪

**写于 2026-12-02 约 04:05 UTC。都提交推送了（最后一个功能提交 `cff167a`，之后是文档提交；CI 看 `gh pr checks 22`）。**

主人对 K5b、K7 带出来的五件都回了要做，做完了，记在计划文件 K7 前面“K5b、K7 带出来的五件”：

- **`mysql-main` 的计划内切换演练了一趟**：来回各约 2 秒，三个服务自己跟过去。[ADR-0057](adr/0057-mysql-main-replica.md) 最后一节。
- **优先级**（[ADR-0058](adr/0058-deferrable-services-priority.md)）：payment、orderindex、cdc 调到 -100，让位给 gateway、order、inventory。没有把后者调高，理由在 ADR。抢占没有实际发生过。
- **三条告警调快了**并下发：`OrderLandingBreakerOpen` 30 秒、`BreakerOpen` 1 分钟、`OrderAdmitRateDropped` 约 4 分钟。没有在集群上重新量。
- **库不通时查库存答旧数**（[ADR-0059](adr/0059-stale-stock-when-db-unavailable.md)）：最多旧 10 分钟，带 `stale: true`，开关 `stale_stock`。已上线，没有在集群上造过库不通来验。
- **盲测的池没有加场景**：`s021` 本来就是这个场景；更新了它和 `s020` 的答案（租约分库之后影响面变了）。更新后没有在 e2e 里重跑。

## 等主人定的

- 要不要再做一次“一个工作节点不在”来一起验四样没验过的：`mysql-main` 的故障切换（手册第二节）、优先级的抢占、调快的告警、查库存答旧数。
- inventory 在主从切换的一两秒里把 1290（只读）答成 500，要不要算进“库不可用”（ADR-0057 最后一节）。
- payment 的两个副本都在 `k3s-agent-1`（`k3s-agent-2` 的内存 requests 99%，放不下）：要不要腾地方。
- K6 的三种叠加每一项都要单独同意。

## 下一步

1. 主人定上面几条。
2. K6（叠加三种）。
3. 第一、二档的盲测（主人要有整块时间）。
4. 12 月 3 日前后看订单库和 `mysql-main` 内存的基线（12 月 2 日六个 MySQL 实例都重启过，基线从那天重新算）。
5. 阶段 6：Agent 的轮数上限和提示词。

## 集群现在

**2026-12-02 04:00 UTC 看的。**

- 三个节点 Ready（`k3s-agent-1` 15 GiB），没有不正常的 Pod。在响的只有 Watchdog 和下单、支付可用性的慢速燃烧（当天几轮实验留下的长窗口，会自己消）。探针起着（3 分钟 180 次全成功），压测停了，**本机 compose 起着**（压测前要 `make down`）。
- **镜像**：gateway、inventory `cff167a-p4`；order、payment、orderindex `e609a17-p4`；cdc `e609a17`；agent `2ad4fab`。告警规则、exporter、kps 是仓库现在的样子。
- **MySQL**：三组主从（`mysql-order-0`、`mysql-order-1`、`mysql-main`），主库都在序号 0，半同步 ON、各有 1 个从库在确认。NAS 上多一份手工的 `mysql-main` 备份（`20261202T011724Z`）。
- **Redis**：闸门主库是 `redis-gate-1`；缓存主库 0、1、2 分在三个节点。
- **分布**：gateway、order、inventory、orderindex 各两个副本、分在两个工作节点；**payment 的两个副本都在 `k3s-agent-1`**；cdc 在 `k3s-agent-2`；入口 Envoy 两个工作节点各一个；istiod 在 `k3s-agent-1` 和 `k3s-server`。内存 requests：`k3s-agent-1` 约 90%、`k3s-agent-2` 99%。
- 优先级：payment、orderindex、cdc 是 `service-deferrable`（-100），其余业务服务是 0，中间件 1000000。
- `oppenheimer` 里留着两个空的 `PodNetworkChaos` 对象（K7 的痕迹）。
- **SKU 下次从 13764 起。**
- Agent 的 webhook 仍然关着。

## 阻塞项与待确认

- **order 的 `TestDisplayReadGateLimitDoesNotTripBreaker` 在本机偶发失败过一次**（2026-12-02，`open redis: redisx: ping 127.0.0.1:6379: i/o timeout`，本机 compose 刚起来几分钟、同时在跑全仓库的测试；那一轮没有改 order 的代码，重跑通过）。没有查，再出现时再说。

- **`TestLandConcurrentRedeliveredShuffled` 在 CI 上偶发失败过一次**（2026-11-22，`0db0499`，重跑通过）：主人定了暂时不改，再出现时再说，见“3b 收尾”一段。

- **`pkg/cache` 的 `TestConcurrentColdKeyLoadsOnceInProcess` 在本机带 `-race` 时偶发失败**（2026-11-24 发现，`loaded 2 times, want 1`，和当天的改动无关）。**直接原因查到了（2026-11-24 09:10 UTC，用一份带日志的临时用例，已删）**：每次失败都恰好有一个 `Get` 开头那次读 Redis 超过了 200 毫秒的短时限（`readTimeout`，日志 `cache read failed, loading from source ... context deadline exceeded`）。它被当成“Redis 不可用”，不再碰 Redis、直接回源；这时第一趟回源（100 毫秒）已经结束，singleflight 里没有可搭的，于是多回源一次。**这是代码按设计在走**（1d 的 6.18：Redis 挂住时不让请求等），不会读到错的值；用例断言的“恰好 1 次”默认了没有一次读会超过 200 毫秒。失败率：机器空闲时 30 次里 3 次，有别的编译在跑时 40 次里 6 次；先用 100 个并发的 `PING` 把连接池预热之后降到 100 次里 2 次、150 次里 2 次（仍然是同一条日志）。**没有查到的**：预热之后为什么还会有读超过 200 毫秒（连接池 32 个连接、100 个并发，带 `-race`；失败的那几轮里同时有 5 到 10 个 `Get` 慢到 190 毫秒以上，像是一批连接一起卡了一下，没有再往下查）；不带 `-race` 会不会出现没有试。**主人定了按建议改（2026-11-24）**：`Config.ReadTimeout`（默认仍是 200 毫秒）加了，这个用例把它设成 5 秒，并且先用并发的 `PING` 把连接池建满（`warmPool`）。**改完失败率从约一成降到 300 次里 2 次，没有清零**：剩下的失败每次都卡整整 1 秒，日志是 go-redis 自己的读超时（`i/o timeout`）。继续查到的：新建的 go-redis 客户端上 100 个并发的首次 `GET`，约 9% 超过 150 毫秒，集中在 1 秒，最长 4 秒（像 TCP 握手重传的间隔）；8 个并发时一次都没有；不经过 go-redis、直接 TCP 连 8 个并发也没有。**推断（没有证实）**：一下子建几十条连接时，本机经容器端口转发（OrbStack）偶尔有连接卡住，是本机环境的事，不是缓存的逻辑；连续跑几百遍时前一遍留下的大量建连断连 让它更容易出现。CI（Linux）上这个用例有没有失败过没有专门查。再出现时先看是不是卡 1 秒。

- （已定）1 亿数据量：主人 2026-11-22 定了不做，理由在 `docs/notes/3b-capacity.md` 第 8 节。

- 内存测试已做完：memtest86+ 完整跑了两轮没有错误（2026-11-17，主人在开机菜单里跑的），之后已卸载。

## 设备状态（上次已知）

| 设备 | 状态 |
|---|---|
| MacBook Pro | 备用；只用来远程连 Mac mini |
| Ubuntu 3900X | 开机（2026-11-17），内存 48GB（虚拟机 14、15、14 GiB），k3s 三个节点 Ready，Ubuntu 26.04.1，有线经 PCIe 网卡 `enp41s0` 接在网桥 `br0` 上（千兆，192.168.50.7），Wi-Fi（.8，`ssh ubt`）和板载口（.6，插着一根线）是管理通道；三台虚拟机在运行并设了自启 |
| Mac mini | 开机，k6 2.4.0，有线接入；2026-11-21 起是开发机和集群操作端（见 `docs/infra/hardware.md`） |
| DS218+ | 开机（2026-11-17） |

## 本机开发环境

**这一节写的是 MacBook（2026-11-14）。** 开发机 11-21 换成了 Mac mini，那上面是干净的 2 库环境，没有 4 个订单库和 500 万归档订单（`docs/infra/hardware.md`）；下面的命令用法仍然有效，“已经扩成 4 个”“要带 `ORDER_DBS=4`”只对 MacBook 成立。

- `make tools` 安装 buf、proto 插件和 `oapi-codegen` 到 `./bin`（已装）。
- `make up-core` 只启动现有的 `mysql`、Redis、Kafka，够跑 `make test`。
- `make up` 启动依赖：现有的 `mysql`（inventory_db、payment_db、商家索引库和测试用的临时库）、order 的两主两从（端口见 `docs/infra/versions.md`）、Redis、Kafka，并建立复制。`make down` 停止并保留数据。
- **本机的订单库已经扩成 4 个**（2026-11-14 的演练）：`order_db_0` 到 `order_db_3`，各在自己的实例上，各带一个从库。500 万条造出来的历史订单（用户号从 2^40 起）**已经归档**：热库只剩约 16.7 万单（近 80 天的；1d 步骤五的演练又归档了 20717 单），其余 484 万单在 `mysql` 实例的 `order_archive_db` 里；热表已重建回收过空间。要重新得到“归档前”的状态只能清库重灌。多出来的 4 个实例属于 compose 的 `expand` profile，`make up` 不会启动它们：
  - 启动依赖要 `make up && make expand-up`。
  - 启动服务要 `ORDER_DBS=4 make run`。直接 `make run` 会因为 `shard_meta` 不符而拒绝启动，这是有意的。
  - 想回到干净的 2 库环境：`make down-volumes && make up`（会清掉全部数据，包括造的数）。
  - `make e2e`、`make test` 不受影响，它们用旧的两个实例上独立的库。
- 依赖在运行，六个服务**已停止**（2026-11-14 跑 1d 的压测前停的）。要起来用 `ORDER_DBS=4 make run`。停止时按进程号杀 `scripts/run-local.sh`，不要用 `pkill -f`（见会话日志的教训）。
- 共享的 `mysql` 实例的 `max_connections` 是 400（compose 里设的）。
- 对账：`ORDER_DBS=4 make recon`（只读，约 6 秒；增量用 `RECON_ARGS="-since 26h"`；不带 `ORDER_DBS=4` 会报 `orders_2` 不存在）。实测的原始输出和归档前的快照在 `tmp/recon/`。2026-11-14 最后一次运行四对加 `archive` 都没有差异。
- 归档：`ORDER_DBS=4 make archive`（本机是 4 个库，不带 `ORDER_DBS=4` 会被 `shard_meta` 校验拒绝），`make archive-dry-run` 只数不搬，`make archive-reclaim` 重建热表回收空间，参数用 `ARCHIVE_ARGS` 传。这次实跑的原始输出在 `tmp/archive/`。
- Kafka 的 Web 界面：`make kafka-ui` 启动 kafbat-ui（compose 的 `ui` profile，只读，http://127.0.0.1:8090），`make kafka-ui-down` 停止。看消费组的 lag 要点进具体的消费组。消息体是 protobuf，没有配置解码，看到的是原始字节。当前处于运行状态。
- 造数：`make seed-orders`（可中断续跑）、`make seed-report`。扩容：`scripts/expand.sh`（不带参数看用法），演练的状态文件在 `tmp/expand/`。
- order 的读模式由 `ORDER_READ_MODE` 控制（`primary`、`window`、`gtid`），`make e2e` 默认 `gtid`，`make run` 会连上从库但默认是 `primary`，要读从库时自己设这个变量。
- `make test` 的集成测试连接 `make up` 启动的 MySQL，每个测试自建临时库。
- `make run` 启动六个服务（订单库是 4 个时加 `ORDER_DBS=4`；gateway 8080、order 8081、inventory 8082、payment 8083、orderindex 8084、cdc 8085；gRPC 端口是 HTTP 端口加 1000），`make seed` 写入示例 SKU（1001 到 1003 属于商家 1，2001 属于商家 2），`make e2e` 在独立的 `e2e_*` 库上跑端到端测试。日志在 `./tmp/`。

## 历史记录

都是从本文件原样搬出去的，没有删改。别的文档里写“见 PROGRESS.md 的某一段”的，按小节标题到对应的文件里搜。

| 文件 | 内容 |
|---|---|
| [progress/phase-4.md](progress/phase-4.md) | 4a、4b：2026-11-24 到 12-02 每次会话的断点；“4b：B3 的准备”“4a 收尾”“Agent 的模型后端可换”“mysql-main 的内存”等分段记录 |
| [progress/phase-3.md](progress/phase-3.md) | 3a 到 3e：3b 各轮压测、“3b 收尾”、3c 告警质量检查、3d、3e；“开发和操作搬到 Mac mini” |
| [progress/phase-2.md](progress/phase-2.md) | “2a 做到哪”“2c 做到哪”“2d 做到哪” |
| [progress/phase-1.md](progress/phase-1.md) | 1c、1d 时写的“上次做到哪”“下一步”，各步骤留下没做的事 |
| [progress/session-log.md](progress/session-log.md) | 2026-11-11 到 11-17 的会话日志（含教训） |
| [progress/plan-changes.md](progress/plan-changes.md) | 计划变更记录（还在用，接着往后加） |
