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
| 做完的 | K1 到 K5、K5b 都勾了；K7 做了第一步 |
| 没做的 | K7 第二步、K6、第一和第二档的盲测 |
| 并行线 | 阶段 10 的 10a，在 MacBook 上、分支 `phase-10a`。断点在那个分支的 `docs/plan/phase-10-lbs.md` 的“10a 断点”一节，不写在这里。10a 不改现有的服务、`pkg/`、`api/openapi/gateway.yaml`、`deploy/cluster/`、`chaos/`，不上集群（ADR-0046，[plan-changes](progress/plan-changes.md) 2026-11-30） |

## 上次做到哪

**写于 2026-12-02 约 02:30 UTC（K5b 之后）。之后还有三个提交和一批没提交的改动，这里没有断点记录，见本节最后。**

- **K5、K5b（两个工作节点各强制断电 15 分钟）做完了，数据都没有丢。** 结果在计划文件 K5、K5b 的“结果”。K5b 里 `mysql-main` 是单实例，下单和支付全停了 16 分钟，库回来后 17 秒自己恢复。
- **同一天按主人说的还做了**：节点失联的告警（`KubeNodeNotReady`，2 分钟、critical）、切换手册的修订、cdc 的监督者（[ADR-0055](adr/0055-cdc-pipeline-supervisor.md)，已上线，K5b 里验了）。
- **[ADR-0056](adr/0056-dead-peer-detection-and-abort-on-lost-partitions.md)（落库卡在断电的主库上）写了、测试过了，没有构建镜像、没有上线。** `pkg/mysqlx` 调紧 keepalive 加 `TCP_USER_TIMEOUT`，对端断电约 11 秒报错；`pkg/kafkax` 丢分区时取消在途 handler。上线要滚动五个服务加 cdc、recon。

**02:30 之后、从 `git log` 和计划文件看到的（没有人在这里写过断点，接手时先核对）**：

- `af81716`：`cdc.pipeline.failures` 的告警加了。有没有下发到集群没有记录。
- `131e5f3`、`e609a17`：K7 登记了（主人对“上线 ADR-0056，稳态压测下对一个订单库主库丢包来验”回了“可以按照你的建议做”），**K7 第一步做了**（02:32 UTC，小工具 `pkg/mysqlx/internal/blackhole`：经 `mysqlx` 的连接 9.4 秒和 11.4 秒报错，默认设置的对照连接 40 秒还挂着）。
- **工作区有没提交的改动**（2026-12-02 03:10 UTC 还在变，另一个会话正在做）：给 `mysql-main` 加从库（[ADR-0057](adr/0057-mysql-main-replica.md)、`deploy/cluster/mysql/mysql-main.yaml`、`mysqld-exporter.yaml`、`rules/middleware.yaml` 和它的测试、`scripts/cluster/cluster.env`、`docs/infra/mysql-switchover.md`）。做到哪一步、动没动集群，由那个会话收尾时写在这里。

## 等主人定的

- K5b 的“值得想的”（计划文件 K5b 最后）：`OrderAdmitRateDropped` 14 分 40 秒才响；查库存在库不通时全部 503；gateway 和 order 的替身为什么没调度上。（第四条“`mysql-main` 单点”看上面没提交的改动。）
- K5 留下的：盲测的池里要不要加丢包的场景。
- K6 的三种叠加每一项都要单独同意。

## 下一步

1. 核对上面“02:30 之后”的三条，把 `mysql-main` 从库这件事的断点补进本文件。
2. **K7 第二步**：五个服务加 cdc 滚动到带 ADR-0056 的镜像，再按计划文件 K7 登记的做法注入（`RUN_ID=p4-k7-blackhole`，SKU 13744 到 13763）。压测前 `services.sh probe-stop`、`make down`。
3. K6（叠加三种）。
4. 第一、二档的盲测（主人要有整块时间）。
5. 12 月 3 日前后看订单库内存的基线（12 月 2 日五个 MySQL 实例全部重启过，基线从那天重新算）。
6. 阶段 6：Agent 的轮数上限和提示词。

## 集群现在

**2026-12-02 02:25 UTC 看的；上面没提交的改动如果已经下发，`mysql-main` 这一行就不对了。**

- 三个节点 Ready，没有不正常的 Pod，只有 Watchdog 在响。探针起着，压测停了，本机 compose 起着。
- **镜像**：cdc `0c75588`；order、gateway `e364eab-p4`；inventory、payment、orderindex `d249525-p4`；agent `2ad4fab`。告警规则和 kps 是 `c58075b` 时仓库的样子。
- **MySQL**：两个订单库主库在序号 0、半同步 ON。`mysql-order-0-1`、`mysql-order-1-1` 的盘是 12 月 2 日新 CLONE 的。`mysql-main-0` 单实例。NAS 上多一份手工的 `mysql-main` 备份（`20261202T011724Z`，顶掉了最旧的一份）。
- **Redis**：闸门主库是 `redis-gate-0`（以前是 `-1`）；两个闸门实例的卷里各有一个 `broken-20261202/`（坏的 AOF，各约 100M，没有删）。缓存主库 0、1、2 分在三个节点。
- **分布**：五个服务各两个副本、分在两个工作节点；入口 Envoy 两个工作节点各一个；cdc 在 `k3s-agent-2`；istiod 在 `k3s-agent-1` 和 `k3s-server`；KEDA 在 `k3s-agent-1`。
- **SKU 下次从 13744 起**（K7 第二步登记用 13744 到 13763）。
- Agent 的 webhook 仍然关着。

## 阻塞项与待确认

- **`TestLandConcurrentRedeliveredShuffled` 在 CI 上偶发失败过一次**（2026-11-22，`0db0499`，重跑通过）：主人定了暂时不改，再出现时再说，见“3b 收尾”一段。

- **`pkg/cache` 的 `TestConcurrentColdKeyLoadsOnceInProcess` 在本机带 `-race` 时偶发失败**（2026-11-24 发现，`loaded 2 times, want 1`，和当天的改动无关）。**直接原因查到了（2026-11-24 09:10 UTC，用一份带日志的临时用例，已删）**：每次失败都恰好有一个 `Get` 开头那次读 Redis 超过了 200 毫秒的短时限（`readTimeout`，日志 `cache read failed, loading from source ... context deadline exceeded`）。它被当成“Redis 不可用”，不再碰 Redis、直接回源；这时第一趟回源（100 毫秒）已经结束，singleflight 里没有可搭的，于是多回源一次。**这是代码按设计在走**（1d 的 6.18：Redis 挂住时不让请求等），不会读到错的值；用例断言的“恰好 1 次”默认了没有一次读会超过 200 毫秒。失败率：机器空闲时 30 次里 3 次，有别的编译在跑时 40 次里 6 次；先用 100 个并发的 `PING` 把连接池预热之后降到 100 次里 2 次、150 次里 2 次（仍然是同一条日志）。**没有查到的**：预热之后为什么还会有读超过 200 毫秒（连接池 32 个连接、100 个并发，带 `-race`；失败的那几轮里同时有 5 到 10 个 `Get` 慢到 190 毫秒以上，像是一批连接一起卡了一下，没有再往下查）；不带 `-race` 会不会出现没有试。**主人定了按建议改（2026-11-24）**：`Config.ReadTimeout`（默认仍是 200 毫秒）加了，这个用例把它设成 5 秒，并且先用并发的 `PING` 把连接池建满（`warmPool`）。**改完失败率从约一成降到 300 次里 2 次，没有清零**：剩下的失败每次都卡整整 1 秒，日志是 go-redis 自己的读超时（`i/o timeout`）。继续查到的：新建的 go-redis 客户端上 100 个并发的首次 `GET`，约 9% 超过 150 毫秒，集中在 1 秒，最长 4 秒（像 TCP 握手重传的间隔）；8 个并发时一次都没有；不经过 go-redis、直接 TCP 连 8 个并发也没有。**推断（没有证实）**：一下子建几十条连接时，本机经容器端口转发（OrbStack）偶尔有连接卡住，是本机环境的事，不是缓存的逻辑；连续跑几百遍时前一遍留下的大量建连断连 让它更容易出现。CI（Linux）上这个用例有没有失败过没有专门查。再出现时先看是不是卡 1 秒。

- （已定）1 亿数据量：主人 2026-11-22 定了不做，理由在 `docs/notes/3b-capacity.md` 第 8 节。

- 内存测试已做完：memtest86+ 完整跑了两轮没有错误（2026-11-17，主人在开机菜单里跑的），之后已卸载。

## 设备状态（上次已知）

| 设备 | 状态 |
|---|---|
| MacBook Pro | 备用；只用来远程连 Mac mini |
| Ubuntu 3900X | 开机（2026-11-17），内存 48GB（虚拟机各 14 GiB），k3s 三个节点 Ready，Ubuntu 26.04.1，有线经 PCIe 网卡 `enp41s0` 接在网桥 `br0` 上（千兆，192.168.50.7），Wi-Fi（.8，`ssh ubt`）和板载口（.6，插着一根线）是管理通道；三台虚拟机在运行并设了自启 |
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
