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
| 阶段 | 4b（故障实验），B6 的 K 系列做完了；盲测主人 2026-12-02 说暂时先不做。计划：[plan/phase-4-chaos.md](plan/phase-4-chaos.md) |
| 分支 | `phase-4d`，draft PR #27（CI 看 `gh pr checks 27`，它报没有检查时用 `gh run list --branch phase-4d`）。PR #26、#22 2026-12-02 都合进 `main` 了 |
| 做完的 | K1 到 K9（含 K5b）都勾了；ADR-0058 的优先级换了做法 |
| 没做的 | 第一和第二档的盲测（推后）；清单里按故障类别列的还有 24 项没勾，都在盲测的池里或者没有带负载做过；故障速查手册 |
| 并行线 | 阶段 10 的 10a，在 MacBook 上、分支 `phase-10a`。断点在那个分支的 `docs/plan/phase-10-lbs.md` 的“10a 断点”一节，不写在这里。10a 不改现有的服务、`pkg/`、`api/openapi/gateway.yaml`、`deploy/cluster/`、`chaos/`，不上集群（ADR-0046，[plan-changes](progress/plan-changes.md) 2026-11-30） |

## 上次做到哪

**写于 2026-12-02 约 12:45 UTC。**

主人对 K6 留下的四件事定了五条：改 `ApplyPending`、调小 `MetadataMinAge` 并手工做首选 leader 选举来证实、在集群上试补 0 的开关、`phase-4d` 提交开 PR、把不靠盲测的类别先做掉。前四条做完了，登记、假设和结果在[计划文件](plan/phase-4-chaos.md)的“K6 之后的三项验证”。

- **`ApplyPending` 改了并上线了**（`0cba649`，[设计 1d 的 3.11](design/1d-protection.md)）：加锁的扫描以 `MAX(id)` 为上界，三条语句用优化器提示定死索引。mixed 下一批的 p99 从 1.40 秒到 198 毫秒。秒杀那一档没有在集群上验。
- **`MetadataMinAge` 没有用，撤回了**（`8e4601f`）。两轮各六回手工选举：发布每回都卡 1 秒上下、偶尔 2.4 秒，改前改后一样，没有失败。更像是 broker 一侧副本拉取失败后的 1 秒退避（推断）。**K6b 的 22 个 503 没有复现，原因仍然没有查到。**
- **补 0 的开关管用，留着了**：Prometheus 开了 `created-timestamp-zero-ingestion`，gateway 开了 `OTEL_GO_X_PER_SERIES_START_TIMESTAMPS`。新 Pod 的头一批和晚出现的错误码现在都算得进 `increase`。
- **第五条做了不用动集群的部分**：清单里勾了七项（节点压力驱逐、“综合”三项本来就做过；`s014`、`s015`、`s027` 按已有的试跑记录补了复盘，在 `docs/postmortems/`）。

## 等主人定的

- **第五条剩下的**：没勾的 24 项，对应的场景大多在盲测的池里（`blind: yes`，见 `chaos/scenarios/NOTES.md` 的表），由主会话写复盘就等于把答案给主人看了；要不要这样做，还是留给盲测。不盲的还剩两个：`s010`（锁竞争，带负载做过、稳态下基本没有症状，但盲的 `s016` 用的是同一个故障点，写出来会泄底）和 `s028`（连接池耗尽，`SET GLOBAL max_connections = 30`，只在不带负载时试过；带负载做一次要主人同意这个具体做法）。24 项和场景没有逐项对过，可能有几类还没有场景。
- **另外五个服务要不要也加 `OTEL_GO_X_PER_SERIES_START_TIMESTAMPS`**（现在只有 gateway；不加的话它们晚出现的序列短窗口里还是看不见头一批）。
- **K6b 的 22 个 503 还查不查**：要复现得真的重启一个 broker、等它回来再选举，重复几次。
- **PR #27 什么时候合。**

主人 2026-12-02 已经定了的：

- **盲测暂时先不做**（[plan-changes](progress/plan-changes.md)）。
- **拐点以上（2384 请求/秒）比原来差**：先记着，不单独处理，以后有压测时顺带多看几次（[3b 第 10 轮](notes/3b-rounds/round-10-after-lower-requests.md)）。
- **入口 Envoy 的替身差 5m 放不下**：不专门去挤。

## 下一步

1. 主人定上面几条。
2. 下一次有秒杀的压测时看应用者（`inventory_applier_duration_seconds`、`inventory_stock_pending_backlog`、日志里的 `apply pending`），这是 `ApplyPending` 的修改没验的那一半。
3. 12 月 3 日前后看订单库和 `mysql-main` 内存的基线（12 月 2 日六个 MySQL 实例重启、重建过多次；`mysql-order-0-0` 最后一次是 K6c 的 09:22，其余是 K9 的 06:39 前后；基线从那之后重新算）。
4. 阶段 6：Agent 的轮数上限和提示词。
5. 盲测（推后，要主人有整块时间）。

## 集群现在

**2026-12-02 12:40 UTC 看的。**

- 三个节点 Ready（`k3s-agent-1` 15 GiB），没有不正常的 Pod。探针起着，压测停了，**本机 compose 是停着的**（本机跑测试前先 `make up`）。Prometheus 11:59 重启过一次（加了 `created-timestamp-zero-ingestion`）。
- **镜像**：gateway、order、inventory、payment、orderindex `f3a4d8f-p4`；cdc `f3a4d8f`；agent `2ad4fab`。这一版带着已经撤回的 `MetadataMinAge` 500 毫秒（无害，下次构建就没有了）。五个服务的 release 部署时**没有带 `GO_TAGS=faults`**（没有挂启动开关的 Secret）；只改 values 重新部署时照这样：`IMAGE_TAG=<它现在的 tag> scripts/cluster/services.sh deploy <服务>`，先 `render` 和 `helm get manifest` 比一下。构建带故障代码的镜像是 `GO_TAGS=faults scripts/cluster/images.sh all <服务...>`（tag 带 `-p4`），cdc 不带。gateway 按地址的限流是开着的。告警规则、exporter、kps、入口的策略是仓库现在的样子。
- **MySQL**：三组主从，主库都在序号 0，半同步 ON。六个 Pod 都带 keepalive 的 sysctl（10、3、3），内存 requests 2304Mi、limits 2560Mi。`mysql-order-0-1` 的盘是 K9 里新 CLONE 的。NAS 上多一份手工的 `mysql-main` 备份（`20261202T011724Z`）。
- **Redis**：闸门主库是 `redis-gate-1`（K6a 切过去的，没有回切）；`redis-gate-1` 的卷里有 `broken-k8/`、`broken-k9/` 两份坏的 AOF（没有删）。缓存主库 3、4、5 分在三个节点（K6c 之后换过主）。
- **分布**：五个服务各两个副本、分在两个工作节点；cdc 在 `k3s-agent-1`；入口 Envoy 两个工作节点各一个。优先级：gateway、order、inventory 是 100（不抢占），其余是 0；`service-deferrable` 这个类删了。
- `oppenheimer` 里留着两个空的 `PodNetworkChaos` 对象（K7 的痕迹）。
- **SKU 下次从 13906 起。**
- Agent 的 webhook 仍然关着。
- 操作端的 `kubectl` 要 `export KUBECONFIG=$HOME/.kube/oppenheimer.yaml`（脚本自己会设，手敲的命令不会）。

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
