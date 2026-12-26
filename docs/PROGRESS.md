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
| 阶段 | 阶段 1 到 10 的必做项都做完了；阶段 11（Rust 优化）搁置（[ADR-0084](adr/0084-rust-targets-and-comparison.md)）。10d 的 SSE（[ADR-0087](adr/0087-delivery-stream-sse.md)）12-26 在集群上量过连接数了，阶段 10 的计划里那一项勾了。**下一个阶段没有定** |
| 分支 | `main` 在 `b03d924`（#68 的合并提交）。开着的 PR：[#69](https://github.com/palemoky/oppenheimer/pull/69) `ops-map-overlays`（地图的三个图层，CI 全过，**没有合并**；检出在 `.claude/worktrees/agent-aa6a84c26bba77a09`）、[#70](https://github.com/palemoky/oppenheimer/pull/70) `lock-idempotent-acquire`（加锁认得出自己，主检出在这个分支上）。两个都从 `main` 出来、互不相干。远端合并过的旧分支没有删。提交时只 add 自己的文件 |
| 集群上的代码 | gateway、inventory、order、coupon、risk、payment、location 是 `a52a86f-p4`（#68 合并前分支上的提交，代码和 `main` 一样，`main` 多的只是文档）。**#69、#70 都没有上集群。再往集群上放任何东西都要主人在当次会话里单独同意** |
| 并行线 | 本机 8097 上的 `track-demo` 是另一个会话起的旧二进制，没有动。并行时的约定：各用一个检出（worktree 里先 `make tools`）；同一时刻只有一个会话动集群或发压，动之前登记并问主人；本机 compose 共用；`api/proto`、`pkg/`、`go.work` 一边先合进 `main` |

## 上次做到哪

**写于 2026-12-26 约 05:25 UTC。**主人对上一轮的汇总答“可以，也把加锁改成幂等”。上一轮做的（七个服务上集群、量 SSE、chaos 和 bench、地图、收拾）在 [progress/phase-9.md](progress/phase-9.md) 最上面一条，结论没有变。这一轮：

- **#68 合并了**（`b03d924`）。合并前把上一轮的文档提交推了上去；CI 第一次有一个 job 拉 Kafka 镜像被 Docker Hub 拒了，重跑通过。
- **地图开了 PR #69**（两个提交：代码、ADR-0085 的补充和阶段 10 的计划）。CI 同样重跑了一次那个 job，全过。没有合并。
- **加锁改成了幂等的，PR #70**：加锁的脚本在 `SET NX` 没成功、而键里的值就是这次调用的随机值时，返回 fencing 计数器现在的数，不答 0。go-redis 重发回复超时的加锁时，调用方拿到的是第一遍加上的锁，不再是“没抢到、锁却被自己占到过期”。为什么计数器的数就是第一遍的 token、为什么不延长过期，在 [ADR-0088](adr/0088-idempotent-gate-adjust-and-pool-handshake.md) 的补充里。测试改之前失败、改之后通过；`make lint test` 全仓库通过（17 个模块、127 个包）；CI 第一遍 e2e 有一个偶发失败（见“阻塞项与待确认”），重跑全过。用锁的四处调用方不用改。

## 等主人定的

1. **#69、#70 合并不合并**；合并之后要不要上集群（#69 只换 location；#70 动的是 `pkg/lock`，用它的是 order、inventory、payment）。
2. **镜像仓库清不清、按什么规则**：约 600 个标签，“没有部署过的”没有现成的名单，文档里又记着好几层退回用的旧标签。建议的规则：留每个 release 的 helm 历史里出现过的、`cluster-state.md` 里点名的、`*-1a`，其余的删；删之前把名单给主人看。`redis` 命名空间里六个空的 `PodNetworkChaos`（属主是 `redis-cache` 的 Pod）也没有动。
3. **chaos、bench 放不下怎么办**：现在只能降副本跑。要么就这样（把那层 values 入库、写进脚本的说明），要么跑之前先把长期运行的那一套缩一半。没有建议哪一个，看以后还跑不跑。
4. 以前留下的：SSE 的看板和告警（现在有数了，可以做；注意 `gateway_stream_connections` 在 Pod 没了之后还留几分钟）；抽查 12 份判分（材料在 `tmp/agent-eval/judge-spotcheck.md`，不入库）；下一个阶段做哪个。

主人已经定了的（更早的在 [progress/phase-9.md](progress/phase-9.md) 里）：

- 12-26（第四次）“可以，也把加锁改成幂等”：提交文档、合并 #68、地图推上去开 PR、加锁改成幂等。
- 12-26（第三次）：#67、#68 上集群；量 SSE；收拾；chaos、bench 跑一遍；地图的三个图层。
- 12-26（第二次）“待定项可以都按建议做”：Redis 的修改（#68）；看板下发；**入口的 EnvoyPatchPolicy 先不开**；**两条事件喂的规则继续观察、不改成生效**。
- 12-26：“两个都合并”“部署并冒烟，不发压”；“可以”（#67）；“合并 #67”；“按照收益顺序做优化，然后把 10d 的 SSE 做一下”。上集群的同意只对当次有效。

## 下一步

1. **先 `git status`、`gh pr list`，再问“等主人定的”第 1 条。**两个 PR 合并之后删掉本地的分支和地图那个 worktree。
2. 再往集群上部署：`IMAGE_TAG=<提交号>-p4 GO_TAGS=faults scripts/cluster/images.sh all <服务>` 构建（Docker Hub 经代理常超时，失败了重试），**部署时不带 `GO_TAGS`**（`IMAGE_TAG=<tag> scripts/cluster/services.sh deploy <服务>`），先 `services.sh render <服务>` 和 `helm get manifest` 比过；滚 gateway 时从操作端开着经入口的请求循环（要带 `Host: api.oppenheimer.test` 和 `X-User-Id`）。**在 `k3s-agent-1` 上加任何带 requests 的东西之前先算 ADR-0080“后果”里的那笔账**；动集群之前读 [infra/cluster-state.md](infra/cluster-state.md)。
3. 集群上要很多在送的订单时照阶段 10 计划“量连接数（登记）”的做法：数据文件 `~/oppenheimer-k6/data/rider-cluster.json`，门店 81（商家 3）配 SKU 3001，骑手经 `kubectl port-forward svc/gateway` 上报和接单，量完送达、下线。
4. 以后再做压测或故障实验：风控的准备和收尾在[计划文件](plan/phase-9-risk.md)“压测的收尾”和“故障实验”两处，领券的在阶段 8 计划“阶段 8 留下的三个问题”的“三轮共用的”；脚本在 `tmp/9b-faults/`、`tmp/p8-left/`（不入库）；`wait-quiet`、`recon` 带 `LOADTEST_IMAGE_TAG=848a1ad-r9`。**故障注入和发压要主人在当次会话里对具体做法明说同意**，记在这里的同意和笼统的“都做”不算。
5. 提交前跑 `make lint test`、`make test-faults`、`make e2e`（e2e 要 `make up`）；改了告警规则跑 `make rules-test`；新加 runbook 要有固定的七节。**加一个服务或消费组时，`business.yaml` 里 `ServiceMetricsMissing` 和 `ConsumerNotConsuming` 的清单要跟着加**。测试里要造“命令执行了、回复晚到”用 `testredis.Proxy`。
6. 集群上的 e2e：`make cluster-e2e`（约 6 分钟，另加构建镜像；会停订单从库的应用线程，不要和对账同时跑）。换了这七个服务之后没有跑过；它和 chaos、bench 一样要在 `oppenheimer-e2e` 起一套，全套副本可能同样放不下。
7. 模型分工：风控的决策、降级、规则集的替换由主会话（Fable）写或逐行看；别的按 AGENTS.md 的表派出去。
8. 阶段 6 留下、没有排进去的：app 类为什么弱；对照场景以后放最前；Kafka 和 Redis 工具、模型分层、多 Agent 对比、带确认的处置动作。等主人有时间：抽查判分器（**新会话不要替主人填，也不要先把判分器和主会话的标注告诉主人**）；盲测（**和主人说话时不要讲没揭晓的场景的内容**）。

## 集群现在

**04:43 UTC 看的：三个节点 Ready，没有不在 Running 的 Pod，在响的只有 Watchdog（这次会话的 90 分钟里别的都没有响过），`oppenheimer-e2e` 不在。明细在 [infra/cluster-state.md](infra/cluster-state.md) 最上面一条，动集群之前先读。**这次会话对集群做的：

1. 02:01、02:03 UTC：location、gateway 换成 `b46741e-p4`，路由多 `streams` 规则和流量策略 `gateway-streams`。冒烟走了一单。
2. 03:01 UTC：`monitoring.sh dashboards`，9 个看板和仓库一致。
3. 03:27 到 03:43 UTC：七个服务换成 `a52a86f-p4`。
4. 03:32 到 03:48 UTC：量订阅，库里多 501 笔已送达的配送订单（用户 88200000 到 88200499、88199999，门店 81，SKU 3001）。
5. 03:52 到 04:42 UTC：chaos 两遍、bench 一遍，只动 `oppenheimer-e2e` 和共用的中间件，都自己清理了。镜像仓库多了这次的标签。

- 镜像：上面七个 `a52a86f-p4`，orderindex `289bbed-p4`，cdc、recon 没有动。
- 延迟关单的消费组 `order.order-close-delay` 的积压在 900 上下是常态（探针每秒 1 单，900 秒后到期）。
- 待命的那个入口 Envoy 上 `streams` 那个集群没走过流量，滚动 gateway 后它上面的新副本要 60 秒才健康；外面的流量不经过它。
- 操作端的 `kubectl` 要 `export KUBECONFIG=$HOME/.kube/oppenheimer.yaml`。

## 阻塞项与待确认

- **本机 `make test` 连的是 `mysql-test`（3307，内存盘）**，不是 `mysql`（3306）；手工设 `OPPENHEIMER_TEST_MYSQL_DSN` 的地方（比如 location 的 bench）照旧。原因和数在 compose 文件 `mysql-test` 的注释里。
- **偶发失败的测试 12-26 修了一轮**（原来的七条记录在 [progress/phase-9.md](progress/phase-9.md) 里）。再出现时先看没有动的几处：order 的 `reapCallTimeout`、coupon 的 `landGateTimeout` 都是 1 秒；`readdegrade_test.go` 里“整轮清扫 400 毫秒内完成”的断言；`markTimeout` 500 毫秒。**那两个 1 秒不要直接放长**（原因在它们旁边的注释里和 ADR-0088）。
- **e2e 的 `TestFlashSaleNeverOversells` 12-26 在 CI 上又失败了一次**（#70 的第一遍，运行 51902238068，重跑通过）：300 个并发下单里 253 个拿到 503 `STOCK_GATE_UNAVAILABLE`，order 的日志是这 253 次 `Hold` 在 05:31:01.2 到 01.5 这 300 毫秒里一起超过 `gateTimeout`（300 毫秒），同一刻它对别的 Redis 调用（读占用、`readmark`）也超时。闸门的池子 32 条连接启动时就建满了，脚本平时不到 1 毫秒，所以是 Redis 或者 order 进程那一刻整体停顿，不是排队；CI 的产物里没有 Redis 和宿主机的数据，**停顿的是谁没有查到**。加锁不在这条路径上。上一次（12-21，21 个超时）也没有查到原因。再出现时先看 `e2e-logs` 产物里 order 的日志；要查下去得让失败时多收 `docker stats` 和 Redis 的 `SLOWLOG`、`LATENCY`。
- `redisx.Open` 多一步握手（ADR-0088）。本机到 Redis 的端口转发偶尔停顿 1 秒，这一步会跟着慢 1 秒（上限 2 秒，不算错误）。
- **Docker Hub 不稳**：12-26 本机构建镜像两次握手超时，重试就好；CI 上拉 `apache/kafka` 也被拒过一次（`gh run rerun <id> --failed`）。`make cluster-chaos`、`make cluster-bench` 自己构建时遇到了要整个重跑；已经推过的话带 `E2E_SKIP_IMAGES=1 IMAGE_TAG=<tag>`。
- 放在会话临时目录里的脚本没有执行权限，要 `bash 脚本` 这样跑：12-26 六个服务滚动时探测因为这个没有起来。

## 设备状态（上次已知）

| 设备 | 状态 |
|---|---|
| MacBook Pro | 备用；只用来远程连 Mac mini |
| Ubuntu 3900X | **开机（2026-12-25 11:57 UTC 起；12-23 03:55 UTC 关机修无线网卡，12-24 开过两小时）**，三台虚拟机在运行。**12-25 12:13 到 12:16 UTC 装了全部待升级的包，12:21 UTC 重启过：内核 7.0.0-56（回退用的 7.0.0-48 留着，7.0.0-44 清了），没有待升级的包**；板载口 `enp39s0` 没有链路（12-25 第一次开机起就是，没有查线）；`logrotate.service` 是失败的（cloud-init 的日志在配置里重复定义，12-24 就有，没有修）。12-23 关机前：2026-12-15 开的机，内存 48GB（虚拟机 14、15、14 GiB），k3s 三个节点 Ready，Ubuntu 26.04.1，有线经 PCIe 网卡 `enp41s0` 接在网桥 `br0` 上（千兆，192.168.50.7），Wi-Fi（.8，`ssh ubt`）和板载口（.6，插着一根线）是管理通道；三台虚拟机在运行并设了自启 |
| Mac mini | 开机（2026-12-15）；k6 2.4.0，有线接入；2026-11-21 起是开发机和集群操作端（见 `docs/infra/hardware.md`） |
| DS218+ | 开机（2026-12-15）；备份的 NFS 没有单独核对，今晚的备份任务成功即说明它是好的 |

## 本机开发环境

开发机是 Mac mini（2026-11-21 起），干净的 2 库环境。MacBook 时期的明细（4 个订单库、归档、造数的用法）在 [infra/local-dev.md](infra/local-dev.md)。

- `make up` 起依赖（compose，现在起着，17 个容器），`make up-core` 只起 MySQL、Redis、Kafka，够跑 `make test`；`make run` 起九个服务（gateway 8080、order 8081、inventory 8082、payment 8083、orderindex 8084、cdc 8085、location 8087、coupon 8088、risk 8091，gRPC 是 HTTP 端口加 1000，gateway 的管理端口 8089），日志在 `./tmp/logs/`；`make seed` 写示例 SKU；`make e2e` 在独立的 `e2e_*` 库上自己起一套服务（要 8080 等端口空着）。
- 后台起的 `make run` 收不到 Ctrl-C，停它用 `kill -TERM <run-local.sh 的 pid>`。
- 演示页：`go run ./services/location/cmd/track-demo`（默认听 `0.0.0.0:8097`，给主人看的地址是 `http://192.168.50.19:8097/`）；要先 `make up`、`make run`、`make seed`，并且 `location_db` 里有门店和骑手（现在有 2000 家、2000 名，12-25 灌的）。
- k6 在跑的时候不在本机跑测试、lint、构建镜像。

## 历史记录

都是从本文件原样搬出去的，没有删改。别的文档里写“见 PROGRESS.md 的某一段”的，按小节标题到对应的文件里搜。

| 文件 | 内容 |
|---|---|
| [progress/phase-9.md](progress/phase-9.md) | 阶段 9 和之后（10c、10d、12-26 的优化）：以后每次会话的断点（2026-12-21 起；第一次会话之前的那一条在 phase-8.md） |
| [progress/phase-8.md](progress/phase-8.md) | 阶段 8：2026-12-19 起每次会话的断点 |
| [progress/phase-6.md](progress/phase-6.md) | 6a：2026-12-03 起每次会话的断点 |
| [progress/phase-4.md](progress/phase-4.md) | 4a、4b：2026-11-24 到 12-02 每次会话的断点；“4b：B3 的准备”“4a 收尾”“Agent 的模型后端可换”“mysql-main 的内存”等分段记录 |
| [progress/phase-3.md](progress/phase-3.md) | 3a 到 3e：3b 各轮压测、“3b 收尾”、3c 告警质量检查、3d、3e；“开发和操作搬到 Mac mini” |
| [progress/phase-2.md](progress/phase-2.md) | “2a 做到哪”“2c 做到哪”“2d 做到哪” |
| [progress/phase-1.md](progress/phase-1.md) | 1c、1d 时写的“上次做到哪”“下一步”，各步骤留下没做的事 |
| [progress/session-log.md](progress/session-log.md) | 2026-11-11 到 11-17 的会话日志（含教训） |
| [progress/plan-changes.md](progress/plan-changes.md) | 计划变更记录（还在用，接着往后加） |
