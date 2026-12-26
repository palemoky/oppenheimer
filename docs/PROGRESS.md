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
| 分支 | `main` 在 `f1a822f`（#70 的合并提交；#69 是 `0267833`）。**开着的 PR：#71（分支 `docs-1226-cluster-maintenance`，只有文档：12-26 这次会话的记录），等主人合并**；合并之后删本地分支、`main` 快进。地图那个 worktree 和两个旧的本地分支删了；远端合并过的旧分支没有删。提交时只 add 自己的文件 |
| 集群上的代码 | inventory、location、order、payment 是 `f1a822f-p4`（`main` 的头，带 #69、#70；12-26 09:11 到 09:12 UTC 部署，退回用 `a52a86f-p4`）；gateway、coupon、risk 是 `a52a86f-p4`（这三个在 `a52a86f` 之后没有代码改动）。**#69、#70 都在集群上了**；orderindex、cdc、recon 是更早的镜像，它们和 `main` 差多少没有核对。**再往集群上放任何东西都要主人在当次会话里单独同意** |
| 并行线 | 本机 8097 上的 `track-demo` 是另一个会话起的旧二进制，没有动。并行时的约定：各用一个检出（worktree 里先 `make tools`）；同一时刻只有一个会话动集群或发压，动之前登记并问主人；本机 compose 共用；`api/proto`、`pkg/`、`go.work` 一边先合进 `main` |

## 上次做到哪

**写于 2026-12-26 约 09:45 UTC。宿主机准备关机超过一天，关机之前的准备做完了（见最后一条），关机由主人自己做。**主人先说“PR 69 和 70 我已经合并了，镜像仓库按建议清理”，看过名单之后说“可以，删完跑垃圾回收并重启仓库的 Pod，也升级下 Ubuntu 的 15 个安全更新”，再说“帮我升级下虚拟机吧”，然后说“69和70上集群”，最后问能不能关机、说“超过一天吧”。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面。这一轮：

- **合并之后的收拾做了**：本地 `main` 快进到 `f1a822f`，删了 `lock-idempotent-acquire`、`ops-map-overlays` 两个本地分支和地图的 worktree。
- **镜像仓库清了**：617 个标签删了 521 个，剩 96 个；跑了垃圾回收，blob 从 3.3G 到 1.1G；重启了仓库的 Pod；留下的 96 个连同每一层都核对过。规则、做法、后果在 [infra/cluster-state.md](infra/cluster-state.md) 的“镜像仓库”一条，名单和日志在 `tmp/registry-cleanup/`（不入库）。要记住的两点：e2e、chaos、bench 留下的两整套镜像删了，下次跑要重新构建；阶段计划里记着的旧实验标签多数已经不在仓库里。
- **Ubuntu 的 15 个安全更新没有装，装不了**：它们是宿主机上 ESM Apps 的更新（ffmpeg 和它的十一个库、`libmbedcrypto16`、`lrzsz`、`python3-pip`，都是 universe 里的包，和 KVM、集群无关），要先把机器挂到 Ubuntu Pro（`sudo pro attach <令牌>`，令牌在主人的 Ubuntu One 账号里，个人免费 5 台）。宿主机普通的更新是 0 个，不用重启。**主人后来定了不装。**
- **三台虚拟机升级并逐台重启了**（07:32 到 07:46 UTC）：各装 43 个包，内核 7.0.0-48 到 7.0.0-56，依次正常重启 `k3s-agent-2`、`k3s-agent-1`、`k3s-server`，服务和探针都开着，没有 drain。MySQL、Kafka、cdc、八个服务都自己恢复，没有要重建的；重启后第一次 `recon-hourly`（08:07 UTC）差异 0。经过、探针失败的次数、响过的告警在 [runbooks/node-reboot.md](runbooks/node-reboot.md) 的“历史”。**出过一个问题：重启之后缓存 Redis 的两个主库（0、5）都在 `k3s-agent-1` 上**，而且重启 `k3s-agent-1` 的那一分钟缓存整个不可用。07:55 UTC 主人同意后在 `redis-cache-1` 上 `CLUSTER FAILOVER`，主库回到三个节点各一个（0、1、2），配对检查通过。原因是主会话在两台之间只看了集群状态和槽数，没有跑 `redis-cache-pairing.sh check`；做法已经写进手册的常见原因 5。闸门 Redis 的主库切到了 `redis-gate-1`，没有切回。
- **#69、#70 上集群了**（09:11:20 到 09:12:45 UTC）：inventory、location、order、payment 换成 `f1a822f-p4`，渲染和线上只差镜像标签，没有迁移。滚动期间探针 180 次全成功，gateway 只有 200 和 202，新 Pod 没有新的 WARN；七把锁都有持有者、在续期；地图的页面和两个新接口经 `port-forward` 看过，集群上没有在途的派单和上报的骑手，所以骑手和连线两层是空的。明细在 [infra/cluster-state.md](infra/cluster-state.md) 的“#69、#70 上集群”一条。留下一件没查的小事：部署时 Prometheus 往 Alertmanager 发告警有一次 `EOF`（12-25 部署时也有过一次），两条 `PrometheusErrorSendingAlerts…` pending 了约 5 分钟，没有响，09:17 UTC 消了。
- **关机之前的准备做了**（[runbooks/planned-shutdown.md](runbooks/planned-shutdown.md) 第 1 到 3 步，09:38 到 09:41 UTC）：探针停了，gateway、order 用 KEDA 的暂停注解、其余六个服务用 `kubectl scale` 缩到 0，八个都是 0/0；三组 MySQL 隔 30 秒两次 `gtid_executed` 不变、主从相同；cdc 的 `order-0`、`order-1` 两条管道的位点和它读的从库相同。第 4 步（不入库的数据备份到 NAS）没有做：这些数据在 Mac mini 上，这次不搬家。**关机没有做**，主人自己来：`ssh ubt 'sudo shutdown -h now'`，等它断电。

## 等主人定的

1. `redis` 命名空间里六个空的 `PodNetworkChaos`（属主是 `redis-cache` 的 Pod）没有动。
2. **chaos、bench 放不下怎么办**：现在只能降副本跑。要么就这样（把那层 values 入库、写进脚本的说明），要么跑之前先把长期运行的那一套缩一半。没有建议哪一个，看以后还跑不跑。
3. 以前留下的：SSE 的看板和告警（现在有数了，可以做；注意 `gateway_stream_connections` 在 Pod 没了之后还留几分钟）；抽查 12 份判分（材料在 `tmp/agent-eval/judge-spotcheck.md`，不入库）；下一个阶段做哪个。

主人已经定了的（更早的在 [progress/phase-9.md](progress/phase-9.md) 里）：

- 12-26（第十二次）“提交文档并推送”：八个文档提交到分支 `docs-1226-cluster-maintenance`，PR #71。
- 12-26（第十一次）“超过一天吧”（主会话问的是“超过一天的话，要我现在把探针和八个服务缩到 0 并确认主从和 cdc 追平吗”）：做了关机之前的第 1 到 3 步。
- 12-26（第十次）“宿主机的15个ESM不更新了”：不挂 Ubuntu Pro，那 15 个 ESM Apps 的更新就这样放着，登录时的提示不用再管。
- 12-26（第九次）“69和70上集群”：inventory、location、order、payment 换成 `f1a822f-p4`。
- 12-26（第八次）“可以”：在 `redis-cache-1` 上 `CLUSTER FAILOVER`，把缓存的主库换回三个节点各一个。
- 12-26（第七次）“帮我升级下虚拟机吧，也没什么坏处吧？”：三台虚拟机装更新并逐台重启。
- 12-26（第六次）“可以，删完跑垃圾回收并重启仓库的 Pod，也升级下 Ubuntu 的 15 个安全更新”：删名单上的 521 个标签、回收、重启仓库的 Pod。
- 12-26（第五次）“PR 69 和 70 我已经合并了，镜像仓库按建议清理”：规则定了（helm 历史里的、`cluster-state.md` 点名的、`*-1a` 留，其余删，删之前给主人看名单）。
- 12-26（第四次）“可以，也把加锁改成幂等”：提交文档、合并 #68、地图推上去开 PR、加锁改成幂等。
- 12-26（第三次）：#67、#68 上集群；量 SSE；收拾；chaos、bench 跑一遍；地图的三个图层。
- 12-26（第二次）“待定项可以都按建议做”：Redis 的修改（#68）；看板下发；**入口的 EnvoyPatchPolicy 先不开**；**两条事件喂的规则继续观察、不改成生效**。
- 12-26：“两个都合并”“部署并冒烟，不发压”；“可以”（#67）；“合并 #67”；“按照收益顺序做优化，然后把 10d 的 SSE 做一下”。上集群的同意只对当次有效。

## 下一步

1. **先问主人宿主机现在开着没有。**关着就等；开机之后照 [runbooks/planned-shutdown.md](runbooks/planned-shutdown.md) 的“开机之后”做（核对是不是正常关机、`middleware.sh mysql` 恢复半同步、去掉 KEDA 的暂停注解、六个服务回到 2 个副本、起探针、`preflight`、看缓存 Redis 的主库有没有挤在一个节点上、停机超过 7 天看 Kafka 的消费位点），把经过记进 `node-reboot.md` 的“历史”。**把服务起回来是动集群，先问主人。**再 `git status`、`gh pr list`：这次会话的文档在 PR #71 里（主人说“提交文档并推送”；`main` 上六周以来都是经 PR 进去的，所以开了分支和 PR，没有直接推 `main`）。
2. 再往集群上部署：`IMAGE_TAG=<提交号>-p4 GO_TAGS=faults scripts/cluster/images.sh all <服务>` 构建（Docker Hub 经代理常超时，失败了重试），**部署时不带 `GO_TAGS`**（`IMAGE_TAG=<tag> scripts/cluster/services.sh deploy <服务>`），先 `services.sh render <服务>` 和 `helm get manifest` 比过；滚 gateway 时从操作端开着经入口的请求循环（要带 `Host: api.oppenheimer.test` 和 `X-User-Id`）。**在 `k3s-agent-1` 上加任何带 requests 的东西之前先算 ADR-0080“后果”里的那笔账**；动集群之前读 [infra/cluster-state.md](infra/cluster-state.md)。
3. 集群上要很多在送的订单时照阶段 10 计划“量连接数（登记）”的做法：数据文件 `~/oppenheimer-k6/data/rider-cluster.json`，门店 81（商家 3）配 SKU 3001，骑手经 `kubectl port-forward svc/gateway` 上报和接单，量完送达、下线。
4. 以后再做压测或故障实验：风控的准备和收尾在[计划文件](plan/phase-9-risk.md)“压测的收尾”和“故障实验”两处，领券的在阶段 8 计划“阶段 8 留下的三个问题”的“三轮共用的”；脚本在 `tmp/9b-faults/`、`tmp/p8-left/`（不入库）；`wait-quiet`、`recon` 带 `LOADTEST_IMAGE_TAG=848a1ad-r9`。**故障注入和发压要主人在当次会话里对具体做法明说同意**，记在这里的同意和笼统的“都做”不算。
5. 提交前跑 `make lint test`、`make test-faults`、`make e2e`（e2e 要 `make up`）；改了告警规则跑 `make rules-test`；新加 runbook 要有固定的七节。**加一个服务或消费组时，`business.yaml` 里 `ServiceMetricsMissing` 和 `ConsumerNotConsuming` 的清单要跟着加**。测试里要造“命令执行了、回复晚到”用 `testredis.Proxy`。
6. 集群上的 e2e：`make cluster-e2e`（约 6 分钟，另加构建镜像；会停订单从库的应用线程，不要和对账同时跑）。换了这七个服务之后没有跑过；它和 chaos、bench 一样要在 `oppenheimer-e2e` 起一套，全套副本可能同样放不下。
7. 模型分工：风控的决策、降级、规则集的替换由主会话（Fable）写或逐行看；别的按 AGENTS.md 的表派出去。
8. 阶段 6 留下、没有排进去的：app 类为什么弱；对照场景以后放最前；Kafka 和 Redis 工具、模型分层、多 Agent 对比、带确认的处置动作。等主人有时间：抽查判分器（**新会话不要替主人填，也不要先把判分器和主会话的标注告诉主人**）；盲测（**和主人说话时不要讲没揭晓的场景的内容**）。

## 集群现在

**09:41 UTC 看的，宿主机关机之前：八个业务服务和探针都是 0 个副本（gateway、order 的 ScaledObject 带着 `autoscaling.keda.sh/paused-replicas=0`），cdc 和三个 recon 的 Deployment 还开着；三组主从、cdc 的两条管道都追平了；三个节点 Ready（内核 7.0.0-56）；在响的只有 Watchdog，两条 `CDCLagging` pending（没有写入时的常态，没有等它）。服务停着的时候别的“没有数据”类告警会陆续响，不用管。缓存 Redis 的主库是 0、1、2，三个节点各一个；闸门的主库在 `redis-gate-1`。明细在 [infra/cluster-state.md](infra/cluster-state.md) 里 12-26 的那几条，动集群之前先读。**这次会话对集群做的：06:31 到 06:33 UTC 清镜像仓库（删 521 个标签、垃圾回收、重启仓库的 Pod）；07:32 到 07:46 UTC 三台虚拟机装更新并逐台重启；07:55 UTC 缓存 Redis 一次 `CLUSTER FAILOVER`；09:11 到 09:12 UTC inventory、location、order、payment 换成 `f1a822f-p4`；09:38 UTC 八个服务和探针缩到 0。上一次会话（12-26 02:00 到 04:43 UTC）对集群做的：

1. 02:01、02:03 UTC：location、gateway 换成 `b46741e-p4`，路由多 `streams` 规则和流量策略 `gateway-streams`。冒烟走了一单。
2. 03:01 UTC：`monitoring.sh dashboards`，9 个看板和仓库一致。
3. 03:27 到 03:43 UTC：七个服务换成 `a52a86f-p4`。
4. 03:32 到 03:48 UTC：量订阅，库里多 501 笔已送达的配送订单（用户 88200000 到 88200499、88199999，门店 81，SKU 3001）。
5. 03:52 到 04:42 UTC：chaos 两遍、bench 一遍，只动 `oppenheimer-e2e` 和共用的中间件，都自己清理了。

- 镜像：inventory、location、order、payment `f1a822f-p4`，gateway、coupon、risk `a52a86f-p4`，orderindex `289bbed-p4`，cdc、recon 没有动。
- 延迟关单的消费组 `order.order-close-delay` 的积压在 900 上下是常态（探针每秒 1 单，900 秒后到期）。
- 待命的那个入口 Envoy 上 `streams` 那个集群没走过流量，滚动 gateway 后它上面的新副本要 60 秒才健康；外面的流量不经过它。
- 操作端的 `kubectl` 要 `export KUBECONFIG=$HOME/.kube/oppenheimer.yaml`。

## 阻塞项与待确认

- **本机 `make test` 连的是 `mysql-test`（3307，内存盘）**，不是 `mysql`（3306）；手工设 `OPPENHEIMER_TEST_MYSQL_DSN` 的地方（比如 location 的 bench）照旧。原因和数在 compose 文件 `mysql-test` 的注释里。
- **偶发失败的测试 12-26 修了一轮**（原来的七条记录在 [progress/phase-9.md](progress/phase-9.md) 里）。再出现时先看没有动的几处：order 的 `reapCallTimeout`、coupon 的 `landGateTimeout` 都是 1 秒；`readdegrade_test.go` 里“整轮清扫 400 毫秒内完成”的断言；`markTimeout` 500 毫秒。**那两个 1 秒不要直接放长**（原因在它们旁边的注释里和 ADR-0088）。
- **e2e 的 `TestFlashSaleNeverOversells` 12-26 在 CI 上又失败了一次**（#70 的第一遍，运行 51902238068，重跑通过）：300 个并发下单里 253 个拿到 503 `STOCK_GATE_UNAVAILABLE`，order 的日志是这 253 次 `Hold` 在 05:31:01.2 到 01.5 这 300 毫秒里一起超过 `gateTimeout`（300 毫秒），同一刻它对别的 Redis 调用（读占用、`readmark`）也超时。闸门的池子 32 条连接启动时就建满了，脚本平时不到 1 毫秒，所以是 Redis 或者 order 进程那一刻整体停顿，不是排队；CI 的产物里没有 Redis 和宿主机的数据，**停顿的是谁没有查到**。加锁不在这条路径上。上一次（12-21，21 个超时）也没有查到原因。再出现时先看 `e2e-logs` 产物里 order 的日志；要查下去得让失败时多收 `docker stats` 和 Redis 的 `SLOWLOG`、`LATENCY`。
- `redisx.Open` 多一步握手（ADR-0088）。本机到 Redis 的端口转发偶尔停顿 1 秒，这一步会跟着慢 1 秒（上限 2 秒，不算错误）。
- **Docker Hub 不稳**：12-26 本机构建镜像两次握手超时，重试就好；CI 上拉 `apache/kafka` 也被拒过一次（`gh run rerun <id> --failed`）。`make cluster-chaos`、`make cluster-bench` 自己构建时遇到了要整个重跑；已经推过的话带 `E2E_SKIP_IMAGES=1 IMAGE_TAG=<tag>`（12-26 清仓库时以前的整套都删了，现在没有可带的标签）。
- 放在会话临时目录里的脚本没有执行权限，要 `bash 脚本` 这样跑：12-26 六个服务滚动时探测因为这个没有起来。

## 设备状态（上次已知）

| 设备 | 状态 |
|---|---|
| MacBook Pro | 备用；只用来远程连 Mac mini |
| Ubuntu 3900X | **2026-12-26 09:41 UTC 还开着，主人说要关机超过一天，关机之前的准备做完了，实际关没关要问主人。**之前：**开机（2026-12-25 11:57 UTC 起；12-23 03:55 UTC 关机修无线网卡，12-24 开过两小时）**，三台虚拟机在运行。**12-25 12:13 到 12:16 UTC 装了全部待升级的包，12:21 UTC 重启过：内核 7.0.0-56（回退用的 7.0.0-48 留着，7.0.0-44 清了），没有待升级的包**；板载口 `enp39s0` 没有链路（12-25 第一次开机起就是，没有查线）；`logrotate.service` 是失败的（cloud-init 的日志在配置里重复定义，12-24 就有，没有修）。**12-26 06:35 UTC 看的**：宿主机普通的更新 0 个、不用重启，登录时提示的 15 个安全更新是 ESM Apps 的，没有挂 Ubuntu Pro 装不了；**三台虚拟机 12-26 07:32 到 07:46 UTC 装了全部待装的包并逐台重启，内核 7.0.0-56，没有待装的包。**12-23 关机前：2026-12-15 开的机，内存 48GB（虚拟机 14、15、14 GiB），k3s 三个节点 Ready，Ubuntu 26.04.1，有线经 PCIe 网卡 `enp41s0` 接在网桥 `br0` 上（千兆，192.168.50.7），Wi-Fi（.8，`ssh ubt`）和板载口（.6，插着一根线）是管理通道；三台虚拟机在运行并设了自启 |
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
