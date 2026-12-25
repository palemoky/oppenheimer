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
| 阶段 | **阶段 8（优惠券）、9（风控）都做完了。阶段 11（Rust 优化）12-23 查了选目标的依据之后主人定了先不做**（[ADR-0084](adr/0084-rust-targets-and-comparison.md)，状态是搁置；没有写 Rust 代码）。下一个阶段没有定。**宿主机 12-23 关机修无线网卡，12-25 11:57 UTC 修完开机，升级了包并重启（12:21 UTC），12:29 UTC 八个业务服务和探针恢复了，`recon-daily` 差异 0**（照 [planned-shutdown.md](runbooks/planned-shutdown.md) 的“开机之后”，见“上次做到哪”） |
| 分支 | `phase-11-rust-targets`（从 `main` 的 `d6d3a9b` 起），只有文档，两个提交，**没有推送，没有 PR**。提交时只 add 自己的文件 |
| 做完的 | 阶段 6：评测体系、R1 到 R3、三组工具、检索、`podstat`、留出集、线上换成最终配置、MCP server |
| 没做的 | 清扫任务的创建超时不看“落库跟不上”，恢复时会和消费者抢（12-23 的实验里抢走一张），没有改，等主人定。`chaos.sh`、`fault.sh`、`bench.sh` 改完没有在集群上跑过。阶段 9 留下的：两条事件喂的规则还在观察。阶段 6 的可选项见“下一步”第 6 条 |
| 并行线 | **6c 的处置审批对比实验（手写状态机对 Temporal）2026-12-22 做完，[PR #58](https://github.com/palemoky/oppenheimer/pull/58) 12-22 15:11 UTC 合并了**（另一个会话做的；检出 `.claude/worktrees/phase-6c-approval` 还在）。结论是 ADR-0081（真做的时候用手写的状态机，不引入 Temporal），做法和数字在[设计 6c 处置审批](design/6c-remediation-approval.md)。`go.work` 多了模块 `experiments/remediation`，三份 Dockerfile 各加了一行。为它起的 `mysql-test` 和 `temporal` 两个容器已经停了。并行时的约定：各用一个检出（worktree 里先 `make tools`）；同一时刻只有一个会话动集群或发压，动之前登记并问主人；本机 compose 共用，连 Redis 超时的偶发失败先重跑；`api/proto`、`pkg/`、`go.work` 一边先合进 `main` |

## 上次做到哪

**写于 2026-12-23 约 03:40 UTC。**主人 12-23 说“接下来可以做下 Rust 优化”，问对比是不是单开一个分支好。过程在[阶段 11 计划](plan/phase-11-rust.md)第一项。上一条断点在 [progress/phase-9.md](progress/phase-9.md) 最上面。

- **PR [#62](https://github.com/palemoky/oppenheimer/pull/62) 主人合并了**（`d6d3a9b`）。本地 `main` 已经快进，新分支 `phase-11-rust-targets` 从它起。
- **对比的做法定了**（主人说的“可以”）：不给 Rust 开长期分支，两种实现都留在 `main` 上用开关切；差分测试、微基准、集群上只切开关三层。
- **选目标的依据查完了**：翻了阶段 3、8、9、10 的剖析记录，Go 的业务代码里没有热点（CPU 在系统调用、调度、OTel、Redis 往返上，GC 约 2%；表达式求值 8 条 113 纳秒）。计划里“按热点选”的前提不成立，改成按“语言和运行时可能量得出差别的地方”选（`plan-changes.md` 记了）。
- **[ADR-0084](adr/0084-rust-targets-and-comparison.md) 写了，主人看了之后定了先不做**（原话“看起来阶段 11 收益不大，先不用做了”），ADR 的状态是搁置，`ROADMAP.md` 标回未开始。提议的是：目标一风控的表达式求值器（Rust 写成库，量微基准和 cgo 的开销），目标二只接骑手位置上报一条路由的 Rust 网关。预期都没有量过。
- **主人说要关宿主机修无线网卡（Wi-Fi 是 PCIe 卡，在 `PCI_E3`），关机之前的第 1 到 3 步做完了（03:40 到 03:44 UTC，主人同意的）**，照 [planned-shutdown.md](runbooks/planned-shutdown.md)：探针停了；gateway、order 用 KEDA 的暂停注解缩到 0；inventory、payment、orderindex、**coupon、location、risk** 缩到 0（后三个 runbook 原来没有写：只停前五个时 `mysql-main` 还在变，是 coupon 续发号器的租约、location 清本地消息表；runbook 已经补上）。之后隔 30 秒看两遍，三组主从的 `gtid_executed` 两遍一样、主从一样；cdc 两条管道的位点和订单库一样。Kafka 的消费延迟除了 `order.order-close-delay` 的 895 条（应该是探针的订单还没到期的关单提醒，没有核实）都是 0。**宿主机主人自己关了（约 03:55 UTC 告诉主会话的，关的具体时刻没有记；主会话没有核对是不是正常关完）。**关机时八个业务服务和探针是 0，cdc、三个 recon、中间件、监控是起着的。**12-24 约 02:37 UTC 主人开过一次机（在宿主机上处理 OpenWrt 固件编译，没有动集群），三台虚拟机自启，集群跟着起来了；04:42 UTC 主会话只读核对过**：三个节点 Ready，八个服务和探针还是 0/0，gateway、order 的暂停注解还在；三组主从的 `gtid_executed` 隔 30 秒两遍一样、主从一样，cdc 两条管道的位点和它读的从库一样；三个主库的半同步都是 ON、`clients=1`（没有跑 `middleware.sh mysql`，和 runbook 写的“整机重启后不会自己回来”不一样，没有查原因）；`registry` 命名空间的 Pod 状态是 `Unknown`（在 `k3s-server`，容器是 Terminated、开机后没有被拉起来，没有处理；下次恢复服务前先看它，节点上没有缓存的镜像会拉不下来）。核对完主人又关了机（宿主机日志：12-24 04:47 UTC 正常关完；12-23 那次是 03:55 UTC，也是正常关完）。**12-25 11:57 UTC 主人修完开机了；主人让升级宿主机的包：12:13 到 12:16 UTC 装完（110 个升级，含内核 7.0.0-56、glibc、libvirt、qemu、Docker），清掉旧内核 7.0.0-44，12:21 UTC 重启宿主机（主人同意的，重启前主从和 cdc 是追平的）。重启后核对过（约 12:26 UTC）**：宿主机和三台虚拟机都是正常关机，宿主机内核 7.0.0-56（回退用的 7.0.0-48 留着），三个节点 Ready，70 个 Pod 全部就绪（`registry` 也起来了），`Kafka` Ready，三组主从的 `gtid_executed` 和重启前一样、主从一样、半同步都是 ON，cdc 两条管道的位点和从库一样，缓存 Redis 的三个主库分在三个节点；在响的只有 `MySQLBackupStale`（三个）、`ReconNotRunning`（停机错过的定时任务，等下一次成功或手工跑）和 Watchdog。**12:29 UTC 主人同意后把服务和探针起回来了**（去掉 gateway、order 的暂停注解，另外六个回到 2 个副本，`probe-start`）：八个服务 2/2，探针第一分钟 17 成功 43 个 503，之后每分钟 60 次全成功；`preflight` 只有消费延迟一项不过（三四十条，都在 `recon.cdc-orders`，runbook 写的正常现象）；闸门主库在 `redis-gate-0`；**12:33 UTC 手工跑 `recon-daily`，差异 0**。`order.close.delay` 里关机时没到期的 895 条关单提醒被 24 小时的保留期删了（超时关单有清扫任务兜底），消费组的 lag 因此虚高到 12:45 UTC 才回到 900 上下。`middleware.sh mysql`、手工备份没有跑（半同步本来就是 ON；备份等 19:00 UTC 的定时任务）。经过记在 [node-reboot.md](runbooks/node-reboot.md) 的“历史”。
- 这次只改了文档：ADR-0084 和索引、阶段 11 计划、`ROADMAP.md`、`plan-changes.md`、`versions.md`（待引入表里 Rust 的阶段号 8 改成 11）、`planned-shutdown.md`、本文件；分两个提交，在分支上，没有推送。没有跑 `make lint test`（没有代码改动）。
- **没有写 Rust 代码**。本机有 rustc 1.100.0（2026-11-09 的），是不是最新的稳定版没有去官方发布页查，`versions.md` 没有登记。
- 本机 compose 没有动。

- 知道的小毛病：`RiskBlockedTrailLost` 在这次压测里响过一段（02:14 起），没有查。命名空间里留着三个空的 `PodNetworkChaos`（Chaos Mesh 的痕迹，没有删）。`tmp/p8-left/lock-probe3.sh` 里读 `innodb_trx` 的那一条在有流量时大多报错。`BreakerOpen` 在领券的断库几轮里没有响（这次 order 的响了），没有查。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上，没有用到。`loadtest.sh recon` 不带券的库。`loadtest.sh preflight` 的消费延迟一条过不了，各轮带 `ROUND_SKIP_PREFLIGHT=1`。

## 等主人定的

1. 主人修完网卡开机后说一声，主会话做“开机之后”的步骤。之后下一个阶段做哪个（`docs/ROADMAP.md`）。
2. **清扫任务的创建超时要不要也看“落库跟不上”的记号**：建议不急着改。只影响断库那一刻正好做到一半的订单（每条 lane 最多一张），用户看到明确的失败。要改的话是 order 的 `Sweeper` 里加一次和回收任务一样的检查，涉及订单状态，由主会话写。
3. 这次的文档改动提交不提交、开不开 PR（分支 `phase-11-rust-targets`）。
4. 两条事件喂的规则什么时候从观察改成生效：建议不变，先观察几天。
5. `chaos.sh`、`bench.sh` 在集群上跑一遍确认资源放得下；bench 的 1b 要不要关掉风控那一跳。都不急。
6. 抽查 12 份判分（材料在 `tmp/agent-eval/judge-spotcheck.md`，不入库）：推后了。

主人已经定了的：

- 12-23（第五次）：“接下来可以做下 Rust 优化”；对“不用长期分支、两种实现都留在 `main` 上用开关对比”说了“可以”；PR #62 主人自己合并了。看了 ADR-0084 之后：“看起来阶段 11 收益不大，先不用做了”。
- 12-23（第四次）：“可以合并 PR61，故障实验可以做”。都做了。
- 12-23（第三次）：“都按建议”（合并 PR #60；order 上集群；改两个工作节点的 kubelet、重启 `k3s-agent`、滚动重启三组 MySQL；再做一次断库实验）。都做了。
- 12-23（第二次）：“都按建议”（实验的记录提交开 PR；背压的索引保留时间改长；MySQL 加 `tcp_retries2`；order 的回收任务照做）。都做了。
- 12-23：“都按建议，可以合并 PR59”、“都可以按建议做”。都做了，逐条在 [progress/phase-9.md](progress/phase-9.md) 的断点里。
- 12-22：“可以做阶段 8 留下的三个问题”“做下小项”“同步下文档”。都做完了。
- 12-22：6c 对比实验的四件事都按建议（另一个会话，PR #58 已合并；[设计](design/6c-remediation-approval.md)第 8 节）：ADR-0081 采纳；实验的代码留在仓库里；CI 不起 Temporal 的开发版 server；**不接 Langfuse**，改成给模型调用打 OpenTelemetry 的 GenAI span 进 Tempo（没有做，登记在阶段 6 计划的 6c）。
- 12-21 定的事（阶段 8 的压测、故障实验、闸门的内存、测试用的 MySQL、告警）在 [progress/phase-8.md](progress/phase-8.md) 的“主人定过的事”。阶段 9 的各件（12-21、12-22）都做完了，逐条的原话在 [progress/phase-9.md](progress/phase-9.md) 各条断点里。
- 12-20 定的事（分片、压测、第二版的设计）、12-19 定的事在 [progress/phase-8.md](progress/phase-8.md) 的“主人定过的事”。
- 12-18 及更早定的事（R1 到 R3 期间的）在 [progress/phase-6.md](progress/phase-6.md) 的“主人定过的事”。

## 下一步

1. **宿主机 12-23 约 03:55 UTC 起是关着的，先问主人开没开**。关机之前的第 1 到 3 步做完了（见“上次做到哪”）；开机之后照 [planned-shutdown.md](runbooks/planned-shutdown.md) 的“开机之后”（半同步、服务和探针、Redis 主库的位置、错过的备份和对账），并核对网卡的名字没有变（`docs/infra/hardware.md`：PCIe 网卡的接口名跟着插槽走，连不上时从板载口 192.168.50.6 登录）。之后等主人挑下一个阶段；阶段 11 搁置了，要做时从 ADR-0084 接着来。**在 `k3s-agent-1` 上加任何带 requests 的东西之前先算 ADR-0080“后果”里的那笔账**（余 45m）；两个工作节点按内存 requests 是 92%、94%。coupon 上集群：`IMAGE_TAG=<提交号>-p4 GO_TAGS=faults scripts/cluster/images.sh all coupon`，`services.sh render coupon` 和 `helm get manifest` 比过再 `deploy coupon`。
2. 以后再做压测或故障实验：风控的准备和收尾在[计划文件](plan/phase-9-risk.md)“压测的收尾”和“故障实验”两处，领券的在阶段 8 计划“阶段 8 留下的三个问题”的“三轮共用的”；脚本在 `tmp/9b-faults/`、`tmp/p8-left/`（不入库）；`wait-quiet`、`recon` 带 `LOADTEST_IMAGE_TAG=848a1ad-r9`。**领券的压测现在带着风控那一跳，和 12-21 之前的数不能直接比。故障注入要主人在当次会话里明说同意**，上一个会话记在这里的同意不算。
3. 提交前跑 `make lint test`、`make test-faults`、`make e2e`（e2e 要 `make up`，不只是 `up-core`）；改了告警规则跑 `make rules-test`；新加 runbook 要有固定的七节。**加一个服务或消费组时，`business.yaml` 里 `ServiceMetricsMissing` 和 `ConsumerNotConsuming` 的清单要跟着加**：risk 上集群时要加它和消费组 `risk.decisions`；那时还要改的脚本清单在阶段 9 计划“骨架”一项。
4. 集群上的 e2e：`make cluster-e2e`（约 6 分钟，另加构建十个镜像约 6 分钟；会停订单从库的应用线程，不要和对账同时跑）。加一个服务时要改的：`scripts/cluster/e2e.sh` 的镜像清单、`e2e.Dockerfile`、`test-job.yaml` 的变量、需要基线数据的加进 `seed-job.yaml`。
5. 模型分工：风控的决策、降级、规则集的替换由主会话（Fable）写或逐行看；表达式、过滤器、测试、脚本、chart 可以派出去（9a 就是这么分的）。
6. 阶段 6 留下、没有排进去的：app 类为什么弱；对照场景以后放最前；Kafka 和 Redis 工具、模型分层、多 Agent 对比、带确认的处置动作。等主人有时间：抽查判分器（**新会话不要替主人填，也不要先把判分器和主会话的标注告诉主人**）；盲测（**和主人说话时不要讲没揭晓的场景的内容**）。

## 集群现在

**节点、coupon 和 gateway 的镜像和配置、两个对账 CronJob、在响的告警、故障对象、闸门的 Redis 是 2026-12-23 02:40 UTC 看的；其余服务的镜像和副本数是 12-22 16:20 UTC 看的（order 除外，见下）；风控的配置是 12-22 12:00 UTC 看的；coupon 的开关是 12-21 07:10 UTC 看的；券的三个库的结构是 12-20 18:20 UTC 看的；`mysql-main` 的盘是 12-20 16:50 UTC 看的；payment、order 的 Pod、另两个库的迁移是 12-20 05:36 UTC 看的；其余 Pod、故障对象是 12-19 05:00 UTC 看的；MySQL、Redis、cdc、Kafka 是 12-15 12:45 看的；其余各条是 12-07 看的，没有重新核对。**

- **宿主机 12-23 03:55 UTC 关机修无线网卡，关机前八个业务服务和探针都缩到了 0；12-24 02:37 到 04:47 UTC 开过一次机，没有动集群；12-25 11:57 UTC 起开着，12:21 UTC 升级包之后又重启了一次，约 12:26 UTC 核对过节点、中间件、主从、cdc 都正常；12:29 UTC 八个服务回到 2 个副本、探针起了，12:43 UTC 在响的是 `MySQLBackupStale`（三个，等 19:00 UTC 的备份）、`ReconNotRunning`（12:43 手工的 `recon-daily` 刚跑完，没有再看它消没消）、`NodeRebooted`（三个）和 Watchdog（见“上次做到哪”）。下面各条除了副本数，写的是 12-23 关机之前的样子，没有逐条重新核对。**三个节点 Ready，`Kafka` 资源 Ready。压测停着（12-23 02:16 UTC 停的），本机 compose 停着。没有进行中的故障实验，没有 `NetworkChaos`，`oppenheimer` 上没有 Chaos Mesh 的注解，命名空间 `oppenheimer-e2e` 删了，三个备份的 CronJob 都没有暂停；`oppenheimer` 和 `redis` 里各有几个 `spec` 为空的 `PodNetworkChaos` 对象（基线和 K7 的痕迹，没有删）。
- **在响的告警**（12-23 02:40 UTC）：下单可用性的中速、慢速燃烧和支付可用性的中速燃烧（order 的断库实验烧掉的，会自己消）和 Watchdog。gateway 是平常的配置（按地址的限流开着），gateway、order 的 KEDA 没有暂停。告警规则和看板 12-20 09:23 UTC 下发过，带 coupon 的 `CouponExpireStalled`、`CouponExpireFailing` 和看板上过期、提醒的三个面板；**12-22 约 12:38 UTC 又下发了一次，多 `RiskUnavailableFast`（PR #57）**。
- **风控（12-22 12:00 UTC 看的）**：risk `e50dbfc-p4` 两个副本，**CPU requests 300m 加边车 100m（12-22 12:48 UTC 部署，清单在 `main` 上，PR #57；退回：`risk.yaml` 改回 100m、去掉 `istio.proxy` 再 `services.sh deploy risk`）**，**gateway 到 risk 的 `maxEjectionPercent` 是 50（12-22 10:50 UTC 下发，清单在 `main` 上，PR #55；退回：改回 100 再 `services.sh deploy gateway`）**，gateway 也换成了 `e50dbfc-p4`（带 `RISK_ADDR: risk:9089`；**退回**：values 里删掉这一行再部署，或者关 gateway 的开关 `risk`）。`mysql-main` 多 `risk_db`（规则集第 1 版是默认的那份；留痕里有部署时验证留下的几百行，用户 88000201、88000202）；命名空间 `redis` 多 `redis-risk`（单实例，在 `k3s-server`，不持久化）；网格里多 risk 的路由、并发上限和访问控制 `risk-callers`；Secret `risk-verify`（验证凭证的密钥，脚本生成的，轮换见 `docs/runbooks/risk-rules.md`）。消费组 `risk.decisions`、`risk.features`。看板 `Oppenheimer / risk 风控`。发布规则集、回放用 `scripts/cluster/risk.sh`。12-22 压测留下的：SKU 14457 到 14487（商家 7）、SKU 14488 到 14518、约 67 万笔订单、券的模板 15 和批次 49（总量 50 万，领了约 4.9 万张）、留痕里攻击号段 9000000000 起的记录；`redis-risk` 35 MiB；仓库里多一个 chaos 镜像 `848a1ad-r9`（带着没提交的 Dockerfile 修复构建的）。
- **节点和 MySQL**（12-23）：两个工作节点的 kubelet 放行 `net.ipv4.tcp_retries2`（`configz` 里 `allowedUnsafeSysctls` 三项）；三组 MySQL 六个实例 01:37 到 01:40 UTC 重启过，`tcp_retries2=6`，主库都是序号 0。回退：chart 的 `tcpRetries2` 设成 `null` 再 `middleware.sh mysql`。
- **镜像**：order `3dd027c-p4`（12-23 01:34 UTC；退回用 `27a2035-p4`，没有迁移）。coupon `203bb57-p4`（12-23 01:19 UTC，PR #60 分支上的提交，带 ADR-0082 和一小时的索引保留时间；退回用 `fd7ba26-p4`，再往前 `ddbf7b1-p4`，都没有迁移，闸门里多的键 `gate:behind_at` 一小时后自己过期；再往前是 `23e461d-p4`、 `1feb8f3-p4`，再往前是 `8662c92-p4`、`51aa378-p4`，迁移 `00007` 只加了一列、旧版本不读它，**退回之后 gated 的批次会被旧版本当成 direct 来领，先别再打它们**；**不能退回分片之前的镜像**：旧表已经改名成 `moved_*`，而且新版本写过数据，出问题往前修）；payment、order、gateway `27a2035-p4`（12-20 05:32 到 05:34 UTC 部署；退回用 gateway、order、coupon 的 `b08e397-p4` 和 payment 的 `289bbed-p4`，次序 gateway、order、payment、coupon，退之前先让处理中的退款走完，recon 不往回退），inventory `b08e397-p4`，orderindex `289bbed-p4`（都带 V6）；两个对账 CronJob 是 recon 的 `51ffeb9-p4`（12-20 13:53 UTC，读券的全局库加分片库；`recon-daily` 带 `coupon`、`refund` 两对），`recon-changes` 12-22 15:24 UTC 也换成了 `51ffeb9-p4`（退回用 `6b115e4`），`recon-stock`（`6b115e4`）、`recon-totals`（`4cf911d`）没有换；仓库里 12-22 多了没有部署的镜像：coupon 的 `3556722-dirty-20261222152318-p4`（带 `REDIS_POOL_SIZE`）和集群 e2e 用的十个 `3556722-dirty-20261222160317`；cdc `a5e9bfd`；agent `fb4c21b`（12-19 换成最终配置 O，并带 MCP 的 `/mcp`；只退掉 MCP 用 `AGENT_IMAGE_TAG=a2e5db3 scripts/cluster/monitoring.sh agent`，退回最小版本用 `2ad4fab`）。六个服务的 release 部署时**没有带 `GO_TAGS=faults`**（没有挂启动开关的 Secret）；只改 values 重新部署时照这样：`IMAGE_TAG=<它现在的 tag> scripts/cluster/services.sh deploy <服务>`，先 `render` 和 `helm get manifest` 比一下。构建带故障代码的镜像是 `GO_TAGS=faults scripts/cluster/images.sh all <服务...>`（tag 带 `-p4`），cdc 不带。gateway 按地址的限流是开着的（mixed 570 请求/秒从一个地址打，约三成请求是 429，这是常态）。
- **MySQL**：三组主从，主库都在序号 0，半同步 ON。三个从库的盘都是 12-06 08:40 UTC 前后新 CLONE 的（停电后重建）。`mysql-main`、`mysql-order-0` 的 helm release 12-06 多了一个 revision（核对时跑了 `middleware.sh mysql`，内容没有变；`mysql-order-1` 没有轮到）。`server.cnf` 有 `admin-address=127.0.0.1`，连接占满时从 Pod 里连 33062 进去。六个 Pod 都带 keepalive 的 sysctl（10、3、3），内存 requests 2304Mi、limits 2560Mi。binlog 保留 1 天。NAS 上多一份手工的 `mysql-main` 备份（`20261202T011724Z`）；最近一次备份是 12-17 19:00 到 20:02 UTC 定时的三份（都成功）；`recon-daily` 12-15 12:36 手工跑的一次差异 0，21:30 定时的那次成功。
- **Redis**：闸门主库在 `redis-gate-0`（`k3s-agent-1`；12-22 15:57 UTC 强杀 `redis-gate-1` 切过去的，没有切回），内存 162 MiB / 768 MiB（21%，12-23 00:50 UTC；批次 59 的键在 02:20 UTC 前后被卸掉）；`redis-gate` 的 CPU requests 是 100m（过载时它抢不到 CPU，见“等主人定的”第 2 条）；`redis-gate-1` 的卷里有 `broken-k8/`、`broken-k9/`，`redis-gate-0` 的卷里有 `broken-20261206/`，都是坏的 AOF（没有删）。缓存主库是 3（`k3s-server`）、4（`k3s-agent-2`）、5（`k3s-agent-1`），12-06 手工切过一次。
- **cdc**：`order-0` 管道 12-06 重做过全量，位点是新的；`order-1` 没有动。
- **分布**：五个服务各两个副本、分在两个工作节点；cdc 在 `k3s-agent-1`；入口 Envoy 两个工作节点各一个。优先级：gateway、order、inventory 是 100（不抢占），其余是 0。
- **券的分片（12-20 13:51 UTC 起）**：`mysql-main` 上是全局库 `coupon_db`（迁移到 `00007`；模板、批次、`coupon_batch_slot`；七张 `moved_*` 旧表 12-21 删了）加分片库 `coupon_db_0`（slot 0、2、4、6）、`coupon_db_1`（slot 1、3、5、7），备份带上了这两个库；`mysql-main` 的 release 是 revision 40。下面“券”那一条里说的 `coupon_db` 的表（券、锁定记录、`outbox`）现在都在分片库里。12-20 压测多了模板 11 和批次 11、13、15、17、19、21，共约 26 万张券（用户号 2^39 起，不清）。12-22 又多了四个 gated 的批次（模板 11，总量各 200 万）：51（71.4 万张）、53（22.1 万张）、55（5.6 万张，另有 10921 人得到过 200、没有券，是断库实验丢的）、57（23.2 万张）；12-23 多了批次 59、61（各 6.7 万张，两次断库实验的，没有丢人）。12-20 分片的冒烟多了模板 9、批次 9（减 1 元，总量 20），88000003 一张已核销的券和一笔已支付的订单，88000004 一张可用的券和一笔取消的订单。
- **券**：`mysql-main` 上多了 `coupon_db`（备份带上了它）；网格里多了 `coupon` 的路由、两条并发上限和访问控制 `coupon-callers`。库里有冒烟留下的模板 1、批次 1（满 100 减 20，总量 10，12-20 过期）和用户 88000001 的两张券、三笔订单，用户 88000002、88000003 各两张可用的券（验证熔断器时领的）和各一笔 14:01 UTC 下了又取消的订单；12-20 又多了模板 3、批次 3（商家 1 的店铺券，满 100 减 10，总量 100）、88000002 一笔两张券的已支付订单、88000003 三笔失败或取消的订单和三张可用的券；12-20 05:34 UTC 退款的冒烟又多了 88000003 一笔已支付、已退完的订单（两张退款单），它的三张券都可用；SKU 1002 一共卖出 5 件。`coupon_db` 的迁移到 `00004`（`user_coupon.remind_at`、`outbox` 表；Kafka 里多了 topic `coupon.events`）；12-20 09:23 UTC 过期的冒烟又多了模板 5、7 和批次 5、7，88000003 多两张券（一张 `EXPIRED`，一张 12-22 10:23 UTC 到期、等提醒）。别的库的迁移：`payment_db` 到 `00004`、两个订单库到 `00008`（退款的表和 `payments.refunded_amount`），订单表和冷库多了 `coupons` 列。回退：gateway 和 order 的 values 删掉 `COUPON_ADDR` 再部署。
- **位置服务（阶段 10，12-20 上的集群；没有重新核对，照阶段 10 的断点写的）**：location `0a657dd-p4`（两个副本，带 `ORDER_EVENTS_CONCURRENCY`；退回：gateway、order 的 values 删掉 `LOCATION_ADDR` 再部署）；`mysql-main` 多 `location_db`（压测灌的 10 万家门店、5 万名骑手，没有骑手被占）；命名空间 `redis` 多 `redis-geo`（在 `k3s-server`）；网格里多 location 的路由、并发上限和访问控制 `location-callers`；入口对 `/api/v1/rider/` 答 404；Kafka 多 `dispatch.events`、消费组 `location.order-events`；`recon-hourly` 多一对 `dispatch`；`strimzi-cluster-operator` 在 `k3s-server` 上。
- **SKU 下次从 14539 起**（14519 到 14538 是 12-23 验 order 回收任务的断库实验用的，14488 到 14518 是 12-22 风控的故障实验和后面两轮 300 单/秒用的，14457 到 14487 是 12-22 风控压测用的，14437 到 14456 是 R1、R2 用的，14326 到 14436 是阶段 10 用的，14286 到 14325 是留出集用的，13986 到 14145 是 R1 用的，14146 到 14185 是 R2 用的，14186 到 14265 是 R3 用的，14266 到 14285 是验证 `s006` 用的）。gateway 两个副本的重启次数是 2 和 1（12-18 验证 `s006` 时被 OOM 杀的，计划内）。
- Loki（`loki-0`）的重启次数是 3（最后一次是 12-06 16:21 UTC 的 OOM，设计 6b 的 5.3），内存上限 3Gi、单次查询最多读 1 GB、时限 30 秒。
- Tempo（`tempo-0`）：块列表 12-07 修好了（约 02:30 UTC 看的：块数从 1694 降到 52，轮询没有再出错）；卷里多了 `broken-20261206/`（一个全是 0 字节的块，没有删）。
- `monitoring` 里多了一个 ConfigMap `agent-ops-notes`（12-06 部署，`data` 现在是空的；压测起来时脚本往里写 `steady-load`，停的时候删）。
- Agent 的 ClusterRole `oppenheimer-agent-readonly` 12-07 多了 Istio 六种资源的只读。
- 三组 MySQL 12-07 各多了一个只读账号 `agent`（只有 `PROCESS`、`REPLICATION CLIENT`、`performance_schema` 的 `SELECT`），Secret `monitoring/agent-mysql-auth`。
- Agent 的 webhook 仍然关着。集群里的 Agent 不参加评测，12-19 起带概况、运维备注（ConfigMap 挂成卷）、Tempo、Istio、MySQL、`podstat`；它卷上的历史运行 2026-12-24 起陆续到期，本地已有一份。
- 操作端的 `kubectl` 要 `export KUBECONFIG=$HOME/.kube/oppenheimer.yaml`（脚本自己会设，手敲的命令不会）。

## 阻塞项与待确认

- **本机 `make test` 连的是 `mysql-test`（3307，内存盘）**，不是 `mysql`（3306）；手工设 `OPPENHEIMER_TEST_MYSQL_DSN` 的地方（比如 location 的 bench）照旧。为什么：每个用例各建一套库（order 一套 384 张表），落盘的实例上 order 一个包要 814 秒，原因和数在 compose 文件 `mysql-test` 的注释里。它的内存盘上限 4 GB，全仓库跑完用了约 370 MB。
- **`pkg/ratelimit` 的 `TestBurstThenDeny/redis` 在 CI 的 `faults` job 上偶发失败过一次**（2026-12-20，PR #42 的 `ef96271`，只重跑这个 job 通过）：`RetryAfter = 317ms, want about 500ms`。Redis 那个变体的令牌桶按真实时钟走，前 5 次请求在 CI 上花了约 180 毫秒，第 6 次算出来的等待时间就少了这么多，测试只容 ±50 毫秒。那次没有改这个包。和下一条在同一个 job 里前后脚出现，像是那段时间 CI 的机器偏慢（没有证实）。再出现时把容差改成按实际流逝的时间算。
- **order 的 `TestSweeperSlotTimeoutSkipsHungDB` 在 CI 的 `faults` job 上偶发失败过一次**（2026-12-20，PR #42 的 `b65e130`）：健康库上那一条关单语句自己超过了 100 毫秒的时限（`close expired order failed ... context deadline exceeded`），订单没被关掉。那次没有改扫描器，本机带标签通过。没有改，再出现时查（和下一条是同一类：真实时间的短时限）。 **2026-12-20 本机又各见一次同一类**：`make test` 里 inventory 的 `TestAppliersKeepUpWithSteadyWrites`（最慢的一次 `ApplyPending` 1.98 秒，上限 1.5 秒）、`make test-faults` 里 order 的 `TestSweeperHungReplicaFallsBackInTime`；那次没有改这两个服务，重跑都通过。
- **order 的两个带故障标签的用例在 CI 上偶发失败过一次**（2026-12-19，PR #35 的 `faults` job，`af79972`，重跑通过）：`TestSubmitResumesAfterLandingDropsReapedOrder`、`TestLandingHealthIgnoresMessagesThatExerciseNothing`，都是认领闸门占用的那一次 Redis 调用超过了 `gateTimeout`（300 毫秒，真实时间）。出错在券的逻辑之前；本机整包带标签跑通过。这次给这个包加了 17 个券的用例（几组是并发的），包变重可能让它更容易出现。没有改，再出现时查。 **2026-12-20 本机带标签又见到同一类**：`TestCouponConcurrentSameCoupon`（`claim hold ... context deadline exceeded`）、`TestSweeperHungReplicaFallsBackInTime`、`readmark` 的 `TestStampConcurrent` 和 `TestStampOnlyMovesForward`（连本机 Redis `i/o timeout`，卡 1 秒），各一次，都出在连着跑了二十多分钟测试之后；那次没有改 order，单独重跑 5 遍都过。
- **`pkg/stockgate` 的 `TestReturnIsIdempotent` 在本机 `make test-faults` 里失败过一次**（2026-12-23，`return hold 1001: i/o timeout`，`make up` 刚起完全套容器时跑的，重跑通过）：和下面几条一样是本机 Redis 忙的时候超时。
- **order 的 `TestDisplayReadGateLimitDoesNotTripBreaker` 在本机偶发失败过一次**（2026-12-02，`open redis: redisx: ping 127.0.0.1:6379: i/o timeout`，本机 compose 刚起来几分钟、同时在跑全仓库的测试；那一轮没有改 order 的代码，重跑通过）。没有查，再出现时再说。2026-12-21 coupon 的 `TestGatedConcurrentNoOversell` 出过同样的一次（也是全模块一起跑的时候，重跑两遍没有再出现）。
- **`TestLandConcurrentRedeliveredShuffled` 在 CI 上偶发失败过一次**（2026-11-22，`0db0499`，重跑通过）：主人定了暂时不改，再出现时再说，见“3b 收尾”一段。 **2026-12-23 本机 `make test` 又见一次**，同一个包里还有 `TestLandConcurrentSameIdempotencyKey`：认领闸门占用的 Redis 调用超时、熔断器跟着打开（`claim hold ... context deadline exceeded`、`stock gate: breaker: open`），全仓库连着跑了十几分钟之后出的；那次只给 `pkg/stockgate` 加了两个方法，从 order 起重跑全过。
- **`pkg/cache` 的 `TestConcurrentColdKeyLoadsOnceInProcess` 在本机带 `-race` 时偶发失败**（2026-11-24 发现，`loaded 2 times, want 1`，和当天的改动无关）。**直接原因查到了（2026-11-24 09:10 UTC，用一份带日志的临时用例，已删）**：每次失败都恰好有一个 `Get` 开头那次读 Redis 超过了 200 毫秒的短时限（`readTimeout`，日志 `cache read failed, loading from source ... context deadline exceeded`）。它被当成“Redis 不可用”，不再碰 Redis、直接回源；这时第一趟回源（100 毫秒）已经结束，singleflight 里没有可搭的，于是多回源一次。**这是代码按设计在走**（1d 的 6.18：Redis 挂住时不让请求等），不会读到错的值；用例断言的“恰好 1 次”默认了没有一次读会超过 200 毫秒。失败率：机器空闲时 30 次里 3 次，有别的编译在跑时 40 次里 6 次；先用 100 个并发的 `PING` 把连接池预热之后降到 100 次里 2 次、150 次里 2 次（仍然是同一条日志）。**没有查到的**：预热之后为什么还会有读超过 200 毫秒（连接池 32 个连接、100 个并发，带 `-race`；失败的那几轮里同时有 5 到 10 个 `Get` 慢到 190 毫秒以上，像是一批连接一起卡了一下，没有再往下查）；不带 `-race` 会不会出现没有试。**主人定了按建议改（2026-11-24）**：`Config.ReadTimeout`（默认仍是 200 毫秒）加了，这个用例把它设成 5 秒，并且先用并发的 `PING` 把连接池建满（`warmPool`）。**改完失败率从约一成降到 300 次里 2 次，没有清零**：剩下的失败每次都卡整整 1 秒，日志是 go-redis 自己的读超时（`i/o timeout`）。继续查到的：新建的 go-redis 客户端上 100 个并发的首次 `GET`，约 9% 超过 150 毫秒，集中在 1 秒，最长 4 秒（像 TCP 握手重传的间隔）；8 个并发时一次都没有；不经过 go-redis、直接 TCP 连 8 个并发也没有。**推断（没有证实）**：一下子建几十条连接时，本机经容器端口转发（OrbStack）偶尔有连接卡住，是本机环境的事，不是缓存的逻辑；连续跑几百遍时前一遍留下的大量建连断连 让它更容易出现。CI（Linux）上这个用例有没有失败过没有专门查。再出现时先看是不是卡 1 秒。

## 设备状态（上次已知）

| 设备 | 状态 |
|---|---|
| MacBook Pro | 备用；只用来远程连 Mac mini |
| Ubuntu 3900X | **开机（2026-12-25 11:57 UTC 起；12-23 03:55 UTC 关机修无线网卡，12-24 开过两小时）**，三台虚拟机在运行。**12-25 12:13 到 12:16 UTC 装了全部待升级的包，12:21 UTC 重启过：内核 7.0.0-56（回退用的 7.0.0-48 留着，7.0.0-44 清了），没有待升级的包**；板载口 `enp39s0` 没有链路（12-25 第一次开机起就是，没有查线）；`logrotate.service` 是失败的（cloud-init 的日志在配置里重复定义，12-24 就有，没有修）。12-23 关机前：2026-12-15 开的机，内存 48GB（虚拟机 14、15、14 GiB），k3s 三个节点 Ready，Ubuntu 26.04.1，有线经 PCIe 网卡 `enp41s0` 接在网桥 `br0` 上（千兆，192.168.50.7），Wi-Fi（.8，`ssh ubt`）和板载口（.6，插着一根线）是管理通道；三台虚拟机在运行并设了自启 |
| Mac mini | 开机（2026-12-15）；k6 2.4.0，有线接入；2026-11-21 起是开发机和集群操作端（见 `docs/infra/hardware.md`） |
| DS218+ | 开机（2026-12-15）；备份的 NFS 没有单独核对，今晚的备份任务成功即说明它是好的 |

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
- `make run` 启动服务（2026-12-21 起是九个，多了 location 8087、coupon 8088、risk 8091；订单库是 4 个时加 `ORDER_DBS=4`；gateway 8080、order 8081、inventory 8082、payment 8083、orderindex 8084、cdc 8085；gRPC 端口是 HTTP 端口加 1000），`make seed` 写入示例 SKU（1001 到 1003 属于商家 1，2001 属于商家 2），`make e2e` 在独立的 `e2e_*` 库上跑端到端测试。日志在 `./tmp/`。

## 历史记录

都是从本文件原样搬出去的，没有删改。别的文档里写“见 PROGRESS.md 的某一段”的，按小节标题到对应的文件里搜。

| 文件 | 内容 |
|---|---|
| [progress/phase-9.md](progress/phase-9.md) | 阶段 9：以后每次会话的断点（2026-12-21 起；第一次会话之前的那一条在 phase-8.md） |
| [progress/phase-8.md](progress/phase-8.md) | 阶段 8：2026-12-19 起每次会话的断点 |
| [progress/phase-6.md](progress/phase-6.md) | 6a：2026-12-03 起每次会话的断点 |
| [progress/phase-4.md](progress/phase-4.md) | 4a、4b：2026-11-24 到 12-02 每次会话的断点；“4b：B3 的准备”“4a 收尾”“Agent 的模型后端可换”“mysql-main 的内存”等分段记录 |
| [progress/phase-3.md](progress/phase-3.md) | 3a 到 3e：3b 各轮压测、“3b 收尾”、3c 告警质量检查、3d、3e；“开发和操作搬到 Mac mini” |
| [progress/phase-2.md](progress/phase-2.md) | “2a 做到哪”“2c 做到哪”“2d 做到哪” |
| [progress/phase-1.md](progress/phase-1.md) | 1c、1d 时写的“上次做到哪”“下一步”，各步骤留下没做的事 |
| [progress/session-log.md](progress/session-log.md) | 2026-11-11 到 11-17 的会话日志（含教训） |
| [progress/plan-changes.md](progress/plan-changes.md) | 计划变更记录（还在用，接着往后加） |
