# 进度与断点

新会话先读这里。**本文件只写“现在”**，每个阶段做成了什么在 [progress/](progress/) 里，各一页。

怎么更新（每次会话结束时，规则在 `AGENTS.md` 的“结束时”）：

- “上次做到哪”“等主人定的”“下一步”“集群现在”四节**整节改写成现在的样子**，不在上面叠新的一条。
- 旧的“上次做到哪”里以后还用得上的，在 `progress/phase-N.md` 里补一两行；流水不搬。
- 实验的结论写在阶段计划的那一项下面，设计上的取舍写 ADR，集群的明细写 [infra/cluster-state.md](infra/cluster-state.md)，这里只留一句和链接。
- 计划变更记在 [progress/plan-changes.md](progress/plan-changes.md)。

## 当前状态

| | |
|---|---|
| 阶段 | 阶段 1 到 10 的必做项都做完了；阶段 11（Rust 优化）搁置（[ADR-0084](adr/0084-rust-targets-and-comparison.md)）。**下一个阶段没有定** |
| 分支 | `main` 在 `a4b32cf`（#73 的合并提交），#72、#73 都合并了，没有开着的 PR。**分支 `docs-1228-deploy` 上是 12-28 部署之后的文档和 `.dockerignore` 的改动，在工作区里、没有提交**：主人说提交再提交，只 add 自己的文件 |
| 集群上的代码 | inventory、location、order、payment 是 `f1a822f-p4`（带 #69、#70），gateway、coupon、risk 是 `a52a86f-p4`。全表和退回用的标签在 [infra/cluster-state.md](infra/cluster-state.md)。**再往集群上放任何东西都要主人在当次会话里单独同意** |
| 并行的会话 | 各用一个检出（worktree 里先 `make tools`）；同一时刻只有一个会话动集群或发压，动之前问主人；本机 compose 共用；`api/proto`、`pkg/`、`go.work` 一边先合进 `main` |

## 上次做到哪

**写于 2026-12-28。这次会话做了一轮代码简化（PR #73，已合并），宿主机开机之后把它部署到了集群。**

- 代码简化做了什么、留下什么没做：[progress/phase-9.md](progress/phase-9.md) 的“12-28 的代码简化”。三条新规矩在 `AGENTS.md` 的“工程规范”（envx、DeclareTopics、事务的结果用返回值）。
- **部署**：八个服务、cdc、`recon-changes` 和两个对账 CronJob 换到 `a4b32cf`（明细在 [infra/cluster-state.md](infra/cluster-state.md) 的“镜像”）。部署前用新标签渲染九个 release，和集群上的只差镜像标签；用集群的配置在本机启动新代码，配置加载都通过。部署后九个服务的日志里没有警告和错误（order 启动时“落库可能在连接池上排队”那条是配置本来就会触发的），探针从第二分钟起每分钟 60 次全部成功。
- **开机**照 [runbooks/planned-shutdown.md](runbooks/planned-shutdown.md) 的“开机之后”做了第 1 到 5 步，和手册不一样的地方记在 [runbooks/node-reboot.md](runbooks/node-reboot.md) 的“历史”。第 6 步（补跑备份和 `recon-daily`）没有做，等定时任务自己跑。
- 本机构建镜像时 Docker 的盘写满了：`chaos/eval/runs` 等不入库的数据（三个多 G）被每个服务的 `COPY . .` 带进去。`.dockerignore` 里排掉了。

## 等主人定的

1. **下一个阶段做哪个。**
2. chaos、bench、集群 e2e 在 `oppenheimer-e2e` 里起全套副本放不下，现在只能降副本跑。要么就这样（把那层 values 入库、写进脚本的说明），要么跑之前先把长期运行的那一套缩一半。
3. SSE 的看板和告警做不做（数已经量了；注意 `gateway_stream_connections` 在 Pod 没了之后还留几分钟）。
4. 抽查 12 份判分（材料在 `tmp/agent-eval/judge-spotcheck.md`，不入库）。**新会话不要替主人填，也不要先把判分器和主会话的标注告诉主人。**
5. `redis` 命名空间里六个空的 `PodNetworkChaos` 删不删。

主人定过、仍然有效的：

- 上集群的同意只对当次有效。故障注入和发压要主人在当次会话里对具体做法明说同意，记在这里的同意和笼统的“都做”不算。
- 入口的 EnvoyPatchPolicy 先不开；两条事件喂的风控规则继续观察，不改成生效。
- 镜像仓库再清理时照 [infra/cluster-state.md](infra/cluster-state.md)“镜像仓库”的规则，删之前给主人看名单。
- 更早的在 [progress/](progress/) 各页的最后一节。

## 下一步

1. `git status`、`gh pr list`：`docs-1228-deploy` 上的改动提交了没有、合并了没有。
2. 看一眼集群：`MySQLBackupStale`、`ReconNotRunning` 应当在 12-28 的定时任务（备份 19:00 到 20:00 UTC，`recon-hourly` 每小时 07 分，`recon-daily` 21:30 UTC）跑过之后自己恢复；`recon-hourly`、`recon-daily` 是换了镜像之后第一次跑，看它们成功没有、差异是不是 0。代码简化没做完的几处在 [progress/phase-9.md](progress/phase-9.md) 的“12-28 的代码简化留下的”。
3. 文档整理时发现、没有处理的四处系统问题（记在[阶段 6 计划](plan/phase-6-agent.md)“6b 检索的断点”里，写 runbook 时发现的，现在修没修没有核对）：
   - MySQL 的 1205（锁等待超时）不重试，在消费者里会被无限重试、让分区停住。
   - 没有设 `innodb_print_all_deadlocks`。
   - cdc 没有设 `DEBUG_MUTEX_FRACTION`、`DEBUG_BLOCK_RATE`。
   - `pkg/app/http.go` 只设了 `ReadHeaderTimeout`。
4. 文档里几处过时的说法，整理时看到了、没有改（改之前要对一下事实）：
   - [阶段 3 计划](plan/phase-3-observability.md) 3d 开头和最后一个未勾项还写“没有部署”，同一节下面记着已经部署。
   - [阶段 6 计划](plan/phase-6-agent.md)“判分器先被评测”的标题行还写“一致率还没跑”；“模型分层”里 R2 的那个变体已经取消。
   - [阶段 4 计划](plan/phase-4-chaos.md) T6 写“没有 MySQL 盘满的手册”（已有 [mysql-disk-full.md](runbooks/mysql-disk-full.md)）；“面试考点”里有几句“还没有在集群上验”。
   - [adr/README.md](adr/README.md) 里 ADR-0048 的状态是“已采纳，没有上线”，ADR-0088“验证”一节写“没有部署”，两个都已经在集群上。
   - [notes/8b-coupon-claim.md](notes/8b-coupon-claim.md) 第 4、6 节的旧结论被第 8 节推翻了。
   - `deploy/cluster/services/gateway.yaml` 里 SSE 那几个数的注释写“没有在集群上量过”，12-26 量过了。
5. 再往集群上部署、在集群上造在送的订单：做法在 [infra/cluster-state.md](infra/cluster-state.md) 的“镜像”和[阶段 10 计划](plan/phase-10-lbs.md)的“量连接数（登记”。滚 gateway 时从操作端开着经入口的请求循环（要带 `Host: api.oppenheimer.test` 和 `X-User-Id`）。
6. 再做压测或故障实验：风控的准备和收尾在[阶段 9 计划](plan/phase-9-risk.md)的“压测的收尾”和“故障实验”，领券的在[阶段 8 计划](plan/phase-8-coupon.md)“阶段 8 留下的三个问题”的“三轮共用的”。脚本在 `tmp/9b-faults/`、`tmp/p8-left/`（不入库）；`wait-quiet`、`recon` 带 `LOADTEST_IMAGE_TAG=848a1ad-r9`。
7. 提交前跑 `make lint test`、`make test-faults`、`make e2e`（e2e 要 `make up`）；格式化用 `make fmt`（单独的 `goimports` 不认泛型方法，报错而且不改文件）；改了告警规则跑 `make rules-test`；新加 runbook 要有固定的七节。**加一个服务或消费组时，`business.yaml` 里 `ServiceMetricsMissing` 和 `ConsumerNotConsuming` 的清单要跟着加。**
8. 集群上的 e2e 是 `make cluster-e2e`（约 6 分钟，另加构建镜像；会停订单从库的应用线程，不要和对账同时跑）。换了七个服务之后没有跑过。
9. 阶段 6 留下、没有排进去的：Kafka 和 Redis 工具、模型分层、多 Agent 对比、带确认的处置动作；盲测等主人有时间（**和主人说话时不要讲没揭晓的场景的内容**）。明细在 [progress/phase-6.md](progress/phase-6.md)。

## 集群现在

**2026-12-28 部署之后看的。** 明细在 [infra/cluster-state.md](infra/cluster-state.md)，动集群之前先读。

- 八个业务服务各 2 个副本、探针 1 个，都在跑；八个服务、cdc、`recon-changes` 和两个对账 CronJob 的镜像是 `a4b32cf`。
- 三组 MySQL 主从追平、半同步 ON，cdc 的两条管道追平；三个节点 Ready；在响的是 Watchdog、`MySQLBackupStale`、`ReconNotRunning`（后两个等定时任务）。
- 缓存 Redis 的主库是 0、1、2，三个节点各一个；闸门的主库在 `redis-gate-0`。
- 操作端的 `kubectl` 要 `export KUBECONFIG=$HOME/.kube/oppenheimer.yaml`。

## 阻塞项与待确认

- **本机 `make test` 连的是 `mysql-test`（3307，内存盘）**，不是 `mysql`（3306）。原因在 compose 文件 `mysql-test` 的注释里。
- **偶发失败的测试**：12-26 修过一轮。再出现时先看没有动的几处：order 的 `reapCallTimeout`、coupon 的 `landGateTimeout` 都是 1 秒；`readdegrade_test.go` 里“整轮清扫 400 毫秒内完成”的断言；`markTimeout` 500 毫秒。**那两个 1 秒不要直接放长**（原因在它们旁边的注释里和 ADR-0088）。
- **e2e 的 `TestFlashSaleNeverOversells` 在 CI 上偶发失败**（12-21、12-26 各一次，重跑通过）：300 个并发下单里两百多个拿到 503 `STOCK_GATE_UNAVAILABLE`，order 对闸门 Redis 的调用在同一个 300 毫秒里一起超时。是 Redis 或 order 进程那一刻整体停顿，不是排队；**停顿的是谁没有查到**。要查下去得让失败时多收 `docker stats` 和 Redis 的 `SLOWLOG`、`LATENCY`。
- **Docker Hub 不稳**：本机构建镜像、CI 上拉镜像偶尔超时，重试就好（CI 用 `gh run rerun <id> --failed`）。
- 放在会话临时目录里的脚本没有执行权限，要 `bash 脚本` 这样跑。

## 设备状态（上次已知）

| 设备 | 状态 |
|---|---|
| Ubuntu 3900X | 2026-12-28 开着（12-26 到 12-28 关过约 40 小时）。三台虚拟机设了自启 |
| Mac mini | 开着；开发机、集群操作端、发压机（[infra/hardware.md](infra/hardware.md)） |
| DS218+ | 2026-12-28 开着。**它关着时镜像仓库起不来**（数据在它的 NFS 上），开机顺序是先 NAS、再宿主机 |
| MacBook Pro | 备用，只用来远程连 Mac mini |

## 本机开发环境

- `make up` 起依赖（compose），`make up-core` 只起 MySQL、Redis、Kafka，够跑 `make test`。
- `make run` 起九个服务：gateway 8080、order 8081、inventory 8082、payment 8083、orderindex 8084、cdc 8085、location 8087、coupon 8088、risk 8091；gRPC 是 HTTP 端口加 1000，gateway 的管理端口 8089；日志在 `./tmp/logs/`。后台起的 `make run` 收不到 Ctrl-C，停它用 `kill -TERM <run-local.sh 的 pid>`。
- `make seed` 写示例 SKU；`make e2e` 在独立的 `e2e_*` 库上自己起一套服务（要 8080 等端口空着）。
- 演示页：`go run ./services/location/cmd/track-demo`（听 `0.0.0.0:8097`，给主人看的地址是 `http://192.168.50.19:8097/`）；要先 `make up`、`make run`、`make seed`，`location_db` 里要有门店和骑手。
- k6 在跑的时候不在本机跑测试、lint、构建镜像。
- MacBook 时期 4 个订单库的环境见 [infra/local-dev.md](infra/local-dev.md)。

## 各阶段的摘要

| 文件 | 内容 |
|---|---|
| [progress/phase-1.md](progress/phase-1.md) | 阶段 0、1：脚手架、订单系统 |
| [progress/phase-2.md](progress/phase-2.md) | 阶段 2：Kubernetes |
| [progress/phase-3.md](progress/phase-3.md) | 阶段 3：可观测、压测、SLO、诊断 Agent、对账 |
| [progress/phase-4.md](progress/phase-4.md) | 阶段 4：故障注入 |
| [progress/phase-6.md](progress/phase-6.md) | 阶段 6：诊断 Agent 进阶 |
| [progress/phase-8.md](progress/phase-8.md) | 阶段 8：优惠券 |
| [progress/phase-9.md](progress/phase-9.md) | 阶段 9、10 和之后：风控、位置服务、12-26 的优化 |
| [progress/plan-changes.md](progress/plan-changes.md) | 计划变更记录（接着往后加） |
