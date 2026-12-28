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
| 分支 | `main` 在 `7611c55`（#71 的合并提交）。**开着的 PR 两个，都等主人合并：#72（分支 `docs-tidy`，只有文档）；#73（分支 `simplify-code`，从 `docs-tidy` 分出来，12-28 的代码简化）。先合 #72**，之后 #73 里只剩代码的改动。合并之后删本地分支、`main` 快进。提交时只 add 自己的文件 |
| 集群上的代码 | inventory、location、order、payment 是 `f1a822f-p4`（带 #69、#70），gateway、coupon、risk 是 `a52a86f-p4`。全表和退回用的标签在 [infra/cluster-state.md](infra/cluster-state.md)。**再往集群上放任何东西都要主人在当次会话里单独同意** |
| 并行的会话 | 各用一个检出（worktree 里先 `make tools`）；同一时刻只有一个会话动集群或发压，动之前问主人；本机 compose 共用；`api/proto`、`pkg/`、`go.work` 一边先合进 `main` |

## 上次做到哪

**写于 2026-12-28。这次会话审查了全部 Go 代码，按审查出的五项做了一轮简化。只动了仓库，没有动集群；提交在 PR #73 里。**

- 做了的（明细和数字在 [progress/phase-9.md](progress/phase-9.md) 的“12-28 的代码简化”）：
  - 环境变量的读取收进 `pkg/envx`：九个服务的 `loadConfig` 一个变量一行，变量之间的约束单独写（order 的 `config.validate`）。
  - 启动时声明 topic 收进 `kafkax.DeclareTopics`、`TopicSpec.DLQPartitions`；order 启动时的四个管理连接合成一个。
  - 订单、券、库存、支付里会重做的事务用返回值带结果（各服务的 `inTxValue`、`mysqlx.InTxValue`），不再在闭包开头清外面的变量。
  - `HandlePaymentEvent` 拆出事务体、处置的判断（纯函数，有表格测试）、置为已支付；券的 `lock` 拆出重放和锁券。
  - 代码注释里讲经过的句子删掉或改写（只删文档里已经有的），39 个文件加 order 的 `main.go`。
- 三条新规矩写进了 `AGENTS.md` 的“工程规范”（envx、DeclareTopics、事务的结果用返回值）。
- **行为上有意的变化**：列表型的环境变量（`KAFKA_BROKERS`、各个 DSN 列表、`CDC_*`）一律按逗号拆，有空的一项（包括结尾多一个逗号）就拒绝启动；报错的措辞变了。`deploy/`、`scripts/` 里现有的值都是合法的。
- 验证：`make lint test`、`make lint-faults`、`make test-faults`、`make e2e` 在本机都通过。inventory、orderindex、cdc 的 `cmd/` 没有单元测试，它们的启动是 e2e 覆盖的。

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

1. **先问主人宿主机现在开着没有。** 关着就等。开机之后照 [runbooks/planned-shutdown.md](runbooks/planned-shutdown.md) 的“开机之后”做，把和手册不一样的地方记进 [runbooks/node-reboot.md](runbooks/node-reboot.md) 的“历史”。**把服务起回来是动集群，先问主人。**
2. `git status`、`gh pr list`：#72（文档整理）、#73（代码简化）合并了就删本地分支、`main` 快进；先合 #72。#73 合并之后集群上八个服务和 cdc、recon 的镜像都落后于 `main`，要换得主人当次同意。#73 没做完的几处在 [progress/phase-9.md](progress/phase-9.md) 的“12-28 的代码简化留下的”。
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

**2026-12-26 宿主机关机之前看的，之后没有核对。** 明细在 [infra/cluster-state.md](infra/cluster-state.md)，动集群之前先读。

- 八个业务服务和探针都是 0 个副本（gateway、order 的 ScaledObject 带着暂停的注解），cdc 和三个 recon 的 Deployment 开着。
- 三组 MySQL 主从、cdc 的两条管道都追平了；三个节点 Ready；在响的只有 Watchdog。
- 缓存 Redis 的主库是 0、1、2，三个节点各一个；闸门的主库在 `redis-gate-1`。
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
| Ubuntu 3900X | 2026-12-26 主人说要关机超过一天，**现在开没开要问主人**。三台虚拟机设了自启 |
| Mac mini | 开着；开发机、集群操作端、发压机（[infra/hardware.md](infra/hardware.md)） |
| DS218+ | 上次已知开着；备份任务成功即说明 NFS 是好的 |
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
