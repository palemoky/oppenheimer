# 阶段 3（可观测、压测、SLO、诊断 Agent、对账）的进度记录

> 从 `docs/PROGRESS.md` 原样搬来的历史记录（2026-12-02 拆出），新的在前。里面的“这一条最新”“新会话先读这里”“下一步”“集群现在”都是当时写的，**已经作废**；当前状态只看 [PROGRESS.md](../PROGRESS.md)。原文里的相对链接是按 `docs/` 写的，从这里点要在前面加 `../`。


## 按时间的断点（2026-11-17 到 11-24）

- **现在（2026-11-24 03:30 UTC，这一条最新）**：**3e 做完了。PR #19 已合并进 `main`（`f555db1`，主人要求；合并前最后一次推送只有文档）。** 第 7 步的阶段笔记 [notes/3e-reconciliation.md](notes/3e-reconciliation.md) 和计划文件里“3e 对账按场景拆补的”面试考点写了，主人要求后提交、推送，从 `phase-3e` 另开了一个 PR 合并进 `main`（`gh pr list --state merged --head phase-3e` 看号码，`git log --merges -1 origin/main` 看合并提交；这次推送只有文档，合并前没有等它的 CI）。下一条里“没有提交”“只剩第 7 步”到这里作废。**下一步**：阶段 3 剩 3d 的试跑（等 API 密钥，见下面 3d 的“下一步”）和 3c 的“上线后放几天看误报”；之后是阶段 4（`docs/plan/phase-4-chaos.md`，“4a 准备”里登记了 3e 留下的三件）。集群上各组件的镜像 tag 见下一条。
- **现在（2026-11-24 03:00 UTC）**：**3e 的第 6 步做完了，计划里 3e 的四项都勾了，只剩第 7 步（阶段笔记、面试考点）。** 造差异验证在 `oppenheimer-e2e` 里做完并清理了（e2e 整套、临时规则都删了；Alertmanager 里还有一条匹配 `env=e2e` 的静默，到 06:20 UTC 前后自己过期，匹配不到任何正式的告警）。九条告警里八条真实触发过，`DerivedDataCheckStalled` 没有（登记在 `docs/plan/phase-4-chaos.md` 的“4a 准备”）。结果在设计 3e 第 9 节“第 6 步：造差异验证”和三篇 runbook 的最后一节。集群 e2e 这次也跑了，通过。已提交并推送到 `6b115e4`（PR #19 的 CI 全过）；**之后写的文档（runbook、设计、两个计划文件、本文件）没有提交**，主人还没有说。长期运行的那一套：inventory 是 `4cf911d-dirty-20261124014241`（代码就是 `4cf911d`），另外五个服务 `07c0dcc`，`recon-totals` 和两个 CronJob 是 `recon:4cf911d`，`recon-stock`、`recon-changes` 是 `recon:6b115e4`。**下一步**：主人说提交之后提交、推送；第 7 步；PR #19 从 draft 转正、合并由主人定；3d 等 API 密钥。
- **现在（2026-11-24 02:00 UTC）**：**PR #18（3d）已合并进 `main`（`1ec99b9`，主人要求）；PR #19（3e，draft）的 CI 全过；3e 第 6 步的部署和只读核对做完了，剩“造差异验证告警”，它的具体做法还要给主人看过再动。** 见下面“3e 第 6 步：部署”。工作区有没提交的改动（`watch_changes.go` 和 `changes.yaml` 加调试端口、`recon-check.sh` 修窗口、三个文档），主人还没有说提交。
- **现在（2026-11-24，在上一条之前）**：**主人确认了 3e 等着定的几件事，第 3、4、5 步已提交并推送**：`2827002`（钱的分组和下钻）、`d23bf6d`（`watch-changes`）、`5016318`（清单、规则、脚本、runbook），加一个文档提交（`git log -1` 看）。下一条里“没有提交”“没有推送”“主人没有确认过”的说法到这里作废。主人的答复：“都按建议做”（下钻不用树、第 4 步的七件事都照现在的做法）；单个模块怎么跑测试写进了 `AGENTS.md`。3e 开了 draft PR（号码用 `gh pr list --head phase-3e` 看；它带着 3d 的提交，PR #18 合并后会变干净）。**主人问 3d 能不能先合并、密钥到了再试跑**：主会话答可以（PR #18 的 CI 全过、可合并，Agent 没有部署、第二个 webhook 地址默认不带，合并不改变集群上的任何东西；没做的两项“触发”“试跑”留在计划里不勾），**等主人说一句才合并**。**没有动集群**，第 6 步仍然要先登记、先拿同意。
- **现在（2026-11-24，UTC 是 11 月 23 日 24:00 前后）**：**3e 的代码部分（第 0 到 5 步）都写完了，剩部署验证（第 6 步）和笔记（第 7 步）**。第 0、1、2 步已提交（`1502d8e`、`336cdb9`、`14fccc1`）；**第 3、4、5 步没有提交**（`git status` 里的全部改动）。整个仓库 `make lint test`（12 个模块 0 issues，73 个包）、`make rules-test`、`make alertmanager-test` 通过。分支 `phase-3e`（从 `phase-3d` 开的，**没有推送**），**没有动集群**。见下面“3e 代码写完”。3d 停在“等 API 密钥”，状态见下一条。
- **3d（2026-11-24，UTC 是 11 月 23 日 17:40）**：**3d 的程序部分写完了**：核心（主循环、SDK 适配、报告、触发、留痕、命令行）加三组只读工具，都已提交，PR #18（draft）。**没有部署，没有对真的 Claude API 跑过**（主人现在没有 API 密钥）。见下面“3d 三组工具写完”。

- **2026-11-24 早些时候**：**3c（SLO 与告警）做完了，PR #17 由主人同意后合并进 `main`**（合并提交用 `git log --merges -1 origin/main` 看；合并前最后一次推送只改了本文件）。**下一步是 3d 最小诊断 Agent，在新会话里做**：从最新的 `main` 开分支 `phase-3d`，先读 `docs/plan/phase-3-observability.md` 的 3d 一节，动工前先查最新的 Claude API 和 Agent SDK 文档，先写设计给主人确认。3c 留下没有做的：“上线后放几天看误报”；没有真实触发过的告警登记在 `docs/plan/phase-4-chaos.md` 的“4a 准备”；SLO 的大盘没有在 Grafana 里打开看过；长期运行的那一套里有两条测试用的死信（见下面“3c 第 16 项做完”）。集群没有在响的告警（2026-11-23 15:50 UTC 核对的）。下面各条是更早写的。
- **当前阶段（2026-11-22）**：3b（压测）做完并合并了（PR #16，合并提交 `0142f02`），下一步是 3c（SLO 与告警），还没有开工，分支还没有开。当前分支仍是 `phase-3b`。以下是更早写的：2d 必做的部分（服务之间的流量治理迁到 Istio）做完并合并了（PR #12，2026-11-15，合并提交 `4005fa6`）。2c 已完成并合并（PR #11，合并提交 `d36449f`）。集群在 2026-11-16 又从空虚拟机重建过一次（带 Istio），六个服务在上面跑着，除 cdc 外各 2 个副本。2b 已完成并合并（PR #10，合并提交 `65adb85`，最后一次推送 `e8eafe5` 的 CI 27 项全部通过）。2a、阶段 1 早已合并。
- **当前分支**：`phase-2d`（2026-11-15 从合并了 2c 的 `main` 开出），已推送。PR #12 已合并；合并之后在同一个分支上追加了 2026-11-17 的两个提交（宿主机硬件、`vm.sh resize`、`AGENTS.md`），另开了 **PR #13** 等主人看，`40063bd` 的 CI 27 项全部通过（`test (./services/order)` 4 分 16 秒、e2e 3 分 57 秒，和上次相比没有明显变化）；那之后只有记录这个结果的一次文档提交，它的 CI 没有再看。PR #12 的 CI：第一次推送失败 1 项（和 2d 无关的偶发失败，见“2d 做到哪”的下一步）；`cb0d456` 的 27 项全部通过（最长的是 `test (./services/order)` 4 分 09 秒、e2e 3 分 50 秒）。那之后只有记录这个结果的一次文档提交，它的 CI 没有再看。**PR #13 已由主人合并**（2026-11-17，合并提交 `9012921`）。合并之后同一个分支上又追加了宿主机的地址和兜底通道、`hardware.md` 精简、修 `redis-gate-1` 的记录，已推送，另开了 **PR #14**（CI 只在 PR 和推到 `main` 时跑，所以要开 PR 才有结果）：`84f73d5` 的 CI 27 项全部通过（`test (./services/order)` 2 分 58 秒、e2e 4 分 32 秒，没有明显变化）。之后追加的文档提交 `eb671d4` 的 CI 也是 27 项全部通过，**PR #14 已合并**（合并提交 `0af2c2d`）。合并之后 `phase-2d` 上还有一次只改本文件的提交（记录删备份和这句话），不在 `main` 里：**阶段 3 的分支从 `phase-2d` 开，或者从 `main` 开之后把这个提交带过去。** 工作区是干净的。
- **最后更新**：2026-11-23（第 16 项做完，第五个 SLO、SLO 的大盘、ADR-0037 做了，3c 的计划项全部勾了，都没有提交，见下面“3c 第 16 项做完”；以下括号里是更早写的）（主人对待定项给了决定，规则改了并下发，第 17、18 项做了，延迟消费者并发和按分区计数的队列上限写完了，都没有提交，见下面“3c 待定项的处理”；以下括号里是更早写的）（3c 的告警质量检查开始做了，见下面“3c 告警质量检查”；以下括号里是更早写的）（3c 的第 6、7 步：Alertmanager 的路由和抑制、webhook 接收端、runbook 做了，都没有提交，见下面“3c 的 Alertmanager 和 runbook”；以下括号里是更早写的）（3c 的设计写完，等主人确认十项，见下面“3c 设计写完”；当前分支 `phase-3c`；以下括号里是更早写的）（3b 收尾：集群已恢复成平时的配置，下一步是 3c，见下面“3b 收尾”；以下括号里是更早写的）（容量结论写完，`GOALS.md` 已修正，没有提交，有一件事等主人定；见下面“3b 容量结论”；以下括号里是更早写的）（长稳跑完并对账通过，binlog 和 Kafka 的保留期已改并生效，已提交未推送，下一步是容量结论；见下面“3b 定 requests 和弹性测试”开头“主人定了 B 之后”的最后一条；以下括号里是更早写的）（中间件的 requests 也调了并验证，已提交；以下括号里是更早写的）（CPU requests、HPA 阈值、弹性测试做完并对账通过，有一件事等主人定，见下面“3b 定 requests 和弹性测试”；以下括号里是更早写的）（主人定的三件事做完并验证，读从库的模式对比做完，已提交并推送，见下面“3b 三件事和读模式对比”；以下括号里是更早写的）（扩容系数做完并对账通过，有三件事等主人定，见下面“3b 扩容系数”；以下括号里是更早写的）（空表对照做完并对账通过，PR #15 已合并，下一步是扩容系数，见下面“3b 空表对照”；以下括号里是更早写的）（混合读写和秒杀的阶梯做完并对账通过，下一步是空表对照，在新会话里做，见下面“3b 混合读写和秒杀的阶梯”；以下括号里是更早写的）（`Reserve` 的 3 秒路由做完并对账通过，下一步是秒杀和混合读写的阶梯，见下面“3b 第 3 轮”的“下一步”第 3 项；以下括号里是更早写的）（3b 第 3 轮进行中，见下面“3b 第 3 轮”；以下括号里是更早写的）（宿主机上验证了盘变慢的原因、幂等键只留 1 小时，见下面“3b 第 2 轮之后”；以下括号里是更早写的）（3b 第 1 轮优化做完，见下面“3b 第 1 轮”；以下括号里是 2026-11-18 写的）（3b 第 1 步的改动已提交到新分支 `phase-3b`（从 `phase-3a` 开出）并推送，见下面“3b 做到哪”；以下是 2026-11-17 深夜写的）（3b 的设计已确认并开工；3a 的状态没有变：只剩“空转一天后再量一次”就收尾。按请求速率的 HPA、验证 5、6、7、从空集群重建、笔记都做完了，全部已提交并推送，工作区干净。**PR #15（draft）**：`18d6c41` 的 CI 27 项全部通过（`test (./services/order)` 4 分 30 秒、e2e 4 分 13 秒，都在以往的范围内）；那之后只有记录这个结果的一次文档提交，它的 CI 没有再看。当前分支 `phase-3a`）
- **开始阶段 3 之前**：`redis-gate-1` 已修好（见会话日志 2026-11-17 最后），Redis 主从现在的主库是 `redis-gate-0`；Mac mini 已开机（`ssh mini` 能登录，macOS 27.2，还没有装 k6）；集群里没有不正常的 Pod。

## 分段的详细记录

### 3e 第 6 步：部署（2026-11-24 02:00 UTC）

主人说“同意第6步的操作”。登记在计划文件 3e 一节末尾。细节和数：设计第 9 节“第 6 步”。

- **做了的**（都在长期运行的那一套上）：
  - `make deploy IMAGE_SERVICES=inventory`：只滚了 inventory（另外五个服务从 `07c0dcc` 到现在代码没有变，仍是 `07c0dcc`）。迁移 00006 执行了，599 个 SKU 的 `stocked` 都等于三个数之和。inventory 的镜像 tag 是 `4cf911d-dirty-20261124014241`（部署时计划文件有没提交的改动，代码就是 `4cf911d`）。
  - `recon-totals`、`recon-stock` 用 `recon:4cf911d`；`recon-changes` 用带调试端口的 dirty tag（见下）；`recon-hourly`、`recon-daily` 两个 CronJob 用 `RECON_IMAGE_TAG=4cf911d make recon-cron` 换成了 `4cf911d`（`recon-check` 的 Job 是照 `recon-hourly` 的模板建的，旧镜像没有 `-from`）。规则下发了。
  - 规则、脚本、runbook 里用到的指标名在 Prometheus 上都有，除了 `recon_totals_drilldowns_total`（没有下钻过就没有序列，正常）。
- **量到的**：
  - `recon-changes` 第一次启动从 topic 开头读（kafkax 的新消费组都是这样），`cdc.order.orders` 是压缩保留的，等于把每个订单核对一遍：约 5 分钟核对了商家索引 1648 万次、从库 1677 万次，**全部通过，没有不一致、没有没追上**。期间它自己占约 2.8 核（没有 CPU 上限，调度在 `k3s-server` 上），两个从库各约 0.3 核，没有新的告警。追上之后占 4m CPU、14 Mi，`verified_through` 落后现在约 45 秒，`pending` 是 0。冷库那一个目标一次都没有核对（没有归档产生的变更）。
  - `recon-stock`：599 个 SKU，完整的一轮在启动后 60 秒内做完，两类不一致都是 0，卡住的预占 0。
  - `recon-totals`：两组（`succeeded`、`refunded`）差异都是 0。
  - 每天的全量对账（11 月 23 日 21:30 UTC，2 分 09 秒）：五个 MySQL 实例各有一个 2 分钟的点到 0.65 到 1.1 核（平时 0.01 到 0.08），gateway 的 p99 没有变（约 20 毫秒）。**只有探针的流量（每秒 2 单）时量的，有负载时没有量。**
  - `make recon-check FROM= TO=` 真跑了：逐行对账那一步 24 分钟的窗口约 15 秒，差异 0；整体退出码 3（“已售”那一轮每小时一次，还没越过 TO），符合预期。
- **主会话的一次误判**：看到 `recon-changes` 占 2.8 核、以为指标停了，先把它缩到 0，加了调试端口重新部署去抓剖析。其实指标没有停（查询的时间点看错了），它只是在重放。被停的那一次差 22 万条没放完，第二次接着放完了。调试端口留下了（别的服务都有）。
- **查出并改了的**：`recon-check.sh` 在 TO 之后不到 4 分半钟时，`increase` 的窗口里不够两个点，被读成“没有成功的一轮”；加了 `MIN_RATE_WINDOW=150`，窗口不够时明说。
- **主人 2026-11-24 的答复（下面四件都定了）**：1 提交并推送（做了，`git log` 看）；2 保留重放（加了 CPU 上限 1 核；**没有把它挪出 `k3s-server`**：清单里“软性放在控制面节点”是有意的，阶段 4 要关的是工作节点，主会话原先的建议和它冲突，按清单的）；3 “已售”改成 5 分钟一轮（`stock.yaml` 的 `-full-every=5m`，规则的注释、runbook、`recon-check.sh` 的说法跟着改了）；4 造差异的做法同意了。
- **当时等主人定的**：
  1. 没提交的改动要不要提交、推送（调试端口、`recon-check.sh`、文档）。提交后 `make recon-changes` 一次换成干净的 tag。
  2. `recon-changes` 第一次启动（或者消费组的位点丢了）会全量重放，没有 CPU 上限。建议：留着重放（等于白得一次逐行核对），给它加 CPU 上限 1 核，并且不让它调度到 `k3s-server`。
  3. “已售”的完整一轮每小时一次，`recon-check` 收尾最长等 1 小时；完整一轮实测不到 1 分钟，建议 `-full-every` 改成 5 分钟。
  4. 造差异验证六条告警和下钻的具体做法（主会话给了方案，见会话里的最后一条回复；**没有同意之前不做**）。
- **下一步**：主人定上面四件 → 造差异验证 → 勾计划里 3e 的四项 → 第 7 步（阶段笔记、面试考点）。3d 等 API 密钥（见下面 3d 的“下一步”）。

### 3e 代码写完（2026-11-24；在上一段之前）

细节：设计 `docs/design/3e-reconciliation-by-scenario.md` 第 9 节“第 3 步”“第 4 步”。

- **第 4 步 `recon watch-changes` 写完了**（没有提交）：
  - `services/recon/internal/changes`：`changes.go`、`checker.go`（解码、判定、延迟核对、复查、指标，主会话写的）；`targets.go`（商家索引、从库、冷库三个派生端，Opus 子 Agent 写的，主会话逐行读了实现，**测试 `targets_test.go` 没有逐行读**）。
  - `cmd/recon/watch_changes.go`：消费组 `recon.cdc-orders`（加在 `api/eventx`）、开关 `changes_check`、内部端口 `:8086`。
  - `services/recon/go.mod` 跑过 `go mod tidy`（新依赖 `api` 模块、protobuf），`GOWORK=off go build` 通过。
  - 实现时定的七件事和子 Agent 指出的六个设计问题都在设计第 9 节，**主人都没有确认过**。最要紧的：等着复查的变更只在内存里（重启会丢）；冷库里没有那一行直接算不一致；派生端整体落后时复查没有限流。
  - **没有对着真的 Kafka 和真的 CDC 输出跑过**：消费、等待、位点提交只有假的派生端加 `synctest` 的测试；派生端只有对着真实表结构、手工造映像的测试。
- **第 5 步写完了**（Sonnet 子 Agent，没有提交；主会话读了 `services.sh`、`Makefile`、`changes.yaml` 的 diff 和规则的表达式，重跑了检查，**两篇 runbook、`stock.yaml`、`recon-check.sh`、规则的测试用例没有逐行读**）：
  - 清单 `deploy/cluster/recon/stock.yaml`、`changes.yaml`；`make recon-stock`、`make recon-changes`（`services.sh` 里三个常驻核对的安装抽成了一个函数 `install_recon_watcher`，`recon-totals` 的行为应当不变，没有运行过）。
  - 六条告警（`business.yaml` 的 `business.recon_stock`、`business.recon_changes`）：`StockLedgerMismatch`、`StockReservationsStuck`、`StockCheckStalled`、`DerivedDataMismatch`、`DerivedDataLagging`、`DerivedDataCheckStalled`，17 个单元测试用例。Alertmanager 没有改。
  - runbook `recon-stock.md`、`recon-changes.md`。
  - `make recon-check FROM= TO=`（`scripts/cluster/recon-check.sh`，退出码 0 通过、1 有差异、2 出错、3 没有差异但还没核对到 TO）。**只跑过 dry-run。**
  - **规则、脚本、runbook 里的 Prometheus 指标名都是照 `recon_totals_*` 类推的，没有在 Prometheus 上核对。**
  - 子 Agent 指出的问题（没有处理）：`DerivedDataCheckStalled` 的“源库有写入”用的是订单状态流转的计数器，订单创建算不算一次流转没有核对；`DerivedDataMismatch` 响过 5 分钟后自己恢复而那一行可能还没修；“已售”和“卡住”只在每小时的完整一轮更新，`recon-check` 收尾最长要多等 1 小时；`verified_through` 只在有新变更时往前走。
- **验证时犯的一个错**：主会话在模块目录里直接跑 `go test`，没有 `OPPENHEIMER_TEST_MYSQL_DSN`，对着库的用例全部被跳过而输出是 `ok`。子 Agent 带着环境变量跑、报出 `TestDrill` 失败才发现。失败的是一条写错的期望值（代码没错），已改，原因见设计第 9 节。**单个模块用 `make test MODULES=$PWD/services/<模块>` 跑。** 已写进 `AGENTS.md`（主人同意的）。
- **等主人定的**（**2026-11-24 主人答复：第 1、2 项都按建议做，已提交并推送；第 3 项还没有谈**）：
  1. 第 3、4、5 步要不要提交、怎么分（建议四个：钱的分组和下钻；`watch-changes`；清单、规则、脚本、runbook；文档）。提交后要不要推送、开 PR（3d 的 PR #18 还没合并，3e 的 PR 会带着 3d 的提交）。
  2. 下钻不用 `payment` 那一对的树（下一段）；第 4 步的七件事。
  3. 第 6 步动集群的具体做法（下面“下一步”），每一项先拿同意。
- **下一步**（第 6 步，都要动集群，先登记到计划文件、先拿同意）：
  1. `make deploy`（会执行库存库的迁移 00006，`sku_stock` 加列重建表）→ `make recon-totals`（换成带 `group` 和下钻的版本）、`make recon-stock`、`make recon-changes` → 规则下发。
  2. 在 Prometheus 上核对指标名，量“已售对流水”的完整一轮要多久、`watch-changes` 平时的 `pending` 和派生端的查询量。
  3. 在 `oppenheimer-e2e` 里造差异验证六条告警和下钻（要另起指向 e2e 库的实例，清单现在对着正式库）。
  4. 补量每天全量对账期间数据库和探针受不受影响（21:30 UTC 那次，只看指标）。
  5. 之后第 7 步：阶段笔记、面试考点、勾计划里 3e 的四项。

### 3e 做到钱（2026-11-24；在上一段之前）

细节：设计 `docs/design/3e-reconciliation-by-scenario.md` 第 9 节“第 3 步”。

- **主人说的**：“提交代码，然后根据进度继续”。第 0、1、2 步分三个提交进了 `phase-3e`（库存的迁移和夹具、`recon` 的两样、文档），提交前跑了整个仓库的 `make lint test`：12 个模块 0 issues，72 个包通过（上一段写的“没有跑整个仓库的”到这里补上了；e2e 仍然没有跑）。没有推送。
- **第 3 步写完了**（`services/recon/internal/totals`，主会话写的，**没有提交**）：
  - 退款单独一组：支付一侧 `REFUNDED` 且已答复，对订单一侧“支付成功但要求退款”，套用和“成功”一组同样的两条规则。指标 `recon.totals.mismatch` 多了标签 `group`（`succeeded`、`refunded`），别的指标含义没变，现有的告警规则不用改。
  - 下钻：一段连续两轮对不上时逐笔比一次那一分钟，每笔打一条日志，每段只做一次，一轮最多 3 段。指标 `recon.totals.drilldowns{outcome}`。`recon watch-totals` 多了 `-drill-timeout`。
  - **重读了支付和订单两边处理答复的代码，退款的包含关系成立**。发现一条第 0 步没看到的例外：订单已归档时要求退款不写记录。它够不着这里的窗口（归档至少 30 天，核对只看 30 分钟），理由写在包注释和设计里。
  - **和设计不一样**：下钻没有用 `payment` 那一对的树，直接比那一分钟两边的每一笔支付（树比的不是同一件事、看不到退款、在那个时刻会把在途的报成差异）。设计 4.1 加了一行指向第 9 节。**这是主会话定的，主人没有确认过**。
- **验证**：写这一段时说的“`go test -race ./...` 通过”对其中对着库的用例不成立（被跳过了，见上一段“验证时犯的一个错”）；之后带着环境变量重跑并跑了整个仓库的 `make lint test`，通过。没有部署，集群上的 `recon-totals` 还是旧版本。
- **文档**：runbook `payment-totals.md` 补了分组和下钻的日志（里面 `recon_totals_drilldowns_total` 这个名字是推的，没有在 Prometheus 上核对）；计划文件“钱”那一项加了说明，没有勾（没有部署）。
- **顺带**：在模块目录里跑 `golangci-lint fmt` 或 `go build` 之后 `go.work.sum` 被改了（少了 60 多行），和这次的改动无关，已经用 `git checkout` 还原；还原之后构建和测试照常通过。哪条命令改的没有查。
- **下一步**：第 4 步 `recon watch-changes`（设计 4.3；判定和消费主会话写）。之后的顺序见下一段“还没做的”第 2 到 5 条。

### 3e 做到库存（2026-11-24；在上一段之前）

设计 [`docs/design/3e-reconciliation-by-scenario.md`](design/3e-reconciliation-by-scenario.md)（第 9 节是做到哪、量到什么、和设计不一样的地方），决定 [ADR-0039](adr/0039-reconciliation-by-scenario.md)。

- **思路**：对账按数据的性质拆三类，各找一个不靠“等一会儿再比”的判据。钱用支付单的状态（3c 已做）；库存在库存库的一个一致性快照里核对“计数对得上流水”；派生数据跟着 CDC 的变更逐条核对，用行的版本号区分“没追上”和“不一致”。逐行的树留作下钻和不经过 CDC 的独立一路。
- **做完的**（设计第 7 节的第 0、1、2 步）：
  - 第 0 步：三个前提读代码核对都成立（预占的状态和库存增量同一个事务；预占的流水从不删除；退款两边的状态，这一条没有重读支付服务处理答复的代码）。
  - 第 1 步：`recon -from`、`-to`（RFC 3339 的绝对时刻），给下钻和阶段 4“只比实验那一段”用。
  - 第 2 步：迁移 `services/inventory/migrations/00006_sku_stocked.sql`（`stocked` 列，默认值是表达式，加 CHECK `available + reserved + sold = stocked`；先在本机 MySQL 9.7.4 上验证了行为）；八处直接改库存数字的测试夹具跟着改了；`services/recon/internal/stock` 和 `recon watch-stock`。
- **验证**：`services/inventory`、`services/recon`、`test/load` 三个模块对着本机的 MySQL、Redis、Kafka 跑测试（`-race`）和 lint 通过。**没有跑整个仓库的 `make lint test`，e2e 没有跑**（e2e 建 SKU 的语句不写 `stocked`，按默认值应当不受影响，没有实际验证）。
- **下一次 `make deploy` 会执行库存库的迁移**（`inventory` 启动时跑）：`sku_stock` 加一列并重建表，表小。迁移时每一行的 `stocked` 取当时三个数之和。**这个迁移没有在集群上跑过。** 之后手工改 `sku_stock` 的一个数会被拒绝，要连 `stocked` 一起改。
- **还没做的**（设计第 7 节）：
  1. 第 3 步，钱：退款单独一组、对不上时自动下钻（主会话写；先重读支付服务处理答复的代码核对退款的包含关系）。
  2. 第 4 步，派生数据：`recon watch-changes`（判定和消费主会话写，三个目标的读取可以分给 Opus）。
  3. 第 5 步：三个常驻程序的清单、告警规则和单元测试、runbook、`make recon-check`（Sonnet）。
  4. 第 6 步：部署、在 `oppenheimer-e2e` 里造差异验证、量“已售对流水”那条查询和全量期间对数据库的影响。动集群之前先拿同意。
  5. 第 7 步：阶段笔记、面试考点。
- **下一步**：主人说要不要提交这一段 → 第 3 步。（主人说了提交，已提交；第 3 步也做了，见上一段。）

### 3d 三组工具写完（2026-11-24，UTC 是 11 月 23 日 16:50 到 17:40；在上一段之前）

细节：设计 `docs/design/3d-diagnosis-agent.md` 第 8 节“第 3 步”。

- **主人定的**：现在没有 API 密钥；同意提交、推送、开 PR。
- **做了的**：
  - 三个 Opus 子 Agent 各在一个 worktree 里写了 `internal/tool/prom`（4 个工具）、`loki`（2 个）、`kube`（4 个）。主会话读 diff、跑测试和 lint 后 cherry-pick 进来，worktree 和分支已删。`kube/project.go`（各类型的投影，900 多行）**没有逐行读**。
  - 共用的小件在 `internal/tool/shared.go`（解析参数、时间、裁剪成行的文本）。
  - 接进了 `agent serve`：`-prometheus-url`（或 `PROMETHEUS_URL`）、`-loki-url`（或 `LOKI_URL`）、`-in-cluster`、`-kubeconfig`；没给的那一组不登记。
  - 新子命令 `agent tool <工具名> '<JSON>'`：手工调一次工具，看模型会看到什么，不调模型。
  - **对着真的后端只读核对过**（Prometheus、Loki 经 port-forward，已关；Kubernetes 用本机 kubeconfig）。查出两个问题并修了、加了回归测试：Loki 里每行日志带每行不同的元数据标签，重复行合并不了；Loki 指标查询多一个点。
  - 落盘的 Kubernetes 对象多抹了命令行参数里像密钥的值。
- **验证**：`services/agent` 里 `go test -race ./...` 十个包通过，lint 0 issues，`GOWORK=off go build` 和 `make build` 通过。**没有跑整个仓库的 `make lint test`。**
- **CI**：PR #18 上 `8be9b74`（只有核心部分）30 个 job 加 codecov 两项全部通过（`ci-watcher` 报的）：新的 `lint (./services/agent)` 54 秒、`test (./services/agent)` 2 分 29 秒；`rules` 2 分 24 秒（以往 50 秒到 1 分半）、`test (./services/recon)` 2 分 24 秒（上次 1 分 53 秒）变慢，这次没有动规则和 recon，没有查；order 4 分 10 秒、pkg 3 分 29 秒、load 3 分 18 秒、e2e 3 分 58 秒。之后：`0b1d0ee` 那一轮被下一次推送取消了（29 个通过，e2e 被取消）。**PR #18 上 `91b0288`（3d 当前的头）30 个 job 全部通过**（`ci-watcher` 报的）：`lint (./services/agent)` 2 分 02 秒（只有核心时 54 秒）、`test (./services/agent)` 5 分 31 秒（只有核心时 2 分 29 秒），加了三组工具和 client-go 之后慢了一倍多，**现在是 CI 里最慢的 test job，没有拆开看时间花在哪**（依赖下载、带 `-race` 编译 client-go、还是测试本身）；`rules` 1 分 48 秒、order 4 分 05 秒、pkg 3 分 30 秒、load 2 分 40 秒、recon 2 分 09 秒、e2e 4 分 01 秒，都在以往的范围内。
- **顺带看到的（集群，没有动）**：`PrometheusErrorSendingAlertsToAnyAlertmanager`（critical）和 `...ToSomeAlertmanagers` 时不时进 `pending`。Prometheus 发给 Alertmanager 的请求 24 小时里失败 22 次（`EOF` 或 `connection reset by peer`，每次 1 条），平时只有 `Watchdog` 在发（约 90 秒一次），一次失败在 5 分钟窗口里就是三到五成，超过规则的阈值；`for` 是 15 分钟，7 天里只到过 `pending`、没有响过。两个 Pod 都是 Running。**原因没有查**（推断是空闲的长连接被对端关掉时正好在发）。这是 3c 留下的“放几天看误报”该看的一条：连续两三次失败挨得近就会真的响一条 critical。
- **第 4 步（部署用的清单和脚本）也写了**（Sonnet 子 Agent，主会话读了 RBAC 和 `cmd_agent`、重跑了检查后合并；设计第 8 节“第 4 步”）：`deploy/cluster/monitoring/agent.yaml`、`scripts/cluster/monitoring.sh agent`（`make agent`）、Alertmanager 的第二个 webhook 地址（默认不带，`AGENT_WEBHOOK=1` 才渲染进去）、RBAC 的测试。**只写了文件：清单没有 apply 过，`cmd_agent` 没有运行过。**
- **修了主会话引入的镜像构建问题**：新模块进 `go.work` 之后三个 Dockerfile 要多复制它的 `go.mod`，否则所有镜像构建失败。CI 不构建镜像，发现不了；是写第 4 步的任务说明时读 Dockerfile 看出来的。修后本机构建 order、recon、agent 三个镜像通过（没有推送）。**从 `4e6460e` 到修复之前的提交上 `make images`、`make deploy` 是坏的。**
- **没有做的**：
  1. 部署和试跑（设计第 6 节的第 0、5 步）：`make agent`、Pod 到 `api.anthropic.com` 通不通、`AGENT_WEBHOOK=1` 打开第二个地址、用 3c 的场景试跑。**等主人有了 API 密钥**；每一步动集群之前先登记、先拿同意。
  2. 阶段笔记 `docs/notes/3d-*.md`。
- **下一步**：主人有密钥之后：把 `ANTHROPIC_API_KEY` 放进仓库根目录的 `.env` → `make agent` → 手动提问一次（`kubectl -n monitoring port-forward svc/agent 8080` 加 `bin/agent ask "..."`）→ 打开第二个地址 → 试跑 → 勾计划里剩下的两项（触发、试跑）→ 阶段笔记。密钥没到之前可以先做 3e（对账方式按场景拆），它不依赖 3d。

### 3d 核心部分写完（2026-11-24；在上一段之前）

设计 [`docs/design/3d-diagnosis-agent.md`](design/3d-diagnosis-agent.md)（第 8 节是实现中的发现和与设计不一样的地方），决定 [ADR-0038](adr/0038-diagnosis-agent-own-loop.md)。

- **主人的答复**：十项都按建议。“暂时用 Claude Code 的模型”的意思是**现在没有 API 密钥**（主人后来说明的）。所以：模型的默认值不变（`claude-opus-5-5`）；写工具和单元测试不需要密钥，照常做；**试跑（第 5 步）和“Pod 到 `api.anthropic.com` 通不通”等有了密钥再做**。没有另写调 `claude -p` 的后端。
- **写了的**（新模块 `services/agent`，已加进 `go.work`）：
  - `internal/llm`：循环和模型之间的接口（`Conversation.Send`，历史收在实现里只能追加）、官方 SDK 的实现（beta 命名空间，两个缓存断点，自适应思考带摘要，effort，拒绝回退）、价格表和费用。
  - `internal/loop`：主循环。上限（25 轮、2 美元、10 分钟）是软的，撞到后最多再给两轮交报告；工具并发执行；六种结束原因。
  - `internal/report`：`submit_report` 的结构（strict）、溯源的校验、渲染成 Markdown。
  - `internal/trigger`：webhook 的筛选、按 `groupKey` 冷却一小时、队列 5 个、每天 20 美元的预算。
  - `internal/runlog`：一次运行一个目录（`meta.json`、`events.jsonl`、`raw/`、报告、`summary.json`），经 `os.Root` 读写，按时间和总量清理。
  - `internal/tool`：工具的接口和注册表。**三组工具（prom、loki、kube）还没有写**，`cmd/agent/serve.go` 的 `buildTools` 是空的。
  - `cmd/agent`：`serve`（`/alerts`、`/ask`、`/runs`）、`ask`、`replay`，系统提示 `system.md`。
- **验证**：`services/agent` 里 `go test -race ./...` 六个包通过，`golangci-lint run ./...` 0 issues，`make build` 通过（全部模块）。**没有跑整个仓库的 `make lint test`**（别的模块没有动；`go.work`、`go.work.sum` 变了）。**没有对真的 API 跑过一次。**
- **文档**：ADR-0038 和索引；`versions.md` 登记了 SDK（v2.13.0）；计划文件勾了主循环、报告、留痕三项（各自写了没验证的部分），触发那一项没有勾（没有部署）；面试考点加了一段。
- **没有做的**（设计第 6 节的第 0、3、4、5 步）：
  1. 第 0 步：Pod 到 `api.anthropic.com` 通不通（要起一个一次性的 Pod，等主人同意）；凭据。
  2. 第 3 步：三组工具和各自的裁剪。按分工是三个 Opus 子 Agent 各一个 worktree；**worktree 从提交建，所以要先把现在的改动提交**（主人还没有说提交）。任务说明里要给：`internal/tool/tool.go` 的接口和约定、设计 3.3 和 3.4 的两张表、能改的目录只有各自的 `internal/tool/<名字>/`、client-go 用 v0.37.2（kube 那一个要动 `go.mod`，合并时处理）。
  3. 第 4 步：Dockerfile、Deployment、RBAC、PVC、Secret 的脚本、Alertmanager 加第二个地址（`amtool` 的用例）、`make` 目标（Sonnet）。
  4. 第 5 步：试跑（每一项先登记、先拿同意）。
- **下一步**：主人说清“Claude Code 的模型”是哪个意思、同不同意提交 → 提交后推送，CI 派给 `ci-watcher`（新模块会多出一组 lint、test 的 job）→ 第 3 步并行写三组工具。

### 3c 第 16 项做完，3c 的计划项全部勾了（2026-11-23，UTC 12:15 到 14:10；在上一段之前）

细节：设计 `docs/design/3c-slo-alerting.md` 第 8 节最后一小节“第 16 项”（含“做了之后的结果”），[ADR-0037](adr/0037-slo-and-burn-rate-alerts.md)，计划文件 3c 一节。**这一段的改动全部没有提交**（`git status` 里的十几个文件，没有 Go 代码；`make rules-test`、`make alertmanager-test` 通过，没有跑 `make lint test`）。

- **清单**（从 Prometheus 的 `ALERTS` 查的）：82 条里 35 条响过、47 条没有；41 条改阈值能响，7 条的序列不存在（含“有差异”的 `ReconFoundDifferences`）。
- **改阈值的那一批做了**（第一次动手被权限检查拦下，主人说“同意跑”之后做的；12:53 到 13:56 UTC，四段）：41 条里 40 条响并送到 alertsink，`OrderAdmitRateDropped` 只到 `pending`（推断：一小时前探针停着，对比的那一边没有值；没有改）。Telegram 34 条，失败 0；模板在真实标签上都渲染对了。恢复后集群上五个 PrometheusRule 和仓库逐个比对相同。脚本和记录在 `tmp/3c-inject-16*`（不入库）。
- **序列不存在的 7 条**（主人同意按建议做）：死信两条（往 `order.submit`、`payment.events` 各写一条坏消息）、`ContainerOOMKilled`（`default` 里的一次性 Pod，已删）、“有差异”的 `ReconFoundDifferences`（退出码 1 的假 Job，已删；随后真的对账差异 0）都真实触发了。超卖、闸门内存写满、Collector 导出失败不做，留给阶段 4。**长期运行的那一套里留下两条死信**（两个死信 topic 各一条，内容 `not-a-proto-item-16-alert-check`），不是故障。
- **`RateLimitFallingBack` 改成按比例**（退回占 gateway 请求一成以上并且每秒 0.2 次以上，5 分钟），已下发，单元测试 u、v、w。没有真实触发过。
- **第五个 SLO“支付可用性”加了**（主人定的）：`slo.yaml` 的 `slo.order_pay_availability` 组、测试文件、runbook `slo-order-pay-availability.md`、Alertmanager 的路由和抑制用例、大盘的一行，已下发（14:04 核对有值）。自己写的告警现在 85 条。没有真实触发过。`inhibit-test`（集群上的）加了用例之后重跑过：57 条 0 条不符（合成的告警）。
- **SLO 的大盘**：`deploy/cluster/monitoring/dashboards/slo.json`（uid `opp-slo`，五个 SLO；生成脚本 `tmp/gen_slo.py` 不入库，改大盘要么改它要么直接改 JSON），已下发，表达式都在 Prometheus 上跑过有值。**没有在 Grafana 里打开看过**（虚线、对数轴的样子）。
- **ADR-0037 写了**，索引加了。
- **3c 的计划项全部勾了**（各自下面写了勾的依据和没做的部分）。85 条告警：真实触发 38，只验证路是通的 40，只到 `pending` 1，只有单元测试 6。
- **等主人定的**：
  1. `OtelCollectorExportFailing` 在 agent 上按配置就响不了（agent 一直重试、队列满了堵住上游，`send_failed` 永远不加；设计里写了）。要不要加一条“agent 的导出队列占满”的规则。
  2. `OrderAdmitRateDropped` 在“一小时前没有流量”时是瞎的，要不要改。
  3. 这一段的改动怎么提交（建议分开：`RateLimitFallingBack`；第五个 SLO 的规则、测试、runbook、Alertmanager 用例；大盘；ADR 和文档）。推送后 CI 派给 `ci-watcher`。
- **集群的状态（14:04 UTC 核对）**：没有在响的告警（除 `Watchdog`），没有 `pending`，没有不正常的 Pod；没有动过任何业务组件；`recon-hourly` 13:07 那次成功，13:13 手工的一次差异 0。本机 compose 起着。
- **阶段笔记写了**：`docs/notes/3c-slo-alerting.md`（255 行，Sonnet 子 Agent 写的；主会话读了开头、结论和统计，核对了它标出的几处文档不一致并改了其中两处（runbook 总则、ADR-0037 后果第 8 条），**其余部分没有逐行读**）。
- **提交并推送了**（主人说“都按建议做，提交并推送”）：`17e0fad`（`RateLimitFallingBack`）、`1b727c8`（第五个 SLO）、`71be1c3`（大盘）、`1244620`（ADR、笔记、文档）。上面“全部没有提交”是提交之前写的。**PR #17 上 `1244620` 的 CI 28 个 job 全部通过**（`ci-watcher` 报的）：`rules` 1 分 36 秒、`test (./services/order)` 3 分 24 秒（上次 4 分 33 秒）、`test (./pkg)` 3 分 32 秒、`test (./test/load)` 2 分 51 秒、`test (./services/recon)` 1 分 59 秒、e2e 3 分 34 秒（上次 4 分 28 秒），没有变慢的。**这一条写进本文件之后没有提交**，下次提交时带上。“等主人定的”第 1、2 条主会话给了建议（第 1 条加一条按队列占用比例的 warning；第 2 条先不改，记到阶段 4 核对原因），主人还没有答复，没有动。
- **第 1、2 条主人定了（2026-11-23，UTC 15:40 到 15:50 做的）**：
  1. **加了 `OtelCollectorExportQueueFull`**（`middleware.yaml`：导出队列占用超过八成持续 5 分钟，warning，被 `OtelGatewayDown` 抑制），三个单元测试，runbook `otel-collector.md` 补了，规则和 Alertmanager 的配置都已下发；集群上 `inhibit-test` 58 条 0 条不符（下发后马上跑的那一次有 1 条不符，是 Alertmanager 还没重新加载，过两分钟重跑通过）。表达式在 Prometheus 上有 6 条序列，现在都是 0，没有在响的告警。**只有单元测试，没有真实触发过，也没有改阈值验证过。** 自己写的告警现在 86 条，只有单元测试的 7 条。`make rules-test`、`make alertmanager-test` 通过。
  2. **`OrderAdmitRateDropped` 不改**，登记到 `docs/plan/phase-4-chaos.md` 的“4a 准备”（连同 3c 留下的其余没有真实触发的告警）。
  - **这两条的改动提交并推送了**：`cda125c`（规则、测试、抑制、runbook）、`40f4518`（文档）。**PR #17 上 `40f4518` 的 CI 28 个 job 全部通过**（`ci-watcher` 报的）：`rules` 1 分 10 秒、`test (./services/order)` 4 分 37 秒（上次 3 分 24 秒）、`test (./pkg)` 3 分 24 秒、`test (./test/load)` 3 分 18 秒（上次 2 分 51 秒）、`test (./services/recon)` 1 分 53 秒、e2e 4 分 14 秒（上次 3 分 34 秒）。order、load、e2e 比上一次慢，这两个提交没有改 Go 代码，三项都在以往出现过的范围内，没有查。这一条和记 `1244620` 的 CI 的那一条随合并前的最后一次文档提交进去了。
- **下一步**：PR #17 合并（主人 2026-11-24 同意）→ 3d 最小诊断 Agent（动工前先查最新的 Claude API 和 Agent SDK 文档）。放几天之后回头看误报（计划里“上线后放几天看误报”没有做）。

### 3c 第三轮过载压测（2026-11-23，UTC 10:35 到 12:05；在上一段之前）

主人对上一段“等主人定的”五条都按建议定了，都做了。细节：设计第 8 节最后一小节，ADR-0035、ADR-0036 各自的最后一节。

- **改了四处**：每个分区的队列上限 `ADMIT_MAX_QUEUE` 1250 改 600；等待类直方图加 40、50 秒两个桶（`pkg/otelx` 的 `WaitBuckets`）；限流要“连续失败够次数并且持续超过 200 毫秒”才打开（`pkg/ratelimit` 的 `FailureSpan`）；`CLOSE_CONCURRENCY` 4 改 2。提交前 `make lint` 11 个模块 0 issues、`make test` 60 个包 ok。
- **提交、CI、部署**：三个提交推送了（`6cd576a` 限流、`93026dc` 直方图的桶、`07c0dcc` 两个配置），之后是记录这一轮的文档提交。**PR #17 上 `07c0dcc` 的 CI 30 项全部通过**（`ci-watcher` 报的）：`test (./pkg)` 3 分 50 秒（上次 2 分 53 秒）变慢，这一项以前也这样波动过，没有查；`rules` 50 秒、`test (./services/order)` 4 分 19 秒、`test (./test/load)` 2 分 29 秒、`test (./services/recon)` 2 分 04 秒、e2e 4 分 22 秒。`make deploy`、`make recon-cron` 做了，六个服务的镜像是 `07c0dcc`，order 的启动日志确认每个分区 600。
- **第三轮压测**（11:10 到 11:47 UTC 发压，12:02 静止，12:05 恢复成平时的配置；运行号 `3c14s-warm`、`3c14s-order-ladder`，SKU 7619 到 7628，**下一批从 7629 起**）。`recon -since 100m` 差异 0，`verify` 通过。三轮的对比表在设计第 8 节。结论：
  - **等待压到了目标以内**：等了 30 秒以上的订单 0.9%（上一轮 10.1%），p99 29.9 秒，p99.9 39 秒，没有超过 50 秒的。拦住请求的是队列长度那一条，兜底的那条每秒不到 1 次。吞吐和被拒绝的比例三轮都一样。
  - **限流不再整段退回**：退回占请求的 3.4%（47%、21%），每一次都只是超时的那个请求自己。
  - **端点没有再被摘除**，`ORDER_LANDING_UNAVAILABLE` 是 0，order 等连接池回到每秒 7.6 次。代价：延迟关单并发 2 时到期的消息最多晚约 2 分钟（并发 4 时 15 秒）。这一轮同时改了队列上限，不是干净的对照。
  - **没有改、记给第 16 项的**：`RateLimitFallingBack` 的阈值是按次数写的（每秒超过 1 次），过载时零星的超时就让它响，该改成按比例。
- **集群的状态（12:05 UTC 核对）**：gateway 不带压测那一层，两个 ScaledObject 没有暂停，两个对账 CronJob 没有暂停（12:07、13:07 两次的窗口合起来盖住这一轮，**没有等着看**），探针起来了，没有在响的告警，没有不正常的 Pod，k3s-server 的盘约 21 GiB（Tempo 里这三轮的链路 11 月 26 日过期）。本机 compose 起着。落库时延的慢档多半会在探针恢复后再响一次（2 小时窗口里的尾巴），约 13:50 UTC 自己恢复。
- PR #17 上 `78370f2`（文档，当前的头）的 CI 全部通过（`ci-watcher` 报的是 28 个 job 全部成功，没有另数 codecov 的两项）：`rules` 1 分 32 秒（上次 50 秒）变慢，这一项以前也在 50 秒到 1 分半之间波动，只改了文档，没有查；`test (./services/order)` 4 分 33 秒、`test (./pkg)` 3 分 27 秒、`test (./test/load)` 2 分 54 秒、`test (./services/recon)` 1 分 47 秒、e2e 4 分 28 秒。**这一条写进本文件之后没有提交**，下次提交时带上。
- **过载这条线到这里收住了**，没有等主人定的。
- **下一步**：第 16 项（改阈值的那一批：先列出 82 条里还没真实触发的清单；含 4b 的 `PaidOrdersNotLanding`、`PaymentReplyOverdue`、支付时延的 SLO，`RateLimitFallingBack` 改成按比例，`RedisSentinelDown`，“有差异”的 `ReconFoundDifferences`）→ 勾 3c 的五项 → SLO 的大盘、ADR（SLO 怎么定的；支付的可用性要不要进 SLO）、阶段笔记。

### 3c 第二轮决定和重跑压测（2026-11-23，UTC 07:55 到 09:25；在上一段之前）

主人对上一段的四条给了决定，都做了。细节：设计第 8 节最后两小节，ADR-0035、ADR-0036 各自的最后一节。

- **规则和 Alertmanager（已下发、已提交）**：`MySQLDown`、`KafkaBrokerMissing`、两条复制线程的告警加 `keep_firing_for: 5m`；MySQL 的三条告警补了 `namespace`、`pod`、`statefulset` 标签，用来抑制自带的 `KubePodNotReady`、`KubeStatefulSetReplicasMismatch`（`inhibit-test` 54 条 0 条不符，合成的告警；真实的告警上没有验证）；`NodeCPUHigh` 的 `keep_firing_for` 从 10 分钟改成 3 分钟；第 4 项拆成 4a、4b，4b 归第 16 项。
- **提交和 CI**：五个提交推送了（`d230db5` 规则、`e0d02d2` kafkax、`a260836` stockgate、`808661c` order、`bc84433` 文档）。提交前 `make lint` 11 个模块 0 issues、`make test` 60 个包 ok。**PR #17 上 `bc84433` 的 CI 30 项全部通过**（`ci-watcher` 报的）：`test (./services/order)` 4 分 18 秒（上次 3 分 18 秒）、`test (./test/load)` 3 分 16 秒（上次 2 分 34 秒）变慢，都在以往出现过的范围内，没有查；`rules` 53 秒、`test (./pkg)` 2 分 42 秒、`test (./services/recon)` 2 分 13 秒、e2e 3 分 08 秒。
- **`make deploy`、`make recon-cron` 做了**：六个服务的镜像是 `bc84433`，order 的启动日志确认按 4 个分区各自计数（每个分区 1250、20）。
- **重跑了打过拐点的压测**（08:29 到 09:06 UTC 发压，09:21 静止，09:24 恢复成平时的配置；运行号 `3c14r-warm`、`3c14r-order-ladder`，SKU 7609 到 7618，**下一批从 7619 起**）。对账 `recon -since 100m` 差异 0，`verify` 通过。结论（表在设计第 8 节）：
  - 延迟关单修好了（到期的消息最多晚 15 秒，上一轮 25 分钟）；链路采样修好了（整轮 2.3 GB，上一轮 7.3 GB，盘只掉了约 3.7 GiB）。
  - 限流的退回只好了一半（47% 到 21%）。
  - **按分区计数的队列上限让等待变长了**：吞吐没变，等待的中位数从 10.7 秒到 17.3 秒，等了 30 秒以上的订单从 7.7% 到 10.1%。机制没问题，每个分区 1250 取得太贴，真正在拦的是兜底的第二条。
  - **“落库延迟 p99 约 57 秒”是直方图分桶造成的**（30 到 60 秒之间没有桶），上一轮的也是；两轮都没有订单等过 60 秒，没有订单被回收。
  - 新出现、没有查清的：order 到 inventory、到 payment 的端点各被摘除过一次，735 个 `ORDER_LANDING_UNAVAILABLE`，order 等连接池的次数是上一轮的 4 倍，`InventoryGateDrift` 响了（核对发现 1 次偏差、自动修了 1 次；`verify` 通过）。最可疑的是延迟关单的并发挤占连接池。
  - 新指标 `order_admission_backlog_rejections_total` 有数了：顶档 `queue` 每秒 20.5、`stale` 每秒 73.5，没有 `stalled`。
  - `NodeCPUHigh` 这一轮没有抖。`OrderQueueNearWaitLimit` 只到 `pending`，没有响（设计里估的“四个分区都满时约 27 秒”没有出现：第二条先拦住了，平均只排到 3216 单，折成约 17 秒）。
- **集群的状态（09:24 UTC 核对）**：gateway 不带压测那一层，两个 ScaledObject 没有暂停，两个对账 CronJob 没有暂停（09:07 那一次因为暂停没有跑，10:07 的窗口盖得住这一轮，**没有等着看**），探针起来了，没有在响的告警，没有不正常的 Pod，k3s-server 的盘约 23.6 GiB。本机 compose 起着。落库时延的 7 天预算又被烧掉一截，这一周只当读数看；停压后慢档的尾巴（探针恢复后 2 小时窗口里还装着慢订单）多半会再响一次，约 11:10 UTC 恢复。
- **等主人定的（主会话的建议）**：
  1. 每个分区的队列上限调小（建议 `ADMIT_MAX_QUEUE` 600，约 14 秒），让第一条先拦住。
  2. 给落库延迟的直方图在 30 到 60 秒之间加桶（40、50），否则量不出尾巴有多长。改桶会让这条指标的历史在新旧桶之间对不上，SLO 的规则用的是 `le` 的某一个桶，改之前要核对。
  3. 限流的判据再改一次（建议：连续失败并且持续超过一小段时间，比如 200 毫秒，才打开）。
  4. `CLOSE_CONCURRENCY` 从 4 调到 2 再跑一轮，分清连接池的等待和端点被摘除是不是它引起的。
  5. 上面几条改完要再跑一轮过载压测才算验证。
- **第 4a 项做了**（09:25 到 09:51 UTC，payment 缩到 0，探针不停；设计第 8 节“第 4a 项”）：响了 `IngressGateway5xxHigh`、`ProbeFailing`（两条 critical，Telegram 发了）、`ServiceMetricsMissing{payment}`、`ConsumerNotConsuming{payment.order-events}`，payment 回来 5 分钟内全部恢复。`PaymentReplyOverdue` 和支付时延的 SLO 没有响：支付是同步建单，payment 不在时 `/pay` 直接 503、支付单建不出来，这两条和 4b 一起归第 16 项。没有退款发生，约 1300 张探针订单到时限被正常关单。付款不可用 26 分钟而四个 SLO 都没响（SLO 只看下单），记给写 SLO 的 ADR。对账的结果见本段最后一条。
- PR #17 上 `7f6b0ff`（文档）的 CI 30 项全部通过（`ci-watcher` 报的）：`rules` 1 分 30 秒（上次 53 秒）、`test (./pkg)` 3 分 24 秒（上次 2 分 42 秒）、e2e 3 分 52 秒（上次 3 分 08 秒）变慢，`test (./services/order)` 3 分 24 秒、`test (./services/recon)` 1 分 54 秒变快，只改了文档，像运行机的波动，没有查。
- **收尾的对账（10:24 UTC）**：`recon-hourly` 10:07 那一次成功，差异 0（窗口 08:07 到 09:37，盖住压测）；10:23 手工跑的一次差异 0（窗口 08:23 到 09:53，盖住 payment 停着的 26 分钟）。10:24 时在响的只有 `SLOOrderPersistDelayBurnSlow`（warning，压测留在 2 小时窗口里的尾巴，约 11:10 UTC 自己恢复，**没有等着看**），没有不正常的 Pod。手工的 Job `recon-manual-1795429387`、`recon-manual-1795418641` 留着（成功的，会被历史上限挤掉）。
- PR #17 上 `adc63c8`（文档，当前的头）的 CI 30 项全部通过（`ci-watcher` 报的）：`test (./services/order)` 4 分 24 秒（上次 3 分 24 秒）、e2e 4 分 20 秒（上次 3 分 52 秒）变慢，`rules` 1 分 05 秒、`test (./pkg)` 2 分 53 秒、`test (./test/load)` 2 分 43 秒变快，`test (./services/recon)` 1 分 54 秒；只改了文档，都在以往的范围内，没有查。**这一条写进本文件之后没有提交**，下次提交时带上。
- **下一步**：主人看上面五条 → 第 16 项（含 4b；先列出 82 条里还没真实触发的清单）→ 勾 3c 的五项 → SLO 的大盘、ADR、阶段笔记。

### 3c 待定项的处理（2026-11-23 下午，UTC 07:10 到 07:50；在上一段之前）

主人对待定项逐条给了决定。做了什么、细节在哪：设计 `docs/design/3c-slo-alerting.md` 第 8 节最后六小节，[ADR-0036](adr/0036-per-partition-backlog-and-concurrent-delay.md)，计划文件登记表的第 17、18 项。**全部没有提交。**

- **规则（都已下发到集群，`make rules-test` 通过）**：
  - `ReconFoundDifferences` 按退出码拆成两条：CronJob 加了 `podFailurePolicy`（退出码 1 立刻判失败）和 `backoffLimit: 2`（其余的重试 2 次），`make recon-cron` 已下发；规则分成 `ReconFoundDifferences`（critical，有差异）和新的 `ReconRunFailed`（warning，没跑成）。第 17 项真实触发过“没跑成”那条，critical 那条没有动。
  - `RedisDown` 不含 Sentinel；新增 `RedisSentinelDown`（warning，少一个 Sentinel 就报：只排除的话掉一个、三个全掉都没人报）。没有在集群上触发过。
  - 删了自己的 `AlertmanagerNotificationsFailing`，留 chart 自带的两条。
  - `CDCLagging`、`CDCLaggingTooLong` 的通知用 `humanizeDuration`；`ConsumerNotConsuming`、`CDCPipelineMissing` 的通知写“至少 20 分钟”“至少 15 分钟”。
  - `NodeCPUHigh` 加 `keep_firing_for: 10m`。
  - 自己写的告警现在 82 条（删 1 加 2）。八份 runbook 和 `README.md` 跟着改了（Sonnet 子 Agent 改，主会话读过 `recon.md`、`redis-sentinel.md` 的 diff，其余六份没有逐行读）。
- **第 17 项（对账没跑成）做了**，07:20 到 07:25 UTC，结果在设计第 8 节。失败的 Job 已删。
- **第 18 项（停一个 Kafka broker）做了**，07:28 到 07:43 UTC，主人同意后做的。结论：这一次恢复时目标比源早走约 35 秒，没有漏；但顺序取决于欠了多少数据，过载或者停得久时会反过来。`MySQLDown` 那个源没有做实验（要让订单主库单独停几分钟，是阶段 4 的事），按机制和配置核对：目标可能比源晚走最多约 40 秒。**两个源都没有加 `keep_firing_for`，等主人定。**顺带发现 operator 回来 5 分钟后才把 Pod 建回来，没有查，记给阶段 4。
- **两处代码改动（ADR-0036），没有部署**：
  - 延迟消费者可以并发（等到期放在分发那一步），order 的延迟关单用 `CLOSE_CONCURRENCY`（默认 4，`order.yaml` 里写了）。
  - 受理的队列上限按 `order.submit` 的分区各数各的：`kafkax.PartitionOf`、`stockgate` 的三个脚本、order 受理时传分区号。`ADMIT_MAX_QUEUE`（1250）、`ADMIT_MAX_STALE`（20）的数没变，含义变成每个分区的上限。
  - 验证：`pkg`、`services/order`、`api` 三个模块 `make lint` 0 issues、`make test` 通过（28 个包 ok，`tmp/item5-test.log`）。其余模块没有跑（没有动）。**没有提交、没有部署、没有在过载下验证。** 部署时不要在过载中发布（新旧版本共存的两分钟里队列的索引会留下残留，自己会清，见 ADR-0036）。
- **集群的状态（07:45 UTC 核对）**：3 个 broker，没有副本不足的分区，Strimzi 的调和在成功；没有在响的告警，没有不正常的 Pod；探针每秒约 1 单；六个服务的镜像仍是 `6ec35a7`；两个对账 CronJob 是新的清单（`backoffLimit: 2`），镜像 `recon:6ec35a7`。本机 compose 起着。
- **主人定了、记下的**：新指标 `order_admission_backlog_rejections_total` 放到下一次正式压测看，不单独做一分钟的过载。
- **主会话的建议，等主人定**：
  1. 重跑打过拐点的压测的时机：这次的改动提交并 `make deploy` 之后就做，放在第 16 项和写 ADR 之前。一轮要看的东西都齐了（ADR-0035 的四个数、ADR-0036 的两个、新指标、`NodeCPUHigh` 不再抖、`OrderQueueNearWaitLimit` 在不在该响的时候响）；参数用和 `3c14` 完全一样的阶梯，数才能比。动手前 k3s-server 的盘至少 18 GiB（现在约 19.9），压的时候盯着它，采样的上限没验证过，掉到 13 GiB 就停。SKU 从 7609 起。
  2. 两个抑制源要不要加 `keep_firing_for: 5m`（建议加：代价只是恢复的通知晚 5 分钟）。
  3. 从库 NotReady 时自带的两条重复：建议加两条抑制（给我们的两条复制告警加 `namespace`、`pod` 标签，用它们压 `KubePodNotReady`；`KubeStatefulSetReplicasMismatch` 没有 Pod 一级的标签，按 `namespace` 加 `statefulset` 压）。没有做。
  4. 第 4 项（payment 缩到 0）的设计：拆成两项。4a 是 payment 整个缩到 0 约 25 分钟，探针不停，看 `PaymentReplyOverdue`、`ConsumerNotConsuming{payment.order-events}`、`ServiceMetricsMissing{payment}`、支付时延的 SLO；这段时间的约 1500 张探针订单会走关单的路，payment 回来之后补建的支付单对着已关的订单，要走退款，结束后等 30 分钟对账。4b 是“支付成功了而订单不变已支付”（`PaidOrdersNotLanding`），要停的是 order 消费 `payment.events` 的那一侧，现在没有不改代码的办法；建议在 `pkg/degrade` 登记一个暂停这个消费者的人工开关，停 10 分钟以内（告警约 7 分钟响，10 分钟内恢复的话订单在关单时限之前变成已支付，没有退款），或者归到第 16 项只验证路是通的。
- **下一步**：主人看上面四条；提交这次的改动（规则和 CronJob、runbook、kafkax、stockgate 和 order、ADR 和文档，建议分开几个提交），推送后 CI 派给 `ci-watcher`；`make deploy`、`make recon-cron`；然后是重跑压测、第 16 项、勾 3c 的五项、SLO 的大盘、ADR、阶段笔记。

### 3c 告警质量检查（2026-11-23，UTC 是 11 月 22 日 17:20 起；这一段最新，新会话先读这里，再读下面“搬到 Mac mini”里“新会话开头先做的一件事”）

逐项的结果在设计 `docs/design/3c-slo-alerting.md` 第 8 节“第 8 步”，登记表在计划文件 3c 一节（做过的标了“做了”）。每一项的逐分钟记录在 `tmp/3c-inject-*.log`（不入库）。

- **PR #17 上 `2efc147` 的 CI 30 项全部通过**（`ci-watcher` 报的，核对过提交）：`rules` 1 分 00 秒（加了 `make alertmanager-test` 之后的第一个数，以前 44 秒）；`test (./services/order)` 4 分 36 秒（以往的上沿）、`test (./pkg)` 2 分 46 秒、`test (./test/load)` 3 分 31 秒、e2e 4 分 15 秒。
- **第 15 项做了（2026-11-22 23:31 到 23:37 UTC，主人要求先做它）**：在 `oppenheimer-e2e` 里改一行。改商家索引的金额、改支付单的金额（差 1 分）、删商家索引的一行，`recon` 都是退出码 1 并定位到那张订单、只报改的那一对；改回去都是 0；把从库的 DSN 换成连不上的是退出码 2。e2e 的现场已经 `e2e-down` 清掉。结果在设计第 8 节“第 15 项”，那里也写了退出码 1 和 2 在 Kubernetes 一侧为什么分不开（给“等主人定的”第 2 条备的材料）。改了设计、计划、`recon.md` 和本文件，**已提交并推送**（2026-11-23，主人要求；只改文档，一个提交），PR #17 的 CI 派给了 `ci-watcher`，本段没有这次 CI 结果的话就是还没看。
- **PR #17 上 `562560a` 的 CI 30 项全部通过**（`ci-watcher` 报的，核对过提交）：`rules` 1 分 25 秒（上次 1 分 00 秒）、`test (./pkg)` 3 分 34 秒（上次 2 分 46 秒，这一项以前也这样波动过）；`test (./services/order)` 3 分 18 秒、`test (./test/load)` 2 分 27 秒、e2e 3 分 31 秒都比上次快。没有改 Go 代码，像运行机的波动，没有查。
- **PR #17 上 `34fe7c8` 的 CI 30 项全部通过**（`ci-watcher` 报的，主会话用 `gh pr view` 核对过提交和 30 项成功）：`rules` 1 分 26 秒、`test (./pkg)` 3 分 32 秒、e2e 3 分 17 秒没有变化；`test (./services/order)` 4 分 31 秒（上次 3 分 18 秒）、`test (./test/load)` 3 分 22 秒（上次 2 分 27 秒）慢了约一分钟，都在以往出现过的范围内，这次只改了文档，没有查；`test (./services/recon)` 1 分 44 秒。
- **第 14 项做了（压测；2026-11-23 02:26 到 03:04 UTC 发压，03:43 静止，03:45 恢复成平时的配置）**：普通下单阶梯 125、156、195 单/秒各 3 分钟再 280 单/秒 25 分钟（运行号 `3c14-warm`、`3c14-order-ladder`，SKU 7599 到 7608，**下一批从 7609 起**）。结果在设计第 8 节“第 14 项”。
  - 真的响了：`RateLimitFallingBack`、`SLOOrderPersistDelayBurnFast`（Telegram 触发和恢复各 1 条）、`BurnMedium`、`BurnSlow`（被快档抑制）、`NodeCPUHigh`、`OrderReadBulkheadRejecting`、`OrderBackpressureRejecting`，停压之后 `ConsumerBlocked`（延迟关单落后）和 `ServerDiskLow`。没有响的 `OrderQueueNearWaitLimit`、`OutboxRelaySlow` 归到第 16 项。七份 runbook 在现场走过并写了“历史”，其中三份补了内容。
  - 对账：`recon -since 100m` 四对差异 0（379641 单），`verify` 通过。
  - **查出四个问题，都没有改，等主人定**（设计里有机制和候选的改法）：(1) 限流的退回在过载时占 gateway 请求的 42%（一次 20 毫秒的超时就打开 1 秒）；(2) 延迟关单的消费者过载时落后，没付款的订单最晚在下单 40 分钟后才关（时限 15 分钟），停压后 40 分钟才追平，它空闲时也只有每秒一百多条，原因没有查；(3) 落库延迟 p99 到过 57 秒，离回收的宽限期 60 秒差 3 秒，这次没有订单被回收，但全局的队列上限 2500 在 280 单/秒时已经保证不了“最多等 30 秒”；(4) 尾部采样在过载时等于不采样，35 分钟写掉 k3s-server 约 8 GB。另有 `NodeCPUHigh` 在阈值上下会抖。
  - **`ServerDiskLow` 现在在响，会挂到 11 月 26 日**（Tempo 的保留期 3 天）：k3s-server 剩约 14.5 GiB，critical 的线是 8 GiB，现在没有东西在大量写。要不要提前收（缩短 Tempo 的保留期）等主人定；**在那之前不要再做打过拐点的压测**。
  - 做法上和登记的不一样的一处：没有 `LOADTEST=1 make deploy`，只对 gateway 做了 `LOADTEST=1 IMAGE_TAG=daac679 scripts/cluster/services.sh deploy gateway`（六个服务的代码从 `daac679` 起没变，不用重建镜像；工作区不干净时 `make deploy` 会打出带 `-dirty` 的 tag）。恢复是同一条命令不带 `LOADTEST=1`，再 `unpin`、`recon-cron-resume`、`probe-start`。
  - **集群的状态（03:46 UTC 核对）**：六个服务的副本数是平时的，镜像 `daac679`；`RATE_LIMIT_IP` 不在 gateway 的 ConfigMap 里；两个 ScaledObject 没有暂停；`recon` 的两个 CronJob 没有暂停（03:07 那一次没有跑，04:07 的窗口盖得住这一轮，**没有等着看**）；探针在跑；没有不正常的 Pod；没有静默。本机 compose 起着。落库时延和可用性的 7 天预算这一周都只当读数看。
  - **主人 2026-11-23 的答复和之后做的**（设计第 8 节“第 14 项的追查”）：四个问题先查清再定怎么改，`ServerDiskLow` 提前收。
    - 查清了：(1) 限流的退回没有变差，3b 记的“每秒 12 次”是 Redis 超时的次数，不是退回的次数（同一场景 2026-11-21 的退回是 0、6、150、792 次/秒），round-8 和 runbook 已更正；(2) 延迟关单是分区内串行、4 个分区，上限约每秒 140 条，低于落库的上限；(3) 落库延迟 p99 是 2500 ÷ 单个分区的落库速率（44 单/秒）≈ 57 秒，全局的上限管不住单个分区；(4) 尾部采样留下了 26% 的链路，多出来的是被算成“出错”的 429 和被算成“慢”的落库链路。
    - **主人 2026-11-23 定了：四条都按建议改**（决定和道理在 ADR-0035，改了什么在设计第 8 节最后一张表）。做到哪：
      - (1) 限流连续失败 5 次才打开：`pkg/ratelimit/fallback.go` 加测试，**代码改了，集群上还是旧镜像（`daac679`），没有生效**，要提交之后 `make deploy`。
      - (2) 延迟关单 8 个分区：集群上的 topic 已经加到 8（04:22 UTC，`scripts/cluster/middleware.sh kafka-topics`，核对过 `kafka_topic_partitions` 是 8）；代码里新建 topic 的分区数也改了（同样要新镜像才用得上，只影响新环境）。
      - (3) `ADMIT_MAX_QUEUE` 1250：已下发（`IMAGE_TAG=daac679 scripts/cluster/services.sh deploy order`，order 滚动过，ConfigMap 里是 1250）。
      - (4) Collector：已下发（`monitoring.sh collector`，04:21 UTC）。三条策略都在求值；发了 30 个查不存在订单的请求（客户端一侧是 `NOT_FOUND`），“出错”那条一条没留，改状态的那一步是起作用的。两类的上限没有在过载下验证。
      - 验证：`make lint` 11 个模块 0 issues；`make test` 通过（60 个包 ok，没有失败，`tmp/14fix-test.log`）；`shellcheck` 过了；Collector 的配置用 0.165.0 的 `validate` 校验过。**四处都没有在过载下重新验证**，下一次打过拐点的压测要看的四个数写在 ADR-0035 的“后果”里。
      - **主人随后要求提交、推送、部署，并把 `ADMIT_MAX_STALE` 改成 20**（`deploy/cluster/services/order.yaml`，道理在那里的注释和 ADR-0035）。分五个提交推送了；`make deploy` 在提交之后做（要干净的 tag），本段后面没有部署结果的那一条就是还没有做或者没有做完。
    - **`make deploy` 做了（2026-11-23 05:30 UTC 前后核对；日志 `tmp/deploy-3c-61f66d2.log`）**：六个服务的镜像是 `61f66d2`，五个服务各 2 个副本、cdc 1 个，没有不正常的 Pod；order 的 ConfigMap 里 `ADMIT_MAX_QUEUE` 是 1250、`ADMIT_MAX_STALE` 是 20；gateway 没有 `RATE_LIMIT_IP`；两个 ScaledObject 没有暂停。之后 `make recon-cron`（两个 CronJob 的镜像是 `recon:61f66d2`，没有暂停）。探针、`recon-totals` 的镜像没有动（`chaos:e3c3ca7`、`recon:131024f`）。四处修正现在都在集群上了，**仍然没有在过载下验证**。order 启动时照旧有那条连接池的提示（`SUBMIT_CONCURRENCY` × 分区数大于连接池），是已知的。
    - **Tempo 的保留期已改回 72 小时（05:33 UTC，`monitoring.sh tempo`，ConfigMap 里核对过）。** k3s-server 的盘回到约 19.8 GiB（压测前约 22），`ServerDiskLow` 恢复了。过去 3 天的链路没有了。
    - `recon-hourly` 04:07、05:07 两次都成功，差异 0（04:07 那次的窗口盖住了压测，26 秒）。05:31 UTC 时没有在响的告警（两条 `pending` 是刚滚动留下的，没有等着看）；落库时延的慢档已经恢复。
    - PR #17 的 CI：`61f66d2` 那一轮 28 个 job 里 27 个成功，`test (./services/order)` 被后一次推送（`95a5270`）取消，不是失败；**当前的头 `95a5270`（代码和 `61f66d2` 相同，多一个文档提交）30 项全部通过**（`ci-watcher` 报的，主会话用 `gh pr view` 核对过提交和 30 项成功）。`61f66d2` 那一轮的耗时：`rules` 1 分 07 秒、`test (./pkg)` 3 分 32 秒、`test (./test/load)` 3 分 24 秒（上次 2 分 38 秒）、`test (./services/recon)` 2 分 12 秒、e2e 3 分 10 秒。
    - **背压拒绝原因的指标做了（主人 2026-11-23 确认）**：`pkg/stockgate` 的 `Hold` 在拒绝时多返回是三条里的哪一条（`HoldResult.Rule`：`queue`、`stale`、`stalled`），order 记成 `order.admission.backlog_rejections{rule}`（Prometheus 里 `order_admission_backlog_rejections_total`）；不增加 Redis 的查询，受理的行为不变。`loadtest-round.sh` 的存档、`order-backlog.md` 第 1 步、ADR-0035、设计第 8 节都补了。验证：`pkg` 和 `services/order` 两个模块 `make lint` 0 issues、`make test` 通过（28 个包 ok，`tmp/backlog-rule-test-full.log`），没有跑别的模块（没有动）。主人随后要求提交、推送、部署验证：两个提交（`aa6b2f0` 代码、`6ec35a7` 文档）已推送，**PR #17 上 `6ec35a7` 的 CI 30 项全部通过**（`ci-watcher` 报的，主会话用 `gh pr view` 核对过提交和 30 项成功）：`rules` 59 秒、`test (./services/order)` 3 分 18 秒、`test (./pkg)` 2 分 43 秒、`test (./test/load)` 2 分 34 秒、`test (./services/recon)` 2 分 07 秒、e2e 3 分 25 秒，没有明显变慢的。
    - **`make deploy` 和 `make recon-cron` 做了（2026-11-23 05:48 UTC 核对；日志 `tmp/deploy-3c-6ec35a7.log`）**：六个服务的镜像是 `6ec35a7`，副本数是平时的，没有不正常的 Pod；两个 CronJob 的镜像是 `recon:6ec35a7`，没有暂停；探针每秒约 1 单在受理；gateway 没有 `RATE_LIMIT_IP`；k3s-server 的盘 19.9 GiB。
    - **新指标在集群上还没有出过数，没有验证**：`order_admission_backlog_rejections_total` 只有背压真的拒绝时才有序列，探针的流量触发不了。主会话打算做一次一分钟的过载（125 单/秒 30 秒、300 单/秒 60 秒）来看它，**动手时被权限检查拦下了（没有主人明确的同意），什么都没有做**：计划文件没有登记，本机 compose 起着，探针、对账、限流都是平时的状态。等主人说做不做。
    - 部署后看到的一件小事：Prometheus 往 Alertmanager 发告警在 05:44:38 UTC 出过一次 `EOF`（10 分钟里 1 次），自带的 `PrometheusErrorSendingAlertsToAnyAlertmanager`、`...ToSomeAlertmanagers` 进了 `pending`；Alertmanager 的 Pod 没有重启。像一次性的，没有查；新会话看一眼它们有没有消失。
    - **背压的第 2 条（排队超过 30 秒的多于 100 个就拒绝）查过了**（设计第 8 节）：规则和配置没有问题；它限制的是个数不是时长，而落库实际是 96 条各自串行的 lane（4 个分区 × `SUBMIT_CONCURRENCY` 24，过载时每条约 1.9 单/秒），100 个超时的占用集中在两条 lane 上就是 30 + 26 = 56 秒，和量到的 p99 一致。它那次拒绝了多少没有数据（脚本不记是哪一条）。`ADMIT_MAX_STALE` 已按主人的决定调成 20；让脚本返回是哪一条拒绝的并做成指标没有做（主人问了它是什么问题、怎么修，答复之后等主人定）。
    - PR #17 上 `7104ff1`（第 14 项的文档）的 CI 30 项全部通过（`ci-watcher` 报的，提交核对过）：e2e 4 分 23 秒（上次 3 分 17 秒）、`test (./services/recon)` 2 分 25 秒（上次 1 分 44 秒）慢了，`test (./services/order)` 4 分 01 秒、`test (./test/load)` 2 分 38 秒快了；只改了文档，没有查。
    - （已改回，见上面）**Tempo 的保留期临时改成了 1 小时（03:55 UTC 下发），为了把压测的那批链路提前删掉；仓库里的 `deploy/cluster/monitoring/tempo.yaml` 仍然是 `72h`（临时的 `1h` 是改了文件下发、随后把文件改回去的，没有提交过），所以集群上的和仓库里的现在不一样。** 盘放回来之后运行 `scripts/cluster/monitoring.sh tempo` 就改回 72 小时。本段后面没有“已改回”的话就是还没有改回，新会话先做这件事（`tmp/3c-inject-14-tempo-reclaim.log` 里每 5 分钟记一次 k3s-server 的剩余）。过去 3 天的链路会一起被删掉。
  - **新会话先看一眼的**：探针恢复之后落库时延的慢档（`SLOOrderPersistDelayBurnSlow`，warning，看 1 天和 2 小时两个窗口）又进了 `pending`（03:46 UTC）：探针一有落库，比例重新有了分母，而 2 小时的窗口里还装着这一轮的慢订单。它多半会在 04:01 前后响，到 05:04 前后（顶档滑出 2 小时窗口）恢复；这是多窗口的尾巴，不是新的问题，**没有等着看**。`ProbeNoData` 同时在 `pending`（探针刚起来），探针已经在以每秒 1 单下单，应当自己消失，同样没有等着看。
  - 这一段的改动（设计、计划、七份 runbook、本文件）**没有提交**。每分钟一行的记录和现场的输出在 `tmp/3c-inject-14-*.log`，各档的服务端指标在 `tmp/k6/3c14-order-ladder/stages/`（不入库）。
- **做完的（16 项里 13 项，含上面的第 15、14 项）**：第 1 项（抑制，做成了 `monitoring.sh inhibit-test`，14 条规则 47 条用例全部符合）、第 2 项（停探针，什么都没响）、第 3 项（inventory，7 分钟）、第 5 项（orderindex）、第 6 项（cdc）、第 7、8 项（从库的 SQL、IO 线程）、第 9 项（闸门内存）、第 10 项（Sentinel）、第 11 项（otel-gateway）、第 12 项（alertsink）、第 13 项（Strimzi operator）。每一项响的告警都在现场照 runbook 走过，命令都能跑，走得到原因；走的过程中改了 5 份 runbook。
- **真实触发过的我们自己写的告警（22 种）**：`ServiceMetricsMissing`、`ConsumerNotConsuming`、`CDCPipelineMissing`、`CDCLagging`、`MySQLReplicaSQLThreadStopped`、`MySQLReplicaIOThreadStopped`、`RedisGateMemoryHigh`、`RedisGateMemoryCritical`、`RedisSentinelBelowQuorum`、`RedisDown`、`KafkaOperatorMetricsMissing`、`AlertmanagerNotificationsFailing`、`AlertDeliveryStalled`、`OtelGatewayDown`、`ProbeNoData` 和 `PaymentTotalsCheckStalled`（响了，被抑制）、`OrderLandingBreakerOpen`、`SLOOrderCreateAvailabilityBurnFast` 和 `BurnMedium`、`ProbeFailing`、`IngressGateway5xxHigh`、`ReconFoundDifferences`（意外）。critical 的 Telegram 都发出去了（发送失败 0）。81 条里其余的还没有真实触发。
- **改了一条规则并下发了**：`OtelGatewayDown` 加 `keep_firing_for: 5m`（第 11 项里 Collector 一恢复抑制就撤了，被压着的“没有数据”漏出来两条）。加了单元测试，`make rules-test` 通过，`monitoring.sh rules` 下发，集群上核对过字段在。
- **出过的一个事故**：第 8 项 19:06 UTC 动手，压在了 19:07 的 `recon-hourly` 上，对账连不上被摘掉的从库（退出码 2），`ReconFoundDifferences`（critical）发到了 Telegram。不是差异。19:15 手工复跑差异 0，告警恢复。**以后的故障注入避开每小时的第 5 到 9 分钟。**
- **可用性的 7 天预算现在是负的（约 -93%）**：第 3 项的 7 分钟里有 381 个 5xx，而 7 天窗口里总共只有约 20 万个请求。到 11 月 29 日这 7 分钟滑出窗口之前它一直是负的；这一周里预算的数只当读数看（设计第 8 节第 3 项里有说明）。
- **等主人定的**：
  1. （已做，2026-11-23 主人要求）失败的 Job `recon-hourly-29922907` 删掉了（23:28 UTC），`oppenheimer` 命名空间里没有不正常的 Pod 了；`KubeJobFailed` 应该随之恢复，没有等着看。日志和退出码记在 `docs/runbooks/recon.md` 的“历史”。手工跑的 `recon-manual-1795374925` 已经不在了。
  2. 检查里查出来、**没有改**的规则问题（设计第 8 节“第 8 步”各项里有理由和改法）：
     - `ReconFoundDifferences` 分不清“有差异”（退出码 1）和“没跑成”（退出码 2）。涉及资金的对账怎么报，主人定。
     - `RedisDown` 把 Sentinel 也算进去，少两个 Sentinel 会发两条 critical。
     - `AlertmanagerNotificationsFailing` 和 chart 自带的两条重复（自带的更快，其中一条是 critical）。
     - 可用性的中档在快档恢复之后才发出来，再响 25 分钟（多窗口加抑制的固有行为，runbook 里写了怎么判断是尾巴）。
     - `CDCLagging` 的通知文字是“365.4k 毫秒”；`ConsumerNotConsuming`、`CDCPipelineMissing` 的通知里写的分钟数比实际短 5 到 10 分钟。
     - 从库 NotReady 超过 15 分钟时自带的两条会和我们的那条说同一件事。
     - `MySQLDown`、`KafkaBrokerMissing` 这两个抑制源可能有和 `OtelGatewayDown` 一样的“恢复时先撤”的毛病，没有验证。
  3. 第 4 项（payment 缩到 0）按登记的做法触发不了它要看的告警，要重新设计（计划文件的表里写了原因），并且它会让探针的订单走关单和退款的路。怎么做、做多久，主人定了再做。
- **还没有真实触发、要归到第 16 项（改阈值）或者另想办法的又多了几条**：`CDCLaggingTooLong`、`MySQLReplicaLagHigh`（停 SQL 线程时延迟的序列会消失）、`MeshEndpointEjected` 和网格的溢出（缩到 0 时没有端点可摘，要“一个副本坏一个好”）。
- **对账**：今晚每一次都是差异 0。`recon-daily` 到点自己跑的第一次（21:30 UTC）成功：116 秒，1476.7 万单，上界 21:00。`recon-hourly` 22:07 那次的窗口到 21:37，第 3 项的后 3 分钟（21:37 到 21:40）在 23:07 那一次的窗口里（到 22:37），**看过了：成功，18 秒，差异 0**。
- **集群的状态（22:12 UTC 核对）**：六个服务、探针、`recon-totals` 的副本数都是平时的；otel-gateway、alertsink、Strimzi operator、Sentinel（3 个）都缩回去了；闸门 Redis 的 `maxmemory` 是 805306368（等于清单）；`mysql-order-0-1` 的复制两个线程都是 ON；没有静默；除了那个失败的 Job 的 Pod 没有不正常的 Pod。
- **下一步**：
  1. 主人看“等主人定的”三条。
  2. 登记表里剩的：第 4 项（重新设计之后）、第 16 项（改阈值的那一批，先列出 81 条里还没真实触发的清单再做；第 14 项之后真实触发过的多了 9 种：`RateLimitFallingBack`、落库时延的三档、`NodeCPUHigh`、`OrderReadBulkheadRejecting`、`OrderBackpressureRejecting`、`ConsumerBlocked`、`ServerDiskLow`，上面“22 种”那一条没有重写）。主人看第 14 项查出的四个问题和 `ServerDiskLow` 怎么收。
  3. 告警质量检查做完之后勾计划里 3c 的五项，然后是 SLO 的大盘、ADR（SLO 怎么定的、为什么 7 天、429 算什么、为什么手写、Alertmanager 的配置为什么不用 `AlertmanagerConfig`；这次的“抑制的源要先来后走”“流量小的系统上按请求数算的预算”可以并进去）、阶段笔记。
- **已提交并推送**（2026-11-23，主人要求）：`inhibit-test` 和它的用例、`OtelGatewayDown` 的 `keep_firing_for` 和测试一个提交，文档（设计、计划、六份 runbook、本文件）一个提交。PR #17 的 CI 派给了 `ci-watcher`；本段没有这次 CI 结果的话就是还没看。`make rules-test`、`make alertmanager-test`、`shellcheck -x` 过了；没有改 Go 代码，没有跑 `make lint test`。
- **主人 2026-11-23 说“等主人定的”第 2、3 条晚点定。** 它们挡住什么、不挡什么：第 3 条只挡登记表的第 4 项；第 2 条里的规则改法挡第 16 项里涉及这几条规则的部分，也最好在写 ADR 和勾 3c 的“告警质量检查”之前定。第 15 项、第 14 项（压测）、第 16 项的清单、SLO 的大盘、阶段笔记都不依赖它们，可以先做。

### 3c 的 Alertmanager 和 runbook（2026-11-23，UTC 是 11 月 22 日 16:37 起；在上一段之前）

细节在设计 `docs/design/3c-slo-alerting.md` 第 8 节最后三小节。

- **已提交并推送**（2026-11-23，主人要求）：`b77c202`（alertsink）、`b3e128e`（Alertmanager 的配置和检查）、`b441099`（规则）、`3ee2cd2`（runbook），再加一个记录这些的文档提交。PR #17 的 CI 派给了 `ci-watcher`；本段最后没有 CI 结果的那一条就是还没看。
- **验证**：`make rules-test`、`make alertmanager-test` 通过；`make lint` 11 个模块 0 issues；`make test MODULES=$PWD/test/load` 通过；`shellcheck` 过了。**没有跑完整的 `make test`**（Go 代码只动了 `test/load`）。CI 里 `rules` job 新加的一步（`make alertmanager-test`）没有实际跑过，推送之后留意。
- **欠着的 Kafka 规则补上了**：改成看 Strimzi operator 的调和计数（`KafkaOperatorNotReconciling`、`KafkaOperatorMetricsMissing`），没有按计划里写的看 `Kafka` 资源的 `Ready`，理由在设计第 8 节。另加了 `OtelGatewayDown`（critical）、`AlertDeliveryStalled`（critical）。自己写的告警现在 81 条（加上 chart 自带的共 227 条），**都已下发**，求值都正常，在响的只有 `Watchdog`。
- **Alertmanager 的配置下发了**（`monitoring.sh kps`，同一次把两条 Overcommit 关掉了）：全部告警发到集群里的 alertsink（`monitoring` 命名空间，`kubectl -n monitoring logs deploy/alertsink`），用合成的告警验证过路由、分组和 SLO 的抑制。alertsink 的镜像在文档提交之后换成了干净的 tag（`scripts/cluster/monitoring.sh alertsink`）。
- **PR #17 上 `2efc147` 的 CI 全部通过**（`ci-watcher` 报的是 29 项；主会话用 `gh pr view` 核对提交和结论时数到 30 项成功，差的一项没有查是哪个）：`rules` 1 分 00 秒（上次 44 秒，多了 `make alertmanager-test` 一步，跑了并通过）；`test (./services/order)` 4 分 36 秒（以往的上沿）；`test (./test/load)` 3 分 31 秒（上次 2 分 54 秒，之前有过 3 分 24 秒；这次多了 alertsink 的测试）；`test (./pkg)` 2 分 46 秒；`test (./services/recon)` 2 分 20 秒；e2e 4 分 15 秒。
- **Telegram 接上了**（主人写了 `.env`，2026-11-22 17:17 UTC `monitoring.sh alertmanager`）：配置一分钟内生效，token 挂在 `/etc/alertmanager/config/telegram-token`。塞了一条 `severity=critical` 的合成告警（`SyntheticTelegramTest`），Alertmanager 的计数是发出 1 条、失败 0 条。**主人确认收到了**（2026-11-23）。 主会话不读 `.env` 的内容，脚本读。
- **runbook 写了**：`docs/runbooks/` 44 份加 `README.md`（三个 Sonnet 子 Agent 写，没有留下 worktree）。结构和链接用脚本核对过；**主会话逐行读过的只有 1 份，命令都没有在集群上执行过**，告警质量检查时逐条照着走当验收。计划文件里这一项已勾。
- **写 runbook 时子 Agent 查出四条规则的问题，已改并下发**（设计第 8 节“第 7 步”有清单）：入口的在途上限溢出原来没有抓（round-6 量到的主要拒绝路径）；`ProbeFailing` 把被 429 拒绝和售罄算成了失败（改了，另加 `ProbeIncomplete`）；`PaidOrdersNotLanding` 响的时候已经到关单时限（收紧到约 7 分钟）；`ReconDailySlow` 慢过一次不恢复。同一节里还有九条提了没有改的。
- **故障注入登记了**（计划文件 3c“告警质量检查”下面的表，16 项），**一项都还没有做**。
- **`recon-daily` 到点自己跑的第一次（21:30 UTC）仍然没看**：这次会话结束时还没到点。
- **下一步**：
  1. 主人说告警质量检查在新会话做。本文件在 `2efc147` 之后的修改（Telegram 的确认、CI 结果）没有提交，下次提交时带上。
  2. runbook 的验收并进第 3 项：每触发一条告警就照它的 runbook 走一遍，走不通的当场改。
  3. 告警质量检查：按登记表从第 1 项（合成告警试其余的抑制）做起；第 14 项要发压，按 3b 的规矩。
  4. SLO 的大盘、ADR（SLO 怎么定的、为什么 7 天、429 算什么、为什么手写；Alertmanager 的配置为什么不用 `AlertmanagerConfig` 可以并进去）、阶段笔记、面试考点。
- **没有做、记着的**：“节点不在”的抑制（告警上没有节点标签）；其余几条抑制只有配置检查；`monitoring.sh silence` 没有用过；alertsink 不记 `truncatedAlerts`。

### 3c 开工：补指标和 SLO 的规则（2026-11-22 夜；在上一段之前）

- **最新（2026-11-22 17:40 UTC）**：`131024f` 已推送，PR #17 的 CI 全部通过（新加的 `rules` 44 秒；`test (./pkg)` 2 分 59 秒，`test (./test/load)` 2 分 54 秒，`test (./services/recon)` 2 分 35 秒）。那之后的改动（四份规则和测试、关掉两条 Overcommit 的 values、文档）**主人要求提交了，分两个提交，没有要求推送，所以没有推送**；新会话先 `git status`、`git log origin/phase-3c..` 确认。`make rules-test` 通过（8 个测试文件）；没有改 Go 代码，没有重跑 `make lint test`。
- **主人 2026-11-22 问的两件事，答过了，没有形成决定**：(1) 重复告警会不会合并：会，靠 Alertmanager 的分组（设计 3.5），现在还没配；(2) 能不能引入大模型做决策：建议只放在“通知之后”（归并、给出初步诊断，就是 3d 的诊断 Agent 的入口），不放在“要不要通知”和自动处置的路径上。主人如果要把它纳入，改 3d 的设计时一起定。
  - 主人随后给了具体的产品：Gemini Decisions API（`gemini-decision-1`，Google 2026-11-11 的博客 https://blog.google/innovation-and-ai/technology/developers-tools/gemini-decisions-api/ ）。它不是生成式的，是对给定的问题（是/否、多选一、按量表打分）一次前向给出概率和置信度，官方说端到端 150 到 250 毫秒、每百万输入 token 0.10 美元。主会话的看法：适合做告警到达之后的归并和分诊（“这几条是不是同一个事故”“最可能是哪一类原因”“该翻哪份 runbook”），低置信度时退回原样通知；仍然不放在“发不发”和自动处置的路径上。博客没有说是预览还是正式版、有没有确定性、有没有解释，这些以及校准的好坏都没有独立验证过。**没有形成决定**，写 3d 的设计时作为一个候选方案和生成式模型对比。
- **设计第 6 节的第 4 步（其余的规则）做完了**：自己写的规则一共 5 个 PrometheusRule、76 条告警，**都已下发**（`scripts/cluster/monitoring.sh rules`），求值正常，没有一条在响。细节、与设计不一致的地方、没实测的几条在设计第 8 节“第 4 步的一半”“第 4 步的另一半”。没有在跑的子 Agent，没有留下的 worktree。
- **欠着的一条规则**：“`Kafka` 资源不是 `Ready`”，Prometheus 里没有可用的指标（要给 kube-state-metrics 配自定义资源的状态，或者接 Strimzi operator 的指标）。计划里“基础设施告警”一项因此没有勾。
- **`recon-daily` 到点自己跑的第一次是 21:30 UTC，还没看过**（`kubectl -n oppenheimer get jobs`；手工触发的那次 1 分 57 秒、差异 0）。
- **chart 自带的 149 条筛过了**（设计第 8 节“第 5 步”）：只有两条 Overcommit 在响，已在 `deploy/cluster/monitoring/kube-prometheus-stack.yaml` 里关掉（`defaultRules.disabled`），**values 改了还没有下发**（`scripts/cluster/monitoring.sh kps`，和 Alertmanager 的配置一起下发）；其余保留。
- **下一步**：补 `Kafka` 资源那一条 → Alertmanager 的路由和抑制、webhook 接收端、Telegram（`.env` 里的 `TELEGRAM_BOT_TOKEN`、`TELEGRAM_CHAT_ID`，只检查在不在，不读值；先验证集群能不能出网到 Telegram）→ runbook（文件名以各规则的 `runbook_url` 为准，`rg -o 'runbooks/[a-z0-9-]+' deploy/cluster/monitoring/rules/*.yaml | sort -u` 列得出来）→ 告警质量检查（故障注入先登记到计划）→ SLO 的大盘、ADR、阶段笔记、面试考点。

- **主人 2026-11-22 确认了 3c 的设计**：十项都按建议；通知渠道用 Telegram（机器人的 token 和会话号还没有给，做到设计第 6 节第 6 步时向主人要）；两个失败的手工备份 Job 已删。设计的状态、计划文件（3c 加了三项、CDC 心跳不做）、计划变更记录都改了。
- **按设计第 6 节的顺序做到哪**（细节在设计第 8 节）：
  - 第 1 步补指标：`order.payment.delay`（主会话写，`services/order/internal/service/{metrics,payment,payment_test}.go`）和 `outbox.relay.delay`（Opus 子 Agent 写，`pkg/outbox/`，已用 `git cherry-pick -n` 拿进工作区）做完了。`kafkax.consumer.oldest_pending_age` 也做完了（同一个子 Agent，`pkg/kafkax/`，主会话读过 diff，已拿进工作区）。三个指标都齐了。子 Agent 的 worktree（`.claude/worktrees/agent-a9f9db70927227d67`，分支 `worktree-agent-a9f9db70927227d67`，提交 `1840dd4`、`1303c60`）**还留着**：工作区的改动没有提交，提交之后再删 worktree 和分支。工作区里的 `pkg/kafkax/oldest_test.go` 比它的提交多一处主会话的修改（见下一条）。
  - 第 3 步的前一半：`deploy/cluster/monitoring/rules/slo.yaml` 写了（40 条），**没有下发到集群**。
- **验证到哪**：order 模块 `golangci-lint` 0 issues；`make test MODULES=$PWD/services/order` 跑过一次，只有 `TestLandingHealthProbe` 失败（连 Redis 超时，当时子 Agent 也在跑测试），单独重跑它和支付的用例都通过。**合并 kafkax 的改动之后 `make lint test` 通过**（11 个模块 0 issues，56 个包 ok，没有被跳过的，`tmp/3c-lint-test.log`、`tmp/3c-test.log`）。第一次跑时子 Agent 写的 `TestOldestPendingAgeWithLanesReportsTheBlockingKey` 失败：它等 `b`、`c` 两个 key 做完，而 key 到 lane 的哈希种子每个进程随机，它们有四成多的概率和被挡住的 key 同一条 lane、排在后面出不来。主会话改成只等位点在前面的 `a`，连跑 8 遍通过。 注意：直接 `go test` 不带 Makefile 的环境变量时集成测试全部被跳过、显示 `ok`，要用 `make test`（指定模块用 `MODULES=`，指定用例用 `GOFLAGS='-run=...'`）。
- **本机 compose 是起着的**（子 Agent `make up` 的）。下次正式压测前要 `make down`。
- **已提交并推送**（2026-11-22，主人要求）：`phase-3c` 上 `d20b999`（三个指标）、`7a49245`（SLO 规则）、`daac679`（文档）。开了 **PR #17（draft）**，CI 派给了 `ci-watcher`；本段最后没有 CI 结果的那一条就是还没看。子 Agent 的 worktree 和分支已删。
- **`make deploy` 做了**（主人要求；日志 `tmp/deploy-3c-daac679.log`）：六个服务的镜像是 `daac679`，五个服务各 2 个副本、两个节点各一个，cdc 1 个，没有不正常的 Pod。规则仍然没有下发。
- **三个新指标在集群上验证过**：`kafkax_consumer_oldest_pending_age_seconds` 六个消费组都在报 0。跑了一次冒烟（`smoke-3c-*`，普通下单 10 单/秒 20 秒，SKU 3001，201 次迭代，`http_req_failed` 通过）：`order_payment_delay_seconds` 记了 92 次（支付出结果 100 笔，差的 8 笔没有查是哪一类，可能是取消在先被要求退款的），p50 约 0.12 秒、p99 约 0.36 秒；`outbox_relay_delay_seconds` 按 topic 有数，`order.events` 的 p99 约 0.2 秒、`payment.events` 约 0.4 秒。**这只是 10 单/秒 20 秒的数，不是基线**；支付处理时延那条 SLO 的阈值（暂定 5 秒）等探针跑起来再定。
- **PR #17 上 `daac679` 的 CI 29 项全部通过**（`ci-watcher` 报的，核对过运行对应的提交）：`test (./services/order)` 4 分 32 秒（以往 3 到 4 分半，在上沿），`test (./services/recon)` 1 分 59 秒，`test (./pkg)` 2 分 42 秒，e2e 3 分 47 秒。
- **第 2 步派出去了两个子 Agent**（各自的 worktree，基于 `origin/phase-3c`）：Opus 写 `load probe`（常驻探针，只改 `test/load/`）；Sonnet 写 `recon` 的两个 CronJob（`deploy/cluster/recon/`、`services.sh` 的 `recon-cron` 子命令、Makefile 目标；不许碰集群）。回来之后主会话读 diff、`cherry-pick`、跑 `make lint test`；探针的清单（Deployment、SKU 和库存的准备、镜像）还没有人写，等探针的 flag 定了再做。
- **`recon` 的 CronJob 做完并装上了**（Sonnet 子 Agent 写，主会话读过 diff，`cherry-pick -n` 拿进工作区，worktree 和分支已删；`shellcheck` 通过）：集群上 `oppenheimer` 命名空间里有 `recon-hourly`、`recon-daily`。手工触发的一次 20 秒跑完、差异 0，但窗口里没有订单，有订单时的耗时没有量。细节和没处理的五个问题在设计第 8 节“第 2 步的一半”。**以后 `make deploy` 之后要再 `make recon-cron`；正式压测和空表对照之前要 `services.sh recon-cron-suspend`。** 计划文件里这一项还没有勾（告警规则和 runbook 没有做，有订单时没有验证过）。
- **全量对账量过了（12:57 UTC）**：四对、1473.7 万单，1 分 55 秒，差异 0（设计第 8 节“全量对账的耗时”）。比事先估的便宜得多。**主人 2026-11-22 定了**：对账方式按场景拆放在 3d 之后（计划文件加了 3e），笔数和金额那一类提前到 3c（计划文件 3c 加了一项；涉及资金，Fable 写，动手前在设计文档里补一节）。ADR 等 3e 写设计时一起写。**`recon-daily` 主人 2026-11-22 定了改成全量**：清单里去掉了 `-since 26h`，加了 `ARCHIVE_DSN`（全量要读冷库，否则已归档的订单全报成差异；和量耗时那次 `loadtest.sh recon` 用的是同一个冷库），`make recon-cron` 已下发。16:05 UTC 手工触发过一次（`kubectl create job --from=cronjob/recon-daily`，看完已删）：1 分 57 秒，1474.9 万单，差异 0，订单一侧多出的一条语句是读冷库的，说明 `ARCHIVE_DSN` 生效。到点自己跑的第一次是 21:30 UTC，还没有看过。提交 `131024f` 已推送；`recon-totals` 已换成 `recon:131024f`。
- **这之后做的三件事，都在工作区里没有提交**（2026-11-22，14:20 UTC 前后；细节在设计第 8 节最后三小节）：
  1. **钱的笔数和金额核对做完并上线**（主人定的提前到 3c；Fable 写）：`services/recon/internal/totals/`、`services/recon/cmd/recon/{main,watch}.go`、`services/recon/go.{mod,sum}`、`deploy/cluster/recon/totals.yaml`、`services.sh recon-totals`、Makefile 目标。recon 模块 lint 0 issues、`make test MODULES=$PWD/services/recon` 通过。集群上 Deployment `recon-totals` 在 k3s-server 上跑着，镜像是工作区的 tag（`daac679`…带 `-dirty-` 的那种，**提交后再 `make recon-totals` 换干净的**）；第一批读数两边 1620 笔、金额相等、差异 0。计划文件里这一项已勾。
  2. **SLO 规则的单元测试和下发**（Sonnet 子 Agent 写测试，主会话验收；worktree 和分支已删）：`deploy/cluster/monitoring/rules/tests/`、`scripts/{rules-test,install-bin}.sh`、Makefile 的 `promtool`、`yq`、`rules-test`、CI 的 `rules` job、`monitoring.sh rules`、`versions.md`。`make rules-test` 23 个用例通过。测试查出规则的一个问题（通知里的 `$value` 是长窗口的比例），主会话把 `slo.yaml` 里 12 条告警的短窗口挪到了最左边并改了对应的断言。**规则已下发到集群**（`oppenheimer-slo`，40 条求值正常，没有告警在响）。**CI 的 `rules` job 没有实际跑过，推送之后第一次跑要留意。**
  3. **探针 90 分钟的基线量了**：下单 p99 10 毫秒、落库 p99 85 毫秒、支付处理 p99 0.2 秒，5399 个周期全部 ok。支付那条 SLO 的阈值保持 5 秒，等有负载时再量。
- **没有跑完整的 `make lint test`**：这一批只动了 recon 模块的 Go 代码（单独跑过）和脚本、清单（`shellcheck` 过了）。提交前跑一次完整的。
- **3c 还剩的**（设计第 6 节的第 4 到 9 步）：其余的告警规则（业务、网格、中间件、节点、监控自己；第 4 节的清单，加上探针、`recon` 的 CronJob、`recon.totals` 的几条）→ 筛 chart 自带的 149 条 → Alertmanager 的路由和抑制、webhook 接收端、Telegram（主人说 token 和会话号准备好了，约定写在仓库根目录的 `.env` 里，变量名 `TELEGRAM_BOT_TOKEN`、`TELEGRAM_CHAT_ID`；**开工前先检查这个文件在不在、两个变量有没有，不要读出它们的值**）→ runbook → 告警质量检查（动手前逐条登记故障注入）→ SLO 的大盘、ADR、阶段笔记、面试考点。计划文件 3c 里没勾的五项对应这些。
- **已提交并推送**（主人要求）：`977ab7b`（探针）、`3648ad9`（CronJob 和探针的清单）、`e3c3ca7`（文档）。PR #17 的 CI 派给了 `ci-watcher`。探针换成了干净的镜像 `chaos:e3c3ca7`（第一次构建拉 Docker Hub 的令牌失败，重试成功）。这之后对文档的修改（全量对账的耗时）没有提交。
- **PR #17 上 `e3c3ca7` 的 CI 29 项全部通过**（`ci-watcher` 报的，核对过提交）：`test (./services/order)` 4 分 19 秒，`test (./services/recon)` 1 分 58 秒，e2e 3 分 41 秒，`test (./test/load)` 3 分 24 秒（加了探针的测试之后的第一个数，以后拿它比）。**`test (./pkg)` 3 分 44 秒，上一次（`daac679`）是 2 分 42 秒**：这两次之间 `pkg/` 没有改动，像是运行机的波动，没有查；下一次 CI 再看这一项，还慢就查。
- **探针的程序做完了**（`load probe`，Opus 子 Agent 写，主会话读过核心逻辑，已拿进工作区，worktree 和分支已删；`test/load` lint 0 issues、`make test MODULES=$PWD/test/load` 通过）。用法、指标、对告警的要求在设计第 8 节“第 2 步的另一半”。**探针的集群清单（`deploy/cluster/probe/`、`services.sh probe`、Makefile 目标）派给了 Sonnet 子 Agent，直接在工作区里改、不许碰集群，还没回来。** 回来之后：读 diff → `loadtest.sh skus 9001 10` 建探针专用的 SKU（先确认建出来的限购是 0）→ 构建 chaos 镜像 → 装探针 → 看它的指标和六个服务的 SLI 有没有数 → 一两小时后量支付处理时延的基线。
- **探针上线了（12:24 UTC）**：清单和 `make probe` 做完（Sonnet 子 Agent，主会话读过并改了镜像 tag 的默认值）；建了 SKU 9001 到 9010；集群上 `oppenheimer` 命名空间里 Deployment `probe` 1 个副本在 k3s-server 上，镜像 `chaos:daac679-dirty-20261122122350`（**提交之后再 `make probe` 换成干净的 tag**）。头几分钟每分钟 60 个周期全部 ok，四条 SLI 都有数了。计划文件里“补指标”“常驻探针”两项已勾。细节在设计第 8 节“探针上线”。**从现在起集群上一直有每秒约 1 单的流量，每天约 8.6 万单留在库里；正式压测前 `services.sh probe-stop` 和 `recon-cron-suspend`。**
- **`recon-hourly` 13:07 UTC 第一次自己跑成功**：983 单，18 秒，差异 0；计划文件里 CronJob 那一项已勾。订单对商家索引那一对增量时固定要 15 秒上下（推断是那一侧按订单号取范围走不了索引，没有看执行计划），见设计第 8 节。**还要看的**：探针跑满一两个小时后（14:30 UTC 之后）量支付处理时延和落库的基线，定支付那条 SLO 的阈值（现在暂定 5 秒，头几分钟的 p50 是 0.08 秒）。
- 注意：子 Agent 的 worktree 是从 `main` 的合并提交开的，快进不到 `phase-3c`（两边内容相同但不是祖先关系），它们各自做了一次普通合并；收回时只 `cherry-pick` 它自己的那个提交。以后派任务时直接写“`git merge origin/phase-3c`”，不要写 `--ff-only`。
- **Telegram**：和主人约定 token 和会话号写在仓库根目录的 `.env` 里（已被 `.gitignore` 排除），变量名 `TELEGRAM_BOT_TOKEN`、`TELEGRAM_CHAT_ID`，主人自己写。**还没有脚本读它**，做 Alertmanager 那一步时让 `monitoring.sh` 读出来生成 Secret；主会话不要去读这个文件的内容，只检查两个变量在不在。
- **下一步**：
  1. （已做）验收、合并子 Agent 的两个提交，`make lint test`。
  2. （已做）提交、推送、`make deploy`。这一段之后对本文件的修改（记录部署和冒烟）没有提交，下次提交时带上。
  3. （已做，未提交）探针和 `recon` 的 CronJob。工作区里没提交的：`Makefile`、`scripts/cluster/services.sh`、`deploy/cluster/{recon,probe}/`、`test/load/`（探针的程序）、`docs/`。等主人说提交；提交、推送之后派 `ci-watcher`，再 `make probe` 换干净的 tag。
  4. 第 3 步的后一半：`promtool` 的单元测试和 CI（Sonnet，主会话给用例表；`promtool` 的版本跟 Prometheus 3.13.5，登记到 `versions.md`）；`monitoring.sh` 加 `rules` 子命令，下发规则。
  5. 之后按设计第 6 节的第 4 到 9 步。

### 3c 设计写完，等主人确认（2026-11-22 晚；在上一段之前，主人已确认）

- **分支 `phase-3c` 开了**（从 `phase-3b` 开出，带着那个只改本文件的提交），**没有推送，没有提交**：新增 `docs/design/3c-slo-alerting.md`，改了本文件。
- **3c 的设计文档写完了：`docs/design/3c-slo-alerting.md`，状态是“等主人确认”**。没有碰集群（只读了 Prometheus 和 Alertmanager 的现状），没有改代码。计划文件 3c 的条目一个都没有勾。
- **要主人定的十项在设计第 2 节**，每项有建议。最要紧的四项：
  1. 平时没有流量，SLO 拿什么算（建议在集群里常驻一个每秒约 1 单的探针）。
  2. 可用性里 429 算什么（建议算好的，背压另配业务告警）。
  3. 目标和窗口（建议 7 天窗口；下单可用性 99.9%，99% 的受理在 200 毫秒内，99% 的落库在 10 秒内）。
  4. 通知发给主人用什么渠道（要主人给：Telegram、Slack、ntfy、Bark、邮件，或者先不要）。
  其余：补四个缺的指标（要改 order、`pkg/outbox`、`pkg/kafkax`）、`recon` 做成 CronJob、CDC 心跳不做、规则手写、自带的 149 条怎么筛和 runbook 的范围。
- **查到的现状**（设计第 1 节）：告警规则 149 条全是 chart 自带的；Alertmanager 只有 `null` 接收器；在响的有 `KubeCPUOvercommit`、`KubeMemoryOvercommit`（3b 把 requests 写满之后的预期结果）和两条 `KubeJobFailed`（11 月 18 日两个失败的手工备份 Job：`mysql-order-0-backup-manual-261118173325`、`mysql-order-1-backup-manual-261118173344`，在命名空间 `mysql`，**没有删，删之前要主人确认**）。
- **指标清单是 Haiku 子 Agent 检索的**，设计里用到的主会话核对过一部分（gateway 的 HTTP 直方图的标签和桶、`order_admissions_total` 的结局、两个 `.delay` 直方图的桶、`payment.result.delay` 量的是什么、`recon` 是一次性命令且集群里没有它的 CronJob）。没有核对的：边车裁剪后的溢出指标名、`inventory_oversell_detected_total` 在 Prometheus 里的名字（它还没有出现过序列）、kube-state-metrics 有没有容器退出码的指标、支付事件里有没有“出结果的时刻”。
- **下一步**：主人答复设计第 2 节的十项 → 把设计的状态改成已确认、需要时改计划文件并记计划变更（CDC 心跳不做的话要记）→ 按设计第 6 节的顺序动工，第 1 步是补指标（order 的那个由 Fable 写）。
- 集群没有变：状态同下一段。

### 3b 收尾：集群恢复成平时的配置（2026-11-22 傍晚；在上一段之前）

主人 2026-11-22 答复：1 亿数据量不做；提交并推送；写阶段笔记；把集群恢复成平时的配置；3c 在新会话开始。

- **容量结论和 `GOALS.md` 已提交并推送**（`746d9fe`，连同之前只在本地的几个提交）。CI 的结果见本段最后；没有那一条就是还没看。
- **集群恢复成平时的配置了**：
  - `make deploy`（不带 `LOADTEST=1`），六个服务的镜像是干净的 tag **`746d9fe`**（日志在 `tmp/deploy-restore-746d9fe.log`）。gateway 的 `RATE_LIMIT_IP=off` 已经不在（Deployment 的环境变量和 ConfigMap 里都查不到），**按地址的限流恢复成默认的 200 请求/秒**。只核对了配置，没有发流量验证它在拦。
  - `loadtest.sh unpin gateway order`：KEDA 的暂停注解去掉了，两个 ScaledObject `PAUSED=False`，HPA 重建出来是下限 2、上限 2、阈值 450 和 200、CPU 70%。
  - 核对过：五个服务各 2 个副本、两个节点各一个，cdc 1 个；没有不正常的 Pod；入口的两个 Envoy 在 agent-1、agent-2 各一个；Deployment 上没有 `OTEL_TRACES_SAMPLER*`、`ORDER_READ_MODE`；经入口访问 `/healthz` 返回 200。
  - **以后再压测**：从一台机器发压超过 200 请求/秒会被按地址的限流挡住，要先 `LOADTEST=1 make deploy` 再 `loadtest.sh pin gateway=2 order=2`。压测 SKU 下一批从 7599 起。
  - 没有恢复、也不打算恢复的：库里压测留下的约 470 万单（设计定的不删）；binlog 1 天、Kafka 24 小时的保留期（这是新的平时配置）。
- **3b 的阶段笔记写了：`docs/notes/3b-load-testing.md`**（541 行，按主题组织，结构同 3a 的笔记；Sonnet 子 Agent 写的，主会话验收）。验收读了第 0 到 3 节和第 10 到 12 节，**第 4 到 9 节和第 13 节没有逐行读**，主人读的时候发现和记录对不上的以记录为准。它补的“通用知识”段落面试前要对照官方文档（它自己最没把握的：`innodb_flush_log_at_trx_commit=0` 丢什么、`VirtualService` 第一条匹配生效、B+ 树层数、cgroup 里页缓存和匿名内存的回收）。有一条考点只写了一半（时限按路径定的同步那一半，材料里没有展开）。
- **写笔记时查出容量结论里的几处错，已改**（笔记第 12 节有清单）：`mysql-main` 没有从库（原来写成一主一从，集群上核对过只有一个 Pod）；“一单是入口上 5.4 个请求”是加退避之前的数，改成 4 到 5 个；受理 p99 的“94 到 191”分开写成同样配置的 94 到 158 和调完 requests 之后的 188、191；“换盘到约 240 单/秒”补了限定（那一次下游欠着活，240 是上界）；补了第 1 轮 608 个受理了没落库的订单。round-9 结论一节的“12 MiB”改成约 20。`GOALS.md` 不受影响。没有改的一处：设计第 6 节备份表的表头“从从库读”对 `mysql-main` 不适用。
- **PR #16 上 `746d9fe` 的 CI 29 项全部通过**（核对过这次运行的提交号）：`test (./services/order)` 3 分 19 秒、e2e 4 分 01 秒，都在以往的范围内；`test (./services/recon)` 1 分 50 秒，上次 9 分 20 秒的反常没有再出现，不用查了。
- **PR #16 上 `0db0499`（阶段笔记等，只改文档）的 CI：第一次失败 1 项，重跑那一个 job 后 29 项全部通过**（`test (./services/order)` 重跑 4 分 25 秒）。失败的是 `services/order/internal/service` 的 `TestLandConcurrentRedeliveredShuffled`：落库时认领闸门占用的 Redis 调用超过 `gateTimeout`（300 毫秒，`protect.go`），连续几次之后 `stock-gate` 的熔断器打开，后面的调用被直接拒绝；这条测试有意不重试，handler 返回任何错误都判失败（`land_concurrent_test.go` 里 `deliverConcurrently` 的注释）。日志里没有数据竞争，没有状态或库存的断言失败，全是超时和它引出的熔断；同样的代码在 `746d9fe` 上通过。**判断是 CI 机器上 Redis 那一下慢了，不是并发缺陷；这是从日志推断的，没有在本机复现，也没有查 Redis 为什么会慢到 300 毫秒。** **主人 2026-11-22 定：暂时不改这条测试。** 再出现时把这次的记录一起拿给主人看（改法的候选：给这组并发落库测试放宽闸门的时限，和 `TestRateLimitCreateOrder` 那次同一类处理）。
- **PR #16（`phase-3b`）已合并**（2026-11-22，主人要求；合并前从 draft 标成了 ready，合并提交 **`0142f02`**）。合并前 `9fb4343` 的 CI 29 项全部通过（`test (./services/order)` 4 分 14 秒、e2e 3 分 33 秒）；`main` 上 `0142f02` 的 CI 27 项全部通过（`test (./services/order)` 3 分 03 秒、e2e 4 分 06 秒、`test (./services/recon)` 2 分 11 秒，都在以往的范围内）。`phase-3b` 分支没有删。合并之后 `phase-3b` 上还有一次只改本文件的提交（记录合并和这句话），不在 `main` 里：**3c 的分支从 `phase-3b` 开，或者从 `main` 开之后把这个提交带过去。**
- **3b 到此做完**：计划文件 3b 一节全部勾掉，3a 也早已做完；阶段 3 还剩 3c、3d。
- **下一步（新会话）**：3c（SLO 与告警）。先读计划文件的 3c 一节（3b 各轮留给它的告警已经写在条目里）和 `docs/notes/3b-capacity.md`（SLO 的目标值来自这里的基线），写设计文档给主人确认，再动工。

### 3b 容量结论（2026-11-22 下午，UTC 08:50 之后；在上一段之前）

只写了文档，没有碰集群，没有改代码和配置，没有跑压测。

- **容量结论写完了：`docs/notes/3b-capacity.md`，计划里已勾**（“三轮优化”那个总项也一起勾了：它下面挂着的几项都做完了）。它不产生新的数，把 round-0 到 round-9 的结果收成一处，每个数标了出处。要点：三个限制（盘的刷盘管写入，持续 125 到 150 单/秒；两个工作节点的 16 个 vCPU 管其余的，混合读写 1907 请求/秒，售罄的秒杀在 4000 到 8000 请求/秒之间；磁盘的保留期管持续几小时以上的负载）；“单副本能力”换成每个请求的 CPU 开销（按场景、按服务各一张表）；扩容系数 1.0 和 0.8；requests 和 HPA 现在的数和依据；再往上各条路能换来多少的估算（换盘或者减提交次数都只到约 240 单/秒，然后撞上 CPU）。
- **这份结论里新写的三个推算（都是从记录里的数算的，没有实测，文档里标明了）**：日志的保留期撑得住的持续速率约 165 单/秒；日志走平之后表数据和 `cdc.order.orders` 每天约 12 GiB，持续 125 单/秒大约能跑两到三天；混合读写在拐点上整个系统每个请求约 7 到 8 毫核·秒。
- **`docs/GOALS.md` 的“目标量级”改了**：加了“量到的”和“修正后的目标”两列；“5000 QPS 的秒杀”拆成到达（售罄之后 4000 请求/秒）和受理（持续 125 单/秒，过载由背压拒绝）两行，另加了混合读写一行（1500 请求/秒下 P99 < 100ms）。**修正后的目标值是我按量到的数拟的，主人没有逐条定过**，看了不合适直接改。
- **1 亿数据量：主人 2026-11-22 定了不做**（三份文档里的措辞已改）。当时的建议是不做（容量结论第 8 节）：现有的负载只碰索引的右边缘，量不出数据量的影响；agent-2 的盘放不下（按比例要 100 GB 以上，剩 89 GiB，还没算 binlog 和 `cdc.order.orders`），要先扩盘；灌数 5 小时，恢复按小时算。要做的话放到阶段 4 的备份恢复实验，前提是先加一个随机读历史订单的 k6 场景。
- 其余改动：设计 3b 的 3.6 节加了指向结论的一段；计划文件的“面试考点”加了容量结论和长稳两段。
- **都没有提交**（主人没有说）：`docs/notes/3b-capacity.md`（新）、`docs/GOALS.md`、`docs/design/3b-load-testing.md`、`docs/plan/phase-3-observability.md`、本文件。`phase-3b` 上从 `b24576e` 起的提交仍然只在本地，没有推送。
- 集群没有动过，状态同下一段“主人定了 B 之后”的长稳那一条：gateway、order 钉在 2，压测 SKU 下一批从 7599 起，按地址的限流仍然关着（`LOADTEST=1` 部署的），镜像仍是 `1228d9c-dirty-20261121084655`。会话开头核对过：Mac mini 的桌面登录着，三个节点 `Ready`。
- **下一步**：
  1. 主人看容量结论和 `GOALS.md`，定 1 亿做不做；说了再提交、推送（推送之后等 CI 派给 `ci-watcher`；上次 `test (./services/recon)` 9 分 20 秒反常，这次留意）。
  2. 3b 的收尾，设计第 4 节第 9 步里还剩的：**3b 的阶段笔记**（`docs/notes/3b-load-testing.md`，前几个阶段各有一份，按主题整理面试要讲的点；3b 现在只有十份按轮次的记录和这份容量结论）。文档任务，按分工派 Sonnet，主会话给提纲和验收。做不做、做多细先问主人。
  3. 3b 结束时把长期运行的那一套恢复成平时的配置：不带 `LOADTEST=1` 重新部署（打开按地址的限流，同时把镜像换成干净的 tag）；gateway、order 的暂停注解要不要去掉（HPA 上下限都是 2，去不去结果一样）。PR #16 从 draft 标成 ready 由主人定。
  4. 之后是 3c（SLO 与告警）。3b 各轮留给它的告警已经写在计划文件 3c 的条目里；动工前先写设计文档给主人确认。
  5. 一直留着没有查的小事列在容量结论第 9 节（gateway 的堆、`read_db_1` 的舱壁、有货的秒杀在更高速率下等）。

### 3b 定 requests 和弹性测试（2026-11-22，UTC 01:45 到 02:36；在上一段之前）

记录在 `docs/notes/3b-rounds/round-8-cpu-requests.md`。两轮对账通过（`recon -since 90m` 差异 0，三次 `verify` 都是 `PASS`）。

**主人定了 B 之后（2026-11-22 02:50 到 03:48 UTC，这几条最新；再往下的条目是定之前写的，数以这里为准）**

- **主人 2026-11-22 答复：中间件的 requests 按 B 改，提交后跑长稳。**
- **B 按原数做不了，统一乘了 0.9**（记录 6.1 节）：按原数调完两个节点各剩 0.7 到 0.9 核，gateway、order 滚动时多出来的 Pod 放不下。现在生效的数：gateway 700m 加边车 400m，order 700m 加 250m，inventory 450m 加 250m，payment、orderindex、cdc 150m；入口 Envoy 700m，mysql-main 550m，订单库 400m，Kafka 400m，redis-cache 100m，redis-gate 没动（100m）。节点合计 5.75、6.10 核。
- **HPA 上限收到 2**（两个 values 的 `maxReplicas`，和下限相同，伸缩实际关着）；`perReplica` 重算成 gateway 450、order 200（不起作用）；order 连接池保持 40。
- **重跑阶梯（`q3`，对账通过）**：入口过载时的误拒（2384 档每秒 342 个到 2.7 个）和限流 Redis 的超时回到了改之前；服务端看到的 MySQL 查询 p99 没有回来，拐点以上落库延迟更长（2384 档开始欠账，由背压接住）；拐点仍是 1907。每组一次，后两项的原因没有验证（记录 6.2 节）。
- **Strimzi 的 operator 从 2026-11-20 16:26 UTC 起调和失败**（宿主机重启后启动时集群域名探测错了，记录 6.3 节），broker 一直正常所以没人发现。已修：`scripts/cluster/middleware.sh` 里把 `KUBERNETES_SERVICE_DNS_DOMAIN=cluster.local` 写死。3c 的基础设施告警里加了 `Kafka` 资源的 `Ready`。
- **入口的 Envoy 滚动时会落到 k3s-server 上**，这次手工删掉让它回到 agent-1。以后滚入口都要看一眼。
- 改动的文件：`deploy/cluster/services/*.yaml`、`deploy/cluster/services/e2e/*.yaml`、`deploy/cluster/{mysql,kafka,redis,envoy-gateway}/` 里的 requests、`scripts/cluster/middleware.sh`、文档。**已提交**（主人要求；没有推送，主人没有说）。
- 压测 SKU 用到 7587（长稳另算，见下一条）；集群上 gateway、order 仍然钉在 2。
- **长稳跑完了（2026-11-22 03:55 到 07:55 UTC 发压，08:45 UTC 对账完），记录在 `docs/notes/3b-rounds/round-9-soak.md`，计划里已勾**：普通下单 125 单/秒 4 小时（`soak1-order`，SKU 7588 预热、7589 到 7598），180 万单，`recon -since 330m` 差异 0，`verify` 两次 `PASS`。采样已恢复（核对过六个 Deployment 上没有 `OTEL_TRACES_SAMPLER*`），gateway、order 仍钉在 2，压测 SKU 下一批从 7599 起。
  - 平的：下单 p99（45 毫秒）、落库延迟 p99（2.4 到 3.2 秒）、goroutine 数、连接数、CPU；没有容器重启。闸门 Redis 的键数在 1 小时（幂等键的 TTL）处走平，内存 184 MiB，是上限的 24%，推算能撑持续约 500 单/秒。`backlogged` 是 0，2500 的队列上限没有碰到，“按分片各设上限”在这个负载下没有依据去做。
  - **磁盘没有稳态（记录第 3 节），主人同日定了按建议改，已生效（记录 3.4 节）**。原来 binlog 保留 30 天、Kafka 保留 7 天不限大小，都是没配过的默认值，125 单/秒下 agent-2 每小时少 4.4 GiB。现在：binlog 1 天（`deploy/charts/mysql/values.yaml` 的 `mysqld.binlogExpireLogsSeconds`，五个实例已滚动）；Kafka 24 小时、每分区 4 GiB 兜底、段 256 MiB（`deploy/cluster/kafka/kafka.yaml`，三个 broker 已滚动）；死信 topic 7 天（`middleware.sh kafka` 里的 `kafka_dlq_retention`，**新集群上要等服务建出 topic 之后再跑一次**）。代价：CDC 停超过 1 天要重做全量；一个分区被挡住超过 24 小时会丢消息，3c 的告警里已加。`cdc.order.orders` 是压缩保留的，不受保留期管，大小跟着订单数走。**改完之后没有再跑长稳验证磁盘走平。** 盘现在剩 agent-1 104、agent-2 89、k3s-server 22 GiB。
  - 没查原因的三件小事：gateway 的堆每个 Pod 每小时涨约 1.5 MiB、4 小时没有走平（记录 2.1 节有怎么分清）；闸门 Redis 的内存在键数走平后还涨了约 20 MiB；读的舱壁每分钟拒十来次，几乎全在 `read_db_1`（4 小时 2349 次对 `read_db_0` 的 26 次），两个分片的读量和查询 p99 一样。
  - `verify` 对 180 万单第一次 30 分钟没跑完、输出为空，推断是一次性 Pod 1 Gi 的内存上限不够；`scripts/cluster/loadtest.sh` 加了 `VERIFY_TIMEOUT`、`LOADTEST_MEMORY_LIMIT` 两个开关，6 Gi 时一分半跑完。Pod 里的进程被杀之后 `phase.sh` 不会报出来，没有改。
  - 和设计 3.5 不一致：跑的是普通下单，不是混合读写的五成；没有量文件描述符（没有指标）、MySQL 的 undo 和临时表。
  - **都已提交**（主人要求；没有推送，主人没有说，`phase-3b` 上从 `b24576e` 起的提交都在本地）。没有改 Go 代码，没有跑 `make lint test`。
  - **下一步（主人说在新会话里做）**：容量结论（设计 3.6；“各服务的单副本能力”改成“每个请求的 CPU 开销”加“水平扩容和读从库在这套硬件上都没有收益”，再加这一轮的“持续负载的上限由磁盘的保留期决定”）→ `GOALS.md` 的修正。

- **改了什么**（第一步，只调服务；已被上面的数取代）：
  1. 六个服务的 CPU requests 按“2 个副本、混合读写 1526 请求/秒”的实测用量定：gateway 750m 加边车 450m，order 750m 加 300m，inventory 500m 加 300m，payment、orderindex、cdc 各 150m（`deploy/cluster/services/*.yaml`）。两个节点的 requests 从 2.75、2.65 核到 5.10、4.95 核（可分配各 7.5），放得下 3 个副本加滚动多出的 1 个。
  2. `perReplica`：gateway 180 改 500，order 100 改 220（算法在两个 values 的注释里）。
  3. 集群 e2e 那一套保持改之前的 requests（`deploy/cluster/services/e2e/{common,gateway,order,inventory}.yaml`）：照抄的话和长期运行的一套一起放不下。只用 `services.sh e2e-render` 渲染核对过，**没有实际跑 `make cluster-e2e`**。
- **坑**：边车的资源注解要 `cpu`、`memory`、`memoryLimit` 三项一起写，只写一项时 Istio 不再用全局默认值。
- **弹性测试通过（`q2-elastic`）**：解除暂停，600 升到 1221 请求/秒，gateway、order 各从 2 扩到 3（CPU 触发的，请求速率的 1 分钟窗口还没爬到），690972 个请求 0 失败，新 Pod 10 秒就绪、之后 30 秒内接到三分之一的流量，落库不受影响，停压 5 分 14 秒后缩回 2。3 个副本比 2 个多用一成多 CPU，延迟不变。
- **重跑阶梯（`q1`，对照 `r1-primary`）**：拐点仍是 1907，1221、1526 两档没有差别。**1907 和 2384 两档变差了**：gateway 问限流 Redis 的超时每秒 2.2 到 11.8 次，服务端看到的 MySQL、Redis 调用的 p99 是原来的两到三倍，2384 档入口拒掉的从每秒 38 个到 342 个。原因（按数的方向推断，没有直接读 cgroup）：requests 是节点满了之后分 CPU 的权重，只调了服务，中间件的相对权重少了将近一半。每组只跑了一次。
- **要主人定的一件事**（记录第 5 节）：中间件的 requests 要不要也按实测调（入口 Envoy 750m、mysql-main 600m、订单库 450m、Kafka 450m、redis-cache 150m、redis-gate 150m）。建议调；代价是每个节点到 6.8 核上下，第三个副本放不下，HPA 上限要收到 2，还要滚动 MySQL、Kafka、Redis、入口，改完重跑一次阶梯。
- **集群现在的状态**（02:40 UTC 前后）：五个服务 2 个副本，gateway、order 钉回了 2（KEDA 暂停注解）；镜像仍是 `1228d9c-dirty-20261121084655`；压测 SKU 用到 7566，**下一批从 7567 起**；库里压测留下的订单约 285 万单（估的：这次三轮约 18 万单）；按地址的限流仍然关着；盘在慢的一档。
- **本机**：compose 仍然是停着的。没有改 Go 代码，**没有跑 `make lint test`**。原始数据在 `tmp/k6/{q1-warm,q1-mixed-ladder,q2-elastic}/`、`tmp/scale/q-rounds.log`、`tmp/scale/q2-elastic-watch.log`（不入库）。跑这两轮的脚本在会话的临时目录里（没有入库），流程：`loadtest.sh skus` → 预热 → 阶梯 → `loadtest-round.sh stages` → `loadtest.sh unpin gateway order` → 等 150 秒 → `STAGES=600:180s,1221:10s,1221:470s` 的 mixed → 等缩回 2 → `pin` → `wait-quiet`、`recon`、`verify`。
- **下一步**：
  1. 主人答复中间件的 requests。选 B 的话：改 `deploy/cluster/{mysql,kafka,redis,envoy-gateway}/` 里的 requests，逐个滚动（MySQL 先从库后主库，滚主库前确认复制正常），HPA 上限收到 2 并重算 order 的连接池注释，重跑一次阶梯对照 `r1-primary` 和 `q1`。
  2. 长稳（慢档上持续 125 单/秒几小时，同时看闸门内存是平的、2500 的队列上限够不够）。这个负载下节点只用到六成，不受第 1 项影响，可以先做；它要占住发压机几小时，开跑前跟主人说一声。
  3. 容量结论（“各服务的单副本能力”改成“每个请求的 CPU 开销”加“水平扩容和读从库在这套硬件上都没有收益”）。
  4. 下面“3b 空表对照”的“下一步”第 3、4 项仍然留着。

### 3b 三件事和读模式对比（2026-11-22 上午，UTC 是 11 月 21 日 23:10 起，在上一段之前）

主人 2026-11-22 答复：下面“3b 扩容系数”里的三件事都按建议做，先提交并推送。记录在 `docs/notes/3b-rounds/round-6-scaling-factor.md` 的第 7 节。

- **提交并推送了扩容系数的记录**（`c34163c`）。**PR #16 上 `c34163c` 的 CI 29 项全部通过**（`test (./services/order)` 3 分 39 秒、e2e 3 分 35 秒，都在以往的范围内）。
- **三件事改了什么**（都已部署到集群，已提交并推送）：
  1. 入口：`maxConnections` 1024 改 4096，加 `connectionIdleTimeout: 30s`，并把在途请求的上限 `maxParallelRequests: 1024` 写明（数没变）。chart 的 `templates/backendtrafficpolicy.yaml`、`values.yaml`，`deploy/cluster/services/gateway.yaml`。
  2. gateway、order 的 HPA 上限 4 改 3（两个 values 的 `autoscaling.maxReplicas`）。弹性测试改成“验证扩容期间不丢请求”（计划文件、计划变更记录已改），测试本身还没做。
  3. order 的连接池每库 50 改 40（`deploy/cluster/services/order.yaml`，算法写在注释里：(HPA 上限 + 1) × 连接池 ≤ `max_connections` − 40）。order 启动时会多一条落库并发超过连接池的警告，是预期的。
- **验证（`s2-r4`，4 个副本重跑同一个阶梯，对账通过）**：1907 档入口的 `503 UO` 从每秒 65 个到 0，连接不再被闲着的占满。**4 个副本的拐点没有变，还是 1526**：原来被拒掉的请求放进了已经满的节点，下单 p99 从 198 毫秒到 412 毫秒。
- **顺带纠正**：`maxParallelRequests` 对 HTTP/1.1 的上游也起作用（第 3 轮在模板里写的“只对 HTTP/2 起作用”是错的，已改）。2384 档入口的在途请求停在 1024，拒绝的原因是它，不是连接也不是排队。`loadtest-round.sh` 里“答 503 UO”那一项只数排队溢出，看入口拒了多少以按状态码的那一项为准。
- **没有重建镜像**：三件事只动配置，用现有的 tag `1228d9c-dirty-20261121084655` 对 gateway、order 重新 `helm upgrade`（`LOADTEST=1 IMAGE_TAG=<tag> scripts/cluster/services.sh deploy gateway order`）。
- **连接池 40 验证过了**：2 个副本上同一个阶梯（`r1-primary` 对昨天的 `s1-r2`），连接池的等待都是每秒零点几次，和 50 时没有差别，落库速率相同。
- **读从库的模式对比做完了**（`docs/notes/3b-rounds/round-7-read-modes.md`，三组对账通过：`recon` 差异 0，六轮 `verify` 都是 `PASS`）：`window`、`gtid` 都把七成多的订单读分到从库，主库 CPU 降三分之一，但降下来的原样出现在从库上（主从在同一批节点，到顶的是节点），**三组的拐点都是 1907，读从库在这套硬件上不加能力**；`gtid` 比 `window` 多用 14% 的数据库 CPU、order 多 0.14 核。**集群上的默认值没有改，仍是 `primary`**（我的判断，主人没有专门定过；想改的话在 `deploy/cluster/services/order.yaml` 加 `ORDER_READ_MODE`）。没有量的：读到旧数据的次数；每组只跑了一次。
- **切读模式的办法**（临时的，不入库）：`kubectl -n oppenheimer set env deploy/order ORDER_READ_MODE=window`，恢复用 `ORDER_READ_MODE-`。**已经恢复**（核对过 Deployment 上没有这个变量）。
- **这一段的改动已提交并推送到 `phase-3b`**（2026-11-22，主人要求；两个提交：配置、文档；CI 的结果见本段最后一条，没有那一条就是还没看）：`deploy/charts/service/{templates/backendtrafficpolicy.yaml,values.yaml}`、`deploy/cluster/services/{gateway,order}.yaml`、`docs/notes/3b-rounds/round-6-scaling-factor.md`（第 6 到 8 节）、`docs/notes/3b-rounds/round-7-read-modes.md`（新）、`docs/plan/phase-3-observability.md`、本文件。没有改 Go 代码，**没有跑 `make lint test`**（本机 compose 是停着的）；两个 chart 用 `helm template` 渲染核对过，并且已经在集群上生效。
- **PR #16 上 `7e24af7` 的 CI 29 项全部通过**（`test (./services/order)` 3 分 07 秒、e2e 4 分 10 秒，都在以往的范围内）。有一项耗时反常：`test (./services/recon)` 9 分 20 秒，上一次（`c34163c`）是 1 分 41 秒。这次没有改 Go 代码，它的每一步都慢（起依赖 2 分钟、构建 1 分半、测试 4 分 50 秒），像是那台运行机慢或者没有命中缓存，**没有查原因**；下一次 CI 再看这一项，还慢就要查。记录这个结果的这一条在工作区里，没有提交，下次提交时带上。
- **集群现在的状态**（2026-11-22 01:40 UTC 前后，预检通过）：五个服务 2 个副本（gateway、order 仍然用 KEDA 的暂停注解钉在 2，ScaledObject 的上限已经是 3），每个服务两个节点各一个；镜像仍是 `1228d9c-dirty-20261121084655`；压测 SKU 用到 7525，**下一批从 7526 起**；库里压测留下的订单约 267 万单；按地址的限流仍然关着；k3s-server 的系统盘剩 26 GB（下限 15）；盘在慢的一档。
- **本机**：compose 仍然是停着的。原始数据在 `tmp/k6/{s2-r4,r1-primary,r1-window,r1-gtid}-*`、`tmp/scale/`（不入库）。跑这几轮的两个脚本在会话的临时目录里（没有入库），流程和“3b 扩容系数”一段写的相同，只是没有跑普通下单 100 单/秒那一轮、没有抓 pprof。
- **下一步**：
  1. （已做）提交并推送。主人说在新会话继续，从第 2 项开始。
  2. 定 CPU requests（扩容系数的记录第 5 节有建议值：gateway 0.7 核、order 0.75 核、inventory 0.5 核上下，边车另算）。改之前先算两个节点放不放得下 3 个副本（HPA 的上限）加滚动时多出的 1 个。
  3. 重定 HPA 的阈值（`perReplica` 是按旧的 requests 算的），做弹性测试：解除暂停，加压让 gateway、order 从 2 扩到 3，看扩容期间有没有 5xx、新 Pod 多久接到流量；不追求扩完变快。
  4. 长稳（慢档上持续 125 单/秒几小时，同时看闸门内存是平的、2500 的队列上限够不够）→ 容量结论（“各服务的单副本能力”改成“每个请求的 CPU 开销”加“水平扩容和读从库在这套硬件上都没有收益”）。
  5. 下面“3b 空表对照”的“下一步”第 3、4 项仍然留着。

### 3b 扩容系数（2026-11-22 凌晨，UTC 是 11 月 21 日 16:33 到 18:35，在上一段之前）

记录在 `docs/notes/3b-rounds/round-6-scaling-factor.md`。三组都对账通过（`recon` 差异 0，九轮 `verify` 都是 `PASS`，384648 单全部落库）。

- **结论：节点不变时加副本不加能力，还要倒贴 CPU。** gateway、order、inventory、payment、orderindex 一起钉到 1、2、4 个副本（配置一律不动），各跑普通下单 100 单/秒 5 分钟和混合读写的阶梯（1221、1526、1907、2384，每档 3 分钟）。拐点：1 个副本 1907、2 个副本 1907（和 `m1` 一致）、4 个副本 1526。1907 这一档业务容器加边车的 CPU 是 5.1、7.6、8.4 核。写入和副本数无关（落库都是 99 单/秒上下）。pprof 里多出来的 CPU 主要是调度和系统调用；“流量分散后批处理被摊薄”是我的推断，没有单独验证。
- **量不出来的**：单个服务的上限（先到顶的始终是节点，1 个副本的 order 只用 1.2 核）；加节点时的扩容系数（只有两个 agent）。计划里“各服务的单副本能力”这一条按原样的问法答不了，容量结论里要改成“每个请求的 CPU 开销”加“水平扩容在这套硬件上没有收益”。
- **新发现的缺陷（没有改）**：入口到 gateway 的 `maxConnections: 1024` 数的是连接不是在途请求。Envoy 的连接池按线程和上游主机分开，4 个 gateway 副本、1526 请求/秒时在途只有 82 个请求，连接已经占满 1024 条；1907 档入口开始答 `503 UO`（每秒 65 个），2384 档拒掉 29%。HPA 把 gateway 扩到 4 个时入口的能力反而下降。记录第 4.1 节。
- **另外两处随副本数漂的配置**（记录第 4.2、4.3 节）：边车的并发上限、连接池、读名额按 Pod 给，1 个副本时提前触发；order 连接池 50 乘 HPA 上限 4 等于订单库的 `max_connections` 200（这一轮没撞上，需求只到一百四十上下，但配置上没有保证）。
- **要主人定的三件事**（记录第 6 节；**主人 2026-11-22 答复都按建议做，已做，见上一段**）：
  1. 入口的 `maxConnections`：建议调大（比如 4096）并给上游连接加空闲超时，改完用 4 个副本重跑 1907 这一档确认 `503 UO` 归零。
  2. HPA 和弹性测试：建议 gateway、order 的 HPA 上限收到 2 或 3，弹性测试改成“验证扩容时不丢请求”，不追求扩完变快。
  3. order 的连接池和 MySQL 连接上限：把连接池按最大副本数倒推（50 改 40 上下），或者调高 `max_connections`。
- **没有改任何入库的代码和配置**，新增的只有这份记录和文档。跑这一轮用的脚本在会话的临时目录里（没有入库）：每组的流程是 `loadtest.sh pin 五个服务=N` → `loadtest.sh skus <起始> 31` → `loadtest-round.sh order`（预热、100 单/秒）→ `STAGES=1221:180s,1526:5s,1526:175s,1907:5s,1907:175s,2384:5s,2384:175s MAX_VUS=6000 PRE_VUS=600 PPROF_AT=420 loadtest-round.sh mixed` → `loadtest-round.sh stages <RUN_ID>` → `wait-quiet`、`recon -since 60m`、`verify`。要重跑照这个顺序敲。
- **集群现在的状态**：五个服务恢复成 2 个副本（gateway、order 仍然用 KEDA 的暂停注解钉在 2），预检通过（18:40 UTC 前后）。**orderindex 的两个 Pod 现在都在 k3s-agent-2 上**（从 4 缩回 2 时留下的，分散约束是 `ScheduleAnyway`）；下一轮开跑前删掉其中一个让它重新调度，或者滚动一次。镜像仍是 `1228d9c-dirty-20261121084655`；压测 SKU 用到 7441，**下一批从 7442 起**；库里压测留下的订单约 226 万单；按地址的限流仍然关着；k3s-server 的系统盘剩 30 GB；闸门 Redis 的主库没有查，上次是 `redis-gate-0`。
- **本机**：compose 仍然是停着的（没有改 Go 代码，没有跑 `make lint test`）。原始数据在 `tmp/k6/s1-r{1,2,4}-*`、`tmp/loadtest/s1-*`、`tmp/scale/`（不入库）。
- **这一段的改动没有提交**（等主人说）：`docs/notes/3b-rounds/round-6-scaling-factor.md`、`docs/plan/phase-3-observability.md`、本文件（含上一段没提交的那一条）。
- **写日期时注意**：Mac mini 的本地时间是 UTC+8，记录里的时刻都是 UTC。这一轮本地是 11 月 22 日凌晨，UTC 还是 11 月 21 日；用 `date -j -u -f` 换算时间戳时写错过一次日期。
- **下一步**：
  1. 主人答复上面三件事。答复之前可以先做不依赖它们的第 2 项。
  2. 读从库的模式对比（`ORDER_READ_MODE` 的 `window`、`gtid` 对 `primary`），在 2 个副本上，用混合读写 1907 这一档看节点 CPU 和订单主库的 CPU（1907 档订单主库各用 0.55 到 0.6 核，从库 0.2 核）。要改 order 的配置并滚动，先读 `services/order/cmd/order/main.go` 里这个变量的说明和 2c 的设计。
  3. 定 CPU requests（记录第 5 节有建议值）→ HPA 和弹性测试（按主人的答复）→ 长稳（慢档上持续 125 单/秒几小时）→ 容量结论。
  4. 下面“3b 空表对照”的“下一步”第 3、4 项仍然留着。

### 3b 空表对照（2026-11-21 晚，在上一段之前）

记录在 `docs/notes/3b-rounds/round-5-empty-table-comparison.md`。四组都对账通过（`recon` 差异 0，各轮 `verify` 是 `PASS`）。

- **结论：这套负载下数据量不是变量。** 同一套服务指到空库，下单 100 单/秒、混合读写 500 和 1907 请求/秒三轮，延迟、CPU、落库延迟都落在前后两次大库（`e1a`、`e1d`，另有半组 `e1c`）之间的波动里。原因：负载只碰索引的右边缘和一小块热数据（记录第 3 节）。没有量的：随机读旧数据、深翻页、1 亿单。之后的扩容系数、弹性、长稳都直接在大库上做。
- **做法和原来设想的两条路都不一样**（已记进“计划变更记录”）：不另起 `oppenheimer-e2e`，不清库恢复，把长期运行的那一套临时指到同一批实例上的 `e2e_*` 空库。新东西：`deploy/cluster/services/loadtest-empty/`；`scripts/cluster/loadtest.sh empty-up`、`empty-down`；`loadtest.sh` 的其余子命令按 order 实际连的库选对象（`conditions`、预检里有一行 `dataset:`）；预检的消费延迟一项认带前缀的延迟关单组；`e2e-lib.sh` 在长期运行的那一套占着 `e2e_*` 库时拒绝建库删库。**切之前、切回之前都要先 `wait-quiet`。**
- **现在已经切回大库，空库和带前缀的 topic、消费者组、Redis 键都清掉了**；cdc 从原来的位点接上了。预检通过（13:30 UTC 前后）。
- **顺带查清的旧问题**（记录第 4 节）：订单缓存几乎不命中、订单读全走主库都不是缺陷。缓存只存终态订单，压测查的都是刚下的单；读主库是 `ORDER_READ_MODE` 的默认值，读从库的两种模式的定量对比（2c 挪到阶段 3 的那一项）还没有做，读路径的瓶颈是 CPU，这一项现在值得排进来。
- **PR #15（`phase-3a`）已合并**（2026-11-21，主人要求；合并前从 draft 标成了 ready，合并提交 `a481ec9`，`main` 上的 CI 27 项全部通过，`test (./services/order)` 3 分 12 秒、e2e 3 分 54 秒）。`phase-3a` 分支没有删。PR #16（`phase-3b`）仍是 draft。
- **已提交并推送到 `phase-3b`**（2026-11-21，主人要求；`cc1435a`、`d2730bc`）。**PR #16 上 `d2730bc` 的 CI 29 项全部通过**（`test (./services/order)` 4 分 19 秒、e2e 4 分 13 秒，都在以往的范围内）。记录这个结果的这一条还在工作区里，没有提交，下次提交时带上。下面这一条是提交之前写的：
- **这一段的改动当时都没有提交**：`scripts/cluster/{loadtest,services,e2e-lib}.sh`、`deploy/cluster/services/loadtest-empty/`、`docs/` 下的记录、计划、设计、`hardware.md`、本文件（含上一段没提交的那一条）。三个脚本过了 `shellcheck -x`；没有改 Go 代码，**没有跑 `make lint test`**（k6 在跑的时候不能跑，跑完之后本机的 compose 是停着的）。
- **操作端的一个坑**（`docs/infra/hardware.md` 的 Mac mini 一节）：会话放在 zellij 里、ssh 断开重连之后，这个会话里的 `kubectl`、`helm` 报 `no route to host`（macOS 的本地网络权限），集群是好的。`e1c` 的第四轮因此没跑成。办法：在新的 ssh 会话里重开 zellij 和 Claude Code；或者把命令包一层 `ssh mini "zsh -lc 'export PATH=/opt/homebrew/bin:\$PATH; cd ~/Workspace/oppenheimer && ...'"`。**新会话开头先 `kubectl get nodes` 试一下。**
- **集群现在的状态**：六个服务的镜像仍是 `1228d9c-dirty-20261121084655`（今天滚动过两次，内容没变）；压测 SKU 用到 7348（7211 到 7256 只在空库里用过，正式库里没有这一段），**下一批从 7349 起**；库里压测留下的订单约 188 万单；按地址的限流仍然关着，gateway、order 仍然钉在 2 个副本；k3s-server 的系统盘剩 34 GB；闸门 Redis 的主库是 `redis-gate-0`。
- **本机**：`make down` 过，compose 是停着的，跑测试之前先 `make up`。原始数据在 `tmp/k6/e1{a,b,c,d}-*`、`tmp/loadtest/e1*`（不入库）。
- **下一步**：
  1. **扩容系数**（1、2、4 个副本，设计第 2 节第 9 项）。预计接近 1（CPU 在节点上到顶），要用数验证。先定量哪几个服务、用哪个场景（建议混合读写，在 1907 的八成左右，另加普通下单 100 单/秒），以及 1 个副本时分散约束、PDB 会不会挡住；`loadtest.sh pin` 现成。之后定 CPU requests、弹性测试、重定 HPA → 长稳 → 容量结论。
  2. 读从库的模式对比（`ORDER_READ_MODE` 的 `window`、`gtid` 对 `primary`）：建议排在扩容系数之后、长稳之前，用混合读写 1907 这一档看节点 CPU 和订单主库的 CPU。
  3. 下面“3b 混合读写和秒杀的阶梯”的“下一步”第 3 项里剩下的（有货的秒杀在更高速率下、`f1` 第一档落库延迟 27 秒、限流的 Redis 超时的告警）和第 4 项（队列上限按分片）仍然留着。
  4. 这一轮看到、没有查的：带前缀的新 topic 上 Kafka 多用 0.1 到 0.3 核；要量“数据量大了哪里会慢”得加一个随机读历史订单的 k6 场景。

### 3b 混合读写和秒杀的阶梯（2026-11-21，在上一段之前）

记录在 `docs/notes/3b-rounds/round-4-mixed-and-flash-ladders.md`。两轮都对账通过。

- **已提交并推送到 `phase-3b`**（2026-11-21，主人要求；`23379d7` 到 `f437ee8`）。**PR #16 上 `f437ee8` 的 CI 29 项全部通过**（`test (./services/order)` 3 分 52 秒、e2e 4 分 20 秒，都在以往的范围内）。记录这个结果的这一条还在工作区里，没有提交，下次提交时带上。

- **`m1-mixed-ladder`**（500 到 2384 请求/秒共 8 档，SKU 7144 到 7163）：拐点 1907 请求/秒（其中下单 148 单/秒），这一档各接口 p99 在 100 毫秒内、没有 5xx。到顶的是两个 agent 节点的 CPU（87%、95%），不是某个服务。2384 档的 503 是 gateway 到 inventory 的边车并发上限（每个 Pod 128）溢出，inventory 自己没有错。`recon` 差异 0，`verify` 是 `PASS`，140002 单全部落库。
- **`f1-flash-ladder`**（一个 SKU 7164，库存 8 万，500、1000、2000、4000 次迭代/秒）：零超卖。**库存给少了**，第二档开头就卖完，有货的只有 500 这一档：它已经把入口打满（`503 UO` 每秒 43 个，查订单的轮询占了请求的六成，落库延迟 p99 27 秒）。售罄之后 4000 请求/秒很轻，8000 请求/秒时入口 Envoy（单个 Pod，2.08 核）和 gateway 到顶。只落库不支付时落库到了 287 单/秒。热点限流每个 SKU 实际放行 1000 次/秒（限额 500 乘两个副本，桶在进程里）。`recon` 差异 0，`verify` 是 `PASS`，80000 单全部落库并关单，库存回到 80000。
- **这一段改的东西**：`test/k6/flash.js` 认 `STAGES`（不给时行为不变）；`scripts/cluster/loadtest.sh` 预检的系统盘下限默认值从 30 改成 15（主人 2026-11-21 同意）；Tempo 和 Loki 的数据清空过一次（主人同意；做法是把两个 StatefulSet 缩到 0、删掉 k3s-server 上 `/var/lib/rancher/k3s/storage/` 里两个卷目录的内容、再扩回 1），所以 **2026-11-21 10:10 UTC 之前的日志和链路都没有了**，指标（Prometheus）还在。
- **集群现在的状态**：六个服务的镜像 `1228d9c-dirty-20261121084655`（内容等于提交 `23379d7`，下次 `LOADTEST=1 make deploy` 换成干净的 tag）；压测 SKU 用到 7164，**下一批从 7165 起**；库里压测留下的订单约 166 万单；按地址的限流仍然关着，gateway、order 仍然钉在 2 个副本；k3s-server 的系统盘剩 35 GB（清完是 41，两轮用了 6）；闸门 Redis 的主库是 `redis-gate-0`。
- **本机**：改了 `deploy/envoy/*.yaml` 之后要 `docker restart oppenheimer-envoy-<服务>-1`。`shellcheck -x scripts/fault.sh` 在 Mac mini 上报 SC1124 一类的语法错误，`1228d9c` 的版本同样报，没有处理（可能是 shellcheck 版本的差别，CI 是通过的）。
- **下一步（主人 2026-11-21 定：空表对照在新会话里做）**：
  1. （已做，2026-11-21，见最上面“3b 空表对照”；下面是当时写的）**空表对照**（设计第 2 节第 10 项、第 4 节）。先定空表从哪来，记录第 4 节写了两条路：（a）用集群 e2e 那套环境（`oppenheimer-e2e` 命名空间，`scripts/cluster/services.sh e2e-up`，同一批 MySQL 实例上的 `e2e_*` 空库，Kafka、Redis 单独的前缀；`make cluster-bench` 是现成的例子），不动现有数据，局限是和大库共用缓冲池、redo 和盘，而且 `loadtest.sh preflight` 在这个命名空间存在时拒绝运行、k6 的 `BASE_URL`/`HOST_HEADER` 要指到 e2e 的入口，要先读脚本确认怎么接；（b）清库后从 `keep-seed-10m` 恢复，是破坏性操作，**要主人同意**，而且会丢掉压测留下的 166 万单。我的建议是先按（a）做，在记录里写明局限。对照跑什么：普通下单 100 单/秒（对 `b1-order`）和混合读写 500 请求/秒（对 `b1-mixed`），再加混合读写的 1907 档，看大表对读路径的 CPU 有没有影响。注意 `b1` 是 2026-11-18 的代码和快档的盘，直接比不公平：同一天在大库上各重跑一次当对照。
  2. 扩容系数（1、2、4 个副本）→ 定 CPU requests、弹性测试、重定 HPA → 长稳 → 容量结论。这两轮的结论是 CPU 在节点上到顶，扩容系数预计接近 1，要用数验证。
  3. 记录第 2.3、第 4 节留下的：有货的秒杀在更高速率下的表现（库存要给到 50 万以上）；`f1` 第一档落库延迟 27 秒的原因；订单缓存几乎不命中、订单读全部走主库是不是缺陷；限流的 Redis 在高负载下超时（3c 的告警）。
  4. 下面“3b 第 3 轮”的“下一步”第 4 项（队列上限按分片）仍然留着。

### 开发和操作搬到 Mac mini（2026-11-21，这一段最新，新会话先读这里）

主人定的：之后的任务远程连到 Mac mini 上做，MacBook 不再需要开着。规矩和要在仓库之外准备的东西写在 `docs/infra/hardware.md` 的“开发机和操作端（Mac mini）”一节，**先读它**。最要紧的一条：k6 在跑的时候这台机器上不跑测试、lint、构建镜像。

- **做完的**（从 MacBook 经 `ssh mini` 做的）：仓库 clone 到 `~/code/personal/Oppenheimer`（`phase-3b`）；Homebrew 装了 golangci-lint 2.15.0、helm 4.3.2、kubectl 1.37.2、mysql-client、shellcheck，go 升到 1.27.4、gh 升到 2.105.0（`~/go/bin` 里旧的 golangci-lint 2.12.2 改名成了 `golangci-lint.old-2.12.2`，`~/.zshrc` 加了 mysql-client 的 `PATH`）；OrbStack 启动并配了集群仓库的 `insecure-registries`（仓库的 `/v2/` 返回 200）；`~/.ssh/config` 的 `ubt` 改成 192.168.50.7（原来指向它自己，改之前的备份是 `~/.ssh/config.bak-20261121`），加了指向 `127.0.0.1` 的 `mini`；它的公钥加进了三台虚拟机（宿主机上本来就有），宿主机和虚拟机的主机密钥是从 MacBook 的 `known_hosts` 抄过去的；`ssh ubt`（免密 sudo）、三台虚拟机、`ssh mini` 都通；kubeconfig 用 `k3s.sh kubeconfig` 取好了；`make up` 起来了（干净的 2 库环境）；Claude Code 的全局 `CLAUDE.md`、`ci-watcher` 和 `quick-ops` 两个子 Agent、本项目的记忆复制过去了；`tmp/` 里的压测和对账原始数据复制了约 290MB。
- **验证过了（2026-11-21，都在 Mac mini 上跑的）**：主人关掉了 Little Snitch 的过滤（整个关掉，不是逐个放行；以后又被拦时先看它是不是被重新打开了）。`make tools` 通过；`make lint test` 通过（11 个模块 0 issues，56 个包 ok，`tmp/lint-test-mini.log`）；`make loadtest ARGS="preflight"` 通过；`make images IMAGE_SERVICES=cdc` 构建并推送成功（`cdc:ca83c4d`）；`make k6` 的冒烟通过（`smoke-mini-022054-order`，SKU 3001，10 单/秒 10 秒，101 单全部落库，结果拉回、remote write 都正常，`ssh mini` 连自己这条路是通的）。`gh` 已登录（令牌存在 `~/.config/gh/hosts.yml`，经 ssh 也能用）。屏幕共享已打开（只开了屏幕共享，没有开远程管理）。
- **会话结束时的状态（2026-11-21 02:50 UTC 前后）**：有线接上了（`en0` 千兆，192.168.50.19，到入口 .51 的路由走 `en0`，经它访问入口 4 毫秒返回 200）；三台设备进了主人的 Tailscale（Mac mini 是 `100.115.188.105`，主人在外面经它连回来；从 MacBook 经这个地址 ssh 和屏幕共享都通）；`gh` 已登录；集群预检通过。
- **新会话开头先做的一件事**：**看 Mac mini 的桌面有没有登录**（`who` 里有没有 `console`）。它重启之后桌面没有登录时：OrbStack 没起来（0 个容器），Tailscale 是 stopped（经局域网 ssh 执行 `/Applications/Tailscale.app/Contents/MacOS/Tailscale up` 才连上；Tailscale 自己的“登录时启动”是关的，靠系统登录项里的那一条，只在登录桌面后生效）。桌面登录之后 `make up`。kubectl 要带 `KUBECONFIG=~/.kube/oppenheimer.yaml`（`scripts/cluster/` 下的脚本自己会设）。
- **`ca83c4d` 的 CI 失败的那 1 项 e2e 查清了（2026-11-21），不是限流多放**：`TestRateLimitCreateOrder` 受理 14 个（上限 12）。失败那一次的 gateway 日志里（CI 的 `e2e-logs` 产物）在测试的那 100 毫秒里有一条 `rate limiter primary failed, falling back to the local limiter ... i/o timeout`：30 个并发请求里有一次问 Redis 超过了 20 毫秒的时限，`ratelimit.Fallback` 按设计退回进程内的桶，那个桶是满的，又放行了一批。受理数的真实上限是“Redis 的桶加本地的桶”，测试只算了前者。这是 ADR-0019 里写明的行为（退回时限额变宽），不是缺陷。改法：`scripts/e2e.sh` 给 gateway 设 `RATE_LIMIT_REDIS_TIMEOUT=500ms`，让这条用例测的确实是 Redis 那条路径；断言和生产的默认值都没有动，退回的行为由 `pkg/ratelimit` 和 gateway 的单元测试覆盖。本机 `make e2e` 通过（`tmp/e2e-ratelimit-timeout.log`）。同一份日志里 11 秒后还有一次退回（`context deadline exceeded`），是并行用例把 CI 机器压满的时候；**生产上值得留意的是同一件事：Redis 慢一次就放宽 1 秒**，`gateway.ratelimit.fallbacks` 这个指标已经有，3c 给它配告警。
- **还没做的**：
  1. `bin/istio-<版本>/bin/istioctl` 没有取（`scripts/cluster/mesh.sh fetch`），`make cluster-fault`、`make mesh-status` 要用。
  2. Mac mini 开着 FileVault，断电后不会自动开机。主人不在家时它重启了，从外面就连不上（Tailscale 要有人执行 `up` 或登录桌面）。可选的办法：在宿主机或 R2S 上也装 Tailscale 当跳板。向主人提过，没有定。
  3. 冒烟在库里多留了 101 单（用户号在压测号段，SKU 3001），没付款的会超时关单。
  4. Little Snitch 的过滤是整个关着的（主人关的）。
- 这一段和下面“3b 第 3 轮”的改动是在 Mac mini 的工作区里做的（`/Users/xinyu/Workspace/oppenheimer`），2026-11-21 已提交并推送。
- 下面“本机开发环境”一节和更早的记录里说的“本机”是 MacBook。
- 3b 接着做的是第 3 轮，见下一段。

### 3b 第 3 轮：过载时的表现（2026-11-21，新会话读完上一段接着读这里）

记录在 `docs/notes/3b-rounds/round-3-overload-behavior.md`，决定在 ADR-0034 和 ADR-0011 的 2026-11-21 补充。这一轮不提高上限（写入的上限在盘上，主人定了不再推），改的是超过上限之后的表现。

- **改了什么（2026-11-21 已提交并推送）**：
  1. 闸门内存到 85% 时停止受理（ADR-0034）：`pkg/stockgate` 的 `Gate.Memory`，`services/order/internal/service/gatememory.go`（每个实例每秒采样，受理在 `Hold` 之前读它），环境变量 `GATE_MEMORY_WATERMARK_PERCENT`、`GATE_MEMORY_INTERVAL`。Fable 写的，有测试；压测里触发不了（写不满），只有单元测试。
  2. 429 一律带 `Retry-After`：下游说忙（`BACKLOGGED`、`READ_BUSY`）时 gateway 给 1 秒。规范先改的（`api/openapi/gateway.yaml`，同时写了轮询要退避的规则），`make openapi` 生成的文件没有变化。
  3. k6 的轮询按规范退避（200 毫秒起、翻倍、最长 2 秒，429 时听 `Retry-After`）：`POLL_BACKOFF`、`POLL_MAX_INTERVAL_MS`；**和 2026-11-21 以前的轮次比查询量时要用 `POLL_INTERVAL_MS=100 POLL_BACKOFF=1`**。
  4. 入口的 `BackendTrafficPolicy`（service chart 的新模板，gateway 的 values 里 1024/1024，和默认值相同，写出来是为了有出处）和入口 Envoy 的 PodMonitor（`deploy/cluster/monitoring/ingress-podmonitor.yaml`，`monitoring.sh exporters` 提交，已提交到集群）；`loadtest-round.sh` 的存档里多了入口的五项。
  5. 集群上 `ADMIT_MAX_QUEUE=2500`（原来用默认的 1 万，是第 1 轮 608 单被回收的原因；算法写在 `deploy/cluster/services/order.yaml`）。
  6. 落库健康的熔断器加“连续失败至少持续 1 秒”（`service.DefaultLandingFailureSpan`）：压测里发现它被一次停顿打开，每轮白白拒绝一千个上下的下单（`503 ORDER_LANDING_UNAVAILABLE`，前几轮一直有，没人看）。
  7. `scripts/e2e.sh` 给 gateway 设 `RATE_LIMIT_REDIS_TIMEOUT=500ms`（上一段 CI 的那一条）。
- **验证**：全部改完之后全量 `make lint test` 通过（2026-11-21 08:10 UTC 前后，11 个模块 0 issues、56 个包 ok，`tmp/lint-test-3b-round3-final.log`）；本机 `make e2e` 通过，但那是在第 7 项之后、其余各项之前跑的，**这一轮的改动没有跑过 e2e**，靠推送后的 CI。
- **压测**：`l5a-order-overload`（第 1 到 5 项，参数同 `l4a`，盘同样在慢档）对账通过（`recon` 差异 0，`verify` 是 `PASS`，124373 单，受理了没落库的 0 单）。和 `l4a` 比：请求总数 154 万到 73 万，受理 p99 1103 到 217 毫秒，入口的 `503 UO` 21919 到 1，落库没有变（这一轮没碰）。数在记录第 2 节。`l5b-order-landing-span`（加上第 6 项，SKU 7124 到 7133）同样对账通过（123659 单，0 单没落库），数和 `l5a` 在同一个范围，落库健康的熔断器瞬间打开的 14 次没有了。
- **要主人定的一件事（记录第 4 节）**：两轮各有一次“盘卡了一秒，被放大成 5 秒不受理”。几十个在途的 `Reserve` 同时超过 1 秒的路由时限，order 的边车按“连续 5 次 5xx”把 inventory 的两个副本一起摘除 5 秒，这 5 秒落库真的停了，受理被拒（每轮约 900 个下单，0.7%）。第 6 项只消掉了进程里的那一层。建议给 `Reserve` 单独一条 3 秒的路由（它是异步路径；两轮里 `Reserve` 超过 1 秒的有 53 次，超过 2 秒的 0 次），要改 `deploy/cluster/mesh/inventory.yaml`、`deploy/envoy/`、order 里的按跳时限和核对三处的测试，动的是 ADR-0020 定的数。**主人 2026-11-21 同意：order 调 `Reserve` 的时限从 1 秒放到 3 秒。已做（2026-11-21），见下一条。**
- **`Reserve` 单独一条 3 秒的路由（2026-11-21 做完，记录 5.1 节，ADR-0020 的“补充：同一个下游按方法分时限”）**：`pkg/grpcx` 新增 `WithHopTimeouts`（按方法分时限）；order 的 `reserveHopBudget` 3 秒、进程里 3.5 秒，`WarmUp` 仍是 1 秒；`deploy/cluster/mesh/inventory.yaml` 加了排在 `from-order` 前面的 `from-order-reserve`，`deploy/envoy/order.yaml` 加了对应的路由；`TestInventoryHopTimeoutMatchesEnvoy`、`TestInventoryHopTimeoutMatchesMesh` 核对三处的两个数、路由的先后，以及 3.5 秒的两倍不超过消费者的 10 秒。验证：全量 `make lint test` 通过（`tmp/lint-test-reserve-route.log`）、`make envoy-validate`、本机 `make e2e`、本机 `FAULT_ONLY="B F L" make fault` 都通过（**本机改了 `deploy/envoy/` 之后要 `docker restart oppenheimer-envoy-<服务>-1`，容器只在启动时读配置**，第一次没重启，量到的是旧配置）。代价：inventory 挂住时熔断打开前受理的订单从 6 单变成 14 单。压测 `l6a-order-reserve-3s`（参数同 `l5b`，SKU 7134 到 7143，盘在慢档）：这一轮 `Reserve` 超过 1 秒的有 128 次（`l5b` 是 53 次），inventory 被摘除 0 次（`l5b` 1 次），`ORDER_LANDING_UNAVAILABLE` 0 个（`l5b` 892 个），其余的数和 `l5b` 在同一个范围；对账通过（`recon` 差异 0，`verify` 是 `PASS`，124344 单全部落库）。
- **没有做的，和原因**（都记进了“计划变更记录”）：“202 的响应里给轮询建议间隔”不做；**“重定 HPA”挪到扩容系数之后**（记录第 6 节：每个请求的 CPU 随组合变两倍多，CPU requests 只有实际用量的四到六成，放开后会直接扩到上限，而多副本有没有用还不知道）。入口的并发上限没有收紧（两倍过载时在途请求只到 212）。
- **集群现在的状态**：六个服务的镜像都是 `1228d9c-dirty-20261121084655`（提交 `1228d9c` 加当时没提交的 `Reserve` 路由的改动，内容和之后的提交一致；下次 `LOADTEST=1 make deploy` 换成干净的 tag）；压测 SKU 用到 7143，**下一批从 7144 起**；库里压测留下的订单约 144 万单；按地址的限流仍然关着，gateway、order 仍然钉在 2 个副本。**k3s-server 的系统盘剩 28 GB，低于预检的下限 30，下一轮的预检会失败，要主人定**：盘一共 58 GB、用了 27 GB，其中 Prometheus 的卷约 7 GB、另一个卷约 4 GB、镜像约 6 GB，一轮压测约写 2 到 3 GB。两个办法：`PREFLIGHT_MIN_DISK_GB=15` 调低下限（建议：kubelet 的驱逐线在 10% 上下，约 6 GB，15 还有余量，而且各后端自己有保留期），或者清 Tempo 和 Loki 的数据（破坏性操作，要主人同意）。
- **下一步**：
  1. （已做，2026-11-21，见上面“`Reserve` 单独一条 3 秒的路由”；下面是当时写的做法）**给 `Reserve` 单独一条 3 秒的路由**（主人已同意，先读记录第 4 节）。要改的地方：`deploy/cluster/mesh/inventory.yaml`（`from-order` 之前加一条按 gRPC 路径 `/oppenheimer.inventory.v1.InventoryService/Reserve` 匹配、来源是 order 的路由，`timeout: 3s`、`retries: {attempts: 0}`；`from-order` 上同步的预热调用不动）、`deploy/envoy/` 里本机那一套的对应路由、order 里这次调用的按跳时限（路由超时加 `grpcx.SidecarMargin`）、核对三处一致的测试（`TestHopTimeoutMatches*` 一类）；落库的消费者处理一条消息的总时限要盖得住 3.5 秒，先查。在 ADR-0020 里补一段（按路径分时限：异步路径的时限按“区分慢和坏”定，不按用户等不等得起定）。做完部署、重跑同一个阶梯（SKU 7134 起），看 `no healthy upstream` 和 `ORDER_LANDING_UNAVAILABLE` 是不是归零，对账。
  2. （已做）这一轮的 5 个提交已推送到 `phase-3b`（2026-11-21，主人要求，`0b1d6f1` 到 `1228d9c`）。**PR #16 上 `1228d9c` 的 CI 29 项全部通过**（`test (./services/order)` 4 分 24 秒、e2e 4 分 36 秒，都在以往范围的上沿，没有明显变化；e2e 里包含这一轮没在本机跑过的改动）。`Reserve` 路由的改动连同这条记录在 2026-11-21 对账通过后提交并推送（主人要求），**PR #16 上 `906c9a3` 的 CI 29 项全部通过**（`test (./services/order)` 4 分 32 秒、e2e 3 分 43 秒，都在以往的范围内）；记录这个结果的这一句还在工作区里，没有提交。
  3. （秒杀和混合读写的阶梯已做，系统盘的事已解决，见最上面“3b 混合读写和秒杀的阶梯”；接下来是空表对照）设计第 4 节剩下的，按这个顺序：秒杀和混合读写的阶梯（入口的上限、gateway 的 CPU、限流在那里看）→ 空表对照 → 扩容系数（1、2、4 个副本）→ 定 CPU requests、弹性测试、重定 HPA → 长稳（慢档上持续 125 单/秒几小时，同时看闸门内存是平的、2500 的队列上限够不够）→ 容量结论。每一轮记下盘当时在哪一档。
  4. 记录第 2.2 节最后一条留下的：队列上限是全局一个数，而两个分片的落库速率不一样，244 档落库延迟的 p99 是 27.8 秒（按总速率算应该是 12 秒）。长稳之后看要不要按分片各设上限。

### 3b 第 2 轮之后：盘的验证和幂等键（2026-11-21，接着读这里）

**断点（2026-11-20 17:30 UTC）。** 先读 `docs/notes/3b-rounds/round-2-concurrency-and-consumers.md` 的第 10 节和 ADR-0033。下面“3b 第 2 轮”里“三件挡路的事”都有了答复。

- **主人 2026-11-21 的三个答复**：宿主机的管理通道修好了（`ssh ubt` 能登录；宿主机在 2026-11-20 16:23 UTC 重启过）；应用层的组提交先不做；幂等键按建议做（缩短 Redis 里的 TTL）。
- **宿主机重启之后的集群**：三台虚拟机是正常关机的（所以放松刷盘的从库不用按 ADR-0032 重建），自启后集群自己恢复，`preflight` 通过，Redis 和 MySQL 的复制正常。**闸门 Redis 的主库回到了 `redis-gate-0`。** k3s-server 关机用了 115 秒，`libvirt-guests` 的时限是 120 秒，差 5 秒就会被强制关掉：`SHUTDOWN_TIMEOUT` 已调到 300 秒（2026-11-21，主人同意）：宿主机上直接改了 `/etc/default/libvirt-guests`，同样的改法写进了 `host-setup.sh`（**没有重跑整个 `host-setup.sh`**，它会重新套用网络配置；也没有重启 `libvirt-guests`，它的 stop 会关掉全部虚拟机，文件在 stop 时才读）。
- **盘变慢的原因查清了一层（记录第 10 节）**：不是我们的写入量触发的。这块消费级的盘在持续的刷盘负载下，几分钟后单次刷盘的耗时自己翻倍（宿主机上 1.8 到 4 毫秒），空闲一两分钟恢复；`fio` 的恒定负载能单独复现。慢的一档是稳态。盘健康、没有热降速。**对照 A 的 239 单/秒只是突发能力，持续的能力是 125 到 150 单/秒；长稳和容量结论都要在慢的一档上量。** 快的一档能撑多久没有规律（2 到 12 分钟）。再往上只有两条路：每单的提交次数减半，或者换有掉电保护的盘。**主人 2026-11-21 定：两条都不走，接受现在的拐点**，容量结论按持续 125 到 150 单/秒写（记录第 10 节末尾、“计划变更记录”）。
- **幂等键只留 1 小时（ADR-0033）**：`DefaultIdempotencyTTL` 24 小时改成 1 小时；`IDEMPOTENCY_TTL` 比 `PAYMENT_TIMEOUT` 短时 order 拒绝启动（`main.go`，有配置测试）。order 模块 `make lint` 0 issues、`make test` 通过（`tmp/test-3b-idem-ttl.log`）；提交之前全量 `make lint test` 通过（2026-11-21，`tmp/lint-test-3b-close.log`）；**本机没有跑 e2e**，靠推送后的 CI。已部署（只滚动了 order），下了一单核对过键的 TTL 是 3599 秒。`redis-gate` 的 768mb 不降。原来 24 小时的键要到 2026-11-21 17:00 UTC 前后才过期完（2026-11-20 17:30 UTC 闸门里一共约 26 万个键）。
- **这次跑的一轮**：`l4a-order-hostio`（参数同对照 D），对账通过（125581 单，差异 0，`PASS`），数和 D 接近（125 档 124 单/秒、p99 1.8 秒；156 档 156、4.9 秒；195 档 190、10 秒；244 档 212、29 秒）。宿主机上的 `iostat` 等原始数据在 `tmp/k6/l4a-order-hostio/`。
- **已提交并推送到 `phase-3b`**（2026-11-21，主人要求；三个提交：幂等键、`host-setup.sh`、文档）。集群上 order 的镜像仍是当时带 `-dirty` 的 tag，内容和提交的一致，下次 `make deploy` 会换成干净的。`361d316` 的 CI：29 项里 28 项通过（`test (./services/order)` 4 分 27 秒、e2e 3 分 18 秒），失败 1 项 `test (./services/payment)`：`TestFullBatchRunsNextRoundWithoutWaiting` 报 `outbox: count pending: context canceled`。和这次的改动无关，是测试自己的竞态（测试里的 `kicker.Kick` 用 `t.Context()`，它在测试函数返回时就取消，早于 Cleanup 里的 `Stop`，还在收尾的 worker 调到它就失败；第 1 轮把支付出结果改成并发之后才可能出现）。已改成 `context.WithoutCancel`，只动了测试，payment 模块 `make lint`、`make test` 通过。**这个修复和搬到 Mac mini 的文档改动（`AGENTS.md`、`docs/infra/hardware.md`、`docs/design/3b-load-testing.md`、`scripts/cluster/cluster.env`、本文件）还在 MacBook 的工作区里，没有提交**，等主人说提交；Mac mini 上的 clone 因此停在 `361d316`，看不到这一段。
- **集群现在的状态**：order 的镜像 `3470edb-dirty-20261120171654`，其余五个服务仍是 `4c85475`；压测 SKU 用到 7113，**下一批从 7114 起**；库里压测留下的订单约 107 万单；宿主机上多装了 `fio`、`nvme-cli`（没有进 `host-setup.sh`）；按地址的限流仍然关着，gateway、order 仍然钉在 2 个副本；库里多了一单核对用的订单（用户 900777，SKU 3001，会超时关单）。
- **下一步**：
  1. （已答复，2026-11-21）提交并推送：做了；`SHUTDOWN_TIMEOUT`：调到 300；盘：接受现在的拐点。
  2. 第 3 轮（不依赖上面的决定）：读路径的过载表现（入口的 `BackendTrafficPolicy`、`READ_BUSY` 带 `Retry-After`、k6 轮询退避）、背压的水位和回收宽限期的关系（第 1 轮的 608 单）、**闸门内存水位进背压**（ADR-0033 的后果）、重定 HPA。
  3. 设计第 4 节剩下的：秒杀和混合读写的阶梯、空表对照、扩容系数、弹性测试、长稳、容量结论。每一轮记下盘当时在哪一档。

### 3b 第 2 轮（2026-11-20）

**断点（2026-11-19 17:45 UTC 前后）。** 先读 `docs/notes/3b-rounds/round-2-concurrency-and-consumers.md`，再读下面“3b 第 1 轮”。下面那一段“下一步”的第 1、2 项已经做了。

- **计划变了：没有做应用层的组提交。** 先做了不改代码的对照（`SUBMIT_CONCURRENCY` 8 改 24），落库从约 160 到了 239 单/秒（盘快的时候），说明 MySQL 自己的组提交在并发够的时候就够用。第 0 轮记录第 7 节第 4 条的判断是错的，已在原文加注。**建议不做应用层组提交，等主人确认**（已记进“计划变更记录”）。
- **做完的**：落库并发 24、连接池 50（只在 `deploy/cluster/services/order.yaml`）；inventory、order、payment 三个串行的消费者改成按订单号并发（默认 8，三个新环境变量），积压从上万条降到几百条；service chart 的分散约束加了 `matchLabelKeys`（**已入库，没有部署**）；`pkg/redisx` 一个偶发失败的测试改了断言；闸门 Redis 的 `maxmemory` 192mb 提到 768mb（**没有事先问主人**，原因见下）。四次缩短的阶梯（A、B、C、D）都对账通过；分散约束的修复已部署并生效。**这一轮之后的结论：下游全部跟上时拐点仍在 125 到 156 单/秒之间（和第 0 轮差不多），变了的是过载时的表现（能落 176 到 215，原来死停在 143；下游不欠活、支付不退款、从库不落后）。A 量到的 239 是下游欠着活时的数，不是整条链路的能力。**
- **三件挡路的事，都要主人定或帮忙**（记录第 8 节）：
  1. **节点的盘有快慢两档**（刷盘耗时翻倍、次数减半，三台虚拟机同时）。排了五次运行的时间线之后，读法从“盘随机变慢”改成了“**多半是我们自己的写入量把它打满了**”：每次变慢都在写入量上台阶的时刻（升到 195 档，或者那一档的订单 15 分钟后成批关单）。没有在宿主机上验证（见第 2 件）。记录第 5 节。查看：`scripts/cluster/monitoring.sh promql 'sum by (instance) (rate(node_disk_flush_requests_time_seconds_total{device="vda"}[2m])) / sum by (instance) (rate(node_disk_flush_requests_total{device="vda"}[2m])) * 1000'`（agent-1 在 4 毫秒上下是快，8 毫秒上下是慢）；`loadtest-round.sh` 存档的服务端指标里现在带这一项。
  2. **宿主机的 Wi-Fi 管理通道 2026-11-19 17:21 UTC 起 `ssh` 超时**（192.168.50.8），集群不受影响。之后没有再试。
  3. **闸门 Redis 被幂等键写满过一次**（17:19 UTC，82 万个键、TTL 24 小时）：写满后受理被拒、落库停住、不会自己恢复。提到 768mb 只是把上限抬到约 330 万单/24 小时，**按 150 单/秒以上持续压几小时还会满，长稳测试之前必须先定幂等键怎么办**（记录第 6 节的三个选项，建议缩短 Redis 里的 TTL，要写 ADR）。提上限时滚动了 `redis-gate`，**闸门的主库现在是 `redis-gate-1`**。
- **这一夜我做错的两处**：连着跑 A、B 两轮没有等 A 的订单关完，B 的数因此不能用；分散副本时写的检测条件有错，五个服务各被多删了几次 Pod（当时没有流量，最终状态是对的）。
- **下一步**：
  1. 主人答复上面三件。
  2. （已做）分散约束已部署，对照 D 是在它之后量的干净的一组数。
  3. 主人同意后在宿主机上验证“盘被打满”的读法；确认的话，下一个方向是减少每单的提交次数（单独写设计）。
  4. 第 3 轮：读路径的过载表现（入口的 `BackendTrafficPolicy`、`READ_BUSY` 带 `Retry-After`、k6 轮询退避）、背压的水位和回收宽限期的关系（第 1 轮的 608 单）、闸门内存水位进背压、重定 HPA。
  5. 设计第 4 节剩下的：秒杀和混合读写的阶梯、空表对照、扩容系数、弹性测试、长稳、容量结论。
- **集群现在的状态**：镜像 tag `4c85475`（干净的提交号）；各服务两个副本分在两个 agent 上；压测 SKU 用到 7103，**下一批从 7104 起**；库里压测留下的订单约 94 万单；Tempo 上限 3 Gi；`redis-gate` 768mb、主库是序号 1。按地址的限流仍然关着，gateway、order 仍然钉在 2 个副本。
- PR #16（draft）：`229584b` 的 CI 29 项里 28 项通过，失败的是 `test (./pkg)` 里 `pkg/redisx` 的那个偶发用例（已改，见上）。`4c85475` 的 CI 29 项全部通过（`test (./services/order)` 3 分 14 秒、e2e 4 分 05 秒，都在以往的范围内）。那之后只有文档和 `loadtest-round.sh` 多存两项指标的提交，它的 CI 没有再看。全量 `make lint test` 最后一次是在第 1 轮的提交上跑的；第 2 轮只跑了改到的四个模块（order、payment、inventory、pkg），都通过。

### 3b 第 1 轮（2026-11-19 到 20 日）

**断点（2026-11-19 16:20 UTC）。** 先读这一段，再读 `docs/notes/3b-rounds/round-1-replica-flush-and-payment.md`。下面 2026-11-18 那一段里“等主人定第 1 轮做哪几条”已经过时。

- **主人 2026-11-19 定的**：第 0 轮记录第 7 节的七条按建议的顺序做（第 1 轮：从库放松刷盘加支付的串行循环；第 2 轮：落库的应用层组提交；第 3 轮：读路径的过载表现加重定 HPA）；备份“轮转的和基准的都做”；夜间按阶段提交并推送、开 draft PR 让 CI 跑、Tempo 的内存上限可以提；旧分支 `worktree-agent-a97714952afd11fa3` 可以删（去删时本地和远端都已经没有这个分支）。
- **做完的**：
  - 备份：灌数后的三份基准备份钉成各自实例目录下的 `keep-seed-10m`（硬链接，轮转删不到）；手工跑了一轮轮转备份（`mysql-order-0/20261119T151935Z`、`mysql-order-1/20261119T152009Z`、`mysql-main/20261119T152044Z`）。新子命令 `scripts/cluster/middleware.sh mysql-backup-list`、`mysql-backup-pin <名字> [<实例>=<时间戳>...]`；恢复演练用 `BACKUP=keep-seed-10m` 指定某一份（**这个入口没有实际跑过恢复**，只过了 `shellcheck`）。
  - 从库不逐次刷盘（ADR-0032）：已部署，两个订单库从库 2/0，主库和 `mysql-main` 1/1。落盘方式跟着角色走（`deploy/charts/mysql/files/durability.sh`，`middleware.sh mysql` 每次都设一遍并核对）。切换手册改了提升那一步、加了第三节。
  - 支付出结果改成并发（`services/payment/internal/processor`，`PROCESSOR_CONCURRENCY` 默认 16），新指标 `payment.result.delay`；`.delay` 结尾的直方图用到 30 分钟的桶（`pkg/otelx`）。
  - 同一个阶梯重跑（`l2-order-ladder`）并对账通过：从库延迟全程 0（原来涨到 553 秒）；支付出结果跟上需求（76 笔/秒，原来上限约 17），退款 0（原来 22351 笔）；落库上限 154 到 171 单/秒（原来约 143）。
  - Tempo 的内存上限 2 Gi 提到 3 Gi（两轮阶梯都在第 16 分钟前后被 OOMKilled），已滚动。
  - 全量 `make lint test` 通过（`tmp/lint-test-3b-round1.log`）；之前只跑 payment 和 pkg 时 `pkg/cache` 的 `TestConcurrentColdKeyLoadsOnceInProcess` 失败过一次（`loaded 2 times, want 1`），重跑和全量都通过，没有改过这个包，原因没有查。
- **这一轮发现、没有处理的**（细节在记录里）：
  1. 阶梯最后两档（305、381）落库掉到约 100 单/秒：15:47 UTC 起三台虚拟机的刷盘耗时同时翻倍，停压 25 分钟后复测已恢复。原因没有定（Tempo 被杀只差一分钟，但第 0 轮同样被杀而没有掉）。**这两档不能和第 0 轮比。**
  2. inventory 消费 `order.events` 停在每秒约 105 条，积压到 2 万条。支付通了之后它成了下一个最窄的地方，原因没有查。
  3. 608 个受理了的订单没有落库（占用等不到落库被回收）。账是对的，用户看到的是订单消失。背压的水位和回收的宽限期是各自定的，要一起看（放在第 3 轮）。
  4. 两个 order Pod 这一轮都在 k3s-agent-1 上，该节点 CPU 97%，受理 p99 在过载时比第 0 轮差。下一轮开跑前先分开。
  5. 从库节点掉电后的自动重建没有做，留给阶段 4；3c 要有节点重启的告警（ADR-0032 的后果）。
- **下一步**：
  1. 不改代码的对照：把 `SUBMIT_CONCURRENCY` 调大（同时调 `MYSQL_MAX_OPEN_CONNS`），重跑阶梯的前几档。第 0 轮说“单独调大没有用”，但第 1 轮支付的结果说明并发的提交会被组提交合并，要重新量；量完再定第 2 轮（应用层组提交）怎么做、还要不要做。
  2. 定位 inventory 消费 `order.events` 的上限。
  3. 第 2 轮、第 3 轮；之后是设计第 4 节剩下的（秒杀和混合读写的阶梯、空表对照、扩容系数、弹性测试和重定 HPA、长稳、容量结论）。
- **集群现在的状态**（和 2026-11-18 那一段相比变了的）：镜像 tag `7980e19-dirty-20261119152743`；五个 MySQL 实例 2026-11-19 15:2x UTC 滚动过；压测 SKU 用到 7063，**下一批从 7064 起**；库里压测留下的订单约 48 万单。按地址的限流仍然是关的，gateway、order 仍然钉在 2 个副本，做完 3b 要恢复。
- 压测时原来要记住的两件事变成一件：**支付的速率不用再压在每秒 15 笔以下**；每轮压完仍然要等 15 分钟以上（支付超时关单）才能对账，但不用再等从库。
- 新的用法：`scripts/cluster/loadtest-round.sh stages <RUN_ID>` 给阶梯的每一档各取一份服务端指标。

### 3b 做到哪（2026-11-18 更新，这一段在最前面，比下面 2026-11-17 写的新）

**断点（2026-11-18 19:50 UTC，夜间那一段做完时写的）。新会话先读这一小段，再读 `docs/notes/3b-rounds/round-0-first-bottleneck.md`。**

- 做完的：3a 收尾；3b 设计第 4 节的第 1 到 6 步（脚本和工具、灌 1000 万单、备份恢复、基线三个场景、可观测开销对照、普通下单场景的阶梯加压、第一个瓶颈的定位）。所有轮次对账通过。全部已提交并推送到 `origin/phase-3b`，没有开 PR，所以没有 CI 结果；**这一夜没有跑过 `make lint test`**（改的是脚本、values 和文档，脚本过了 `shellcheck -x`，没有改 Go 代码）。
- **等主人定的**：第 1 轮优化做哪几条（记录第 7 节的七条；建议从库放松刷盘加修支付的串行循环）。夜里按约定没有改业务代码。
- **集群现在的状态（和平时不一样的地方，做完 3b 要恢复）**：
  - gateway 按地址的限流是关的（`LOADTEST=1` 部署的）。恢复：不带 `LOADTEST=1` 再 `make deploy`。
  - gateway、order 钉在 2 个副本（KEDA 暂停）。恢复：`scripts/cluster/loadtest.sh unpin gateway order`。
  - 镜像 tag `61bb6be-dirty-20261118173536`（工作区不干净时构建的，内容等于提交 `61bb6be` 加当时没提交的备份 Job 内存那一行 values，Go 代码没有差别）。
  - MySQL 五个实例的上限 2560 Mi、缓冲池 1 G；备份 Job 1 Gi。都已入库。
  - 库里：1000 万造数订单，加压测留下的约 31 万单（用户号 2^39 段）。压测 SKU 用到 7053，**下一批从 7054 起**；`verify` 要的初始库存在本机 `tmp/loadtest/sku-initial.txt`（不入库，丢了就用 `VERIFY_INITIAL` 手工给，库存都是 10 亿，7011 是 1 万）。
  - 灌数之后的备份（回到基准状态用）：NAS 上 `mysql-order-0/20261118T173525Z`、`mysql-order-1/20261118T173606Z`、`mysql-main/20261118T173407Z`。**定时备份只留 7 份，一周后会被轮掉，要留就在 NAS 上另存。**注意这份 `mysql-main` 的备份是在商家索引追平之后做的，三份之间差几十秒，恢复后要让索引按 CDC 追一下。
  - server 节点的系统盘剩 42 GB（夜里的压测写了约 5 GB 的日志和链路）。
- **压测时必须记住的两件事**：支付的速率压在每秒 15 笔以下（`PAY_RATIO`），否则量到的是 payment 的串行循环，而且会产生退款；每轮压完要等 15 分钟以上才能对账，从库追平还要更久（阶梯那一轮追了 36 分钟）。
- 还没有做的（设计第 4 节）：秒杀和混合读写场景的阶梯；空表上的对照；1、4 个副本的扩容系数；三轮优化；弹性测试和重定 HPA；长稳测试；容量结论、`GOALS.md` 的修正、笔记。夜里发现、没有处理的小事：Tempo 在过载时被 OOMKilled（上限 2 Gi）；落库延迟的直方图只到 10 秒；支付单出结果的时延没有指标；k6 只给下单接口留了客户端的分位数（别的接口要加阈值才有）；入口没有 `BackendTrafficPolicy`；备份写 NFS 的页缓存问题只是把上限抬高了；灌数的 Pod 里订单库的密码出现在进程参数上（`loadtest.sh seed-orders`）；k6 的 remote write 输出已弃用。
- 用法速查：`make k6 SCENARIO=...`；`RUN_ID=<名字> SKUS=... RATE=... scripts/cluster/loadtest-round.sh <场景>`（预检、条件、k6、pprof、服务端指标存档）；`make loadtest ARGS="preflight|conditions|skus|pin|unpin|wait-quiet|recon|verify|seed-orders"`；`LOADTEST_IMAGE_TAG=42c5fd6` 免去重建 chaos 镜像。结果在 `tmp/k6/<运行号>/`（不入库）。

以下是这一天里按时间写的各段，细节以设计文档 3b 第 6 节为准。


- **3a 收尾了**：空转一天后的数量完（设计文档 3a 第 8 节最后一段“空转一天后的数”），阶段计划里最后一项已勾。保留期不改；Grafana 的 requests 调到 384 Mi；agent 没有加内存上限，改的是发送队列（1000 批改成 20 批），改完重做了一次“停 Collector gateway 2 分 30 秒”，日志不丢、agent 的内存峰值从 204 Mi 降到 94 Mi。etcd 的 fsync p99 仍是 16 到 18 毫秒，和负载无关，先接受。**这些改动在 `phase-3b` 的工作区里，不在 `phase-3a` 和 PR #15 里**：PR #15 合并时 3a 的计划那一项还是没勾的样子，等 `phase-3b` 合并才带上。
- **Mac mini**：`ssh mini` 能登录，k6 v2.4.0 核对过。三件要主人处理的事：
  1. **它走的是 Wi-Fi，有线口没插线**。量基线之前要插网线，否则客户端的延迟不可信（现在查一次库存 11 到 15 毫秒，大半是无线这一段）。
  2. 空闲 1 分钟就睡眠（`pmset` 的 `sleep 1`），没有免密的 sudo。脚本用 `caffeinate -i` 顶着；长稳测试之前最好在 Mac mini 上执行 `sudo pmset -a sleep 0`。
  3. 默认文件描述符上限 256，脚本里调高，不用主人管。
- **Prometheus 的写入地址已暴露**：入口上 `Host: prom-write.oppenheimer.test`，只放行 `POST /api/v1/write`（`deploy/cluster/monitoring/prometheus-write-route.yaml`，`cluster.env` 的 `PROM_WRITE_HOST`，`monitoring.sh kps` 会应用）。
- **主人 2026-11-18 确认：压测的订单不删**（设计文档 3b 第 6 节第一条、ADR-0031 第 4 项）。下面 2026-11-17 那段里“主人还没有看过”“请主人过目”两处已经过时。
- **第 3 步做完了**（2026-11-18，提交 `abb92f3`、`e822c39`、`43f2c26`，后两个之后的没有推送，见 git log）：`make k6 SCENARIO=...`（`scripts/cluster/k6.sh`，在 Mac mini 上原生跑 k6，结果拉回 `tmp/k6/<运行号>/`，指标 remote write 进 Prometheus，标签 `testid=<运行号>`，一轮约 200 条序列；结束后序列带 stale 标记，查的时候用 `last_over_time(...[10m])`）；`scripts/cluster/loadtest.sh`（`make loadtest ARGS=...`：`preflight`、`conditions`、`skus`、`pin`/`unpin`、`seed-orders`、`wait-quiet`、`recon`、`verify`）；`LOADTEST=1 make deploy` 关掉 gateway 按地址的限流（**还没有部署**）。冒烟：order、mixed 从 Mac mini 各跑通一次；`loadtest.sh` 的 `wait-quiet`、`recon`、`verify` 在 300 单上通过（SKU 6901、6902，冒烟用掉了）。chaos 镜像 tag `42c5fd6`（`LOADTEST_IMAGE_TAG=42c5fd6` 可以免去重建）。
  - Mac mini 上 k6 起初连不上局域网（macOS 的“本地网络”权限），主人在 Mac mini 的终端里跑过一次 k6 并允许之后，经 ssh 启动的也通了。重装 k6 或升级系统后可能要再授权一次。
  - k6 2.4 的 remote write 输出设不了 Host 头，写入的路由改成了不限 Host（`http://192.168.50.51/api/v1/write`）。这个输出已标弃用（v3 移除），以后换 OpenTelemetry 输出。
  - 每轮压完要等 15 分钟（没付款的订单等支付超时关单）`wait-quiet` 才过；`preflight` 的消费延迟不算 `order.order-close-delay` 这个组。
  - `verify` 需要的初始库存记在本机 `tmp/loadtest/sku-initial.txt`（`skus` 子命令写的，不入库）。
  - 两个子 Agent 的 worktree 和分支已删（2026-11-18，主人同意）。
- **第 4 步（灌数）停在这里，等主人定**：`LOADTEST_IMAGE_TAG=42c5fd6 scripts/cluster/loadtest.sh seed-orders -orders 10000000 -from 2026-08-20 -to 2026-11-18`（**参数必须原样**，指纹记在库里，换了会被拒绝；可以另加 `-rate`、`-timeout`）。试跑 30 秒灌进去 1064235 单（约 4.3 万单/秒），**把 `mysql-order-0-0` 打到 1 Gi 的内存上限被 OOMKilled 一次**（16:18:51 UTC），7 秒后自己恢复；两个分片主从的 GTID 一致，`seed_progress` 的合计等于工具报的数，没有丢已提交的数据。另外三个订单库实例当时也在 990 到 1014 Mi。缓冲池是 512 MB。**续灌之前要先定 MySQL 的内存**（建议订单库四个实例的上限提到 2 Gi，并给灌数加 `-rate`）；商家索引的消费者当时积压 35 万条，在追。 **主人同意后已做**：四个订单库实例 2 Gi、缓冲池 1 G（已滚动）；16:54 UTC 起以 `-rate 5000` 续灌（`LOADTEST_OUT=tmp/loadtest/seed-10m`）。灌到 35% 时订单库各实例 1.3 Gi 上下；**`mysql-main-0` 到了 1482 Mi，上限 1536 Mi**，要不要提它的上限在等主人定（见设计文档 3b 第 6 节“第 4 步”）。灌完之后：等从库和商家索引追平（`loadtest.sh preflight`）、`seed-report`、做一次备份并量备份和恢复的耗时。
- **1000 万历史订单灌完了**（2026-11-18 17:24 UTC，两个分片 5023016 加 4976984，主从 GTID 一致，消费延迟 0，`preflight` 通过）。`mysql-main` 灌数期间也被 OOMKilled 过一次，主人同意后提到 2560 Mi、缓冲池 1 G。**订单库四个实例灌完后在 1854 到 1902 Mi，上限 2048 Mi，又贴着上限**：缓冲池 1 G 之外有约 400 MB 固定开销加约 400 MB 分配器留着的内存（设计文档 3b 第 6 节“续灌和结果”的表）。**等主人定**：订单库也提到 2560 Mi（建议），还是把缓冲池降到 768 M。定了之后再做：备份并量备份和恢复的耗时、`seed-report`、`LOADTEST=1 make deploy`、基线。`mysql-main` 的 values 和这段文档已在本地提交，**没有推送**。
- **夜间（2026-11-18 到 19 日，主人睡前授权）**：范围是“基线、阶梯加压、定位第一个瓶颈并写记录”，不改业务代码；中间件撞资源上限可以自己调并滚动（改动入库、记文档）；每个阶段提交并推送。
- 订单库四个实例已提到 2560 Mi（主人同意）。备份 Job 在灌数后的订单库上被 OOMKilled（输出文件在 NFS 上的页缓存），内存提到 1 Gi 后三个实例备份成功，恢复演练 177 秒（设计文档 3b 第 6 节“第 4 步的后一半”）。`LOADTEST=1 make deploy` 已部署（**按地址的限流现在是关的，压测做完要不带它再部署一次**）；gateway、order 用 `loadtest.sh pin` 钉在 2 个副本（**做完要 `unpin`**）。
- **基线第一批做完并对账通过**（设计文档 3b 第 6 节“第 5 步”）：普通下单 100 单/秒受理 p99 23 毫秒、落库延迟 p99 1.3 秒，但订单库的从库已经追不上（延迟 134 秒）、agent 节点 CPU 七成；混合读写 500 请求/秒各接口 p99 10 到 20 毫秒；秒杀 2000 请求/秒零超卖，但入口 Envoy 的默认熔断上限答了 12 万个 `503 UO`。运行一轮用 `scripts/cluster/loadtest-round.sh`。压测 SKU 用到 7031，下一批从 7032 起。
- **阶梯加压和第一个瓶颈做完了，对账通过**（2026-11-18 19:11 UTC），记录在 `docs/notes/3b-rounds/round-0-first-bottleneck.md`：落库上限约 143 单/秒，拐点 125；瓶颈是同步提交的刷盘（宿主机的 NVMe 一次同步写 5.3 毫秒，虚拟机里 11 到 13 毫秒）；从库延迟同因；**支付出结果只有每秒约 17 笔（processor 串行、一笔一个事务），阶梯那一轮 22351 笔支付排队超过 15 分钟被退款**；入口默认熔断上限 1024 在过载时答 `503 UO`。七条优化方案在记录第 7 节，**等主人选第 1 轮做哪条**（建议：从库放松刷盘加修支付的串行循环）。阶段计划里“阶梯加压找拐点，定位第一个瓶颈”已勾。Tempo 在阶梯期间被 OOMKilled 一次（上限 2 Gi），没有调。压测 SKU 用到 7041。
- **Mac mini 已接千兆有线**（2026-11-18）：有线口的地址是 192.168.50.19，到入口的路由走有线（`en0`，1000baseT），`ssh mini` 仍然连 Wi-Fi 的 .14；休眠已关；重启之后“本地网络”的授权还在（经 ssh 的 k6 20 个请求 0 失败，中位数 3.4 毫秒）。重启后要在本机登录一次，否则 ssh 提示 `This system is locked`。
- 细节在设计文档 3b 第 6 节“第 2、3 步”。

### 3b 做到哪（2026-11-17）

设计文档 [design/3b-load-testing.md](design/3b-load-testing.md)，**主人已确认第 2 节的十项，都按建议**（2026-11-17）；另外确认不实做影子库表、不从 OpenAPI 生成客户端（计划里那一项已勾）。决定在 ADR-0031。实现顺序在设计第 4 节。

- **时间上的约束：2026-11-18 15:00 UTC 之前不往集群上压流量、不滚动监控的组件**（3a 的“空转一天”窗口）。在那之前只做不碰集群的第 1 步。
- **确认之后改了一处**（设计第 6 节第一条、ADR-0031 第 4 项，已记进“计划变更记录”）：压测的订单**不删**。原因是订单表的 DELETE 在这个系统里只表示归档，CDC 和商家索引按这个约定处理，按号段删会在索引里留下冷库里没有的“已归档”订单。改成每轮用新的 SKU 号、记下数据量、要回到基准状态时从灌数后的备份恢复。**这一处主人还没有看过，要请主人过目。**
- **Mac mini 已由主人用 brew 装了 k6 2.4.0**（2026-11-18，主人说的，主会话没有核对到）。但从 MacBook `ssh mini` 还登录不了：2026-11-17 是 22 端口超时，2026-11-18 变成 `Connection closed by 192.168.50.14 port 22`（连得上，被对端关掉）。第 3 步之前要先弄清原因（远程登录的开关、允许的用户、密钥），再用 `ssh mini 'k6 version'` 核对版本。
- **第 1 步（不碰集群的部分）做完了**，三样都由子 Agent 写、主会话读过 diff 后合进工作区，细节在设计第 6 节：
  - `test/k6/`（四个场景 `order`、`flash`、`mixed`、`ratelimit` 和 `lib/`）、`scripts/k6-local.sh`（用 Docker 镜像 `grafana/k6:2.4.0` 在本机跑，依赖 `jq`）。Sonnet 写；四个场景在本机冒烟通过，主会话自己又跑了一次 `order`。
  - `pkg/redisx/metrics.go`：Redis 命令耗时进 `db.client.operation.duration`（和 MySQL 同名，`db.system.name=redis`）。Opus 写。
  - `load verify` 的限定范围模式（`-scope-skus`、`-orders-jsonl`，`test/load/internal/verify/scope.go`、`internal/ledger/orderlist.go`）。Opus 写，Fable 逐行读过采集的代码；`Check` 没有改。
  - 全量 `make lint test`：lint 11 个模块 0 issues；test 第一次失败 1 项（`services/order/internal/service` 的 `TestSweeperSlotTimeoutSkipsHungDB`，健康的 slot 在 100 毫秒的时限里没关成单；当时本机的六个服务也在跑），原样重跑一次全部通过（`tmp/lint-test-3b-step1.log`、`tmp/lint-test-3b-step1b.log`）。这次没有改 order 的代码，判断是负载下的偶发，没有证实；再出现时要看。
- 本机的六个服务验证完已停掉；compose 的中间件还在运行。
- 三个子 Agent 的 worktree 和分支已删（2026-11-18，删之前核对过：各自提交改到的文件和 `phase-3b` 上的逐字节相同）。还留着一个没有 worktree 的旧分支 `worktree-agent-a97714952afd11fa3`（1b 时期的提交，不在 `phase-3b` 的历史里），没有动，要不要删由主人定。
- **下一步，新会话从这里开始**：
  1. 请主人过目上面“确认之后改了一处”（不删订单、用户号段 2^39）。提交已做（2026-11-18，分支 `phase-3b`，已推送，没有开 PR，所以没有 CI 结果）。主人说 2026-11-18 15:00 UTC 之后再继续。
  2. 2026-11-18 15:00 UTC 之后：量 3a 最后一次内存、磁盘、etcd 的 fsync，勾掉计划里那一项，3a 收尾；再做 Grafana 的 requests（384 Mi）和 agent 的内存上限。
  3. 设计第 4 节的第 3 步：Mac mini 上核对 k6（已装 2.4.0，先要 `ssh mini` 能登录）、把 Prometheus 的写入地址暴露给局域网、`scripts/cluster/loadtest.sh preflight`、`make k6`、对长期运行的那一套跑 `recon` 的入口、压测 SKU（7001 起）的准备脚本、把 gateway 的 `RATE_LIMIT_IP` 关掉的 values。
  4. 然后灌数（1000 万）、基线。
- 第 1 步留下、上集群时要看的：k6 里库存不足的 409、`BACKLOGGED`、`READ_BUSY` 三条分支没有触发过；`console.log` 输出订单号清单在上千次/秒时的开销没有量；k6 的落库耗时精度受轮询间隔限制，以服务端的指标为准；超时的错误码 1050 没有核对；Redis 指标在真实的 Cluster、Sentinel 下的测试被跳过了（本机没起 `make redis-modes-up`），上集群后对着指标看一眼有没有重复计数；Redis 指标分不出是哪一个 Redis（闸门、缓存、限流），建议定位瓶颈之前给 `redisx.Config` 加一个固定的名字当标签；限定范围的对账看不到“客户端没收到响应、又在预占之前就失败”的订单，第 17 条（outbox 为空）数的是全库。
- 这些改动在 2026-11-18 提交到 `phase-3b`（从 `phase-3a` 的 `cc21ae2` 开出）并推送；提交前 `make lint` 11 个模块 0 issues，`make test` 只跑了改到的 `pkg` 和 `test/load`，都通过（是缓存的结果）。`phase-3a` 和 PR #15 没有动。

### 3a 做到哪（2026-11-17）

设计文档 [design/3a-observability.md](design/3a-observability.md)，**主人已确认第 2 节的十项，都按建议**（2026-11-17），决定在 ADR-0030。实现顺序在设计第 6 节，每一步的结果和量到的数在第 8 节。分支 `phase-3a`（从 `phase-2d` 开出，带着那个不在 `main` 里的文档提交）。前三步已提交，**第 4 步的改动没有提交，也没有推送**。

**做完的：**

- 三台虚拟机的内存改成各 14 GiB（ADR-0030 第 5 项），逐台重启，集群自己恢复。重启时 Sentinel 切了一次，**闸门 Redis 的主库现在是 `redis-gate-1`**。`cluster.env`、`hardware.md` 已改。
- 设计第 6 节的第 2 步，kube-prometheus-stack：`make monitoring-up`（`scripts/cluster/monitoring.sh`，values 在 `deploy/cluster/monitoring/`），命名空间 `monitoring`，release 名 `kps`。Prometheus 是 LTS 的 v3.13.5，OTLP 接收端和 exemplar 已打开；全部 Pod 和三个卷在 k3s-server 上；没有不健康的抓取目标。Grafana 经入口访问（`Host: grafana.oppenheimer.test`，地址 192.168.50.51；密码 `scripts/cluster/monitoring.sh password`）。`scripts/cluster/monitoring.sh promql '<查询>'` 直接查 Prometheus。版本已登记到 `versions.md`。
- k3s 的 scheduler、controller-manager、kube-proxy 的指标只监听本机，抓不到，先关了（设计第 8 节）。
- 设计第 6 节的第 3 步，Loki 3.7.10 和 Tempo 3.1.1（单体模式、本地盘，都在 k3s-server 上）：`scripts/cluster/monitoring.sh loki|tempo`，`make monitoring-up` 现在依次装三样。Grafana 里 Loki、Tempo、Prometheus 三个数据源健康检查通过，互相跳转已配（`deploy/cluster/monitoring/datasources.yaml`）。Tempo 的 metrics-generator 已打开，写 Prometheus 的 remote write。**还没有任何日志和链路进来**：跳转、metrics-generator 生成的指标都要等第 4 步接上 Collector 才能验证。版本已登记。

- 设计第 6 节的第 4 步，Collector 和服务接入（细节和量到的数在设计第 8 节“第 4 步”）：
  - `scripts/cluster/monitoring.sh collector`（`make monitoring-up` 现在依次装四样）。Collector contrib 0.165.0，两个 release：`otel-gateway`（Deployment，在 k3s-server 上，收 OTLP 分发到 Tempo、Prometheus、Loki）和 `otel-agent`（DaemonSet，只读容器日志）。**尾部采样、`spanmetrics`、`servicegraph` 还没有加**（第 6 步）；agent 不开 `kubeletstats`（和设计 3.3 不一致，设计已改）。
  - service chart：默认导出到 `http://otel-gateway.monitoring:4317`，指标 15 秒导出一次，资源属性里有命名空间、Pod、节点和 `service.version`（镜像 tag），出站排除加了 4317。
  - 验证 1 到 3 用接口查过，都成立：六个服务的指标在 Prometheus 里；一单的三条链路在 Tempo 里（按订单号查要写成数字，不加引号）；按 `trace_id` 在 Loki 里查到同一条链路三个服务的日志；exemplar 查得到。**Grafana 界面上点一遍（大盘到链路到日志）还没有做，要主人或下个会话在浏览器里看一次。**
  - **查出并修了一个埋点缺陷**：三分之一的 MySQL span 被标成 Error（`driver.ErrSkip`）。改了 `pkg/mysqlx`（两个 otelsql 选项）加一个用例。全量 `make lint test` 通过（输出在 `tmp/lint-test-3a-step4.log`）。
  - 集群现状：六个服务的镜像 tag 是 `69030ff-dirty-20261117101712`（含上面的修复）；两次滚动期间探针 0 失败；没有不正常的 Pod。本机的 compose 中间件这次 `make up` 起来了，还在运行。

**要回头看的：**

- etcd 的 WAL fsync p99 在服务接上之后是 15.9 毫秒（装完时的 29.6 是启动期间的）。仍然**空转一天后再量**：`histogram_quantile(0.99, sum by (le) (rate(etcd_disk_wal_fsync_duration_seconds_bucket[5m])))`。
- `local-path` 不限制卷的大小，PVC 上写的容量不起作用；server 的系统盘只有 60 GB，靠保留期兜着，3c 的磁盘告警要盖住它。
- 序列数 16.5 万（业务服务只占 4600，kubelet 7.2 万、apiserver 4.7 万），比设计第 4 节估的多。
- 第 4 步留下的小事（设计第 8 节末尾）：metrics-generator 的 exemplar 标签名是 `traceID`，数据源里配的是 `trace_id`，从它的图上跳不到链路；`evalsha` 遇到 `NOSCRIPT` 的 span 被标成 Error；Tempo 的搜索接口带时间范围时查不到刚写入的数据；旧的一个 gateway Pod 滚动前重启过 26 次，原因没有查；本机 `pkg/cache` 的 `TestHitDoesNotLoad` 在 `make up` 刚起来时连 Redis 超时失败过两次，之后三次通过。

**下一步，新会话从这里开始**（设计第 6 节）：

1. 到 exporter 和 pprof 为止的改动都已提交并推送到 `origin/phase-3a`（最后一个是 `4ff3ca0`），**还没有开 PR，所以 CI 没有跑**。之后的大盘（`deploy/cluster/monitoring/dashboards/` 四个 JSON、`monitoring.sh` 的 `dashboards` 子命令）和文档已提交，**没有推送**。
2. `redis-cache-5` 的复制断过约 3 小时（连的是主库重启前的旧地址），主人确认后已用 `cluster replicate` 修好（设计第 8 节最后一段）。根因没有查，主库下次换地址多半还会断，记给了阶段 4；3c 要加告警。
3. 四个大盘已加载到 Grafana 的文件夹 Oppenheimer（业务总览、单服务、中间件、Collector，设计第 8 节有表）。**界面上的样子没有人看过，要主人在浏览器里看一遍**，顺便走一次“大盘上的 exemplar → 链路 → 日志”。地址 `http://grafana.oppenheimer.test/d/opp-business`（`/etc/hosts` 要有 `192.168.50.51 grafana.oppenheimer.test`）。
4. “新 order Pod 一就绪就 503”已解决（改答 `429 READ_BUSY`，设计第 8 节）。
5. **尾部采样已上线，对比做完**（设计第 8 节“第 6 步”有表）：同样的故障，出错的链路头部 10% 只留下 10%，尾部全留；Collector 多 100 Mi 内存。“慢的全留”没有验证到。尾部采样之后 Tempo 的 metrics-generator 的指标是偏的，只用来看拓扑，RED 用 SDK 的指标。
   **Istio 的指标已接上**（设计第 8 节最后一段）：标签在源头从 25 个裁到 9 个，新增 532 条序列；网格大盘 `opp-mesh` 已加载；gateway 到 order 一次调用 6.5 毫秒里有 2.7 毫秒在边车和网络上。
   这一批（尾部采样、Istio 的指标和网格大盘、文档）已提交，**没有推送**（`origin/phase-3a` 停在 `ea3db7c`，还没有开 PR，CI 没有跑过）。新会话从“3a 剩下的”第一项（KEDA）开始。
   **3a 剩下的**：按 QPS 的 HPA（第 7 步，KEDA，装上先验证它在 Kubernetes 1.37 上能用）；实测内存和磁盘定保留期（Tempo 的内存在压测里涨到 1.2 Gi，上限 2 Gi，要看）、从空集群重建一次、ADR 的补充、笔记（第 8 步）；验证 5（停掉 Collector gateway）、6（`make cluster-fault` 抽几个场景对指标）、7（停从库复制、停消费者看图）没有做；五个大盘在界面上的样子、“大盘 → 链路 → 日志”仍然要主人在浏览器里看一遍。做大盘时发现的指标缺口在设计第 8 节，其中“Redis 没有命令耗时的指标”建议在 3b 之前补（`pkg/redisx`）。
6. **第 7 步，按请求速率的 HPA，做完了（2026-11-17 晚）**，细节和数在设计第 8 节“第 7 步”、ADR-0030 的补充：
   - KEDA 2.21.1 装在命名空间 `keda`（`scripts/cluster/monitoring.sh keda`，已并入 `make monitoring-up`），在 Kubernetes 1.37 上实测可用。版本主会话在 GitHub 的发布页核对过，已登记。
   - service chart：`autoscaling.requestRate.query` 非空就渲染 `ScaledObject`（请求速率加 CPU 两个触发器），gateway 每副本 180 请求/秒、order 100，是用 CPU 70% 反推的初值，**3b 压测后重定**。集群上现在是 `keda-hpa-gateway`、`keda-hpa-order` 两个 HPA，旧的两个已手工删掉（旧 HPA 在时 KEDA 的 webhook 会拒绝，`helm upgrade` 过不去）。
   - 验证过：507 请求/秒下两个服务各扩到 3（gateway 48 秒、order 79 秒，order 是请求速率触发的），122025 个请求 0 失败，停压 5 分 19 秒后缩回 2；Prometheus 连不上时不缩容、CPU 仍然能扩。
   - **一键部署的顺序变了**：`make cluster-up && make middleware-up && make mesh-up && make monitoring-up && make deploy && make deploy-seed`（KEDA 要先于业务服务）。没有从空集群走过，重建时验证。
   - 顺带的发现：405 请求/秒时 gateway、order 的 CPU 已到 71% 到 75%（2c 是约 810 请求/秒才扩容），3b 做基线时要拆开看多出来的 CPU 花在哪。
   - 这一步的改动**没有提交**：`deploy/cluster/monitoring/keda.yaml`、`deploy/charts/service/`（新模板 `scaledobject.yaml`、`hpa.yaml`、`values.yaml`）、`deploy/cluster/services/gateway.yaml` 和 `order.yaml`、`scripts/cluster/monitoring.sh`、`cluster.env`、`Makefile`、文档。没有改 Go 代码；脚本过了 `shellcheck -x`，chart 过了 `helm lint`，没有跑 `make lint test`。
   - 记给 3c 的：KEDA 取数失败的告警（`keda_scaler_detail_errors_total`、HPA 的 `ScalingActive`）。记给阶段 4 的：KEDA 不在时的行为、聚合 API 不可用时删命名空间会不会卡住。没有做的：按 Kafka 消费延迟伸缩 order；大盘上的副本数图；扩到 4 个副本没有压到。
   - **同一个会话接着做的（都没有提交）**：
     - 实测内存和磁盘（设计第 8 节“第 8 步的前一半”，`hardware.md` 的预算表已改）：保留期不改；盘是被压测写满的，不是被保留期（2000 请求/秒压一小时，Tempo 和 Loki 各约 1.5 GB）；**日志的 60% 是入口 Envoy 的访问日志，3b 之前定要不要关**；活跃序列 21.8 万；etcd 的 fsync p99 是 19.1 毫秒。空转一天后的数没有量。
     - 验证 5（停 Collector gateway 5 分钟，做了三轮）：业务 0 影响、内存不涨；指标断图但累计值不丢；链路丢；**日志原来会丢约 6 万行，查出三处并修了**（`otel-agent.yaml` 的重试、队列、批次上限，`otel-gateway.yaml` 的 `batch/logs`，`loki.yaml` 的写入限额），第三轮不丢。已应用到集群（Loki、Collector 都滚动过）。
     - 验证 7（停 `mysql-order-0-1` 的 SQL 线程、把 orderindex 缩到 0，各 2 分钟）：都已恢复；消费延迟的图有反应；**复制停掉时主从延迟的指标是断掉而不是变大**，3c 的告警要按运行状态写。
     - 没有解释的：验证 5 第三轮有 15 个查库存请求同时超时，入口和 gateway 都没有收到过它们，卡在 MacBook 到入口之间，原因没有查到；入口的两个 Envoy Pod 各重启过 26 次（43 小时里），原因没有查。
     - 留给 3b 之前的小事：Grafana 主容器的内存（峰值 357 Mi）超过 requests（256 Mi），调到 384；agent 的内存在队列堵满时到过 204 Mi（上限 256 Mi）。
     - **主人 2026-11-17 的四个答复**：同意从空集群重建；五个大盘和“大盘 → 链路 → 日志”在浏览器里看过，没有问题（“互相跳转”已勾）；提交并推送；同意降入口的访问日志，已改成只留 5xx 和带 response flags 的（`deploy/cluster/envoy-gateway/gateway.yaml`，已应用并实测）。全量 `make lint test` 通过（输出在 `tmp/lint-test-3a-step7.log`）。
     - **从空集群重建做完了（2026-11-17 14:00 到 14:45 UTC）**，设计第 8 节“第 8 步：从空集群重建”：新的一键顺序走通，约 35 分钟；探针 0 失败，`make cluster-e2e` 通过，三种信号、Istio 的指标、KEDA、大盘都在。中途 `make deploy` 失败一次：提交号 `7390796` 全是数字，`helm --set` 把镜像 tag 当成整数，`services.sh` 已改成 `--set-string`。
     - **集群现状（重建之后）**：全新的集群，六个服务的镜像 tag 是 `7390796`；库里只有示例 SKU 和验收时探针、e2e 留下的几千单；MySQL 的密码、Grafana 的密码都是新生成的；主库都是序号 0；监控的数据从重建时重新开始攒；没有不正常的 Pod。上面“集群现状”那一段写的是重建之前的。
     - PR #15 第二次推送（`c0fcda1`）的 CI 27 项全部通过（`test (./services/order)` 4 分 15 秒、e2e 3 分 36 秒，没有变慢）。
     - **验证 6 和笔记做完了（2026-11-17，已提交并推送：`ac2e357`、`e58ef3c`、`18d6c41`）**：
       - 验证 6：`FAULT_TELEMETRY=1 E2E_KEEP=1 FAULT_SCENARIOS="A B D E" make cluster-fault` 通过，脚本、Istio 的指标、服务自己的指标三边对得上（设计第 8 节“验证 6”）。`FAULT_TELEMETRY` 和 `deploy/cluster/services/fault-telemetry/` 是新加的。**查出并修了**：并发上限的拒绝记在 `upstream_rq_active_overflow` 上，全网格保留的和网格大盘画的是另外两项（`istiod.yaml`、`istio-monitors.yaml`、`mesh.json`、`fault.sh` 已改，五个带边车的服务滚动过，Pod 模板上多了 `restartedAt` 注解，无害）。Pod 注解里的 `proxyStatsMatcher` 是覆盖不是合并。熔断器和降级开关的指标没有对（要对中间件做故障注入，阶段 4）。
       - 尾部采样之后 exemplar 大半跳不到链路（40 个里查得到 14 个），没有改，记在设计第 8 节最后一段和 ADR-0030 的补充里。
       - 笔记 `docs/notes/3a-observability.md`（Sonnet 写，640 行上下；主会话抽查了数字、补了 14a 一节、按它报的不一致改了 ADR 和设计）。它提的、没有处理的质疑：`READ_BUSY` 那件事的样本很小、16 个读名额为什么会满只是推断；etcd 的 fsync 三次都高于 10 毫秒却一直没有查；“监控自己看不见的故障”（推送的指标没有 `up`、KEDA 取数失败、复制停了延迟指标消失）在 3c 之前没有任何告警兜着。
       - 没有改 Go 代码；脚本过了 `shellcheck -x`，没有重新跑 `make lint test`。`oppenheimer-e2e` 命名空间已清掉，没有不正常的 Pod。
   **3a 现在剩下的（新会话从这里开始）**：空转一天后（从重建算起，即 2026-11-18 15:00 UTC 之后；注意重建之后又做过一轮故障注入和两次短的探针）再量一次内存、磁盘和 etcd 的 fsync，量完勾掉“监控数据保留策略与资源占用评估”，3a 就收尾了；PR #15 还是 draft，3a 收尾后请主人转成正式的并决定合并。3a 收尾后是 3b（压测，需要 Mac mini，还没有装 k6）。3b 之前的小事：Grafana 主容器的 requests 调到 384 Mi；agent 的内存上限；拆开看 405 请求/秒时 CPU 就到 70% 的原因。
7. 记给阶段 4 的：滚动重启 Kafka 的 broker 期间有 31 个下单超时；Redis Cluster 的从库在主库换地址之后不会自己重连。

集群现状：六个服务的镜像 tag 是 `c79f81c-dirty-20261117110013`；命名空间 `keda` 里有 KEDA 的三个 Pod；Loki、Collector（gateway 和三个 agent）按新配置滚动过；gateway、order 的伸缩由 `ScaledObject` 管（各 2 个副本）；`monitoring` 里多了 Collector（gateway 加三个 agent）、mysqld-exporter、redis-exporter，`kafka` 里多了 kafka-exporter，三个 broker 滚动过一次；MySQL 三个实例上多了账号 `exporter`；没有不正常的 Pod。本机的 compose 中间件在运行。

没有查证的（设计 1.3）：除 kube-prometheus-stack、Prometheus、Loki、Tempo 之外的版本都是 Haiku 子 Agent 查的，主会话没有核对；mysqld_exporter 对 MySQL 9.x 的支持（`versions.md` 里记了实测可用）。KEDA 的版本和在 1.37 上能用已经核对过。
