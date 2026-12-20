# 阶段 6（诊断 Agent 进阶）的进度记录

> 从 `docs/PROGRESS.md` 原样搬来的历史记录，新的在前。里面的“下一步”“集群现在”都是当时写的，**已经作废**；当前状态只看 [PROGRESS.md](../PROGRESS.md)。原文里的相对链接是按 `docs/` 写的，从这里点要在前面加 `../`。

## 主人定过的事（从 PROGRESS.md 搬来，2026-12-19）

- 12-18：**最终配置定 O**（F 加新观测），留出集跑 A 和 O；`s006` 改场景后跑验证（做了，过了）；检索先读完 S 没命中的 13 份再定（读完了）。
- 12-18：R3 剩下的 5 个场景 12-18 补跑，写进同一轮 `r3-v1`；稳态检查没过时等 2 分钟重试、最多 3 次（都做了）。

- 12-16：部署 `podstat`；R3 12-17 UTC 09:30 起压测、10:00 开始注入，期间暂停三个备份的 CronJob。
- 12-16：“补观测”的四件事都按建议（[设计](design/6b-pod-stats.md)第 10 节）：自己写 `podstat`；不报进程名；R3 跑 F、S、O、B 四个变体；R3 之前不配告警。
- 12-16：接入检索这一批提交并推送；R3 除了检索放“补观测”（按进程的内存、TCP 重传），先写设计给主人看，模型分层往后放。
- 12-16：接入检索的四件事都按建议（[设计](design/6b-knowledge-tool.md)第 8 节）：评测语料用 2026-11-24 的快照；只引用文档的证据由程序打回；不单独跑 R3，和下一批改动合成一轮；进最终配置的三个条件。
- 12-16：R2 的文档提交并推送；3 个卡住的占用清掉；留出集把 A 和 F 放进同一轮，跑之前主人抽查 12 份判分；`mysql_inspect` 改成也接受 Pod 名，提交并推送。
- 12-15：R2 当晚跑（不等 12-16）；Kafka 的 `offsets.retention.minutes` 不调；开机恢复的文档提交并推送。
- 12-07：R1 的文档提交并推送；R1 的记录备份到 NAS；**可以给三组 MySQL 加只读账号**（做 MySQL 只读工具时用，具体做法动手前登记在计划文件里）；开始做 Tempo；Tempo 的空块挪走并补告警；Tempo 那一批提交并推送；做 Istio 的类型，验收后下发 ClusterRole；Istio 那一批提交并推送；做 MySQL 只读工具；MySQL 那一批提交并推送；做提示词 v3 和 R2 的设计；R2 的强模型三个选项里选了“这一轮不放模型这一维”，提交并推送后按计划跑 R2；**现在关机、停掉 R2、做手册的第 1 到 4 步、提交并推送**。
- NAS 在集群开着的时候一直开着（12-07 问过：镜像仓库的存储一直挂着它，备份和 etcd 快照同步每天三个时段要用；要省电用硬盘休眠，不用定时关机）。这是给的建议，主人没有回话说照不照做。
- 同意跑 R1；改动提交并开 PR；R1 12-06 当天一口气跑，期间暂停备份的定时任务（都是 12-06）。
- 设计 6b 第 7 节的八件事都按建议（12-06）：先修评测再改 Agent、运维备注算数、场景之间加闸、R1 的四个变体、主要看 K 对 A 的成对检验、加“没有故障”的对照、更强的主模型放到 R2、计划照新的次序重排。
- 判分器的抽查推后到 6b 跑留出集之前，6b 先开始（12-06，记在计划变更里）。
- 停机超过 binlog 保留期不改配置、不加告警，照手册手工处理（12-06）：[runbooks/planned-shutdown.md](runbooks/planned-shutdown.md)，12-07、12-15 照着做过一遍。
- 6a 的九项（12-03，设计第 2 节）：参照标注主会话标、主人只抽查已经知道答案的场景；判分用 `deepseek-flash`、只在低谷价调；参赛者是 Mac mini 上的本地进程。
- 3c 留下的 A2 不做，A3 等下一次发压时顺带量；四条新告警不重验；`s028` 不进盲测；首选 leader 选举那两三秒不处理；DNS 的假地址在路由器上改（都是 12-03）。
- 盲测暂时不做；清单里剩下的 24 项类别留给盲测。
- 拐点以上比原来差先记着；入口 Envoy 的替身差 5m 不专门去挤。

## 按时间的断点

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-19 约 08:30 UTC 被改写之前的那一版）

**写于 2026-12-19 约 08:00 UTC。留出集、线上换成 O、MCP server 都做完了；阶段 6 主人排的三件事到此做完，下一个是阶段 8。**

- **留出集的结果**在[计划文件](plan/phase-6-agent.md)“留出集做最终测试”那一项下面：O 18/24、A（基线）11/24，O 赢 4 个场景、平 4 个、没有输的（p 0.125）；对照 O 4/6、A 1/6。O 比开发集上的 56/60 低一截，弱在 app 类。判分每份一遍，主人的抽查没有做。
- **线上的 Agent 是最终配置 O，并且带 `/mcp`**（镜像 `fb4c21b`）。取舍在[设计 6b 的 5.8](design/6b-agent-iteration.md)。
- **MCP server**（[设计 6c](design/6c-mcp-server.md)、[ADR-0065](adr/0065-mcp-server-thin-adapter.md)）：只读工具原样开放给 MCP 客户端，另加 `system_overview`；集群里是 Agent 的 `/mcp`，本机另有 `agent mcp`（stdio）。部署后经端口转发验了保护（405、403）、15 个工具、错误在结果里、`chaos-mesh` 藏着；在 Claude Code 里实际接了一次并答了一个巡检问题。怎么用在设计 8.2。
- **本机的 Claude Code 里加了这个 server**（`oppenheimer`，local 范围，写在 `~/.claude.json`）。要用时先开端口转发：`kubectl -n monitoring port-forward svc/agent 18080:8080`。
- **提交**：PR #34（`phase-6c-mcp`）CI 全过，12-19 合进了 `main`。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`（镜像里没有构建信息里的提交号），没有改。Agent 的 webhook 仍然关着。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-19 约 08:00 UTC 被改写之前的那一版）

**写于 2026-12-19 约 07:30 UTC。留出集和“线上换成 O”都合进了 `main`（PR #32、#33）；6c 的 MCP server 代码写完、本机验过，没有提交，没有部署。**

- **留出集的结果**在[计划文件](plan/phase-6-agent.md)“留出集做最终测试”那一项下面：O 18/24、A（基线）11/24，O 赢 4 个场景、平 4 个、没有输的（p 0.125）；对照 O 4/6、A 1/6。O 比开发集上的 56/60 低一截，弱在 app 类。判分每份一遍，主人的抽查没有做。
- **线上的 Agent 是最终配置 O**（镜像 `a2e5db3`，取舍在[设计 6b 的 5.8](design/6b-agent-iteration.md)）：概况、轮数提示、运维备注、提示词 v3、Tempo、Istio、MySQL、`podstat`。
- **MCP server**（[设计 6c](design/6c-mcp-server.md)，[ADR-0065](adr/0065-mcp-server-thin-adapter.md)，主人定了六件事都按建议）：适配层 `services/agent/internal/mcpserver`，`serve` 多了 `/mcp`（无状态的 Streamable HTTP），另有 `agent mcp`（stdio）。agent 模块的 `make lint test` 过了；本机用 `agent mcp` 对着集群的 Prometheus 走了初始化、列工具、调 `prom_alerts`。实现时定下的在设计 8.1。
- **没有提交**：分支 `phase-6c-mcp`（从 `main` 开的）。新文件：`services/agent/internal/mcpserver/`、`services/agent/cmd/agent/mcp.go`、设计 6c、ADR-0065。改了：`services/agent/cmd/agent/{main.go,serve.go,serve_test.go}`、`services/agent/go.{mod,sum}`、`go.work.sum`、`docs/adr/README.md`、`docs/infra/versions.md`、计划文件、本文件、`docs/progress/phase-6.md`。
- **没有部署**：集群里的 Agent 还没有 `/mcp`。Agent 的 webhook 仍然关着。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-19 约 07:30 UTC 被改写之前的那一版）

- 12-19：合并 PR #32；

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-19 约 07:00 UTC 被改写之前的那一版）

**写于 2026-12-19 约 05:30 UTC。留出集跑完、判分、汇总了；阶段 6 计划里必须做的到此做完。**

- **留出集的结果**在[计划文件](plan/phase-6-agent.md)“留出集做最终测试”那一项下面：8 个没见过的场景各 3 遍，O 18/24、A（基线）11/24；O 赢 4 个场景、平 4 个、没有输的，p 0.125（8 个场景能到的最小值）。对照 O 4/6、A 1/6。
- **要打的折扣**：O 在开发集上是 56/60，留出集 75%，低了一截，弱在 app 类（`s012` 一次都没中）；判分每份一遍，主人的抽查没有做；O 的对照有 2 份把已经结束的事报成了结论。
- **过程**：00:30 到 04:57 UTC，10 项都是 `recovered`、60 份报告、对账差异 0；压测停了，集群没有残留。诊断 2.31 美元，判分 0.10 美元。DeepSeek 前后都查过，没有换版本。记录备份在 NAS 的 `~/oppenheimer-backup/2026-12-19/`。
- **提交**：都提交并推送了，PR #32（`phase-6b-holdout`）CI 全过，12-19 合进了 `main`。工作区是干净的。
- 线上的 Agent 还是 `2ad4fab`，没有部署检索和新观测。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-19 约 00:45 UTC 被改写之前的那一版）

**写于 2026-12-18 约 14:00 UTC。R3 跑完、判分、汇总了；最终配置主人定了 O（F 加新观测）。**

- **R3 的结果**在[计划文件](plan/phase-6-agent.md) R3 那一项的第 8 条：F 56/60、O 56/60、B 54/60、S 47/60，对照都是 6/6。B、S 不满足登记的条件，O 满足，**选 O，检索不进最终配置**。
- **结论要打折扣**：R2 里拿不下的 `s006`、`s007`，这一轮 F 自己就是 3/3（R2 是 0/3、1/3），这不是配置的效果，也不是 Agent 变好了（12-18 查的，计划文件 R3 第 9 条）：`s006` 是故障这一次的表现不一样，`s007` 是线索多了几行加上运气。新观测在 `s007` 上起了作用（O、B 6 份都用上了那条证据），`s006` 上用不着。O 入选的理由是“不变差、便宜一成、在一个场景上给出直接的证据”，不是“提高了命中率”。
- **补跑**（12-18 09:30 到 13:32 UTC）：剩下的 5 个场景都是 `recovered`、各 12 份报告；压测停了，集群没有残留；DeepSeek 没有换版本（12-14 之后没有新条目），两天的可以合。诊断 10.65 美元，判分 0.33 美元。记录备份在 NAS 的 `~/oppenheimer-backup/2026-12-18/`。
- **稳态检查加了重试**：`scripts/cluster/chaos-run.sh` 的 `check_steady` 没过时等 `CHAOS_STEADY_RETRY_WAIT`（120 秒）再查，最多再查 `CHAOS_STEADY_RETRIES`（3）次。shellcheck 和 dry-run 过了；补跑时没有触发。
- **12-17 那约 29 个 503**查到了存储一侧（计划文件 R3 第 7 条）：MySQL 半同步等应答超时、Redis 的 AOF 刷盘延迟、三台虚拟机的磁盘写延迟同时出现，约一分钟；推断是宿主机那块共用的 NVMe 卡了几秒，**没有证实**。
- **检索为什么差**（计划文件 R3 第 12 条）：没有找到“文档把结论带偏”的证据；S 丢的 9 次里 7 次在网络类（7/15，F 是 14/15），看得见的代价是每份少做约一成观测。在 O 上加检索（就是 B）没有好处，先不动。
- **`s006` 改了场景并验证过了**（内存压力改成 40 秒匀速涨；12-18 14:25 到 15:28 UTC 带负载注入 3 次，三次都在被杀之前采到了定位要用的证据，计划文件 R3 第 11 条）。它现在可以用来比配置，R2、R3 里它的数不能和以后的比。
- **提交**：都提交并推送了，PR #31 12-19 合进了 `main`，工作区是干净的。
- 线上的 Agent 还是 `2ad4fab`，没有部署检索和新观测。**`deepseek-flash` 12-14 换过版本，跨轮次的绝对数不能比**。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-18 约 14:00 UTC 被改写之前的那一版）

**写于 2026-12-17 约 23:30 UTC。R3 跑了 22 个场景里的 17 个就停了，剩 5 个主人定了 12-18 补跑；还没有判分。**

- **R3 停在第 18 个场景注入之前**（过程在[计划文件](plan/phase-6-agent.md) R3 那一项）：12-17 16:49 UTC `s019` 注入前的稳态检查没过，脚本按设计停了，没有注入。原因是 16:47 前后约一分钟下单接口出了约 29 个 503，5 分钟错误率 0.21%，超过允许的 0.1%，下一次采样就回到 0。当时没有故障在注入，也没有 Pod 重启，**这些 503 从哪来没有查清**。
- **做完的 17 个**：`c001 s030 s022 s016 s002 s031 s006 s020 s025 s021 s005 s008 s001 s004 s024 s007 c002`，各 12 份报告，都没有 `problems`。对照搭对了（`c001` 之后的冒烟：O、B 的概况都有新观测那一节，F、S 没有；F、O 没有调文档工具）。**没有判分、没有汇总**，等 22 个齐了一起做。
- **没跑的 5 个**：`s019 s017 s011 s003 s009`。`chaos/eval/runs/r3-v1/s019/state` 是 `failed-inject`，`agent-eval.sh run` 续跑时会重做它，`recovered` 的会跳过。
- **收尾都做了**：压测 16:50 UTC 停了，三个备份的 CronJob 恢复了，12-17 19:00 到 20:00 UTC 的备份照常跑完（不用补）；集群里没有残留的故障对象，Pod 都正常，只有 Watchdog 在响。
- **开跑前检查**（12-17 08:24 UTC）：`podstat` 一天的底数没有碰到阈值，阈值不改（[设计 8.2](design/6b-pod-stats.md)）；DeepSeek 12-14 之后没有换版本（V4.1-Flash-1214）。
- **没有提交的**：`docs/PROGRESS.md`、`docs/design/6b-pod-stats.md`、`docs/plan/phase-6-agent.md`、`docs/progress/phase-6.md`、`docs/progress/plan-changes.md`，都只是文档。
- 线上的 Agent 还是 `2ad4fab`，没有部署检索和新观测。**`deepseek-flash` 12-14 换过版本，跨轮次的绝对数不能比**。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-17 约 23:30 UTC 被改写之前的那一版）

**写于 2026-12-16 约 04:50 UTC。检索和“补观测”都写完了，已提交并推送到 PR #31；`podstat` 部署到集群了。下一步是 12-17 的 R3。**

- **代码**（[设计](design/6b-knowledge-tool.md)，实现时定下的在 5.1）：`retrieval/corpus`（载入语料）、`services/agent/internal/tool/knowledge`（`knowledge_search`、`knowledge_read`）、只引用文档的证据由 `report.Validate` 打回、评测的工具组 `knowledge`、`agent-eval.sh` 自动导出 2026-11-24 的快照。全部模块的 lint 过了，`retrieval` 和 `services/agent` 的测试过了；CI 的结果看 PR #31。
- **试用**（[设计 6.1](design/6b-knowledge-tool.md)，五个只读的问题，$0.141）：都会去查，查询都带中文关键词，没有把文档当成结论，工具说明不用改。R3 里要盯一件事：有一题查了 15 次文档、用满了轮数。
- **试用里说“夜间备份的 CronJob 坏了”是误诊**：是关机和 R2 期间的暂停造成的，三个 CronJob 现在都没有暂停。12-16 19:00 到 20:00 UTC 是开机后第一次照常跑，之后看一眼 `kubectl -n mysql get cronjob` 的 LAST SCHEDULE。
- **“补观测”部署好了**（12-16 04:38 UTC，`monitoring` 里的 DaemonSet `podstat`，镜像 `agent:7e01388`）：代码已提交并推送，CI 全过；部署后的核对在[设计 8.2](design/6b-pod-stats.md)，权限、路径、标签都对。R3 之前不配告警。OrbStack 的虚拟机部署时有几分钟连不上局域网，推镜像超时，后来自己好了，原因没有查清。
- **没有部署到线上**：集群里的 Agent 还是 `2ad4fab`，镜像里没有 `docs/`。
- R2 的结果在[计划文件](plan/phase-6-agent.md) R2 那一项：K 47/60、F 53/60，最终配置暂定 F。**`deepseek-flash` 12-14 换过版本，跨轮次的绝对数不能比**，每一轮都要带参照变体。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-16 约 04:15 UTC 被改写之前的那一版）

**写于 2026-12-16 约 01:30 UTC。检索接进 Agent 的代码写完了，没有提交；小规模试用在等低谷价。**

- **做了什么**（[设计](design/6b-knowledge-tool.md)，实现时定下的在 5.1）：`retrieval/corpus`（载入语料）、`services/agent/internal/tool/knowledge`（`knowledge_search`、`knowledge_read`）、只引用文档的证据由 `report.Validate` 打回、评测的工具组 `knowledge`、`agent-eval.sh` 自动导出 2026-11-24 的快照。全部模块的 lint 过了，`retrieval` 和 `services/agent` 的测试过了，CI 没有跑。
- **试用**：`tmp/agent-eval/knowledge-trial/run.sh go`（不入库）在后台等到 04:00 UTC 再跑五个只读的问题，不注入故障，约 $0.2。结果在同目录的 `out/<1 到 5>/`。看三件事：会不会去查、查询带不带中文关键词、有没有把文档当成结论。会话断了就重跑这条命令（先删掉 `out/`）。
- **没有部署到线上**：集群里的 Agent 还是 `2ad4fab`，镜像里没有 `docs/`。
- R2 的结果在[计划文件](plan/phase-6-agent.md) R2 那一项：K 47/60、F 53/60，最终配置暂定 F。**`deepseek-flash` 12-14 换过版本，跨轮次的绝对数不能比**，每一轮都要带参照变体。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-16 约 01:30 UTC 被改写之前的那一版）

**写于 2026-12-16 约 00:30 UTC。R2 跑完、判分、读完了。**

- **结果**：K 47/60、V 44/60、T 45/60、F 53/60。F 对 K 没有显出差别（4 比 1，p=0.375）；按登记的规矩（命中和费用）留出集的最终配置选 F。全文在[计划文件](plan/phase-6-agent.md) R2 那一项的结果，按场景的在 `chaos/eval/notes/r2-results.md`（主人盲测前不读）。
- **两轮之间模型换了版本**：`deepseek-flash` 2026-12-14 从 V4.1-Flash-1017 换成 1214，同一个 K 从 57% 变成 78%。R1 和 R2 的绝对数不能比，以后每一轮都要带参照变体。判分器重判过 R1 的 A、K，没有漂移。
- **R2 之后做的两件（12-16）**：停电留下的 3 个卡住的占用清掉了（经过在 [runbooks/node-reboot.md](runbooks/node-reboot.md) 12-06 停电那一条）；`mysql_inspect` 认 Pod 名了（设计 6b 的 5.6），`tmp/agent-eval/agent` 是改完之后重建的，留出集直接用它。
- 22 个场景都是 recovered，压测停了，三个备份的 CronJob 恢复了并补了一份，没有 Pod 被 OOM 杀。记录在 NAS 的 `~/oppenheimer-backup/2026-12-16/`（里面多出来的 `._*` 是 macOS 打包带的，没有用）。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-16 约 00:30 UTC 被改写之前的那一版）

**写于 2026-12-15 约 12:45 UTC，停机 8 天后开机恢复完。** R2 定在当晚跑：补完 MySQL 备份、告警消掉之后启动，到没到注入那一步看 `tail tmp/agent-eval/r2-launch.log`。

- 照 [runbooks/planned-shutdown.md](runbooks/planned-shutdown.md) 的“开机之后”做完了，没有要重建或重做全量的。经过在 [runbooks/node-reboot.md](runbooks/node-reboot.md) 的“历史”。手工跑的 `recon-daily` 差异 0，探针每分钟 60 次全部成功。
- **新发现：停机超过 7 天，Kafka 的消费位点会过期**（`offsets.retention.minutes` 默认 7 天），`orderindex` 因此从头重放了 8246 万条，12 分钟追平，没有写坏数据。手册补了这一步和半同步“有写入才翻回 ON”。
- R2 要的东西都在：`tmp/agent-eval/r2-launch.sh`（不入库，NAS 有备份）、评测的二进制 `tmp/agent-eval/agent`（12-07 构建，带三组工具）。启动参数是“起压测的时刻、开始注入的时刻、SKU 起点”。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-15 约 13:00 UTC 被改写之前的那一版）

**写于 2026-12-07 约 07:00 UTC，整机关机之前。** 主人要离开好几天，集群、NAS、Mac mini 都关机。**R2 没有跑**。

- **R2 的启动脚本 06:25 UTC 停掉了**，当时还在等 09:30，没有碰过集群（没有起压测、没有备 SKU、没有暂停 CronJob、没有 `r2-v1` 的运行目录）。R2 的设计、清单、提示词 v3、三组工具都在，回来后重新定时间就能跑：`tmp/agent-eval/r2-launch.sh`（不入库，NAS 上有备份），参数是“起压测的时刻、开始注入的时刻、SKU 起点”，上次是 `all 2026-12-07T09:30:00Z 2026-12-07T10:00:30Z 14146`。评测的二进制 `tmp/agent-eval/agent` 是 12-07 构建的（带三组工具）。
- **照 [runbooks/planned-shutdown.md](runbooks/planned-shutdown.md) 做了关机前的第 1 到 4 步**（第一次照着做）：探针停了，五个服务缩到 0；三组 MySQL 主从的 `gtid_executed` 隔 40 秒两遍不变、主从相同；cdc 两条管道的位点和它读的从库相同；不入库的数据备份到 NAS。第 5 步（关机）主人自己做。
- **手册里有一处不对，改了**：gateway 和 order 有 KEDA 的 ScaledObject（最少 2 个副本），直接 `kubectl scale` 到 0 会在一分钟内被拉回去（这次就是这样，订单库多写了几十个事务才发现）。要先给两个 ScaledObject 加注解 `autoscaling.keda.sh/paused-replicas=0`，开机后去掉。**这个注解现在在集群上，没有入库。**
- **备份**：NAS 的 `~/oppenheimer-backup/2026-12-07/`（`ssh nas`），`tmp/`、`chaos/eval/{runs,history,agree}`、`chaos/runs`，40299 个文件、6791878917 字节，两边一致。`.env` 和 kubeconfig 不在里面。
- 留出集的 8 个场景按定义查过有没有“提问时还没有症状”的：只有 `s013` 卡在边上（计划 R2 的第 4 条）。
- 之前做完并推送的：三组工具（`tempo`、`istio`、`mysql`，设计 6b 的 5.4 到 5.6；`mysql` 和 `tempo` 在评测脚本里只做过 dry-run）、提示词 v3（出处在 `chaos/eval/notes/v3-rules.md`）、R1 记录的两处更正、R2 的设计（计划里 R2 那一项的八条、设计 6b 的 5.7）。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-07 约 07:00 UTC 被改写之前的那一版）

**写于 2026-12-07 约 02:20 UTC。** 这次会话到现在：R1 的核对、判分、读结果；备份到 NAS；Tempo 工具；修 Tempo 的块列表并补告警；Istio 的六种资源和 ClusterRole；MySQL 只读工具和它的账号；提示词 v3；R2 的设计和启动（都已提交并推送）。

- **三组工具都在评测里可以单独打开**：`tempo`、`istio`、`mysql`（变体清单的 `tool_groups`）。取舍和各自知道的缺口在设计 6b 的 5.4、5.5、5.6。`mysql` 和 `tempo` 两组在评测脚本里只做过 dry-run，没有真跑过一轮。
- **提示词 v3**：`chaos/eval/variants/system-v3.md`，v2 加三处，出处在 `chaos/eval/notes/v3-rules.md`。
- **R1 的记录里更正了两处**（`chaos/eval/notes/r1-results.md`）：原来记成“用法的事”的两个场景，一个是提问时故障还没有症状（评测流程的事，R2 里给它加 soak），一个是堆的对比间隔太短。汇总的数没有变。
- **R2 定了并且挂起来了**（计划里 R2 那一项的八条、设计 6b 的 5.7）：四个变体 K、V（只换 v3）、T（只加三组工具）、F（都加），都是 `deepseek-flash`，清单 `chaos/eval/variants/r2-v1.json`，轮次名 `r2-v1`。模型这一维这一轮不放（`deepseek-v4-pro` 被官方路由到 `deepseek-flash`，主人没有 Anthropic 的 key）。`s008` 加了 `soak: 30m`、duration 改成 60m。
- **R2 的启动脚本在后台等着**：`tmp/agent-eval/r2-launch.sh`（不入库），进程号在 `tmp/agent-eval/r2-launch.pid`，日志 `tmp/agent-eval/r2-launch.log`。09:30 UTC 检查、备 SKU（14146 起 40 个）、起 14 小时稳态压测、暂停三个备份的 CronJob；10:00 之后先跑 `c001`，12 份报告不齐、端口转发出错或 Loki 超时率过一成就不往下注入；跑完停压测、恢复 CronJob 并补备份。评测的二进制 `tmp/agent-eval/agent` 是 12-07 重新构建的（带三组工具）。**压测在跑的时候不在本机跑测试、lint、构建。**
- 造锁的注入在 `mysql_inspect` 里长什么样核对过了：是数据库 Pod 里本机的 root 会话、普通的 SQL，没有注入工具的记号；外来的会话拿着锁就是要找的原因本身，不算泄露。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-07 约 02:10 UTC 被改写之前的那一版；它自己写的“约 02:30”是估错的，实际约 01:50）

**写于 2026-12-07 约 02:30 UTC。** 这次会话到现在：R1 的核对、判分、读结果；备份到 NAS；Tempo 工具；修 Tempo 的块列表并补告警；Istio 的六种资源和 ClusterRole；MySQL 只读工具和它的账号（到这里都已提交并推送，最后是 `3dbdaa0`）；提示词 v3 和 R2 的设计（没有提交）。

- **三组工具都在评测里可以单独打开**：`tempo`、`istio`、`mysql`（变体清单的 `tool_groups`）。取舍和各自知道的缺口在设计 6b 的 5.4、5.5、5.6。`mysql` 和 `tempo` 两组在评测脚本里只做过 dry-run，没有真跑过一轮。
- **提示词 v3**：`chaos/eval/variants/system-v3.md`，v2 加三处，出处在 `chaos/eval/notes/v3-rules.md`。
- **R1 的记录里更正了两处**（`chaos/eval/notes/r1-results.md`）：原来记成“用法的事”的两个场景，一个是提问时故障还没有症状（评测流程的事，R2 里给它加 soak），一个是堆的对比间隔太短。汇总的数没有变。
- **R2 的做法登记了**（计划里 R2 那一项的七条、设计 6b 的 5.7、`docs/progress/plan-changes.md`）：四个变体 K、F、P、FP，清单 `chaos/eval/variants/r2-v1.json`（dry-run 过）。和原来计划的“每样工具一个变体”不一样，等主人定。
- 造锁的注入在 `mysql_inspect` 里长什么样核对过了：是数据库 Pod 里本机的 root 会话、普通的 SQL，没有注入工具的记号；外来的会话拿着锁就是要找的原因本身，不算泄露。
- **没有提交的改动**：`chaos/eval/variants/{system-v3.md,r2-v1.json}`、`chaos/eval/notes/{v3-rules.md,r1-results.md}`、`docs/` 下的计划、设计、进度、计划变更。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-07 约 02:30 UTC 被改写之前的那一版）

**写于 2026-12-07 约 01:40 UTC。** 这次会话：R1 的核对、判分、读结果；备份到 NAS；Tempo 工具；修 Tempo 的块列表并补告警；Kubernetes 工具加 Istio 的六种资源并下发 ClusterRole（到这里都已提交，最后是 `190c026`，CI 全过）；MySQL 只读工具和它的账号（没有提交）。

- **R1 的结果**在[计划文件 R1 的最后一段](plan/phase-6-agent.md)：K 对 A 命中 34/60 对 21/60，按场景 10 胜 1 负 9 平（符号检验 p=0.012，置换检验 p=0.058）；涨的那一块几乎都是概况带来的；还没解决的场景 7 个，各差什么在 `chaos/eval/notes/r1-results.md`（盲测前不读）。
- **Tempo 的两个工具写完了**（`services/agent/internal/tool/tempo`：`tempo_search`、`tempo_trace`），Opus 子 Agent 写、主会话读过并验收：`make lint test MODULES=$PWD/services/agent` 通过。评测里是可选的工具组（变体清单写 `"tool_groups": ["tempo"]`），不写的变体行为不变；`scripts/cluster/agent-eval.sh` 在有变体点了它时才起 Tempo 的端口转发（主会话改的，dry-run 看过，没有真跑过）。取舍在[设计 6b 的 5.4](design/6b-agent-iteration.md)。
- **在真的故障数据上看过**：R1 里 `s019` 时段的链路，`tempo_trace` 直接标出调用方 3000 毫秒、被调方 5.7 毫秒的那一对。证据拿得到；模型用不用得上要 R2 量。
- **Tempo 在集群上的故障修了（主人 12-07 同意）**：停电时写到一半的一个空块让块列表的轮询一直失败，落盘的链路约 15.5 小时搜不到、压缩和过期清理停着。空块挪到卷里的 `broken-20261206/`，00:04 UTC 恢复。补了告警 `TempoBlocklistPollFailing`（规则测试通过，已下发到集群）和 [runbooks/tempo.md](runbooks/tempo.md)，[node-reboot.md](runbooks/node-reboot.md) 的停电记录里加了这一件。
- **备份到 NAS 了**：`~/oppenheimer-backup/2026-12-06/`（`ssh nas`），30944 个文件：`chaos/eval/runs/`（含 R1 和判分）、`chaos/eval/agree/`、`chaos/runs/`、`tmp/agent-eval/` 的日志；R1 的 16292 个文件逐个校验和一致。`.env` 不在里面。
- **Kubernetes 的工具加了 Istio 的六种资源**（已提交）：线上默认关（`-kube-mesh-kinds`），评测里是工具组 `istio`；ClusterRole 已下发并核对。取舍在[设计 6b 的 5.5](design/6b-agent-iteration.md)。
- **MySQL 只读工具 `mysql_inspect` 写完并验收了**（`services/agent/internal/tool/mysql/`，Opus 子 Agent 写，主会话读过语句、调用路径和死锁的裁剪）：五种固定的视图（会话、打开的事务、锁等待、最近一次死锁、复制状态），不接受 SQL。`make lint test MODULES=$PWD/services/agent` 通过，集成测试在本机 MySQL 9.7.4 上真的造锁和死锁。评测里是工具组 `mysql`。取舍和知道的缺口在[设计 6b 的 5.6](design/6b-agent-iteration.md)。
- **MySQL 的只读账号建了（主人 12-07 同意）**：`scripts/cluster/monitoring.sh agentmysql`，三个主库上各一个 `agent`@`%`，密码在 Secret `monitoring/agent-mysql-auth`。没有业务库的权限（实测被拒）。没有动 MySQL 的 chart，没有重启 Pod。
- **评测脚本接了 `mysql` 组**（`agent-eval.sh`：三组主库的端口转发 13306 到 13308，密码经环境变量 `MYSQL_AGENT_PASSWORD`），只做了 dry-run。
- **没有提交的改动**：`services/agent/internal/tool/mysql/`（新建）、`services/agent/cmd/agent/{eval,eval_test,serve,tool}.go`、`services/agent/internal/eval/variants{,_test}.go`、`services/agent/go.{mod,sum}`、`scripts/cluster/{monitoring,agent-eval}.sh`、`docs/` 下的计划、设计、进度。
- `tmp/agent-eval/agent` 还是 R1 用的那个二进制（不带 Tempo 工具）；跑带 Tempo 的轮次之前要 `agent-eval.sh build`（压测起来之前做）。
- 仍然成立的约定：留出集 8 个场景（s012、s013、s018、s023、s026、s029、s032、s033）的 Agent 记录主会话不读；`chaos/eval/` 主人盲测前不读，给主人的只有场景编号和汇总的数；提示词的规则和概况的内容不写任何场景里的组件名、指标名、数值，每加一条在 `chaos/eval/notes/` 里记出处。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-07 约 01:40 UTC 被改写之前的那一版）

**写于 2026-12-07 约 01:30 UTC。** 这次会话：R1 的核对、判分、读结果；备份到 NAS；写 Tempo 工具；修了 Tempo 在集群上的一个故障并补了告警（到这里都已提交，最后是 `d567b2c`，CI 全过）；给 Kubernetes 的工具加了 Istio 的六种资源并下发了 ClusterRole（没有提交）。

- **R1 的结果**在[计划文件 R1 的最后一段](plan/phase-6-agent.md)：K 对 A 命中 34/60 对 21/60，按场景 10 胜 1 负 9 平（符号检验 p=0.012，置换检验 p=0.058）；涨的那一块几乎都是概况带来的；还没解决的场景 7 个，各差什么在 `chaos/eval/notes/r1-results.md`（盲测前不读）。
- **Tempo 的两个工具写完了**（`services/agent/internal/tool/tempo`：`tempo_search`、`tempo_trace`），Opus 子 Agent 写、主会话读过并验收：`make lint test MODULES=$PWD/services/agent` 通过。评测里是可选的工具组（变体清单写 `"tool_groups": ["tempo"]`），不写的变体行为不变；`scripts/cluster/agent-eval.sh` 在有变体点了它时才起 Tempo 的端口转发（主会话改的，dry-run 看过，没有真跑过）。取舍在[设计 6b 的 5.4](design/6b-agent-iteration.md)。
- **在真的故障数据上看过**：R1 里 `s019` 时段的链路，`tempo_trace` 直接标出调用方 3000 毫秒、被调方 5.7 毫秒的那一对。证据拿得到；模型用不用得上要 R2 量。
- **Tempo 在集群上的故障修了（主人 12-07 同意）**：停电时写到一半的一个空块让块列表的轮询一直失败，落盘的链路约 15.5 小时搜不到、压缩和过期清理停着。空块挪到卷里的 `broken-20261206/`，00:04 UTC 恢复。补了告警 `TempoBlocklistPollFailing`（规则测试通过，已下发到集群）和 [runbooks/tempo.md](runbooks/tempo.md)，[node-reboot.md](runbooks/node-reboot.md) 的停电记录里加了这一件。
- **备份到 NAS 了**：`~/oppenheimer-backup/2026-12-06/`（`ssh nas`），30944 个文件：`chaos/eval/runs/`（含 R1 和判分）、`chaos/eval/agree/`、`chaos/runs/`、`tmp/agent-eval/` 的日志；R1 的 16292 个文件逐个校验和一致。`.env` 不在里面。
- **Kubernetes 的工具加了 Istio 的六种资源**（VirtualService、DestinationRule、Sidecar、EnvoyFilter、PeerAuthentication、AuthorizationPolicy；`internal/tool/kube/mesh.go`），Opus 子 Agent 写、主会话读过接线和脱敏的部分并验收，`make lint test MODULES=$PWD/services/agent` 通过。线上默认关（`-kube-mesh-kinds`）；评测里是工具组 `istio`（变体清单写 `"tool_groups": ["istio"]`），替换同名的 `kube_*`。这几种对象不给模型看 labels 和 annotations。取舍在[设计 6b 的 5.5](design/6b-agent-iteration.md)。
- **Agent 的 ClusterRole 下发了（主人 12-07 同意）**：多了这六种的只读，只 apply 了那一个 ClusterRole；用 Agent 的身份核对过读得到、写不了、secrets 和 configmaps 仍然读不了。线上的 Agent 没有换镜像，行为没有变。
- **没有提交的改动**：`services/agent/internal/tool/kube/`（`mesh.go`、`mesh_test.go` 新建，另改了七个文件）、`services/agent/cmd/agent/{eval,eval_test,serve,tool}.go`、`services/agent/internal/eval/variants{,_test}.go`、`deploy/cluster/monitoring/agent.yaml`、`docs/` 下的计划、设计、进度。
- `tmp/agent-eval/agent` 还是 R1 用的那个二进制（不带 Tempo 工具）；跑带 Tempo 的轮次之前要 `agent-eval.sh build`（压测起来之前做）。
- 仍然成立的约定：留出集 8 个场景（s012、s013、s018、s023、s026、s029、s032、s033）的 Agent 记录主会话不读；`chaos/eval/` 主人盲测前不读，给主人的只有场景编号和汇总的数；提示词的规则和概况的内容不写任何场景里的组件名、指标名、数值，每加一条在 `chaos/eval/notes/` 里记出处。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-07 约 01:30 UTC 被改写之前的那一版）

**写于 2026-12-07 约 00:45 UTC。** 这次会话：R1 的核对、判分、读结果（已提交 `5268dce`）；备份到 NAS；写 Tempo 工具；修了 Tempo 在集群上的一个故障并补了告警。

- **R1 的结果**在[计划文件 R1 的最后一段](plan/phase-6-agent.md)：K 对 A 命中 34/60 对 21/60，按场景 10 胜 1 负 9 平（符号检验 p=0.012，置换检验 p=0.058）；涨的那一块几乎都是概况带来的；还没解决的场景 7 个，各差什么在 `chaos/eval/notes/r1-results.md`（盲测前不读）。
- **Tempo 的两个工具写完了**（`services/agent/internal/tool/tempo`：`tempo_search`、`tempo_trace`），Opus 子 Agent 写、主会话读过并验收：`make lint test MODULES=$PWD/services/agent` 通过。评测里是可选的工具组（变体清单写 `"tool_groups": ["tempo"]`），不写的变体行为不变；`scripts/cluster/agent-eval.sh` 在有变体点了它时才起 Tempo 的端口转发（主会话改的，dry-run 看过，没有真跑过）。取舍在[设计 6b 的 5.4](design/6b-agent-iteration.md)。
- **在真的故障数据上看过**：R1 里 `s019` 时段的链路，`tempo_trace` 直接标出调用方 3000 毫秒、被调方 5.7 毫秒的那一对。证据拿得到；模型用不用得上要 R2 量。
- **Tempo 在集群上的故障修了（主人 12-07 同意）**：停电时写到一半的一个空块让块列表的轮询一直失败，落盘的链路约 15.5 小时搜不到、压缩和过期清理停着。空块挪到卷里的 `broken-20261206/`，00:04 UTC 恢复。补了告警 `TempoBlocklistPollFailing`（规则测试通过，已下发到集群）和 [runbooks/tempo.md](runbooks/tempo.md)，[node-reboot.md](runbooks/node-reboot.md) 的停电记录里加了这一件。
- **备份到 NAS 了**：`~/oppenheimer-backup/2026-12-06/`（`ssh nas`），30944 个文件：`chaos/eval/runs/`（含 R1 和判分）、`chaos/eval/agree/`、`chaos/runs/`、`tmp/agent-eval/` 的日志；R1 的 16292 个文件逐个校验和一致。`.env` 不在里面。
- **没有提交的改动**：`services/agent/`（`internal/tool/tempo/` 新建，`cmd/agent/{eval,eval_test,serve,tool}.go`，`internal/eval/variants{,_test}.go`）、`scripts/cluster/agent-eval.sh`、`deploy/cluster/monitoring/rules/middleware.yaml` 和它的测试、`docs/runbooks/{tempo,README,node-reboot}.md`、`docs/` 下的计划、设计、进度、`chaos/eval/notes/r1-results.md`。
- `tmp/agent-eval/agent` 还是 R1 用的那个二进制（不带 Tempo 工具）；跑带 Tempo 的轮次之前要 `agent-eval.sh build`（压测起来之前做）。
- 仍然成立的约定：留出集 8 个场景（s012、s013、s018、s023、s026、s029、s032、s033）的 Agent 记录主会话不读；`chaos/eval/` 主人盲测前不读，给主人的只有场景编号和汇总的数；提示词的规则和概况的内容不写任何场景里的组件名、指标名、数值，每加一条在 `chaos/eval/notes/` 里记出处。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-07 约 00:40 UTC 被改写之前的那一版）

**写于 2026-12-06 约 23:40 UTC。** 这次会话核对了 R1、判分、汇总、读结果、写文档。没有动集群（只读），没有改代码，没有提交。

- **R1 正常跑完**（18:06 UTC，`done rc=0`）：22 项都是 `recovered`，264 次诊断都有报告；压测停了，备份的 CronJob 恢复了，运维备注删了，当晚三份备份和 `recon-daily` 都成功，告警只剩 Watchdog。
- **判分和汇总做了**（23:15 UTC，低谷价，judge v1 没有改，0.51 美元；诊断 6.69 美元）。汇总在 `chaos/eval/runs/r1-v1/report.md`（不入库）。
- **结果**（细的在[计划文件 R1 的最后一段](plan/phase-6-agent.md)）：
  - K 对 A：命中 34/60 对 21/60，多数命中的场景 13 个对 7 个；按场景 K 赢 10、A 赢 1、平 9，符号检验 p=0.012，置换检验 p=0.058（一个过线、一个差一点，照实写的）。
  - 三件不该变坏的都没有变坏：截断 72% → 0，“高”把握的命中 5/6 → 16/16，每次费用贵 15%。对照场景（没有故障）A 答对 2/6，K 是 6/6。
  - 涨的那一块几乎都是概况带来的（K 对 K0 是 8 比 1；K0 和 A 的命中一样，只是不截断了）。单给运维备注（N）没有涨，方向是略差，没有到显著。
  - 四个变体都没中的场景还有 6 个（`s006`、`s007`、`s008`、`s009`、`s019`、`s025`）；K 比 A 差的只有 `s022`。
- **补工具的次序核对了**（计划文件“按 R1 之后还缺什么证据补工具”那一项）：7 个没解决的场景里 MySQL 只读工具对着 2 个、Tempo 对着 1 个、2 个是用法的事、2 个现有清单里的工具帮不上。按场景的在 `chaos/eval/notes/r1-results.md`（盲测前不读）。
- **Loki 在 R1 里又被 OOM 杀了一次**（16:21 UTC，`s011` 的诊断阶段，约 20 秒恢复，只让一次查询超时，`s011` 留在统计里）。嫌疑是窗口远大于步长的 `count_over_time`，没有证实，要在发压时重放来量：[设计 6b 的 5.3](design/6b-agent-iteration.md)。
- **第一次在真集群上走的路径都通了**：闸（22 个场景都等到干净）、pending 多等、soak、压测脚本写删备注。`loki_query` 的超时 2826 次里 2 次；另有 14% 被 1 GB 的字节上限拒绝。
- **没有提交的改动**（都是文档）：`docs/PROGRESS.md`、`docs/progress/phase-6.md`、`docs/plan/phase-6-agent.md`、`docs/design/6b-agent-iteration.md`、`chaos/eval/notes/r1-results.md`。
- 判分的日志和汇总的原始输出在 `tmp/agent-eval/r1-judge.log`、`tmp/agent-eval/r1-report.out`；`tmp/agent-eval/agent` 是 12-06 05:50 UTC 前后构建的（带 `loki_query` 的 unwrap 检查），和分支上的代码一致。
- 仍然成立的约定：留出集 8 个场景（s012、s013、s018、s023、s026、s029、s032、s033）的 Agent 记录主会话不读；`chaos/eval/` 主人盲测前不读，给主人的只有场景编号和汇总的数；提示词的规则和概况的内容不写任何场景里的组件名、指标名、数值，每加一条在 `chaos/eval/notes/` 里记出处。
- 不入库的数据 12-03 16:39 UTC 备份在 NAS 的 `~/oppenheimer-backup/2026-12-03/`（`ssh nas`）；**之后的都不在里面**：第二批判分输出、`chaos/eval/runs/r1-v1/`（R1 的全部记录和判分，重跑要一整天的压测）。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-06 约 23:00 UTC 被改写之前的那一版）

**写于 2026-12-06 约 04:10 UTC。** 这次会话写了 6b 的设计、主人确认后把 R1 之前的四步都做了。没有动集群（只读地查过告警和指标，用一个不注入的对照场景走通过一遍）。主人同意后提交、推送、开了 PR #31，部署了空的运维备注 ConfigMap，挂了 R1 第一晚的定时。

- **设计 6b 主人确认了**（第 7 节的八件事都按建议）：[design/6b-agent-iteration.md](design/6b-agent-iteration.md)。计划文件的 6b 各项照它重排了，记了计划变更。按场景的依据在 `chaos/eval/notes/6b-evidence.md`（盲测前不读）。
- **评测这边的四处写完了**：注入前的闸（`residual.json`）、Loki 的并发排队、pending 的告警多等、成对的置换检验；另有“没有故障”的对照场景（`c001`、`c002`，答案在 `chaos/eval/controls/`）和按残留分层的汇总表。
- **Agent 这边的四样写完了**，都做成变体清单里的开关，线上的行为没有变：运维备注（`ops_notes`）、开场的概况（`brief`，`internal/brief`）、轮数提示（`turn_notice`）、提示词 v2（`chaos/eval/variants/system-v2.md`）。R1 的变体清单是 `chaos/eval/variants/r1-v1.json`。
- **验证**：`make lint test MODULES=$PWD/services/agent` 通过（0 问题，17 个包）。在空闲的集群上用 `c001` 只读地走通了编排、判分、汇总（`chaos/eval/runs/smoke-6b-3/`，两个参赛者，约 5 美分）；走通时修了一处（脚本没有把清单引用的提示词文件复制到这一轮的目录）。实现时定下的、和设计不一样的、**没有在真集群上验过的路径**都在设计 5.1。
- **R1 正在跑**（主人 12-06 同意，并提出趁周末的低谷价当天一口气跑完）：09:19 UTC 起的后台进程（第三次起：04:16 那一次被 Loki 的 OOM 打断，05:52 那一次做完三项后被停电打断，见下两条），不依赖会话，`tmp/agent-eval/r1-launch.sh all`，进程号 `tmp/agent-eval/r1-all-launch.pid`，日志 `tmp/agent-eval/r1-nightall-launch.log`。14 小时稳态压测、40 个 SKU（14106 到 14145），22 项里前三项（`c001`、`s030`、`s022`）停电前已做完，预计 16:00 到 18:00 UTC 结束，跑完自己停压测。**跑的期间本机不跑测试、lint、构建。** 做法、顺序、怎么放弃在计划文件 6b“R1”那一项最后一段。
- **R1 第一次开跑时 Loki 被 Agent 的日志查询撑到 OOM**（基线那天也有过两次，当时没发现）。改了三处：Loki 单次查询最多读 1 GB、时限 30 秒、内存 3Gi（主人定的）；`loki_query` 拒绝不带分组的 `unwrap`（重放时发现只改 Loki 不够）。原因和量出来的数在[设计 6b 的 5.2](design/6b-agent-iteration.md)。被污染的那一轮在 `chaos/eval/runs/r1-v1-aborted-loki-oom`，不进统计。
- **12-06 07:10 UTC 停电**（集群三台和发压机一起，非正常关机，08:24 开机）。处理完了：三个 MySQL 从库重建（主人同意）、cdc 两条管道重做全量、`redis-gate-0` 的坏 AOF 挪开后重新同步、全量对账差异 0。经过在 [node-reboot.md 的“历史”](runbooks/node-reboot.md)。
- **三个 MySQL 备份的 CronJob 在 R1 期间是暂停的**（启动脚本做的，退出时自己恢复）。那个进程要是被强杀或者机器重启了，要手工恢复，命令在计划文件同一段。
- 开跑前手工补了三份 MySQL 备份、手工跑了一次全量对账（差异 0，12-06 的从库重建和 cdc 全量重做到这里核对完了），停机留下的告警都消了。
- 怎么分的工：评测侧的 Go 改动和概况包各一个 Opus 子 Agent，脚本和清单一个 Sonnet 子 Agent，都直接在这个工作区里做（改动没有提交，开不了 worktree），目录不重叠；循环、变体清单、命令行的接线、提示词是主会话写的。三份都读过 diff 验收了。
- 提交在 `phase-6b` 上（PR #31）；`tmp/` 下的启动脚本不入库。
- `tmp/agent-eval/agent` 是 12-06 03:49 UTC 用现在的代码重新构建的；`chaos/eval/runs/smoke-6b-{1,2,3}/` 是走通留下的（不入库，前两个是失败的尝试，可以删）。
- 仍然成立的约定：留出集 8 个场景（s012、s013、s018、s023、s026、s029、s032、s033）的 Agent 记录主会话不读；`chaos/eval/` 主人盲测前不读，给主人的只有场景编号和汇总的数；提示词的规则和概况的内容不写任何场景里的组件名、指标名、数值，每加一条在 `chaos/eval/notes/` 里记出处。
- 不入库的数据 12-03 16:39 UTC 备份在 NAS 的 `~/oppenheimer-backup/2026-12-03/`（`ssh nas`，tar 经 ssh；之后产生的第二批判分输出约 224K 不在里面）。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-06 约 04:10 UTC 被改写之前的那一版）

**写于 2026-12-06 约 03:50 UTC。** 这次会话只写了 6b 的提议，没有动代码，没有动集群（只读地看过一次告警）。

- **6b 先改什么、怎么量的提议写好了，等主人定**：[design/6b-agent-iteration.md](design/6b-agent-iteration.md)，第 7 节列了八件要定的事，每件有建议。主人可以读（只有编号和汇总的数）；按场景的依据在 `chaos/eval/notes/6b-evidence.md`（盲测前不读）。
- **提议的要点**：先修评测自己的四处（场景之间加闸、Loki 的并发排队、pending 的告警多等、成对的置换检验），再把四样便宜的改动合成一轮 R1 来量（运维备注、开场的概况、轮数提示、提示词的四条规则；变体 A、N、K、K0，各 3 遍），工具按 R1 之后还缺什么证据补（Tempo、Istio 的类型、MySQL、检索）。
- **这次从基线的 180 次记录里新数出来的**（设计第 1 节，计划文件 6b 第一项下面也有一句）：把压测当成故障有一半是评测环境造成的；13/20 个场景开始诊断时有前面场景的 SLO 告警在响；轮数不是瓶颈；9 个参赛者并发把 Loki 的超时从 2% 推到 14%。
- 计划文件只在 6b 开头加了“提议”这一项（没有勾），别的项的次序没有动，等主人定了再重排并记计划变更。
- **没有提交的**：`docs/design/6b-agent-iteration.md`、`chaos/eval/notes/6b-evidence.md`（都是新增）、`docs/plan/phase-6-agent.md`、`docs/progress/phase-6.md`、`docs/progress/plan-changes.md`、本文件。之前的在 `phase-6b` 的 `2f38abb`，没有推。
- 搬家后的恢复（订单库 0 的从库重建、cdc 的 `order-0` 全量重做、缓存主库挪回、半同步恢复）是上一次会话做的，记在 [progress/phase-6.md](progress/phase-6.md) 最上面和 [runbooks/node-reboot.md](runbooks/node-reboot.md)。
- 仍然成立的约定：留出集 8 个场景（s012、s013、s018、s023、s026、s029、s032、s033）的 Agent 记录主会话不读；`chaos/eval/` 主人盲测前不读，给主人的只有场景编号和汇总的数。评测怎么跑见 ADR-0062，实现上的局限在设计 6a 的 5.1。
- 不入库的数据 12-03 16:39 UTC 备份在 NAS 的 `~/oppenheimer-backup/2026-12-03/`（`ssh nas`，tar 经 ssh；之后产生的第二批判分输出约 224K 不在里面）。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-06 约 03:50 UTC 被改写之前的那一版）

**写于 2026-12-06 约 03:30 UTC。** 这次会话做了搬家之后的集群核对和修复，6a 收尾，6b 还没有动。

- **搬家后设备都开机了，集群核对完。** 停机是 12-03 16:50 UTC 到 12-06 02:20 UTC（2 天 9 小时，比原来说的 12-04 02:30 早）。宿主机和三台虚拟机都是正常关机（系统日志核对过），网段没变，节点、Kafka、Redis、五个服务自己恢复了。经过、判断方法和三件没有自己恢复的事写在 [runbooks/node-reboot.md](runbooks/node-reboot.md) 的“历史”和常见原因 6、7。
- **订单库 0 的从库重建了**（主人同意）：`mysql-order-0-1` 关机时比主库少收 1 个事务，主库的 binlog 只留 1 天、停机期间过期，开机即被清掉，从库报 1236 接不上。删 PVC 重新 CLONE，不到 100 秒就绪。主库的数据没有丢。
- **cdc 的 `order-0` 管道重做了全量**（主人同意）：它的位点同样落在被清掉的那个事务之前，主库上也没有了，“临时换源”不可用。`-reset-checkpoint` 第一次在集群里执行，做法和耗时在 [runbooks/cdc.md](runbooks/cdc.md) 的“历史”。1107 万行 8 分 14 秒读完，下游追平；之后 `recon-check.sh`（12-03 16:00 到 12-06 02:50）通过，逐行对账差异 0。
- **缓存 Redis 的主库挪回三个节点各一个**（主人同意）：开机后 2、4 都在 `k3s-agent-2`，在 `redis-cache-3` 上 `CLUSTER FAILOVER` 一次，现在是 3、4、5。
- **三组 MySQL 的半同步开机后都是 OFF**，各跑一次 `semisync.sh apply` 恢复；为什么整机重启后不自己回来没有查（runbook 常见原因 6 里有一个没证实的推断）。
- **6a 收尾了**：PR #28 主人 12-06 合进了 `main`；只剩的“主人抽查判分器”主人定了推后（见下）。基线和判分器两批校验的结果在[计划文件](plan/phase-6-agent.md) 6a 那几项下面，当时的断点在 [progress/phase-6.md](progress/phase-6.md) 最上面。
- **没有提交的**：`docs/plan/phase-6-agent.md`、`docs/progress/plan-changes.md`、本文件（12-06 最后一次改动）。之前的在 `phase-6b` 的 `2f38abb`，没有推。
- 仍然成立的约定：留出集 8 个场景（s012、s013、s018、s023、s026、s029、s032、s033）的 Agent 记录主会话不读；`chaos/eval/` 主人盲测前不读，给主人的只有场景编号和汇总的数。评测怎么跑见 ADR-0062，实现上的局限在设计 5.1。
- 不入库的数据 12-03 16:39 UTC 备份在 NAS 的 `~/oppenheimer-backup/2026-12-03/`（`ssh nas`，tar 经 ssh；之后产生的第二批判分输出约 224K 不在里面）。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-06 约 02:45 UTC 被改写之前的那一版）

**写于 2026-12-03 约 16:35 UTC。**

- **基线跑完了**（10:00 到 16:12 UTC，一口气，无人值守）：开发集 20 个场景全部 `recovered`，180 份报告都交了，对账全是 0，压测停了。`judge` 和 `report` 也跑了（判分器 v1）。**初步的数**：A（基线）按运行命中 32%，B 35%，C 33%，按场景成对比三者分不出高下；A 有三分之二的报告撞 25 轮上限截断。表和几条观察在[计划文件](plan/phase-6-agent.md) 6a 基线那一项下面，明细在 `chaos/eval/runs/baseline-v1/`（不入库，主人盲测前不读）。
- **判分器的第二批校验过了，刚好九成**（16:45 UTC）：从基线里抽 40 份由主会话标注（`chaos/eval/labels/baseline-v1.jsonl`），“命中 / 不是命中”36/40；两批 68 份里判分器只偏严、一次没有偏松，所以表里的命中率是下界（按参照的口径约四成）。计划里“基线”那一项勾了；“判分器先被评测”还差主人抽查。
- **标注时看到两件影响基线怎么读的事**（细节在计划文件基线那一项下面）：场景连着做，前面场景的残留（还在响的 SLO 告警、日志）进了后面的诊断，至少 5/40 因此没中；把稳态压测当成故障仍是最常见的没中（至少 8/16），带了背景那句话的 B 也一样。
- **不入库的数据 16:39 UTC 备份到了 NAS**：`~/oppenheimer-backup/2026-12-03/`（`ssh nas`，用户 `me` 的个人目录），内容是 `tmp/`、`chaos/eval/{runs,history,agree}`、`chaos/runs`，两边 22900 个文件、字节数一致。之后新产生的（第二批的判分输出，224K 左右）不在里面。`.env` 和 kubeconfig 没有备。NAS 上 rsync 用不了（权限被拒），用的是 tar 经 ssh。
- **主人说约 12-04 02:30 UTC 要搬家、全部设备关机。** 关机顺序、搬的时候和开机后要核对的在 `docs/runbooks/node-reboot.md`；要点：宿主机先正常关机并等它断电，再关 NAS；PCIe 网卡不要换槽；网段保持 192.168.50.0/24；开机后看三台虚拟机是不是正常关机的、`middleware.sh mysql`、Kafka 资源是不是 Ready、`loadtest.sh preflight`。
- 之前做完的：判分器一致率第一批 93%；流水线在 e2e 里走通；三个 Dockerfile 漏新模块的修正合进了 `main`（PR #29）。
- **没有提交的**：`chaos/eval/labels/baseline-v1.jsonl`（新增）、`docs/plan/phase-6-agent.md`、本文件。`phase-6a` 推到了 `6ac45d7`（PR #28），还没有合 `main`。
- 仍然成立的约定：留出集 8 个场景（s012、s013、s018、s023、s026、s029、s032、s033）的 Agent 记录主会话不读；`chaos/eval/` 主人盲测前不读，给主人的只有场景编号和汇总的数。评测怎么跑见 ADR-0062，实现上的局限在设计 5.1。
- 可能有另一个会话在做阶段 10（主人 12-03 问过）：它应该在单独的 worktree 或 MacBook 上，不改本文件。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-03 约 16:35 UTC 被改写之前的那一版）

**写于 2026-12-03 约 05:10 UTC。**

- **判分器一致率的第一批过线**（04:34 UTC）：28 份里“命中 / 不是命中”93%，只偏严不偏松；同一份判两遍类别不同的约一成。数在[计划文件](plan/phase-6-agent.md) 6a“判分器先被评测”下面。已提交推送（`93b5411`，PR #28 的 CI 全过）。
- **流水线在 `oppenheimer-e2e` 里走通了**（主人 12-03 同意；04:50 到 05:02 UTC，场景 s002，三个诊断进程并发）：注入、找运行号、提问、并发诊断、恢复、对账、`judge`、`report` 整条链都通，没有改脚本。e2e 那一套做完删了。过程和碰到的三件事在计划文件 6a“走通”那一项下面。
- **三个 Dockerfile 漏了新模块**：`retrieval`、`services/location` 合进 `main` 之后，`deploy/docker/` 下三个 Dockerfile 的依赖层没有复制它们的 `go.mod`，镜像构建直接失败。本分支修了，**`main` 上还是坏的**，这个修正合回去之前别的分支构建镜像都会撞上。
- **基线挂了定时，正在等**（05:21 UTC 起的后台进程，不依赖会话）：`tmp/agent-eval/baseline-v1-launch.sh`，进程号在同目录的 `.pid`，日志 `tmp/agent-eval/baseline-v1-launch.log`。它 09:25 UTC 备 SKU 13966 到 13985（各 8 万；13946 到 13965 早就用过了，原来记的“从 13946 起”是旧的，第一次启动因此在备 SKU 那一步退出，没有动集群，改了号 09:25 UTC 重新起的）、起 8 小时稳态压测，预热够并过了 10:00 UTC 之后先做一次稳态检查，再 `agent-eval.sh run --pass baseline-v1`，跑完停压测。做法、顺序、估时登记在计划文件 6a 的基线那一项。**接手时先看日志和 `make agent-eval-status PASS=baseline-v1`、`scripts/cluster/chaos-run.sh status`**；要放弃：杀掉那个进程（它的 trap 会恢复进行中的注入），再 `make chaos-steady ARGS=stop`。**09:25 UTC 之后本机不跑测试、lint、构建。** SKU 下次从 13986 起。
- **没有提交的**：`docs/plan/phase-6-agent.md`、本文件（登记基线的做法）。其余的都提交推送了（`925dfc5`）。
- 仍然成立的约定：留出集 8 个场景（s012、s013、s018、s023、s026、s029、s032、s033）的 Agent 记录主会话不读；`chaos/eval/` 主人盲测前不读，给主人的只有场景编号和汇总的数；参照标注只有 28 份（`chaos/eval/labels/history-v1.jsonl`），基线之后从开发集再标约 40 份。评测怎么跑见 ADR-0062，实现上的局限在设计 5.1。

### 从 PROGRESS.md 的“上次做到哪”搬来（2026-12-03 约 05:10 UTC 被改写之前的那一版）

**写于 2026-12-03 约 02:20 UTC。**

- **PR #27 合了**，阶段 6 开始。6a 的九项设计主人 12-03 确认（判分模型他改成 `deepseek-flash`，只在低谷价调用）。
- **评测怎么跑**（ADR-0062）：一次注入里，Mac mini 上并发跑“变体 × 3 遍”个诊断进程，扮成 Agent 的 ServiceAccount 访问集群；问什么、什么时候开始由流水线定；判分离线做、可以重做。命令都是 `agent eval <子命令>`，编排是 `scripts/cluster/agent-eval.sh`（`make agent-eval-build`、`agent-eval`、`agent-eval-status`）。
- **分集**：开发集 20、留出集 8，在 `chaos/eval/split.json`（`scripts/cluster/agent-eval-split.sh --check` 能重算核对）。**留出集的 8 个场景（s012、s013、s018、s023、s026、s029、s032、s033）的 Agent 记录主会话不读**，到 6b 结束才跑。
- **`chaos/eval/` 主人盲测前不读**（写进了 `chaos/README.md`）。给主人的东西只能有场景编号和汇总的数。
- **历史运行**：卷上的 86 次存到了 `chaos/eval/history/`（不入库）。能对上场景的报告 57 份，其中 29 份属于留出集，所以**参照标注只有 28 份**（`chaos/eval/labels/history-v1.jsonl`）。判分的提示词是对着这 28 份调的措辞，所以它们上面的一致率偏乐观；基线之后要从开发集的报告里再标约 40 份，那一批也过九成才信判分器。
- **真实路径没有跑过的**：`agent-eval.sh` 只跑过 `--dry-run`；`diagnose` 没有对真的模型并发跑过；`judge` 没有调过真的模型。对集群只做过只读的验证（见计划文件 6a 那几项后面的备注）。
- 实现时定下的几件事和已知的局限在设计 5.1（CPU 剖析排队、费用上限是松的等）。
- 两个子 Agent 的 worktree 和分支都删了。
