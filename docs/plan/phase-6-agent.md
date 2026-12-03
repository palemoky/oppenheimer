# 阶段 6：诊断 Agent

**目标**：把诊断 Agent 从最小版本做成效果可量化的完整版本，用阶段 4 的故障场景评测。
**设备**：Mac mini（评测时运行参赛的 Agent；线上的 Agent 在集群里，3d 定的）、Ubuntu（集群）
**技术**：Go + Claude API（工具调用）。动工前先查最新的 Claude API 和 Agent SDK 文档，不凭记忆写。

## 时间线

Agent 的开发分散在三个阶段：

| 阶段 | 做什么 |
|---|---|
| 3d | 最小版本：主循环、Prometheus、Loki 和 Kubernetes 三个只读工具、webhook 触发、报告、留痕 |
| 4 | 跟着每次故障实验一起跑，与主人的排查结果对比，边用边改 |
| 6（本阶段） | 正式的评测体系、补全工具、系统化迭代 |

进入本阶段时应该已经有：一个能跑的 Agent、几十次真实故障下的运行记录、一批带标注的复盘。

## 设计要点

- **触发**：Alertmanager webhook，也支持命令行手动提问。
- **工具（全部只读）**：
  - Prometheus：PromQL 即时与范围查询（3d 已有）
  - Loki：日志查询（3d 已有）
  - Tempo：按 trace id 取链路、TraceQL 搜慢链路和错误链路、service graph 看拓扑（ADR-0024，原计划是 SkyWalking）
  - Kubernetes：get、describe、events、logs（3d 已有，从本阶段提前）
  - Go 运行时：抓取并解读 pprof（goroutine、heap、mutex、block、cpu；阶段 4 已有，从本阶段提前）
  - MySQL：复制状态、慢查询、锁等待、死锁日志
  - Redis：slowlog、大 key 扫描结果、内存与集群状态
  - Kafka：消费延迟、分区与 ISR 状态
  - 知识：runbook 与历史复盘检索
- **输出**：根因判断、证据链（每条结论附查询和结果）、置信度、建议的处置步骤。
- **安全边界**：Agent 不直接执行变更。处置动作只给建议，后续若加自动修复，必须走人工确认。

## 任务

### 6a 评测

设计：[6a-agent-eval.md](../design/6a-agent-eval.md)（2026-12-03 写，主人同一天确认；决定在 [ADR-0062](../adr/0062-agent-eval-concurrent-contestants.md)）。评测的明细在 `chaos/eval/`（主人盲测前不读），这里只写汇总的数。

- [ ] 把阶段 4 的故障场景整理成评测集：注入清单 + 标准根因 + 关键证据（来自复盘模板的标注栏）
  - [x] 28 个标了 `blind: yes` 的场景分成开发集 20、留出集 8（`chaos/eval/split.json`，脚本按固定种子分层抽）
  - [x] 集群里 Agent 的卷上 86 次历史运行完整拉下来存好（卷上的 30 天后自己删，最早的 2026-12-24 到期） 存在 `chaos/eval/history/`（不入库，234 MB）
- [ ] 评测流水线：自动注入故障 → 等待告警 → Agent 诊断 → 判分 → 恢复环境
  - [x] `agent eval question`、`agent eval diagnose`：流水线定问题和开始时刻，本机并发跑多个变体。2026-12-03 写完，单元测试带 `-race`；对真的集群只验了只读的三件：`question` 连 Prometheus 出了巡检问题，扮成 Agent 的 ServiceAccount 能列 Pod、能抓 goroutine 剖析、看不到 `chaos-mesh`。真的并发诊断没有跑过
  - [x] `scripts/cluster/agent-eval.sh`：编排一轮（注入、等、诊断、恢复），可续跑。写完了，**只跑过 `--dry-run`**，注入、恢复、中断清理这条真实路径要等下面“走通”那一步
  - [x] 判分器：`agent eval judge`（对着 `truth.md` 判命中、部分、没中、没给结论）
  - [ ] 判分器先被评测：主会话给 28 份历史报告参照标注（57 份里另外 29 份属于留出集的场景，不读；基线跑完后再从开发集补标约 40 份），`agent eval agree` 算一致率，“命中 / 不是命中”过九成才用；主人抽查已经知道答案的场景。**参照标注和 `agent eval agree` 都写好了（28 份：命中 16、部分 7、没中 5，其中 7 份标了拿不准），一致率还没跑**：2026-12-03 写完时是 DeepSeek 的高峰价（UTC 工作日 01:00 到 04:00、06:00 到 10:00），等低谷价。命令在 PROGRESS 的“下一步”
    - **第一批跑了（2026-12-03 04:28 到 04:34 UTC，低谷价，`deepseek-flash`，judge v1，提示词没有改过）：过线。** 每份判两遍共 56 次，花 0.14 美元。28 份：“命中 / 不是命中”26/28（93%），四类全对 24/28（86%），kappa 0.76；去掉标了拿不准的剩 22 份：22/22（100%），四类 21/22（95%），kappa 0.92。四处不一致全是判分器更严（参照命中判成部分 2 处：s020、s027；参照部分判成没中 2 处：s019、s028），偏松 0 处，其中 3 处是参照标注自己标了拿不准的。同一份判两遍类别不同的有 3 份（28 份里）。输出在 `chaos/eval/agree/history-v1/`。
    - 这一批的提示词是对着这 28 份调的，数偏乐观；这一项要等基线之后补标的约 40 份也过九成、主人抽查过才勾。两遍不一致约一成，汇总时要看它对区间的影响（多判几遍取多数，或者把它算进误差）。
  - [x] `agent eval report`：汇总（给主人的那份不带场景内容）
  - [x] 在 `oppenheimer-e2e` 里用一个第一档的场景走通（**动集群，先问主人**）。主人 2026-12-03 同意，当天走通，结果在下面“做了”那一条
    - **登记的做法（2026-12-03 04:45 UTC 写，等主人同意，还没有做）。** 目的只是验证编排的真实路径（注入、找运行号、提问、并发诊断、恢复、中断清理），诊断得对不对不看：e2e 那一套没有压测、没有告警规则，问题会是巡检问题。
      1. `oppenheimer-e2e` 现在是空的，先 `E2E_KEEP=1 make cluster-e2e` 起一套（本机构建并推送当前提交的镜像，在共用的中间件里建 `e2e_*` 库，跑一遍端到端测试，留着现场）。
      2. `CHAOS_NS=oppenheimer-e2e scripts/cluster/agent-eval.sh run --pass walkthrough-1 --variants chaos/eval/variants/walkthrough-v1.json --skip-warmup s002`。场景 s002：第一档、开发集、5 分钟、没有恢复动作、只动 e2e 命名空间里的一个工作负载，不碰共用的中间件。变体清单是 A 两遍加 C 一遍（三个诊断进程并发，约 0.1 美元）。从注入到恢复约 10 到 15 分钟。
      3. 核对：`state` 是 `recovered`、`chaos-run.sh status` 没有进行中的运行、三个参赛者目录都有记录、`problems` 里有什么。再对这一轮跑一次 `agent eval judge` 和 `report`，把整条链走完。
      4. `scripts/cluster/services.sh e2e-down` 删掉 e2e 那一套。
    - 不连集群的演练过了（`--dry-run`，静态检查和高峰价的闸都过）。只读地核对过：三个节点 Ready、没有进行中的运行、只有 Watchdog 在响、扮成 Agent 的身份能列 `oppenheimer-e2e` 的 Pod。
    - 时间：高峰价的闸要求开始时往后 30 分钟不碰高峰，今天 05:30 UTC 之前开始或者 10:00 UTC 之后。
    - 没有核对的：e2e 那一套里目标工作负载是不是两个副本（s002 的前提；只有一个时那几分钟 e2e 里这个服务不可用，对别处没有影响）；Loki 的 Service 名和端口（脚本里的默认值没有在集群上对过）。第 1 步做完先看这两件再注入。
    - **做了（2026-12-03 04:46 到 05:04 UTC）：整条链通，编排脚本和二进制都没有改。** 运行号 `r20261203-045002-ca99`，输出在 `chaos/eval/runs/walkthrough-1/`。
      - 时间线：04:50:02 注入；等 4 分钟出问题（巡检问题，0 条告警）；04:54:02 三个进程并发诊断，136 秒全部交了报告（A-1 撞了 25 轮的上限，报告是截断的；A-2 23 轮；C-1 37 轮），合计 0.058 美元；恢复 369 秒（其中 180 秒是固定的静止等待），指标对账和逐行对账差异都是 0；一共 750 秒。`state` 是 `recovered`，没有 `problems`，集群上没有留下 chaos 对象。
      - `judge` 判了 3 份（0.006 美元），`report` 出了全部的表。三份都没有命中，这在意料之中，不说明任何事：e2e 里没有流量也没有告警规则。
      - 和登记的做法不一样的三处：(1) 端到端测试只跑了 `TestOrderAndPay`，没有跑全套，全套里的主从延迟用例会停共用订单从库的复制，会和每小时 07 分的 `recon-hourly` 撞上；(2) e2e 里 inventory 只有 1 个副本，s002 的前提（至少 2 个）不满足，照做了；(3) 第一次注入被稳态检查拒绝（e2e 里没有 gateway 的请求指标），编排正确地记了 `failed-inject` 并停掉整轮，第二次加 `CHAOS_STEADY_SKIP=load` 才过。**在 e2e 里跑评测必须带这个开关**；基线在 `oppenheimer` 上有稳态压测，不需要。
      - 顺带发现：`deploy/docker/` 下三个 Dockerfile 的依赖层没有复制 `retrieval`、`services/location` 的 `go.mod`（这两个模块 12-03 合进 `main`），镜像构建失败。补上了。
      - 对基线有用的两个数：5 分钟的场景，等 4 分钟再诊断约 2 分钟，三份报告交的时候故障都已经结束（设计 3.4 里已经按“交报告时故障还在不在”分开统计）；一个场景从注入到能做下一个约 12.5 分钟，20 个场景光这部分约 4 小时多，带 soak 的另算。
      - 没有验到的：中断清理（Ctrl-C 之后 trap 里的恢复）没有试；脚本不读 `.env`，`DEEPSEEK_API_KEY` 要自己导出。
- [x] 指标：根因命中率、定位耗时、工具调用次数、费用、报告中无法溯源的结论比例（定义在设计 3.4；另加“把握准不准”“掉进了哪种误判”）。都在 `agent eval report` 里算，数要等基线
- [ ] 用阶段 4 结束时的 Agent 版本跑出基线成绩：开发集 20 个场景，三个变体各 3 遍（**动集群：约 10 小时稳态压测加 20 次注入，登记后先问主人**）
  - **登记的做法（2026-12-03 05:25 UTC 写；主人当天说了“开始基线”，开跑的时间和要不要分段还在问，没有动集群）。**
    - 在 `oppenheimer` 上做。变体清单 `chaos/eval/variants/baseline-v1.json`，每次注入 9 个诊断进程并发。轮名 `baseline-v1`，输出在 `chaos/eval/runs/baseline-v1/`。
    - 顺序：19 个场景按固定种子（20261203）打乱，带 60 分钟 soak 的 s009 放最后：`s024 s001 s021 s008 s019 s017 s004 s007 s020 s003 s025 s011 s030 s022 s031 s016 s006 s002 s005 s009`。
    - 准备：本机 compose 是停着的、二进制是 04:28 UTC 构建的（之后没有改 `services/agent`）；备 20 个新 SKU（从 13946 起，每个 8 万库存）；`CHAOS_STEADY_DURATION=8h SKUS=... make chaos-steady ARGS=start`，跑够 30 分钟再开始。
    - 估时：走通量到一个场景约 12.5 分钟（5 分钟的场景），9 个进程并发时诊断会长一些，按 15 分钟算 19 个约 4.75 小时，s009 约 75 分钟，合计约 6 小时注入加 30 分钟预热。比设计里估的 10 小时短：恢复不等故障自己到时。
    - 影响：约 6.5 小时 570 请求/秒的稳态压测（约 110 万单）；20 次注入，其中第二档 7 个（s001、s009、s011、s016、s017、s030、s031）；告警照常发到 Telegram；模型约 5 美元。压测期间本机不跑测试、lint、构建。
    - 高峰价：今天（周四）06:00 到 10:00 UTC 是高峰，脚本要求每个场景开始时往后 30 分钟不碰高峰，加上 30 分钟预热，**最早 09:30 UTC 起压测、10:00 UTC 第一次注入**，约 16:00 UTC（北京时间零点）结束。
    - 只读地核对过（05:18 UTC）：四个 fault-switch 场景要的开关（f01 到 f04）线上的镜像（`289bbed-p4`）里都有、都是关的，不用重新部署；没有进行中的运行；只有 Watchdog 在响；对全部 20 个场景的 `--dry-run` 过了。
  - 变体 A：阶段 4 结束时的配置（`deepseek-flash`、25 轮），即基线
  - 变体 C：A 把轮数上限改成 40（阶段 4 留下的“Agent 的轮数上限”，数据见 [progress/phase-4.md](../progress/phase-4.md)“Agent 撞上限”）
- [ ] 背景信息对结论的影响（2026-11-24 从阶段 4 登记过来）：同一个场景跑两遍，提问里带和不带一句“系统有一条稳定的基线流量”，比根因命中差多少。起因是 4a 走通时 Agent 把稳态的压测当成了故障的原因（[设计 4a](../design/4a-chaos-prep.md) 第 6 节“第 6 步”）。差得多的话，修法是给 Agent 一个“什么是正常”的来源（比如基线的记录规则），不是在提问里塞一句话
  - 做法：基线那一轮里的变体 B（A 加这一句），和 A 在同一次注入里并排跑

### 6b 补全与迭代

- [ ] 补全上面列出的其余工具（阶段 4 中已按需加过的，在这里整理和补测试）
- [ ] 接入 runbook 和历史复盘检索（**2026-11-30 起检索这一层提前做，和 4b 并行**，任务在下面“6b 检索”一节；这一项等接进 Agent 之后再勾）
  - 检索这一层（生成向量、召回一批再重排的接口、离线评测）按“可以给别的内容用”来设计，放在公共的位置：阶段 7 的推荐召回会接着用，只换索引（2026-11-18 加，见阶段 7 计划的“和诊断 Agent 复用的部分”）。文档只有几十到几百篇，先比较关键词检索、逐个算向量相似度和两者混合，不为了复用提前上近似最近邻索引
  - **向量存在 Postgres 里，用 pgvector**（主人 2026-11-30 定的）。这是项目里第一次引入 Postgres，动工时要一起定的：
    - 和上一条不冲突：pgvector 不建近似索引时就是逐行算距离的精确检索，正好是“逐个算向量相似度”那一档；HNSW、IVFFlat 是之后拿来对比的一档，不是一上来就建。关键词检索可以用 Postgres 自带的全文检索，三种做法在同一个库里比。
    - Postgres 和 pgvector 的版本在引入时去官方发布页查（`AGENTS.md` 的版本选择），登记到 `docs/infra/versions.md`。
    - 它是集群上一种新的数据库：部署方式、备份、监控（exporter 和告警）、放在哪台机器上，写进这一阶段的设计，需要的话写 ADR。
    - 阶段 10 等着它：Postgres 到位后，把 PostGIS 加成“附近的门店”的第五种对比实现，用现成的对拍和基准量一遍（[ADR-0046](../adr/0046-spatial-index.md)“对照重新评估”的末尾）。装 Postgres 时把 PostGIS 一起考虑进镜像。
- [ ] 提示词与工具设计迭代，每次改动跑评测对比
- [ ] 模型分层：简单查询用小模型，推理用大模型，比较成本与效果
  - [ ] 封闭式判断交给专门的决策模型的对比实验（2026-11-15 加，主人提出）。候选是 Google 的 Gemini Decision 1（`gemini-decision-1`，2026-11-11 发布）：只做是或否、多选一、按量表打分，输出各选项的概率、不生成文字，只收输入的费用。它不能做主循环（不生成文字，官方介绍里没有工具调用），主循环保持 Claude。在下面三个位置各自和“Claude 的小模型加结构化输出”做同一件事，在评测集上比命中率、费用、延迟：
    - 评测的判分器（6a）：Agent 的结论和标准根因是不是同一个，报告里的结论有没有证据支撑
    - 裁剪工具输出：一段日志或一组指标和当前的怀疑有没有关系，只把相关的交给主模型
    - 告警分诊：属于哪一类（MySQL、Redis、Kafka、Go 运行时、Kubernetes），值不值得跑一次完整的诊断
  - 动工前先重新读官方文档：接口和价格发布不久，可能已经变了。它的延迟和校准数据是 Google 自己报的
  - 判分器先被评测：用它判分之前，拿一批人工标注的结果核对它和人的一致率；它给的概率准不准（说 0.9 的把握是不是真的九成对）也用这批数据核对
  - 接不接由这组实验的数据决定；接的话多一个供应商，密钥、留痕和费用统计都要各加一套
- [ ] 多 Agent 方案试验（按领域拆分子 Agent）并与单 Agent 对比
- [ ] 留出集做最终测试，防止对评测集过拟合：6a 分出来的 8 个场景到这时才第一次跑，“基线配置”和“最终配置”两个变体在同一次注入里并排（2026-12-03 改：原来写的是“留出一批没见过的新故障”，改成现在就分、先封起来，理由见 ADR-0062）

### 6b 检索（提前做，和 4b 并行）

2026-11-30 从上面“接入 runbook 和历史复盘检索”里切出来（主人同意）：检索的公共层、本机的 Postgres、离线评测都不依赖阶段 4 的评测集，也不碰集群和现有的服务。规格在[设计 6b 检索](../design/6b-retrieval.md)，取舍在 [ADR-0063](../adr/0063-retrieval-on-postgres.md)。向量模型用本机 Ollama 的 `bge-m3`（主人定的用本机的开源模型）。

- [x] 设计文档和 ADR-0063 经主人确认（设计第 10 节的八件事；2026-11-30 都按建议）
- [x] 本机的 Postgres：带 pgvector 和 PostGIS 的镜像、compose、`Makefile`，版本登记到 `versions.md`（2026-11-30：`make up-core` 起得来，两个扩展能加载；CI 上还没有跑过）
- [x] `retrieval` 模块：接口、分块、分词、迁移、入库、关键词检索（Postgres 全文检索和进程内的 BM25）（2026-11-30）
- [x] 向量：Ollama 的 `Embedder`、入库时生成、向量检索、倒数排名融合（2026-11-30；在线的 bge-m3 同日也写了、比了，效果和本机的一样，见评测记录）
- [x] 查询集（告警名、现象描述、错误原文三类；主人不看 runbook 写约 15 条）、指标、`eval` 命令（2026-11-30：185 条加主人的 15 条；主人的里面 10 条进了评测，5 条现有的语料答不了）
- [x] 跑评测，对比表和结论写进 `docs/notes/6b-retrieval.md`，补 ADR-0063 的“实测”（2026-11-30 第一轮：BM25 明显好于 Postgres 的全文检索，向量没有比 BM25 好，建议 Agent 先只用 BM25；主人的查询进来后要重跑）
- [x] PostGIS 作为“附近的门店”的第五种对比实现，进现有的对拍和基准，数字补进 ADR-0046（2026-11-30；主实现不换；两轮基准的 p99 对不上，没有查清）

留到 4b 做完之后的（设计第 9 节）：接进 Agent 的 `knowledge_search` 工具；查询时向量模型放在哪；Postgres 上集群；近似索引的对比（阶段 7）。

### 6c 可选

- [ ] 带人工确认的处置动作（重启、扩容、切流）
- [ ] 做成 MCP server，让 Claude Code 等客户端直接使用这些诊断工具

## 验收标准

- 评测集上的根因命中率有明确数字，且相对基线有可解释的提升。
- 报告里的每条结论都能追溯到真实的查询结果。
- 没见过的新故障上也有可用的表现。

## 6b 检索的断点

这一段和 4b 并行，`docs/PROGRESS.md` 由 4b 的线更新，断点只写在这里。接手的 Agent 先读 `AGENTS.md`，再读这一节和[设计 6b 检索](../design/6b-retrieval.md)。

**规矩**

- 在 MacBook 上做，分支 `phase-6b-retrieval`（从 `phase-10a` 开的：PostGIS 的对比要用 `services/location`；10a 的 PR 合并后变基）。不碰集群。
- 不改 `services/agent`、`services/` 下除 `location` 以外的服务、`pkg/`、`deploy/cluster/`、`chaos/`、`docs/PROGRESS.md`。和 4b 共用的文件只动 `go.work`、`deploy/compose/docker-compose.yml`（只加 `postgres`）、`Makefile`（`up-core` 和测试用的环境变量），而且要等主人同意设计第 10 节第 8 条。
- **入库的目录是白名单**（`docs/runbooks`、`docs/postmortems`）。`chaos/scenarios/` 下的 `truth.md` 是 6a 的标准答案，不能进检索库。
- 本机要开着 Ollama，里面有 `bge-m3`（`ollama list`）。CI 上没有它：单元测试用假的 `Embedder`，真模型只在 `eval` 命令里用。
- ADR 的号取之前先 `git fetch`，看 `origin/phase-4b` 上用到了几号（2026-11-30 时它到 0045，0046 是 10a 的，0047 是这里的；合进 `main` 时 0047 已经被 inventory 的 ADR 用了，这里的改成了 0063）。

**2026-11-30 约 05:20 UTC**

- 做了：主人同意切出来先做；开了分支；写了设计文档、ADR-0063（状态“提议”）、ADR 索引的一行、本文件的这两节。**都没有提交，代码一行没写。**
- 查过、量过的（都写在设计里）：Postgres 19.0（2026-11-19 发布）、`postgres:19.0` 镜像的 apt 源里有 `postgresql-19-pgvector` 0.8.7 和 `postgresql-19-postgis-3` 3.7.0；pgx v5.13.0、pgvector-go v0.4.1（Go 模块代理）；还没有登记到 `versions.md`（引入时登记）。语料 48 份 runbook、341 节。Ollama 0.40.13 的 `bge-m3`：1024 维、输出已归一化、实际上下文 2048 个 token、超长默认悄悄截断（带 `truncate: false` 时返回 413）、最长的一节 1260 个 token。本机拉过 `postgres:19.0` 的镜像，没有起容器。
- 主人同时说 10a 设计第 10 节看过了，没有疑问（已经记进 10a 的设计和断点）。
- （这一段的“等主人的”“停在”被下面一段取代。）

**2026-11-30 约 05:30 到 06:00 UTC**

- 主人回：八件事都按建议。设计的状态、ADR-0063（已采纳）、ADR 索引都改了。
- 主人另说有硅基流动的 15 元代金券，可以调在线的 bge-m3。定的做法：开发和评测用本机的；在线的做成第二种 `Embedder`、在评测里多跑一行，留给“Agent 在集群里查询时怎么生成向量”那一步（设计第 9 节第 2 条）。**这个实现还没有写**，要主人先把密钥写进 `.env` 的 `SILICONFLOW_API_KEY`；接口、价格、长度上限接的时候查官方文档。
- 本机的 Postgres 做了：`deploy/compose/postgres/Dockerfile`（`postgres:19.0` 加两个 apt 包，版本用通配写到小版本）、compose 的 `postgres` 服务（宿主机 5433，卷挂在 `/var/lib/postgresql`）、`Makefile`（`CORE_SERVICES` 加了它，`up-core` 多建 Postgres 的 `retrieval_db` 和 `location_db`，导出 `OPPENHEIMER_TEST_POSTGRES_DSN`，`test-unit` 里把它清空）、`versions.md` 三行。`make up-core` 跑了两遍都成功，`vector` 0.8.7、`postgis` 3.7.0 能 `CREATE EXTENSION`。
- `retrieval/` 模块的骨架：`go.mod`、`retrieval.go`（类型和接口，主会话写的，是给子 Agent 的契约），`go.work` 加了一行。
- 查询集：`retrieval/eval/testdata/queries/symptoms.yaml`（B 类 60 条）、`errors.yaml`（C 类 32 条），主会话读着 runbook 的摘要写的，相关文档按文档标、没有标到节。`retrieval/eval/testdata/owner-queries.txt` 是留给主人写的 15 条（一行一条），**主人还没有写**；写了之后主会话标相关文档、转成 `queries/owner.yaml`。
- 派出去两个 Opus 子 Agent，都直接在这个工作区里做（改动没有提交，开不了 worktree），目录不重叠：一个做 `retrieval/` 的实现（分块、分词、迁移、入库、三种检索、融合、Ollama、评测、命令行，A 类查询的生成器），一个做 `services/location` 的 PostGIS 对比实现。**它们的结果回来后要验收**：读 diff、在仓库根跑 `make lint test`、看它们报的“和设计不一致的地方”。
- （这一段的“等主人的”“之后”被下面一段取代。）

**2026-11-30 约 06:00 到 07:10 UTC**

- 两个子 Agent 都回来了，都验收了（读了实现、在仓库根重跑了 lint 和测试）。**全部改动仍然没有提交。**
- **PostGIS**：`services/location/internal/storeindex/postgis.go` 和测试、基准。对拍三份数据全过（含极点）。主会话改了一处：默认的查法换成第一步只用最近邻（子 Agent 发现先圈范围的写法执行计划不稳定），原写法留作 `postgis_range`。数字和结论在 ADR-0046“第五种对比”：主实现不换。**两轮基准的 p99 对不上（0.4 对 1.1 到 1.9 毫秒），没有查清**，主会话那一轮跑的时候另一个子 Agent 也在用机器。
- **`retrieval/`**：十个包都有了，命令 `go run ./retrieval/cmd/retrieval`（`ingest`、`search`、`eval`、`gen-alert-queries`）。主会话验收时改了两处（几乎是空的节不成块；按文档算指标之前先去重），和设计不一样的地方记在设计第 11 节，子 Agent 提的四个接口问题也在那里，**还没有处理**。
- **评测第一轮**：结果和结论在 [notes/6b-retrieval.md](../notes/6b-retrieval.md)、ADR-0063“实测”。本机的 `retrieval_db` 里是最新的入库结果（347 块，带向量）；基线的 JSON 在 `retrieval/eval/runs/2026-11-30-baseline.json`（不入库）。
- **知道的问题**：
  - 子 Agent 跑 `go work sync` 时，它把 `services/agent` 的 `go.yaml.in/yaml/v3` 从 3.0.5 升到 3.0.6、还动了 `services/gateway` 的间接依赖；子 Agent 把这四个文件还原了（不在它能改的范围）。workspace 里统一用 3.0.6，能构建；以后谁对 agent 跑 `go mod tidy`，它的 `go.mod` 会变，那是正常的。
  - CI 上还没有跑过：`make up-core` 要在 CI 里构建 Postgres 的镜像，`retrieval` 是新模块，会被 `detect` 找到。推送后看。
  - runbook 里没有底层软件的报错原文（评测记录“逐条看到的”第二条），是内容的缺口，没有补。
- **等主人的**：①`retrieval/eval/testdata/owner-queries.txt` 里写 15 条查询（写了之后主会话标相关文档、转成 `queries/owner.yaml`、重跑评测，“Agent 先只用 BM25”这个建议以它为准）；②设计第 11 节的出入过目；③说提交再提交（建议分开：Postgres 的镜像和 compose、`retrieval` 模块、PostGIS 的对比、文档）；④硅基流动的密钥（现在不急）。
- **约 07:40 UTC 补**：主人把硅基流动的密钥写进了 `.env`。写了 `retrieval/embed/openaicompat`（带测试），命令行用 `RETRIEVAL_EMBEDDER=siliconflow`；另建了本机的 Postgres 库 `retrieval_sf_db`（`make up-core` 不建它，是手工建的，可以删）入库并跑了同一套评测：效果和本机的一样，慢 0.1 秒。记在评测记录的第二节。上面“等主人的”第④条关了。主人问那 15 条查询该怎么写，已经在对话里举例说明（平时贴给 Agent 的报错加一句话、想到的现象、想查的做法都算，一行一条）。
- **验证**：仓库根的 `make lint`（14 个模块 0 问题）和 `make test`（93 个包 ok，没有失败）过了，本机起的是 `make up-core`（没有 order 的主从，依赖主从的用例有没有被跳过没有逐个看）。这一遍是在加 `openaicompat` 之前开始跑的；加了之后 `retrieval` 单独又过了一遍 lint 和测试（11 个包）。CI 上还没有跑过。
- **约 08:10 UTC 补**：主人写了 15 条查询、说第 11 节看过了、说按建议分四个提交并推送。查询标了相关文档（`queries/owner.yaml`，**标注主人还没有过目**），重跑了评测，结果在评测记录最后一节：10 条分不出高下；**5 条现有的语料答不了**（Go 运行时、MySQL 死锁、CLOSE_WAIT 没有 runbook；两条问设计的，ADR 不在语料里）。“6b 检索”的七项都勾了。提交和推送的结果看 `git log`；这个分支还没有开 PR，CI 只在有 PR 时跑。
- **等主人定的（新的）**：①要不要把 `docs/adr/` 加成第三类内容；②要不要补三份不挂在告警上的 runbook（Go 运行时、MySQL 的锁、连接状态）；③`owner.yaml` 的标注过目；④要不要给这个分支开 PR（基于 `phase-10a`）。
- **约 09:00 UTC 补**：主人回“都按建议做，标注我看过了，开 PR”。做了：`docs/adr/` 加成第三类内容（`retrieval.KindADR`，入库的白名单多一个目录，评测的查询可以写 `kinds`）；补了三份不挂在告警上的 runbook（`go-runtime.md`、`mysql-locks.md`、`tcp-connection-states.md`，Sonnet 子 Agent 写的，没有读 `chaos/` 和复盘）和 `docs/runbooks/README.md` 的一小节；主人的第 4、6、12 条进了 `owner.yaml`；加了 20 条问设计的查询（`design.yaml`）。重跑的结果在评测记录最后一节。上面“等主人定的（新的）”四条都关了。提交、推送、开了 PR（基于 `phase-10a`；10a 的 PR 合并后把目标改成它的目标）。CI 的结果看 PR。
- **写 runbook 时发现的、系统里看着有问题的四处（都没有处理；前两处涉及订单和库存的事务，要在 4b 的线或者 `main` 上由 Fable 看）**：①锁等待超时（MySQL 1205）只有归档删除重试，order、inventory 的事务重试只认死锁（1213）；1205 在消费者里是普通错误，会无限重试、让分区停住（子 Agent 读代码得到的，主会话只核对了两处重试的参数，没有核对 1205 的全部路径）；②MySQL 的 chart 没有设 `innodb_print_all_deadlocks`，错过的死锁在错误日志里没有记录；③cdc 的 values 没有设 `DEBUG_MUTEX_FRACTION`、`DEBUG_BLOCK_RATE`；④`pkg/app/http.go` 只设了 `ReadHeaderTimeout`，读、写、空闲的时限都没有设，不知道是有意的还是遗漏。
- **PR 24 的第一次 CI**：`test (./retrieval)` 和 `test (./services/location)` 失败，别的都过。原因是 CI 的 test 任务直接 `go test`、不经过 Makefile，`OPPENHEIMER_TEST_POSTGRES_DSN` 没有设（对着 Postgres 的用例在 CI 里没设变量算失败，这是有意的）。在 `.github/workflows/ci.yml` 的 `env` 里补上了。Postgres 的镜像在 CI 里能构建（“Start dependencies”56 秒，成功）；日志里那行 `pull access denied for oppenheimer/postgres` 是 compose 构建之前先试着拉取的提示，不是错误（`ci-watcher` 把它报成了失败的原因，主会话看步骤的结论核对出来的）。
- **之后**（下面这一行里“主人的查询进评测”已经做了）：主人的查询进评测 → 定 Agent 用哪种做法 → 等 PR 22 合并后接进 `services/agent`（`knowledge_search` 工具，按类型分开查 runbook 和复盘，顺带处理那四个接口问题）。
- **4b 的线上要补的**（这条线不改那两个文件）：`PROGRESS.md` 的“计划变更”记一笔“6b 的检索提前做”；`ROADMAP.md` 阶段 6 的状态。10a 断点里列的那一笔（阶段 6 用 Postgres 加 pgvector）也还没补。

## 面试考点

Agent 循环与工具调用机制；工具设计原则；上下文管理；Agent 评测方法；幻觉的控制与证据溯源；单 Agent 与多 Agent 的取舍；成本与延迟优化（缓存、模型分层、把封闭式判断从生成式模型里拆出去）；用模型判分时判分器本身怎么验证（和人工标注的一致率、置信度的校准）；评测的统计（同一个问题跑几遍、区间有多宽、为什么按场景成对比而不是比两个总数）；开发集和留出集为什么要先分；一次注入并发多个配置（把贵的那一头固定、便宜的一头做宽）；模型判自己写的东西会不会偏松、怎么量；Agent 的权限与安全边界；MCP。
