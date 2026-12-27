# 阶段 6（诊断 Agent 进阶）的进度摘要

2026-11-30 到 12-22：给诊断 Agent 建评测（6a）、按评测迭代并加检索和新观测（6b）、做 MCP server 和处置审批的对比（6c）。
逐次会话的断点没有保留，要查用 `git log -- docs/PROGRESS.md`。过程和完整数字在[计划文件](../plan/phase-6-agent.md)。

## 做成了什么

### 6a 评测

- 评测流水线（[设计 6a](../design/6a-agent-eval.md)、[ADR-0062](../adr/0062-agent-eval-concurrent-contestants.md)）：
  - 一次注入里并发跑“变体 × 3 遍”个诊断，判分离线做、可以重做。
  - 开发集 20 个场景、留出集 8 个，分法在 `chaos/eval/split.json`。
- 判分器两批校验都过了九成：“命中 / 不是命中”26/28（93%）和 36/40。68 份里只偏严、没有偏松，所以它给的命中率是下界。
- 基线：按运行命中 A 32%、B（提问里加一句背景）35%、C 33%，按场景成对比分不出高下；A 有三分之二的报告撞 25 轮上限被截断。

### 6b 迭代

每一轮的设计在[设计 6b](../design/6b-agent-iteration.md)。

- R1：K（开场概况、轮数提示、运维备注、提示词 v2）对 A 命中 34/60 对 21/60。
  - 按场景 10 胜 1 负 9 平（符号检验 p=0.012，置换检验 p=0.058）。
  - 涨的部分几乎都来自概况；截断 72% 到 0；费用贵 15%。
- R2（提示词 v3 加 Tempo、Istio、MySQL 三组工具）：K 47/60、只换 v3 44/60、只加工具 45/60、都加（F）53/60。F 对 K 没有显著差别（p=0.375）。
- R3（[检索](../design/6b-knowledge-tool.md)和[按进程的观测 `podstat`](../design/6b-pod-stats.md)）：F 56/60、O（F 加新观测）56/60、B（O 加检索）54/60、S（F 加检索）47/60。
  - 最终配置选 O，检索不进。理由是不变差、便宜一成、在一个场景上给出直接证据，不是提高了命中率。
  - 检索差在网络类（S 7/15，F 14/15）；没有找到“文档把结论带偏”的证据，看得见的代价是每份少做约一成观测。
- 留出集（8 个没见过的场景）：O 18/24、A 11/24；O 赢 4 个、平 4 个、没有输的（p 0.125，是 8 个场景能到的上限）。
  - 不注入的对照 O 4/6、A 1/6。
  - O 比开发集上的 56/60 低一截，弱在 app 类。判分每份一遍，主人的抽查没有做。
- 线上的 Agent 换成了 O（[设计 6b 的 5.8](../design/6b-agent-iteration.md)）。

### 检索和 6c

- 检索公共层和离线评测（[设计](../design/6b-retrieval.md)、[ADR-0063](../adr/0063-retrieval-on-postgres.md)、[笔记](../notes/6b-retrieval.md)）：BM25 明显好于 Postgres 全文检索，向量没有比 BM25 好。
- MCP server（[设计 6c](../design/6c-mcp-server.md)、[ADR-0065](../adr/0065-mcp-server-thin-adapter.md)）：只读工具原样开放，另加 `system_overview`。
  - 集群里是 Agent 的 `/mcp`，本机另有 `agent mcp`（stdio）。用法在设计 8.2。
  - 本机 Claude Code 里加过（`oppenheimer`，local 范围），用前先 `kubectl -n monitoring port-forward svc/agent 18080:8080`。
- 处置审批（[设计](../design/6c-remediation-approval.md)、[ADR-0081](../adr/0081-remediation-approval-hand-rolled.md)）：手写状态机和 Temporal 对比，只在本机、执行器是假的；结论是用手写的。

## 发现的问题和教训

### 评测方法

- 场景连着做，前面场景的残留（还在响的 SLO 告警、日志）进后面的诊断：基线里 40 份至少 5 份因此没中。
  - 之后加了注入前的闸和“没有故障”的对照场景。
  - 闸只等快档告警，对照排在影响大的场景后面两小时内仍会看到尾巴。
- 把稳态压测当成故障是基线里最常见的没中，一半是评测环境造成的。
- `deepseek-flash` 2026-12-14 换了版本，同一个 K 从 57% 变成 78%。跨轮次的绝对数不能比，每一轮都要带参照变体。
- 同一场景两轮结果可以差很多（有的从 0/3 变 3/3）：故障当次表现不同加运气，不能算到新配置头上。
- 9 个参赛者并发把 Loki 的超时从 2% 推到 14%；基线里轮数不是主要瓶颈，但 A 的截断后来靠轮数提示消掉了。

### 系统缺陷

- Loki 被 Agent 的日志查询撑到 OOM。
  - 修法：单次查询最多读 1 GB、时限 30 秒、内存 3Gi；`loki_query` 拒绝不带分组的 `unwrap`（[设计 6b 的 5.2](../design/6b-agent-iteration.md)）。
  - R1 里又被杀过一次，嫌疑是窗口远大于步长的 `count_over_time`，没有证实（5.3）。
- 停电时写到一半的 Tempo 空块让块列表轮询一直失败，链路约 15.5 小时搜不到、压缩和过期清理停着。
  - 补了告警 `TempoBlocklistPollFailing` 和 [runbooks/tempo.md](../runbooks/tempo.md)。
- 12-06 停电后三个 MySQL 从库重新 CLONE、cdc 两条管道重做全量；Tempo 和 `redis-gate-0` 各有一份坏文件挪开后留在卷里（[node-reboot.md](../runbooks/node-reboot.md)）。
- 停机超过主库 binlog 保留期（1 天），从库报 1236、cdc 位点失效，只能重建（[cdc.md](../runbooks/cdc.md)）。
- 停机超过 7 天 Kafka 消费位点过期，`orderindex` 从头重放了 8246 万条，没有写坏数据（[planned-shutdown.md](../runbooks/planned-shutdown.md)）。
- 带 KEDA ScaledObject 的 gateway、order 直接 `kubectl scale` 到 0 会被拉回，要先加暂停注解（同一份手册）。
- `retrieval`、`services/location` 进 `main` 后三个 Dockerfile 漏复制它们的 `go.mod`，镜像构建失败（PR #29 修了）。
- R3 中下单接口约一分钟出了约 29 个 503：同时有 MySQL 半同步超时、Redis AOF 刷盘和虚拟机磁盘写延迟。推断是宿主机共用的 NVMe 卡顿，没有证实。

## 留下没做的事

- 主人抽查 12 份判分（范围在计划文件 6a“判分器先被评测”那一项）。做之前，命中率按“和主会话标注一致”来读，不是和人的。
- 盲测没有做；清单里剩下的 24 项类别留给它。
- app 类为什么弱；对照场景以后放最前。
- Kafka 和 Redis 工具、模型分层、多 Agent 对比。
- 带人工确认的处置动作：审批流程有了，Agent 的写权限、真实的重启和扩容、怎么通知人没有做。
- 模型调用按 OpenTelemetry GenAI 语义约定打 span。
- Agent 的 webhook 仍然关着，告警触发的那条路没有验。
- MCP server 报给客户端的版本是 `unknown`。
- 三组 MySQL 整机重启后半同步不自己回来，原因没有查；恢复用 `semisync.sh apply`。
- 3c 留下的：A2 不做，A3 等下一次发压时顺带量。

## 主人定过、以后仍然要遵守的决定

- 判分器的抽查：**新会话不要替主人填，也不要先把判分器和主会话的标注告诉主人**。
- 盲测：`chaos/eval/` 主人盲测前不读，给主人的只有场景编号和汇总的数；**没揭晓的场景内容不要讲给主人**。
- 留出集 8 个场景（s012、s013、s018、s023、s026、s029、s032、s033）的 Agent 记录主会话不读。
- 提示词的规则和概况的内容不写任何场景里的组件名、指标名、数值，每加一条在 `chaos/eval/notes/` 记出处。
- 6a 的分工：参照标注由主会话标，主人只抽查已经知道答案的场景；判分用 `deepseek-flash`，只在低谷价调。
- 停机超过 binlog 保留期：不改配置、不加告警，照手册手工处理。
