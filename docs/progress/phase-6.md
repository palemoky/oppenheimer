# 阶段 6（诊断 Agent 进阶）的进度记录

> 从 `docs/PROGRESS.md` 原样搬来的历史记录，新的在前。里面的“下一步”“集群现在”都是当时写的，**已经作废**；当前状态只看 [PROGRESS.md](../PROGRESS.md)。原文里的相对链接是按 `docs/` 写的，从这里点要在前面加 `../`。

## 按时间的断点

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
