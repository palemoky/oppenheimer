# 路线图

状态标记：⬜ 未开始 · 🟡 进行中 · ✅ 完成。阶段号就是建议的先后（2026-11-18 重新编过号，旧号的对照见 [progress/plan-changes.md](progress/plan-changes.md)）。当前断点见 [PROGRESS.md](PROGRESS.md)。

| 阶段 | 内容 | 运行位置 | 计划文件 | 状态 |
|---|---|---|---|---|
| 0 | 文档与仓库骨架 | MacBook | [phase-0-bootstrap.md](plan/phase-0-bootstrap.md) | ✅ |
| 1 | Go 订单系统（1a 正确性 → 1b 高并发 → 1c 分库分表 → 1d 限流降级） | MacBook | [phase-1-order-system.md](plan/phase-1-order-system.md) | ✅ |
| 2 | Kubernetes 集群与部署 | Ubuntu | [phase-2-kubernetes.md](plan/phase-2-kubernetes.md) | ✅（2d 的 cert-manager、Argo CD、灰度发布定了不做） |
| 3 | 可观测（OpenTelemetry）、压测基线、SLO 与告警、最小诊断 Agent | Ubuntu + Mac mini | [phase-3-observability.md](plan/phase-3-observability.md) | ✅（3d 剩一项在阶段 4 里补） |
| 4 | 故障注入与复盘（Agent 同步参与并迭代） | Ubuntu + Mac mini | [phase-4-chaos.md](plan/phase-4-chaos.md) | 🟡 4b（只剩盲测，推后） |
| 5 | eBPF（可选）：内核视角的可观测与排查 | Ubuntu | [phase-5-ebpf.md](plan/phase-5-ebpf.md) | ⬜ |
| 6 | 诊断 Agent 的评测与完善 | Mac mini | [phase-6-agent.md](plan/phase-6-agent.md) | 🟡 6a 做完（主人抽查判分器推后）；6b 的 R1 到 R3 做完，最终配置定了，留出集 2026-12-19 跑完（O 18/24，基线 11/24）；线上的 Agent 12-19 换成了最终配置；6c 的 MCP server 12-19 做完并部署；模型分层、多 Agent 对比、带确认的处置没做 |
| 7 | 推荐（可选）：7a 入门（多路召回、排序、兜底），7b 按需深入 | 集群 | [phase-7-recommendation.md](plan/phase-7-recommendation.md) | ⬜ |
| 8 | 优惠券 | 集群 | [phase-8-coupon.md](plan/phase-8-coupon.md) | ✅ 2026-12-21 做完（最后一个 PR 是 #51）。8a：单券的整条链路和对账（12-19）；8b：多券叠加与最优券（ADR-0067）、部分退款的分摊（ADR-0068）、过期任务和到期提醒（ADR-0069）、用户券表的分片（ADR-0070）、领券第二版（Redis 闸门加批量落库，ADR-0072）、抢券压测和故障实验。领券三版的小结见 [notes/8b-coupon-claim.md](notes/8b-coupon-claim.md)。2026-12-22 补做了留下的三个问题（小结第 8 节）：过载时调闸门慢在 `redis-gate` 抢不到 CPU、gated 的批次遇到断库 3 分钟丢约一万人（之后改了回收任务，ADR-0082；12-23 上集群重做实验，一个没丢）、强杀闸门主库零丢失。PR #59 |
| 9 | 风控 | 集群 | [phase-9-risk.md](plan/phase-9-risk.md) | ✅ 2026-12-22 做完（PR #53 到 #57）。小结和对着验收标准的三条见 [notes/9-risk.md](notes/9-risk.md)；设计 [9a](design/9a-risk.md)、[9b](design/9b-risk.md)，ADR-0074 到 0080。留下的：两条事件喂的规则还在观察；一个工作节点装得下另一个节点上受理路径的替身但只余 45m（ADR-0080）；集群上的 e2e 带风控没有跑 |
| 10 | LBS（可选）：附近的门店、位置上报、派单 | 集群 | [phase-10-lbs.md](plan/phase-10-lbs.md) | ✅ 必做项 2026-12-20 做完（上集群、压测、两个故障实验；1.2 万名骑手下稳定的是每秒 20 单，ADR-0071，小结在 `notes/10-load-and-faults.md`）；可选的批量匹配定了不做（PR #45）。之后加的：10c 运维看的骑手地图（12-25，ADR-0085，在集群上）；10d 用户看骑手在哪，第一步轮询（12-25，ADR-0086）和第二步 SSE（12-26，ADR-0087），SSE 12-26 已部署到集群并量过连接数 |
| 11 | Rust 优化（可选） | 集群 | [phase-11-rust.md](plan/phase-11-rust.md) | ⬜ 2026-12-23 查了选目标的依据（业务代码里没有热点，预期收益不大），主人定了先不做；依据和提议留在 [ADR-0084](adr/0084-rust-targets-and-comparison.md) |

## 顺序说明

- 诊断 Agent 分三步走：阶段 3 末尾做只接 Prometheus 和日志的最小版本，阶段 4 跟着故障实验一起跑和迭代，阶段 6 做正式评测和完善。
- 阶段 4 的故障场景会作为阶段 6 诊断 Agent 的评测集，所以每次实验都要按模板留下完整记录。
- 阶段 5 往后按“关联紧的挨在一起”排，分成三组：
  - **故障与排查**：4 → 5。eBPF 只能在 Linux 上做，依赖阶段 3 的可观测体系，紧跟在故障实验之后收益最大：可以拿刚做过的故障场景比较内核视角和应用埋点。
  - **Agent 与检索**：6 → 7a。阶段 6b 的 runbook 和复盘检索，与推荐的召回是同一条链路，检索那一层做一次、两边用。
  - **业务扩展**：8 → 9 →（7b 的实时特征）→ 10。风控的接入点里有“领券前”，所以券在前；推荐的实时特征和风控的是同一类问题，排在风控之后复用它的做法；LBS 和别的都没有依赖，放在这一组的最后。
- 阶段 11 放在最后：它改的是压测证明的热点，候选位置里有风控的规则求值，前面的阶段做完才知道热点在哪。
- 可选的是 5、7、10、11。跳过任何一个都不影响后面的；组和组之间也可以换，硬性的依赖只有三条：4 在 6 之前（评测集来自故障实验），3 在所有需要压测和指标的阶段之前，8 在 9 的“领券前”接入点之前。时间紧的时候按重要程度取舍：必做的 4、6 最先，业务扩展和可选的阶段看兴趣和面试方向挑。
- 两个业务方向的可选阶段（7、10）都要新的中间件或更多内存，动工前先核对集群的余量。
- 各阶段的详细任务在动工前会再细化一次，后面阶段的计划现在只到里程碑粒度。

## 系统总览

```
            k6 (Mac mini)
                 │
           ┌─────▼─────┐
           │  gateway  │  HTTP，限流、鉴权、路由
           └─────┬─────┘
                 │ gRPC
     ┌───────────┼────────────┐
┌────▼────┐ ┌────▼─────┐ ┌────▼────┐
│  order  │ │inventory │ │ payment │（模拟）
└────┬────┘ └────┬─────┘ └────┬────┘
     │           │            │
     ├── MySQL：2 库 × 4 表，每分片一主一从；冷数据归档库
     │     └── binlog → CDC → Kafka → 商家维度索引表
     ├── Redis Cluster：库存预扣、幂等、限流、分布式锁
     └── Kafka：异步下单、outbox 事件、延迟关单

可观测：OpenTelemetry SDK → Collector → Prometheus（指标）· Loki（日志）· Tempo（链路）
        Grafana + Alertmanager
对账：Merkle Tree 定位差异
故障注入：Chaos Mesh        诊断：Agent（Go + Claude API）
```
