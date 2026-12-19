# 阶段 8（优惠券）的断点记录

从 `docs/PROGRESS.md` 原样搬来的“上次做到哪”，新的在前。现在的状态看 `docs/PROGRESS.md`，每一项做了什么看 [计划文件](../plan/phase-8-coupon.md)。

## 按时间的断点

### 2026-12-19 约 08:30 UTC 写的（order 接入之前）

**写于 2026-12-19 约 08:30 UTC。阶段 6 主人排的三件事做完并合进了 `main`；阶段 8（优惠券）写了设计和细化的计划，等主人定，还没有写代码。**

- **阶段 6**：留出集（O 18/24、基线 11/24，结果在[计划文件](plan/phase-6-agent.md)“留出集做最终测试”那一项下面）、线上换成最终配置 O、MCP server（[设计 6c](design/6c-mcp-server.md)、ADR-0065）都做完了，PR #32、#33、#34 合进了 `main`。线上的 Agent 是 `fb4c21b`，带 `/mcp`。本机的 Claude Code 里加了 MCP server `oppenheimer`（local 范围），用之前先开端口转发 `kubectl -n monitoring port-forward svc/agent 18080:8080`。
- **阶段 8**：[设计 8a](design/8a-coupon.md) 主人 12-19 确认了，取舍在 [ADR-0066](adr/0066-coupon-as-third-resource.md)。计划文件 [phase-8-coupon.md](plan/phase-8-coupon.md) 分成 8a（单券的整条链路）和 8b，每一项下面记着做了什么、没做什么、和设计不一样的地方。8a 到现在：
  - 做完：proto 和 OpenAPI、gateway 的两个接口、金额计算与分摊、数据模型、`services/coupon` 整个服务（领券、“我的券”、锁定、核销、释放、订单事件的消费者、建模板和批次的子命令），并发测试和本机冒烟通过。
  - 没做：order 接入（最要紧的一项）、本机边车里到 coupon 的路由、对账、e2e、部署。
- **order 还不认识券**：下单请求里的 `user_coupon_id` 现在被 order 忽略（proto 字段加了，order 的代码没动）。在 order 接入之前不要部署 gateway 的这一版。
- **提交并推送了**（12-19）：分支 `phase-8-coupon`（从 `main` 开的），三个提交（设计和计划、接口定义和 gateway、券服务），还没开 PR。`go work sync` 会顺手改 `services/gateway/go.mod`，和这件事无关，不要带进提交。本机的 compose 可能还起着（`make up-core`），`coupon_db` 里有冒烟留下的一个模板、一个批次、两张券。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。
