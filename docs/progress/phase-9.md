# 阶段 9（风控）的断点记录

从 `docs/PROGRESS.md` 原样搬来的“上次做到哪”，新的在前。现在的状态看 `docs/PROGRESS.md`，每一项做了什么看 [计划文件](../plan/phase-9-risk.md)。

## 按时间的断点

### 2026-12-21 约 10:35 UTC 写的（9a 写完，PR #53 开着）

**写于 2026-12-21 约 10:35 UTC。**分支 `phase-9a-risk`，提交、推送了，**PR #53 开着**（主人说的）。集群没有动过。更早的断点在 [progress/phase-8.md](progress/phase-8.md) 最上面。

- **阶段 9 细化成了 9a、9b**，设计写在 [9a-risk.md](design/9a-risk.md)，三篇 ADR（[0074](adr/0074-risk-sync-check-at-gateway.md) 接在 gateway 和按场景的预案、[0075](adr/0075-risk-rule-engine.md) 规则引擎、[0076](adr/0076-risk-lists-and-windows.md) 名单和窗口）。**设计第 11 节的八件事主人定了：都按建议**，三篇 ADR 是“已采纳”。
- **9a 的代码写完了**（每一项做了什么、量到的数、和设计不一样的地方都在[计划文件](plan/phase-9-risk.md)对应的项下面）：
  - 新服务 `services/risk`（gRPC 9089，内部端口 **8091**）：表达式求值、名单（布隆过滤器加查库确认）、滑动窗口计数（单独的 `redis-risk`，6382）、规则集（库里的版本加指针，每秒轮询、整套编译后原子替换）、决策留痕（Kafka `risk.decisions` 落 `risk_db.decision`）、命令行（`risk rules check|publish|activate|show`、`risk list put|remove`）。
  - 新包 `pkg/bloom`。`pkg/errx` 多一个降级原因码 `RISK_UNAVAILABLE`。
  - gateway：下单、领券、支付之前调风控（`RISK_ADDR` 没配就不调）；可选的请求头 `X-Device-Id`；被拦是 403 `RISK_REJECTED` 或 `RISK_VERIFY_REQUIRED`；风控不可用时按 `RISK_FAIL_POLICY`（默认下单和支付放行、领券 503）；开关 `risk`。
  - 本机的接线：compose 的 `redis-risk`、`risk_db`、边车的 `to_risk`（15087，0.1 秒）、`run-local.sh` 起九个服务、e2e 的六个用例。
- **检查的结果**：全仓库 `make lint` 0 条、`make test` 全过、`make test-faults` 第二遍全过、`make e2e` 三遍里后两遍全过。**两次偶发失败没有查到原因**：e2e 的 `TestFlashSaleNeverOversells`（闸门的 Redis 调用超时，和风控给本机加的负载有没有关系没有证实）、带故障标签的 `readmark.TestStampConcurrent`（单跑 30 遍没有再出现）。细节在计划文件“e2e”和“提交前的检查”两项。
- **PR #53 第一次 CI 失败是留痕的一个真缺陷，修了**（`751c69e`）：被拦的决策把 50 毫秒的时限放在 Kafka 发送的 ctx 上，会连累同分区里的记录、Kafka 不可用时还会卡住决策。现在发送在后台、决策只等 50 毫秒。见计划文件“决策留痕”一项。之后又合并了 `main`（只有 `PROGRESS.md` 冲突）。
- **第二次 CI 失败是边车的配置**，改了（`3615057`）：gateway 到风控的并发上限 128 被 e2e 里秒杀的 300 个并发下单占满，溢出时同一刻的领券按预案答了 503；这一跳的上限改成 1024。见计划文件“e2e”一项。**集群上 mesh 里的对应上限 9b 要按同样的道理定。**
- **本机量到的**：一次决策在进程里约 115 到 127 微秒，几乎全是那一次 Redis 往返；名单的检查 86 纳秒，20 条规则的求值 225 纳秒。集群上的 P99 要 9b 压测才知道。
- **改了一个 order 的测试**（`TestHotReadTimeoutIsShorterThanRoutesToOrder` 只看到 order 的路由），没有改 order 的非测试代码。
- **阶段 8 留下的定时检查没有做完**：到期提醒（12-21 10:24 UTC 之后）见“下一步”第 2 条。
- **本机**：compose 起着（`make up` 的全部，含 `redis-risk`、`mysql-test`、五个边车），服务都停了。`risk_db` 里有 `run-local` 发布的默认规则集，`e2e_risk_db` 里是基线。`mysql` 上还留着 51 个以前超时没清的 `test_*` 库（没有删，删之前问主人）。
- 知道的小毛病：Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。`scripts/cluster/loadtest.sh recon` 不带券的库。

更早的一条在 [phase-8.md](phase-8.md) 最上面。

## 主人定过的事

- 2026-12-21：[设计 9a](../design/9a-risk.md) 第 11 节的八件事都按建议；9a 提交、开 PR。
- 2026-12-21：名单确认不了时，只把 IP 维度的黑名单改成按没命中算，用户、设备、地址不动（[ADR-0076](../adr/0076-risk-lists-and-windows.md) 第 5 条）。
- 2026-12-21：合并 PR #53，之后做 9b。
