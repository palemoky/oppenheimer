# 风控不可用或降级

覆盖的告警：`RiskUnavailableFast`（critical）、`RiskUnavailable`（critical）、`RiskDecisionsDegraded`（warning）

规则：[business.yaml](../../deploy/cluster/monitoring/rules/business.yaml) 的 `business.risk` 组。出处：设计 [9a](../design/9a-risk.md) 第 8 节、[ADR-0074](../adr/0074-risk-sync-check-at-gateway.md)。阈值都是先定的，没有压测依据，9c 之后再校准。

## 这条告警在说什么

gateway 在下单、领券、支付三个入口同步调 risk 的 `Decide`（时限 100 毫秒）。risk 答不出来时，gateway 按场景的预案走：

| 场景 | 默认预案 | 用户看到什么 |
|---|---|---|
| 下单 `order_submit` | 放行 | 什么都没有：风控这一层没了，请求照常往下走 |
| 支付 `pay` | 放行 | 同上 |
| 领券 `coupon_claim` | 拒绝 | 503 `RISK_UNAVAILABLE`（放行等于告诉薅券的人先把风控打挂） |

- **`RiskUnavailable`**：`gateway_risk_checks_total` 里 `fail_open`、`fail_closed` 占全部检查（不含 `off`）的比例超过 5%，而且这个场景每秒至少 0.1 次，持续 3 分钟，按场景。这是最重要的一条：放行的那一半没有人会从用户侧发现，只有它能发现。风控连续 5 次超时，边车把它摘掉（`MeshEndpointEjected`），之后立刻失败、立刻走预案，比例接近 100%。
- **`RiskUnavailableFast`**：同一个比例，看 1 分钟、超过 50%、持续 30 秒，按场景。意思是“风控基本没了”：挂了，或者变慢超过这一跳的 0.1 秒（对 gateway 是一回事）。注入后约 70 秒响；长的故障里它先响，两三分钟后 `RiskUnavailable` 跟着响。5% 到 50% 之间的漏（过载时一部分超时）只有慢的那条响。
- **`RiskDecisionsDegraded`**：风控能答，但 `risk_decisions_total{degraded="true"}` 占（不含 `unavailable` 的）决策的比例超过 20%，持续 5 分钟。意思是计数（`redis-risk`）读不到或熔断器（`risk_counters`）打开了：读计数的规则被跳过，频控不起作用，只剩名单和不读计数的规则。

## 影响

- `RiskUnavailableFast`、`RiskUnavailable`：下单、支付在没有风控的情况下放行，刷单和攻击没有拦截；领券的用户收 503。**现在就看。** 主链路本身（限流、库存闸门、限购）还在，所以不会超卖。
- `RiskDecisionsDegraded`：风控没有倒，但频控（按用户、设备、地址的计数）没有在起作用，名单还在。当天看；在被攻击时现在就看。

## 先看什么

1. 是哪几个场景、多少：
   `scripts/cluster/monitoring.sh promql 'sum by (scene, outcome) (rate(gateway_risk_checks_total{k8s_namespace_name="oppenheimer"}[5m]))'`
2. risk 的 Pod 在不在、有没有重启：`KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer get pods -l app.kubernetes.io/name=risk`。
3. risk 自己有没有答：
   `scripts/cluster/monitoring.sh promql 'sum by (decision, degraded) (rate(risk_decisions_total{k8s_namespace_name="oppenheimer"}[5m]))'`
   - 没有序列、或全是 0：风控整个不在或没人调到它，往 gateway 到 risk 的网格看（第 5 步）。
   - 有 `decision="unavailable"`：风控在，但没有规则集，看 [risk-rules.md](risk-rules.md) 的 `RiskRuleSetNotLoaded`。
   - 有 `degraded="true"` 的：计数不可用，第 4 步。
4. 计数的 Redis 和熔断器：
   `scripts/cluster/monitoring.sh promql 'sum by (outcome) (rate(risk_counter_fetches_total{k8s_namespace_name="oppenheimer"}[5m]))'`（`error`、`breaker_open`、`off` 多就是计数这一侧坏了）
   `scripts/cluster/monitoring.sh promql 'max by (breaker, k8s_pod_name) (breaker_state{k8s_namespace_name="oppenheimer",service_name="risk"})'`（`risk_counters` 是 redis-risk，`risk-list-confirm` 是名单的库确认；0 闭合，1 打开，2 半开）
   redis-risk 的 Pod：`KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n redis get pods -l app.kubernetes.io/name=redis-risk`；`RedisDown`（[redis-down.md](redis-down.md)）响了没有。
5. 网格：gateway 到 risk 的边车摘除和超时：`scripts/cluster/monitoring.sh alerts` 里有没有 `MeshEndpointEjected`、`MeshConcurrencyLimitOverflow`（[mesh-ejection.md](mesh-ejection.md)、[mesh-overflow.md](mesh-overflow.md)）。预算 100 毫秒，risk 的 Decide 用时：
   `scripts/cluster/monitoring.sh promql 'histogram_quantile(0.99, sum by (le) (rate(risk_decide_duration_seconds_bucket{k8s_namespace_name="oppenheimer"}[5m])))'`
   进程里的用时正常（几毫秒）而 gateway 一侧超时，是网格或节点（CPU 被抢、跨节点的链路，[cross-node-links.md](cross-node-links.md)）的事，不是 risk 的代码。
6. MySQL（`risk_db`）：risk 的**决策路径不碰库**（名单的确认除外），库坏了不会让 `Decide` 失败，只会让名单同步落后（`RiskListSyncStale`）、确认走不通（`risk-list-confirm` 熔断）和留痕落库晚。所以“风控不可用”几乎不是 MySQL 的事，除非 risk 刚启动、读不到规则集（那是 `RiskRuleSetNotLoaded`）。
7. risk 的日志：`{service_name="risk"} | json | level=~"WARN|ERROR"`。

## 常见的原因和各自的处理

**怎么分清是谁**

| 现象 | 多半是 |
|---|---|
| 没有 `risk_decisions_total` 的新数据，Pod 不在或在重启 | risk 本身（起不来、OOM、节点），看 Pod 事件和日志 |
| Pod 在，`risk_decisions_total` 有 `unavailable` | 没有规则集，[risk-rules.md](risk-rules.md) |
| 决策在涨、用时正常，gateway 一侧还是 `fail_*` | 网格（边车摘除、路由）或 gateway 到 risk 的链路 |
| 决策的用时变大（p99 超过 100 毫秒） | risk 进程过载或 redis-risk 慢（计数往返在决策路径上） |
| `degraded="true"` 多，`counter_fetches` 里 `error`、`breaker_open` 多 | redis-risk |

- **risk 的 Pod 起不来或在重启。** 看事件和日志；刚发布了新镜像就回滚（`helm -n oppenheimer history risk`）。risk 启动时读不到规则集也能起来，只是答 `RISK_UNAVAILABLE`。
- **redis-risk 不在。** 计数不可用，决策带降级标记，读计数的规则被跳过。redis-risk 不落盘：重启之后所有窗口从头数，最坏是一个窗口长度内频控偏松，**不是要对账的数据**，不需要补救。恢复 Pod 即可。熔断器 `risk_counters` 打开后 5 秒冷却再半开，恢复自己闭合。
- **边车把 risk 摘掉了。** 连续 5 次超时就摘。先看 risk 为什么慢（第 5 步）。摘除是为了让预案立刻生效，不是故障本身。
- **滚动发布中。** 副本换一轮时有零星失败，不到 5% 和 3 分钟，不该响；响了说明新副本一直起不来。

**要止血时**

1. **临时改预案**（`RISK_FAIL_POLICY`，gateway 的环境变量，逗号分隔的 `场景:open|closed`，没写到的用默认值，写错了 gateway 拒绝启动）。例如风控要坏很久、领券的 503 比被薅更伤，就把领券改成放行：
   在 `deploy/cluster/services/gateway.yaml` 的 `config:` 里加 `RISK_FAIL_POLICY: "coupon_claim:open"`，然后 `IMAGE_TAG=<当前的 tag> scripts/cluster/services.sh deploy gateway`（滚动，gateway 有 HPA，等全部换完）。要恢复就删掉这一行再部署一次。不要用 `kubectl set env` 或 `kubectl edit`：不留痕迹，下次 `deploy` 又被盖回去。改成放行的后果：风控坏的这段时间领券没有任何拦截。
2. **用开关整个关掉风控。** gateway 的降级开关 `risk`：关掉之后三个入口都不调风控、**全部放行**（包括领券；这是人做的决定，不走预案）。
   `scripts/cluster/degrade.sh gateway risk off`（对每个 Pod 改一遍，打印各 Pod 的当前值；恢复用 `... risk auto`）。
   开关只在进程内存里，gateway 新起来的 Pod（滚动、HPA 扩容）回到启动时的值（`auto`），要再改一遍。
   什么时候用：风控每个请求都在拖慢主链路（比如它没被摘除、100 毫秒的超时每个请求都等），或者预案是拒绝的场景（领券）在大面积失败而你判断放行更好。**后果：没有任何风控，攻击流量照单全收；`DegradeSwitchLeftOff` 一小时后会提醒你开回来。** 能走预案就不要关开关。
3. 不要为了“让告警消失”去关风控或改预案：先分清是谁坏了。

## 怎么确认恢复了

- `scripts/cluster/monitoring.sh promql 'sum by (scene, outcome) (rate(gateway_risk_checks_total{k8s_namespace_name="oppenheimer"}[5m]))'` 里 `fail_open`、`fail_closed` 回到 0（`off` 也应该是 0，不是的话开关还关着：`scripts/cluster/degrade.sh gateway`）。
- `risk_decisions_total` 没有 `decision="unavailable"` 的新增，`degraded="true"` 的占比回到接近 0。
- `risk_counter_fetches_total` 里 `outcome="ok"` 占绝大多数，熔断器 `risk_counters` 是 0。
- 临时改过的预案和手工关过的开关都恢复了（`gateway.yaml` 里的 `RISK_FAIL_POLICY` 删掉并重新部署；`degrade.sh gateway` 里 `risk` 是 `auto`）。
- 风控不可用期间放行的请求没有对账的需要（订单、库存、钱的路径自己有闸门和限购）；但如果这段时间在被攻击，用留痕之外的订单数据查有没有异常集中的用户（不在这份 runbook 的范围）。

## 怎么人为触发它

要动集群的故障注入先登记到 [phase-9-risk.md](../plan/phase-9-risk.md)，并拿到主人对具体做法的同意。2026-12-22 做过一轮（做法和结果在那份计划的“故障实验”一项），下面是建议的做法：

- `RiskUnavailable`：把 risk 缩到 0（`kubectl -n oppenheimer scale deploy/risk --replicas=0`，做完缩回原来的副本数），有下单流量时 `RiskUnavailableFast` 一分多钟响、`RiskUnavailable` 3 分钟左右响；领券场景会同时看到 503 `RISK_UNAVAILABLE`。或者给 risk 的 Pod 注入延迟（`scripts/cluster/fault.sh`）。
- `RiskDecisionsDegraded`：把 risk 的开关 `risk_counters` 关掉（`scripts/cluster/degrade.sh risk risk_counters off`）：计数那一侧走降级，决策带 `degraded`，5 分钟后响。做完 `... auto` 恢复。
- 只想验证路由和通知，用 [README](README.md) 里往 Alertmanager 塞合成告警的办法。

## 历史

- 2026-12-22，计划内的故障实验（[phase-9-risk.md](../plan/phase-9-risk.md)“故障实验”一项）：R1（两个 risk 挂住，100 秒后被存活探针重启）和 R3（risk 出向加 200 毫秒，2 分钟）里 `RiskUnavailable` 都响了，都是注入后 3 分半、故障已经结束之后。因此同一天加了 `RiskUnavailableFast`（还没有真的响过，只有规则的单元测试和当天数据的回放）。R2（`redis-risk` 缩到 0，2 分钟）里 `RiskDecisionsDegraded` 只到 pending，没有响，响的是 `BreakerOpen`。
- R3 之后风控多关了 80 秒：摘除的时长按次数累加，延迟撤掉之后端点还被摘着。看到 `RiskUnavailable` 在故障修好之后还不消，先看 `MeshEndpointEjected` 和边车的 `ejections_active`，不用急着重启。
