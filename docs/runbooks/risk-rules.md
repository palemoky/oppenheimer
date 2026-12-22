# 风控的规则集：没有、被拒、拦截率高、名单同步落后

覆盖的告警：`RiskRuleSetNotLoaded`（critical）、`RiskRuleSetRejected`（warning）、`RiskBlockRateHigh`（warning）、`RiskListSyncStale`（warning）

规则：[business.yaml](../../deploy/cluster/monitoring/rules/business.yaml) 的 `business.risk` 组。出处：设计 [9a](../design/9a-risk.md) 第 4、6 节、[9b](../design/9b-risk.md) 第 3、4 节、[ADR-0075](../adr/0075-risk-rule-engine.md)、[ADR-0077](../adr/0077-risk-event-features-and-replay.md)、[ADR-0078](../adr/0078-risk-verify-token.md)。阈值都是先定的，没有压测依据。

## 这条告警在说什么

规则集是一个 JSON，存成 `risk_db.rule_set` 里不可变的一行，版本号自增；另有一行指针指着“现在用哪个版本”。发布是插一行新版本再挪指针（一个事务），回滚是把指针挪回去。每个副本每秒（`RULE_REFRESH_INTERVAL`）读一次指针，变了就整套编译、原子替换；编译不过就整套不换，继续用旧的。

- **`RiskRuleSetNotLoaded`**：`risk_decisions_total{decision="unavailable"}` 有新增，2 分钟。这个结果只有一个来源：这个副本一个规则集都没加载到，`Decide` 对每个请求答 `RISK_UNAVAILABLE`，gateway 全部走预案（见 [risk-unavailable.md](risk-unavailable.md)）。多半是库里没有生效的版本（第一次部署还没发布规则集），或者 risk 启动时读不到库、之后一直读不到。
- **`RiskRuleSetRejected`**：`risk_rule_set_rejections_total` 有增加（每个坏版本每个副本记一次），没有 `for`。发布工具会先编译，所以平时是 0；不是 0 说明有人绕过工具改了库，或者求值器升级之后旧版本编译不过。副本继续用旧版本，**各副本可能不一致**（新起来的副本没有“旧的”可用，会直接变成没有规则集）。
- **`RiskBlockRateHigh`**：某个场景里（拒绝加要求验证）占决策（不含 `unavailable`）的比例超过 50%，而且每秒超过 1 次，持续 10 分钟。可能是规则发错了（误杀），也可能真的被攻击。这条只提醒人去看，不判断是哪一种。
- **`RiskListSyncStale`**：`risk_list_sync_age_ms`（离上一次成功同步名单过了多少毫秒）超过 60 秒，持续 5 分钟，按 Pod。增量同步每秒一次，全量重建每 5 分钟一次，所以 60 秒是连续失败了很多轮。用的是旧名单：新加的黑名单不生效，已经移除的白名单还在生效。

**代码里没有的指标**：没有“规则集的版本号”和“规则集轮询失败的次数”这两个指标，所以“副本们是不是在用同一个版本”和“轮询在失败”不能直接告警，只能从上面的间接信号看（见下面“先看什么”第 2 步用 `rules show` 对）。

## 影响

- 没有规则集：和风控不可用一样，下单、支付放行，领券 503。现在就看。
- 规则集被拒：新规则没有生效，旧规则还在，没有用户受影响，但发布的意图落空；副本不一致时同一个用户的结果可能忽对忽错。当天看。
- 拦截率高：**如果是误杀，正常用户在被拒绝**（403 `RISK_REJECTED`、`RISK_VERIFY_REQUIRED`），是在丢收入。现在就看。
- 名单同步落后：新拉黑的人没被拦住。当天看。

## 先看什么

1. 哪条规则在拦（观察和生效分开）：
   `scripts/cluster/monitoring.sh promql 'sum by (rule, mode) (rate(risk_rule_hits_total{k8s_namespace_name="oppenheimer"}[5m]))'`
   拦截的场景和结果：`scripts/cluster/monitoring.sh promql 'sum by (scene, decision) (rate(risk_decisions_total{k8s_namespace_name="oppenheimer"}[5m]))'`
2. 现在生效的是哪个版本、内容是什么、什么时候发的（通过 `kubectl exec` 在 Pod 里跑 risk 的子命令，镜像里的可执行文件是 `/app/risk`，Pod 里已经有 `MYSQL_DSN`）：
   `KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer exec deploy/risk -c risk -- /app/risk rules show`
   最近有没有发布过：`git log -5 -- services/risk/rules`，以及发布时的说明（`rules-publish` 的第二个参数）。**刚发布过规则就先怀疑它。**
3. 谁在被拦：被拦的决策的留痕在 `risk_db.decision`（决策号在 403 响应里：`decision_id`），按决策号可以查到命中的规则、当时每个特征的值。用户报“为什么拦我”就按决策号查。
4. 是不是真的攻击：命中集中在少数用户、设备、地址，且特征值（计数）确实很高，是攻击；命中分散、正常用户的计数不高，是规则错了。
5. 规则集被拒：看 risk 日志里的编译错误：`{service_name="risk"} | json | level="ERROR" |= "does not compile"`；然后 `rules show` 看指针指向哪一个。
6. 名单同步：risk 日志里名单同步的 WARN（`lists not loaded at startup` 是启动时没读到）；`risk_db` 的主库好不好（[mysql-down.md](mysql-down.md)）：
   `scripts/cluster/monitoring.sh promql 'sum by (result) (rate(risk_list_poll_rounds_total{k8s_namespace_name="oppenheimer"}[5m]))'`

## 常见的原因和各自的处理

**误杀很多时先做什么（拦截率高，刚发布过规则）**

1. **先回滚，再查。** 回滚就是把指针挪回上一个版本，一个事务，各副本 1 秒内拉到（`RULE_REFRESH_INTERVAL`）：
   `KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer exec deploy/risk -c risk -- /app/risk rules activate -version N`
   N 是上一个能用的版本。版本号是自增的，上一个**通常**是当前减 1，但如果之前回滚过，要看发布记录，不要猜：`rules show` 只打印当前生效的那个。
2. 回滚后确认拦截率降下来（见“怎么确认恢复了”）。
3. 不想整套回滚、只想让一条规则不起作用：发布一个新版本，把那条规则的模式改成 `shadow`（观察：命中只留痕，不影响结果；`off` 是关，`enforce` 是生效）。发布走 `scripts/cluster/risk.sh rules-publish <文件> [说明]`（先本机校验，再在 Pod 里编译、发布，发布即生效）。校验可以单独跑：`scripts/cluster/risk.sh rules-check <文件>`。
4. 查为什么：按第 3 步的决策号看命中的规则和特征值。

**发布前先估计影响（回放）**

新规则上线前用 `risk replay` 对着留痕里记的特征值重新求值，不碰线上流量：
`scripts/cluster/risk.sh replay <文件> -since 6h -scene coupon_claim -attack-users 9000000000-9000999999`
输出里看：每条规则命中多少、**求不了值多少**（读了一个以前没有的计数，历史上没有它的数）、决策的变化矩阵、给了 `-attack-users` 时的拦截率和误杀率。它在线上的 Pod 里跑，用的是这个 Pod 的内存（上限 512Mi）和库连接，范围大时用 `-limit` 管住，**别在压测高峰跑**。它回答不了的（新计数没有历史、连锁反应、被拦的人没有后续、通过的留痕会丢）写在输出里。

**更稳的上线顺序：** 先把新规则以观察模式发布，看 `risk_rule_hits_total{mode="shadow"}` 命中多少、是谁，再改成生效，必要时用灰度比例（按用户号哈希，同一个人每次落在同一边）。

**其它原因**

- **没有规则集（`RiskRuleSetNotLoaded`）。** `rules show` 报没有生效版本：第一次部署后要发布一个：`scripts/cluster/risk.sh rules-publish services/risk/rules/default.json "初始规则集"`。有版本但读不到：看 risk 到 `risk_db` 的连接和 `MYSQL_DSN`、库是不是只读。
- **规则集被拒。** 回滚到能编译的版本（上面的 `rules activate`），再用 `rules-check` 查出坏版本为什么编不过；求值器升级之后旧版本编不过时，按新语法改规则集重新发布。
- **名单同步落后。** `risk_db` 主库不可用或慢：见 [mysql-down.md](mysql-down.md)、[mysql-connections.md](mysql-connections.md)。决策路径不依赖它（用旧名单），恢复后下一轮同步追上。

## 验证凭证的密钥轮换

验证凭证（`X-Risk-Token`）用 HMAC 签名。密钥在 Secret `risk-verify` 的键 `keys` 里（risk 的环境变量 `RISK_VERIFY_KEYS`），**逗号分隔的十六进制串，每个至少 32 字节，第一个用来签，全部用来验**。凭证只活 5 分钟。

**轮换分三步，每一步都是滚动 risk，每步之间等滚动完成：**

1. **把新密钥加在后面**（`旧,新`）。滚动之后每个副本都能验“新”，但还都用“旧”签。
2. **把新密钥挪到最前面**（`新,旧`）。滚动之后签的是“新”；滚动期间新旧副本并存，旧副本签的凭证（用旧）新副本能验（旧还在列表里），新副本签的（用新）旧副本也能验（第 1 步已经让它认识新）。
3. **等 5 分钟（凭证的寿命）后删掉旧的**（只剩 `新`），再滚动。这时手里还有旧签名凭证的人已经过期。

**为什么是三步而不是一步换：** 副本不是同时换的，滚动期间两种版本并存。直接把 `旧` 换成 `新`，新副本签的凭证落到旧副本上验不过，用户刚验证完又被要求验证。第一步让所有副本先“认识”新密钥，第二步才开始用它签，第三步在旧凭证过期之后才删旧密钥。

命令（改 Secret，不入库；Secret 的值是生成的随机串，`openssl rand -hex 32`）：

```
KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer get secret risk-verify -o jsonpath='{.data.keys}' | base64 -d     # 看现在的
KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer patch secret risk-verify --type merge \
  -p "{\"stringData\":{\"keys\":\"<旧>,<新>\"}}"                                                                            # 每一步换成这一步的值
KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer rollout restart deploy/risk
KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer rollout status deploy/risk
```

每一步滚完用 `scripts/cluster/monitoring.sh promql 'sum by (outcome) (rate(risk_verify_tokens_total{k8s_namespace_name="oppenheimer"}[5m]))'` 看 `bad_signature` 有没有突然多起来：多了说明哪一步漏了。没配密钥（`RISK_VERIFY_KEYS` 空）时验证功能没开（`risk_verify_attempts_total` 的 `disabled`）。手里的凭证作废的代价只是用户再验证一次，所以搞砸了不是事故。

## 怎么确认恢复了

- 没有规则集：`rules show` 有生效的版本；`risk_decisions_total{decision="unavailable"}` 不再增长。
- 规则集被拒：`risk_rule_set_rejections_total` 不再增长，各副本都在用同一个版本（对每个 Pod 跑 `rules show` 是读库，看的是指针，不是 Pod 的内存；确认方法是看日志里每个 Pod 的 `rule set switched` 行（`from`、`to` 是版本号）：`{service_name="risk"} |= "rule set switched"`）。
- 拦截率：`scripts/cluster/monitoring.sh promql 'sum by (scene) (rate(risk_decisions_total{k8s_namespace_name="oppenheimer",decision=~"reject|verify"}[5m])) / sum by (scene) (rate(risk_decisions_total{k8s_namespace_name="oppenheimer",decision!="unavailable"}[5m]))'` 回到平时的水平；被误杀的用户重试能通过。
- 名单：`scripts/cluster/monitoring.sh promql 'max by (k8s_pod_name) (risk_list_sync_age_ms{k8s_namespace_name="oppenheimer"})'` 回到几百毫秒到一秒之间（全量重建时偶尔大一点）。

## 怎么人为触发它

要动集群的先登记到 [phase-9-risk.md](../plan/phase-9-risk.md) 并拿到主人的同意。待定，建议：

- `RiskBlockRateHigh`：发布一个对 `coupon_claim` 全部要求验证的规则集（做完立刻 `rules activate` 回滚），或者跑 9b 的攻击脚本（`test/k6/` 里，号段 90 亿起）。
- `RiskRuleSetRejected`：不要真的绕过发布工具往库里插编译不过的版本。想看告警格式就用 [README](README.md) 里的合成告警。
- `RiskRuleSetNotLoaded`：在 e2e 命名空间里起一个没有发布规则集的 risk，调它的 `Decide`。
- `RiskListSyncStale`：让 risk 连不上 `risk_db`（e2e 命名空间里改 `MYSQL_DSN` 指向错的主机），6 分钟左右响。

## 历史

（还没有真的响过）
