# 进度与断点

新会话先读这里。**本文件只写“现在”**，历史在 [progress/](progress/) 里。

怎么更新（每次会话结束时）：

- “上次做到哪”“等主人定的”“下一步”“集群现在”四节**整节改写成现在的样子**，不在上面叠新的一条。
- 改写之前，把旧的“上次做到哪”原样贴到 `progress/phase-N.md` 的“按时间的断点”最上面（新的在前）。
- 实验的过程和结果写在阶段计划的那一项下面，设计上的取舍写 ADR，这里只留一句结论和链接。
- 计划变更记在 [progress/plan-changes.md](progress/plan-changes.md)。

## 当前状态

| | |
|---|---|
| 阶段 | **8（优惠券），8a 做完并部署到了集群**（12-19），**PR #35 合并了**（[设计 8a](design/8a-coupon.md)，[计划](plan/phase-8-coupon.md)）。**8b 第一项（叠加与最优券，[设计 8b（一）](design/8b-coupon-stacking.md)、ADR-0067）和第二项（退款分摊，[设计 8b（二）](design/8b-coupon-refund.md)、ADR-0068）都做完，12-20 部署到了集群并验证过，PR #38 合并了。第三项（过期处理，[设计 8b（三）](design/8b-coupon-expiry.md)、ADR-0069）做完，PR #39 合并了，12-20 部署到了集群并验证过，第四项（用户券分片，[设计 8b（四）](design/8b-coupon-sharding.md)、ADR-0070）做完，12-20 部署到了集群并验证过，PR #42 合并了**。**8b 的抢券压测 12-20 做完**（上限每秒 200 到 330 张）。阶段 10 的必做项 12-20 做完；阶段 6 主人排的三件事 12-19 做完；阶段 4 只剩盲测（推后） |
| 分支 | `phase-8b-redeem-faults`（PR #50，开着）；`main` 上 #47、#48、#49 都合并了。提交时只 add 自己的文件 |
| 做完的 | 阶段 6：评测体系、R1 到 R3、三组工具、检索、`podstat`、留出集、线上换成最终配置、MCP server |
| 没做的 | 8a 剩下的：领券的 Redis 预筛（建议留到 8b 压测之后）、“下一步”第 3 条的几个小项；8b 的故障实验 12-21 做完了；剩下新的 coupon 镜像上集群（见“等主人定的”）。阶段 6 的可选项见“下一步”第 5 条 |
| 并行线 | 现在没有。阶段 10 的收尾 2026-12-20 做完（PR #45）。以后再并行时的约定：各用一个检出（worktree 里先 `make tools`）；同一时刻只有一个会话动集群或发压，动之前登记并问主人；本机 compose 共用，连 Redis 超时的偶发失败先重跑；`api/proto`、`pkg/`、`go.work` 一边先合进 `main` |

## 上次做到哪

**写于 2026-12-21 约 08:50 UTC。**分支 `phase-8b-redeem-faults`，PR #50（开着，第一批提交 CI 全过；之后又加了提交）。**集群恢复了原状，新写的代码没有上集群。**

- **R1（核销途中断库）、R2（断 Kafka）做完了**，过程和逐条假设的对照在[计划文件](plan/phase-8-coupon.md)“R1、R2 做了的”。两个实验里核销和释放都在依赖恢复后一分半钟内追上，批次核对成立，手工的 `recon-daily`（08:38 到 08:45 UTC，盖住两个实验）差异 0；券没有一张停在锁定。
- **R1 发现一个缺陷、修了**：断库 20 秒后券号的节点号租约过期，coupon 把它答成了 `Internal`（500），gateway 和 order 的边车据此把 coupon 两个副本都摘了。改成答降级错误（`Service.nextID`），有测试。**没有上集群。**
- **R2 的一个结果要记住**：3 分钟里上万笔订单的券状态落后于订单，一条告警都没有响（`ConsumerNotConsuming` 的 `for` 是 10 分钟）。没有加规则。
- **闸门内存的两条做了**（[ADR-0073](adr/0073-coupon-gate-memory-watermark-and-unload.md)）：coupon 受理 gated 的批次前看闸门的内存，70% 就停；批次的领取结束 1 小时后回收任务把它从闸门里卸掉（`stockgate.Unload`）。coupon、pkg 的 `make lint`、`make test` 通过。**没有上集群**；上了之后要看的写在计划文件里。
- **`redis-gate` 现在 66%**（压测留下的键，主人定了不删、等过期）：幂等键 12-22 约 07:40 UTC 前过期，降到约 31%；两个 `bought` 的 hash 要等新镜像上集群才会被卸掉。**在那之前不要打 gated 的批次。**
- 更早做的（PR #50 的第一批提交）：runbook 的命令在集群上试过；`couponorder` 场景；MCP server 的版本号；order 测试本机慢的原因（“阻塞项”第一条）。
- **集群上动了的**：gateway `LOADTEST=1`、钉副本（07:40 到 08:07 UTC，已恢复）；注入的注解、两个 `NetworkChaos` 对象已去掉；多了模板 13、批次 47（direct，8 万张，领了 46806 张）、SKU 14437 到 14456、约 4.7 万笔订单；手工的 `recon-daily` 两次。镜像都没有换。08:45 UTC 在响的只有 Watchdog。
- **定时的检查**：到期提醒（12-21 10:24 UTC 之后）还没到时间；本次会话里挂了一个 10:33 UTC 的一次性定时任务，会话关了它就没了，那时要手工看。
- **本机**：`make down` 了。本机库里多了券的模板 3、批次 8（冒烟用）。
- 知道的小毛病：Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。`scripts/cluster/loadtest.sh recon` 不带券的库，跑不了 `-pairs coupon`（用手工的 `recon-daily` 代替的）。

## 等主人定的

1. **新的 coupon 镜像要不要上集群**（带租约过期的修复和 ADR-0073 的两条；没有迁移，回退用 `23e461d-p4`）。上之前 PR #50 要先过 CI、合并。
2. 本机 order 测试慢怎么治：几条办法和建议在 12-21 会话的答复里（建议先量“测试专用、数据放内存盘的 MySQL”），主人还没有回。
3. 要不要加一条“核销的消费滞后”的告警（R2：3 分钟上万笔落后而没有告警）；要不要另做一轮量 gated 的批次遇到断库丢多少人（内存降下来、新镜像上集群之后才能做）。
4. 要不要接着查过载时 coupon 调闸门慢在哪（连接池？），以及采集器在高负载下拒收遥测；`CLAIM_MAX_QUEUE`（默认 2000）没有新的数去定它。
5. 抽查 12 份判分（材料在 `tmp/agent-eval/judge-spotcheck.md`，不入库）：推后了；做了之后回头看留出集的结论要不要改。

主人已经定了的：

- 12-21：闸门里压测留下的键不删，等幂等键自己过期；内存的四条做法做前两条（coupon 受理看水位并且比 order 先停、批次结束后卸掉）；R1、R2 按登记的做；`phase-8b-redeem-faults` 提交、开 PR。
- 12-21：合并 PR #49，之后在新会话继续。
- 12-21：悬崖按建议修（实际做成了“补发”，主人看过偏离后同意）；`23e461d-p4` 上集群再压一轮。
- 12-21：合并 PR #48；gateway 到 coupon 的并发上限调高再压一轮；七张 `moved_*` 旧表删掉。
- 12-21：合并 PR #47；落库改多行语句，先于故障实验、在实验里验证；三个故障实验按登记的做法做。
- 12-21：第二版提交、推送、开 PR（#47），上集群，压 gated 的批次，做故障实验，写小结。
- 12-20 定的事（分片、压测、第二版的设计）、12-19 定的事搬到了 [progress/phase-8.md](progress/phase-8.md) 的“主人定过的事”。
- 12-18 及更早定的事（R1 到 R3 期间的）搬到了 [progress/phase-6.md](progress/phase-6.md) 的“主人定过的事”。

## 下一步

1. 等主人回“等主人定的”第 1 条。同意之后：等 PR #50 合并，用 `main` 的提交构建 coupon 的镜像并部署，看 `coupon_gate_unloaded_total` 和 `redis-gate` 的内存。领券第二版还剩：F2 用强杀再做一次才看得到丢写入（要问主人）。定时的检查：**12-21 10:24 UTC 之后**看到期提醒：`coupon_reminders_total` 涨了 1、`coupon_db_1.outbox` 里那一行有 `published_at`（用户 88000003 在 slot 3）、`coupon.events` 里有一条它的 `expiring_soon`。压测里没查的几条在计划文件“这一轮看到、没有查的”。退款留下没做的在[设计 8b（二）](design/8b-coupon-refund.md)第 8 节。
2. 提交前跑 `make lint test` 和 `make test-faults`（本机都要带 `GOFLAGS='-timeout=40m'`；一个模块失败后面的就不跑了，要看日志里跑到了哪）；新加 runbook 要有固定的七节（`retrieval/chunk` 的测试会查）；改了告警规则跑 `make rules-test`。**加一个服务或消费组时，`business.yaml` 里 `ServiceMetricsMissing` 和 `ConsumerNotConsuming` 的清单要跟着加**（8a 漏了）。
3. 8a 收尾的小项（都不急）：`recon-changes` 换成新镜像（现在的 `6b115e4` 不比新加的三列，其余照常）；集群上的 e2e（`make cluster-e2e`）带着 coupon（现在是三个库）还没有跑过。
4. 8b 其余各项（分片、压测）动工前各自细化，分片做完了，剩压测。模型分工：金额、订单状态、锁定核销释放由主会话（Fable）写；chart、脚本、表驱动测试的用例可以派出去。
5. 阶段 6 留下、没有排进去的：app 类为什么弱（`s012` 6 份都是“部分”）；对照场景以后放最前；Kafka 和 Redis 工具、模型分层、多 Agent 对比、带确认的处置动作。
6. 等主人有时间：抽查判分器（`tmp/agent-eval/judge-spotcheck.md`，12 份；**新会话不要替主人填，也不要先把判分器和主会话的标注告诉主人**）；盲测（**和主人说话时不要讲没揭晓的场景的内容**，留出集的 8 个也在池里）。

## 集群现在

**闸门的 Redis、在响的告警、coupon 的开关是 2026-12-21 07:10 UTC 看的；coupon 和 gateway 的镜像、配置、Pod，券的三个库是 2026-12-20 18:20 UTC 看的；节点、其余业务服务的镜像和副本数、`mysql-main` 的盘是 12-20 16:50 UTC 看的；两个对账 CronJob 是 12-20 14:00 UTC 看的；payment、order 的 Pod、另两个库的迁移是 12-20 05:36 UTC 看的；其余 Pod、故障对象是 12-19 05:00 UTC 看的；MySQL、Redis、cdc、Kafka 是 12-15 12:45 看的；其余各条是 12-07 看的，没有重新核对。**

- 三个节点 Ready，`Kafka` 资源 Ready。探针起着，压测停着（12-19 04:57 UTC 留出集跑完后停的），本机 compose 12-19 起着（见“上次做到哪”）。没有进行中的故障实验，三个备份的 CronJob 都没有暂停；`oppenheimer` 和 `redis` 里各有几个 `spec` 为空的 `PodNetworkChaos` 对象（基线和 K7 的痕迹，没有删）。
- **在响的告警**：只剩 Watchdog（12-20 18:20 UTC）。gateway 是平常的配置（按地址的限流开着），gateway、order 的 KEDA 没有暂停。告警规则和看板 12-20 09:23 UTC 下发过，带 coupon 的 `CouponExpireStalled`、`CouponExpireFailing` 和看板上过期、提醒的三个面板。
- **镜像**：coupon `23e461d-p4`（12-21 06:38 UTC；退回用 `1feb8f3-p4`，再往前是 `8662c92-p4`、`51aa378-p4`，迁移 `00007` 只加了一列、旧版本不读它，**退回之后 gated 的批次会被旧版本当成 direct 来领，先别再打它们**；**不能退回分片之前的镜像**：旧表已经改名成 `moved_*`，而且新版本写过数据，出问题往前修）；payment、order、gateway `27a2035-p4`（12-20 05:32 到 05:34 UTC 部署；退回用 gateway、order、coupon 的 `b08e397-p4` 和 payment 的 `289bbed-p4`，次序 gateway、order、payment、coupon，退之前先让处理中的退款走完，recon 不往回退），inventory `b08e397-p4`，orderindex `289bbed-p4`（都带 V6）；两个对账 CronJob 是 recon 的 `51ffeb9-p4`（12-20 13:53 UTC，读券的全局库加分片库；`recon-daily` 带 `coupon`、`refund` 两对），三个 recon 的 Deployment 没有换；cdc `a5e9bfd`；agent `fb4c21b`（12-19 换成最终配置 O，并带 MCP 的 `/mcp`；只退掉 MCP 用 `AGENT_IMAGE_TAG=a2e5db3 scripts/cluster/monitoring.sh agent`，退回最小版本用 `2ad4fab`）。六个服务的 release 部署时**没有带 `GO_TAGS=faults`**（没有挂启动开关的 Secret）；只改 values 重新部署时照这样：`IMAGE_TAG=<它现在的 tag> scripts/cluster/services.sh deploy <服务>`，先 `render` 和 `helm get manifest` 比一下。构建带故障代码的镜像是 `GO_TAGS=faults scripts/cluster/images.sh all <服务...>`（tag 带 `-p4`），cdc 不带。gateway 按地址的限流是开着的（mixed 570 请求/秒从一个地址打，约三成请求是 429，这是常态）。
- **MySQL**：三组主从，主库都在序号 0，半同步 ON。三个从库的盘都是 12-06 08:40 UTC 前后新 CLONE 的（停电后重建）。`mysql-main`、`mysql-order-0` 的 helm release 12-06 多了一个 revision（核对时跑了 `middleware.sh mysql`，内容没有变；`mysql-order-1` 没有轮到）。`server.cnf` 有 `admin-address=127.0.0.1`，连接占满时从 Pod 里连 33062 进去。六个 Pod 都带 keepalive 的 sysctl（10、3、3），内存 requests 2304Mi、limits 2560Mi。binlog 保留 1 天。NAS 上多一份手工的 `mysql-main` 备份（`20261202T011724Z`）；最近一次备份是 12-17 19:00 到 20:02 UTC 定时的三份（都成功）；`recon-daily` 12-15 12:36 手工跑的一次差异 0，21:30 定时的那次成功。
- **Redis**：闸门主库在 `redis-gate-1`（12-21 03:44 UTC 的 F2 切过去的，没有切回；12-21 07:10 UTC 看的），内存 505 MiB / 768 MiB（66%，其中 375 MiB 是券的压测留下的键）；`redis-gate-1` 的卷里有 `broken-k8/`、`broken-k9/`，`redis-gate-0` 的卷里有 `broken-20261206/`，都是坏的 AOF（没有删）。缓存主库是 3（`k3s-server`）、4（`k3s-agent-2`）、5（`k3s-agent-1`），12-06 手工切过一次。
- **cdc**：`order-0` 管道 12-06 重做过全量，位点是新的；`order-1` 没有动。
- **分布**：五个服务各两个副本、分在两个工作节点；cdc 在 `k3s-agent-1`；入口 Envoy 两个工作节点各一个。优先级：gateway、order、inventory 是 100（不抢占），其余是 0。
- **券的分片（12-20 13:51 UTC 起）**：`mysql-main` 上是全局库 `coupon_db`（迁移到 `00007`；模板、批次、`coupon_batch_slot`；七张 `moved_*` 旧表 12-21 删了）加分片库 `coupon_db_0`（slot 0、2、4、6）、`coupon_db_1`（slot 1、3、5、7），备份带上了这两个库；`mysql-main` 的 release 是 revision 40。下面“券”那一条里说的 `coupon_db` 的表（券、锁定记录、`outbox`）现在都在分片库里。12-20 压测多了模板 11 和批次 11、13、15、17、19、21，共约 26 万张券（用户号 2^39 起，不清）。12-20 分片的冒烟多了模板 9、批次 9（减 1 元，总量 20），88000003 一张已核销的券和一笔已支付的订单，88000004 一张可用的券和一笔取消的订单。
- **券**：`mysql-main` 上多了 `coupon_db`（备份带上了它）；网格里多了 `coupon` 的路由、两条并发上限和访问控制 `coupon-callers`。库里有冒烟留下的模板 1、批次 1（满 100 减 20，总量 10，12-20 过期）和用户 88000001 的两张券、三笔订单，用户 88000002、88000003 各两张可用的券（验证熔断器时领的）和各一笔 14:01 UTC 下了又取消的订单；12-20 又多了模板 3、批次 3（商家 1 的店铺券，满 100 减 10，总量 100）、88000002 一笔两张券的已支付订单、88000003 三笔失败或取消的订单和三张可用的券；12-20 05:34 UTC 退款的冒烟又多了 88000003 一笔已支付、已退完的订单（两张退款单），它的三张券都可用；SKU 1002 一共卖出 5 件。`coupon_db` 的迁移到 `00004`（`user_coupon.remind_at`、`outbox` 表；Kafka 里多了 topic `coupon.events`）；12-20 09:23 UTC 过期的冒烟又多了模板 5、7 和批次 5、7，88000003 多两张券（一张 `EXPIRED`，一张 12-22 10:23 UTC 到期、等提醒）。别的库的迁移：`payment_db` 到 `00004`、两个订单库到 `00008`（退款的表和 `payments.refunded_amount`），订单表和冷库多了 `coupons` 列。回退：gateway 和 order 的 values 删掉 `COUPON_ADDR` 再部署。
- **位置服务（阶段 10，12-20 上的集群；没有重新核对，照阶段 10 的断点写的）**：location `0a657dd-p4`（两个副本，带 `ORDER_EVENTS_CONCURRENCY`；退回：gateway、order 的 values 删掉 `LOCATION_ADDR` 再部署）；`mysql-main` 多 `location_db`（压测灌的 10 万家门店、5 万名骑手，没有骑手被占）；命名空间 `redis` 多 `redis-geo`（在 `k3s-server`）；网格里多 location 的路由、并发上限和访问控制 `location-callers`；入口对 `/api/v1/rider/` 答 404；Kafka 多 `dispatch.events`、消费组 `location.order-events`；`recon-hourly` 多一对 `dispatch`；`strimzi-cluster-operator` 在 `k3s-server` 上。
- **SKU 下次从 14457 起**（14437 到 14456 是 R1、R2 用的，14326 到 14436 是阶段 10 用的，14286 到 14325 是留出集用的，13986 到 14145 是 R1 用的，14146 到 14185 是 R2 用的，14186 到 14265 是 R3 用的，14266 到 14285 是验证 `s006` 用的）。gateway 两个副本的重启次数是 2 和 1（12-18 验证 `s006` 时被 OOM 杀的，计划内）。
- Loki（`loki-0`）的重启次数是 3（最后一次是 12-06 16:21 UTC 的 OOM，设计 6b 的 5.3），内存上限 3Gi、单次查询最多读 1 GB、时限 30 秒。
- Tempo（`tempo-0`）：块列表 12-07 修好了（约 02:30 UTC 看的：块数从 1694 降到 52，轮询没有再出错）；卷里多了 `broken-20261206/`（一个全是 0 字节的块，没有删）。
- `monitoring` 里多了一个 ConfigMap `agent-ops-notes`（12-06 部署，`data` 现在是空的；压测起来时脚本往里写 `steady-load`，停的时候删）。
- Agent 的 ClusterRole `oppenheimer-agent-readonly` 12-07 多了 Istio 六种资源的只读。
- 三组 MySQL 12-07 各多了一个只读账号 `agent`（只有 `PROCESS`、`REPLICATION CLIENT`、`performance_schema` 的 `SELECT`），Secret `monitoring/agent-mysql-auth`。
- Agent 的 webhook 仍然关着。集群里的 Agent 不参加评测，12-19 起带概况、运维备注（ConfigMap 挂成卷）、Tempo、Istio、MySQL、`podstat`；它卷上的历史运行 2026-12-24 起陆续到期，本地已有一份。
- 操作端的 `kubectl` 要 `export KUBECONFIG=$HOME/.kube/oppenheimer.yaml`（脚本自己会设，手敲的命令不会）。

## 阻塞项与待确认

- **order 的 `internal/service` 测试包本机带 `-race` 超过 `go test` 默认的 10 分钟上限**，本机 `make test` 到 order 要带 `GOFLAGS='-timeout=40m'`（超时的那次不清理测试库，现在本机留着 51 个 `test_*` 库）。**慢在哪查到了（2026-12-21，`go test -json` 按用例看）**：这个包 814 秒，249 个用例里 208 个各用了 10 秒以上（最长 71 秒），而 `TestNewChecksReadMode` 单独跑只要 3.5 秒。每个用例各建自己的库、各跑一遍迁移（退款之后一套是 384 张表），247 个用例是 `t.Parallel()` 的，同时建表；MySQL 的建表不并行，整个包约 12 万条建表语句排着队做，用例的耗时几乎全是在等建表。**本机比 CI 慢是每条建表的刷盘慢**：把本机 `mysql` 的 `sync_binlog`、`innodb_flush_log_at_trx_commit` 临时改成 0 再跑，这个包 473 秒（整个模块 474 秒，少四成，不再超时；量完改回去了）。没有做的：compose 里要不要常设这两个参数等主人定；根本的办法是少建表（一个包共用一套库、用例之间清数据，或者只跑用得到的迁移），改动大，没有动。

- **`pkg/ratelimit` 的 `TestBurstThenDeny/redis` 在 CI 的 `faults` job 上偶发失败过一次**（2026-12-20，PR #42 的 `ef96271`，只重跑这个 job 通过）：`RetryAfter = 317ms, want about 500ms`。Redis 那个变体的令牌桶按真实时钟走，前 5 次请求在 CI 上花了约 180 毫秒，第 6 次算出来的等待时间就少了这么多，测试只容 ±50 毫秒。那次没有改这个包。和下一条在同一个 job 里前后脚出现，像是那段时间 CI 的机器偏慢（没有证实）。再出现时把容差改成按实际流逝的时间算。

- **order 的 `TestSweeperSlotTimeoutSkipsHungDB` 在 CI 的 `faults` job 上偶发失败过一次**（2026-12-20，PR #42 的 `b65e130`）：健康库上那一条关单语句自己超过了 100 毫秒的时限（`close expired order failed ... context deadline exceeded`），订单没被关掉。那次没有改扫描器，本机带标签通过。没有改，再出现时查（和下一条是同一类：真实时间的短时限）。 **2026-12-20 本机又各见一次同一类**：`make test` 里 inventory 的 `TestAppliersKeepUpWithSteadyWrites`（最慢的一次 `ApplyPending` 1.98 秒，上限 1.5 秒）、`make test-faults` 里 order 的 `TestSweeperHungReplicaFallsBackInTime`；那次没有改这两个服务，重跑都通过。

- **order 的两个带故障标签的用例在 CI 上偶发失败过一次**（2026-12-19，PR #35 的 `faults` job，`af79972`，重跑通过）：`TestSubmitResumesAfterLandingDropsReapedOrder`、`TestLandingHealthIgnoresMessagesThatExerciseNothing`，都是认领闸门占用的那一次 Redis 调用超过了 `gateTimeout`（300 毫秒，真实时间）。出错在券的逻辑之前；本机整包带标签跑通过。这次给这个包加了 17 个券的用例（几组是并发的），包变重可能让它更容易出现。没有改，再出现时查。 **2026-12-20 本机带标签又见到同一类**：`TestCouponConcurrentSameCoupon`（`claim hold ... context deadline exceeded`）、`TestSweeperHungReplicaFallsBackInTime`、`readmark` 的 `TestStampConcurrent` 和 `TestStampOnlyMovesForward`（连本机 Redis `i/o timeout`，卡 1 秒），各一次，都出在连着跑了二十多分钟测试之后；那次没有改 order，单独重跑 5 遍都过。

- **order 的 `TestDisplayReadGateLimitDoesNotTripBreaker` 在本机偶发失败过一次**（2026-12-02，`open redis: redisx: ping 127.0.0.1:6379: i/o timeout`，本机 compose 刚起来几分钟、同时在跑全仓库的测试；那一轮没有改 order 的代码，重跑通过）。没有查，再出现时再说。2026-12-21 coupon 的 `TestGatedConcurrentNoOversell` 出过同样的一次（也是全模块一起跑的时候，重跑两遍没有再出现）。

- **`TestLandConcurrentRedeliveredShuffled` 在 CI 上偶发失败过一次**（2026-11-22，`0db0499`，重跑通过）：主人定了暂时不改，再出现时再说，见“3b 收尾”一段。

- **`pkg/cache` 的 `TestConcurrentColdKeyLoadsOnceInProcess` 在本机带 `-race` 时偶发失败**（2026-11-24 发现，`loaded 2 times, want 1`，和当天的改动无关）。**直接原因查到了（2026-11-24 09:10 UTC，用一份带日志的临时用例，已删）**：每次失败都恰好有一个 `Get` 开头那次读 Redis 超过了 200 毫秒的短时限（`readTimeout`，日志 `cache read failed, loading from source ... context deadline exceeded`）。它被当成“Redis 不可用”，不再碰 Redis、直接回源；这时第一趟回源（100 毫秒）已经结束，singleflight 里没有可搭的，于是多回源一次。**这是代码按设计在走**（1d 的 6.18：Redis 挂住时不让请求等），不会读到错的值；用例断言的“恰好 1 次”默认了没有一次读会超过 200 毫秒。失败率：机器空闲时 30 次里 3 次，有别的编译在跑时 40 次里 6 次；先用 100 个并发的 `PING` 把连接池预热之后降到 100 次里 2 次、150 次里 2 次（仍然是同一条日志）。**没有查到的**：预热之后为什么还会有读超过 200 毫秒（连接池 32 个连接、100 个并发，带 `-race`；失败的那几轮里同时有 5 到 10 个 `Get` 慢到 190 毫秒以上，像是一批连接一起卡了一下，没有再往下查）；不带 `-race` 会不会出现没有试。**主人定了按建议改（2026-11-24）**：`Config.ReadTimeout`（默认仍是 200 毫秒）加了，这个用例把它设成 5 秒，并且先用并发的 `PING` 把连接池建满（`warmPool`）。**改完失败率从约一成降到 300 次里 2 次，没有清零**：剩下的失败每次都卡整整 1 秒，日志是 go-redis 自己的读超时（`i/o timeout`）。继续查到的：新建的 go-redis 客户端上 100 个并发的首次 `GET`，约 9% 超过 150 毫秒，集中在 1 秒，最长 4 秒（像 TCP 握手重传的间隔）；8 个并发时一次都没有；不经过 go-redis、直接 TCP 连 8 个并发也没有。**推断（没有证实）**：一下子建几十条连接时，本机经容器端口转发（OrbStack）偶尔有连接卡住，是本机环境的事，不是缓存的逻辑；连续跑几百遍时前一遍留下的大量建连断连 让它更容易出现。CI（Linux）上这个用例有没有失败过没有专门查。再出现时先看是不是卡 1 秒。

## 设备状态（上次已知）

| 设备 | 状态 |
|---|---|
| MacBook Pro | 备用；只用来远程连 Mac mini |
| Ubuntu 3900X | 开机（2026-12-15，停机 8 天后），内存 48GB（虚拟机 14、15、14 GiB），k3s 三个节点 Ready，Ubuntu 26.04.1，有线经 PCIe 网卡 `enp41s0` 接在网桥 `br0` 上（千兆，192.168.50.7），Wi-Fi（.8，`ssh ubt`）和板载口（.6，插着一根线）是管理通道；三台虚拟机在运行并设了自启 |
| Mac mini | 开机（2026-12-15）；k6 2.4.0，有线接入；2026-11-21 起是开发机和集群操作端（见 `docs/infra/hardware.md`） |
| DS218+ | 开机（2026-12-15）；备份的 NFS 没有单独核对，今晚的备份任务成功即说明它是好的 |

## 本机开发环境

**这一节写的是 MacBook（2026-11-14）。** 开发机 11-21 换成了 Mac mini，那上面是干净的 2 库环境，没有 4 个订单库和 500 万归档订单（`docs/infra/hardware.md`）；下面的命令用法仍然有效，“已经扩成 4 个”“要带 `ORDER_DBS=4`”只对 MacBook 成立。

- `make tools` 安装 buf、proto 插件和 `oapi-codegen` 到 `./bin`（已装）。
- `make up-core` 只启动现有的 `mysql`、Redis、Kafka，够跑 `make test`。
- `make up` 启动依赖：现有的 `mysql`（inventory_db、payment_db、商家索引库和测试用的临时库）、order 的两主两从（端口见 `docs/infra/versions.md`）、Redis、Kafka，并建立复制。`make down` 停止并保留数据。
- **本机的订单库已经扩成 4 个**（2026-11-14 的演练）：`order_db_0` 到 `order_db_3`，各在自己的实例上，各带一个从库。500 万条造出来的历史订单（用户号从 2^40 起）**已经归档**：热库只剩约 16.7 万单（近 80 天的；1d 步骤五的演练又归档了 20717 单），其余 484 万单在 `mysql` 实例的 `order_archive_db` 里；热表已重建回收过空间。要重新得到“归档前”的状态只能清库重灌。多出来的 4 个实例属于 compose 的 `expand` profile，`make up` 不会启动它们：
  - 启动依赖要 `make up && make expand-up`。
  - 启动服务要 `ORDER_DBS=4 make run`。直接 `make run` 会因为 `shard_meta` 不符而拒绝启动，这是有意的。
  - 想回到干净的 2 库环境：`make down-volumes && make up`（会清掉全部数据，包括造的数）。
  - `make e2e`、`make test` 不受影响，它们用旧的两个实例上独立的库。
- 依赖在运行，六个服务**已停止**（2026-11-14 跑 1d 的压测前停的）。要起来用 `ORDER_DBS=4 make run`。停止时按进程号杀 `scripts/run-local.sh`，不要用 `pkill -f`（见会话日志的教训）。
- 共享的 `mysql` 实例的 `max_connections` 是 400（compose 里设的）。
- 对账：`ORDER_DBS=4 make recon`（只读，约 6 秒；增量用 `RECON_ARGS="-since 26h"`；不带 `ORDER_DBS=4` 会报 `orders_2` 不存在）。实测的原始输出和归档前的快照在 `tmp/recon/`。2026-11-14 最后一次运行四对加 `archive` 都没有差异。
- 归档：`ORDER_DBS=4 make archive`（本机是 4 个库，不带 `ORDER_DBS=4` 会被 `shard_meta` 校验拒绝），`make archive-dry-run` 只数不搬，`make archive-reclaim` 重建热表回收空间，参数用 `ARCHIVE_ARGS` 传。这次实跑的原始输出在 `tmp/archive/`。
- Kafka 的 Web 界面：`make kafka-ui` 启动 kafbat-ui（compose 的 `ui` profile，只读，http://127.0.0.1:8090），`make kafka-ui-down` 停止。看消费组的 lag 要点进具体的消费组。消息体是 protobuf，没有配置解码，看到的是原始字节。当前处于运行状态。
- 造数：`make seed-orders`（可中断续跑）、`make seed-report`。扩容：`scripts/expand.sh`（不带参数看用法），演练的状态文件在 `tmp/expand/`。
- order 的读模式由 `ORDER_READ_MODE` 控制（`primary`、`window`、`gtid`），`make e2e` 默认 `gtid`，`make run` 会连上从库但默认是 `primary`，要读从库时自己设这个变量。
- `make test` 的集成测试连接 `make up` 启动的 MySQL，每个测试自建临时库。
- `make run` 启动六个服务（订单库是 4 个时加 `ORDER_DBS=4`；gateway 8080、order 8081、inventory 8082、payment 8083、orderindex 8084、cdc 8085；gRPC 端口是 HTTP 端口加 1000），`make seed` 写入示例 SKU（1001 到 1003 属于商家 1，2001 属于商家 2），`make e2e` 在独立的 `e2e_*` 库上跑端到端测试。日志在 `./tmp/`。

## 历史记录

都是从本文件原样搬出去的，没有删改。别的文档里写“见 PROGRESS.md 的某一段”的，按小节标题到对应的文件里搜。

| 文件 | 内容 |
|---|---|
| [progress/phase-8.md](progress/phase-8.md) | 阶段 8：2026-12-19 起每次会话的断点 |
| [progress/phase-6.md](progress/phase-6.md) | 6a：2026-12-03 起每次会话的断点 |
| [progress/phase-4.md](progress/phase-4.md) | 4a、4b：2026-11-24 到 12-02 每次会话的断点；“4b：B3 的准备”“4a 收尾”“Agent 的模型后端可换”“mysql-main 的内存”等分段记录 |
| [progress/phase-3.md](progress/phase-3.md) | 3a 到 3e：3b 各轮压测、“3b 收尾”、3c 告警质量检查、3d、3e；“开发和操作搬到 Mac mini” |
| [progress/phase-2.md](progress/phase-2.md) | “2a 做到哪”“2c 做到哪”“2d 做到哪” |
| [progress/phase-1.md](progress/phase-1.md) | 1c、1d 时写的“上次做到哪”“下一步”，各步骤留下没做的事 |
| [progress/session-log.md](progress/session-log.md) | 2026-11-11 到 11-17 的会话日志（含教训） |
| [progress/plan-changes.md](progress/plan-changes.md) | 计划变更记录（还在用，接着往后加） |
