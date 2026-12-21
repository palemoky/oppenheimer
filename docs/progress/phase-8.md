# 阶段 8（优惠券）的断点记录

从 `docs/PROGRESS.md` 原样搬来的“上次做到哪”，新的在前。现在的状态看 `docs/PROGRESS.md`，每一项做了什么看 [计划文件](../plan/phase-8-coupon.md)。

## 按时间的断点

### 2026-12-21 约 09:15 UTC 写的（新的 coupon 镜像上了集群，测试用的 MySQL，核销滞后的告警）

**写于 2026-12-21 约 09:15 UTC。**PR #50 合并了（`main` 在 `ddbf7b1`）。分支 `phase-8b-test-mysql-alert`（从 `main` 开的）：测试专用的 MySQL 和一条告警，PR 号见状态表。

- **新的 coupon 镜像上了集群**（08:57 UTC，`ddbf7b1-p4`，回退用 `23e461d-p4`）：带租约过期答降级的修复和 [ADR-0073](adr/0073-coupon-gate-memory-watermark-and-unload.md) 的两条（闸门内存 70% 停止受理 gated 的批次；领取结束 1 小时后把批次从闸门里卸掉）。上线后日志没有 WARN、ERROR，探针全通。
- **卸载还没有发生，12-22 要看**：批次 43 约 05:22 UTC、批次 45 约 07:39 UTC 被卸，之后 `coupon:gate:skus` 是空的、`coupon_gate_unloaded_total` 是 2。细节在[计划文件](plan/phase-8-coupon.md)“还要看的（12-22）”。
- **`redis-gate` 现在 66.9%**（压测留下的键，主人定了不删、等过期），离 coupon 的水位只差 3 个点：幂等键 12-22 约 07:40 UTC 前过期，降到约 31%。**在那之前不要打 gated 的批次**（会被水位拒掉）。
- **加了告警 `CouponSettleLagging`**（主人定的）：`coupon.order-events` 的积压过 1000 持续 2 分钟。已应用到集群（`ok`、`inactive`），有规则测试，runbook 在 [consumer-blocked.md](runbooks/consumer-blocked.md)。没有在集群上真触发过。
- **本机测试换成了内存盘上的 MySQL**（主人定的先量，量完做了）：compose 加 `mysql-test`（端口 3307，数据在 tmpfs 上），`make test` 默认连它，`make up-core` 会启动它。order 的 `internal/service` 包 814 秒变成 38 秒，全仓库 `make test` 233 秒，不用再带 `-timeout=40m`。CI 不变（它自己设了地址）。
- R1、R2（核销途中断库、断 Kafka）做完了，对账差异 0，记录在计划文件“R1、R2 做了的”。
- **集群上留下的**：模板 13、批次 47（direct，领了 46806 张）、SKU 14437 到 14456、约 4.7 万笔订单。除了 coupon，别的镜像没有换。09:00 UTC 在响的只有 Watchdog。
- **定时的检查**：到期提醒（12-21 10:24 UTC 之后）还没到时间；会话里挂了一个 10:33 UTC 的一次性定时任务，会话关了它就没了，那时要手工看。
- **本机**：`make down` 了。本机库里多了券的模板 3、批次 8（冒烟用）；`mysql` 上还留着 51 个以前超时没清的 `test_*` 库（没有删，删之前问主人）。
- 知道的小毛病：Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。`scripts/cluster/loadtest.sh recon` 不带券的库，跑不了 `-pairs coupon`（用手工的 `recon-daily` 代替的）。

### 2026-12-21 约 08:50 UTC 写的（R1、R2 做完，内存两条写完、没有上集群）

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

### 2026-12-21 约 07:30 UTC 写的（闸门内存的发现，R1、R2 登记，PR #50）

**写于 2026-12-21 约 07:30 UTC。**分支 `phase-8b-redeem-faults`（从 `main` 开的），**改动都没有提交**。这次会话没有改集群上的任何东西，只读地看过。

- **压测留下的键把 `redis-gate` 占到了 66%**（505 MiB / 768 MiB；告警线 70%，order 在 85% 停止受理下单）。每个领到券的人留约 204 字节：幂等键 12-22 约 07:40 UTC 前陆续过期，`coupon:gate:bought:<批次>` 两个 hash（93 MiB）没有 TTL、没有代码删。coupon 受理时不看内存水位。**清掉之前不要再打 gated 的批次**（再来一轮 C2 那么大的就过 85%）。数字和四条可选的做法在[计划文件](plan/phase-8-coupon.md)“runbook 的命令在集群上试了一遍”一段。
- **runbook 的命令在集群上试过了**，都能用；[coupon-claim-gate.md](runbooks/coupon-claim-gate.md) 的“历史”补了两次真的响过的，[redis-gate-memory.md](runbooks/redis-gate-memory.md) 加了券的键这一条原因。
- **核销途中断库（R1）、断 Kafka（R2）的做法和注入前的假设登记了**，在计划文件“故障实验”一项下面，**没有动，等主人看**。发压用的新场景 `test/k6/couponorder.js`（Sonnet 写、主会话读过并加了 `SETTLE_DELAY_MAX`；本机冒烟过：批次 8、每秒 10 人次 30 秒，270 人次全部领到、下单，125 笔支付、145 笔取消，`recon -pairs coupon -settle 10s` 差异 0）。
- **MCP server 的版本号**：镜像里没有 `.git`，`version()` 取不到提交号；改成退而用 `OTEL_RESOURCE_ATTRIBUTES` 里的 `service.version`（镜像 tag）。只改了代码，agent 的镜像没有重新构建。
- **order 的测试本机为什么慢**：查到了，见“阻塞项”第一条。
- **定时的检查**：到期提醒（12-21 10:24 UTC 之后）还没到时间；本次会话里挂了一个 10:33 UTC 的一次性定时任务，会话关了它就没了，那时要手工看。
- **本机**：`make down` 了。本机库里多了券的模板 3、批次 8（冒烟用）。压测的结果在 `tmp/k6/8b-*`，旧表的导出在 `tmp/8b-moved-tables/`（都不入库）。
- **集群**：和上一个断点一样，没有动过。coupon `23e461d-p4`，`redis-gate` 的主库在 `redis-gate-1`，在响的只有 Watchdog（07:10 UTC）。
- 知道的小毛病：Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。上一个断点标的“约 07:25 UTC”比实际晚（这次会话 07:05 UTC 开始时它已经写好了）。

### 2026-12-21 写的，标的是“约 07:25 UTC”（悬崖修了并验证过，PR #49 合并）

**写于 2026-12-21 约 07:25 UTC。**PR #47、#48、#49 都合并了，工作区是干净的。**C1 发现的过载悬崖修了、在集群上验证了（C2），集群恢复了原状。**新的工作从 `main` 开分支。

- **领券三版的结论**在 [notes/8b-coupon-claim.md](notes/8b-coupon-claim.md)，每轮的数字在[计划文件](plan/phase-8-coupon.md)“视压测结果做领券第二版”一项。第二版现在：每秒 2000 人次以内全部放行、落库延迟 p99 0.5 秒；过载到每秒 6000 时放行留在 1600 到 2200（修之前塌到 550 到 975）；全部轮次和三个故障实验零超发。
- **悬崖怎么修的**：受理时闸门调用超时之后过 1 秒核对，占用在、没被认领就补发消息（`finishUnknownAdmission`）。和主人最初同意的“归还”不一样，原因和代价写在计划里，主人 12-21 同意了。代价：C2 里 27751 个收到 503 的人其实领到了券。
- **还留着的**：过载时每秒上千个 503，绝大多数超时发生在命令发出去之前（多半是 coupon 的 Redis 连接池，没有证实）。压到每秒几千人次时采集器会拒收遥测，那几档服务端的速率偏低。
- **集群上动了的**：coupon `23e461d-p4`（没有迁移；退回用 `1feb8f3-p4`）；`DestinationRule gateway-to-coupon` 并发 512、`Sidecar coupon` 入站 1024；`coupon_db` 的七张 `moved_*` 表没有了；`redis-gate` 的主库在 `redis-gate-1`。gateway 是平常的配置，KEDA 没有暂停。手工的 `recon-daily`（06:53 UTC）7 分 21 秒、差异 0。07:20 在响的只有 Watchdog（压完响过一阵 `OtelCollectorRefusing`，自己消了）。
- **本机**：`make down` 了。压测的结果在 `tmp/k6/8b-*`，旧表的导出在 `tmp/8b-moved-tables/`（都不入库）。
- **定时的检查**：到期提醒（12-21 10:24 UTC 之后）还没到时间。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-21 约 04:50 UTC 写的（调高并发上限压了 C1，发现悬崖；旧表删了）

**写于 2026-12-21 约 04:50 UTC。**PR #47、#48 合并了。**全局库的七张 `moved_*` 旧表删了；gateway 到 coupon 的并发上限调高后又压了一轮（C1），发现过了每秒 2000 多吞吐会塌下去；集群恢复了原状。**这些在分支 `phase-8b-claim-ceiling`（PR 见“当前状态”）。

- **领券三版的结论**在 [notes/8b-coupon-claim.md](notes/8b-coupon-claim.md)，每轮的数字在[计划文件](plan/phase-8-coupon.md)“视压测结果做领券第二版”一项。第二版现在：每秒 2000 人次以内全部放行、落库延迟 p99 0.5 秒；三个故障实验零超发（F3 清闸门的键丢了 7 个人）。
- **C1 的发现（没有修）**：过载时 coupon 调闸门超时（时限 300 毫秒），这些调用在 Redis 里其实执行了，留下没人认领的占用；它们触发背压的 `stale` 规则（门槛 16 个），几乎所有人被拒；被拒的请求照样跑受理的脚本，负载不降，于是放行从每秒 2000 掉到 550 到 975 并且不恢复。零超发、零丢失没有变。这一轮 3000 以上各档服务端的速率可能偏低（采集器拒收过遥测），结论靠的是 k6 的计数。
- **集群上动了的**：coupon `1feb8f3-p4`（就是 #48 的代码）；`DestinationRule gateway-to-coupon` 并发 512、`Sidecar coupon` 入站 1024；`coupon_db` 的七张 `moved_*` 表没有了（导出在本机 `tmp/8b-moved-tables/`）；`redis-gate` 的主库在 `redis-gate-1`。gateway 是平常的配置，KEDA 没有暂停。手工的 `recon-daily`（04:36 UTC）6 分 34 秒、差异 0。04:45 在响的除了 Watchdog 还有 `OtelCollectorRefusing`（压测留下的，拒收速率已经是 0，应当自己消掉，下次开工看一眼）。
- **本机**：`make down` 了。压测的结果在 `tmp/k6/8b-*`（不入库）。
- **定时的检查**：到期提醒（12-21 10:24 UTC 之后）还没到时间。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-21 约 04:15 UTC 写的（多行语句复压和三个故障实验做完）

**写于 2026-12-21 约 04:15 UTC。**PR #47（领券第二版）合并了。**落库改成了多行语句（PR #48，`1feb8f3`，CI 全过，没有合并），在集群上复压了、三个故障实验做完了、小结写了，集群恢复了原状。**分支 `phase-8b-land-multirow`。

- **结论**（细节在[计划文件](plan/phase-8-coupon.md)“视压测结果做领券第二版”一项，小结在 [notes/8b-coupon-claim.md](notes/8b-coupon-claim.md)）：多行语句之后落库到每秒 2300 张还没有到头（逐条时 690 到 800，第一版 200 到 330），延迟 p99 不到 1 秒。新的上限在 gateway 到 coupon 之间（边车的并发上限 128，推出来的，没有动）。
- **故障实验**：F1 杀 coupon 的 Pod，客户端零错误、零丢失；F2 `redis-gate` 主从切换，约 12 秒 503，零丢失（正常删 Pod 没有丢写入，强杀没有做）；F3 清闸门的键，丢了 7 个人、零超发，闸门比库偏大 34 张（设计里说的会在尾声收敛的那种偏差）。
- **顺带的**：修了同一批里同一张券的消息出现两次时整批被当成数据错误（每人限领不止 1 张才触发）；`coupon-batch-check.sh` 的第九条认负数了；前面几轮“coupon 没有 WARN 日志”那句没有依据（`kubectl logs` 只给当前的日志文件），“没有丢失”的依据是指标和核对，不变。
- **集群上动了的**：coupon 是 `1feb8f3-p4`（没有迁移）。`redis-gate` 的主库在 `redis-gate-1`（F2 切过去的，没有切回）；闸门里 `coupon:gate:*` 的键 03:58 UTC 全清了（批次下次被领时自己装载）。gateway 恢复了平常的配置，KEDA 没有暂停。手工的 `recon-daily`（03:58 UTC）6 分 17 秒、差异 0；在响的告警只有 Watchdog。
- **本机**：`make down` 了。压测的结果在 `tmp/k6/8b-g*`、`8b-m*`、`8b-f*`（不入库）。
- **定时的检查**：到期提醒（12-21 10:24 UTC 之后）还没到时间。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-21 约 02:35 UTC 写的（第二版上了集群、压完五轮，故障实验等主人看做法）

**写于 2026-12-21 约 02:35 UTC。**领券第二版提交了（PR #47，`9505bf9`、`8662c92`，CI 全过，**没有合并**），**部署到了集群，gated 的批次压完了五轮，集群恢复了原状。故障实验登记了具体做法，等主人看过再做。**分支 `phase-8b-claim-v2`。

- **压测的结论**（[计划文件](plan/phase-8-coupon.md)“视压测结果做领券第二版”的“集群”一项）：五轮零超发、零丢失，九条核对都成立，探针没有受影响。第二版的上限是落库，每秒 690 到 800 张（第一版 200 到 330）；到每秒 860 人次为止落库延迟 p99 不到 1 秒；过载时拒绝的是背压的 429，没有 503。
- **量出来的两件事**：落库慢在往返的次数，不在提交（一批的语句一条一条发，每条还要 prepare 一次）；`CLAIM_MAX_QUEUE` 的默认值 2000 太大（队列满时落库延迟 p99 30 秒），按现在的吞吐该是 400 到 500。两件都没有改，见“等主人定的”。
- **集群上动了的**：coupon 是 `8662c92-p4`，values 多 `REDIS_ADDR`，全局库迁移到 `00007`，多了 topic `coupon.claims`（8 个分区）和它的死信 topic、消费者组 `coupon.claims`，`redis-gate` 上多了 `coupon:` 前缀的键；告警规则和看板下发了（多 `CouponClaimLost`、`CouponLandingSlow`、`CouponGateHoldsStuck`）。gateway 压完恢复了平常的配置，KEDA 没有暂停。手工的 `recon-daily`（02:22 UTC）5 分 23 秒、差异 0。
- **本机**：`make down` 了（依赖都停着）。压测的结果在 `tmp/k6/8b-g*`（不入库）。
- **定时的检查**：`recon-daily` 12-20 21:30 UTC 那次成功、5 分 08 秒、差异 0。到期提醒（12-21 10:24 UTC 之后）还没到时间。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-21 约 01:15 UTC 写的（第二版的代码写完，没有提交）

**写于 2026-12-21 约 01:15 UTC。**主人 12-20 确认了第二版设计第 10 节的八件事（都按建议）。**领券第二版的代码写完了（设计第 9 节的 1 到 5），本机测试和端到端都过了，没有提交，没有动集群。**分支 `phase-8b-claim-v2`。

- **做了什么**：ADR-0072；迁移 `00007`、`coupon batch -gated`；受理（`service/gated.go`）、按批落库（`land.go`）、回收（`gatereaper.go`）；`pkg/stockgate` 加 `Reject`、`Idempotency`；`cmd` 接上 Redis、批消费者、开关 `coupon_gate`。清单、新的环境变量、测试在[计划文件](plan/phase-8-coupon.md)“视压测结果做领券第二版”的“实现”一项。
- **实现时改了设计的三处**（设计文档第 3、4.2、5 节已经照着改了，计划里有来由）：被库拒掉的占用用 `Reject` 而不是 `Abort`（否则丢失不收敛）；配额在落库的事务里数清楚之后按累计目标值去要（事务前估的会多要，留在一个 slot 上）；Redis 整个丢了时丢的是放行了还没落库的人（`coupon.claim.lost` 的原因 `hold_gone`）。
- **验证**：`gated_test.go` 13 个并发和故障场景；`make lint`、`make test`（coupon、pkg、api）通过；全仓库的 `make lint test`、`make test-faults` 通过（12-21，带 `GOFLAGS='-timeout=40m'`）；`make rules-test` 通过。本机端到端：300 张的批次正好 300、对账差异 0；每秒 1500 人次 30 秒全部领到，p99 18.5 毫秒（本机的数不是容量）。
- **本机**：`make up`（全套依赖）起着，服务停了；库里多了 gated 的批次 6（300 张，领完）、7（10 万张，领了 48747）；全局库迁移到了 `00007`；Redis 里有 `coupon:gate:*` 的键。
- **定时的检查**：`recon-daily` 12-20 21:30 UTC 那次成功、5 分 08 秒、差异 0（12-21 00:53 UTC 看的）。到期提醒（12-21 10:24 UTC 之后）还没到时间。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 19:00 UTC 写的（PR #46 合并，第二版的设计初稿）

**写于 2026-12-20 约 19:00 UTC。**抢券压测做完、PR #46 合并了（`e636475`，主人 12-20 说合并）；主人定了做领券第二版，走“以 Redis 为准、异步落库”。**第二版的设计初稿写了，等主人确认，代码还没有动。**分支 `phase-8b-claim-v2`，只有文档的改动，没有提交。

- **压测的结论**（[计划文件](plan/phase-8-coupon.md)“压测与故障实验”一项最后的“四个问题的答案”）：零超发、不超限领；第一版的上限是每秒 200 到 330 张，先到头的是每个 slot 的配额行（上限约等于 slot 数除以一次提交的耗时）；对照组只有每秒 16 到 32 张；探针的下单没有受影响。
- **第二版的设计**：[设计 8b（五）](design/8b-coupon-claim-v2.md)。复用 `pkg/stockgate` 当场决定放不放，放行后写 Kafka 就答 200，coupon 自己按批消费、一个事务落一批；MySQL 的条件更新和唯一键仍是最后一道。第 10 节有八件事等主人定。
- **`pkg/mysqlx.InTx` 的修改**（超时落在事务中间或提交之前时不再答 `INTERNAL`）合进 `main` 了。集群上只有 coupon 的 `51aa378-p4` 带了“提交之前”那一半，别的服务等各自下一次构建。
- **本机**：`make up-core` 起着，服务没有在跑；库里有冒烟留下的模板 2、批次 2 到 5。压测的结果在 `tmp/k6/8b-r*`（不入库）。
- **两项定时的检查还没到时间**：`recon-daily`（12-20 21:30 UTC；18:12 手工那次差异 0、5 分 09 秒）、到期提醒（12-21 10:24 UTC 之后）。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 18:25 UTC 写的（抢券压测做完，PR #46）

**写于 2026-12-20 约 18:25 UTC。**8b 的**抢券压测做完了（六轮），集群恢复了原状**；要不要做领券第二版等主人定。分支 `phase-8b-loadtest`，PR #46 开着（头两个提交 CI 全过）。

- **结论**（过程和每一轮的数在[计划文件](plan/phase-8-coupon.md)“压测与故障实验”一项，最后有“四个问题的答案”）：零超发、不超限领（每个批次八条关系都成立）；第一版的上限是**每秒 200 到 330 张**，先到头的是每个 slot 的配额行（行锁拿到提交做完，上限约等于 slot 数除以一次提交的耗时），不是 CPU；对照组（每张券改一次全局行）只有每秒 16 到 32 张；抢券时探针 3300 次下单全部成功。
- **修了一个问题**（`pkg/mysqlx.InTx`）：时限在事务中间或者提交之前到期时错误里没有超时，服务答成 `INTERNAL`。集群上 coupon 的 `51aa378-p4` 带了“提交之前”那一半；“事务中间”那一半压测之后才改，只在分支上。别的服务的镜像都没有带。
- **验证过的**：改动之前的两个提交过了 `make lint test`、`make test-faults`（两个按真实时间卡的用例各偶发失败一次，重跑通过，见“阻塞项”）和 CI；之后补的那一处过了 `pkg` 的 lint、`pkg` 和 coupon 的测试，**全仓库的没有重跑**。
- **本机**：`make up-core` 起着，服务没有在跑；库里有冒烟留下的模板 2、批次 2 到 5。压测的结果在 `tmp/k6/8b-r*`（不入库）。
- **两项定时的检查还没到时间**：`recon-daily`（12-20 21:30 UTC；18:12 手工那次差异 0、5 分 09 秒）、到期提醒（12-21 10:24 UTC 之后）。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 17:00 UTC 写的（压测的准备做完，等主人同意）

**写于 2026-12-20 约 17:00 UTC。**8b 的压测**准备做完了，集群上的压测登记了、等主人同意，还没有动集群**。分支 `phase-8b-loadtest`，没有提交。

- **做了的**（都在[计划文件](plan/phase-8-coupon.md)“压测与故障实验”一项下面）：k6 的抢券场景 `test/k6/claim.js`、对照组的 values（`LOADTEST_GRANT1=1`）、服务端指标里券的三条；本机冒烟零超发、计数核对差异 0；本机两组的爬坡跑通（数不是容量）。
- **顺手修了一个问题**（`pkg/mysqlx.InTx`）：时限在最后一条语句和提交之间到期时，错误里没有超时，服务答成 `INTERNAL`（会被边车数着摘除）。现在答降级错误，有测试。集群上的镜像都还没带这处修改。
- **验证过的**：`pkg` 里 `TestInTx*` 四个用例；四个脚本 `bash -n`；对照组的 values 渲染。**没有跑的**：全仓库的 `make lint test`、`make test-faults`（提交前要跑）。
- **本机**：compose 起着，七个服务没有在跑。库里多了冒烟留下的模板 2、批次 2 到 5（约 7 万张券，用户号 2^39 起）。
- **两项定时的检查还没到时间**：`recon-daily`（12-20 21:30 UTC）、到期提醒（12-21 10:24 UTC 之后）。
- 阶段 10 收尾了（PR #43 到 #45 合并，必做项都勾了，结论在 `docs/notes/10-load-and-faults.md`），不再有并行的会话。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 14:05 UTC 写的（分片部署到了集群，PR #42 合并）

**写于 2026-12-20 约 14:05 UTC。**分片（8b 第四项）**做完并部署到了集群**，PR #42 合并了（主人 12-20 说的）。

- **代码和文档**：[设计 8b（四）](design/8b-coupon-sharding.md)（第 11 节是实现时和初稿不一样的七处）、ADR-0070、[计划文件](plan/phase-8-coupon.md) 8b 第四项（每个子项做了什么、部署的登记和结果）。主人同意后补了过期任务监控的洞：指标 `coupon.expire.db.runs`、告警 `CouponExpireShardIdle`。
- **部署**（13:47 到 13:59 UTC）：`mysql-main` 多两个库；coupon 停写 32 秒跑 `migrate-shards`，换成 `51ffeb9-p4`；两个对账 CronJob 换成同一个 tag；告警规则下发了。手工跑的 `recon-daily` 差异 0；冒烟（领券、重放、核销、释放、旧券可见）都对。
- **PR #42 的 CI**：`ef96271` 上全部通过（14:14 UTC）。中间 `faults` 这个 job 失败过两次，两次是不同的用例，都是真实时间的短时限（记在“阻塞项”），第二次只重跑了这个 job 就过了。之后只推过改本文件的提交。
- **本机**：`make lint`、`make test`、`make test-faults`、`make e2e`、`make rules-test` 都过过（合并 `main` 的 PR #41 之后重跑了 lint、rules-test 和 pkg、coupon、recon 的测试）。compose 起着，七个服务没有在跑；被打断的那轮测试留下了一些 `test_*` 库没有清。
- **两项定时的检查还没到时间**：`recon-daily`（12-20 21:30 UTC，第一次用新镜像定时跑）、到期提醒（12-21 10:24 UTC 之后）。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 12:10 UTC 写的（分片本机做完，开了 PR #42）

**写于 2026-12-20 约 12:10 UTC。**阶段 10 的压测停了之后，**把分片的代码编译通过、测试改完、新测试写完，recon、脚本、集群的 values 都跟上了。没有动集群，没有提交。**上一段断点标的“约 12:30 UTC”是写错的时间（实际在这之前）。

- **做了的**（分支 `phase-8b-sharding`，细节和勾选在[计划文件](plan/phase-8-coupon.md) 8b 第四项下面）：coupon 按 slot 路由和配额的全部代码、`migrate-shards`、新旧测试；recon 的三个比对和计数核对改成读全局库加分片库（Opus 子 Agent 做的，主会话读过 diff）；`Makefile`、`run-local.sh`、`e2e.sh`、`recon.sh` 建并传两个分片库；集群的 values（coupon 三份、`mysql-main` 的库清单、`recon-daily`、e2e 的库清单）改了**但没有下发**；runbook `coupon-expire.md`、`recon.md`。
- **实现时和初稿不一样的七处**在[设计 8b（四）](design/8b-coupon-sharding.md)第 11 节。最要紧的一处：并发测试里初稿的领券会**死锁**（没有配额时事务回滚，撤掉了 `INSERT ... ON DUPLICATE KEY` 插入的行），领券改成了快慢两条路。
- **跑过的**：全仓库 `make lint` 通过。`make test`（带 `-timeout=40m`）分两段跑完：第一段到 order 的 `readmark` 有一个用例连本机 Redis 超时（“阻塞项”里记过的那一类，单独重跑通过），`make test` 停在那里，后面的模块另外补跑通过。本机 `make e2e` 通过；用 e2e 留下的数据跑 `DB_PREFIX=e2e_ scripts/recon.sh -pairs coupon,refund`，差异 0。`make test-faults` 的结果见本节最后一条。
- **没做的**：部署到集群（要停写一两分钟跑 `migrate-shards`，要先登记并问主人）；集群上的 e2e；压测。
- **`pkg/` 和 order 被改了**（`pkg/sharding` 加 `CouponLayout`、新包 `pkg/sharding/shardmeta`，order 的 `store.EnsureShardMeta` 转调它）：和阶段 10 的会话有交集，合并时按并行线的约定第 ④ 条。
- **两项定时的检查都还没到时间**，没有做：到期提醒（12-21 10:24 UTC 之后）、`recon-daily`（12-20 21:30 UTC 那次）。
- **本机现在**：compose 起着（12:01 UTC 前后被整套重启过）；被打断的测试留下了一些 `test_*` 库没有清；（`make up-core` 建了 `coupon_db_0`、`coupon_db_1`，是空的，没有跑过迁移）；七个服务没有在跑；e2e 的库（`e2e_*`）留着。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。
- `make test-faults`：第一次被本机 compose 的重启打断（12:01 UTC 前后，不算数），阶段 10 跑完后重跑，41 个包全过。之后把 `main`（PR #41，阶段 10 上集群）合了进来，三个文件有冲突（`mysql-main.yaml`、`recon/cronjob.yaml`、`e2e-lib.sh`，两边都留），合并后重跑了 `make lint`、`make rules-test` 和 pkg、coupon、recon 的测试，都过。

### 2026-12-20 写的，标的是“约 12:30 UTC”（分片的代码写了没编译）

**写于 2026-12-20 约 12:30 UTC。**主人确认了分片设计的七件事（都按建议），并说阶段 10 的会话在压测。**写了 ADR-0070 和分片的大部分代码，但一行都没有编译、没有跑过测试**（k6 在跑时本机不构建、不跑测试）。没有动集群，没有提交。

- **文档**：[设计 8b（四）](design/8b-coupon-sharding.md)（已确认）、[ADR-0070](adr/0070-coupon-sharding-batch-quota-per-slot.md)。
- **写了的代码**（分支 `phase-8b-sharding`，都没提交；细节在[计划文件](plan/phase-8-coupon.md) 8b 第四项下面）：`pkg/sharding`（`CouponLayout`）、新包 `pkg/sharding/shardmeta`（order 改成转调它）；coupon 的迁移 `00005`、`00006` 和 `migrations_shard/`；`internal/store` 按 slot 路由加配额的两步；`internal/service` 的领券、过期、提醒、锁券、退款、试算的调用点；`cmd/coupon` 的 `dbs.go`（开三个库、迁移、核对 `shard_meta`）、`migrate.go`（`migrate-shards`）、`main.go`、`admin.go`。只跑过 `gofmt`。
- **没有动的**：coupon 的所有测试（现在一定编不过：`store.New` 的签名变了）、recon、脚本、chart、runbook。
- **`pkg/` 和 order 被改了**（`shardmeta`）：和阶段 10 的会话有交集，合并时按并行线的约定第 ④ 条。
- **两项定时的检查都还没到时间**，没有做：到期提醒（12-21 10:24 UTC 之后）、`recon-daily`（12-20 21:30 UTC 那次）。
- **本机现在**：compose 起着；七个服务没有在跑；这次没有跑测试。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 10:50 UTC 写的（分片设计初稿）

**写于 2026-12-20 约 10:50 UTC。**新会话从 `main` 开了分支 `phase-8b-sharding`，**写了 8b 第四项（用户券表分片）的设计初稿，等主人确认；没有改代码，没有动集群，没有提交。**

- **设计**：[设计 8b（四）](design/8b-coupon-sharding.md)。8 个 slot、2 个分片库加 1 个全局库；只有领券跨库，建议把批次的库存按 slot 分配额（领券仍是本地事务，不超发靠四条单库的不等式）；已有数据停写搬一次。**要主人定的七件事在第 10 节。**
- **ADR 还没有写**（等主人定了再写，编号先看 `docs/adr/` 里最大的，另一个会话可能也在加）。计划文件 8b 第四项下面加了子项，都没有勾。
- **两项定时的检查都还没到时间**，没有做：到期提醒（12-21 10:24 UTC 之后）、`recon-daily`（12-20 21:30 UTC 那次）。
- **工作区**：`phase-8b-sharding` 上有没提交的四个文件（设计、计划、本文件和 `progress/phase-8.md`），都是文档。
- **本机现在**：compose 起着；七个服务没有在跑；这次没有跑测试。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 10:00 UTC 写的（PR #39 合并、过期处理部署到集群）

**写于 2026-12-20 约 10:00 UTC。**主人说了“合并 PR”“过期处理部署到集群”“本机的 17 个 `test_*` 库删掉”，三件都做了。**PR #39 合并了（CI 39 项全过）；8b 第三项（券过期处理）部署到了集群并验证过。**

- **部署**（过程和结果在[计划文件](plan/phase-8-coupon.md) 8b 第三项最后一个子项下面）：只换 coupon，镜像 `c358108-p4`，09:21 UTC 滚动；迁移 `00004` 主从都在；topic `coupon.events` 建好；告警规则和看板下发了，新指标的名字和规则一致。滚动期间探针没有失败，告警只有 Watchdog。
- **冒烟**：两分钟后到期的券到期 17 秒后被落成 `EXPIRED`，有流水，“我的券”里是 `expired`；手工 `/app/coupon expire` 跑得通。
- **没有验证的**：一条真的提醒发到 `coupon.events`。库里留了一张 49 小时有效的券（用户 88000003，`remind_at` 是 12-21 10:23:38 UTC），那之后的一轮应该发出一条。
- **部署的记录在 PR #40**（只有文档，CI 39 项全过），主人 12-20 同意合并；合并之后工作区回到干净的 `main`，两个新会话从那里各开分支。`ROADMAP.md` 的阶段 8、阶段 10 两行改成了现在的状态。
- **PR #39 的 CI**：`faults` 用了 10 分 45 秒（上一个 PR 6 分 43 秒），没有查原因；其余持平或更快。
- **本机现在**：compose 起着；七个服务没有在跑；三个 MySQL 实例上都没有 `test_*` 库。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 08:40 UTC 写的（过期处理提交、开 PR #39）

**写于 2026-12-20 约 08:40 UTC。**主人说了“可以”（提交、推送、开 PR）。**8b 第三项（券过期处理）提交并推送了（`phase-8b-expiry`，PR #39，没有合并），集群没有动。**

- **提交**：`2073c7c`（代码、迁移、告警、看板、runbook）、`c8bf8f0`（设计、ADR-0069、计划），之后一个记这一段的文档提交。做了什么在[计划文件](plan/phase-8-coupon.md) 8b 第三项下面，和设计初稿不一样的七处在[设计 8b（三）](design/8b-coupon-expiry.md)第 10 节。
- **提交前的验证**：`make lint` 0 问题；`make test` 全部通过（1205 秒，带 `GOFLAGS='-timeout=40m'`）；`make e2e`、`make rules-test` 通过；`make test-faults` 各模块通过，其中 order 有四个用例在本机各失败过一次、单独重跑 5 遍都过（见“阻塞项”第二条）。**CI 的结果写这一段时还没有出来。**
- **部署后要核对的**：新指标在 Prometheus 里的名字是按约定推的（`coupon_expire_lag`、`coupon_expire_rounds_total` 等）；runbook 里 `kubectl exec ... /app/coupon expire` 没有在集群上跑过；集群的 Kafka 允不允许 coupon 建和写 `coupon.events` 没有查。
- **本机现在**：compose 起着；七个服务没有在跑。`mysql` 里有 17 个 `test_*` 库，是这次一轮超时的 `make test-faults` 留下的（没有删）。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 07:30 UTC 写的（PR #38 合并、过期处理本机写完没有提交）

**写于 2026-12-20 约 07:30 UTC。**主人说了“合并 PR #38，过期处理六件事都按建议”。**PR #38 合并了；8b 第三项（券过期处理）在本机写完了，全部在 `phase-8b-expiry` 的工作区里，没有提交、没有推送，集群没有动。**

- **做了什么**（[设计 8b（三）](design/8b-coupon-expiry.md)，[ADR-0069](adr/0069-coupon-expiry-lazy-check-plus-sweeper.md)）：过期任务（`ExpireRound`，先不加锁找候选、再按券号加锁核对）；到期提醒（`remind_at` 列、`RemindRound`、`event.v1` 的 `CouponEvent` 经本地消息表发到 `coupon.events`）；迁移 `00004`；coupon 进程里的循环、两个开关、Kafka 生产者和中继；`coupon expire` 子命令。细节在[计划文件](plan/phase-8-coupon.md) 8b 第三项下面，和设计初稿不一样的七处在设计第 10 节。
- **验证**：`make lint` 全仓库 0 问题；coupon、api、recon 模块的 `make test` 通过；`make e2e` 通过（含新的 `TestCouponExpires`）。**没有跑的**：其余模块的 `make test`（这次只给 `event.v1` 加了消息，没有改它们）、`make test-faults`。提交前要跑全。
- **告警、看板、runbook** 也做了（两条 warning 告警、看板三个面板、`docs/runbooks/coupon-expire.md`），`make rules-test` 通过。**指标在 Prometheus 里的名字是按约定推的，部署后要核对**；runbook 里手工跑 `/app/coupon expire` 的命令没有在集群上跑过。
- **本机现在**：compose 起着；七个服务没有在跑。order 的测试本机仍然慢（818 秒），旧测试库不是原因（见“阻塞项”第一条）。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 07:10 UTC 写的（PR #38 的 CI 通过、过期处理的设计草稿）

**写于 2026-12-20 约 07:10 UTC。**这次会话没有动代码、没有动集群、没有提交。**8b 第三项（券过期处理）的设计草稿写了，等主人定；PR #38 的 CI 全部通过，等主人说合不合并。**

- **PR #38**：CI 全部通过（`faults` 6 分 43 秒，order 的测试 job 6 分 19 秒），可以合并（没有冲突）。集群上跑的就是这个分支的 `27a2035-p4`。
- **过期处理的设计**（[设计 8b（三）](design/8b-coupon-expiry.md)，草稿）：能不能用仍然读时判断，任务只把 `AVAILABLE` 落成 `EXPIRED`；任务在券服务进程里，先不加锁找候选、再按券号加锁核对；提醒用 `remind_at` 列加扫表，按用户合并成一条事件经本地消息表发出。第 8 节有六件事等主人定。
- **工作区里没有提交的**（都是文档，在 `phase-8b-refund` 上）：`docs/design/8b-coupon-expiry.md`、计划文件、本文件、`progress/phase-8.md`。PR #38 合并之后开新分支再提交更干净。
- **本机现在**：compose 起着；七个服务没有在跑。旧测试库删掉之后重新量了 order 的测试：`internal/service` 包仍然是 818 秒（见“阻塞项”第一条），跑完没有留下 `test_*` 库。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 05:45 UTC 写的（退款分摊提交、开 PR #38、部署到集群）

**写于 2026-12-20 约 05:45 UTC。**主人说了“提交、推送、开 PR”“部署到集群”“旧测试库清一下”，三件都做了。**8b 第二项（退款分摊）提交并推送了（`phase-8b-refund`，PR #38，没有合并），部署到了集群并从入口验证过。**

- **提交**：`cd6a4ba`（代码）、`2652997`（文档）、`27a2035`（`recon-daily` 加 `refund`、部署的登记），之后一个记部署结果的文档提交。CI 除 `faults` 还在跑之外都通过（写这一段时）；order 的测试 job 5 分 23 秒（之前 4 分 16 秒）。
- **部署**（过程和结果在[计划文件](plan/phase-8-coupon.md) 8b 第二项最后一个子项下面）：镜像 `27a2035-p4`，按 coupon、payment、order、gateway 一次滚动一个（05:32 到 05:34 UTC）。三个库的迁移在主从上都在。滚动期间探针没有失败，告警只有 Watchdog。
- **冒烟**：两张券的订单（35700 分）分两次退（11900 加 23800），支付单的 `refunded_amount` 等于收的钱，补贴 666 加 1334、333 加 667，两张券退回，订单和支付单状态不变，库存不退。新的 recon 镜像只读地跑 `refund`、`coupon` 两对，差异 0。
- **对账**：两个 CronJob 换成 `27a2035-p4`，`recon-daily` 多一对 `refund`。**`refund/paid` 在支付单那一侧是一次全表扫描（573 万行约 4 秒）**，设计里没有预见到。
- **本机现在**：compose 起着；七个服务没有在跑。`mysql` 里 217 个旧的 `test_*` 库删了（加上之前删的 46 个，现在一个不剩）。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 02:15 UTC 写的（退款分摊本机写完、没有提交）

**写于 2026-12-20 约 02:15 UTC。**主人 12-20 确认了退款设计的八件事（都按建议），**8b 第二项（退款分摊）的代码在本机写完了，全部在 `phase-8b-refund` 的工作区里，没有提交、没有推送，集群没有动。**

- **做了什么**（[设计 8b（二）](../design/8b-coupon-refund.md)，[ADR-0068](../adr/0068-refund-as-entity-cumulative-proration.md)）：`pkg/prorate`（累计应退减已退）；order 受理退款（`RequestRefund`、`ListRefunds`，每个 slot 两张表）并消费 `refund_completed`；payment 消费 `refund_requested`（带上限的条件更新）；coupon 消费 `refunded`（记每张券退回的补贴，整单退完时退券）；gateway 两个接口；recon 新的一对 `refund`、`coupon` 对认 `RETURNED`；`scripts/expand.sh` 的表清单。
- **验证**：`make lint` 0 问题；各模块 `make test` 通过；`make e2e` 通过（含两个退款用例）；`make test-faults` 通过（`readmark` 的 `TestStampConcurrent` 偶发失败一次，没有改过那个包，重跑 10 次都过）。**order 的 `internal/service` 包本机要 820 秒，要带 `GOFLAGS='-timeout=40m'` 才跑得完**（见“阻塞项”第一条）。
- **和设计初稿不一样的三处和初稿漏掉的两处**在设计第 12 节，计划变更记了（归档不带退款表、条件更新不要求 `notified`、0 分的退款不走条件更新；`coupon/held` 两侧都要改、`refunded` 先于 `paid` 到时先补核销）。对账没有做的几条在设计第 8 节。
- **本机现在**：compose 起着；七个服务没有在跑。`mysql` 里有 217 个更早的测试留下的 `test_*` 库（没有连接，没有删）。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 01:00 UTC 写的（退款分摊的设计草稿写完、等确认）

**写于 2026-12-20 约 01:00 UTC。**PR #37 合并了（`main` 在 `cfcbfb3`），之后从 `main` 开了 `phase-8b-refund`（没有提交、没有推送）。**8b 第二项（退款分摊）的设计草稿写完了，等主人确认；代码一行没写，集群没有动。**

- **设计**：[设计 8b（二）](design/8b-coupon-refund.md)。要点：现在没有退款的入口，先造入口（用户对已支付的订单按行按件申请）；退款是订单下面独立的实体，订单和支付单的状态都不动；金额按“累计应退减已退”算，用户、店铺券、平台券三方各自向下取整；不重算券；钱走事件（order、payment、coupon 各按 `refund_id` 幂等）；整单退完时退券；不回库存。
- **工作区里没提交的**：`docs/design/8b-coupon-refund.md`（新）、`docs/plan/phase-8-coupon.md`、本文件、`docs/progress/phase-8.md`。
- **本机现在**：compose 起着；七个服务没有在跑。`e2e_*` 的库是 e2e 留下的。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-20 约 00:10 UTC 写的（8b 第一项部署到集群之后）

**写于 2026-12-20 约 00:10 UTC。**PR #36 合并了（12-20，`main` 在 `f5ae974`），之后从 `main` 开了 `phase-8b-followups`（PR #37）。**8b 第一项（叠加与最优券）做完了：12-19 23:56 到 12-20 00:02 UTC 部署到了集群并从入口验证过。**

- **部署**（过程和结果在[计划文件](plan/phase-8-coupon.md) 8b 第一项最后一个子项下面）：镜像 `b08e397-p4`，按 coupon、inventory、order、gateway 一次滚动一个。`coupon_db` 的迁移 `00002`、两个订单库和冷库的 `coupons` 列在主从上都在。滚动期间探针没有失败，告警只有 Watchdog。
- **冒烟**：试算推荐“店铺券加平台券”、两张券下单（优惠 3000、应付 9900）、支付后两张都核销；同层两张被拒绝；取消后两张退回；只带一张券照常。新的 recon 镜像一次性跑订单对券，差异 0。
- **没有验证的**：新旧版本并存时的带券订单；带券下单和试算的吞吐。recon 订单对券的耗时量到了：订单那一侧一遍 20 秒（“等主人定的”第 3 条）。
- **合并之后做的**（00:20 UTC）：`recon-daily` 带上了订单对券，两个对账 CronJob 的镜像换成 `b08e397-p4`；手工跑了一遍全量，4 分 55 秒，差异 0（[计划文件](plan/phase-8-coupon.md)“把券纳入对账”那一项）。
- **本机现在**：compose 起着；七个服务没有在跑。`e2e_*` 的库是 e2e 留下的。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-19 约 16:20 UTC 写的（8b 第一项的代码写完、部署之前）

**写于 2026-12-19 约 16:20 UTC。分支 `phase-8b-coupon`，PR #36 开着。8b 第一项（叠加与最优券）的代码全部写完，本机的测试和 e2e 通过；只剩“部署到集群”这一步，还没有动集群。**

- **做完的五步**（细节、测试和与设计不一样的地方都在[计划文件](plan/phase-8-coupon.md) 8b 第一项下面）：
  - coupon：迁移 `00002`（模板加层和“只能单独用”，新表 `coupon_lock_item`）、多券的 `Lock`（按券号从小到大加锁，全锁或全不锁）、核销和释放按明细、只读的 `Quote`。
  - inventory：`GetPrices`（直接读库，`stale` 恒为 `false`）。
  - order：下单请求和 `order.submit` 带券号列表、哈希、`advance` 把列表交给 `Lock` 并核对每张券的优惠、订单表加 `coupons`（热库 `00007`、冷库 `00003`）、事件带全部券号。
  - gateway：试算接口 `POST /api/v1/coupons/quote` 接上了；两张券的下单请求原样带给 order。
  - recon：订单对券多比“券号:优惠”的列表，`coupon/held` 认得一笔订单两张券；e2e 加了四个两张券的用例。
- **顺带修了 `pkg/mysqlx` 的迁移锁**：几个实例同时在空库上迁移会报 `missing zero version migration`（PR #36 的 CI 上 `pkg` 的 `TestMigrateConcurrentOnEmptyDB` 失败过一次）。锁现在包住整个 goose 的 `Up`。本机没有复现出原来的失败，原因是读源码定的，见计划文件。
- **新旧版本并存时的三条**（部署时要用）：次序是 coupon、order、gateway；旧实例写的没有明细的锁定记录、`coupons` 为 `NULL` 的订单新版本都读得了；一张券的请求哈希和 8a 逐字节相同。
- **本机现在**：compose 起着；七个服务没有在跑。`e2e_*` 的库是 e2e 留下的。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-19 约 15:15 UTC 写的（8b 第一项的纯计算和接口定义做完之后）

**写于 2026-12-19 约 15:15 UTC。分支 `phase-8b-coupon`，PR #36 开着。8b 第一项做完了两步：`rule` 的纯计算、proto 和 OpenAPI；gateway 修了一处并部署到了集群。都提交并推送了。**

- **8b 第一项**（[设计 8b（一）](design/8b-coupon-stacking.md)，[ADR-0067](adr/0067-coupon-stacking-by-layer.md)）：`rule` 的 `CheckStack`、`ApplyStack`、`Best` 写完并对着穷举核对过；proto 和 OpenAPI 改完（多券的 `Lock`、`Quote`、`GetPrices`、下单请求和订单上的券、试算接口）。**新的 RPC 和字段只有定义，服务端还没有实现**；gateway 先把两张券的下单和试算接口答成 503 `FEATURE_DISABLED`，细节和要换掉的两处在[计划文件](plan/phase-8-coupon.md) 8b 第一项下面。**下一步是 coupon：迁移 `00002`、`Lock` 多券、`Quote`。**
- **gateway：没配下游的功能不再报成“被人关掉”**（`degrade.Set.Absent`，`pkg/degrade` 和 gateway 的 `main.go`）。起因：13:08 部署的 gateway 第一次带阶段 10a 的代码，集群上没有 location，9 个开关启动时被关上，`DegradeSwitchLeftOff` 14:09 起响了 9 条。14:26 UTC 部署 gateway `ba71933-p4`（渲染结果只差镜像 tag），14:33 告警消失，这些接口照旧答 503。
- **coupon 的看板和告警** 14:18 UTC 下发：业务总览加一行“优惠券”；`ServiceMetricsMissing`、`ConsumerNotConsuming` 的清单补上 coupon；`BreakerOpen` 对 `coupon` 只看“打开”（细节在计划文件 8a 最后一项）。
- **`BreakerOpen`（order 的 `coupon`）13:23 到 14:01 UTC 响过**：上次验证之后一个 order 实例停在半开 39 分钟；14:01 用两个测试用户各下一笔带券订单再取消，闭合了。
- PR #36 的 CI 第一次只有 `faults` 失败（order 的 `TestPinExpires`，50 毫秒的真实时限，和改动无关），用例改稳了。`make test`（`pkg`）有一次失败没有看到是哪个用例，之后三遍都通过。
- **本机现在**：compose 起着，两个 Envoy 容器用的是新配置；七个服务没有在跑。`e2e_*` 的库是 e2e 留下的。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-19 约 14:30 UTC 写的（PR #35 合并、看板和告警下发之后）

**写于 2026-12-19 约 14:30 UTC。PR #35 合并了，从 `main` 开了分支 `phase-8b-coupon`；coupon 的看板和告警提交并下发到了集群；8b 第一项的设计草稿等主人确认，代码没有动。分支没有推送。**

- **8b 第一项的设计草稿**（[设计 8b（一）](design/8b-coupon-stacking.md)，多券叠加与互斥、最优券推荐）：等主人确认第 10 节的八件事。要点：券分店铺、平台两层，每层最多一张；逐层计算，复用 `rule.Apply`；几张券一个事务全锁或全不锁；推荐是只读的试算接口，最优组合用枚举。
- **coupon 的看板和告警**（细节在[计划文件](plan/phase-8-coupon.md)那一项下面）：业务总览加一行“优惠券”；`ServiceMetricsMissing` 和 `ConsumerNotConsuming` 的清单补上 coupon；`BreakerOpen` 对 `coupon` 只看“打开”不看“半开”。`make rules-test` 通过，14:18 UTC 下发，规则在 Prometheus 里正常。
- **`BreakerOpen`（order 的 `coupon`）13:23 到 14:01 UTC 响过**：上次验证熔断器之后一个 order 实例停在半开 39 分钟，带券下单没有受影响。14:01 用两个测试用户各下一笔带券订单再取消，熔断器闭合。原因在计划文件“在集群上验证券服务的熔断器”那一项的末尾，告警已经照上一条改了。
- **发现 9 条 `DegradeSwitchLeftOff` 在响（gateway，14:09 UTC 起），没有处理**：见“等主人定的”第 1 条。
- **本机现在**：compose 起着，两个 Envoy 容器用的是新配置；七个服务没有在跑。`e2e_*` 的库是 e2e 留下的。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 连不上（没有开端口转发），没有用到。

### 2026-12-19 约 13:30 UTC 写的（8a 提交并部署之后）

**写于 2026-12-19 约 13:30 UTC。阶段 8a 提交了，并且部署到了集群：券服务在跑，带券下单的整条链路在集群上从入口走通。分支推送了，开了 PR #35。**

- **提交**（分支 `phase-8-coupon`，这次 8 个提交，都推送了，PR #35）：order 接入和失败原因码、对账、e2e、集群的清单、文档两个。提交前 `make lint`、`make test`（110 个包）、`make e2e` 都通过。
- **订单对外给出失败的原因码**（主人 12-19 同意）：`Order.fail_reason`，只在 `failed` 时出现，proto 和 OpenAPI 都加了。
- **部署**（做法和结果在[计划文件](plan/phase-8-coupon.md)“部署到集群”那一项下面）：`mysql-main` 上建了 `coupon_db`；coupon、order、gateway 换成 `ee89a38-p4`；order 启动时给两个订单库和冷库加了列（热库 `INSTANT`，冷库三张表是空的）。滚动期间探针每分钟 60 次下单没有失败，除 Watchdog 外没有告警。
- **集群上的冒烟**（用户 88000001、SKU 1002、批次 1）：领券，带券下单（应付 109 元、优惠 20 元），支付后券变成已核销；另一张券下单后取消，券退回；拿已核销的券再下单，订单 `failed`、`fail_reason` 是 `COUPON_ALREADY_USED`；第三次领券被每人限领挡住。
- **部署前改了一个数**：order 到 coupon 这一跳的预算从 2 秒改成 3 秒。coupon 访问自己的库的时限是 2 秒，调用方的路由必须比它长（ADR-0047）；原来没有测试核对，现在有了。
- **券服务的熔断器主人定了保留**，并在集群上验证过（13:21 UTC 把 coupon 缩到 0 个副本约 40 秒）：带券的订单重试 5 次后失败，之后在受理时被拒绝；不带券的订单落库时间没有变；恢复后第一笔带券的订单成功，券都退回了。结果在计划文件那一项下面。
- **本机现在**：compose 起着，两个 Envoy 容器用的是新配置；七个服务没有在跑。`e2e_*` 的库是 e2e 留下的。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 这次会话连不上（没有开端口转发），没有用到。

### 2026-12-19 约 11:00 UTC 写的（提交和部署之前）

**写于 2026-12-19 约 11:00 UTC。阶段 8a 的 order 接入、对账、e2e 三项做完，本机 `make lint test` 和 `make e2e` 全部通过；改动都在工作区里，没有提交。**

- **order 接入**（主会话写的）：订单表和归档表加了券号和优惠的列；受理时券号算进请求哈希并随消息传下去；落库时在 `Reserve` 之后调 `coupon.Lock`，应付写“商品金额减优惠”；每一条订单事件都带券号。细节、测试、没做的事在[计划文件](plan/phase-8-coupon.md)“order 接入”那一项下面。
- **和设计不一样的一处，主人还没有看过**：order 里给券服务加了一个熔断器。券服务连续失败 5 次之后，带券的订单直接置为 `FAILED`（`COUPON_UNAVAILABLE`），不再原地重试。原因是落库的消费者没有重试上限，一笔等券服务的订单会停住整个分区，不带券的订单跟着等。写在 [ADR-0066](adr/0066-coupon-as-third-resource.md) 的“2026-12-19 补充”和 `plan-changes.md`。
- **对账**：`make recon RECON_ARGS="-pairs coupon"`，两个比对加一个计数核对，`-repair` 按订单的状态重放核销或释放（走券服务的接口）。对着真的券服务演练过：人为制造“付了款券没核销”“订单关了券没退”各一笔，都被发现并修好。
- **e2e**：`test/e2e/coupon_test.go` 五个用例（支付、取消、关单、券不可用、同一张券并发），走边车。顺带修了 `scripts/e2e.sh` 没有建 `e2e_coupon_db` 的问题（券服务合进来之后 `make e2e` 其实起不来）。
- **本机边车**：`deploy/envoy/order.yaml`（15185，2 秒）和 `gateway.yaml`（15086，3 秒）加了到 coupon 的出站；compose 的端口、`scripts/lib/sidecar.sh`、`run-local.sh` 跟着改了。两个 Envoy 容器已经用新配置重建。
- **工作区的状态**：分支 `phase-8-coupon`，上面三个提交已推送；这次的改动约 45 个文件，**没有提交**（主人没有要求）。`services/recon/go.mod` 多了对 `services/coupon` 的依赖（测试用它的迁移），这个要一起提交；`go work sync` 顺手改的 `services/gateway/go.mod` 不要带。
- **镜像的 Dockerfile 补了一行，没有构建验证过**：`deploy/docker/` 下三个 Dockerfile 原来没有复制 `services/coupon/go.mod`，而 `go.work` 里有这个模块，所以券服务合进来之后镜像其实构建不了。部署前先构建一次确认。
- **本机现在**：compose 起着（`make up`）；`e2e_*` 的库是 e2e 留下的，演练对账时改过又修好了，下次 `make e2e` 会重建。六个服务没有在跑。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。本机的 MCP server `oppenheimer` 这次会话连不上（没有开端口转发），没有用到。

### 2026-12-19 约 08:30 UTC 写的（order 接入之前）

**写于 2026-12-19 约 08:30 UTC。阶段 6 主人排的三件事做完并合进了 `main`；阶段 8（优惠券）写了设计和细化的计划，等主人定，还没有写代码。**

- **阶段 6**：留出集（O 18/24、基线 11/24，结果在[计划文件](plan/phase-6-agent.md)“留出集做最终测试”那一项下面）、线上换成最终配置 O、MCP server（[设计 6c](design/6c-mcp-server.md)、ADR-0065）都做完了，PR #32、#33、#34 合进了 `main`。线上的 Agent 是 `fb4c21b`，带 `/mcp`。本机的 Claude Code 里加了 MCP server `oppenheimer`（local 范围），用之前先开端口转发 `kubectl -n monitoring port-forward svc/agent 18080:8080`。
- **阶段 8**：[设计 8a](design/8a-coupon.md) 主人 12-19 确认了，取舍在 [ADR-0066](adr/0066-coupon-as-third-resource.md)。计划文件 [phase-8-coupon.md](plan/phase-8-coupon.md) 分成 8a（单券的整条链路）和 8b，每一项下面记着做了什么、没做什么、和设计不一样的地方。8a 到现在：
  - 做完：proto 和 OpenAPI、gateway 的两个接口、金额计算与分摊、数据模型、`services/coupon` 整个服务（领券、“我的券”、锁定、核销、释放、订单事件的消费者、建模板和批次的子命令），并发测试和本机冒烟通过。
  - 没做：order 接入（最要紧的一项）、本机边车里到 coupon 的路由、对账、e2e、部署。
- **order 还不认识券**：下单请求里的 `user_coupon_id` 现在被 order 忽略（proto 字段加了，order 的代码没动）。在 order 接入之前不要部署 gateway 的这一版。
- **提交并推送了**（12-19）：分支 `phase-8-coupon`（从 `main` 开的），三个提交（设计和计划、接口定义和 gateway、券服务），还没开 PR。`go work sync` 会顺手改 `services/gateway/go.mod`，和这件事无关，不要带进提交。本机的 compose 可能还起着（`make up-core`），`coupon_db` 里有冒烟留下的一个模板、一个批次、两张券。
- 知道的小毛病：MCP server 报给客户端的版本是 `unknown`。Agent 的 webhook 仍然关着。

## 从进度文件的“阻塞项与待确认”搬来的（2026-12-19，都是已经了结的）

- （已定）1 亿数据量：主人 2026-11-22 定了不做，理由在 `docs/notes/3b-capacity.md` 第 8 节。
- 内存测试已做完：memtest86+ 完整跑了两轮没有错误（2026-11-17，主人在开机菜单里跑的），之后已卸载。

## 主人定过的事

2026-12-21 从进度文件搬来的：

- 12-21：闸门里压测留下的键不删，等幂等键自己过期；内存的四条做法做前两条（coupon 受理看水位并且比 order 先停、批次结束后卸掉）；R1、R2 按登记的做；`phase-8b-redeem-faults` 提交、开 PR。
- 12-21：合并 PR #49，之后在新会话继续。
- 12-21（第二次）：PR #50 过了 CI 就合并、新的 coupon 镜像上集群；本机测试慢先量内存盘的方案；加核销滞后的告警。三件都做了。
- 12-21：悬崖按建议修（实际做成了“补发”，主人看过偏离后同意）；`23e461d-p4` 上集群再压一轮。
- 12-21：合并 PR #48；gateway 到 coupon 的并发上限调高再压一轮；七张 `moved_*` 旧表删掉。
- 12-21：合并 PR #47；落库改多行语句，先于故障实验、在实验里验证；三个故障实验按登记的做法做。
- 12-21：第二版提交、推送、开 PR（#47），上集群，压 gated 的批次，做故障实验，写小结。

- 12-20：第二版设计第 10 节的八件事都按建议（ADR-0072）。
- 12-20：领券第二版做，走“以 Redis 为准、异步落库”；合并 PR #46。
- 12-20：集群上的抢券压测可以做；`phase-8b-loadtest` 提交、推送、开 PR（#46），用这个提交构建 coupon 的镜像。
- 12-20：合并 PR #42；全局库里的七张 `moved_*` 旧表**等 8b 的压测做完再删**（删的时候是对集群的破坏性操作，动手前在计划里登记、和主人说一声）。
- 12-20：分片部署到集群；补过期任务监控的洞。
- 12-20：分片设计第 10 节的七件事都按建议（ADR-0070）；分片提交、推送、开 PR（#42）。
- 12-20：开两个新会话并行做阶段 8 和阶段 10 的收尾（约定在“当前状态”的“并行线”）；合并 PR #40。
- 12-20：部署的记录提交、推送、开 PR（#40）；之后在新会话继续。
从 `docs/PROGRESS.md` 的“主人已经定了的”原样搬来的。

- 12-20：合并 PR #39；过期处理部署到集群；本机的 17 个测试库删掉。
- 12-20：合并 PR #38；过期处理的设计第 8 节六件事都按建议（ADR-0069）。
- 12-20：退款提交、推送、开 PR（#38）；部署到集群；本机旧的测试库清掉。
- 12-20：退款设计第 10 节的八件事都按建议（ADR-0068）。
- 12-20：过期处理提交、推送、开 PR（#39）。

- 12-20：券服务不在时领券答 503 `UNAVAILABLE` 不改（gateway 对所有下游一致）；合并 PR #37；8b 接下来做退款分摊，先写设计。
- 12-20：熔断器打开时那条消息多等一次退避（分区停 3.6 秒）不改；没配 `COUPON_ADDR` 时带券的订单保持受理时拒绝；`recon-daily` 带上券（做了）；领券的 Redis 预筛留到 8b 压测之后。
- 12-20：8b 第一项按 coupon、inventory、order、gateway 的次序部署到集群。
- 12-19：PR #36 等 8b 第一项全部做完再合并。
- 12-19：8b 第一项的设计第 10 节八件事都按建议（ADR-0067）；没配下游的开关不报成“被人关掉”（改 gateway，不改告警）。
- 12-19：合并 PR #35；coupon 的看板和告警提交并下发；`BreakerOpen` 对 `coupon` 只看“打开”，runbook 里写明。
- 12-19：推送并开 PR（#35）。
- 12-19：券服务的熔断器保留（ADR-0066 的补充里的第一种做法），并做了集群上的验证。
- 12-19：订单失败的原因对外给出（`Order.fail_reason`）；阶段 8a 提交并部署到集群。
- 12-19：阶段 8 的设计第 11 节八件事都按建议（[设计 8a](design/8a-coupon.md)、ADR-0066）。
- 12-19：合并 PR #34，开始阶段 8。
- 12-19：MCP server 提交、推送、开 PR，并部署到集群。
- 12-19：合并 PR #33；MCP server 的设计第 8 节六件事都按建议（集群里的 `/mcp` 为主加本机 stdio；工具原样暴露加 `system_overview`；不加鉴权；仍然藏着 `chaos-mesh`；并发 4；官方 Go SDK v1.9.1 加 ADR）。
- 12-19：合并 PR #32；接下来的顺序是线上的 Agent 换成 O、做成 MCP server、转阶段 8。
- 12-19：跳过判分的抽查直接跑留出集，当天跑；文档里阶段的状态更新（`ROADMAP.md`）。
- 12-19：检索暂时不再评（花时间又花钱），代码留着不启用；判分的抽查暂时不做；**合并 PR #31**（合了，见“当前状态”）。
