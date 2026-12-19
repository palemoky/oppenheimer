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
| 阶段 | **6b（诊断 Agent 的补全与迭代），R1、R2、R3 都做完了（R3 12-18 跑完，最终配置定了 O），留出集 12-19 跑完（O 18/24、A 11/24）**：Tempo 的两个工具、Kubernetes 工具里 Istio 的六种资源、MySQL 只读工具都写完并验收了（12-07），第三步的工具到此齐了；提示词 v3 写了；**R2 2026-12-15 跑完了**（F 53/60、K 47/60，最终配置选 F；R1 之后模型换过版本，两轮不能比）。R1 的结果在[计划文件](plan/phase-6-agent.md) R1 那一项的最后一段（K 命中 34/60，A 是 21/60）。设计：[design/6b-agent-iteration.md](design/6b-agent-iteration.md)，6a 的设计：[design/6a-agent-eval.md](design/6a-agent-eval.md)，ADR-0062。6a 除了推后的主人抽查都做完了。阶段 4 只剩盲测（主人 2026-12-02 说推后） |
| 分支 | `phase-6c-mcp`（2026-12-19 从 `main` 开的，没有提交）；PR #32、#33 已经合进 `main`。提交时只 add 自己的文件 |
| 做完的 | 评测的设计、分集、历史运行存档、参赛者、编排脚本、判分器、汇总、28 加 40 份参照标注；6b 的评测四处、对照场景、运维备注、概况、轮数提示、提示词 v2；R1；三组工具、提示词 v3、R2；检索、`podstat`、R3；留出集 |
| 没做的 | 6a 留下的主人抽查判分器（推后）；6c 的 MCP server（代码写完，没有提交和部署）；Kafka 和 Redis 工具、模型分层、多 Agent 对比（都不是验收必须的） |
| 并行线 | 阶段 10 的 10a（`services/location`）和 6b 的检索层（`retrieval/`，ADR-0063）2026-12-03 合进 `main` 了（PR #23、#24），本分支也合了 `main`。MacBook 上接着做之前先拉 `phase-10a`、`phase-6b-retrieval`。断点在 `docs/plan/phase-10-lbs.md` 的“10a 断点”和 `docs/plan/phase-6-agent.md` 的检索那两节。本机 compose 多了 `redis-geo` 和 Postgres |

## 上次做到哪

**写于 2026-12-19 约 07:30 UTC。留出集和“线上换成 O”都合进了 `main`（PR #32、#33）；6c 的 MCP server 代码写完、本机验过，没有提交，没有部署。**

- **留出集的结果**在[计划文件](plan/phase-6-agent.md)“留出集做最终测试”那一项下面：O 18/24、A（基线）11/24，O 赢 4 个场景、平 4 个、没有输的（p 0.125）；对照 O 4/6、A 1/6。O 比开发集上的 56/60 低一截，弱在 app 类。判分每份一遍，主人的抽查没有做。
- **线上的 Agent 是最终配置 O**（镜像 `a2e5db3`，取舍在[设计 6b 的 5.8](design/6b-agent-iteration.md)）：概况、轮数提示、运维备注、提示词 v3、Tempo、Istio、MySQL、`podstat`。
- **MCP server**（[设计 6c](design/6c-mcp-server.md)，[ADR-0065](adr/0065-mcp-server-thin-adapter.md)，主人定了六件事都按建议）：适配层 `services/agent/internal/mcpserver`，`serve` 多了 `/mcp`（无状态的 Streamable HTTP），另有 `agent mcp`（stdio）。agent 模块的 `make lint test` 过了；本机用 `agent mcp` 对着集群的 Prometheus 走了初始化、列工具、调 `prom_alerts`。实现时定下的在设计 8.1。
- **没有提交**：分支 `phase-6c-mcp`（从 `main` 开的）。新文件：`services/agent/internal/mcpserver/`、`services/agent/cmd/agent/mcp.go`、设计 6c、ADR-0065。改了：`services/agent/cmd/agent/{main.go,serve.go,serve_test.go}`、`services/agent/go.{mod,sum}`、`go.work.sum`、`docs/adr/README.md`、`docs/infra/versions.md`、计划文件、本文件、`docs/progress/phase-6.md`。
- **没有部署**：集群里的 Agent 还没有 `/mcp`。Agent 的 webhook 仍然关着。

## 等主人定的

1. 抽查 12 份判分（材料在 `tmp/agent-eval/judge-spotcheck.md`，不入库）：推后了，不挡留出集；做了之后回头看留出集的结论要不要改。

主人已经定了的：

- 12-19：合并 PR #33；MCP server 的设计第 8 节六件事都按建议（集群里的 `/mcp` 为主加本机 stdio；工具原样暴露加 `system_overview`；不加鉴权；仍然藏着 `chaos-mesh`；并发 4；官方 Go SDK v1.9.1 加 ADR）。
- 12-19：合并 PR #32；接下来的顺序是线上的 Agent 换成 O、做成 MCP server、转阶段 8。
- 12-19：跳过判分的抽查直接跑留出集，当天跑；文档里阶段的状态更新（`ROADMAP.md`）。
- 12-19：检索暂时不再评（花时间又花钱），代码留着不启用；判分的抽查暂时不做；**合并 PR #31**（合了，见“当前状态”）。
- 12-18：**最终配置定 O**（F 加新观测），留出集跑 A 和 O；`s006` 改场景后跑验证（做了，过了）；检索先读完 S 没命中的 13 份再定（读完了）。
- 12-18：R3 剩下的 5 个场景 12-18 补跑，写进同一轮 `r3-v1`；稳态检查没过时等 2 分钟重试、最多 3 次（都做了）。
- 12-16：部署 `podstat`；R3 12-17 UTC 09:30 起压测、10:00 开始注入，期间暂停三个备份的 CronJob。
- 12-16：“补观测”的四件事都按建议（[设计](design/6b-pod-stats.md)第 10 节）：自己写 `podstat`；不报进程名；R3 跑 F、S、O、B 四个变体；R3 之前不配告警。
- 12-16：接入检索这一批提交并推送；R3 除了检索放“补观测”（按进程的内存、TCP 重传），先写设计给主人看，模型分层往后放。
- 12-16：接入检索的四件事都按建议（[设计](design/6b-knowledge-tool.md)第 8 节）：评测语料用 2026-11-24 的快照；只引用文档的证据由程序打回；不单独跑 R3，和下一批改动合成一轮；进最终配置的三个条件。
- 12-16：R2 的文档提交并推送；3 个卡住的占用清掉；留出集把 A 和 F 放进同一轮，跑之前主人抽查 12 份判分；`mysql_inspect` 改成也接受 Pod 名，提交并推送。
- 12-15：R2 当晚跑（不等 12-16）；Kafka 的 `offsets.retention.minutes` 不调；开机恢复的文档提交并推送。
- 12-07：R1 的文档提交并推送；R1 的记录备份到 NAS；**可以给三组 MySQL 加只读账号**（做 MySQL 只读工具时用，具体做法动手前登记在计划文件里）；开始做 Tempo；Tempo 的空块挪走并补告警；Tempo 那一批提交并推送；做 Istio 的类型，验收后下发 ClusterRole；Istio 那一批提交并推送；做 MySQL 只读工具；MySQL 那一批提交并推送；做提示词 v3 和 R2 的设计；R2 的强模型三个选项里选了“这一轮不放模型这一维”，提交并推送后按计划跑 R2；**现在关机、停掉 R2、做手册的第 1 到 4 步、提交并推送**。
- NAS 在集群开着的时候一直开着（12-07 问过：镜像仓库的存储一直挂着它，备份和 etcd 快照同步每天三个时段要用；要省电用硬盘休眠，不用定时关机）。这是给的建议，主人没有回话说照不照做。
- 同意跑 R1；改动提交并开 PR；R1 12-06 当天一口气跑，期间暂停备份的定时任务（都是 12-06）。
- 设计 6b 第 7 节的八件事都按建议（12-06）：先修评测再改 Agent、运维备注算数、场景之间加闸、R1 的四个变体、主要看 K 对 A 的成对检验、加“没有故障”的对照、更强的主模型放到 R2、计划照新的次序重排。
- 判分器的抽查推后到 6b 跑留出集之前，6b 先开始（12-06，记在计划变更里）。
- 停机超过 binlog 保留期不改配置、不加告警，照手册手工处理（12-06）：[runbooks/planned-shutdown.md](runbooks/planned-shutdown.md)，12-07、12-15 照着做过一遍。
- 6a 的九项（12-03，设计第 2 节）：参照标注主会话标、主人只抽查已经知道答案的场景；判分用 `deepseek-flash`、只在低谷价调；参赛者是 Mac mini 上的本地进程。
- 3c 留下的 A2 不做，A3 等下一次发压时顺带量；四条新告警不重验；`s028` 不进盲测；首选 leader 选举那两三秒不处理；DNS 的假地址在路由器上改（都是 12-03）。
- 盲测暂时不做；清单里剩下的 24 项类别留给盲测。
- 拐点以上比原来差先记着；入口 Envoy 的替身差 5m 不专门去挤。

## 下一步

主人 12-19 定的顺序：线上换成 O（做完）→ 做成 MCP server（6c，进行中）→ 转阶段 8。

1. **MCP server 收尾**（计划文件 6c 那一项下面两个没勾的）：主人说提交就提交（只 add 上一节列的文件）、推送、开 PR，等 CI 派给 Haiku；**部署要先问主人**（只换 Agent 的镜像，回退用 `AGENT_IMAGE_TAG=a2e5db3`）；部署后端口转发 `kubectl -n monitoring port-forward svc/agent 18080:8080`，在 Claude Code 里接上 `http://127.0.0.1:18080/mcp`（加 server 的命令和 `.mcp.json` 的写法对着 Claude Code 的文档核对，不凭记忆），列工具、答一个巡检问题，看 Agent 的日志和 `agent.mcp.calls`。接法写进 runbook。
2. 阶段 8（优惠券）：读 `docs/plan/phase-8-coupon.md`，从第一个没勾的任务开始。
3. 留出集带出来、没有排进去的两件：app 类为什么弱（`s012` 6 份都是“部分”）；对照场景排在影响大的场景后面会看到它的尾巴，以后排次序时对照放最前。
4. 等主人有时间：抽查判分器（`tmp/agent-eval/judge-spotcheck.md`，12 份；**新会话不要替主人填，也不要先把判分器和主会话的标注告诉主人**）；盲测（**和主人说话时不要讲没揭晓的场景的内容**，留出集的 8 个也在池里）。

## 集群现在

**节点、Pod、告警、故障对象是 2026-12-19 05:00 UTC（留出集结束之后）看的；MySQL、Redis、cdc、Kafka 是 12-15 12:45 看的；其余各条是 12-07 看的，没有重新核对。**

- 三个节点 Ready，`Kafka` 资源 Ready。探针起着，压测停着（12-19 04:57 UTC 留出集跑完后停的），**本机 compose 是停着的**（本机跑测试前先 `make up`）。没有进行中的故障实验，三个备份的 CronJob 都没有暂停；`oppenheimer` 和 `redis` 里各有几个 `spec` 为空的 `PodNetworkChaos` 对象（基线和 K7 的痕迹，没有删）。
- **在响的告警**：只剩 Watchdog。
- **镜像**：gateway、order、inventory、payment、orderindex `289bbed-p4`（带 V6）；cdc `a5e9bfd`；agent `a2e5db3`（12-19 换成最终配置 O；回退用 `AGENT_IMAGE_TAG=2ad4fab scripts/cluster/monitoring.sh agent`）。五个服务的 release 部署时**没有带 `GO_TAGS=faults`**（没有挂启动开关的 Secret）；只改 values 重新部署时照这样：`IMAGE_TAG=<它现在的 tag> scripts/cluster/services.sh deploy <服务>`，先 `render` 和 `helm get manifest` 比一下。构建带故障代码的镜像是 `GO_TAGS=faults scripts/cluster/images.sh all <服务...>`（tag 带 `-p4`），cdc 不带。gateway 按地址的限流是开着的（mixed 570 请求/秒从一个地址打，约三成请求是 429，这是常态）。
- **MySQL**：三组主从，主库都在序号 0，半同步 ON。三个从库的盘都是 12-06 08:40 UTC 前后新 CLONE 的（停电后重建）。`mysql-main`、`mysql-order-0` 的 helm release 12-06 多了一个 revision（核对时跑了 `middleware.sh mysql`，内容没有变；`mysql-order-1` 没有轮到）。`server.cnf` 有 `admin-address=127.0.0.1`，连接占满时从 Pod 里连 33062 进去。六个 Pod 都带 keepalive 的 sysctl（10、3、3），内存 requests 2304Mi、limits 2560Mi。binlog 保留 1 天。NAS 上多一份手工的 `mysql-main` 备份（`20261202T011724Z`）；最近一次备份是 12-17 19:00 到 20:02 UTC 定时的三份（都成功）；`recon-daily` 12-15 12:36 手工跑的一次差异 0，21:30 定时的那次成功。
- **Redis**：闸门主库回到了 `redis-gate-0`（开机后）；`redis-gate-1` 的卷里有 `broken-k8/`、`broken-k9/`，`redis-gate-0` 的卷里有 `broken-20261206/`，都是坏的 AOF（没有删）。缓存主库是 3（`k3s-server`）、4（`k3s-agent-2`）、5（`k3s-agent-1`），12-06 手工切过一次。
- **cdc**：`order-0` 管道 12-06 重做过全量，位点是新的；`order-1` 没有动。
- **分布**：五个服务各两个副本、分在两个工作节点；cdc 在 `k3s-agent-1`；入口 Envoy 两个工作节点各一个。优先级：gateway、order、inventory 是 100（不抢占），其余是 0。
- **SKU 下次从 14326 起**（14286 到 14325 是留出集用的，13986 到 14145 是 R1 用的，14146 到 14185 是 R2 用的，14186 到 14265 是 R3 用的，14266 到 14285 是验证 `s006` 用的）。gateway 两个副本的重启次数是 2 和 1（12-18 验证 `s006` 时被 OOM 杀的，计划内）。
- Loki（`loki-0`）的重启次数是 3（最后一次是 12-06 16:21 UTC 的 OOM，设计 6b 的 5.3），内存上限 3Gi、单次查询最多读 1 GB、时限 30 秒。
- Tempo（`tempo-0`）：块列表 12-07 00:04 UTC 恢复，当时有 1694 个块（平时约 120，积压的压缩和过期清理在消化）；卷里多了 `broken-20261206/`（一个全是 0 字节的块，没有删）。
- `monitoring` 里多了一个 ConfigMap `agent-ops-notes`（12-06 部署，`data` 现在是空的；压测起来时脚本往里写 `steady-load`，停的时候删）。
- Tempo 的块列表修好后恢复了（12-07 约 02:30 UTC 看的）：块数从 1694 降到 52，轮询没有再出错，除 Watchdog 外没有告警在响。
- Agent 的 ClusterRole `oppenheimer-agent-readonly` 12-07 多了 Istio 六种资源的只读。
- 三组 MySQL 12-07 各多了一个只读账号 `agent`（只有 `PROCESS`、`REPLICATION CLIENT`、`performance_schema` 的 `SELECT`），Secret `monitoring/agent-mysql-auth`。
- Agent 的 webhook 仍然关着。集群里的 Agent 不参加评测，12-19 起带概况、运维备注（ConfigMap 挂成卷）、Tempo、Istio、MySQL、`podstat`；它卷上的历史运行 2026-12-24 起陆续到期，本地已有一份。
- 操作端的 `kubectl` 要 `export KUBECONFIG=$HOME/.kube/oppenheimer.yaml`（脚本自己会设，手敲的命令不会）。

## 阻塞项与待确认

- **order 的 `TestDisplayReadGateLimitDoesNotTripBreaker` 在本机偶发失败过一次**（2026-12-02，`open redis: redisx: ping 127.0.0.1:6379: i/o timeout`，本机 compose 刚起来几分钟、同时在跑全仓库的测试；那一轮没有改 order 的代码，重跑通过）。没有查，再出现时再说。

- **`TestLandConcurrentRedeliveredShuffled` 在 CI 上偶发失败过一次**（2026-11-22，`0db0499`，重跑通过）：主人定了暂时不改，再出现时再说，见“3b 收尾”一段。

- **`pkg/cache` 的 `TestConcurrentColdKeyLoadsOnceInProcess` 在本机带 `-race` 时偶发失败**（2026-11-24 发现，`loaded 2 times, want 1`，和当天的改动无关）。**直接原因查到了（2026-11-24 09:10 UTC，用一份带日志的临时用例，已删）**：每次失败都恰好有一个 `Get` 开头那次读 Redis 超过了 200 毫秒的短时限（`readTimeout`，日志 `cache read failed, loading from source ... context deadline exceeded`）。它被当成“Redis 不可用”，不再碰 Redis、直接回源；这时第一趟回源（100 毫秒）已经结束，singleflight 里没有可搭的，于是多回源一次。**这是代码按设计在走**（1d 的 6.18：Redis 挂住时不让请求等），不会读到错的值；用例断言的“恰好 1 次”默认了没有一次读会超过 200 毫秒。失败率：机器空闲时 30 次里 3 次，有别的编译在跑时 40 次里 6 次；先用 100 个并发的 `PING` 把连接池预热之后降到 100 次里 2 次、150 次里 2 次（仍然是同一条日志）。**没有查到的**：预热之后为什么还会有读超过 200 毫秒（连接池 32 个连接、100 个并发，带 `-race`；失败的那几轮里同时有 5 到 10 个 `Get` 慢到 190 毫秒以上，像是一批连接一起卡了一下，没有再往下查）；不带 `-race` 会不会出现没有试。**主人定了按建议改（2026-11-24）**：`Config.ReadTimeout`（默认仍是 200 毫秒）加了，这个用例把它设成 5 秒，并且先用并发的 `PING` 把连接池建满（`warmPool`）。**改完失败率从约一成降到 300 次里 2 次，没有清零**：剩下的失败每次都卡整整 1 秒，日志是 go-redis 自己的读超时（`i/o timeout`）。继续查到的：新建的 go-redis 客户端上 100 个并发的首次 `GET`，约 9% 超过 150 毫秒，集中在 1 秒，最长 4 秒（像 TCP 握手重传的间隔）；8 个并发时一次都没有；不经过 go-redis、直接 TCP 连 8 个并发也没有。**推断（没有证实）**：一下子建几十条连接时，本机经容器端口转发（OrbStack）偶尔有连接卡住，是本机环境的事，不是缓存的逻辑；连续跑几百遍时前一遍留下的大量建连断连 让它更容易出现。CI（Linux）上这个用例有没有失败过没有专门查。再出现时先看是不是卡 1 秒。

- （已定）1 亿数据量：主人 2026-11-22 定了不做，理由在 `docs/notes/3b-capacity.md` 第 8 节。

- 内存测试已做完：memtest86+ 完整跑了两轮没有错误（2026-11-17，主人在开机菜单里跑的），之后已卸载。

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
| [progress/phase-6.md](progress/phase-6.md) | 6a：2026-12-03 起每次会话的断点 |
| [progress/phase-4.md](progress/phase-4.md) | 4a、4b：2026-11-24 到 12-02 每次会话的断点；“4b：B3 的准备”“4a 收尾”“Agent 的模型后端可换”“mysql-main 的内存”等分段记录 |
| [progress/phase-3.md](progress/phase-3.md) | 3a 到 3e：3b 各轮压测、“3b 收尾”、3c 告警质量检查、3d、3e；“开发和操作搬到 Mac mini” |
| [progress/phase-2.md](progress/phase-2.md) | “2a 做到哪”“2c 做到哪”“2d 做到哪” |
| [progress/phase-1.md](progress/phase-1.md) | 1c、1d 时写的“上次做到哪”“下一步”，各步骤留下没做的事 |
| [progress/session-log.md](progress/session-log.md) | 2026-11-11 到 11-17 的会话日志（含教训） |
| [progress/plan-changes.md](progress/plan-changes.md) | 计划变更记录（还在用，接着往后加） |
