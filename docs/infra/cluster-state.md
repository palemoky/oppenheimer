# 集群现在的状态（明细）

`docs/PROGRESS.md` 的“集群现在”只写概况，这里是明细。**动集群之前先读这里。**

怎么更新：动过集群之后把对应的小节**整节改成现在的样子**，不在下面叠新的一条，小节标题后面写上是哪天核对的。经过（几点做的、release 第几版、探针成功几次）不写在这里。没有重新核对过的不要当成事实，用之前先看一眼集群。

## 概况（2026-12-28，开机并部署 #73 之后）

- 八个业务服务各 2 个副本，探针 1 个，cdc 和三个 recon 的 Deployment 开着；gateway、order 的 ScaledObject 没有暂停的注解。探针每分钟 60 次全部成功；换镜像之后的第一次 `recon-hourly` 差异 0。
- 三个节点 Ready；三组 MySQL 主从追平、半同步 ON，cdc 的两条管道追平；Kafka Ready。
- 在响的告警：Watchdog，另有 `MySQLBackupStale`（三条）和 `ReconNotRunning`（`recon-daily` 的一条），是停机期间错过了定时任务，等下一次成功自己恢复（[planned-shutdown.md](../runbooks/planned-shutdown.md)“开机之后”第 6 步，没有手工补跑）。
- 没有进行中的压测和故障实验，没有 `NetworkChaos`，命名空间 `oppenheimer-e2e` 不在，三个备份的 CronJob 没有暂停。
- `redis` 命名空间里有六个 `spec` 为空的 `PodNetworkChaos`（属主是 `redis-cache` 的 Pod），没有删。
- 操作端的 `kubectl` 要 `export KUBECONFIG=$HOME/.kube/oppenheimer.yaml`（脚本自己会设，手敲的命令不会）。
- 停机再开机照 [planned-shutdown.md](../runbooks/planned-shutdown.md)。

## 镜像（2026-12-28）

| 组件 | 现在 | 退回用（由近到远） |
|---|---|---|
| inventory | `a4b32cf-p4` | `f1a822f-p4`、`a52a86f-p4`、`b08e397-p4` |
| location | `a4b32cf-p4` | `f1a822f-p4`、`a52a86f-p4`、`b46741e-p4` |
| order | `a4b32cf-p4` | `f1a822f-p4`、`a52a86f-p4`、`54a41b4-p4` |
| payment | `a4b32cf-p4` | `f1a822f-p4`、`a52a86f-p4`、`27a2035-p4` |
| gateway | `a4b32cf-p4` | `a52a86f-p4`、`b46741e-p4`、`e50dbfc-p4` |
| coupon | `a4b32cf-p4` | `a52a86f-p4`、`54a41b4-p4`、`203bb57-p4` |
| risk | `a4b32cf-p4` | `a52a86f-p4`、`54a41b4-p4`、`e50dbfc-p4` |
| orderindex | `a4b32cf-p4` | `289bbed-p4` |
| cdc | `a4b32cf` | `a5e9bfd` |
| `recon-changes`、`recon-hourly`、`recon-daily` | `a4b32cf-p4` | `51ffeb9-p4` |
| `recon-stock` | `6b115e4` | |
| `recon-totals` | `4cf911d` | |
| 探针 | `chaos:e3c3ca7` | |
| 压测和对账工具（`LOADTEST_IMAGE_TAG`） | `chaos:848a1ad-r9` | |
| 诊断 Agent | `fb4c21b` | 只退掉 MCP 用 `a2e5db3`，最小版本 `2ad4fab` |

- `a4b32cf` 是 `main` 上 #73（代码简化）的合并提交。八个服务、cdc、`recon-changes` 和两个对账 CronJob 都在这个提交上；`recon-stock`、`recon-totals`、探针、Agent 没有换。
- **`a4b32cf` 起列表型的环境变量只按逗号拆，有空的一项（包括结尾多一个逗号）就拒绝启动**；退回到更早的镜像没有这条限制。改 values 里的 `KAFKA_BROKERS`、各个 DSN 列表、`CDC_*` 时注意。
- 上表的退回都没有迁移要回滚。**coupon 不能退回分片之前（2026-12-20 之前）的镜像**：旧表已经删了。
- 镜像是带 `faults` 标签构建的（`GO_TAGS=faults scripts/cluster/images.sh all <服务>`，标签带 `-p4`；cdc 不带），**部署时不带 `GO_TAGS`**（没有挂启动开关的 Secret）。只改 values 重新部署：`IMAGE_TAG=<它现在的标签> scripts/cluster/services.sh deploy <服务>`，先 `render` 和 `helm get manifest` 比一下。
- Agent 换版本：`AGENT_IMAGE_TAG=<标签> scripts/cluster/monitoring.sh agent`。

## 节点和调度（2026-12-26）

- 业务服务各两个副本，分在两个工作节点；cdc 在 `k3s-agent-1`；入口 Envoy 两个工作节点各一个；`strimzi-cluster-operator`、`redis-risk`、`redis-geo` 在 `k3s-server`。
- 优先级：gateway、order、inventory 是 100（不抢占），其余是 0（ADR-0058）。
- 两个工作节点的 kubelet 放行了 `net.ipv4.tcp_retries2`（`allowedUnsafeSysctls` 三项）。
- **在 `k3s-agent-1` 上加任何带 requests 的东西之前先算 ADR-0080“后果”里的那笔账。** chaos、bench、集群 e2e 在 `oppenheimer-e2e` 里起全套副本放不下，12-26 是降副本跑通的。

## MySQL（2026-12-28）

- 三组主从，主库都在序号 0：`mysql-main-0`、`mysql-order-1-0` 在 `k3s-agent-2`，`mysql-order-0-0` 在 `k3s-agent-1`。半同步 ON。
- 六个实例：`tcp_retries2=6`（ADR-0083；回退：chart 的 `tcpRetries2` 设成 `null` 再 `middleware.sh mysql`），keepalive 的 sysctl 是 10、3、3（ADR-0060），内存 requests 2304Mi、limits 2560Mi，binlog 保留 1 天。
- `server.cnf` 有 `admin-address=127.0.0.1`：连接占满时从 Pod 里连 33062 进去。
- 各有一个只读账号 `agent`（`PROCESS`、`REPLICATION CLIENT`、`performance_schema` 的 `SELECT`），Secret 是 `monitoring/agent-mysql-auth`。
- `mysql-main` 上的库：`payment_db`（迁移到 `00004`）、`coupon_db`（全局库，到 `00007`）、`coupon_db_0`（slot 0、2、4、6）、`coupon_db_1`（slot 1、3、5、7）、`risk_db`、`location_db`。两个订单库的迁移到 `00008`。
- 备份的三个 CronJob 在 19:00、19:30、20:00 UTC，备份带着券的三个库。NAS 上另有一份手工的 `mysql-main` 备份（`20261202T011724Z`）。

## Redis（2026-12-28）

- **闸门**（Sentinel）：主库在 `redis-gate-0`（`k3s-agent-1`），整机重启之后它回到序号 0。内存上限 768 MiB；CPU requests 100m，过载时它抢不到 CPU。卷里留着坏的 AOF，没有删：`redis-gate-1` 的 `broken-k8/`、`broken-k9/`，`redis-gate-0` 的 `broken-20261206/`。
- **缓存**（Cluster）：主库是 0（`k3s-agent-1`）、1（`k3s-server`）、2（`k3s-agent-2`），从库是 4、5、3。节点重启之后主库可能两个挤在一个节点上，用 `scripts/cluster/redis-cache-pairing.sh check` 看。
- `redis-risk`（单实例，不持久化）、`redis-geo`（没有骑手上报时是空的）。

## Kafka 和 cdc（2026-12-26）

- 三个 broker。阶段 8 到 10 加的 topic：`coupon.events`、`dispatch.events`；消费组：`risk.decisions`、`risk.features`、`location.order-events`。
- 延迟关单的消费组 `order.order-close-delay` 的积压在 900 上下是常态（探针每秒 1 单，900 秒后到期）。
- cdc 两条管道 `order-0`、`order-1`，读的是 `mysql-order-0-1`、`mysql-order-1-1`。

## 入口和网格（2026-12-26）

- gateway 的路由三条规则：`rule/0` 通往服务（入口上的集群名是 `httproute/oppenheimer/gateway/rule/0`）；`rule/1` 是 `/api/v1/streams`，自己的流量策略 `gateway-streams`（在途上限 4096、不设请求超时、流最长 15 分钟、60 秒没有数据算死）；`rule/2` 对骑手路径答 404。
- 待命的那个入口 Envoy 上 `streams` 那个集群没走过流量，滚动 gateway 后它上面的新副本要 60 秒才健康；外面的流量不经过它。
- gateway 按地址的限流开着：压测从一个地址打 570 请求/秒时约三成是 429，这是常态。
- 入口的 EnvoyPatchPolicy 没有开（主人 12-26 定的先不开）。
- 访问控制：`coupon-callers`、`location-callers`、`risk-callers`。
- gateway 到 risk 的 `maxEjectionPercent` 是 50（ADR-0079；退回：改回 100 再 `services.sh deploy gateway`）。risk 的 CPU requests 是 300m 加边车 100m（ADR-0080）。

## 各服务的开关和整体退回

- **风控**：规则集是默认的第 1 版；两条事件喂的规则在观察，没有改成生效（主人 12-26 定的）。发布规则集、回放用 `scripts/cluster/risk.sh`；验证凭证的密钥在 Secret `risk-verify`，轮换见 [risk-rules.md](../runbooks/risk-rules.md)。整个退掉：gateway 的 values 删掉 `RISK_ADDR` 再部署，或者关 gateway 的开关 `risk`。
- **券**：整个退掉是 gateway 和 order 的 values 删掉 `COUPON_ADDR` 再部署。
- **位置服务**：管理端口上有 `/ops/map`（ADR-0085）。整个退掉是 gateway 和 order 的 values 删掉 `LOCATION_ADDR` 再部署。
- **对账**：`recon-hourly` 带 `dispatch` 一对，`recon-daily` 带 `coupon`、`refund` 两对。

## 监控（2026-12-26）

- 告警规则 12-25 下发过，五个 PrometheusRule 和仓库一致（267 条）；9 个看板 12-26 下发过，和仓库一致。
- Loki 内存上限 3Gi，单次查询最多读 1 GB，时限 30 秒。Tempo 的卷里留着一个坏块 `broken-20261206/`，没有删。
- 诊断 Agent 的 webhook 关着，它不参加评测。压测起来时脚本往 ConfigMap `monitoring/agent-ops-notes` 里写 `steady-load`，停的时候删。
- **没有查的一件小事**：`services.sh deploy` 进行中或刚结束时，Prometheus 往 Alertmanager 发告警偶尔有一次 `EOF`（12-25、12-26 各一次），两条 `PrometheusErrorSendingAlerts…` pending 约 5 分钟后自己消，没有响过。

## 镜像仓库（2026-12-26）

12-26 清过一遍，现在 100 个标签，blob 约 1.1G。

- **留的规则**：当时的 Pod、ReplicaSet、Job、CronJob 引用的；九个 release 的 helm 历史里的（各留最近 10 版）；本文件点名的；四个 `*-1a`；`test/busybox:1.37.0`（`chaos-smoke.sh` 写死在用）。其余删，删之前给主人看名单。
- **后果**：e2e、chaos、bench 用的整套镜像删了，下次跑要重新构建，`E2E_SKIP_IMAGES=1` 没有现成的标签可带。阶段计划、ADR 里记着的旧实验标签多数已经不在，要用得从那个提交重新构建，带 `-dirty-` 的重建不出来。
- **以后再清的做法**：先确认没有别的会话在推镜像；只按标签删（`DELETE /v2/<仓库>/manifests/<标签>`，不按摘要：不同标签可能是同一个镜像）；`registry garbage-collect --delete-untagged` 之前一定先 `--dry-run`，把它要删的和要留的标签用到的对一遍；最后重启仓库的 Pod（清它内存里的 blob 缓存）。

## 留在库里的测试数据

历次压测、冒烟、故障实验的数据都没有清，对账把它们当正常数据。

- **SKU 下次从 14539 起。**
- `location_db` 里有压测灌的 10 万家门店、5 万名骑手，没有骑手被占。在集群上造在送的订单用门店 81（商家 3）配 SKU 3001。
- 冒烟用的用户是 88000001 到 88000004、88000201、88000202；量 SSE 用的是 88199999 到 88200499；风控压测的攻击号段从 9000000000 起；券的压测用户号从 2^39 起。
