# 阶段 2（Kubernetes）的进度摘要

2026-11-15 到 11-17。把订单系统搬到三节点 k3s 集群：集群（2a）、中间件（2b）、服务（2c）、服务网格（2d）。
逐次会话的断点没有保留，要查用 `git log -- docs/PROGRESS.md`。

## 做成了什么

- **2a 集群**：[设计](../design/2a-cluster.md)、[笔记](../notes/2a-cluster.md)。
  - k3s 1 server 加 2 agent，内嵌 etcd（[ADR-0026](../adr/0026-k3s-datastore-and-bundled-components.md)）；Envoy Gateway 加 MetalLB 取代 ingress-nginx（[ADR-0025](../adr/0025-envoy-gateway-and-metallb.md)）。
  - `make cluster-up` 从空宿主机到可用集群可重复执行，重建实测 5 分 28 秒。
- **2b 中间件**：[设计](../design/2b-middleware.md)、[笔记](../notes/2b-middleware.md)。
  - Redis 主从加 Sentinel 和 Redis Cluster、Kafka（Strimzi，3 broker）、MySQL 两个订单库各一主一从（[ADR-0027](../adr/0027-mysql-statefulset-not-operator.md)）。
  - etcd 快照和 MySQL 备份到 NAS；MySQL [切换手册](../infra/mysql-switchover.md)演练写入中断约 5 秒，490 次确认的写入没有丢。
  - etcd 原地恢复演练控制面中断 8 秒；宿主机重启后 240 秒内中间件自己恢复。
- **2c 服务上集群**：[设计](../design/2c-services.md)、[笔记](../notes/2c-services.md)。
  - 雪花节点号用 MySQL 租约（[ADR-0028](../adr/0028-worker-id-lease.md)）：唯一性靠每一任持有者只在互不重叠的毫秒区间里发号，不靠本地判断租约有效。
  - 端点传播实测 1.7 到 9.5 秒。`DRAIN_DELAY=0` 时每删一个 Pod 失败约 15 个请求；滚动两次 28500 个请求 0 失败。
  - gRPC 直连 ClusterIP 时请求全部落在一个 Pod 上，经边车各一半。
  - HPA（gateway、order 2 到 4 个）：约 810 请求/秒时扩到 4，发压到第一次扩容约 55 秒。
  - 不做 Kafka 静态成员（[ADR-0007](../adr/0007-kafka-and-redis-clients.md) 的补充）：滚动时分区只停 0.5 到 3.2 秒，用了反而要等会话超时。
  - 删 Pod 的 chaos 之后 `verify` 和 `recon` 无差异；写入切换中断 12 到 14 秒，只有落在该分片的下单被拒绝。
  - 从空集群一键重建 17 分 34 秒。吞吐没有数量级的提升：1b 在集群上落库约 200、受理在默认背压下约 365、关背压约 1900 到 2500 单/秒。
- **2d 服务网格**：[设计](../design/2d-mesh.md)、[笔记](../notes/2d-mesh.md)、[ADR-0029](../adr/0029-istio-sidecar-mesh.md)。
  - 集群上的手写 Envoy 边车换成 Istio（超时、不重试、并发上限、摘除、mTLS 严格模式、按身份访问控制）；本机和 CI 仍用 `deploy/envoy/`。
  - 同一跳的超时写在三处（Go 常量、`deploy/envoy/`、`deploy/cluster/mesh/`），有测试核对。
  - `DRAIN_DELAY` 从 15 秒降到 5 秒；七次部署 18770 个请求 0 失败。

## 发现的问题和教训

### 真实缺陷和行为

- Ubuntu 26.04 默认的 AppArmor 设置（`kernel.apparmor_restrict_unprivileged_unconfined=1`）拦掉容器里进程间的全部信号：MySQL 起不来，Go 的抢占信号一直被拒绝但看起来“正常”。
- `kafkax` 消费者启动时查死信 topic 可能问到元数据没更新的 broker，服务退出重启（只有多 broker 才出现）。改为最多等 10 秒。
- `redis-cache` 一对主从落在同一节点；PDB 因为选中了 hook Job 的 Pod 一直允许 0 个中断。
- 订单库 0 不可用超过约 20 秒后，**所有**用户的下单都被拒绝（节点号租约在库 0），原来只影响一半。
- 扩容时新 order Pod 就绪后 20 秒内有 14 个 503，推断是到闸门 Redis 的连接池是冷的。
- Istio 默认对 `UNAVAILABLE` 重试 2 次，必须显式关；要有“打开时”的对照才能证明关掉了。
- Istio 摘除在触发后 0.5 到 1 秒才生效；间隔几秒的重复故障下摘除时间不累加。
- 边车超时时调用方可能看到 503 也可能 504（被调用方入站边车也在计时），1d 的“503 是超时、504 是边车不在”在集群上不成立。
- Redis 从库断电后起不来：AOF 尾部补零（2026-11-17 两次），Redis 当成格式错误而不是截断。
  - 面试考点：`appendfsync everysec` 断电时除了丢最后一秒还可能留下补零尾巴；`aof-load-truncated` 只管读到一半没了；`redis-check-aof --fix` 能截掉。
  - 从库数据可以丢掉重新同步，主库不行。它当主库时坏掉，切换后没同步出去的写入丢了。
  - 处理办法见 [redis-down.md](../runbooks/redis-down.md)。

### 教训

- 一项检查“通过了”要问是不是碰巧：两个 DNS 上游一好一坏，第一次恰好用了好的。多上游、多副本、多路径要逐个验证。
- Helm chart 写 values 前先 `helm show values`。MetalLB 按记忆关错了开关，多装了一套组件。
- 改公共库类型后要对**全部**模块跑 `make lint` 和 `make build`（漏了 `test/load`，推送后 CI 才发现）。
- 新环境装完要看内核日志，不能只看功能。排查顺序：官方镜像不带自定义配置复现，逐个去掉保护层，再去内核日志找被拒的操作。
- 状态记在会被重建的对象上（主从角色记在 Pod 标签上）要问重建后谁恢复它。改用 values 里的 `primaryOrdinal`。
- `set -o pipefail` 下不要写 `命令 | grep -q`：前面的命令收到 SIGPIPE，整条管道算失败。
- 本机的 `rm` 是 `trash`，不认 `-f`；脚本里用 `command rm`。

## 留下没做的事

- 集群上 1b 落库只有约 200 单/秒，是本机的四分之一左右，原因没查（线索：订单库 0 的从库约 1 核）。
- 扩容时的冷连接池 503；缩容时相隔 15 秒删两个 order Pod，部分分区挪两次。
- 恢复演练在服务跑着时必然报不一致（租约续租、outbox 清理），要把从库停在备份的 GTID 上再比；恢复耗时要有百万行数据再量。
- inventory 和 payment 的两个副本可能挤在同一节点；server 节点内存偏高（重建后 73%），来源没查。
- 2d 留给压测的：HPA 扩容点重量、经边车与直连的延迟对比、边车和 istiod 内存 requests 减半、保留哪些统计项和访问日志。
- 适合放进阶段 4 的
  - istiod 不在时的行为、入站并发上限、设计 2d 第 4 节的两个对照。
  - 真正的 cdc 换源、在节点上直接杀进程、租约所在库不可用时受理被拒再恢复、停掉两个 broker。
  - 换一台机器从快照加 token 恢复 etcd。
  - Redis AOF 损坏时能否自动处理（init 容器跑 `redis-check-aof --fix`，或从库自动清空重新同步）。
- 备份失败没有告警；改备份脚本会滚动重启 MySQL（共用 ConfigMap）。
- etcd fsync p99 8 到 16 毫秒，超过 10 毫秒参考线，原因没查。
- 一键部署里经代理的下载没有重试；e2e 的 OTLP 端口名不符合 Istio 约定。
- ADR-0028 没提正常退出时 `last_ms` 降回实际发过的最后一毫秒；设计 2c 7.4 的 `GOMAXPROCS` 没有确认。
- 本机 `scripts/bench.sh` 的 `BENCH_ARCH=1a` 是坏的。
- 没有查到根因的偶发问题：`pkg/redisx` 的 `TestCommandWithoutParentProducesNoSpan`（失败时已打印多出来的 span）；一次 inventory 容器启动时重启。

## 主人定过、以后仍然要遵守的决定

- 出网白名单由主人管，不要改 R2S。
- 业务服务避开 server 节点（不为此加内存）。
- 重启宿主机前先说一声（上面有主人自己的容器）。
- kubeconfig 在 `~/.kube/oppenheimer.yaml`，不在默认位置。
