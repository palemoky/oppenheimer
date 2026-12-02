# 阶段 2（Kubernetes）的进度记录

> 从 `docs/PROGRESS.md` 原样搬来的历史记录（2026-12-02 拆出），按 2c、2d、2a 的原顺序。里面的“这一条最新”“新会话先读这里”“下一步”“集群现在”都是当时写的，**已经作废**；当前状态只看 [PROGRESS.md](../PROGRESS.md)。原文里的相对链接是按 `docs/` 写的，从这里点要在前面加 `../`。


## 分段的详细记录

### 2c 做到哪（2026-11-15）

设计文档 [design/2c-services.md](design/2c-services.md)，**主人已确认八项**：第 3 到 8 项按建议；第 1 项节点号用 MySQL 租约（ADR-0028）；第 2 项分两步，2c 用手写的 Envoy 边车，**2d 迁到 Istio**（已写进阶段计划的 2d，是必做）。实现顺序在设计第 13 节（八步），每一步的结果记在同一节末尾。

**做完的（设计第 13 节的第一、二、三步），全部没有提交：**

- 第一步，镜像：`deploy/docker/Dockerfile`、`.dockerignore`、`scripts/cluster/images.sh`、`make images`。
- 第二步，chart 和部署：`deploy/charts/service`、`deploy/cluster/services/*.yaml`、`scripts/cluster/services.sh`、`make deploy`、`make deploy-status`。**六个服务已经在集群上跑着**（命名空间 `oppenheimer`）：order、payment 各 2 个副本，其余 1 个；镜像 tag `65adb85-dirty-20261115105112`。从入口走通了查库存、下单、落库、支付、商家索引。访问方式：`curl -H 'Host: api.oppenheimer.test' -H 'X-User-Id: 7' http://192.168.50.51/api/v1/skus/1001/stock`。示例 SKU（1001 到 1003、2001）是手工插的；库里有一笔测试订单（用户 7，已支付，SKU 1001 的库存因此是 98）。
- 第三步，节点号的租约：`pkg/idgen/lease.go`、`lease_sql.go` 和测试，`idgen.Open`；order、payment 的装配（没设 `WORKER_ID` 就租，设了就固定，本机脚本都设了所以行为不变）；order 受理在租约过期时按降级拒绝（有测试）。Fable 写。`make lint` 0 issues，`make test` 全部通过，`make e2e` 通过（19 个，完整输出在 `tmp/e2e-2c-lease.log`）。集群上四个 Pod 各租到不同的号，滚动时新旧 Pod 各占一个。
  - **实现比设计草稿更强，改了方案**：唯一性不靠“持有者在本地判断租约有效”，而靠每一任持有者只在一段互不重叠的毫秒区间里发号（表里的 `last_ms` 是上界）。见设计 5.3、ADR-0028。
  - **一个要记住的后果**：订单库 0 不可用超过约 20 秒后，所有用户的下单都被拒绝（原来只影响一半）。ADR-0028 的后果一节。阶段 4 做订单主库故障的实验时要算进预期。
  - 顺带修了 `Generator.Next` 里序列号在检查之前就被改掉的隐患。

**前三步已提交（2026-11-15，没有推送）**：`2da007c`（租约的代码）、`d4f30d9`（镜像、chart、脚本；`Makefile` 的两处改动拆不开，所以合在一个提交里）、`3d8f2a6`（文档）。

**第四步做完了**（结果和数在设计第 13 节末尾）：

- 除 cdc 外都是 2 个副本；集群上现在跑的镜像 tag 是 `3d8f2a6-dirty-20261115112619`。
- 新脚本 `scripts/cluster/probe.py`：经入口持续发请求，记下每个失败和时刻。验证滚动发布、删 Pod 都用它。
- 端点传播实测 1.7 到 9.5 秒，`DRAIN_DELAY` 定为 15 秒（没有改值，现在有依据了）。`DRAIN_DELAY=0` 的对照：每删一个 Pod 失败约 15 个请求。
- 滚动发布零报错：干净状态下整体滚动两次，28500 个请求 0 失败。
- gRPC 负载均衡的对照：直连 ClusterIP 时请求全部落在一个 Pod 上，经边车各一半。
- 内存 requests 按实际用量调低了（服务 64 Mi、order 96 Mi、边车 32 Mi）。
- 2c 的面试考点已补进阶段计划。
- 实验留下的东西都清掉了：临时的 Service `inventory-lb-exp` 已删，values 里临时改的两处已恢复并重新部署。量传播时间的一次性脚本在会话的临时目录里，没有入库。测试订单留在库里（探针用的用户号从 900000 起，SKU 3001，几千单，没付款的会超时关单）。

**第四步已提交**（见 git log，`phase-2c` 上的第四、五个提交；没有推送）。

**主人定了业务服务避开 server 节点**（2026-11-15，加内存太贵）：chart 加了 `avoidControlPlane`，副本分散改成软约束。已部署，11 个业务 Pod 都在两个 agent 上，滚动期间 0 失败。留下两个没有处理的问题（设计第 13 节）：

- inventory 和 payment 的两个副本现在都在 k3s-agent-1 上（软约束加滚动时多开的结果）。agent-1 一挂这两个服务就没有副本了。阶段 4 关节点的实验之前要定怎么办（descheduler、`maxSurge: 0`、或 3 个副本）。
- server 节点的内存在业务 Pod 走了之后仍然是 82%，主要来源是 etcd、k3s、Kafka、Redis。阶段 3 装监控时它没有余量。

**第五步的前一半、第六步、第七步的前一半做完了（2026-11-15 第二个会话），都没有提交。** 结果和数在设计第 13 节末尾的三段：

- **e2e 上集群**：`make cluster-e2e`（`E2E_ARGS="-run TestX"` 只跑部分，`E2E_KEEP=1` 保留现场，之后 `scripts/cluster/services.sh e2e-down` 清）。在命名空间 `oppenheimer-e2e` 起一套隔离的服务（`e2e_*` 库、每次不同的 Kafka 和 Redis 前缀），测试是一个 Job，跑完删命名空间并清中间件。第一次执行就通过，全量 19 个用例，连构建带清理 203 秒。Opus 写，主会话验收并执行。`test/e2e` 只多了一个可选的 `E2E_WAIT_READY`。e2e 的 cdc 用 server id 1012、1022。**同一时刻只能有一次 e2e 在跑；跑的时候不要同时压测和对账。**
- **HPA**：gateway、order，2 到 4 个副本，CPU 目标 70%（chart 的 `autoscaling`，`templates/hpa.yaml`）。已部署。压到约 810 请求/秒时两个都从 2 扩到 4，新 Pod 约 5 秒就绪并均分流量；发压到第一次扩容约 55 秒（指标滞后）；停压 5 分钟后缩回 2。**开了 HPA 的服务，Deployment 不再写 `replicas`**；去掉字段的那一次部署副本数会先掉到 1 再被拉回（记在设计里）。
- **静态成员：结论是不做**（ADR-0007 的补充）。滚动 payment 时每个分区只停 0.5 到 3.2 秒；franz-go 的静态成员关闭时不离组，用了反而要等会话超时。
- 集群现状：长期运行的那一套镜像 tag 仍是 `3d8f2a6-dirty-20261115112619`（gateway、order 带 HPA，现在各 2 个副本）；payment 被 `kubectl rollout restart` 过一次（Pod 模板上多了一个 `restartedAt` 注解，下次 `make deploy` 会再滚一次，无害）。`oppenheimer-e2e` 命名空间已删，中间件里的 e2e 数据已清。库里多了约 2 万单探针的订单（用户号 900000 和 910000 起）。

**这个会话发现、没有处理的两件事（阶段 3 压测之前要处理）：**

- **扩容时新的 order Pod 一就绪就出错**：约 810 请求/秒时，第 3 个 order Pod 就绪后的 20 秒里有 14 个查订单返回 `503 STOCK_GATE_UNAVAILABLE`。推断是新 Pod 到闸门 Redis 的连接池是冷的，撞上读闸门的 300 毫秒时限（只有时间上的吻合）。可选的修法：就绪前预热连接池（go-redis 的 `MinIdleConns`），或在调用方边车上开 Envoy 的慢启动。属于 order 的代码，由 Fable 改。
- 缩容时相隔 15 秒被删的两个 order Pod：前一个交出的分区被分给了后一个（它正在摘流），这些分区挪了两次。代价是多停一两秒，没有处理。

**第五步的后一半也做完了（2026-11-15）**：`make cluster-chaos`，压测期间随机删 Pod，静止后 `verify` 和 `recon` 无差异。正常删除和强制删除（`CHAOS_FORCE=1`）各通过一次，四次运行的数据都对得上（设计第 13 节的表）。它和 e2e 共用命名空间 `oppenheimer-e2e`，靠标签互斥；日志在 `tmp/cluster-chaos-logs/<运行号>/`。

- **它查出一个真缺陷，已修**：`pkg/kafkax` 的消费者启动时查死信 topic，可能问到元数据还没更新的 broker，服务启动时退出再被重启（只有多 broker 才出现）。`checkDLQTopics` 现在最多等 10 秒。`pkg` 的 lint 和测试通过。**长期运行的那一套还是旧镜像，没有重新部署**（第八步从空集群重建时会带上）。
- 一次没有解释的重启：某次运行里一个 inventory 容器启动阶段重启过一次（用的是修过的镜像），日志没留下，之后两次没有再出现。
- PR #11（draft）已开；CI 第一次失败 1 项（`pkg/idgen` 的 `TestSQLLeaseTakeoverAfterExpiry`，测试用 300 毫秒的租期占满 64 个号，CI 上慢，最早的在断言前就过期了；改成先用长租期占满），第二次（`aa94c07`）27 项全部通过。

**第八步做了一部分（2026-11-15）**，都在设计第 13 节“第八步里做了的”：

- `make deploy-seed`（示例 SKU）、`make deploy-degrade ARGS="<服务> [<开关> off|auto]"`（逐个 Pod 改降级开关，验证过）。
- 切换手册的验证：带着探针对 `mysql-order-1` 计划内切换来回两趟，写入中断 12 到 14 秒，只有落在这个分片的下单被拒绝（设计内的 503），服务自己恢复，cdc 和商家索引照常。**主库都已切回序号 0，values 没有改动。** 真正的 cdc 换源没有验证（阶段 4）。
- MySQL 恢复耗时重量了（4 到 5 秒，备份才 1.2 MB，数据太少，不算数）。**发现恢复演练在服务跑着时必然报不一致**（节点号租约的续租、outbox 的清理一直在写），没有修；阶段 4 之前要补（把从库停在备份的 GTID 上再比）。三个实例各多了一份手工备份。
- 2c 的笔记 `docs/notes/2c-services.md` 已写（Sonnet，613 行）；它没有包含第五步后一半和第八步的结果，要补。它报的文档不一致里改了三处（阶段计划节点号那条、设计 5.2 的一句、设计第 4 节的估算），没改的：ADR-0028 没提正常退出时 `last_ms` 会降回实际发过的最后一毫秒；设计 7.4 说要确认 `GOMAXPROCS` 在 cgroup 限额下的行为，没有确认；设计 7.6 说第一次部署要盯迁移的偶发失败，没有记录有没有出现。
- PR #11 的第三次 CI（`aeaabf0`）28 项全部通过（最长的是 `test (./services/order)` 4 分 26 秒、e2e 3 分 50 秒）。

**2c 的八步都做完了（2026-11-15）。** 最后做的是从空集群重建一遍（主人确认）：删三台虚拟机后 `make cluster-up`、`make middleware-up`、`make deploy`、`make deploy-seed`，17 分 34 秒，没有人工步骤；重建后没有容器重启，探针 0 失败，`make cluster-e2e` 19 个用例通过。吞吐对比的结论是**没有数量级的提升**（1a 约 400 单/秒，1b 落库约 200、受理在默认背压下约 365、关背压约 1900 到 2500），细节在设计第 13 节。

**集群现状（重建之后）**：全新的集群，六个服务的镜像 tag 是 `178fe99`（含 `kafkax` 的修复），gateway、order 带 HPA；库里只有示例 SKU 和验收时探针下的几百单；MySQL 的密码是新生成的；主库都是序号 0。NAS 上旧集群的备份和 etcd 快照还在，对新集群没有意义。新集群还没有做过手工备份（定时的 CronJob 每天 19:00 UTC 起跑）。

### 2d 做到哪（2026-11-16）

**2d 必做的部分做完了**：服务之间的流量治理从手写的 Envoy 边车迁到了 Istio。设计文档 [design/2d-mesh.md](design/2d-mesh.md)（主人确认了第 2 节的八项，都按建议；九步的结果和量到的数在第 10 节，没做的在第 11 节），决定在 ADR-0029，笔记 [notes/2d-mesh.md](notes/2d-mesh.md)，面试考点已补进阶段计划。分支 `phase-2d`，PR 见“当前状态”。

**集群现状（2026-11-16 从空虚拟机重建之后）**：全新的集群，一键部署的顺序是 `make cluster-up && make middleware-up && make mesh-up && make deploy && make deploy-seed`（`make mesh-check` 可以在 `mesh-up` 之后验证注入）。

- istiod 1.32.0 在 `istio-system`（1 个副本，在 agent 节点上）。chart 和 istioctl 来自 GitHub 的发布包，`scripts/cluster/mesh.sh fetch` 放在 `./bin/istio-1.32.0/`；排查用 `scripts/cluster/mesh.sh istioctl proxy-config ...`。
- 六个服务在命名空间 `oppenheimer`，镜像 tag 是重建时的提交号。五个有 gRPC 的服务各带一个注入的 `istio-proxy`（按 Pod 的标签 `sidecar.istio.io/inject` 注入，命名空间不打标签），cdc 不注入。入站只接管 gRPC 端口，到 MySQL、Redis、Kafka 的出站不过边车。
- 流量规则在 `deploy/cluster/mesh/`（每条调用边的超时、不重试、并发上限、摘除；`make deploy` 先于 release 应用），mTLS 严格模式和按身份的访问控制在 `deploy/cluster/mesh/security/policies.yaml`（release 滚动完之后应用）。
- `DRAIN_DELAY` 是 5 秒（2c 是 15 秒）。
- **手写边车的形态已经从 chart 和集群脚本里删掉**，集群上只有 Istio 一种形态；本机 compose 和 CI 仍然用 `deploy/envoy/` 的手写边车。同一跳的超时写在三处（Go 的常量、`deploy/envoy/`、`deploy/cluster/mesh/`），有测试核对。
- 库里只有示例 SKU 和验收时探针下的几百单；MySQL 的密码是新生成的；主库都是序号 0；新集群还没有做过手工备份。

**验证过的**：`make cluster-e2e`（19 个用例）、`make cluster-chaos`（正常删除、强制删除、严格模式下各一次）、`make cluster-fault`（八个场景，含“把重试打开”的对照）、不停机切换（e2e 上来回演练十次滚动 0 失败；长期运行的那一套七次部署 18770 个请求 0 失败）、访问控制的反向验证、从空集群重建。本机全量 `make lint test e2e` 通过。

**这个阶段的几个发现**（细节在设计第 10 节）：

- Istio 默认对 `UNAVAILABLE` 重试 2 次，必须显式关；关没关掉要有“打开时”的对照才说明得了。
- 摘除在触发之后 0.5 到 1 秒才生效（也解释了 1d 里那个没有解释的现象）；原因和 Envoy 的 `update_merge_window` 吻合，没有直接证实。
- 摘除时间在间隔几秒的重复故障下不累加，不需要 EnvoyFilter。
- 边车超时时调用方看到的可能是 503 也可能是 504（被调用方的入站边车也在计时）：1d 的“503 是边车超时、504 是边车不在”在集群上不成立了。
- 回退路径上有只在退回时出现的缺陷（Pod 模板残留的 ServiceAccount），演练时发现并修掉；随后整条回退路径随手写边车的分支一起删了。
- 重建时 `make cluster-up` 因为经代理的下载断了三次，重跑才完成：脚本里的下载没有重试。

**下一步，新会话从这里开始：**

1. 请主人看 2d 的 PR，决定合并。2d 其余几项（Argo CD、cert-manager、灰度发布）这次不做（ADR-0029 第 8 项）；阶段 2 到此可以收尾，下一个是阶段 3（可观测，需要 Mac mini，先提醒主人开机）。
   - 2d 留下、适合在阶段 3 压测时一起做的：HPA 的扩容点重量（边车的 CPU requests 从 20m 变成 50m）；经边车和直连的延迟对比；边车和 istiod 的内存 requests 各降一半（实际 32 Mi、66 到 76 Mi）；接监控时定 Istio 边车保留哪些统计项、要不要开访问日志。
   - 适合放进阶段 4 的：istiod 不在时的行为（已有的边车继续工作、新 Pod 建不出来，没有实测）；入站并发上限没有压到过；设计第 4 节计划的两个对照没有做。
   - **CI 上一个和 2d 无关的偶发失败**：PR #12 第一次推送时 `test (./pkg)` 失败 1 项，`pkg/redisx` 的 `TestCommandWithoutParentProducesNoSpan`（“没有父 span 的命令不出 span”，多出 2 个 span）。这个 PR 没有改 `pkg/`，本机没有复现。span 的记录器是进程级的，推断多出来的是别的用例留下、这时才结束的 span，没有证实；已让它失败时把多出来的 span 的名字和父 span 打出来，下次出现时先看那几行。
   - 小的欠账：一键部署里经代理的下载没有重试；e2e 的 OTLP 接收端端口名不符合 Istio 的约定；server 节点的内存偏高（重建后 73%），来源没有查。
2. **阶段 3 压测之前要处理的**（都是 2c 发现、没有修的）：
   - 1b 在集群上的落库只有约 200 单/秒，是本机的四分之一左右，原因没有查（线索：最忙的是订单库 0 的从库，约 1 核）。
   - 扩容时新 order Pod 一就绪就有十几个 503（推断是冷连接池，Fable 改）。
   - 恢复演练的比对在服务跑着时必然报不一致（租约续租、outbox 清理），要改成把从库停在备份的 GTID 上再比；恢复耗时要等有百万行数据再量。
   - inventory 和 payment 的两个副本可能挤在同一个节点上（软约束），阶段 4 关节点之前要定怎么办；server 节点的内存没有余量。
3. 小的欠账：2c 的笔记没有包含删 Pod 测试、切换验证、吞吐对比和重建的结果（派 Sonnet 补）；本机 `scripts/bench.sh` 的 `BENCH_ARCH=1a` 是坏的；ADR-0028 没提正常退出时 `last_ms` 会降回实际发过的最后一毫秒；设计 7.4 的 `GOMAXPROCS` 没有确认；一次没有解释的 inventory 容器启动时重启（chaos 第二次运行）。
4. 没有验证的：真正的 cdc 换源；在节点上直接杀进程；探针不发支付请求；租约所在的库不可用时受理被拒绝再恢复（集群上）。都适合放进阶段 4。
5. 提交和推送：2c 的改动都在已合并的 PR #11 里；2d 的改动都已提交在 `phase-2d` 上，没有推送。

### 2a 做到哪（2026-11-15）

已完成：

- 摸清了三台设备的现状，地址规划写进了 `scripts/cluster/cluster.env` 和 [infra/hardware.md](infra/hardware.md) 的“网络”。
- 宿主机（`ssh ubt`，xinyu 已有免密 sudo）装好了 KVM 和 libvirt（qemu 10.2.1、libvirt 12.0.0、virtinst、cloud-image-utils、nfs-common），xinyu 已加进 `libvirt`、`kvm` 组。
- `scripts/cluster/host-setup.sh`（装包、建网桥 `br0`、登记 libvirt 网络 `host-bridge`、停掉默认的 NAT 网络）和 `on-host.sh`（从 MacBook 把脚本推到宿主机执行）已跑通，重复运行没有变化。宿主机的有线网卡现在接在 `br0` 上，地址是静态的（写在 `/etc/netplan/10-cluster-bridge.yaml`），默认路由走 `br0`；Wi-Fi 没有动，`ssh ubt` 仍然走它。
- Ubuntu 26.04 的 cloud image 已下到宿主机的 `/var/lib/libvirt/images/base/`，SHA256 核对过。
- 换盘方案写在 `tmp/disk-migration.md`（本地文档，不入库）。

- **（2026-11-17 已按主人的要求删除，宿主机现在没有整机备份；重建靠仓库的脚本。）** 宿主机整机备份曾在 NAS 的 `/volume1/homes/me/backups/ubt-20261115/`（2026-11-15）：`metadata.tar`（分区表、LVM 元数据、fstab、启动项、软件包清单）和 `rootfs.tar.zst`（`/`、`/boot`、`/boot/efi`，16.8 GB，两端 SHA256 一致；没有做过恢复演练）。
- **网线拔掉时宿主机从 IPv4 连不上的问题已修**：`br0` 是静态地址，没有载波时路由还在而且比 Wi-Fi 的优先。修法是 `ignore_routes_with_linkdown=1`（已写进 `host-setup.sh`）。再遇到 IPv4 连不上时可以走 Wi-Fi 网卡的 IPv6 链路本地地址（在 MacBook 上 `ping6 ff02::1%en0` 找邻居）。
- 板载网口确认是硬件坏了（只通告千兆时链路起不来，别的电脑接同一个路由器口是千兆）。主人已把网线拔掉，现在只走 Wi-Fi；长期方案是加一块 PCIe 网卡，显示器（U2723QX）的 USB 网口可以临时顶替。**网线没插时 `host-setup.sh` 会因为没有链路而退出**（`ALLOW_NO_LINK=1` 可以跳过）。
- 换盘定了走方案 A（没有硬盘盒）：主人拔 Windows 盘装 1TB，主会话经 ssh 做迁移，主人再换回。

- **换盘（方案 A）的软件步骤已做完并重启验证过**（2026-11-15）：1TB 分成 EFI 1G、`/boot` 2G、LVM 928G；根分区用 `pvmove` 在线搬到新盘，旧盘已移出卷组；`/boot`、EFI 复制过去，`/etc/fstab` 换了两个 UUID（原件 `/etc/fstab.before-migration` 2026-11-17 已删）；GRUB 装到新盘，主板启动项 `Boot0001` 指向新盘的 EFI 分区。卷组里还有约 698G 没分配。250GB 的旧盘按主人要求已清空（分区表和签名都抹掉，整盘 discard），指向它的启动项已删。虚拟机磁盘的卷已建：`/dev/ubuntu-vg/vmpool`，600G，ext4，挂在 `/var/lib/libvirt/images`（fstab 里带 `nofail`），cloud image 已挪进去并重新核对过；卷组还剩约 98G 没分配。**剩下的**：主人关机拔掉 250GB、把 Windows 盘装回 `M2_1`，开机后主会话确认启动顺序和 Windows 的启动项。
- `br0` 在 netplan 里加了 `optional: true`：没插网线时开机不再等 2 分钟（等待期间 ssh 会以 pam_nologin 拒绝登录）。

- **换盘全部完成**：Windows 盘已装回 `M2_1`，开机自动进 Ubuntu，启动顺序是 Ubuntu、Windows Boot Manager（Windows 没有实际启动验证过）。
- **三台虚拟机已建好**（`scripts/cluster/vm.sh`，经 `scripts/cluster/on-host.sh vm.sh create` 调用；规格和地址见 [infra/hardware.md](infra/hardware.md)）。从 MacBook 用 `ubuntu` 用户直接 ssh 到节点地址能登录；三台都能经 R2S 访问 GitHub、Docker Hub、get.k3s.io，互相按名字能 ping 通。还没有装 k3s。

- **2a 的集群已建成并做过一次完整的重建演练**（2026-11-15）。设计文档 [design/2a-cluster.md](design/2a-cluster.md)（主人确认了第 2 节的六项，都按建议），实现中的七个发现在第 11 节，结果和实测的数在第 12 节。现状：
  - k3s v1.37.2+k3s1，1 server 加 2 agent，内嵌 etcd，flannel；MetalLB（二层模式）；镜像仓库（集群里，数据在 NAS 的 `/volume1/k8s/registry`，明文 HTTP）；Envoy Gateway v1.10.0，`Gateway` 叫 `public`，在 `envoy-gateway-system`，监听 80。固定地址见 hardware.md 的“网络”和 `cluster.env`。
  - 用法：`make cluster-up`（从空宿主机到可用集群，可重复执行，重建实测 5 分 28 秒）、`make cluster-status`、`make cluster-smoke`。kubeconfig 在 `~/.kube/oppenheimer.yaml`，**不在默认的 `~/.kube/config` 里**，手工操作要 `export KUBECONFIG=~/.kube/oppenheimer.yaml`。删虚拟机是 `scripts/cluster/on-host.sh vm.sh destroy <名字...>`。
  - NAS 的共享文件夹 `k8s` 主人已建好（NFS 权限按设计文档 6.2），NAS 不需要 root。子目录要直接挂载，并且建好后要 `chmod` 一次（设计文档第 11 节的发现 2）。
  - 宿主机加了 `br_netfilter` 的 udev 规则（`host-setup.sh`），做过实验。
  - 仓库里留着一个测试镜像 `test/busybox:1.37.0`，可以不管。

停在哪、在等什么：

1. 2a 没有在等的事。重启宿主机的检查已做（2026-11-15）：不做任何操作，104 秒后集群全部恢复。宿主机上有主人自己的一个 traefik 容器，以后重启宿主机前仍然先说一声。
2. **PCIe 网卡已装好，有线是千兆，宿主机出网正常（2026-11-17 晚些时候验证：`curl https://github.com` 返回 200）。网卡后来挪到了 `PCI_E4`，接口名现在是 `enp41s0`，见会话日志同日最后一段；下面写的 `eno1` 是挪之前的名字。R2S 上 `.19` 的静态绑定仍然认板载口的 MAC（板载口插线后 DHCP 拿到的也是 `.19`），要不要清掉由主人定。** 以下是当时的记录：PCIe 网卡装好后宿主机一度出不了外网，等主人改 R2S。新网卡是 `eno1`（RTL8126），`cluster.env` 的 `HOST_NIC` 已改、`host-setup.sh` 已重跑，`br0` 的 MAC 跟着变成了新网卡的。R2S 上 192.168.50.19 的静态绑定和代理白名单还认旧 MAC，所以宿主机解析域名拿到假地址、连接超时（虚拟机不受影响，实测正常）。主人在 R2S 上把这两处换成新 MAC 之后，在宿主机上 `curl -m 8 https://github.com` 验证。同一天还有两件没处理的事，见会话日志 2026-11-17：NAS 没开机（镜像仓库的 Pod 挂不上 NFS）；`redis-gate-1` 的 AOF 损坏，在 CrashLoopBackOff。以下是装之前写的说明，留作记录。原文：PCIe 网卡还没装，有线仍是 100 Mbit/s。装好之后：确认设备在线，把 `scripts/cluster/cluster.env` 的 `HOST_NIC` 改成新网卡的名字（`ip -br link` 看，板载的是 `enp39s0`，建议插 `PCI_E5`），重跑 `scripts/cluster/on-host.sh host-setup.sh`，用 `ethtool` 确认协商到千兆。改网桥时 ssh 走 Wi-Fi（`ssh ubt`），不要走有线的地址。阶段 3 压测之前要解决；在那之前往仓库推镜像约 11 MB/s。2026-11-16 补充：主人选了一块最高 5G 的 PCIe 网卡（型号和芯片装好后用 `lspci -nn` 确认并记到 `hardware.md`）；新网卡的 MAC 和板载的不同，R2S 上 192.168.50.19 的静态绑定和代理白名单要跟着改。板载网口（RTL8168h，r8169）不支持 `ethtool --cable-test`；水晶头在这个口上卡不住，重新插入并用力按住仍然降到百兆，所以是插座内部的线对坏了，不用再查。
3. 出网的白名单由主人管，**不要去改 R2S**。R2S 经路由通告下发的 IPv6 DNS 不走代理、返回被污染的地址，节点一侧已经绕开（`accept-ra: false`）；局域网里其他在白名单内的设备可能有同样的问题，已告诉主人。

下一步：

1. **2b 的中间件已全部部署并验证（第一个会话）。** 分支 `phase-2b`。PR #9（2a）已合并进 `main`（2026-11-15）；2b 到目前为止的改动已分提交推送，在 draft PR 里（见“当前状态”）。设计文档 [design/2b-middleware.md](design/2b-middleware.md)，实现中的九个发现、量到的数和“还没做的”都在它的第 10 节。
   - **集群在 2026-11-15 重建过一次**（主人确认）。原因是节点上的 AppArmor 拦掉了容器里进程之间的全部信号：官方的 MySQL 镜像起不来，所有 Go 程序的抢占信号被拒绝。根因是 Ubuntu 26.04 默认的 `kernel.apparmor_restrict_unprivileged_unconfined=1`，主人在一个节点上手工验证后同意写进 `vm.sh` 的 cloud-init 并重建。重建后三个节点没有任何信号被拒绝的记录。
   - 现在集群上有：两套 Redis（`redis-gate` 主从加 Sentinel、`redis-cache` Cluster）、Strimzi 1.3.1 加 Kafka 4.3.2（3 个 broker）、MySQL 9.7.4（`mysql-order-0`、`mysql-order-1` 各一主一从，`mysql-main` 单实例）。`make cluster-up` 之后 `make middleware-up`（或 `scripts/cluster/middleware.sh redis|kafka|mysql`），都可重复执行。MySQL 的密码是脚本在集群里随机生成的 Secret（`<release>-auth`），重建后会变。
   - MySQL 的主从由 values 里的 `primaryOrdinal` 决定（不是 Pod 的标签，发现 2）；`middleware.sh mysql` 最后只读地核对实际状态，不一致时非零退出。
   - Go 代码：`pkg/redisx` 三种模式（地址写法 `sentinel://gate@...`、`cluster://...`）、`pkg/ratelimit` 在 Cluster 下按桶调用（ADR-0019 的补充）、调用方改成 `redis.UniversalClient`、`kafkax` 建 topic 的副本数用 broker 的默认值。全部 11 个模块 `make lint` 0 issues、`make build` 通过；`pkg`、四个服务和 `test/load` 的 `make test` 通过；`make e2e` 通过（都是 2026-11-15）。第一次推送时漏改了 `test/load`（它也用旧的客户端类型），CI 有 3 项编译失败，已修。
   - CNI 已改定为保留 flannel（ADR-0026 末尾）。
   - 本机：OrbStack 配了 `insecure-registries`，可以直接 `docker push 192.168.50.50:5000/...`；多了一个可选的测试环境 `make redis-modes-up`（11 个容器，现在在运行，不用时 `make redis-modes-down`）。
2. **2026-11-15 第二个会话做完的（都没有提交）**，细节在设计文档 2b 第 10 节的发现 10 到 16：
   - etcd 快照同步到 NAS：server 节点上的 systemd 定时器（`scripts/cluster/k3s.sh etcd-backup install|run|list`，模板在 `deploy/cluster/k3s/etcd-snapshot-sync.*`，已进 `make cluster-up`；`make etcd-backup` 立刻拍一份）。连 server 的 token 一起备份。NAS 上现在有一份按需快照。
   - MySQL 备份：chart 里的 CronJob（三个实例每天 19:00、19:30、20:00 UTC）、`backup` 账号、NFS 的 PV 和 PVC；`make middleware-backup`、`make mysql-restore-drill RELEASE=<实例>`。三个实例的恢复演练都通过（各 1000 行记号数据，表叫 `drill_marker`，留在库里没有删；`mysql-order-1` 里还有 490 行切换探针写的）。Sonnet 写，主会话读过 diff 并在集群上执行，修了一个等 Job 完成的判断。
   - MySQL 切换手册 `docs/infra/mysql-switchover.md`，计划内切换在 `mysql-order-1` 上演练了两趟（切过去再切回来），写入各中断约 5 秒，490 次确认的写入没有丢。现在主库都是序号 0，values 没有改动。
   - 两个 Redis 的 chart 加了 `priorityClassName`。顺带发现并修掉两个问题：`redis-cache` 有一对主从在同一个节点（新脚本 `scripts/cluster/redis-cache-pairing.sh check|fix`，`middleware.sh redis` 结尾会调）；`redis-cache` 的 PDB 因为选中了 hook Job 的 Pod 一直允许 0 个中断（Job 的 Pod 换了标签）。
   - 入口的 Envoy 改成 2 个副本加 PDB（`deploy/cluster/envoy-gateway/gateway.yaml`），现在在 k3s-server 和 k3s-agent-1 上。
   - e2e 的偶发失败已修：`test/e2e/e2e_test.go` 的 `getOrder` 对带 `Retry-After` 的 503 重试（最多 10 秒）。本机 `make e2e` 通过，`make lint MODULES=$PWD/test/e2e` 0 issues。没有改服务。
   - 这一轮没有跑全量的 `make lint test`（Go 代码只改了 e2e 的一个函数）；脚本过了 shellcheck，chart 过了 `helm lint`。提交前按 AGENTS.md 跑一遍。
3. **etcd 的恢复演练和重启宿主机的检查都做了**（主人 2026-11-15 确认后做的，设计文档 2b 第 10 节的发现 17、18）：用 NAS 上的快照副本原地恢复，控制面中断 8 秒，快照之后的记号消失、之前的对象和所有 Pod 原样；重启宿主机后 240 秒内全部中间件自己恢复。演练的痕迹已清理（命名空间 `etcd-drill`、server 上的 `etcd-old-*`）。重启之后 Redis 主从的主库是 `redis-gate-0`。
   **2b 的收尾（已全部做完，PR #10 已合并；新会话从上面的“2c 做到哪”开始）**：
   - 笔记已补（Sonnet 写，主会话抽查了切换一章；现在 752 行，覆盖备份、恢复演练、切换、etcd、发现 10 到 18）。它报告的几处文档不一致已经改掉（设计文档里 Redis 的 `priorityClassName`、发现 5 的“恰好”、3.3 的标签描述；切换手册主库故障一节补了“提升前等从库把收到的事务应用完”的判据，那条语句在线上从库跑过）。
   - 文档已提交并推送，PR #10 已合并，最后一次推送的 CI 27 项全部通过。
   - 2c 的设计文档草稿已写（见“2c 做到哪”）。
4. 2b 留下、不在这个阶段做的（设计文档第 10 节“还没做的”）：换一台机器从快照加 token 恢复 etcd 没有演练；server 节点的内核日志里有少量 `profile="who"` 读 `/etc/passwd` 被 AppArmor 拒绝的记录（和信号无关，来源没有查）；备份失败没有告警（阶段 3）；备份脚本和 MySQL 共用 ConfigMap，改它会滚动重启 MySQL；主库故障时的切换和“停掉两个 broker”（阶段 4）；恢复耗时要在 2c 灌数据后重量；有流量时的恢复比对要用对账工具（2c）。没有查到的：Oracle MySQL Operator 的最新版本。
5. 2b 里要回头看的：etcd 的 fsync 延迟（空集群上 p99 在 8 到 16 毫秒，超过 10 毫秒的参考线，原因没有查）；CNI 已定为 flannel；空集群三个节点已经用了约 3.1 GiB，比预算里的 2 GB 多。入口多了一个 Envoy 副本（requests 128 Mi）。
6. 2c 要定的：服务的镜像怎么构建和推送（MacBook 已经可以直接 `docker push` 到集群的仓库）；各服务连中间件的地址（Redis 用 `sentinel://`、`cluster://` 的写法，MySQL 连 `<release>-primary`、`<release>-replica` 两个 Service，Kafka 连 `kafka-kafka-bootstrap.kafka.svc:9092`）。
7. 2a 的面试笔记已写：`docs/notes/2a-cluster.md`（Sonnet 写，主会话抽查并补了 DNS 排查的步骤和重启宿主机一节）。标了“通用知识”的段落面试前要对照官方文档核对。

2a 用到的版本都已登记到 `versions.md`。已查证、还没有用到的：Cilium v1.20.4。

主人已定的（2026-11-15；前三项已写成 ADR-0025、ADR-0026）：

- **入口控制器用 Envoy Gateway**（查到的最新版 v1.10.0，Gateway API 按它的兼容性表用 v1.6.1），取代已停止维护的 ingress-nginx；负载均衡用 MetalLB（地址池见 hardware.md）。k3s 自带的 Traefik 和 ServiceLB 要禁用（`--disable=traefik --disable=servicelb`）。
- **k3s 的数据存储用内嵌 etcd**（server 加 `--cluster-init`）。
- **CNI 由主会话按内存决定**：先用自带的 flannel，**2b 的中间件第一次部署完、量过内存之后、灌数据之前**回来改定（ADR-0026 的后果一节），够再换 Cilium（查到的最新版 v1.20.4）。换 CNI 等于重建集群。
- **换盘要同时保留 Windows 和 Ubuntu**（已按方案 A 做完，见上）。
