# 节点重启过

覆盖的告警：`NodeRebooted`（warning）

## 这条告警在说什么

某个节点（node-exporter 的 `instance`，形如 `192.168.50.41:9100`）的启动时间 `node_boot_time_seconds` 和 30 分钟前比变了，差超过 60 秒（容忍时钟抖动），持续 1 分钟。表达式的值是新的启动时间，告警的 summary 把它显示成时刻。节点重启之后的约 30 分钟里一直响，之后自己恢复。三个节点是同一台 Ubuntu 宿主机上的 KVM 虚拟机，宿主机重启时三个一起响，Alertmanager 按 `alertname` 分组，只发一条通知。

它存在的原因是 [ADR-0032](../adr/0032-replica-relaxed-durability.md)：订单库的两个从库提交时不逐次刷盘（`innodb_flush_log_at_trx_commit=2`、`sync_binlog=0`）。节点非正常关机（掉电、内核崩溃、虚拟机被强制关闭）之后，从库的数据和它自己的 binlog 可能对不上，其中一种不报错：复制照常在跑，数据却少了几个事务。所以节点重启要有人知道，并判断是正常关机还是非正常关机。设计里的出处见 [设计 3c 的 4.5](../design/3c-slo-alerting.md)。

## 影响

重启期间节点上的 Pod 不可用，用户可能看到 503（见 [ingress-gateway-5xx.md](ingress-gateway-5xx.md)）；重启完成后集群会自己恢复（2026-11-20 宿主机重启那次就是自己恢复的）。**数据风险在从库**：非正常关机之后，读从库的查询、CDC、备份可能拿到少了事务的数据，要从主库重建从库，在重建完成之前不要信任它。主库每次提交都落盘，不受影响。

正常关机（先 drain，或者宿主机的 `libvirt-guests` 正常关掉虚拟机）：不用重建，只要核对。非正常关机：要重建从库，这是破坏性操作，先问主人。

## 先看什么

1. 是哪几个节点，是不是同时（宿主机重启）：

   ```sh
   scripts/cluster/monitoring.sh promql 'node_boot_time_seconds'
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl get nodes
   ```

2. **正常关机还是非正常关机**，这是最关键的一步。到节点上看上一次启动是怎么结束的（节点 IP：server 192.168.50.40，agent-1 .41，agent-2 .42，用户 `ubuntu`）：

   ```sh
   ssh ubuntu@192.168.50.41 'sudo journalctl --list-boots | tail -3; sudo journalctl -b -1 -n 30 --no-pager'
   ssh ubt 'sudo journalctl -b -1 --no-pager | grep libvirt-guests | tail'   # 宿主机：每台虚拟机都要有 Shutdown of guest ... complete
   ```

   上一次启动的日志末尾有 `Reached target poweroff.target`、`systemd-shutdown` 就是正常关机；日志突然截断、没有关机的记录就是非正常（掉电、被强制关掉）。**要带 `sudo`**：不带时看到的只是 `ubuntu` 用户自己的日志，它末尾的 `Reached target shutdown.target` 是上一次登录会话退出，时间也对不上，不能当证据（2026-12-06 差点看错）。虚拟机里没有装 `last`。

3. MySQL 主从状态，有没有 `ANOMALY`，从库的落盘方式和线程：

   ```sh
   for p in mysql-main-0 mysql-main-1 mysql-order-0-0 mysql-order-0-1 mysql-order-1-0 mysql-order-1-1; do
     echo "== $p"; kubectl -n mysql exec "$p" -c mysql -- /scripts/status.sh show "${p%-*}-0"   # 第二个参数是这一组的主库，不在序号 0 时改掉
   done
   ```

   先用上面这个只读的看。`scripts/cluster/middleware.sh mysql` 是一次部署（`helm upgrade`，再等 StatefulSet 就绪，最后才设落盘、半同步并打印状态）：有一个从库没就绪时它卡在 `rollout status` 上最多 30 分钟，什么都不打印。等六个实例都就绪了再跑它，它会顺带把半同步恢复（见常见原因 6）。

4. 集群整体回来了没有，Kafka 的 operator 有没有调和成功（见常见原因 2）：

   ```sh
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl get pods -A | grep -v Running | grep -v Completed
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n kafka get kafka
   scripts/cluster/loadtest.sh preflight
   ```

5. 其他告警：重启期间 `TargetDown`、复制、Redis 的告警可能同时响过，看 `scripts/cluster/monitoring.sh alerts`。

## 常见的原因和各自的处理

1. **宿主机重启（三台一起）。** 记录：`docs/PROGRESS.md` 里“宿主机重启之后的集群”（2026-11-20）：三台虚拟机是正常关机的，所以从库不用重建；自启后集群自己恢复，`preflight` 通过，Redis 和 MySQL 的复制正常；闸门 Redis 的主库回到了 `redis-gate-0`。k3s-server 关机用了 115 秒，`libvirt-guests` 的时限是 120 秒，差 5 秒就会被强制关掉，所以 `SHUTDOWN_TIMEOUT` 调到了 300 秒（宿主机上直接改了，同样的改法写进了 `host-setup.sh`，没有重跑整个脚本）。处理：核对第 2、3 步，确认没有被强制关掉。
2. **重启后 Strimzi 的 operator 调和失败。** 记录：[round-8 的 6.3](../notes/3b-rounds/round-8-cpu-requests.md)：宿主机重启后 3 分钟起，`Kafka` 资源 `NotReady` 两天没人发现（operator 启动时赶在集群 DNS 就绪之前探测集群域名）。已经把 `KUBERNETES_SERVICE_DNS_DOMAIN=cluster.local` 写死，但要在重启后看一眼 `Kafka` 资源是不是 `Ready`：这一项还没有告警（设计 8 里记着“还欠着”）。
3. **非正常关机（掉电、虚拟机被强制关闭）。** 2026-12-06 遇到，见“历史”。处理按 [切换手册第三节](../infra/mysql-switchover.md)：先确认主库是好的，重建从库（删 PVC 再删 Pod，init 容器从主库 CLONE），再核对、看 CDC、不信任出事后到重建前做的备份。**删 PVC 是破坏性操作，先和主人确认。** 切换手册第三节注明没有演练过。
4. **k3s 或内核自己崩溃重启。** 推断，没有遇到过。同上，按非正常关机处理，除非日志证明是正常关机。
5. **节点被人手工重启。** 2026-12-26 逐台重启过一次（升级内核），见“历史”。`sudo shutdown -r now` 就是正常关机，不用重建从库，也不用先 drain：MySQL、Kafka、Redis 的卷是节点本地的，腾空了也挪不走，而不腾空的话 Pod 回来还在原来的节点上。**逐台重启时每台之间要跑 `scripts/cluster/redis-cache-pairing.sh check`**：节点一回来缓存的主库就可能两个挤在同一个节点上，这时再重启那个节点，缓存整个不可用到它回来为止。

6. **整机重启之后半同步不会自己回来。** 2026-12-06 开机后三组都是 `Rpl_semi_sync_source_status=OFF`、`clients=0`，从库的两个线程在跑、`rpl_semi_sync_replica_enabled=ON` 但 `Rpl_semi_sync_replica_status=OFF`，`MySQLSemiSyncFellBack` 三条一直响。处理：每个实例跑一次 `/scripts/semisync.sh apply`（它发现接收线程在跑而状态是 OFF 就重启接收线程，`middleware.sh mysql` 的最后一步也是它），几秒后主库回到 ON。**为什么开机后是 OFF 没有查**：从库日志里接收线程第一次连主库时集群 DNS 还没好（`Unknown MySQL server host`），10 秒后重连成功，推断和这次重连有关，没有证实。告警文案里“从库恢复之后会自己回到半同步”对这种情况不成立。
7. **停机超过 binlog 保留期（1 天），从库或 cdc 接不上。** 2026-12-06 遇到，见“历史”。主库的 binlog 按墙上时间过期，停机的时间也算；开机时主库把过期的文件全清掉，`gtid_purged` 一下子推到关机那一刻。关机时哪个从库比主库少收了事务（它所在的节点先关，主库 1 秒后退回异步接着提交），开机后就报 `Got fatal error 1236 ... the source purged required binary logs`，只能重建（切换手册第三节的第 2 步，**删 PVC 先问主人**）。cdc 读的是从库：从库重建后它的位点也续不上，而且“临时换源”救不了（缺的事务在主库上同样被清了），只能 `-reset-checkpoint` 重做全量，见 [cdc.md](cdc.md)。判断：`status.sh show` 里 `Replica_IO_Running=No` 加 `Last_IO_Error` 是 1236；缺哪些事务在主库上算 `SELECT GTID_SUBTRACT(@@gtid_purged, '<从库的 gtid_executed>')`。从库的 `gtid_executed` 是主库的子集（没有多出来的事务）才可以直接重建。

## 怎么确认恢复了

告警在重启后约 30 分钟自己恢复，这只说明时间过去了，不说明从库是好的。真正的确认：

- `scripts/cluster/middleware.sh mysql` 没有 `ANOMALY`，从库的两个复制线程在跑，从库的 GTID 和主库一致；
- `scripts/cluster/loadtest.sh preflight` 通过；
- 如果是非正常关机，重建完成后再跑一次上面两项。

## 怎么人为触发它

设计 3c 第 5 节没有单列这一条。**待定**。真的重启一个 agent 虚拟机是最直接的办法，但那是节点级的故障注入：要先登记到 `docs/plan/phase-3-observability.md`，且重启虚拟机会让上面的业务和中间件短暂不可用，必须正常关机（`sudo shutdown -r now`，不要强制），**先问主人**。

不方便真做时：临时把规则里的 `> 60` 改成 `> -1`（`abs()` 恒不小于 0，条件恒成立），`for` 1 分钟后响，说明这只验证了“路是通的”，改完要改回。另外规则的单元测试已经覆盖了表达式本身（`make rules-test`）。

## 历史

- **2026-12-26，逐台重启三台虚拟机（装更新之后换内核，服务和探针都开着）。** 第一次不是整机而是一台一台来。三台各装了 43 个包（内核 7.0.0-48 到 7.0.0-56，`NEEDRESTART_MODE=l` 不让它自动重启服务；装包对节点没有影响），然后依次 `sudo shutdown -r now`：`k3s-agent-2` 07:36:56 UTC（80 秒后节点 Ready、所有 Pod 就绪）、`k3s-agent-1` 07:40:25（74 秒）、`k3s-server` 07:43:17（141 秒）。没有 drain、没有 cordon。三台的上一次启动都以 `Reached target reboot.target` 结束，是正常关机。
  - 每台回来之后自己恢复的：三组 MySQL 的复制和半同步（主库都还是序号 0，`clients=1`，主从 GTID 相同，没有 `ANOMALY`）、`Kafka` 资源和三个 broker（没有副本不足的分区）、cdc、八个服务（Pod 都回到原来的节点上）、Tempo 的块列表。没有要重建的东西。
  - 探针（每秒一单）失败的次数，按计数器的原始值：重启 `k3s-agent-2` 时 34 次（主库 `mysql-main-0`、`mysql-order-1-0` 在它上面），`k3s-agent-1` 时 23 次（`mysql-order-0-0`、闸门的主库），`k3s-server` 时探针自己也在上面跟着重启了，回来之后 14 次。每次都在节点回来后一分钟内回到每分钟 60 次全成功。响过的告警：`NodeRebooted`、`MeshEndpointEjected`、`IngressGateway5xxHigh`、`SLOOrderCreateAvailabilityBurnFast`。
  - **闸门的主库切到了 `redis-gate-1`**（重启 `k3s-agent-1` 时哨兵切的），没有切回。
  - **缓存 Redis 的主库挤到了一起，而且第二台重启时缓存整个停了约一分钟。** 重启前主库是 3、4、5，三个节点各一个。`k3s-agent-2` 重启时 4 让给了 `k3s-agent-1` 上的 0，于是 `k3s-agent-1` 上有 0、5 两个主库；接着重启 `k3s-agent-1`，三个主库一下少了两个，剩下一个凑不出多数票，不能切换，直到它回来（[redis-cluster.md](redis-cluster.md) 常见原因 2 说的就是这个）。`k3s-server` 重启时 3 让给了 2。**最后主库是 0、5（都在 `k3s-agent-1`）和 2（`k3s-agent-2`），`k3s-server` 上没有主库**，`redis-cache-pairing.sh check` 报 `ANOMALY`。每台之间的核对只看了 `cluster_state:ok` 和槽数，没有跑配对的检查，所以当时没有发现；该怎么做写进了常见原因 5。**07:55 UTC 改回来了**：主人同意后在 `redis-cache-1`（`k3s-server`，5 的从库，复制位点和主库相同）上 `CLUSTER FAILOVER`，几秒内主库变成 0、1、2，三个节点各一个，`redis-cache-pairing.sh check` 没有 `ANOMALY`；探针那一分钟 60 次全成功。
  - **08:07 UTC 的 `recon-hourly`（重启后的第一次）39 秒跑完，差异 0**；order 的回收任务没有报卡住的占用；08:08 UTC 在响的只剩两条 `NodeRebooted` 和 Watchdog，探针之前 15 分钟 900 次全成功。
  - `loadtest.sh preflight` 的第 2 条（消费积压要是 0）没有过：`recon.cdc-orders` 积压 33 到 42。重启前 15 分钟它就是 36，探针开着的时候是常态，不是重启造成的。
- **2026-12-25，宿主机升级包之后的计划内重启。** 八个服务和探针从 12-23 起就是 0（[planned-shutdown.md](planned-shutdown.md) 的第 1 到 3 步），重启前再看了一遍主从和 cdc 是追平的。12:21 UTC `sudo shutdown -r now`，约 2 分钟后三台虚拟机关完（`libvirt-guests` 等的），再过约 40 秒宿主机能登录，约 12:26 UTC 核对时 70 个 Pod 全部就绪。宿主机和三台虚拟机都是正常关机。全部自己恢复，没有要处理的：三组 MySQL 的复制（GTID 和重启前一样）、**半同步三组都是 ON、`clients=1`**（没有跑 `middleware.sh mysql`；12-24 那次开机也是这样，和常见原因 6 写的不一样，没有查原因）、cdc 的两条管道、`Kafka` 资源、缓存 Redis（主库 3、4、5 分在三个节点）。两个要知道的：API 刚回来时节点显示 Ready 是重启前的旧值（那时虚拟机才起来十来秒）；宿主机刚开机时的时钟比实际快约 55 秒，对时之后才正，所以宿主机和节点日志里“这次启动”的开始时间偏晚，和操作端记的时间对不上。
  - 12:29 UTC 照 planned-shutdown.md“开机之后”第 3 步把八个服务和探针起回来（十几秒都就绪）；探针第一分钟 17 成功、43 个 503，之后每分钟 60 次全成功。12:33 UTC 手工跑 `recon-daily`，9 分半，**差异 0**。
  - **`order.order-close-delay` 的 lag 虚高了 895**：12-23 关机时还没到期的 895 条关单提醒（每个分区 111 或 112 条）在停机期间被 topic 的 24 小时保留期删掉了，消费组提交的位点落在最早可读位点之前。服务起来后位点 15 分钟没有动，12:44:53 UTC 探针新订单的第一条提醒到期才往前走，12:45:40 lag 回到 901（15 分钟乘每分钟 60 单）。丢掉的提醒不用补：超时关单有清扫任务兜底。
- **2026-12-15，计划内整机停机 8 天 5 小时之后开机。** 12-07 06:36 UTC 关机（关机前照 [planned-shutdown.md](planned-shutdown.md) 停了写入），12-15 11:45 UTC 开机，三台都是正常关机。自己恢复的：三个节点、`Kafka` 资源、三组 MySQL 的复制（GTID 主从相同，没有 1236）、cdc 的两条管道（从原位点接上）、Redis（闸门主库 `redis-gate-0`，缓存主库 3、4、5 分在三个节点）、Tempo 的块列表。要处理的：
  - `mysql-main` 的半同步 `clients=0`，`middleware.sh mysql` 之后 `clients=1` 但主库仍是 OFF；12:23 UTC 服务起来、有了写入就翻回 ON。另外两组开机后就是 ON。
  - **`orderindex.cdc-orders` 从头重放了 `cdc.order.orders` 的约 8246 万条**，12:35 UTC 追平（服务起来后约 12 分钟）。原因是停机超过了 Kafka 的 `offsets.retention.minutes`（默认 7 天）：这是按配置和现象推断的，broker 的日志里没有翻到清理位点的那一行。不会写坏索引，见 planned-shutdown.md“开机之后”第 4 步。
  - 12:36 UTC 手工跑 `recon-daily`，**差异 0**。
  - order 的回收任务报 3 个 `claimed hold outlived twice the payment timeout`：三张单都是 12-06 06:58 到 07:13 UTC 受理的，是那次停电留下的，和这次无关，12-16 清掉了（见下面停电那一条）。
- **2026-12-06，停电（三台一起非正常关机，约 1 小时 10 分钟）。** 常见原因 3 第一次真的遇到。07:10 到 07:13 UTC 三台节点的日志直接截断，08:24 开机；当时正在跑 R1（稳态压测 570 请求/秒，没有进行中的注入）。开机后自己恢复的：三个节点 Ready、`Kafka` 资源 Ready、五个服务、缓存 Redis（主库 3、4、5 分在三个节点）、**三组 MySQL 的复制和半同步**（这次半同步是 ON，和搬家那次不一样，没有查为什么）。**没有自己恢复、要人处理的三件：**
  - 三个 MySQL 从库的 binlog 都丢了掉电前的尾巴：`gtid_purged` 里各有一个缺口（`mysql-order-0-1` 是 `…:1-21405493:21973696-21975314`），复制线程照常在跑、不报错，正是 ADR-0032 说的那种。看得见的症状只有 cdc：两条管道都报 `binlog after checkpoint ... has been purged`（位点落在缺口里）。主人同意后三个都重建（08:39 到 08:42，每个不到一分钟），`middleware.sh mysql` 无 `ANOMALY`。这次节点是三台一起回来的，来不及先 cordon，从库带着旧盘跑了 15 分钟才重建。
  - cdc 两条管道 `-reset-checkpoint` 重做全量（08:42 起，约半小时内做完并消费完）；之后手工跑 `recon-daily`，**差异 0**。
  - `redis-gate-0` 的 AOF 尾部损坏、CrashLoopBackOff（[redis-down.md](redis-down.md) 常见原因 1）：坏文件挪到卷里的 `broken-20261206/`，重建 Pod 后从 `redis-gate-1` 全量同步；再 `sentinel failover` 把主库切回 `redis-gate-0`。它掉电时是主库，没同步出去的写入丢了，`InventoryGateDrift` 响了一阵后自己恢复（inventory 的核对按库存账修的）。
  - **当时没有发现的第四件：Tempo。** 掉电时正在写的一个块留下空的 `meta.json`，开机后块列表的轮询一直失败，落盘的链路全都搜不到、压缩和过期清理停着，约 15.5 小时后（12-06 23:50 UTC）才在摸 Tempo 的接口时发现；把空块挪走后恢复，并补了告警 `TempoBlocklistPollFailing`。见 [tempo.md](tempo.md) 的“历史”。开机后的检查要加上它：`scripts/cluster/monitoring.sh promql 'tempodb_blocklist_length'` 有值。
  - **当时没有发现的第五件：3 个卡住的占用**（`gate:claimed`），order 的回收任务一直报 `claimed hold outlived twice the payment timeout`，直到 12-16 才处理。三笔各 1 件：一张已关单、预占已释放；一张已支付、预占已确认；一张受理并认领了但三个库里都没有（丢单，推断是停电那一刻丢的，没有查）。MySQL 的账都是平的，闸门的 `avail` 已被库存对账压低 1 来抵 `held` 里的 1。主人同意后三笔都用 `pkg/stockgate` 的 `releaseScript` 的 `return` 模式在闸门主库上归还（`avail` 加 1、`held` 减 1），闸门和 MySQL 随即一致，对账没有再修正。**已支付的那笔也用 `return` 而不是 `settle`**：对账已经把偏差算进 `avail` 了，`settle` 只减 `held`，会再造出 1 件偏差。
  - 另外：一个 07:13 启动的 `recon-check` Job 被打断后超时失败，删掉了；R1 暂停着的三个备份 CronJob 要手工恢复（启动脚本跟着发压机一起断电了）。发压机（Mac mini）同样断电重启。
- **2026-12-06，搬家（计划内整机停机 2 天 9 小时）。** 12-03 16:50 UTC 关机，12-06 02:20 UTC 开机。三台虚拟机和宿主机都是正常关机（宿主机日志里 `libvirt-guests` 等到了三台 `Shutdown of guest ... complete`，剩 195 秒）。开机后自己恢复的：三个节点 Ready、`Kafka` 资源 Ready、Redis（闸门主库回到了 `redis-gate-0`，缓存的主库变成 2、4、5）、五个服务。**没有自己恢复的三件**：
  - `mysql-order-0-1` 报 1236（常见原因 7）。它在 `k3s-agent-2`（16:50:55 关），主库在 `k3s-agent-1`（16:51:00 关），关机时少收了 1 个事务 `0555877a-…:21403299`；另外两组的主库都在先关的那个节点上，没有这个问题。主人同意后重建，从删 PVC 到就绪不到 100 秒。
  - 三组的半同步都是 OFF（常见原因 6），`semisync.sh apply` 之后恢复。
  - cdc 的 `order-0` 管道位点停在 `…:21403298`，从库重建后报 `binlog after checkpoint ... has been purged`，主人同意后重做全量（过程和耗时在 [cdc.md](cdc.md) 的“历史”）。`recon-changes` 因为连不上 `order_replica_0` 一直 CrashLoop，从库就绪后自己起来。
  - 这次没有丢数据：主库每次提交都落盘，缺的那个事务在主库的数据里，只是不在 binlog 里了。**留下没改的**：关机顺序和保留期怎么配才不再出这种事，见 `docs/PROGRESS.md` 的“等主人定的”。
