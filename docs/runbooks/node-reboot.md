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

1. **宿主机重启（三台一起）。** 2026-11-20 遇到：三台虚拟机是正常关机的，所以从库不用重建；自启后集群自己恢复，`preflight` 通过，Redis 和 MySQL 的复制正常；闸门 Redis 的主库回到了 `redis-gate-0`。k3s-server 关机用了 115 秒，`libvirt-guests` 的时限是 120 秒，差 5 秒就会被强制关掉，所以 `SHUTDOWN_TIMEOUT` 调到了 300 秒（宿主机上直接改了，同样的改法写进了 `host-setup.sh`，没有重跑整个脚本）。处理：核对第 2、3 步，确认没有被强制关掉。
2. **重启后 Strimzi 的 operator 调和失败。** 记录：[round-8 的 6.3](../notes/3b-rounds/round-8-cpu-requests.md)：宿主机重启后 3 分钟起，`Kafka` 资源 `NotReady` 两天没人发现（operator 启动时赶在集群 DNS 就绪之前探测集群域名）。已经把 `KUBERNETES_SERVICE_DNS_DOMAIN=cluster.local` 写死，但要在重启后看一眼 `Kafka` 资源是不是 `Ready`：这一项还没有告警（设计 8 里记着“还欠着”）。
3. **非正常关机（掉电、虚拟机被强制关闭）。** 2026-12-06 遇到，见“历史”。处理按 [切换手册第三节](../infra/mysql-switchover.md)：先确认主库是好的，重建从库（删 PVC 再删 Pod，init 容器从主库 CLONE），再核对、看 CDC、不信任出事后到重建前做的备份。**删 PVC 是破坏性操作，先和主人确认。** 切换手册第三节注明没有演练过。
4. **k3s 或内核自己崩溃重启。** 推断，没有遇到过。同上，按非正常关机处理，除非日志证明是正常关机。
5. **节点被人手工重启。** 2026-12-26 逐台重启过一次，见“历史”。`sudo shutdown -r now` 就是正常关机，不用重建从库，也不用先 drain：MySQL、Kafka、Redis 的卷是节点本地的，腾空了也挪不走，而不腾空的话 Pod 回来还在原来的节点上。**逐台重启时每台之间要跑 `scripts/cluster/redis-cache-pairing.sh check`**：节点一回来缓存的主库就可能两个挤在同一个节点上，这时再重启那个节点，缓存整个不可用到它回来为止。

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

每条只留当时和这份手册写的不一样的地方，经过不记。

- **2026-12-28，计划内停机约 40 小时之后开机（服务事先缩到了 0）。** 正常关机；MySQL 的复制、Kafka、cdc、缓存 Redis（三个主库仍是三个节点各一个）都自己恢复。
  - **NAS 比宿主机晚开**：镜像仓库的 Pod 一直是 `Unknown`，事件是 `MountVolume.SetUp failed ... mount.nfs: No route to host`；这时推不了镜像，节点上没有缓存的镜像也拉不下来。NAS 开机之后它自己起来，不用动。
  - 半同步只有 `mysql-order-1` 没接上（主库 `clients=0`，从库提示接收线程要重启），另两组是 ON。`scripts/cluster/middleware.sh mysql` 之后接上，有了写入主库翻回 ON。
  - 闸门的主库回到 `redis-gate-0`。开机后服务还停着的那十几分钟里 `CDCLagging` 响了（源库没有写入，指标虚高，[cdc.md](cdc.md)），探针起来之后自己恢复。
- **2026-12-26，逐台重启三台虚拟机（服务和探针开着，没有 drain）。** 每台 74 到 141 秒回到 Ready。MySQL 的复制和半同步、Kafka、cdc、八个服务都自己恢复，没有要重建的。探针每台失败十几到三十几次，节点回来后一分钟内恢复；重启后第一次 `recon-hourly` 差异 0。
  - 闸门的主库被哨兵切到了 `redis-gate-1`。
  - **缓存 Redis 的主库挤到了一个节点上，接着重启那个节点时缓存整个停了约一分钟**（三个主库少了两个，凑不出多数票，不能切换）。之后用 `CLUSTER FAILOVER` 改回三个节点各一个。做法写进了常见原因 5。
- **2026-12-25，整机计划内重启（服务事先缩到了 0）。** 全部自己恢复。半同步三组都是 ON，和常见原因 6 写的不一样，没有查原因。
  - `order.order-close-delay` 的 lag 虚高了 895：关机时没到期的关单提醒在停机期间被 topic 的 24 小时保留期删了，新订单的第一条提醒到期后自己回去。丢掉的提醒不用补，超时关单有清扫任务兜底。
- **2026-12-15，计划内停机 8 天 5 小时之后开机。** MySQL 主从和 cdc 的两条管道都从原位点接上。
  - `mysql-main` 的半同步要等有了写入才翻回 ON。
  - **`orderindex.cdc-orders` 从头重放了约 8246 万条**，约 12 分钟追平。原因是停机超过了 Kafka 的 `offsets.retention.minutes`（7 天），这是按配置和现象推断的。不会写坏索引，见 [planned-shutdown.md](planned-shutdown.md)“开机之后”第 4 步。
- **2026-12-06，停电（三台一起非正常关机约 70 分钟，当时在跑 570 请求/秒的稳态压测）。** 常见原因 3 第一次真的遇到。节点、Kafka、服务、缓存 Redis、MySQL 的复制线程都自己起来了，要人处理的有五件：
  - 三个 MySQL 从库的 binlog 都丢了掉电前的尾巴（`gtid_purged` 里各有一个缺口），复制线程照常在跑、不报错，正是 ADR-0032 说的那种。看得见的症状只有 cdc 报 `binlog after checkpoint ... has been purged`。三个从库都重建，每个不到一分钟。
  - cdc 两条管道 `-reset-checkpoint` 重做全量，约半小时；之后 `recon-daily` 差异 0。
  - `redis-gate-0` 的 AOF 尾部损坏、CrashLoopBackOff（[redis-down.md](redis-down.md) 常见原因 1）：坏文件挪开，重建 Pod 后从 `redis-gate-1` 全量同步。它掉电时是主库，没同步出去的写入丢了，`InventoryGateDrift` 响了一阵，inventory 的核对按库存账修了回来。
  - Tempo：掉电时正在写的块留下空的 `meta.json`，块列表的轮询一直失败，约 15.5 小时后才发现。补了告警 `TempoBlocklistPollFailing`，见 [tempo.md](tempo.md) 的“历史”。开机后的检查要加上它：`scripts/cluster/monitoring.sh promql 'tempodb_blocklist_length'` 有值。
  - 3 个卡住的占用（`gate:claimed`），12-16 才处理。MySQL 的账是平的，闸门的 `avail` 已被库存对账压低来抵 `held`，所以三笔都用 `pkg/stockgate` 的 `releaseScript` 的 `return` 模式归还。**已支付的那笔也用 `return` 而不是 `settle`**：对账已经把偏差算进 `avail` 了，`settle` 只减 `held`，会再造出 1 件偏差。
- **2026-12-06，计划内停机 2 天 9 小时之后开机（关机前没有停写入）。** `mysql-order-0-1` 报 1236（常见原因 7）：它所在的节点比主库早关 5 秒，少收了 1 个事务，重建不到 100 秒。三组的半同步都是 OFF（常见原因 6）。cdc 的 `order-0` 管道重做全量（[cdc.md](cdc.md) 的“历史”）。没有丢数据：缺的那个事务在主库的数据里，只是不在 binlog 里了。[planned-shutdown.md](planned-shutdown.md) 是这次之后写的。
