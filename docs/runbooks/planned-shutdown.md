# 计划内整机停机（搬家、长时间断电）

不对应告警。宿主机要关机超过几个小时的时候照这个做，全部是手工步骤。2026-12-06 写的。**关机之前的第 1 到 4 步 2026-12-07 照着做过一遍**（改了一处：KEDA 会把 gateway、order 拉回来）；“开机之后”2026-12-15 第一次照着做（停机 8 天 5 小时），补了两处：半同步要有写入才翻回 ON，停机超过 7 天 Kafka 的消费位点会过期。**2026-12-23 又照着做了关机之前的第 1 到 3 步**，补了一处：12-06 之后加的 coupon、location、risk 也要缩到 0。

## 为什么要有这一页

MySQL 的 binlog 只保留 1 天（`deploy/charts/mysql/values.yaml` 的 `binlogExpireLogsSeconds`），**保留期按墙上时间算，停机的时间也算**。停机超过 1 天，开机时每个实例把自己的旧 binlog 全部清掉。这时谁在关机那一刻“少收了几个事务”，谁就永远补不上了：

- 从库比主库少：从库报 1236，只能删 PVC 重新 CLONE；
- cdc 的位点比它读的从库少：只能重做全量。

少收是怎么来的：三台虚拟机不是同时关的，从库所在的节点先关，主库 1 秒后从半同步退回异步，接着提交了几个事务。2026-12-03 搬家时订单库 0 就是这样少了 1 个事务，经过在 [node-reboot.md](node-reboot.md) 的“历史”。

所以办法是**关机之前先让写入停下来，确认从库和 cdc 都追平了再关**。追平了的话，MySQL 和 cdc 停多久都没有关系（2026-12-15：停了 8 天 5 小时，三组主从和 cdc 的两条管道都自己接上了）。Kafka 的消费位点是另一回事，停机超过 7 天会过期，见“开机之后”第 4 步。停机不到 1 天时这一页的第 1、2 步可以不做（旧 binlog 还在，开机后自己接上）。

## 关机之前

操作端先 `export KUBECONFIG=$HOME/.kube/oppenheimer.yaml`。确认没有压测和故障实验在跑。

1. **停写入。** 先停探针，再把八个服务缩到 0（它们自己还有延时关单、outbox、发号器的租约这些后台写入，只停探针不够）：

   ```sh
   scripts/cluster/services.sh probe-stop
   kubectl -n oppenheimer annotate scaledobject gateway order autoscaling.keda.sh/paused-replicas=0 --overwrite
   kubectl -n oppenheimer scale deploy inventory payment orderindex coupon location risk --replicas=0
   kubectl -n oppenheimer get deploy
   ```

   gateway 和 order 有 KEDA 的 ScaledObject（最少 2 个副本），直接 `kubectl scale` 到 0 会在一分钟内被拉回去（2026-12-07 就是这样，第 2 步看到订单库还在变才发现）；要用暂停的注解，KEDA 自己把它们缩到 0。过一分钟再看一遍，八个都应该是 0/0。

   coupon、location、risk 是后来加的服务，库都在 `mysql-main` 上。没有流量时它们也在写（coupon 续发号器的租约、location 清本地消息表），2026-12-23 只停了前五个时 `mysql-main` 每 30 秒还多十几个事务。**以后加了写库的服务，这里和“开机之后”第 3 步要跟着加。**

   cdc、三个 recon 的 Deployment 不用停，它们不写业务库。

2. **确认三组主从追平。** 每组看主库和从库的 `gtid_executed`，隔 30 秒看两遍：两遍一样（没有人在写），主从一样（从库没有少）。

   ```sh
   for p in mysql-main-0 mysql-main-1 mysql-order-0-0 mysql-order-0-1 mysql-order-1-0 mysql-order-1-1; do
     echo "== $p"; kubectl -n mysql exec "$p" -c mysql -- /scripts/status.sh show "${p%-*}-0" | grep -E 'role=|_Running'
   done
   ```

   命令里假定主库在序号 0，不是的话把第二个参数改成那一组的主库。还在变就再等一会儿；一直在变说明还有写入的来源没停，先找出来。

3. **确认 cdc 的两条管道追平。** 位点要和它读的那个从库的 `gtid_executed` 相同（位点是隔一段时间写一次的，不同就等一会儿再看）：

   ```sh
   kubectl -n oppenheimer exec deploy/cdc -- /app/entrypoint -print-checkpoint=order-0
   kubectl -n oppenheimer exec deploy/cdc -- /app/entrypoint -print-checkpoint=order-1
   ```

   标准输出只有一行 GTID 集合，日志在标准错误。它读的是哪个从库看 `deploy/cluster/services/cdc.yaml` 的 `CDC_SOURCE_DSNS`。

4. **不入库的数据备份到 NAS**（`tmp/`、`chaos/eval/{runs,history,agree}`、`chaos/runs`），做法和上次的位置在 `docs/PROGRESS.md`。NAS 上 rsync 用不了，用 tar 经 ssh。

5. **关机。** 宿主机先正常关机（`ssh ubt 'sudo shutdown -h now'`），**等它断电**之后再关 NAS：`libvirt-guests` 会等三台虚拟机关完，最多 300 秒。不要长按电源键。

搬动时：PCIe 网卡不要换槽（网桥 `br0` 绑在网卡 `enp41s0` 上）；到了新地方网段保持 192.168.50.0/24，地址都是写死的。

## 开机之后

先开 NAS，再开宿主机；三台虚拟机设了自启。

1. 照 [node-reboot.md](node-reboot.md) 的“先看什么”核对：是不是正常关机、MySQL 主从、`Kafka` 资源是不是 Ready、其他告警。
2. 把半同步恢复（整机重启后它不会自己回来，node-reboot.md 常见原因 6）。六个实例都就绪之后：

   ```sh
   scripts/cluster/middleware.sh mysql
   ```

   跑完主库可能还显示 `Rpl_semi_sync_source_status=OFF`、`clients=1`：从库已经接上了，主库要等下一次提交被从库确认才翻回 ON。这时服务还停着、没有写入，所以会一直是 OFF；接着做第 3 步，有写入之后再看一遍，应当是 ON（2026-12-15 的 `mysql-main` 就是这样）。`clients=0` 才是没接上。

3. 把服务和探针起回来，再看 preflight：

   ```sh
   kubectl -n oppenheimer annotate scaledobject gateway order autoscaling.keda.sh/paused-replicas-
   kubectl -n oppenheimer scale deploy inventory payment orderindex coupon location risk --replicas=2
   scripts/cluster/services.sh probe-start
   scripts/cluster/loadtest.sh preflight
   ```

   服务起来的头一分钟探针会有失败（503），之后应当每分钟 60 次全部成功。停机超过 24 小时的话，`order.order-close-delay` 的 lag 会比平时（900 上下）多出关机时没到期的那些条，位点头 15 分钟不动：那些提醒已经被保留期删了，等新订单的第一条提醒到期它自己回去（2026-12-25 多 895 条，经过在 node-reboot.md 的“历史”）。探针在跑的时候 preflight 的 lag 一项会差几十条过不去：是 `recon.cdc-orders` 成批提交位点，位点在往前走就没事（2026-12-15 是 32 到 40 条）。

4. **停机超过 7 天时，看 Kafka 的消费位点有没有过期。** broker 的 `offsets.retention.minutes` 是默认的 10080（7 天），空的消费组超过这个时间位点就被清掉，按墙上时间算；消费者的重置策略是从最早处开始（`pkg/kafkax/consumer.go`）。表现是 preflight 的 `kafka consumer lag` 报出几千万。看是哪个组：

   ```sh
   kubectl -n kafka exec kafka-dual-0 -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
   ```

   - `orderindex.cdc-orders`、`recon.cdc-orders` 读的 `cdc.order.orders` 是压缩的 topic，最早处还是 0，会整个重放一遍。**不用处理，等它追平**：索引只接受 `version` 更大的映像，旧的写不进去。追平之前商家索引滞后，`recon-changes` 会报 `derived row not found`。2026-12-15 是 8246 万条，每秒约 7 万条。
   - 其余业务 topic 只保留 24 小时，旧消息早已删掉，不会重放。反过来说，**关机那一刻还没消费的消息也没了**，所以跑一次 `recon-daily` 确认没有差异（第 6 步的命令）。

5. Redis 的主库会换地方：闸门的主库回到 `redis-gate-0`；缓存的三个主库可能有两个落在同一个节点（2026-12-06 是 2、4 都在 `k3s-agent-2`）。看 `kubectl -n redis exec redis-cache-0 -- redis-cli cluster nodes` 和 `kubectl -n redis get pods -o wide`，有两个主库同节点时，在另一个节点上的那个从库里执行一次 `redis-cli cluster failover`。
6. 停机期间错过的定时任务不会补跑：MySQL 备份（19:00 到 20:00 UTC）、`recon-hourly`（每小时 07 分）、`recon-daily`（21:30 UTC）。`MySQLBackupStale`、`ReconNotRunning` 要等它们下一次成功才恢复。不想等就手工跑：`scripts/cluster/middleware.sh mysql-backup`；`kubectl -n oppenheimer create job --from=cronjob/recon-daily recon-daily-manual-$(date -u +%m%d%H%M)`（先等第 4 步的积压追平）。
7. 把这次的经过记到 node-reboot.md 的“历史”，更新 `docs/PROGRESS.md` 的“集群现在”。

## 关机之前没有做第 1 到 3 步，开机后接不上了

按 node-reboot.md 常见原因 7：从库报 1236 就重建（删 PVC，**先问主人**），cdc 报 `binlog after checkpoint ... has been purged` 就照 [cdc.md](cdc.md) 重做全量。2026-12-06 两样都做过，合起来不到半小时，没有丢数据。
