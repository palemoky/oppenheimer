# 节点之间的复制链路同时断了

覆盖的告警：`CrossNodeLinksDown`（critical）

## 这条告警在说什么

**这是推断，不是测出来的。** 集群里没有节点互相探测的组件，所以用已有的指标猜：下面三类“跨节点的复制链路”里至少两类同时是断的，持续 1 分钟，并且所有节点的 `kube_node_status_condition{condition="Ready",status="true"}` 都是 1（Ready 的节点数等于 `kube_node_info` 里的节点数）：

1. MySQL 从库的 IO 线程停了：`mysql_slave_status_replica_io_running == 0`（同 `MySQLReplicaIOThreadStopped`）。
2. Redis 从库和主库的链路断了：`redis_master_link_up == 0`（同 `RedisReplicaLinkDown`）。
3. MySQL 半同步退回了异步：`mysql_global_variables_rpl_semi_sync_source_enabled == 1` 且 `mysql_global_status_rpl_semi_sync_source_status == 0`（同 `MySQLSemiSyncFellBack`）。

每一类里不管有几个实例断着，只算一类。告警的值是“断着的类数”（2 或 3）。多半是节点之间的网络不通；2026-12-01 的实验里两个工作节点之间的包全丢 5 分钟（各自到 k3s-server 都通，三个节点都是 Ready），响了十来条告警，没有一条指向“两个节点之间不通”，所以加了这一条。

已知的误报来源：从库的 IO 线程停了之后，主库的半同步也会退回异步，所以同一个从库自己的故障（盘满、进程卡住）可能同时点亮第 1 类和第 3 类，它们是同一个原因。所以先按下面“先看什么”验证，不要直接当成网络问题。节点宕机（NotReady）时这条不响，那种情形有 `KubeNodeNotReady`、`NodeRebooted` 等。

## 影响

要看是哪两个节点之间断的：跨节点的复制都停住，数据没有风险（落库欠账由背压接住），但失去了冗余：MySQL 主库此时宕机会丢掉还没复制出去的事务，Redis 主库坏了从库接手拿到的是旧数据；半同步退回后提交不再等从库。服务之间的 gRPC 调用如果跨过这条断开的链路，也会超时，边车会摘除，SLO 的告警可能同时在响。

时限：现在处理，这时候再坏一个组件就是丢数据。

## 先看什么

1. 确认是网络，不是某个从库自己坏了。三个节点之间两两 ping（节点 IP：server 192.168.50.40，agent-1 .41，agent-2 .42，用户 `ubuntu`）：

   ```sh
   ssh ubuntu@192.168.50.41 'ping -c 3 -W 2 192.168.50.42'
   ssh ubuntu@192.168.50.42 'ping -c 3 -W 2 192.168.50.41'
   ssh ubuntu@192.168.50.41 'ping -c 3 -W 2 192.168.50.40'
   ```

   某一对不通而另外两对通，就是节点之间的网络。

2. Pod 之间走的是 flannel 的 VXLAN（`flannel.1` 接口，UDP 8472），节点 ping 通不代表 VXLAN 通。看接口和对端的转发表，再从一个节点上的 Pod 去 ping 另一个节点上的 Pod：

   ```sh
   ssh ubuntu@192.168.50.41 'ip -d link show flannel.1; bridge fdb show dev flannel.1'
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl get pods -A -o wide | head -40
   ```

3. 是哪几个实例在断，在哪个节点上：

   ```sh
   scripts/cluster/monitoring.sh promql 'mysql_slave_status_replica_io_running == 0'
   scripts/cluster/monitoring.sh promql 'redis_master_link_up == 0'
   scripts/cluster/monitoring.sh promql 'kube_pod_info{pod=~"mysql-.*|redis-.*"}'
   ```

   用 Pod 名对到节点。断着的实例的主从是不是分在同一对节点上（比如都是 agent-1 和 agent-2 之间），是网络的有力证据；只有一个从库、主从在同一个节点上，多半不是网络。

4. 宿主机上的网桥：三个节点是同一台宿主机上的 KVM 虚拟机，节点之间的包经宿主机的虚拟网桥（`HOST_SSH` 见 `scripts/cluster/cluster.env`）。在宿主机上看有没有人动过网桥或 nftables 的规则（故障实验会用它丢包）。

## 常见的原因和各自的处理

1. **故障实验在丢包**（2026-12-01 的实验就是这样）：确认实验是否还在跑，按实验的清理步骤恢复。
2. **宿主机的网桥或防火墙规则变了。** 在宿主机上查，恢复规则后链路会自己回来。
3. **flannel 的 VXLAN 坏了**（`flannel.1` 不在、fdb 表缺对端）：重启对应节点上的 flannel（k3s 内置，重启 k3s-agent 服务会重建），有影响，先问主人。
4. **不是网络，是同一个从库的故障**（上面的误报来源）：按 [mysql-replication.md](mysql-replication.md)、[redis-replication.md](redis-replication.md) 各自处理。

## 怎么确认恢复了

```sh
scripts/cluster/monitoring.sh promql 'mysql_slave_status_replica_io_running'
scripts/cluster/monitoring.sh promql 'redis_master_link_up'
scripts/cluster/monitoring.sh promql 'mysql_global_status_rpl_semi_sync_source_status'
```

三类都回到 1，告警消。恢复之后 MySQL 的从库会自己追上，Redis 从库会重新同步（可能做一次全量同步，看 [redis-replication.md](redis-replication.md)）。

## 怎么人为触发它

2026-12-01 的实验做法：在两个工作节点之间丢包（全丢 5 分钟）。这是故障注入，要先登记到阶段计划并拿到主人对具体做法的同意。单元测试覆盖了表达式本身（只断一类不响、断两类且节点都 Ready 响、断两类但有节点 NotReady 不响）；**没有在真实的断网上触发过**，实验时的指标也没有拿来回放。

## 历史

- 2026-12-01 的节点间断网实验：两个工作节点之间的包全丢 5 分钟，三个节点都是 Ready，响了十来条告警，没有一条指向节点之间不通。据此加了这条推断型的告警。
