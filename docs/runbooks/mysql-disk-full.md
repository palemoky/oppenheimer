# MySQL 的盘写满

覆盖的告警：没有专门的告警。这份手册是“MySQL 的盘写满了”这件事的处置，从节点磁盘告警（`AgentDiskLow`、`ServerDiskLow`、`ServerDiskCritical`）或者应用报写入失败进来。

**证据的范围：** 症状和处置都是 2026-11-30 在一个限了盘的临时实例 `mysql-scratch`（一主一从，MySQL 9.7，数据目录放在 tmpfs 上，盘 448Mi）上量到的，出处是[阶段 4 计划](../plan/phase-4-chaos.md)里 T6 那一项的结果。**只在临时实例上验过，没有带业务负载，三个长期运行的实例上没有发生过。** 没有验的地方下面都标了“按原理”或“没有验”。

## 这条告警在说什么

本集群的卷是 `local-path`，不限大小，PVC 上写的 10Gi、20Gi 只是个数（见 [node-disk.md](node-disk.md)）。所以长期运行的实例“盘满”其实是**它所在节点的根分区满了**：同一个节点上的 Kafka、Redis、别的 MySQL 实例也一起受影响。这时先响的应当是节点磁盘的告警，不是 MySQL 的。

和 [node-disk.md](node-disk.md) 的分工：节点盘在变少、还没写满，找是谁占的、怎么收回来，看 node-disk.md；已经确认某个 MySQL 实例写入报错、或者从库卡住，看这份。两份常常是先后用到。

MySQL 一侧没有专门的规则。写满之后实例的表现见下面，其中最容易误判的是从库：它不报错，复制线程的状态看着是好的。

## 影响

- **主库写满**：写入立刻失败，读正常，Pod 一直 Ready。订单库上落库失败，受理端的落库健康检查会拒绝新订单；`mysql-main` 上 inventory、payment 的写入失败。已经提交的数据不丢。
- **从库写满**：主库不受影响。从库上的读变旧，CDC（读的是每个订单库序号 1 的 Pod）停住，备份失败。数据风险：这时主库再坏，从库缺的那部分就丢了。
- 节点盘写满时同一节点上的别的中间件也会出事，范围按 [node-disk.md](node-disk.md) 的“影响”。
- 盘还有余量但在涨时是 warning 的时间尺度（当天）；已经报错就是现在处理。

## 先看什么

下面的命令里 `q()` 的写法同[切换手册](../infra/mysql-switchover.md)开头：

```sh
export KUBECONFIG=~/.kube/oppenheimer.yaml
q() { kubectl -n mysql exec -i "$1" -c mysql -- bash -c '. /scripts/lib.sh; rsql 127.0.0.1 -N -B'; }
```

1. 节点的盘有没有告警、哪个节点：`scripts/cluster/monitoring.sh alerts`，和 node-disk.md 的第 1 步。
2. 哪个实例的盘（数据目录所在的文件系统，也就是节点的根分区）、谁占的：

   ```sh
   kubectl -n mysql exec <pod> -c mysql -- df -m /var/lib/mysql
   kubectl -n mysql exec <pod> -c mysql -- bash -c 'du -sm /var/lib/mysql/* | sort -rn | head'
   ```
3. 实例是不是在等空间。**不要用 `SHOW REPLICA STATUS`、`SHOW BINARY LOGS`，盘满时它们会挂住**，反复执行会堆积会话。下面这条不挂住：

   ```sh
   echo "SELECT PROCESSLIST_ID, PROCESSLIST_COMMAND, PROCESSLIST_TIME, PROCESSLIST_STATE, LEFT(PROCESSLIST_INFO,60) FROM performance_schema.threads WHERE TYPE='FOREGROUND' AND PROCESSLIST_COMMAND<>'Sleep'" | q mysql-order-0-1
   ```

   从库卡住时能看到 IO 线程是 `Waiting for disk space`，回放线程是 `waiting for handler commit`。
4. 错误日志：`kubectl -n mysql logs <pod> -c mysql --tail=100`，找 `Operating system error number 28`、`Disk is full writing`、`No space left on device`。
5. 订单库的主从核对（只读）：`scripts/cluster/middleware.sh mysql`。盘满时它读复制状态的那一步可能会挂住，等不到结果就以第 3 步为准（没有验）。

## 常见的原因和各自的处理

先说症状，再说怎么处理。

### 主库的盘满（验过）

- 写入**立刻报错**，不挂住，mysqld 不退出，Pod 仍 Ready，读正常。插入报 `ERROR 1114 The table '...' is full`，建表报 `ERROR 3675 ... failed, as disk is full`。
- 错误日志里是 InnoDB 的 `Operating system error number 28`、`posix_fallocate(): Failed to preallocate`。
- `binlog_error_action` 是 `ABORT_SERVER`（写不了 binlog 时 mysqld 自己退出），但这次**没有触发**：先失败的是 InnoDB 给表空间扩容，事务没走到写 binlog。**写 binlog 时才满的情形没有验，按原理可能让 mysqld 自己退出**，那时 Pod 会重启、`MySQLDown` 响，数据目录在节点盘上不会丢，但盘还是满的，重启后的情形没有验。

### 从库的盘满（验过，最容易误判）

- **不报错，静静卡住。** IO 线程状态 `Waiting for disk space`，回放线程卡在 `waiting for handler commit`；错误日志是 `Disk is full writing './relay-bin.NNN'`（或 `'./binlog.NNN'`）`(OS errno 28 - No space left on device). Waiting for someone to free space... Retry in 60 secs`。
- **`performance_schema` 里两个复制线程都是 ON、错误号 0，Pod 仍 Ready。** 所以“复制线程停了”的告警不会响，别因为线程显示 ON 就当没事。
- `SHOW REPLICA STATUS`、`SHOW BINARY LOGS` 会挂住；要用临时表的查询报 1114。

### 处置：先腾几 MB，再让 PURGE 走完（验过）

**盘完全写满时 `PURGE BINARY LOGS` 自己也挂住**：它要先写 `binlog.~rec~`，日志里是 `Disk is full writing './binlog.~rec~'`。所以顺序是：

1. 先决定删哪个文件（见下面“删哪个文件”）。
2. 进 Pod 在文件系统上删一个最旧的 binlog 文件，腾出几 MB：

   ```sh
   kubectl -n mysql exec <pod> -c mysql -- rm /var/lib/mysql/binlog.000001
   ```

   （`rm` 在本机被别名成 `trash`，这里是 Pod 里的 `rm`，不受影响。）
3. 已经挂着的 `PURGE` 在下一次重试（最多 60 秒）自己走完，再腾出更多空间。没有挂着的就等空间有了再执行 `PURGE BINARY LOGS TO 'binlog.NNN'`。
4. 实验里的结果：主库不重启就能写；从库的复制约一分钟内自己续上、追平，**不用 `START REPLICA`、不用重启**。手工删文件之后 `SHOW BINARY LOGS` 只剩当前的一个，没有报错。

### 删哪个文件

- **从库自己的 binlog**，没有下游在读时可以删。**但 CDC 读的是每个订单库序号 1 的 Pod（`mysql-order-N-1`），它的 binlog 是 CDC 的源：删之前先确认 CDC 的位点已经过了那个文件**，否则 cdc 要重做全量，见 [cdc.md](cdc.md)。`mysql-main` 没有从库、没有 CDC。
- **主库的 binlog 从库还没取走的不能删**，否则从库续不上、要重新 CLONE（[切换手册](../infra/mysql-switchover.md)第三节）。这种情形**实验里没有做，是按原理写的**；实验里主库清 binlog 时从库虽然卡着，但它要的事件已经在自己的中继日志里，所以照样续上了。
- 两头都满时**先处理从库、再清主库**更稳妥。
- **绝不删** `ibdata1`、`#innodb_redo`、`undo_*`、`mysql.ibd`、表空间文件（`.ibd`）、当前正在写的 binlog 和 `binlog.index`。

### 不要做的

- **不要重启 mysqld 来“解决”。** 盘还是满的；带着满盘重启起不起得来**没有验过**。
- 不要因为从库线程显示 ON 就认为没事。
- 不要在盘满的实例上跑会建临时表的大查询。
- 不要反复执行 `SHOW REPLICA STATUS`、`SHOW BINARY LOGS`（会挂住、堆积会话）。
- 删 PVC、清数据目录是破坏性操作，先问主人。

### 为什么会满（根因方向）

1. **binlog 保留期内写入量暴涨**：大事务、批量灌数。保留是 1 天（`deploy/charts/mysql/values.yaml` 的 `binlogExpireLogsSeconds: 86400`），稳态按这个估的，写入暴涨时放不下。
2. **从库的中继日志堆积**：从库回放跟不上时中继日志越攒越多（见 [mysql-replication.md](mysql-replication.md)）。
3. **节点上别的东西占了盘**：Tempo、Loki、Kafka、镜像等，见 [node-disk.md](node-disk.md) 的原因表。长期运行的实例上这是最可能的一条。

事后：收回空间之后看 binlog 的保留期是否要再缩（改 `binlogExpireLogsSeconds`，要 `helm upgrade`），以及是谁把节点盘占了。

## 怎么确认恢复了

- `df -m /var/lib/mysql` 有余量；错误日志里不再有 `Disk is full`、`Waiting for someone to free space`。
- 主库能写（应用的写入不再报 1114，落库健康检查恢复）；`scripts/cluster/middleware.sh mysql` 没有 `ANOMALY`，从库两个线程在跑、延迟回到 0：`scripts/cluster/monitoring.sh promql 'mysql_slave_status_seconds_behind_source'`。
- 订单库的从库被删过 binlog 的，等 CDC 的消费延迟回到 0（`CDCLagging` 没有响、`CDCPipelineMissing` 没有响，见 [cdc.md](cdc.md)）。
- 以对账差异为 0 收尾：`kubectl -n oppenheimer create job --from=cronjob/recon-hourly recon-manual-$(date +%H%M)`。

## 相关告警

会响的：

- 节点磁盘：`AgentDiskLow`（agent 剩余低于 30 GiB）、`ServerDiskLow`、`ServerDiskCritical`，规则在 `rules/platform.yaml`，处置见 [node-disk.md](node-disk.md)。长期运行的实例上这是最先响的。
- 主库写入失败会让应用侧的错误率上升，SLO 烧速告警和落库相关的告警会跟着响，不是这份手册的范围。
- mysqld 因为写 binlog 失败自己退出的话（没有验），`MySQLDown` 响，见 [mysql-down.md](mysql-down.md)。

**不会响的：**

- `MySQLReplicaIOThreadStopped`、`MySQLReplicaSQLThreadStopped`：从库盘满时两个线程在 `performance_schema` 里都是 ON、错误号 0。
- `MySQLReplicaLagHigh`：这种卡法下响不响**没有验**（临时实例没有接 exporter，exporter 的抓取会不会也跟着挂住也没有验）；按原理延迟会涨，但如果抓取挂住，这条也可能看不到。
- MySQL 自己没有“盘快满了”的规则：PVC 的用量指标在 `local-path` 上没有意义。

- `MySQLReplicaNotApplying`（warning，2026-11-30 为这种卡法加的）：同一组主从里一个实例在写行、另一个 5 分钟一行都没写。它不看复制线程的状态，只比两边 InnoDB 写的行数。**只有单元测试，没有在真实的卡住上触发过**；卡住的实例连 `SHOW GLOBAL STATUS` 也答不了的话它也看不到。

## 怎么人为触发它

不要在长期运行的实例上做：它们的盘是节点的根分区，写满就是 B6 的“节点磁盘压力”，会连带 Kafka、Redis、etcd（server）。验证的办法就是 T6 的那一套：用 chart 的 `storage.tmpfs.sizeLimit`、`mysqld.extra` 在 `mysql` 命名空间起一个限了盘的 `mysql-scratch`（`deploy/cluster/mysql/mysql-scratch.yaml`），一主一从分在两个节点上，不接业务服务，往单独建的表里循环插 1 MB 的行，约 149 行时两边写满。做完 `helm uninstall` 并删掉 Secret。动手前先登记到阶段计划，细节见[阶段 4 计划](../plan/phase-4-chaos.md)的 T6 一项。

## 历史

- 2026-11-30：在临时实例 `mysql-scratch` 上做了主库盘满、从库盘满、腾出空间后恢复三个子实验（做了两遍）。结论和处置就是上面写的。没有做的：盘满时重启（tmpfs 上数据会丢）、带业务负载、长期运行的实例上真的盘满、写 binlog 时才满、从库落后很多时先清主库的 binlog。
- 长期运行的实例上还没有发生过。
