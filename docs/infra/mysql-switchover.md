# MySQL 主从切换手册（集群）

适用于集群上一主一从的实例：`mysql-order-0`、`mysql-order-1`，以及 2026-12-02 加了从库的 `mysql-main`（ADR-0057；它上面没有 CDC，下面和 CDC 有关的几条对它不适用；第一节在它上面演练过一趟，只有探针流量，结果在 ADR-0057 最后一节；第二节 2026-12-02 在节点断电下做过一趟，带负载，见计划文件的 K8）。
设计背景：设计文档 [2b-middleware.md](../design/2b-middleware.md) 的 3.3 和第 10 节的发现 2，决定见 ADR-0027。

**状态**：第一节（计划内切换）2026-11-15 在 `mysql-order-1` 上演练过两趟，结果在设计文档 2b 第 10 节的发现 15；第二节（主库故障）2026-12-01 在 `mysql-order-1` 上带负载演练过一趟（阶段 4 的 T5，过程和数字在 [计划文件](../plan/phase-4-chaos.md) T5 的“4b 的结果”），演练中改了第 3、4 步；2026-12-02 节点断电时在 `mysql-order-0` 上又做了一趟（阶段 4 的 K5），第二节的“节点不在时”几条和第三节是那次补的。

## 先弄清楚三件事

切换是人工的，没有自动故障切换。每一步为什么是这个顺序，靠下面三个事实：

1. **“谁是主库”有两处，要人让它们一致。** 一处是实例自己的状态（可写、没配复制的是主库；配了复制、`super_read_only` 的是从库），一处是 values 里的 `primaryOrdinal`（决定 `<release>-primary`、`<release>-replica` 两个 Service 指向哪个 Pod）。`helm upgrade` 只改 Service，不碰实例；改实例的语句也不会动 Service。`scripts/cluster/middleware.sh mysql` 结尾的核对就是比这两处，不一致时打印 `ANOMALY` 并以非零退出。
2. **Service 只管新建的连接。** 已经建立的连接是连到某个 Pod 的地址上的，Service 改了指向它也不会断。服务的连接池最长会把一个连接留 30 分钟（`pkg/mysqlx` 的 `ConnMaxLifetime`）。所以“改 Service”不能当成“把写入挪走”的手段：必须先让旧主库拒绝写入，再改 Service。
3. **复制是异步的。** 主库答复“提交成功”时，这个事务不一定已经到了从库。计划内切换可以等从库追平，不丢数据；主库突然没了的时候，从库上没有的那些事务就丢了，除非旧主库的盘还能读出来。

就绪探针（`files/probe.sh`）也按状态判断：只读又没配复制的实例**不就绪**。计划内切换里旧主库设成只读之后，`-primary` Service 立刻没有端点，新的连接会失败而不是写到错的地方。整个流程里任何一步停下来，结果都是“写不进去”，不是“写到两个地方”。

下面用 `R` 表示实例名（如 `mysql-order-0`），`OLD` 是当前主库的序号，`NEW` 是要提升的从库的序号。命令都带着：

```sh
export KUBECONFIG=~/.kube/oppenheimer.yaml
R=mysql-order-0 OLD=0 NEW=1
# 在某个 Pod 里以 root 执行语句。密码在 Pod 的环境变量里，不出现在本机的命令行上。
q() { kubectl -n mysql exec -i "$R-$1" -c mysql -- bash -c '. /scripts/lib.sh; rsql 127.0.0.1 -N -B'; }
```

## 一、计划内切换（主库是好的）

用于腾空一个节点、演练。写入中断的时间是第 2 步到第 6 步。演练时把这几步连成脚本执行，中断约 5 秒，大部分花在第 6 步的 `helm upgrade` 上；手工一步步敲会更久，所以先把命令都准备好再开始第 2 步。

**1. 确认起点是干净的。**

```sh
scripts/cluster/middleware.sh mysql      # 结尾不能有 ANOMALY
echo "SHOW REPLICA STATUS" | kubectl -n mysql exec -i "$R-$NEW" -c mysql -- bash -c '. /scripts/lib.sh; rsql 127.0.0.1 --vertical' | grep -E 'Running|Seconds_Behind|Last_.*Error:'
```

两个线程都是 `Yes`，延迟接近 0。从库落后很多时先不要切：第 3 步要等它追平，等多久写入就停多久。

**2. 旧主库停止接受写入。** 这一步之后写入开始失败（错误 1290）。

```sh
echo "SET PERSIST super_read_only = ON" | q $OLD
```

- 用 `PERSIST` 而不是 `GLOBAL`：旧主库的 Pod 在流程中途重启的话，它起来仍然是只读的，不会变回一个可写的旧主库。
- 这条语句会等正在提交的事务结束再生效；之后已有连接上的写入也会被拒绝（这正是第 2 个事实要的）。有长事务时它会一直等，先查 `information_schema.innodb_trx`。

**3. 等从库追平，并确认。** 取旧主库的 `gtid_executed`，在从库上等它全部执行完：

```sh
G="$(echo "SELECT REPLACE(@@global.gtid_executed, '\n', '')" | q $OLD)"
echo "SELECT WAIT_FOR_EXECUTED_GTID_SET('$G', 60)" | q $NEW     # 返回 0 是追平了，1 是超时
```

返回 1 就停在这里查原因，不要往下做。要回退的话在旧主库上 `SET PERSIST super_read_only = OFF; SET PERSIST read_only = OFF;`，一切回到起点。

**4. 提升从库。** 去掉它的复制配置，把落盘方式设回每次提交都落盘，再放开写入：

```sh
q $NEW <<'SQL'
STOP REPLICA;
RESET REPLICA ALL;
SET PERSIST innodb_flush_log_at_trx_commit = 1;
SET PERSIST sync_binlog = 1;
SET PERSIST super_read_only = OFF;
SET PERSIST read_only = OFF;
SQL
```

- 落盘的两行必须在放开写入**之前**：订单库的从库平时不逐次刷盘（ADR-0032），带着那个设置当主库，答复过成功的事务在节点掉电时会丢。两个变量是动态的，立刻生效。
- 忘了这两行的话，第 6 步的核对会报 `ANOMALY: durability is 2/0, a primary here should have 1/1`，那时在新主库上执行 `/scripts/durability.sh apply` 补上。
- **半同步复制（ADR-0048，两个订单库开着）跟着角色走，这里不用手工设**：第 6 步的 `middleware.sh mysql` 会对每个 Pod 执行 `/scripts/semisync.sh apply`，把新主库设成等确认的一侧、旧主库设成确认的一侧并重启它的接收线程。第 4 步到第 6 步之间这个分片是异步复制，计划内切换里这几秒没有写入，无所谓。自增步长（ADR-0050）只跟序号走，切换不用动。

从这一刻起它按状态算是主库，但 `-primary` 还指着旧主库（没有端点），所以还没有流量。

**5. 旧主库改成新主库的从库。** 复制账号的密码取自旧主库 Pod 自己的环境变量：

```sh
kubectl -n mysql exec -i "$R-$OLD" -c mysql -- env NEW="$NEW" bash -c '
  . /scripts/lib.sh
  rsql 127.0.0.1 <<SQL
CHANGE REPLICATION SOURCE TO
  SOURCE_HOST = "$(peer_host "$NEW")", SOURCE_PORT = 3306,
  SOURCE_USER = "repl", SOURCE_PASSWORD = "$REPL_PASSWORD",
  SOURCE_AUTO_POSITION = 1, GET_SOURCE_PUBLIC_KEY = 1,
  SOURCE_CONNECT_RETRY = 10, SOURCE_RETRY_COUNT = 1000000;
START REPLICA;
SQL'
```

这一步放在改 Service 之前：改了之后 `-replica` 就指向旧主库，它得已经在复制，读从库的请求才不会落到一个停在旧状态的实例上（只读又没配复制的实例不就绪，那样 `-replica` 会没有端点）。

参数和 `files/init-replica.sh` 里新建从库时用的一样。`SOURCE_AUTO_POSITION = 1` 让它按自己的 `gtid_executed` 去要缺的事务：第 3 步确认过两边一致，所以这里什么都不用补。

**6. 改 Service 的指向。** 把 `deploy/cluster/mysql/$R.yaml` 里的 `primaryOrdinal` 改成 `NEW`，然后：

```sh
scripts/cluster/middleware.sh mysql
```

它做 `helm upgrade`（只有两个 Service 的 selector 变了，Pod 不重启；前提是这次没有夹带 chart 的其他改动），把每个实例的落盘方式按它现在的角色设一遍（旧主库成了从库，在这里被放松成 2/0），再核对。结尾应当是：新主库 `role=primary`，旧主库 `role=replica`、两个线程在跑，没有 `ANOMALY`。写入从这里恢复。

**7. 把留在旧主库上的连接赶走。** 服务原来连着旧主库的连接还在，在上面写会一直报 1290，直到连接池把它们换掉。在旧主库上断开业务账号的连接，连接池重连时经 Service 到新主库：

```sh
echo "SELECT CONCAT('KILL ', id, ';') FROM information_schema.processlist WHERE user = 'app'" | q $OLD | q $OLD
```

**带着业务服务验证过（2026-11-15，2c）。** 六个服务跑着、探针约 90 请求/秒，对 `mysql-order-1` 切过去再切回来，第 2 到 7 步连成脚本执行：

- 写入中断 12 到 14 秒（两趟），其中约 14 秒是第 6 步的 `middleware.sh mysql`（三个 release 都 `helm upgrade` 一遍再核对；只升级这一个 release 会更短）。
- 这段时间里**只有用户落在这个分片上的下单被拒绝**：`503 ORDER_LANDING_UNAVAILABLE`，70 和 76 个，是 order 的落库健康检查按设计做的（受理时就拒绝落不了库的订单，1d 的 6 节），不是超时也不是 500。查订单、查库存、另一个分片的下单一个都没有失败。
- 服务自己恢复，没有重启、没有人工干预：order 的日志里是 32 条 `kafka handler failed, retrying`（落库的消费者碰到 1290 后重试）和一次熔断器打开、关闭。第 7 步的 `KILL` 之后连接池经 Service 连到新主库。
- 切换前后两边的订单数一致（16998），已受理的订单没有丢。

**8. 提交 values 的改动。** 主从关系记在 git 里；不提交的话，下一次有人照着仓库部署，Service 会指回旧主库（那时它是只读的从库，写入全部失败，核对会报 `ANOMALY`）。

### 切换之后要知道的

- **CDC 的源是写死的 Pod（`<release>-1`），不跟着 `-replica` Service 走。** 所以计划内切换之后它读的还是同一个实例，只是这个实例从从库变成了主库：不存在“换源”，位点和行版本号都不受影响。2c 验证过：切到序号 1 之后 cdc 没有报错，新写的订单几十毫秒内进了商家索引，索引总行数等于两个订单库之和（34138）。代价是这段时间 cdc 在读主库的 binlog，多一个 dump 线程的负担；演练完切回去就恢复了。
- **真正的“CDC 换源”（让它去读另一个实例）2026-12-02 做过一次**（阶段 4 的 K5）。需要它的情形是 cdc 读的那个实例坏了、被重建了或要下线：改 `deploy/cluster/services/cdc.yaml` 里的地址再部署，它按 GTID 集合在新的实例上续读。那次是从重建的从库临时换到主库、追平后换回，对账的索引一项差异 0。做法在 [cdc 的 runbook](../runbooks/cdc.md)。
- **节点的分布变了。** 两个分片的主库原来分在两个 agent 上（一个 agent 挂了只丢一个分片的主库）；切过一个之后两个主库在同一个 agent 上。演练完切回去。

## 二、主库故障（主库的 Pod 或它所在的节点起不来）

**2026-12-01 演练过一趟**（带负载，人为让从库少收了约 2 秒、81 个事务）。提升加改 Service 一共 7 秒，写入约 20 秒后自己恢复，服务不用重启；难的不是切换，是第 4 步：丢掉的事务怎么办。

先判断要不要切。主库的 Pod 被删、进程崩溃，它自己十几秒就回来了，数据在本地卷上，**什么都不用做**；切换反而会丢数据。只有它短时间内回不来（节点坏了、卷坏了）才切。

**1. 确认旧主库真的不在了，并且在你处理完之前不会自己回来。** 这是最要紧的一步：旧主库的 `super_read_only` 是关的，它一回来就是一个可写的实例，而且就绪探针会让它通过。

- 节点失联：`kubectl cordon` 那个节点，Pod 回不来。节点回来时 kubelet 先把卡在 Terminating 的旧 Pod 收掉，StatefulSet 重建的 Pod 因为 cordon 停在 Pending，什么时候让它起来由你定。
- **节点不在和 Pod 被删不一样：连着旧主库的连接是挂住的，不是断开的。** 断电、拔线的节点不会回 RST，服务这边正在执行的语句要等到超时才报错；没有超时的（`COMMIT`）要等 TCP keepalive，约 150 秒。2026-12-02 的 K5 里一条卡住的 `COMMIT` 让另一个分片的落库也停了两分半（计划文件 K5 结果的②）。所以节点不在时，下面“写入约 20 秒后自己恢复”不一定成立，提升之后要看 `order.submit` 的消费组是不是在消费。
- 能连上旧主库的话走第一节，不走这里。

**2. 让从库把已经收到的事务应用完，再看它有多少。** 从库的 IO 线程已经断了，但它收到的事务不一定都应用了：收到的在中继日志里（`Retrieved_Gtid_Set`），应用了的才进 `gtid_executed`。这时提升会把“已经到了从库、只是还没应用”的事务也丢掉。等到前者被后者包含：

```sh
q $NEW <<'SQL'
SELECT GTID_SUBSET(RECEIVED_TRANSACTION_SET, @@global.gtid_executed) AS applied_all,
       (SELECT SERVICE_STATE FROM performance_schema.replication_applier_status) AS sql_thread
FROM performance_schema.replication_connection_status;
SELECT REPLACE(@@global.gtid_executed, '\n', '');
SQL
```

`applied_all` 是 1 才往下做；是 0 就等（SQL 线程要是 `ON` 的；它停了先看 `Last_SQL_Error`）。不要在这之前执行 `STOP REPLICA`。

记下这个 `gtid_executed`。主库上提交过、这里没有的事务，从这一刻起就是“可能丢了”的：服务收到过成功的答复，数据却不在新主库上。对订单库来说是“已受理并落库的订单不见了”，之后要靠对账（`recon`）和上游的重试找回来，这是异步复制的代价（要不丢就得半同步，见 ADR-0027 放弃了什么）。

**3. 提升从库**（同第一节第 4 步，包括把落盘方式设回 1、1 的那两行），**改 `primaryOrdinal`，只对这一个 release 部署**：

```sh
helm upgrade --install "$R" deploy/charts/mysql --namespace mysql -f "deploy/cluster/mysql/$R.yaml" --no-hooks --timeout 5m
kubectl -n mysql exec "$R-$NEW" -c mysql -- /scripts/status.sh show "$R-$NEW"     # role=primary，1/1
```

- **`--no-hooks`**：chart 有一个建库建账号的 post-upgrade hook，它要调度一个 Pod（内存 requests 128Mi）。一个工作节点不在时，剩下那个节点的内存 requests 在 99% 上下，这个 Pod 调度不上，helm 会一直等到超时。库和账号这时都已经在了，不需要它；事后的 `middleware.sh mysql` 会再跑一遍。

- **提升之后在新主库上执行 `/scripts/semisync.sh apply`**（`kubectl -n mysql exec "$R-$NEW" -c mysql -- /scripts/semisync.sh apply`）：被提升的实例上“等从库确认”那一侧是关的。它这时没有从库，第一次提交会等满 1 秒、退回异步，`MySQLSemiSyncFellBack` 会响到旧主库重建成从库为止，这是对的：这个分片此刻只有一份数据。
- **这里不要用 `middleware.sh mysql`**：它在 `helm upgrade` 之后等 `kubectl rollout status`，旧主库的 Pod 起不来时要等满 30 分钟才失败，后面的核对走不到。Service 在 `helm upgrade` 那一刻就改了，写入从这里恢复（演练时约 20 秒，连着旧 Pod 的连接已经断了，不用 `KILL`）。
- 先确认这次 `helm upgrade` 只改两个 Service（`helm template` 和 `helm get manifest` 比一下）。StatefulSet 是 `OrderedReady`：序号 0 不就绪期间，序号 1 的 Pod 没了**不会被重建**，而它这时是唯一的一份数据，不能让部署顺带重启它。
- 主库没了约 30 秒后从库也不就绪（IO 线程不是 ON），所以这个分片在提升之前读写都没有。

**4. 旧主库回来之前，决定它以什么身份回来。** 两种：

- 它的盘还在、能起来：起来之后**立刻**设只读（`SET PERSIST super_read_only = ON`），然后比较两边的 GTID：

  ```sql
  -- 在旧主库上执行，参数是第 2 步记下的新主库的 gtid_executed 加上它之后新写入的（直接取新主库当前的值）
  SELECT GTID_SUBTRACT(@@global.gtid_executed, '<新主库的 gtid_executed>');
  ```

  结果为空：旧主库没有多出来的事务，按第一节第 5 步把它接成从库。结果不为空：那些就是没复制出去的事务，往下看“多出来的事务”。

  “立刻”要靠一个循环守着（每半秒试一次，连上就设）：它能连上之后 10 秒内就绪探针就会放行。演练时 1 秒内设上了，它没有就绪过。
- 不要它的数据了（盘坏了，或者和新主库分叉了）：删掉它的 PVC（`data-$R-$OLD`）再删 Pod，init 容器看到空的数据目录会从新主库 CLONE 全量并配好复制。**删 PVC 是破坏性操作，先和主人确认**（PV 的回收策略是 `Delete`，删了盘上的数据就没了）；有分叉的事务时先按下面“多出来的事务”导出留证。演练时 7.5G 的库 CLONE 用了 30 秒，80 秒内作为从库就绪。

**多出来的事务**（演练时的做法和踩到的坑）：

1. **先导出留证。** 镜像里没有 `mysqlbinlog`，用本机的经 `port-forward` 远程读；事务在旧主库重启前的最后一个 binlog 文件里（`SHOW BINARY LOGS` 倒数第二个）：

   ```sh
   kubectl -n mysql port-forward "pod/$R-$OLD" 13306:3306 &
   export MYSQL_PWD="$(kubectl -n mysql exec "$R-$OLD" -c mysql -- printenv MYSQL_ROOT_PASSWORD)"
   mysqlbinlog --read-from-remote-server -h127.0.0.1 -P13306 -uroot --include-gtids='<多出来的>' \
     --verbose --base64-output=DECODE-ROWS binlog.0000NN > extra-decoded.sql     # 给人看的
   mysqlbinlog --read-from-remote-server -h127.0.0.1 -P13306 -uroot --include-gtids='<多出来的>' \
     binlog.0000NN | grep -v '^#' > extra-raw.sql                                # 能回放的
   ```

   不去掉注释的话文件有几十 MB（整个 binlog 每个事件一行注释），经 `kubectl exec` 的标准输入灌会超时，本机的客户端也要读十几分钟。
2. **逐行比两边现在的状态，不要直接回放。** 新主库没有停在原地：消费位点没提交的会被 Kafka 重投、在新主库上重做一遍；半截的订单会被超时扫描判成失败；待支付的到期会被关单。旧主库是只读的，从导出的内容里取出涉及的订单号，两边各查一次，比读 binlog 快。演练时 4 分钟后 43 张订单里：35 张新主库上没有（可以回放），5 张新主库已经自己处理了（跳过），3 张是“旧主库已支付、新主库待支付”。
3. **回放只回放不冲突的**：`--include-gtids` 加 `--exclude-gtids`，灌进新主库，**不加 `--force`**（加了会把一个事务应用一半）。回放带着原来的 GTID，之后用 `GTID_SUBTRACT` 确认新主库只缺有意排除的那些。
   - **回放不会替你发现所有冲突。** 报错停下的只有两种：插入时主键已经存在（1062）、要改要删的行不存在（1032）。**行在、只是别的列已经变了的 UPDATE 不报错，直接盖过去**：表有主键时回放只按主键找行，不核对前镜像里的其他列。演练里就发生了一次：一张订单在回放的间隙被新主库的超时扫描判成“失败”，紧接着回放的“创建中→待支付”把它盖回了待支付，版本号没有变；事后是从 cdc 的 `row updated without bumping version` 那条日志查出来的（2026-12-01，计划文件 T5 的“三项调查”）。
   - 所以第 2 步的比对是唯一的防线，而且它和回放之间不能隔太久：**文件先去掉注释，一次灌完**（演练里没去注释，70 个事务拖了几分钟才陆续进去，冲突就出在这几分钟里）；灌完把涉及的订单两边再比一遍；cdc 的日志里搜 `row updated without bumping version`。
4. **带自增主键的表回放不了。** 事务里往 outbox 插的行用的自增号，新主库提升之后已经发给了别的事件，必然 1062。订单表用发号器的号，不撞。演练里“已支付”的事务（改订单、插 `payment_results`、插 outbox）就卡在这里，3 张订单到期后被超时关单，对账和 `load verify` 报了出来（支付成功、预占已确认、订单已关单），要按后镜像手工修。**这类事务要赶在支付超时（15 分钟）之前处理。**
5. **半同步开着、而且出事时没有退回异步（`MySQLSemiSyncFellBack` 没有在响）的话，多出来的事务可以直接放弃**：它们是主库写进了 binlog、还在等从库确认时被杀的，客户端没有收到过成功。不用分辨、不用回放，旧主库直接重建。出事时已经退回异步，或者说不清的，照上面四条做。（ADR-0048；这一条是推出来的。2026-12-02 的 K5 是半同步下第一次真的断电：570 请求/秒下旧主库回来后多出来的事务是 **0 个**，所以没有东西要放弃，也没有重建，按第一节第 5 步直接接成了从库。同一天的 K8 在 `mysql-main` 上走了“有多出来的、直接放弃”这条路：旧主库多出来 5 个事务，都是断电前 0.3 秒内写进 binlog 的；逐行比对发现新主库在提升后十几秒里已经靠消息重投把它们全部重做了，没有回放，旧主库删 PVC 重建。放弃之前仍然值得导出来、两边比一遍：这一步证明的是“确实没有东西丢”。）
6. **只要跳过了任何一个事务，旧主库就不能直接接成从库**（那几行两边不一样，接上之后会在它上面报 1062），要重建，见下一条。一个冲突都没有、全部回放了，才可以按第一节第 5 步直接接上。

从“旧主库回来”到“设成只读”之间有一个窗口：`-replica` Service 这时指向它，读从库的请求会读到旧数据。第 1 步的 cordon 就是为了让这个时刻由人来定。

**5. 核对**：两个 Pod 都就绪之后 `scripts/cluster/middleware.sh mysql` 没有 `ANOMALY`，提交 values（或者按第一节切回去，values 不变）。没有回放的事务会在 `gtid_executed` 里留下空洞，无害。

## 三、从库所在的节点非正常关机之后

**2026-12-02 演练过一趟**（阶段 4 的 K5：`k3s-agent-1` 强制断电 15 分钟，上面是订单库 1 的从库）。从删 PVC 到新从库就绪约 2 分钟；第 4 步的 cdc 真的续不上了，用的是临时换源。背景和理由在 ADR-0032。

**先后顺序：节点回来之前先 `kubectl cordon` 它，删 PVC 在 uncordon 之前做。** 节点一回来、Pod 一调度上去，从库就带着断电前的盘启动并续上复制，`-replica` Service 和 cdc 立刻开始读它。cordon 着的时候 StatefulSet 重建的 Pod 是 Pending、卷没有挂载，这时删 PVC 和 Pod，uncordon 之后它起来就是空盘。演练时是这样做的。

订单库的从库提交时不逐次刷盘（`innodb_flush_log_at_trx_commit=2`、`sync_binlog=0`）。从库所在的节点掉电、内核崩溃、虚拟机被强制关闭之后，它的数据和它自己的 binlog 可能互相对不上，其中一种情况不报错：复制照常在跑，数据却少了几个事务。**所以不看复制的状态，一律重建。** mysqld 被杀、被 OOMKill、Pod 被删除、节点正常重启（先 drain）不需要：数据在页缓存里，没有丢。

1. 确认主库是好的：`scripts/cluster/middleware.sh mysql`，主库 `role=primary`。主库也不在的话先处理主库（第二节），**不要删从库的数据**：它可能是仅有的一份。
2. 重建从库。删掉它的 PVC 再删 Pod，init 容器看到空的数据目录会从主库 CLONE 全量、配好复制和落盘方式。**删 PVC 是破坏性操作，先和主人确认**：

   ```sh
   kubectl -n mysql delete pvc "data-$R-$REPLICA" --wait=false
   kubectl -n mysql delete pod "$R-$REPLICA"
   kubectl -n mysql rollout status "statefulset/$R" --timeout=30m
   ```

3. 核对：`scripts/cluster/middleware.sh mysql` 没有 `ANOMALY`，从库 `flush_log_at_trx_commit/sync_binlog=2/0`、两个线程在跑。
4. 看 CDC。它的位点是 GTID 集合，从库重建后按集合续读。只有一种情况续不上：重建时 CDC 落后，它缺的事务已经不在新从库的 binlog 里（新从库的 `gtid_purged` 是 CLONE 那一刻的全部事务）。**节点断电时这是必然的**：cdc 的位点停在断电那一刻，从库是之后才 CLONE 的。那时这条管道报 `binlog after checkpoint ... has been purged`。不用重做全量：缺的那一段在主库的 binlog 里，照 [cdc 的 runbook](../runbooks/cdc.md) 里“临时换源”做（把这条管道的源临时指向主库，追平后改回来；演练时两次部署各约 10 秒）。主库的 binlog 里也没有了才用 `-reset-checkpoint` 重做全量。
5. 这个从库在出事之后、重建之前做出来的备份不可信，在 NAS 上删掉或者记下来不要用。

## 出了岔子怎么看

| 现象 | 多半是 |
|---|---|
| 核对报 `WRITABLE but not the primary` | 旧主库回来了、还可写。先设只读，再按第二节第 4 步处理 |
| 核对报 `neither primary nor replicating` | 切换做了一半：设了只读、还没配复制，或者提升了一半。对照第一节看停在哪一步 |
| 核对报 `replicating from ... expected ...` | 改了 values 但没改复制源，或者反过来 |
| 核对报 `durability is ..., a primary here should have 1/1` | 提升时漏了设回落盘方式。在那个 Pod 里执行 `/scripts/durability.sh apply` |
| 核对报 `auto_increment_increment/offset is ...` | 自增步长没有按序号错开（ADR-0050）。在那个 Pod 里执行 `/scripts/autoinc.sh apply`；只对之后新建的连接生效 |
| 核对报 `semi-sync settings are ...` | 半同步的开关和角色不符（ADR-0048）。在那个 Pod 里执行 `/scripts/semisync.sh apply` |
| 核对里有 `NOTE: semi-sync is enabled ... is OFF` | 主库：从库没有在确认，已经退回异步（从库停了、接收线程断了），从库回来自己恢复。从库：打开之后接收线程没有重启过，执行 `/scripts/semisync.sh apply` |
| 核对报 `durability is 1/1, a replica here should have 2/0` | 从库是手工接上的，没有经过 `middleware.sh mysql`。重跑它，或者在那个 Pod 里执行 `/scripts/durability.sh apply` |
| `-primary` 没有端点 | 它指向的实例不就绪：只读又没复制，或者 Pod 不在 |
| 建库建账号的 hook 失败，日志里是 `more than one writable instance` | 有两个可写的实例。hook 拒绝往任何一个里写，这是有意的 |
