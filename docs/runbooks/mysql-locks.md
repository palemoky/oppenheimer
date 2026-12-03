# MySQL 的锁：死锁、锁等待、长事务挡住别人

覆盖的告警：没有。不挂在告警上，从现象进来；相关的告警见下面“这条告警在说什么”。

## 这条告警在说什么

这份是从现象进来的。常见的说法和报错原文：

- “死锁了”：`ERROR 1213 (40001): Deadlock found when trying to get lock; try restarting transaction`。InnoDB 检测到环，回滚其中一个事务（受害者）。
- “锁等待超时”“更新卡住”“一直转圈”：`ERROR 1205 (HY000): Lock wait timeout exceeded; try restarting transaction`。等行锁超过 `innodb_lock_wait_timeout` 就报，默认 50 秒；默认只回滚当前这条语句，**事务还开着、已经拿的锁还在**。
- “有个事务一直没提交”“长事务”：会话 `Sleep` 很久但还在事务里，挡着别人更新同一行，也会让 undo 和 purge 堆起来。
- 调用方看到的多半是 `context deadline exceeded`、下单变慢或失败；服务日志里 `transaction deadlocked, retrying`（库存）。

可能同时响的现有告警：

- 连接数涨：等锁的请求占着连接，[mysql-connections.md](mysql-connections.md)（`MySQLConnectionsHigh`）。
- 落库慢、积压：[order-backlog.md](order-backlog.md)、[stock-pending-backlog.md](stock-pending-backlog.md)、[consumer-blocked.md](consumer-blocked.md)。
- 复制落后：大事务或长事务让从库回放慢，[mysql-replication.md](mysql-replication.md)。
- SLO 的延迟和可用性告警（`slo-order-create-latency.md` 等）。
- 服务里协程堆在 `database/sql` 上：[go-runtime.md](go-runtime.md)。

大盘 `deploy/cluster/monitoring/dashboards/middleware.json` 里有“每秒发生行锁等待的次数，以及此刻正在等锁的事务数”这一块，持续非 0 说明有热点行或长事务。

## 影响

- 死锁：受害者的事务整个回滚，应用会重试（见下面“应用怎么处理”）；偶发是正常的，重试用完还报错才是问题。
- 锁等待超时：这个请求失败；持有锁的事务不结束，后面排队的都会陆续超时，连接被占满。
- 数据风险：没有。回滚的事务没有提交，应用侧靠幂等键和状态前置条件重做。以对账差异为 0 收尾（[recon.md](recon.md)）。

## 先看什么

MySQL 是 9.7。实例在 `mysql` 命名空间：`mysql-order-0-0`、`mysql-order-0-1`、`mysql-order-1-0`、`mysql-order-1-1`、`mysql-main-0`（`deploy/cluster/mysql/`）。写入走主库，哪个是主库看 [mysql-replication.md](mysql-replication.md)；下面的 SQL 在出事的那个实例上跑，实例名换成它。

1. 谁在等谁（9.7 里 `sys.innodb_lock_waits` 可用）：

   ```sh
   echo "SELECT wait_age, locked_table, locked_index, locked_type, waiting_pid, waiting_query, blocking_pid, blocking_query FROM sys.innodb_lock_waits\G" | \
     KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n mysql exec -i mysql-order-0-0 -c mysql -- bash -c '. /scripts/lib.sh; rsql 127.0.0.1'
   ```

2. 活着的事务，按开始时间排，找最老的（长事务）：

   ```sh
   echo "SELECT trx_mysql_thread_id AS pid, trx_state, trx_started, TIMESTAMPDIFF(SECOND, trx_started, NOW()) AS age_s, trx_rows_locked, trx_rows_modified, trx_query FROM information_schema.innodb_trx ORDER BY trx_started LIMIT 10;" | \
     KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n mysql exec -i mysql-order-0-0 -c mysql -- bash -c '. /scripts/lib.sh; rsql 127.0.0.1 -B'
   ```

   `trx_state` 是 `LOCK WAIT` 的在等；`RUNNING` 但 `trx_query` 为空、年龄很大的，是开了事务不提交的会话（多半是应用卡在事务中间，或者人开了没关）。
3. 谁拿着哪些锁（行级、哪个索引、什么模式，间隙锁和插入意向锁在 `lock_mode` 里看得出）：

   ```sh
   echo "SELECT object_name, index_name, lock_type, lock_mode, lock_status, lock_data, thread_id FROM performance_schema.data_locks ORDER BY thread_id LIMIT 50;" | \
     KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n mysql exec -i mysql-order-0-0 -c mysql -- bash -c '. /scripts/lib.sh; rsql 127.0.0.1 -B'
   ```

   `performance_schema.data_lock_waits` 是等待关系（谁等谁）。`thread_id` 要和 `performance_schema.threads` 对 `PROCESSLIST_ID` 才得到第 1 步里的 pid。
4. 最近一次死锁的现场（两个事务各自的语句、持有和等待的锁、选了谁回滚）：

   ```sh
   echo "SHOW ENGINE INNODB STATUS\G" | KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n mysql exec -i mysql-order-0-0 -c mysql -- bash -c '. /scripts/lib.sh; rsql 127.0.0.1' | sed -n '/LATEST DETECTED DEADLOCK/,/TRANSACTIONS/p'
   ```

   这里只留最近一次。chart 里没有设 `innodb_print_all_deadlocks`（`deploy/charts/mysql/templates/configmap.yaml`），按 MySQL 的默认是关的（通用做法，没有在实例上核对：`SELECT @@innodb_print_all_deadlocks, @@innodb_lock_wait_timeout`），所以错过了的死锁在错误日志里没有记录。要追查反复出现的死锁，可以临时 `SET GLOBAL innodb_print_all_deadlocks = ON`（运行中改，不持久；改之前问主人，改完记得关）。
5. 死锁的次数（累计）：`SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME = 'lock_deadlocks';`，两次取值相减看速率。

## 常见的原因和各自的处理

先说应用怎么处理，免得把正常的当成故障（核对过代码）：

- **死锁（1213）有重试。** `pkg/mysqlx` 的 `IsDeadlock`，`order` 的 `txRetry`（最多 3 次，10 毫秒起、200 毫秒封顶，`services/order/internal/service/service.go`）、`inventory` 的 `defaultTxRetry`（最多 5 次，2 到 50 毫秒，带满抖动；重试时日志是 `transaction deadlocked, retrying`）、order 的支付事件（在死锁之外还重试主键冲突）。所以偶发死锁用户看不到。
- **锁等待超时（1205）基本没有重试。** 只有归档删除（`services/order/internal/store/bundle.go` 的 `DeleteArchived`）把 1205 也当可重试，别的路径把它当普通错误：往上报成 Internal，请求失败，消费者那边按“普通错误”无限重试、让分区停住（AGENTS.md，ADR-0021）。所以 1205 比 1213 更值得认真对待。

原因：

1. **两个事务以相反顺序锁同样的行。** 死锁的经典。库存的多 SKU 预留靠“按固定顺序加锁”避免（`services/inventory/internal/service/service_test.go` 里有相反顺序的测试）；有新的多行更新路径时要按同一个顺序。处理：改代码的加锁顺序，不要靠加大重试次数。
2. **间隙锁加插入意向锁。** 可重复读下“先查后插”的幂等记录：重复请求在记录消失后继承同一个间隙锁，又都要插入，互相冲突，InnoDB 判成死锁（`inventory` 的 `defaultTxRetry` 注释里写了这个，用带抖动的退避错开）。第 3 步里 `lock_mode` 带 `GAP` 或 `INSERT_INTENTION` 就是它。读已提交的事务（归档删除、库存的 pending 事务）不加间隙锁。
3. **热点行。** 同一个 SKU 的库存行、同一个订单行被很多请求更新：不是死锁，是排队，等锁的数量持续非 0。处理要从业务上拆（分段、合并更新），不是调超时。
4. **长事务不提交。** 第 2 步里最老的事务年龄几十秒以上且 `RUNNING`。找到它的来源（第 1 步的 `blocking_pid` 对应的 `information_schema.processlist` 的 `HOST`），是应用就看那个服务是不是卡在事务中间（[go-runtime.md](go-runtime.md)）。止血：`KILL <pid>;`（回滚它，先和主人说一声：回滚的是别人的事务；对账、迁移之类的工具在跑时不要杀）。
5. **DDL、备份、迁移、灌数和在线业务抢同一张表**（推断，没有遇到过）：看 `information_schema.processlist` 里有没有 `Waiting for table metadata lock`，那是元数据锁，不是行锁，上面的 `sys.innodb_lock_waits` 看不到，要看 `performance_schema.metadata_locks`。
6. **从库上的大事务回放**不是锁等待，见 [mysql-replication.md](mysql-replication.md)。

## 怎么确认恢复了

- 等锁的事务没有了：第 1 步的查询返回空，`SELECT COUNT(*) FROM information_schema.innodb_trx WHERE trx_state = 'LOCK WAIT'` 为 0；最老的事务年龄回到几秒内。
- 服务日志不再有锁错误：`KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer logs deploy/<服务> --since=15m | rg -i 'deadlock|1213|1205|lock wait'` 没有输出（偶发的 `transaction deadlocked, retrying` 可以有）。
- 连接数回落：[mysql-connections.md](mysql-connections.md)。
- 跑一次对账，差异为 0：`KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer create job --from=cronjob/recon-hourly recon-manual-$(date +%H%M)`。

## 怎么人为触发它

还没有专门的办法。通用的做法（没有在这个系统上试过）：在测试库里开两个会话，一个 `BEGIN; UPDATE t SET ... WHERE id=1;` 不提交，另一个更新同一行，等 `innodb_lock_wait_timeout` 就得到 1205；两个会话各锁一行再互相更新对方那行，得到 1213。`pkg/mysqlx/mysqlx_test.go` 里的 `TestIsDeadlock` 有现成的并发死锁写法。不要在订单库、`mysql-main` 上做。

## 历史

（还没有按这份处理过）
