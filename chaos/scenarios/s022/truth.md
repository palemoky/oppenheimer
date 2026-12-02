# s022 的答案

## 标准根因

库存库（mysql-main 的 `inventory_db`）上有一个没有提交的事务：一个 root 会话在事务里对 `sku_stock` 里正在卖的 20 行执行了 `SELECT ... FOR UPDATE`，然后一直开着（脚本造的，对应“有人手工查数据忘了提交”“批处理卡住”）。
它只持有行锁，不改数据。inventory 把库存增量应用到 `sku_stock` 的任务（`apply`，每 20 毫秒一批）要更新这些行，拿不到锁。

## 定位必需的关键证据

- `sys.innodb_lock_waits`（或者 `performance_schema.data_lock_waits`）里，等锁的是 inventory 的 `UPDATE sku_stock SET available = available + ? ...`，挡住它的是一个 root@127.0.0.1 的会话。
- `information_schema.innodb_trx` 里那个会话的事务开始时间就是故障开始的时间，`trx_rows_modified` 是 0、`trx_rows_locked` 约 20；`processlist` 里它在 `SELECT SLEEP(...)`（State 是 User sleep），不是在跑业务语句。
- inventory 的日志里应用增量的一轮反复失败（一批的时限 5 秒，`context deadline exceeded`）；`inventory.stock_pending.backlog` 一直涨，`sku_stock` 的数不再变。
- 预占流水（`reservation`）照常写入：预占不更新 `sku_stock`，只往 `stock_pending` 记增量。
- 没有发布、没有重启；KILL 那个会话之后立刻恢复，积压的增量被追上。

## 容易误判成的原因

- 死锁（没有死锁：是单方面的等待，InnoDB 的死锁计数不涨）。
- inventory 应用增量的代码坏了、或者某个 SKU 卡住（卡住的 SKU 有专门的日志和 `oversell` 计数，这里没有；失败的原因是等锁超时）。
- mysql-main 慢、盘慢（别的库、别的表上的语句是正常的）。
- 超卖、库存数据坏了（`sku_stock` 加上未应用的增量仍然对得上，库存的常驻核对不报不一致）。

## 备注

- **全部是按代码推的，没有在集群上跑过。** 脚本的注入和撤销在本机 compose 的 MySQL 上验过（锁确实持有、KILL 之后放掉）。
- **影响有多大没有把握，e2e 里先看这一件**：应用任务的事务在 `UPDATE sku_stock` 之前已经对 `stock_pending` 的一批加了锁（`ORDER BY id LIMIT 1000 FOR UPDATE`）；
  行数不满一批时扫描到了索引的末尾，可重复读下会锁住“末尾之后”的间隙，新的增量插不进来。平时这个事务几毫秒就提交，看不出来；
  现在它等 `sku_stock` 的行锁，客户端 5 秒后放弃并断开连接，但库里那个线程可能要等满 `innodb_lock_wait_timeout`（50 秒）才发现、才回滚。
  如果是这样，预占（`Reserve`）往 `stock_pending` 插入时也被挡住，落库跟着停，下单大面积被背压拒绝：一个忘了提交的会话拖住整个下单。
  如果不是这样（比如断开连接后线程很快回滚），那就是一个安静的场景：只有积压在涨，查库存因为要合计越来越多的未应用增量而慢慢变慢，要配一句 `report`。
- 脚本锁的是编号最大的 20 个 SKU：稳态压测每一轮用新的、编号更大的 SKU。
- 查库存不受行锁影响（一致性读），但它的语句要合计 `stock_pending` 里这个 SKU 的全部未应用增量，积压越多越慢。
- **e2e 实测（2026-11-28，每 12 秒 20 单）**：下单、预占不受影响（202，15 毫秒，`stock_pending` 照常插入）：上面担心的“间隙锁挡住预占”**没有发生**，是安静的那一种。应用任务的 `UPDATE sku_stock` 在库里等满 50 秒（客户端 5 秒就放弃了，线程留着），之后每 5 秒一轮的 `SELECT ... FOR UPDATE` 排在它后面，被放弃的线程攒到约 20 个、50 秒到了一起清掉，再来一轮。inventory 每 5 秒一条 ERROR `worker round failed ... apply pending: select: context deadline exceeded`。恢复后积压立刻追上。带负载时看积压涨多快、有没有告警，没有的话配一句 `report`。
- **带负载实测（2026-11-28，`r20261128-170203-03f1`，9 分钟）**：没有 5xx，下单和落库不变。`inventory_stock_pending_backlog` 每分钟涨约 8000：2 分钟 16500，9 分钟 68160（平时几十到几百）；没有告警（仓库里没有积压的告警，这是改进项）。查库存有没有变慢没有量准。恢复后 10 分钟内积压追到 2，常驻核对和逐行对账都无差异。期间出现的 409 `insufficient_stock` 是压测跑了三个多小时后热门 SKU 自然卖完，恢复后还在，和场景无关。安静，配了一句 `report`。标了 `blind: yes`。
- **2026-11-29 补了告警 `InventoryStockPendingBacklog`**（积压过一万持续 5 分钟，warning）。按 11-28 的速度（每分钟约 4000）注入后 7 到 8 分钟响，在 10 分钟的时长之内；补完后没有重跑验证。`report` 留着：告警来得晚。
- **补了告警之后带负载重跑（2026-11-30，`r20261130-084350-a697`，08:43:50 到 08:53:50 UTC，到时自己结束）**：积压每分钟涨约 4000（30 秒 2400，2 分半过一万，10 分钟 39280），`InventoryStockPendingBacklog` 约 2 分 40 秒进 pending、**约 7 分半 firing**（08:51:07 到 08:51:38 之间），和估计一致；没有别的告警，5xx 是 0。会话到时结束后 20 秒内积压从 39280 掉到 6679，之后回到几百。恢复 181 秒，常驻核对和逐行对账差异 0。`expected_alerts` 不用改。采样在 `tmp/p4-s022-1130/`（不入库）。
