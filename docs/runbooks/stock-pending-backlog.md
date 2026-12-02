# 库存增量积压

覆盖的告警：`InventoryStockPendingBacklog`（warning）

规则：[business.yaml](../../deploy/cluster/monitoring/rules/business.yaml) 的 `business.inventory` 组。背景：[ADR-0018](../adr/0018-async-stock-deduction.md)（预占只记增量，库存账由后台任务合并）、阶段 4 的记录 `chaos/scenarios/NOTES.md`“B5 第三步”。

## 这条告警在说什么

预占、确认、释放都不直接改库存账（`sku_stock`），只往 `stock_pending` 插一行增量；inventory 的应用任务每 20 毫秒取一批（最多 1000 行），在一个事务里合并进 `sku_stock` 并删掉这些行。`inventory_stock_pending_backlog` 是 `stock_pending` 现在的行数，应用任务每 5 秒左右数一次。

规则：`max(inventory_stock_pending_backlog) > 10000`，持续 5 分钟。取最大值是因为每个副本各自数的是同一张表。

一万的来由：570 请求/秒的稳态压测 5 小时里这个数一直在 1000 以下，故障恢复后追赶时见过 3800；应用任务完全停住时（2026-11-28）每分钟涨约 4000，3 分钟过一万。

这条告警看不到的：数行数是一次全表扫描，时限 1 秒，数不出来时指标不上报（设计 1d 的 8.17）。库不通时看 `MySQLDown`；积压到数不动之前，这条早就响过了。

## 影响

- 下单、预占照常，没有 5xx。用户暂时看不到。
- 库存账的数是旧的：直接读 `sku_stock` 的东西（报表、手工查询）看到的不对。查库存的接口会把未应用的增量合计进去，结果是对的，但积压越多越慢。
- 库存的常驻核对（[recon-stock.md](recon-stock.md)）把未应用的增量算在内，不会因为积压报不一致。
- 不处理的话表一直长大，数行数的查询超时后指标消失，查库存越来越慢。当天看；在涨就马上看。

## 先看什么

1. 多少、还在不在涨：

   ```
   scripts/cluster/monitoring.sh promql 'max(inventory_stock_pending_backlog{k8s_namespace_name="oppenheimer"})'
   scripts/cluster/monitoring.sh promql 'deriv(max(inventory_stock_pending_backlog{k8s_namespace_name="oppenheimer"})[10m:])'
   ```
2. 应用任务是在报错还是只是慢。inventory 的日志：`{service_name="inventory"} | json | level=~"WARN|ERROR"`。反复出现 `worker round failed ... apply pending: ... context deadline exceeded` 是拿不到锁或者库慢；没有错误而积压在涨是进来的比应用的快。
3. `mysql-main` 上有没有人挡着（等锁的是谁、被谁挡住、那个事务开了多久）：

   ```
   echo "SELECT waiting_pid, LEFT(waiting_query,80) q, blocking_pid, blocking_trx_age, LEFT(blocking_query,60) bq FROM sys.innodb_lock_waits; SELECT trx_mysql_thread_id, trx_started, trx_rows_locked, trx_rows_modified FROM information_schema.innodb_trx ORDER BY trx_started LIMIT 5;" | \
     KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n mysql exec -i mysql-main-0 -c mysql -- bash -c '. /scripts/lib.sh; rsql 127.0.0.1 -t'
   ```
4. 是不是过载：下单的速率、落库的速率（[order-backlog.md](order-backlog.md)），`mysql-main` 的 CPU 和盘。
5. 有没有卡住的 SKU（应用某一行会让库存变负，那一批反复失败）：`InventoryOversellDetected` 在不在响（[inventory-anomaly.md](inventory-anomaly.md)）。

## 常见的原因和各自的处理

- **`sku_stock` 的行被别的事务锁着（阶段 4 试出来过）。** 手工查数据开了事务没提交、批处理卡住。应用任务的 `UPDATE sku_stock` 等锁，客户端 5 秒放弃，库里的线程要等满 `innodb_lock_wait_timeout`（50 秒）。第 3 步里能看到挡住它的会话；确认它不是业务连接之后 `KILL`，积压几分钟内自己追上。
- **压测打过拐点。** 2026-11-19 到 23 日的几轮容量压测里到过几万到十几万。停压之后自己追上；长期这样说明应用任务的吞吐不够（每批 1000 行、单线程）。
- **inventory 的应用任务没在跑**（推断，没有遇到过）：两个副本都起不来时指标也没有了，看 `ServiceMetricsMissing`。
- **`mysql-main` 慢**（盘、CPU、连接数满）：别的表上的语句也慢，看 [mysql-down.md](mysql-down.md)、[mysql-connections.md](mysql-connections.md)。

## 怎么确认恢复了

- 积压回到几百以下：第 1 步的第一条查询。
- 库存的常驻核对没有不一致（[recon-stock.md](recon-stock.md)）；积压期间出过别的事的，跑一次对账，差异为 0（[recon.md](recon.md)）。

## 怎么人为触发它

阶段 4 的场景 `s022`（`make chaos-inject SCENARIO=s022`，要有稳态压测在跑）。故障注入动手前要先登记到阶段计划，并且要主人同意。

## 历史

- 2026-11-28：`s022` 带负载做了 9 分钟，积压到 3.5 万，当时没有这条告警，事后补的。补完之后还没有真的响过。
