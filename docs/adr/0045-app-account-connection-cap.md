# ADR-0045：应用账号的连接数设上限，给监控和人留出余量

- 状态：已采纳（2026-11-30 主人定的；上限当天用 SQL 设到了三个实例上，chart 的 `helm upgrade` 还没有做，见“上线”；“顶满时告警看得见”还没有验，见“还没有验的”）
- 日期：2026-11-30

## 背景

阶段 4 的 `s023`、`s028`（2026-11-28，记录在 `chaos/scenarios/NOTES.md`）里，MySQL 的连接数两次顶到 `max_connections`：

- `MySQLConnectionsHigh`（连接数超过上限的 80% 持续 5 分钟）没有响。连接数 30 秒内从一成多涨到上限，exporter 自己也连不进去，`threads_connected` 的序列直接断掉；响的是 `MySQLDown`，值班的人看到的是“数据库挂了”，实际上它活着。
- `s028` 里 root 也连不进去（MySQL 只给有 `CONNECTION_ADMIN` 的账号多留一个名额，被占了就没有了），自动撤销和手工撤销都失败，最后是把三个对账的 Pod 缩到 0 腾出连接才进去的。

两件事是同一个原因：**应用、监控、人用的是同一个池子（`max_connections`），应用把它用光时，用来发现问题和处理问题的连接也没有了。** 光改告警规则补不上：指标在最需要它的时候断了。

## 决定

**每个实例上应用账号 `app` 的 `MAX_USER_CONNECTIONS = max_connections − 20`**（订单库 180，`mysql-main` 380）。

- 一个实例上所有服务共用 `app` 这一个账号（order、inventory、payment、orderindex、对账的几个任务），所以这个数是“所有应用连接加起来”的上限。应用把连接顶满时撞到的是它，剩下的 20 个留给 exporter（它自己限了 3 个）、复制、CDC（2 个）、备份、建账号的 Job 和进去排查的人。
- 在 chart 里是一个值 `mysqld.reservedConnections`（默认 20，0 表示不限），建账号的 hook Job 算出上限、执行 `ALTER USER 'app'@'%' WITH MAX_USER_CONNECTIONS n`。账号的属性在主库上改、靠复制到从库，从库的 `max_connections` 和主库一样，同一个数在两边都对。
- 撞到上限时应用拿到的错误从 1040（`Too many connections`）变成 1226（`User 'app' has exceeded the 'max_user_connections' resource`）。**这里最初写的是 1203，错了，见下面的“更正”。**两个都是握手阶段的拒绝，`database/sql` 把它当成这一次取连接失败返回给调用方，不会留下坏连接。查过全部 Go 代码：按错误号区分这两个的只有 order 的 `hotRead`（`services/order/internal/service/shardread.go` 的 `isServerRefusal`），它两个都认（**但不认 1226，见“更正”**）；别的地方都是把错误原样往上返回、由各自的时限和熔断器处理，行为和撞 1040 时一样。所以不用改代码（**这个结论也错了**）。

为什么是 20：

- 平时用不到应用上限的一半（订单库上 order 的池 40 × 滚动时最多 3 个副本 = 120；`mysql-main` 上各池加起来约 270），少 20 个对应用没有影响。
- 应用顶满时连接数停在上限的 90%（订单库）到 95%（`mysql-main`），在 `MySQLConnectionsHigh` 的 80% 线以上：exporter 还连得上，5 分钟后这条告警就响，`MySQLDown` 不再误响。

## 放弃了什么

- **每个服务一个账号、各设各的上限。** 隔离更细：一个服务泄漏连接不会挤掉别的服务。没选：要给每个实例上的每个服务建账号、发密码（Secret 和 DSN 都要改，五个服务滚动），而现在要解决的是“应用整体把监控和人挤出去”。等真的遇到服务之间互相挤再做，那时这个 ADR 的上限照样留着当总闸。
- **只调大 `max_connections`。** 推迟了撞上的时间，撞上时还是全满。每个连接还要占内存（`mysql-main` 上量到约 1.4 MiB 一个）。
- **全局变量 `max_user_connections`。** 它对所有没有单独设上限的账号生效，root、repl 也在内，等于把留出来的余量又限住了。
- **exporter 走管理端口（`admin_address`）。** MySQL 的管理端口不占 `max_connections`，是给“连满了也要进得去”准备的，但要 `SERVICE_CONNECTION_ADMIN` 权限、多开一个端口、改 exporter 和探针的地址，而且只解决了监控、没有解决“应用该在哪里被挡住”。人进不去的问题可以以后单独用它补。

## 代价

- 多一个要一起改的数：调 `maxConnections` 时应用的上限跟着变（是算出来的，不用手改），但各服务的连接池预算要按“上限 − 20”算，不是按 `max_connections`（`deploy/cluster/services/order.yaml` 里原来留的是 40，比 20 宽，不用动）。
- `s028`（把 `max_connections` 调到现有连接数以下）这一类不受它保护：那时全局的上限比账号的上限低，先撞到的还是 1040。
- 本机的 compose 里应用用的是 root，没有这个上限；本机撞到的仍然是 1040。

## 更正（2026-11-30，重跑 `s023` 试出来的）

账号自己的上限（`ALTER USER ... WITH MAX_USER_CONNECTIONS n`）答的是 **1226**（`ER_USER_LIMIT_REACHED`），不是 1203。1203（`ER_TOO_MANY_USER_CONNECTIONS`）是全局变量 `max_user_connections` 的上限答的，两个名字像、不是一回事。写这篇 ADR 时没有在库上真的撞一次，凭文档里的名字对上的。

后果：order 的 `isServerRefusal` 不认 1226，订单库 1 上的查询（`GetOrder`、`ListUserOrders`）没有降级成 503 `ORDER_SHARD_UNAVAILABLE`，而是 `INTERNAL`；gateway 的边车按连续 5xx 把 order 的端点摘除，订单库 0 的用户也跟着失败（库 0 的受理从每秒约 18 掉到 2 到 13，`ProbeFailing` 响了）。也就是这篇 ADR 上线后、修之前，ADR-0043 的保护在“应用连接顶满”这个情形下失效了，比不设上限时（1040，认得）还差。

修：`isServerRefusal` 加上 1226，有单元测试（`TestIsServerRefusal`）。**修了之后重跑验过**（`r20261130-051936-2725`，05:19:36 到 05:29:36 UTC，order 在 `d41d053-p4`）：库 1 上的查询是 503 `ORDER_SHARD_UNAVAILABLE`，order 的日志里没有 `INTERNAL`，order 没有被摘除，`MeshEndpointEjected`、`ProbeFailing` 都没有响；库 0 的受理和落库每秒 17 到 19，和注入前一样。连接数、`MySQLDown`、`MySQLConnectionsHigh`（337 秒）和上一次一样。

## 上线

- **2026-11-30 01:19 UTC：用和 chart 里一样的语句直接在三个主库上执行了**（`kubectl exec` 进去用 root），订单库 180、`mysql-main` 380，两台从库靠复制拿到了同样的值，复制正常。不重启，已有的连接不受影响（当时 `app` 的连接是 6、5、15 个）。
- **2026-11-30 03:08 到 03:10 UTC 做了 `helm upgrade`**（主人同意后，`middleware.sh mysql`）：五个 Pod 都重启，主从追平，hook Job 成功（成功后 Job 被删，日志没有看到），上限还是 180、380。下面这一条是升级之前的情况，留作记录。
- **（升级之前）`helm upgrade` 没有做。** 建账号的脚本在 ConfigMap 里，Pod 模板上有它的校验和，脚本一改 `helm upgrade` 就会把这个 release 的 Pod 全部滚动一遍（五个实例，`mysql-main` 没有从库，重启期间 inventory、payment 约半分钟不可用）。所以集群上的 release 现在和仓库差这一处：**下一次对任何一个 MySQL release 做 `helm upgrade`（包括 `middleware.sh mysql`）都会重启它的 Pod**，要挑时间、先问主人。升级之后 hook Job 会再设一遍同样的值。

## 验证（2026-11-30，带负载重跑 `s023`，`r20261130-034248-9f62`，03:42:48 到 03:52:48 UTC）

- 订单库 1 主库的连接数 30 秒内到 184（`app` 的 180 加别的 4 个），之后一直停在那里；`Connection_errors_max_connections` 是 0。
- `mysql_up` 一直是 1，`MySQLDown` 没有响；`MySQLConnectionsHigh` 注入后 325 秒响（规则的 `for` 是 5 分钟）。这篇 ADR 要补的洞补上了。
- 应用撞到的是 1226 不是 1203，带出了上面“更正”里的问题。
- 故障期间用 root 进去查 `processlist` 的那条命令报了字符集转换的错（3854），没有拿到按账号的连接数；连得上是确认了的。

## 还没有验的（下面两条是重跑之前写的，第一条已经验了，见上）

- **顶满时 `MySQLConnectionsHigh` 响、`MySQLDown` 不响、exporter 和 root 还连得上。** 要一次故障注入（重跑 `s023`：被放弃的语句把订单库 1 的应用连接顶满），会响 critical，要主人同意。期望：应用的日志里是 1203，`mysql_up` 一直是 1，连接数停在 180 上下。
- hook Job 里的这一段脚本没有在集群上跑过（跑的是同一条语句，不是脚本）；渲染结果看过（订单库 180、`mysql-main` 380、设成 0 时是 0、比 `maxConnections` 大时渲染失败）。
