#!/usr/bin/env bash
# 端到端测试：在独立的一组库（e2e_*）上启动全部服务，对网关跑 test/e2e 的测试。
# 需要先 make up 和 make build。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MYSQL_ROOT_PASSWORD="${MYSQL_ROOT_PASSWORD:-oppenheimer}"
MYSQL_PORT="${MYSQL_PORT:-3306}"
COMPOSE=(docker compose -f "$ROOT/deploy/compose/docker-compose.yml")

MYSQL_ORDER_0_PORT="${MYSQL_ORDER_0_PORT:-3311}"
MYSQL_ORDER_1_PORT="${MYSQL_ORDER_1_PORT:-3321}"
MYSQL_ORDER_0_REPLICA_PORT="${MYSQL_ORDER_0_REPLICA_PORT:-3312}"
MYSQL_ORDER_1_REPLICA_PORT="${MYSQL_ORDER_1_REPLICA_PORT:-3322}"

# 在指定实例上执行 SQL。参数：compose 服务名、宿主机端口、SQL、可选的额外 mysql 参数。
# CI 里用 runner 自带的 mysql 客户端连宿主机端口（compose 起的容器映射在 127.0.0.1），
# 本机则用 docker compose exec，不要求本机装 mysql 客户端。
run_sql() {
  local svc="$1" port="$2" stmt="$3"
  shift 3
  if [ -n "${CI:-}" ]; then
    mysql -h127.0.0.1 -P"$port" -uroot -p"$MYSQL_ROOT_PASSWORD" "$@" -e "$stmt" 2>/dev/null
  else
    "${COMPOSE[@]}" exec -T "$svc" mysql -uroot -p"$MYSQL_ROOT_PASSWORD" "$@" -e "$stmt" 2>/dev/null
  fi
}

# 每次从干净的库开始，结果不受上一次运行影响。
# inventory、payment 在单实例 mysql 上；order 的两个分片库建在各自的主库上，DDL 会复制到从库，
# 不能在从库上建（从库是只读的，也会造成 GTID 分叉）。
run_sql mysql "$MYSQL_PORT" "
  DROP DATABASE IF EXISTS e2e_inventory_db; CREATE DATABASE e2e_inventory_db;
  DROP DATABASE IF EXISTS e2e_payment_db; CREATE DATABASE e2e_payment_db;
  DROP DATABASE IF EXISTS e2e_merchant_index_db_0; CREATE DATABASE e2e_merchant_index_db_0;
  DROP DATABASE IF EXISTS e2e_merchant_index_db_1; CREATE DATABASE e2e_merchant_index_db_1;
  DROP DATABASE IF EXISTS e2e_order_archive_db; CREATE DATABASE e2e_order_archive_db;
  DROP DATABASE IF EXISTS e2e_location_db; CREATE DATABASE e2e_location_db;
  DROP DATABASE IF EXISTS e2e_coupon_db; CREATE DATABASE e2e_coupon_db;
  DROP DATABASE IF EXISTS e2e_coupon_db_0; CREATE DATABASE e2e_coupon_db_0;
  DROP DATABASE IF EXISTS e2e_coupon_db_1; CREATE DATABASE e2e_coupon_db_1;
  DROP DATABASE IF EXISTS e2e_risk_db; CREATE DATABASE e2e_risk_db;"
# CDC 的账号只有 order_db_N 的 SELECT 权限（复制脚本给的），e2e 的库要另外授权。授权也在主库上做，靠复制到从库。
for i in 0 1; do
  port_var="MYSQL_ORDER_${i}_PORT"
  run_sql "mysql-order-$i" "${!port_var}" "DROP DATABASE IF EXISTS e2e_order_db_$i; CREATE DATABASE e2e_order_db_$i;
    GRANT SELECT ON e2e_order_db_$i.* TO 'cdc'@'%';"
done

# 等库复制到从库，否则服务启动时连从库会报库不存在。有上限，超时就失败。
for i in 0 1; do
  port_var="MYSQL_ORDER_${i}_REPLICA_PORT"
  for _ in $(seq 1 60); do
    n="$(run_sql "mysql-order-$i-replica" "${!port_var}" \
      "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='e2e_order_db_$i'" -N -B || echo 0)"
    [ "$n" = 1 ] && break
    sleep 1
  done
  if [ "$n" != 1 ]; then
    echo "e2e_order_db_$i did not replicate to mysql-order-$i-replica within 60s" >&2
    exit 1
  fi
done

export DB_PREFIX=e2e_

# 读从库的模式默认用 gtid（覆盖最完整），标记时限缩到 1s，让主从延迟的用例不用等默认的 3s。
export ORDER_READ_MODE="${ORDER_READ_MODE:-gtid}"
export ORDER_READ_PIN_TTL="${ORDER_READ_PIN_TTL:-1s}"

# 主从延迟的用例会在从库上 STOP REPLICA SQL_THREAD。用例自己用 t.Cleanup 恢复，
# 但进程被杀、测试 panic 时 Cleanup 可能没机会跑，这里无条件再拉起一次：
# 已在运行时 START REPLICA 只产生警告；失败也不能盖掉测试本身的退出码。
restart_replicas() {
  local i port_var
  for i in 0 1; do
    port_var="MYSQL_ORDER_${i}_REPLICA_PORT"
    run_sql "mysql-order-$i-replica" "${!port_var}" "START REPLICA" || true
  done
}
trap restart_replicas EXIT

# 每次运行用不同的 topic 和消费者组前缀。数据库每次都重建，上一次运行留在 topic 里的消息
# 对不上新的数据，不能让这次的消费者读到。顺手删掉以前运行留下的 topic，失败不影响测试。
"${COMPOSE[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 \
  --delete --topic 'e2e-.*' >/dev/null 2>&1 || true
export KAFKA_PREFIX="e2e-$(date +%s)."
export REDIS_PREFIX="e2e-$(date +%s):"
export LOG_DIR="$ROOT/tmp/e2e-logs"
# 缩短各时限，让超时关单这类场景能在几秒内测完。
export PAYMENT_TIMEOUT=3s
# sweeper 故意设得比测试的等待时间长：超时关单必须由延迟消息触发才能在时限内完成，
# 这样端到端测试覆盖的是延迟关单这条路径，而不是兜底的扫表。
export SWEEP_INTERVAL=1m
export GATE_RECONCILE_INTERVAL=1s
export LOG_LEVEL=warn

# gateway 的限流（ADR-0019）保持开启，ratelimit_test.go 要验证它。
# 按 IP 的限额关掉：所有用例都从 127.0.0.1 来，默认每秒 200 会把并发用例几乎全部限住。
# 按用户加接口的限额保持默认值：用例里每个用户号的请求量都在默认限额之内（轮询间隔 50ms，不超过 getOrder 的 20/s；
# getStock 和商家列表的辅助函数每次用新的用户号，不共用一个桶），用到同一个用户号高频下单的地方在用例里已经按 createOrder 的 5/10 调整。
# 限流的 Redis 地址和前缀由 run-local.sh 按缓存实例和 REDIS_PREFIX 填，这里不重复设置。
# 清掉调用者环境里可能残留的覆盖，保证跑的就是这里说的配置。
export RATE_LIMIT=on
export RATE_LIMIT_IP=off
unset RATE_LIMIT_USER RATE_LIMIT_ROUTE
# 问一次限流 Redis 的时限从默认的 20ms 放宽到 500ms。ratelimit_test.go 断言的是 Redis 里那个桶的精确限额；
# 时限一到 Fallback 就退回进程内的桶（满的，再放行一个桶容量），受理数会超过断言的上限。
# CI 上出现过：30 个并发请求里一次回复超时，受理了 14 个（上限 12）。退回的行为由 pkg/ratelimit 和 gateway 的单元测试覆盖。
export RATE_LIMIT_REDIS_TIMEOUT=500ms

export E2E_GATEWAY_URL=http://127.0.0.1:8080
export E2E_INVENTORY_DSN="root:${MYSQL_ROOT_PASSWORD}@tcp(127.0.0.1:${MYSQL_PORT})/e2e_inventory_db"
export E2E_PAYMENT_TIMEOUT=3s
# 商家索引的用例：直接读两个索引库和 order 的两个主库上的 e2e 库，核对索引和订单表一致。
export E2E_MERCHANT_INDEX_DSNS="root:${MYSQL_ROOT_PASSWORD}@tcp(127.0.0.1:${MYSQL_PORT})/e2e_merchant_index_db_0,root:${MYSQL_ROOT_PASSWORD}@tcp(127.0.0.1:${MYSQL_PORT})/e2e_merchant_index_db_1"
export E2E_ORDER_DSNS="root:${MYSQL_ROOT_PASSWORD}@tcp(127.0.0.1:${MYSQL_ORDER_0_PORT})/e2e_order_db_0,root:${MYSQL_ROOT_PASSWORD}@tcp(127.0.0.1:${MYSQL_ORDER_1_PORT})/e2e_order_db_1"
# 主从延迟用例：两个分片库的主库和从库（下标即分片号），以及读模式和标记时限。
# 主库用来读 gtid_executed，从库用来停复制和等追上；不带库名，只用管理语句。
export E2E_ORDER_PRIMARY_DSNS="root:${MYSQL_ROOT_PASSWORD}@tcp(127.0.0.1:${MYSQL_ORDER_0_PORT})/,root:${MYSQL_ROOT_PASSWORD}@tcp(127.0.0.1:${MYSQL_ORDER_1_PORT})/"
export E2E_ORDER_REPLICA_DSNS="root:${MYSQL_ROOT_PASSWORD}@tcp(127.0.0.1:${MYSQL_ORDER_0_REPLICA_PORT})/,root:${MYSQL_ROOT_PASSWORD}@tcp(127.0.0.1:${MYSQL_ORDER_1_REPLICA_PORT})/"
export E2E_ORDER_READ_MODE="$ORDER_READ_MODE"
export E2E_ORDER_READ_PIN_TTL="$ORDER_READ_PIN_TTL"

# 归档用例（ADR-0016）：冷库 DSN 和 archiver 可执行文件（make build 产出）。订单主库的 DSN 复用 E2E_ORDER_DSNS。
export E2E_ARCHIVE_DSN="root:${MYSQL_ROOT_PASSWORD}@tcp(127.0.0.1:${MYSQL_PORT})/e2e_order_archive_db"
export E2E_ARCHIVER_BIN="$ROOT/bin/archiver"

# 优惠券用例（test/e2e/coupon_test.go）：用 coupon 可执行文件的 template、batch 子命令在券的库里建模板和批次。
export E2E_COUPON_DSN="root:${MYSQL_ROOT_PASSWORD}@tcp(127.0.0.1:${MYSQL_PORT})/e2e_coupon_db"
export E2E_COUPON_SHARD_DSNS="${E2E_COUPON_DSN}_0,${E2E_COUPON_DSN}_1"
export E2E_COUPON_BIN="$ROOT/bin/coupon"

# 风控用例（test/e2e/risk_test.go）：用 risk 可执行文件的 rules、list 子命令发布规则集、加减名单。
# 规则集的指针 200ms 看一次（默认 1s），用例发布之后不用等太久就能看到效果。
export E2E_RISK_DSN="root:${MYSQL_ROOT_PASSWORD}@tcp(127.0.0.1:${MYSQL_PORT})/e2e_risk_db"
export E2E_RISK_BIN="$ROOT/bin/risk"
export RULE_REFRESH_INTERVAL=200ms
# 在 risk 启动之前发布基线规则集，它启动时就装上，gateway 一接流量就有规则可用：没有规则集时风控答降级，
# 领券按预案拒绝（503），券的用例会失败。基线只保留按黑名单拒绝的规则，按次数、按设备和 IP 数人头的规则都是 shadow：
# 别的用例从一个 IP、少数几个用户号大量下单和领券，按默认阈值拦的话它们会被风控拒掉。
# 风控用例各自发布需要的规则集，结束时再发布一次基线（新版本，内容相同）。
MYSQL_DSN="$E2E_RISK_DSN" "$E2E_RISK_BIN" rules publish -file "$ROOT/test/e2e/testdata/risk_baseline.json" -note "e2e baseline" >/dev/null

# 链路导出到测试进程里的接收端（test/e2e/otlp_test.go），不连本机的 otel-lgtm（ADR-0023）。
# obs.sh 在调用方已设 OTEL_EXPORTER_OTLP_ENDPOINT 且 OBS 不是 off 时原样使用它，不检查容器，
# 所以这里设成接收端的地址并保持 OBS 默认；不能设 OBS=off（那会 unset 这个变量）。
# 服务先于测试进程启动，这段时间接收端还没监听：导出器连不上只丢那一批，之后自动重连。
# OTEL_BSP_SCHEDULE_DELAY 是批处理的发送间隔（毫秒），调小让 span 尽快到达，断言不用等久。
E2E_OTLP_PORT="${E2E_OTLP_PORT:-14317}"
export OTEL_EXPORTER_OTLP_ENDPOINT="http://127.0.0.1:${E2E_OTLP_PORT}"
export OTEL_BSP_SCHEDULE_DELAY=200
unset OBS
export E2E_OTLP_ENDPOINT="$OTEL_EXPORTER_OTLP_ENDPOINT"

# 配送用例（test/e2e/delivery_test.go）的门店、配送范围和骑手：在 location 启动之前灌好，
# 它启动时全量装进内存，不用等 5 秒一次的增量刷新。灌数据的命令顺带建表。
MYSQL_DSN="root:${MYSQL_ROOT_PASSWORD}@tcp(127.0.0.1:${MYSQL_PORT})/e2e_location_db" "$ROOT/bin/location-e2e-seed"

cd "$ROOT/test/e2e"
"$ROOT/scripts/run-local.sh" -- go test -race -count=1 -v ./... "$@"
