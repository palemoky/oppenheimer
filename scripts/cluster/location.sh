#!/usr/bin/env bash
# 阶段 10 压测用的两件事：往集群的 location_db 灌数据，和跑完之后核对派单的不变量。
#
#   location.sh seed [location-seed 的参数...]   灌门店、配送范围、骑手，并写出 k6 的数据文件，然后重启 location
#   location.sh check                            只读：派单各状态的行数，占用和派单对不对得上（三条不变量）
#   location.sh counts                           只读：location_db 各表的行数
#
# seed：
#   - 从操作端 kubectl port-forward 到 mysql-main 的主库，在本机用 go run 跑 services/location/cmd/location-seed。
#     在本机跑而不是在集群里起 Pod，是因为要同时拿到 -k6-out 的数据文件：骑手号、门店号、坐标是生成器按种子算的，
#     库里的和 k6 读的必须是同一次生成的。DSN 经环境变量传，密码不出现在命令行上。
#   - 默认参数：-merchants 3 -k6-out tmp/k6data/rider-cluster.json -k6-stores 5000，规模用 location-seed 的默认值
#     （10 万家门店、5 万名骑手）。后面跟的参数原样追加，可以覆盖（比如 -stores 2000 -riders 2000）。
#   - location-seed 覆盖同号的行，不删多出来的：换成更小的规模之前要自己清表。
#   - 灌完重启 location：城市的列表只在启动时读，新出现的城市不重启的话骑手的接口答 404 CITY_NOT_FOUND
#     （2026-12-20 上线冒烟时遇到）。配送范围是增量拉的，不靠重启。
#   - 会编译并运行 Go 程序：k6 在跑的时候不要用（AGENTS.md）。
#
# check：
#   三条不变量和 services/location/internal/dispatch/store.go 的 Violations 是同样的查询（设计文档 10b 的 5.8），
#   放在一个可重复读的只读事务里，用同一个快照：
#     1. 骑手被占着，但他指向的派单不是“进行中、而且是派给他的”
#     2. 派单进行中，但它的骑手没有被它占着
#     3. 不在进行中的派单（PENDING、FAILED）却记着骑手
#   有违反时逐条打印（每类最多 20 条）并退出 1。压测还在跑的时候也可以查：占用和派单的状态是在同一个事务里改的。
#
# SQL 在 mysql-main 的主库 Pod 里用 root 执行（密码取自容器自己的环境变量），同 seed.sh 的做法。
# 在 macOS 自带的 bash 3.2 上运行。
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
# shellcheck source=scripts/cluster/cluster.env
source "$HERE/cluster.env"
export KUBECONFIG="$KUBECONFIG_OUT"
# shellcheck source=scripts/cluster/e2e-lib.sh
source "$HERE/e2e-lib.sh"

NS="${APP_NAMESPACE:-oppenheimer}"
DB=location_db
SECRET_NAME="oppenheimer-mysql"
SECRET_KEY="main-app-password"
LOCAL_PORT="${LOCATION_SEED_PORT:-13316}"
K6_OUT_DEFAULT="$ROOT/tmp/k6data/rider-cluster.json"

usage() {
  sed -n '2,6p' "${BASH_SOURCE[0]}" >&2
  exit 2
}

sql() { # 从标准输入读 SQL；其余参数传给 mysql
  local pod
  pod="$(e2e_mysql_pod mysql-main primary)"
  e2e_root_sql "$pod" "$@" 2>&1 | grep -v 'Using a password on the command line' || true
}

cmd_counts() {
  printf '%s\n' "SELECT 'stores' AS tbl, COUNT(*) AS n FROM $DB.stores
UNION ALL SELECT 'delivery_zones', COUNT(*) FROM $DB.delivery_zones
UNION ALL SELECT 'riders', COUNT(*) FROM $DB.riders
UNION ALL SELECT 'riders occupied', COUNT(*) FROM $DB.riders WHERE current_order_id IS NOT NULL
UNION ALL SELECT 'dispatches', COUNT(*) FROM $DB.dispatches
UNION ALL SELECT 'dispatch_attempts', COUNT(*) FROM $DB.dispatch_attempts
UNION ALL SELECT 'outbox unpublished', COUNT(*) FROM $DB.outbox WHERE published_at IS NULL;" | sql -t
}

cmd_check() {
  local out bad
  echo "==> dispatches by status (1 PENDING, 2 OFFERED, 3 ACCEPTED, 4 DELIVERED, 5 FAILED)"
  printf '%s\n' "SELECT status, COUNT(*) AS n FROM $DB.dispatches GROUP BY status ORDER BY status;" | sql -t
  echo "==> invariants (one consistent snapshot)"
  out="$(printf '%s\n' "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ;
START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY;
SELECT 'V1', COUNT(*) FROM $DB.riders r
  LEFT JOIN $DB.dispatches d ON d.order_id = r.current_order_id AND d.rider_id = r.id AND d.status IN (2, 3)
  WHERE r.current_order_id IS NOT NULL AND d.order_id IS NULL;
SELECT 'V2', COUNT(*) FROM $DB.dispatches d
  LEFT JOIN $DB.riders r ON r.id = d.rider_id AND r.current_order_id = d.order_id
  WHERE d.status IN (2, 3) AND r.id IS NULL;
SELECT 'V3', COUNT(*) FROM $DB.dispatches WHERE status IN (1, 5) AND rider_id IS NOT NULL;
SELECT 'D1', r.id, r.current_order_id FROM $DB.riders r
  LEFT JOIN $DB.dispatches d ON d.order_id = r.current_order_id AND d.rider_id = r.id AND d.status IN (2, 3)
  WHERE r.current_order_id IS NOT NULL AND d.order_id IS NULL LIMIT 20;
SELECT 'D2', d.order_id, d.rider_id FROM $DB.dispatches d
  LEFT JOIN $DB.riders r ON r.id = d.rider_id AND r.current_order_id = d.order_id
  WHERE d.status IN (2, 3) AND r.id IS NULL LIMIT 20;
SELECT 'D3', order_id, rider_id FROM $DB.dispatches WHERE status IN (1, 5) AND rider_id IS NOT NULL LIMIT 20;
COMMIT;" | sql -N)"
  # 三行计数必须都在：少了说明查询没跑成，不能当成“没有违反”。
  if [[ "$(printf '%s\n' "$out" | grep -c '^V[123][[:space:]]')" -ne 3 ]]; then
    echo "could not run the invariant queries:" >&2
    printf '%s\n' "$out" >&2
    exit 2
  fi
  printf '%s\n' "$out" | awk -F'\t' '
    $1=="V1"{printf "  riders occupied by an order that is not in progress with them: %s\n", $2}
    $1=="V2"{printf "  dispatches in progress whose rider is not occupied by them:   %s\n", $2}
    $1=="V3"{printf "  dispatches not in progress that still name a rider:           %s\n", $2}
    $1=="D1"{printf "    rider %s is occupied by order %s, which is not in progress with him\n", $2, $3}
    $1=="D2"{printf "    order %s is in progress with rider %s, who is not occupied by it\n", $2, $3}
    $1=="D3"{printf "    order %s is not in progress but still names rider %s\n", $2, $3}'
  bad="$(printf '%s\n' "$out" | awk -F'\t' '$1 ~ /^V[123]$/ {s += $2} END {print s + 0}')"
  if [[ "$bad" -ne 0 ]]; then
    echo "invariants: VIOLATED ($bad)"
    exit 1
  fi
  echo "invariants: hold"
}

cmd_seed() {
  local pass pf_pid i rc=0
  command -v go >/dev/null 2>&1 || { echo "need go" >&2; exit 1; }
  pass="$(kubectl -n "$NS" get secret "$SECRET_NAME" -o "jsonpath={.data.$SECRET_KEY}" | base64 -d)"
  [[ -n "$pass" ]] || { echo "could not read $SECRET_KEY from secret $NS/$SECRET_NAME" >&2; exit 1; }
  mkdir -p "$(dirname "$K6_OUT_DEFAULT")"

  echo "==> port-forward mysql-main-primary -> 127.0.0.1:$LOCAL_PORT"
  kubectl -n "$E2E_MYSQL_NS" port-forward svc/mysql-main-primary "$LOCAL_PORT:3306" >/dev/null 2>&1 &
  pf_pid=$!
  # shellcheck disable=SC2064 # 有意现在展开：退出时杀的就是这一个 port-forward
  trap "kill $pf_pid 2>/dev/null || true" EXIT
  for i in 1 2 3 4 5 6 7 8 9 10; do
    if nc -z 127.0.0.1 "$LOCAL_PORT" 2>/dev/null; then break; fi
    if [[ $i -eq 10 ]]; then
      echo "port-forward did not come up" >&2
      exit 1
    fi
    sleep 1
  done

  echo "==> location-seed (defaults: -merchants 3 -k6-out $K6_OUT_DEFAULT -k6-stores 5000) $*"
  (cd "$ROOT/services/location" &&
    MYSQL_DSN="app:$pass@tcp(127.0.0.1:$LOCAL_PORT)/$DB" \
      go run ./cmd/location-seed -merchants 3 -k6-out "$K6_OUT_DEFAULT" -k6-stores 5000 "$@") || rc=$?
  kill "$pf_pid" 2>/dev/null || true
  trap - EXIT
  if [[ $rc -ne 0 ]]; then
    echo "location-seed failed (exit $rc); location was not restarted" >&2
    exit "$rc"
  fi

  echo "==> restart location (the city list is read only at startup)"
  kubectl -n "$NS" rollout restart deploy/location >/dev/null
  kubectl -n "$NS" rollout status deploy/location --timeout=5m
  cmd_counts
}

cmd="${1:-}"
[[ -n "$cmd" ]] || usage
shift
case "$cmd" in
seed) cmd_seed "$@" ;;
check) cmd_check ;;
counts) cmd_counts ;;
*) usage ;;
esac
