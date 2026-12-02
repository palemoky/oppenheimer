#!/usr/bin/env bash
# mysql-main 的主库上把 max_connections 调小（SET GLOBAL，不是 PERSIST）：已有的连接不受影响，新建连接超过上限就被拒绝（1040）。
# 原来的值记在运行目录里，恢复时改回去；另起一个后台任务到时自己改回去。Pod 重启也会回到配置文件里的值。
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../../../.." && pwd)"
# shellcheck source=scripts/cluster/chaos-lib.sh
source "$ROOT/scripts/cluster/chaos-lib.sh"
cx_init 1800
LIMIT="${CX_MAX_CONNECTIONS:-30}"

case "${1:-}" in
inject)
  pod="$(e2e_mysql_pod mysql-main primary)"
  cx_remember pod "$pod"
  orig="$(echo 'SELECT @@GLOBAL.max_connections' | e2e_root_sql "$pod" -N -B)"
  [[ "$orig" =~ ^[0-9]+$ ]] || cx_die "cannot read max_connections (got '$orig')"
  cx_remember orig "$orig"
  # 一个会话从头占到尾：先连上，再用这个连接把上限调小，到时（或者看到停止文件）用同一个连接改回去。
  # 不能“调小之后另起一个连接去改回来”：现有的连接数高于新的上限时谁也连不进来，root 也不行
  # （超级用户只多一个保留的名额）。2026-11-28 第一次在集群上试时就这样把自己锁在了外面，自动撤销和手工撤销都失败。
  # 每 5 秒发一条 DO 1：让连接不闲置，也让日志里看得出它还活着。
  cx_bg "$E2E_MYSQL_NS" "$pod" mysql hold "ORIG=$orig" "LIMIT=$LIMIT" <<EOS
$CX_MYSQL_PRE
{
  echo "SET GLOBAL max_connections = \$LIMIT;"
  while [ ! -e "\$STOP" ] && [ "\$(date +%s)" -lt "\$END" ]; do echo "DO 1;"; sleep 5; done
  echo "SET GLOBAL max_connections = \$ORIG;"
} | M -n
EOS
  cx_bg_check "$E2E_MYSQL_NS" "$pod" mysql hold
  now="$(echo 'SELECT @@GLOBAL.max_connections' | e2e_root_sql "$pod" -N -B 2>/dev/null || true)"
  echo "max_connections: $orig -> ${now:-unknown (cannot connect any more: the limit is below the current connections)}"
  ;;
recover)
  pod="$(cx_recall pod)"
  [[ -n "$pod" ]] || pod="$(e2e_mysql_pod mysql-main primary)"
  orig="$(cx_recall orig)"
  # 没有记录（注入在读到原值之前就失败了）时什么都没有改过，不动。
  if [[ "$orig" =~ ^[0-9]+$ ]]; then
    # 让占着连接的那个会话自己改回去（它每 5 秒看一次停止文件），等到读得出原来的值为止。
    cx_stop "$E2E_MYSQL_NS" "$pod" mysql
    ok=0
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      sleep 3
      now="$(echo 'SELECT @@GLOBAL.max_connections' | e2e_root_sql "$pod" -N -B 2>/dev/null || true)"
      if [[ "$now" == "$orig" ]]; then
        ok=1
        break
      fi
      # 那个会话已经不在了（被 KILL、Pod 里的任务没了）而上限还没回去：直接改。连得上才改得了。
      echo "SET GLOBAL max_connections = $orig" | e2e_root_sql "$pod" 2>/dev/null || true
    done
    if [[ "$ok" != 1 ]]; then
      echo "max_connections is not back to $orig (last read: '${now:-cannot connect}'); see chaos/scenarios/NOTES.md for the manual way out" >&2
      exit 1
    fi
  fi
  cx_clean "$E2E_MYSQL_NS" "$pod" mysql 6
  ;;
*)
  echo "usage: run.sh inject|recover" >&2
  exit 2
  ;;
esac
