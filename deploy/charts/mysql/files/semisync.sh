#!/bin/bash
# 给 middleware.sh 经 kubectl exec 调用：把这个实例的半同步复制设置成它当前的角色应有的样子（lib.sh 的 semisync_want）。
#
#   semisync.sh apply
#
# values 的 semiSync.enabled 关着（没有 SEMI_SYNC=true）时什么都不做：插件没加载，变量不存在。
# 决定和取舍见 ADR-0048。
#
# 和 durability.sh 一样是运行时的 SET PERSIST、跟着角色走，不是启动参数：角色会在不重启的情况下变。
# 插件（semisync_source.so、semisync_replica.so）是启动参数，两个都在每个实例上加载，见 configmap.yaml。
# unknown 角色（初始化或切换做了一半）不动：这时说不清它该当主还是当从。
#
# 从库还有一步：文档说运行时把 rpl_semi_sync_replica_enabled 打开之后，要重启接收线程（IO 线程）才生效。
# 判断的依据是实际状态：接收线程在跑、而 Rpl_semi_sync_replica_status 是 OFF，就重启接收线程。
# 重启接收线程不影响回放线程；它会短暂断开再用 GTID 自动定位接着拉。
#
# 可以重复执行；已经是想要的值时不动。
set -euo pipefail
# shellcheck source=lib.sh
. /scripts/lib.sh

case "${1:-}" in
apply)
  if ! semisync_enabled; then
    echo "semisync: disabled in values (nothing done)"
    exit 0
  fi
  role="$(instance_role 127.0.0.1)"
  want="$(semisync_want "$role")"
  if [ -z "$want" ]; then
    echo "semisync: role=$role (left alone)"
    exit 0
  fi
  if ! have="$(semisync_have 127.0.0.1 "$role" 2>/dev/null)"; then
    echo "semisync: rpl_semi_sync_* variables do not exist; are the plugins loaded (server.cnf plugin-load-add)? restart the pod after enabling semiSync" >&2
    exit 1
  fi
  read -r w_src w_rep w_timeout w_point w_count <<<"$want"
  if [ "$have" = "$want" ]; then
    changed=unchanged
  else
    # 两个开关彼此独立，一条语句里谁先谁后无所谓。timeout 等三个只有主库用得上，从库不设，它被提升时再跟着角色设（apply 会设）。
    sql="SET PERSIST rpl_semi_sync_source_enabled = $w_src; SET PERSIST rpl_semi_sync_replica_enabled = $w_rep;"
    if [ "$role" = primary ]; then
      sql="$sql SET PERSIST rpl_semi_sync_source_timeout = $w_timeout; SET PERSIST rpl_semi_sync_source_wait_point = '$w_point'; SET PERSIST rpl_semi_sync_source_wait_for_replica_count = $w_count;"
    fi
    rsql 127.0.0.1 -e "$sql"
    changed="was ${have// /,}"
  fi
  restarted=""
  if [ "$role" = replica ]; then
    io="$(rsql 127.0.0.1 -N -B -e "SELECT COUNT(*) FROM performance_schema.replication_connection_status WHERE SERVICE_STATE <> 'OFF'")"
    st="$(global_status 127.0.0.1 Rpl_semi_sync_replica_status)"
    if [ "$io" != 0 ] && [ "$st" = OFF ]; then
      rsql 127.0.0.1 -e "STOP REPLICA IO_THREAD; START REPLICA IO_THREAD;"
      restarted=", receiver thread restarted"
    fi
  fi
  echo "semisync: role=$role want=${want// /,} ($changed$restarted)"
  ;;
*)
  echo "usage: $0 apply" >&2
  exit 2
  ;;
esac
