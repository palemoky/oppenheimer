#!/bin/bash
# 给 middleware.sh 经 kubectl exec 调用，看这个实例自己的状态。只读，不改任何东西。
#
#   status.sh show [<主库的 Pod 名>]
#     打印摘要：主库给 gtid_executed，从库给复制源和复制线程的状态。
#     给了主库的 Pod 名（-primary Service 指向的那个）时，再和它核对，不一致的打一行 ANOMALY：
#       - 自己就是它，却不是“可写、没配复制”
#       - 自己不是它，却可写又没配复制（比如切换后回来的旧主库：Service 不指向它，但直接连还能写）
#       - 自己不是它，复制源却不是它
#       - 落盘方式和角色应有的不一样（主库不是 1/1 是最要紧的一种；修：durability.sh apply）
#       - 自增步长和序号应有的不一样（修：autoinc.sh apply）
#       - 半同步的设置和角色不符（只在 values 里打开了 semiSync 时看；修：semisync.sh apply）
#     半同步“已开启但退回了异步”（主库 enabled=ON 而 status=OFF）、从库开着却没生效，只打印一行 NOTE，不算 ANOMALY、不影响退出码。
#     有 ANOMALY 时退出码为 3。
set -euo pipefail
# shellcheck source=lib.sh
. /scripts/lib.sh

case "${1:-}" in
show)
  want="${2:-}"
  role="$(instance_role 127.0.0.1)"
  common="$(rsql 127.0.0.1 -N -B -e "SELECT @@global.server_id, @@global.super_read_only, REPLACE(@@global.gtid_executed, '\n', '')")"
  read -r id ro gtid <<<"$common"
  echo "role=$role server_id=$id super_read_only=$ro gtid_executed=${gtid:-<empty>}"
  dur_have="$(durability_have 127.0.0.1)"
  dur_want="$(durability_want "$role")"
  echo "  flush_log_at_trx_commit/sync_binlog=${dur_have/ //}"
  ai_have="$(autoinc_have 127.0.0.1)"
  ai_want="$(autoinc_want "$(ordinal)")"
  echo "  auto_increment_increment/offset=${ai_have/ //}"
  semi_anomaly=""
  if semisync_enabled; then
    # 变量不存在（插件没加载）时 semisync_have 失败，按和应有的值不一样处理。
    semi_have="$(semisync_have 127.0.0.1 "$role" 2>/dev/null)" || semi_have="<plugins not loaded>"
    semi_want="$(semisync_want "$role")"
    if [ "$role" = primary ]; then
      s_status="$(global_status 127.0.0.1 Rpl_semi_sync_source_status)"
      s_clients="$(global_status 127.0.0.1 Rpl_semi_sync_source_clients)"
      echo "  semisync: source_enabled/replica_enabled/timeout_ms/wait_point/wait_for_replica_count=${semi_have// //} Rpl_semi_sync_source_status=${s_status:-?} Rpl_semi_sync_source_clients=${s_clients:-?}"
      # 开着却是 OFF：没有从库在确认，已经退回异步，提交不再等从库。可能是从库停了，也可能是超时之后还没回来。
      # 算不算异常由人定，所以只提示。
      if [ "${semi_have%% *}" = ON ] && [ "$s_status" = OFF ]; then
        echo "  NOTE: semi-sync is enabled on this primary but Rpl_semi_sync_source_status is OFF (fell back to async; clients=${s_clients:-?})"
      fi
    elif [ "$role" = replica ]; then
      s_status="$(global_status 127.0.0.1 Rpl_semi_sync_replica_status)"
      echo "  semisync: source_enabled/replica_enabled=${semi_have// //} Rpl_semi_sync_replica_status=${s_status:-?}"
      if [ "${semi_have#* }" = ON ] && [ "$s_status" = OFF ]; then
        echo "  NOTE: semi-sync is enabled on this replica but Rpl_semi_sync_replica_status is OFF (receiver thread not restarted since the change, or not running; fix: /scripts/semisync.sh apply)"
      fi
    fi
    if [ -n "$semi_want" ] && [ "$semi_have" != "$semi_want" ]; then
      semi_anomaly="semi-sync settings are ${semi_have// /,}, a $role here should have ${semi_want// /,} (fix: /scripts/semisync.sh apply)"
    fi
  fi
  src=""
  if [ "$role" = replica ]; then
    src="$(replication_source 127.0.0.1)"
    # MySQL 9.7 的客户端在 -e 里不认 \G，用 --vertical。
    rsql 127.0.0.1 --vertical -e "SHOW REPLICA STATUS" |
      awk -F': ' '/^ *(Source_Host|Replica_IO_Running|Replica_SQL_Running|Seconds_Behind_Source|Last_IO_Error|Last_SQL_Error):/ {
        sub(/^ +/, "", $1); printf "  %s=%s\n", $1, $2 }'
  fi
  [ -n "$want" ] || exit 0
  anomaly=""
  if [ "$HOSTNAME" = "$want" ]; then
    [ "$role" = primary ] || anomaly="the -primary Service points here but this instance is $role, not writable-without-replication"
  elif [ "$role" = primary ]; then
    anomaly="WRITABLE but not the primary ($want): direct writes here diverge from the primary; set it read-only and rebuild replication by hand"
  elif [ "$role" != replica ]; then
    anomaly="neither primary nor replicating (read-only without replication)"
  else
    want_host="$(peer_host "${want##*-}")"
    [ "$src" = "$want_host" ] || anomaly="replicating from '$src', expected $want_host"
  fi
  if [ -z "$anomaly" ] && [ "$dur_have" != "$dur_want" ]; then
    anomaly="durability is ${dur_have/ //}, a $role here should have ${dur_want/ //} (fix: /scripts/durability.sh apply)"
  fi
  if [ -z "$anomaly" ] && [ "$ai_have" != "$ai_want" ]; then
    anomaly="auto_increment_increment/offset is ${ai_have/ //}, instance $(ordinal) should have ${ai_want/ //} (fix: /scripts/autoinc.sh apply)"
  fi
  [ -n "$anomaly" ] || anomaly="$semi_anomaly"
  if [ -n "$anomaly" ]; then
    echo "  ANOMALY: $anomaly"
    exit 3
  fi
  ;;
*)
  echo "usage: $0 show [<primary pod name>]" >&2
  exit 2
  ;;
esac
