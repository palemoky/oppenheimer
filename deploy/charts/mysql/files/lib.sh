# shellcheck shell=bash
# Pod 里各脚本共用的函数。环境变量由 chart 注入：RELEASE、POD_NAMESPACE、CLUSTER_DOMAIN、REPLICAS、
# SERVER_ID_BASE、REPLICA_DURABILITY、MYSQL_ROOT_PASSWORD（以及按需的 REPL_PASSWORD 等）。
# 半同步复制只在 values 里 semiSync.enabled 打开时才有 SEMI_SYNC=true 和 SEMI_SYNC_TIMEOUT_MS 两个变量，没有就是关。
#
# 密码一律经环境变量 MYSQL_PWD 或标准输入交给 mysql 客户端，不出现在任何进程的命令行参数里。

CNF=/etc/mysql-oppenheimer/server.cnf

log() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $*" >&2; }

# StatefulSet 的 Pod 名是 <release>-<序号>，序号就是最后一段。
ordinal() {
  local o="${HOSTNAME##*-}"
  case "$o" in
  '' | *[!0-9]*)
    log "cannot parse ordinal from HOSTNAME=$HOSTNAME"
    return 1
    ;;
  esac
  echo "$o"
}

server_id() { echo $((SERVER_ID_BASE + $1)); }

# 序号 i 的稳定名字，headless Service 给的。
peer_host() { echo "${RELEASE}-$1.${RELEASE}.${POD_NAMESPACE}.svc.${CLUSTER_DOMAIN}"; }

# 用 root 经 TCP 连某个实例。--no-defaults：不读镜像里 /etc/my.cnf 的 [client]，行为只由这里的参数决定。
rsql() {
  local host="$1"
  shift
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql --no-defaults -h "$host" -P 3306 -uroot --connect-timeout=5 "$@"
}

# 用 root 经管理端口连本机的实例（server.cnf 的 admin-address，只听 127.0.0.1:33062）。管理端口上的连接不计入
# max_connections，连接被占满时探针和进去排查的人还连得上；要 SERVICE_CONNECTION_ADMIN 权限，app 账号连不了。
# 实例是改配置之前起的（还没重启）时这个端口没人听，调用方要自己退回 rsql。
asql() {
  MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql --no-defaults -h 127.0.0.1 -P 33062 -uroot --connect-timeout=5 "$@"
}

# 一个实例当前的角色，只看它自己的状态，不看标签：
#   primary  可写，且没有配置复制
#   replica  配置了复制（不管线程是否在跑）
#   unknown  只读但没有复制（初始化做了一半，或切换做了一半），连不上也算
# replication_connection_configuration 每个复制通道一行，RESET REPLICA ALL 之后就没有了。
instance_role() { # <host>
  local out ro ch
  out="$(rsql "$1" -N -B -e "SELECT @@global.super_read_only, (SELECT COUNT(*) FROM performance_schema.replication_connection_configuration)" 2>/dev/null)" || {
    echo unknown
    return 0
  }
  ro="$(cut -f1 <<<"$out")"
  ch="$(cut -f2 <<<"$out")"
  if [ "$ch" != 0 ]; then
    echo replica
  elif [ "$ro" = 0 ]; then
    echo primary
  else
    echo unknown
  fi
}

# 复制源的主机名（只看第一个通道），没配复制时为空。
replication_source() { # <host>
  rsql "$1" -N -B -e "SELECT HOST FROM performance_schema.replication_connection_configuration LIMIT 1"
}

# 在除 <self> 以外的序号里找主库，打印它的稳定名字。<self> 传 -1 表示所有序号都看。
# 返回 0：恰好一个；1：一个都没有；2：不止一个（双主，必须人工处理，绝不自己挑一个）。
find_primary() { # <self>
  local i found="" n=0 h
  for ((i = 0; i < REPLICAS; i++)); do
    [ "$i" = "$1" ] && continue
    h="$(peer_host "$i")"
    if [ "$(instance_role "$h")" = primary ]; then
      found="$h"
      n=$((n + 1))
    fi
  done
  if [ "$n" -gt 1 ]; then
    log "more than one writable instance without replication in $RELEASE; refusing to pick one"
    return 2
  fi
  [ "$n" = 1 ] || return 1
  echo "$found"
}

# 除 <self> 以外有没有任何一个 Pod 存在。headless Service 开了 publishNotReadyAddresses，
# Pod 一建出来名字就能解析，不管就没就绪；解析不到说明这个 Pod 不存在。
any_peer_exists() { # <self>
  local i
  for ((i = 0; i < REPLICAS; i++)); do
    [ "$i" = "$1" ] && continue
    if getent hosts "$(peer_host "$i")" >/dev/null 2>&1; then
      return 0
    fi
  done
  return 1
}

# 某个角色应有的落盘方式，打印 "<innodb_flush_log_at_trx_commit> <sync_binlog>"。
# 只有“确实在复制别人、而且 values 里写了 relaxed”的实例才放松；主库、说不清角色的一律是 1 1。
# 方向是故意不对称的：从库多刷了盘只是慢，主库少刷了盘是答复过成功的事务在掉电时丢掉。
durability_want() { # <role>
  if [ "$1" = replica ] && [ "${REPLICA_DURABILITY:-strict}" = relaxed ]; then
    echo "2 0"
  else
    echo "1 1"
  fi
}

# 实例现在的落盘方式，同样的格式。
durability_have() { # <host>
  rsql "$1" -N -B -e "SELECT CONCAT(@@global.innodb_flush_log_at_trx_commit, ' ', @@global.sync_binlog)"
}

# 这个实例的自增步长应有的值，打印 "<auto_increment_increment> <auto_increment_offset>"。
# 副本数大于 1 时按序号错开：步长 = 副本数，起点 = 序号 + 1（两副本：序号 0 发 1、3、5…，序号 1 发 2、4、6…）。
# 为什么：outbox 等表的主键是 AUTO_INCREMENT。主库宕机、从库被提升之后，新主库发的号会和旧主库上
# “还没复制出去的那些事务”用的号相同，把旧主库的事务回放过来时主键冲突。错开之后两边发的号永远不相交。
# 只看序号、不看角色：角色会变，而号段必须一直是各自的。单实例（副本数 1）保持 MySQL 默认的 1 1，不动。
autoinc_want() { # <序号>
  if [ "${REPLICAS:-1}" -gt 1 ]; then
    echo "$REPLICAS $(($1 + 1))"
  else
    echo "1 1"
  fi
}

# 实例现在的自增步长，同样的格式（读的是全局值，不是这条连接的会话值）。
autoinc_have() { # <host>
  rsql "$1" -N -B -e "SELECT CONCAT(@@global.auto_increment_increment, ' ', @@global.auto_increment_offset)"
}

# 半同步复制有没有在 values 里打开。关着的时候所有半同步相关的脚本都什么也不做、什么也不查：
# 插件没加载，变量不存在，查了只会报错。
semisync_enabled() { [ "${SEMI_SYNC:-false}" = true ]; }

# 某个角色应有的半同步设置，打印空格分隔的字段（unknown 角色不设，打印空）：
#   primary  "<source_enabled> <replica_enabled> <timeout> <wait_point> <wait_for_replica_count>"
#   replica  "<source_enabled> <replica_enabled>"
# 两个插件每个实例都加载（角色不重启就能互换），开关跟着角色走。主库开 source、关 replica，从库反过来。
# AFTER_SYNC：binlog 发给从库并收到确认之后才提交（存储引擎层面），没确认的事务别的会话看不到，
# 主库掉电后不会出现“应用读到过、从库却没有”的数据。wait_for_replica_count=1：一主一从，等唯一的那个从库。
semisync_want() { # <role>
  case "$1" in
  primary) echo "ON OFF ${SEMI_SYNC_TIMEOUT_MS:-1000} AFTER_SYNC 1" ;;
  replica) echo "OFF ON" ;;
  *) echo "" ;;
  esac
}

# 实例现在的半同步设置，格式同 semisync_want 的同一个角色。插件没加载时变量不存在，这条语句会失败。
semisync_have() { # <host> <role>
  # 布尔变量在 SELECT 里是 1/0，用 IF 换成和 want 一样的 ON/OFF。
  local on="IF(@@global.rpl_semi_sync_source_enabled, 'ON', 'OFF'), ' ', IF(@@global.rpl_semi_sync_replica_enabled, 'ON', 'OFF')"
  case "$2" in
  primary)
    rsql "$1" -N -B -e "SELECT CONCAT($on, ' ', @@global.rpl_semi_sync_source_timeout, ' ', @@global.rpl_semi_sync_source_wait_point, ' ', @@global.rpl_semi_sync_source_wait_for_replica_count)"
    ;;
  *)
    rsql "$1" -N -B -e "SELECT CONCAT($on)"
    ;;
  esac
}

# 一个全局状态变量的值，不存在时为空。
global_status() { # <host> <名字>
  rsql "$1" -N -B -e "SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = '$2'"
}
