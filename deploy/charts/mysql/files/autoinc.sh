#!/bin/bash
# 给 middleware.sh 经 kubectl exec 调用：把这个实例的自增步长设成它的序号应有的样子（lib.sh 的 autoinc_want）。
#
#   autoinc.sh apply
#
# 为什么要错开、错开成什么样，见 lib.sh 的 autoinc_want。
#
# 为什么是运行时的 SET PERSIST 而不是启动参数：理由和 durability.sh 一样（写进数据目录的 mysqld-auto.cnf，
# 重启后还在，主从是同一份 Pod 模板）；另外官方镜像第一次初始化数据目录时是用启动参数起的临时实例，
# 自增步长不是 2 的话 root 等初始数据的行为不应该被它影响，放在初始化之后设最稳。
# 它只跟序号走，不跟角色走，所以提升、降级都不用再动它。
#
# 全局变量只对“之后新建的连接”生效：已经建好的连接（服务的连接池里的连接最长留 30 分钟）的会话值
# 是建连时从全局值拷来的，还按旧值发号。这段时间无害：新旧两种步长发的号只要不与另一个实例的号段相交就行，
# 而旧值（1/1）本来就是改之前一直在用的，改的瞬间不会让已经发出去的号重复。连接池换完一轮之后全部生效。
#
# 可以重复执行；已经是想要的值时不动。super_read_only 不拦 SET PERSIST。
set -euo pipefail
# shellcheck source=lib.sh
. /scripts/lib.sh

case "${1:-}" in
apply)
  ord="$(ordinal)"
  want="$(autoinc_want "$ord")"
  have="$(autoinc_have 127.0.0.1)"
  if [ "$have" = "$want" ]; then
    echo "autoinc: ordinal=$ord increment/offset=${want/ //} (unchanged)"
    exit 0
  fi
  rsql 127.0.0.1 -e "SET PERSIST auto_increment_increment = ${want% *}; SET PERSIST auto_increment_offset = ${want#* };"
  echo "autoinc: ordinal=$ord increment/offset=${want/ //} (was ${have/ //}; new connections only)"
  ;;
*)
  echo "usage: $0 apply" >&2
  exit 2
  ;;
esac
