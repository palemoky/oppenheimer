#!/usr/bin/env bash
# 抢券压测之后核对一个批次（只读）：全局库的账、各 slot 的配额和已领数、券的张数、每人最多几张。
# 不超发靠的四条关系（设计文档 8b（四）的 4.3）在这里各是一列，最后一行给出结论。
#
#   scripts/cluster/coupon-batch-check.sh <批次号>
#
# 在 mysql-main 的主库上读（三个库现在都在这个实例上）；gated 的批次再读一次 redis-gate 的主库。退出码：0 都成立；1 有一条不成立；2 用法或环境不对。
# 在 macOS 自带的 bash 3.2 上运行。
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=scripts/cluster/cluster.env
source "$HERE/cluster.env"
export KUBECONFIG="$KUBECONFIG_OUT"

if [[ $# -ne 1 || ! "$1" =~ ^[0-9]+$ ]]; then
  sed -n '2,7p' "${BASH_SOURCE[0]}" >&2
  exit 2
fi
B="$1"

# 8 个 slot：偶数在 coupon_db_0，奇数在 coupon_db_1（shard_meta 里记着，这里和它一致）。
union() { # 模板里的 %T 换成每个 slot 的表名，UNION ALL 起来
  local tpl="$1" out="" s
  for s in 0 1 2 3 4 5 6 7; do
    out+="${out:+ UNION ALL }${tpl//%T/coupon_db_$((s % 2)).$2_$s}"
  done
  echo "$out"
}

SQL="
SELECT 'total', total, 'allocated', allocated, 'per_user_limit', per_user_limit FROM coupon_db.coupon_batch WHERE batch_id = $B;
SELECT 'global_slot_quota_sum', COALESCE(SUM(quota), 0) FROM coupon_db.coupon_batch_slot WHERE batch_id = $B;
SELECT 'shard_quota_sum', COALESCE(SUM(q), 0), 'shard_claimed_sum', COALESCE(SUM(c), 0) FROM ($(union "SELECT quota q, claimed c FROM %T WHERE batch_id = $B" batch_quota)) x;
SELECT 'coupons', COUNT(*), 'users', COUNT(DISTINCT user_id) FROM ($(union "SELECT user_id FROM %T WHERE batch_id = $B" user_coupon)) x;
SELECT 'max_coupons_per_user', COALESCE(MAX(n), 0) FROM ($(union "SELECT COUNT(*) n FROM %T WHERE batch_id = $B GROUP BY user_id" user_coupon)) x;
SELECT 'user_claim_rows_sum', COALESCE(SUM(c), 0), 'max_user_claimed', COALESCE(MAX(c), 0) FROM ($(union "SELECT claimed c FROM %T WHERE batch_id = $B" user_batch_claim)) x;
"

OUT="$(kubectl -n mysql exec -i mysql-main-0 -c mysql -- sh -c 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" -N -B' <<<"$SQL" 2>&1 | grep -v 'Using a password')"
echo "$OUT" | tr '\t' ' '
v() { echo "$OUT" | tr '\t' '\n' | awk -v k="$1" 'f { print; exit } $0 == k { f = 1 }'; }

total="$(v total)" alloc="$(v allocated)" limit="$(v per_user_limit)"
gq="$(v global_slot_quota_sum)" sq="$(v shard_quota_sum)" sc="$(v shard_claimed_sum)"
n="$(v coupons)" maxu="$(v max_coupons_per_user)" ucs="$(v user_claim_rows_sum)" maxc="$(v max_user_claimed)"
if [[ -z "$total" ]]; then
  echo "batch $B not found" >&2
  exit 2
fi

bad=0
check() { # 说明 条件（算术表达式）
  if (($2)); then echo "  ok    $1"; else
    echo "  FAIL  $1"
    bad=1
  fi
}
check "allocated <= total ($alloc <= $total)" "alloc <= total"
check "global slot quotas sum to allocated ($gq = $alloc)" "gq == alloc"
check "shard quotas <= global quotas ($sq <= $gq)" "sq <= gq"
check "claimed <= shard quotas ($sc <= $sq)" "sc <= sq"
check "coupons = claimed ($n = $sc)" "n == sc"
check "coupons <= total ($n <= $total)" "n <= total"
check "per-user counters sum to coupons ($ucs = $n)" "ucs == n"
check "no user above the limit (max $maxu, counter max $maxc, limit $limit)" "maxu <= limit && maxc <= limit"

# gated 的批次（领券第二版，设计文档 8b（五））再对一下闸门（只读）：静下来之后
# “闸门里还能放的 + 放行了还没结清的 + 库里的张数”应当正好是总量。闸门里没有这个批次（direct 的批次，或者键被清过）时跳过。
# 抢券还在进行时这三个数不是同一刻读的，可能对不上；队列排空之后再看。
master="$(kubectl -n redis exec redis-gate-sentinel-0 -- redis-cli -p 26379 sentinel get-master-addr-by-name gate 2>/dev/null | head -1)"
gate=""
if [[ -n "$master" ]]; then
  gate="$(kubectl -n redis exec redis-gate-sentinel-0 -- redis-cli -h "$master" -p 6379 HMGET "coupon:gate:sku:$B" avail held 2>/dev/null | tr '\n' ' ')"
fi
read -r avail held <<<"$gate" || true
if [[ "${avail:-}" =~ ^-?[0-9]+$ && "${held:-}" =~ ^-?[0-9]+$ ]]; then
  echo "gate avail $avail held $held (master $master)"
  check "gate: avail + held + coupons = total ($avail + $held + $n = $total)" "avail + held + n == total"
else
  echo "gate: batch $B is not loaded (direct batch, or the gate was not reachable), skipped"
fi
exit "$bad"
