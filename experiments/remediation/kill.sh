#!/usr/bin/env bash
# 强杀实验：处理进程在四个位置被 kill -9，重启之后看单有没有走完、每一步执行了几次、从被杀到走完花了多久。
# 设计文档 6c 处置审批的第 7 节。两种实现跑的是同一个脚本。
#
# 用法（在仓库根目录，先 docker compose 起 mysql-test、make temporal-up）：
#   make remediation-kill IMPL=handrolled
#   make remediation-kill IMPL=temporal
set -euo pipefail

impl=${1:?usage: kill.sh handrolled|temporal}
root=$(git rev-parse --show-toplevel)
bin=$root/bin/remedy
out=$root/tmp/remediation-kill/$impl
mkdir -p "$out"
(cd "$root/experiments/remediation" && go build -o "$bin" ./cmd/remedy)

worker_pid=""
killed_at=0

remedy() { "$bin" -impl "$impl" "$@"; }

# start_worker <用例名> [给 worker 的参数...]
start_worker() {
	local name=$1
	shift
	"$bin" -impl "$impl" worker -journal "$out/$name.journal" "$@" >>"$out/$name.worker.log" 2>&1 &
	worker_pid=$!
	sleep 1
}

kill_worker() {
	kill -9 "$worker_pid"
	wait "$worker_pid" 2>/dev/null || true
	worker_pid=""
	killed_at=$SECONDS
}

cleanup() { [ -n "$worker_pid" ] && kill -9 "$worker_pid" 2>/dev/null || true; }
trap cleanup EXIT

# wait_journal <用例名> <要等的字样>
wait_journal() {
	local name=$1 what=$2
	for _ in $(seq 1 300); do
		if grep -q "$what" "$out/$name.journal" 2>/dev/null; then return 0; fi
		sleep 0.1
	done
	echo "timed out waiting for '$what' in the journal" >&2
	return 1
}

# wait_status <单号> <状态>
wait_status() {
	local id=$1 want=$2
	for _ in $(seq 1 600); do
		if remedy get -id "$id" 2>/dev/null | grep -q "status=$want"; then
			return 0
		fi
		sleep 0.2
	done
	echo "timed out waiting for $id to reach $want" >&2
	remedy get -id "$id" >&2 || true
	return 1
}

count() { grep -c "$2" "$out/$1.journal" 2>/dev/null || true; }

report() {
	local name=$1 took=$2
	printf '%-9s succeeded %2ss after the kill  precheck=%s apply-start=%s apply-done=%s verify-start=%s verify-done=%s\n' \
		"$name" "$took" "$(count "$name" precheck-start)" "$(count "$name" apply-start)" "$(count "$name" apply-done)" \
		"$(count "$name" verify-start)" "$(count "$name" verify-done)"
}

run_case() {
	local name=$1 id
	id="kill-$name-$(date +%s)"
	rm -f "$out/$name.journal" "$out/$name.worker.log"
	echo "== $impl / $name ($id)"
	case $name in
	waiting)
		# 等审批的时候死掉：重启之后批准，照常走完。
		start_worker "$name"
		remedy propose -id "$id" >/dev/null
		kill_worker
		start_worker "$name"
		remedy decide -id "$id"
		;;
	precheck)
		# 批准了、还没执行的时候死掉（卡在核对前提上）。
		start_worker "$name" -precheck-delay 8s
		remedy propose -id "$id" >/dev/null
		remedy decide -id "$id"
		wait_journal "$name" precheck-start
		kill_worker
		start_worker "$name"
		;;
	apply)
		# 执行到一半死掉：这一次做没做成没人知道。
		start_worker "$name" -apply-delay 8s
		remedy propose -id "$id" >/dev/null
		remedy decide -id "$id"
		wait_journal "$name" apply-start
		kill_worker
		start_worker "$name"
		;;
	verify)
		# 执行完、核对效果的时候死掉：重启之后不能再执行一遍。
		start_worker "$name" -verify-delay 8s
		remedy propose -id "$id" >/dev/null
		remedy decide -id "$id"
		wait_journal "$name" verify-start
		kill_worker
		start_worker "$name"
		;;
	esac
	local died=$killed_at
	wait_status "$id" succeeded
	report "$name" "$((SECONDS - died))"
	kill_worker
}

for name in waiting precheck apply verify; do
	run_case "$name"
done
echo "journals and worker logs: $out"
