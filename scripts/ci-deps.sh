#!/usr/bin/env bash
# CI 用：在后台起测试依赖（make up-core 或 make up），让拉镜像、等就绪的那一分钟和 lint、编译同时进行。
#
#   scripts/ci-deps.sh start <make 的目标>    放到后台就返回
#   scripts/ci-deps.sh wait                  等它结束，打印它的输出，退出码是 make 的退出码
#
# 后台进程的输出不能接在这一步的标准输出上（否则这一步要等它结束才算完），所以整个写进文件，wait 时再打印。
set -euo pipefail

DIR="${RUNNER_TEMP:?只在 GitHub Actions 里用}"

case "${1:-}" in
start)
  (
    rc=0
    make "${2:?要给 make 的目标}" || rc=$?
    echo "$rc" >"$DIR/deps.status"
  ) >"$DIR/deps.log" 2>&1 </dev/null &
  ;;
wait)
  while [ ! -f "$DIR/deps.status" ]; do sleep 1; done
  cat "$DIR/deps.log"
  exit "$(cat "$DIR/deps.status")"
  ;;
*)
  echo "usage: $0 start <make target> | wait" >&2
  exit 2
  ;;
esac
