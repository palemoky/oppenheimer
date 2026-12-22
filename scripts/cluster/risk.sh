#!/usr/bin/env bash
# 风控规则集的管理（设计文档 9b）：校验、发布、回放。
#
#   risk.sh rules-check <文件>                  只在本机校验规则集（go run 跑 risk 的 rules check），不连集群
#   risk.sh rules-publish <文件> [说明]          先本机校验，再把文件经标准输入送进 risk 的 Pod 发布成新版本（rules publish），
#                                               说明写进版本记录；发布即生效，各副本按 RULE_REFRESH_INTERVAL 拉到新版本
#   risk.sh replay <文件> [replay 的其余参数...]  把规则集经标准输入送进 Pod，对着库里已有的决策留痕回放，结果原样打到本机标准输出；
#                                               其余参数原样传给 risk replay（-since、-from、-to、-scene、-attack-users、-limit）
#
# 例：
#   scripts/cluster/risk.sh rules-check services/risk/rules/default.json
#   scripts/cluster/risk.sh rules-publish services/risk/rules/default.json "收紧领券的设备阈值"
#   scripts/cluster/risk.sh replay candidate.json -since 6h -scene coupon_claim -attack-users 900000-909999
#
# 为什么在 Pod 里执行：risk 的镜像是 distroless，里面没有 shell，但有 /app/risk 这个可执行文件（同一个二进制，
# 带 rules、list、replay 子命令）；Pod 里已经有 MYSQL_DSN（密码来自 Secret），不用把库的密码拿到本机。
# 规则集文件经 kubectl exec -i 的标准输入送进去，risk 读 -file /dev/stdin；不往 Pod 里写文件、不用 kubectl cp（它依赖 tar，镜像里没有）。
# 在 Pod 里执行的是和线上同一个版本的校验逻辑，所以发布之前本机的 check 只是提前失败，不能替代它。
# replay 在线上的 Pod 里跑，用的是这个 Pod 的内存（上限 512Mi）和对库的连接：范围大时用 -limit 管住，别在压测高峰跑。
#
# 环境变量：APP_NAMESPACE 默认 oppenheimer。用 $KUBECONFIG_OUT 指向的 kubeconfig，不看当前的 context。
# 在 macOS 自带的 bash 3.2 上运行。
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
# shellcheck source=scripts/cluster/cluster.env
source "$HERE/cluster.env"

NS="${APP_NAMESPACE:-oppenheimer}"
# chart 里容器名就是 release 名；Pod 里还有 istio-proxy，所以必须用 -c 指定。
CONTAINER="risk"
BIN="/app/risk"

usage() {
  sed -n '2,10p' "${BASH_SOURCE[0]}" >&2
  exit 2
}

need_file() { # 文件
  if [[ ! -f "$1" ]]; then
    echo "rule set file not found: $1" >&2
    exit 2
  fi
}

local_check() { # 文件
  (cd "$ROOT" && go run ./services/risk/cmd/risk rules check -file "$1")
}

# 在 Pod 里执行，规则集文件经标准输入送进去。
in_pod() { # 文件 risk 的参数...
  local file="$1"
  shift
  export KUBECONFIG="$KUBECONFIG_OUT"
  if [[ ! -f "$KUBECONFIG" ]]; then
    echo "$KUBECONFIG not found; run scripts/cluster/k3s.sh kubeconfig first" >&2
    exit 1
  fi
  kubectl -n "$NS" exec -i deploy/risk -c "$CONTAINER" -- "$BIN" "$@" <"$file"
}

cmd="${1:-}"
case "$cmd" in
rules-check)
  [[ $# -eq 2 ]] || usage
  need_file "$2"
  local_check "$2"
  ;;
rules-publish)
  [[ $# -eq 2 || $# -eq 3 ]] || usage
  need_file "$2"
  local_check "$2"
  in_pod "$2" rules publish -file /dev/stdin -note "${3:-}"
  ;;
replay)
  [[ $# -ge 2 ]] || usage
  need_file "$2"
  file="$2"
  shift 2
  in_pod "$file" replay -file /dev/stdin "$@"
  ;;
*)
  usage
  ;;
esac
