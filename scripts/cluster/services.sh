#!/usr/bin/env bash
# 在 MacBook 上给集群部署九个业务服务（设计文档 2c 第 11 节）。
#
#   services.sh deploy [服务...]   复制 Secret、应用 Istio 的流量规则、helm upgrade --install --wait、应用 mTLS 和访问控制，
#                                  最后打印各 Pod 的状态
#   services.sh status             Pod、Service、HTTPRoute 的状态
#   services.sh render [服务]      只把渲染后的清单打印出来（helm template），不碰集群上的资源
#   services.sh e2e-prepare        端到端测试那一套的准备：命名空间、Secret（含 root 密码）、OTLP 接收端的 Service
#   services.sh e2e-up             e2e-prepare 之后把九个服务部署到 e2e 的命名空间（values 叠上 deploy/cluster/services/e2e/）
#   services.sh e2e-down           删掉 e2e 的命名空间，再清理它留在中间件里的库、topic、消费者组和 Redis 键
#   services.sh e2e-render [服务]   只渲染 e2e 那一套的清单
#   services.sh recon-cron         装或更新对账的两个 CronJob（recon-hourly、recon-daily，deploy/cluster/recon/），可重复执行
#   services.sh recon-cron-suspend 暂停这两个 CronJob（正式压测之前；已经在跑的 Job 不受影响）
#   services.sh recon-cron-resume  恢复它们（压测之后）
#   services.sh recon-totals       装或更新钱的笔数和金额核对（Deployment recon-totals，deploy/cluster/recon/totals.yaml），可重复执行；
#                                  镜像的 tag 按当前工作区算（RECON_TOTALS_IMAGE_TAG 可覆盖），仓库里没有就构建并推送 recon 的镜像
#   services.sh recon-stock        装或更新库存的计数对流水核对（Deployment recon-stock，deploy/cluster/recon/stock.yaml），可重复执行；
#                                  镜像的 tag 按当前工作区算（RECON_STOCK_IMAGE_TAG 可覆盖），仓库里没有就构建并推送 recon 的镜像
#   services.sh recon-changes      装或更新跟着 CDC 变更核对派生数据（Deployment recon-changes，deploy/cluster/recon/changes.yaml），可重复执行；
#                                  镜像的 tag 按当前工作区算（RECON_CHANGES_IMAGE_TAG 可覆盖），其余同 recon-stock
#   services.sh probe              装或更新常驻探针（Deployment probe，deploy/cluster/probe/），可重复执行；装之前核对 PROBE_SKUS 在库存里都存在
#   services.sh probe-stop         把探针的副本数改成 0（正式压测之前）
#   services.sh probe-start        改回 1（压测之后）
#
# 不带服务名就是九个，按依赖顺序：inventory、coupon、location、risk、order、payment、orderindex、cdc、gateway。
# 环境变量：
#   IMAGE_TAG      deploy、e2e-up 必须设置（make deploy、make cluster-e2e 会设好）：镜像的 tag。不猜，也不用 latest。
#   APP_NAMESPACE  部署到哪个命名空间，默认 oppenheimer。
#   E2E_NAMESPACE  e2e 那一套的命名空间，默认 oppenheimer-e2e。
#   E2E_RUN_ID     e2e-up 用它拼每次运行不同的 KAFKA_PREFIX（e2e-<号>.）和 REDIS_PREFIX（e2e-<号>:），
#                  没设就用当前的 Unix 时间（scripts/cluster/e2e.sh 会设好）。
#   E2E_OVERLAY_DIR e2e-up、e2e-render 在 e2e 那两层 values 之上再叠的一层（目录里的 common.yaml 和 <服务>.yaml），
#                  scripts/cluster/chaos.sh 设成 deploy/cluster/services/chaos。没设就没有这一层。
#                  可以用冒号隔开写几个目录，按顺序叠（scripts/cluster/bench.sh 用）。
#   LOADTEST       deploy 时设为 1，在 deploy/cluster/services/<服务>.yaml 之上叠 deploy/cluster/services/loadtest/<服务>.yaml
#                  （压测用：关掉 gateway 按客户端地址的限流 RATE_LIMIT_IP）。不影响 e2e 那一套。压完不带它再 deploy 一次就恢复。
#   RECON_IMAGE_TAG recon-cron 用的 recon 镜像的 tag，默认取现在部署的 order Deployment 的 tag（make deploy 把全部镜像推成同一个 tag）。
#                  镜像要已经在仓库里，没有的话 Job 起不来（ImagePullBackOff）；脚本会先问仓库，没有就报错。
#   PROBE_SKUS     probe 用的 SKU，范围或逗号分隔，默认 9001-9010。要先建好（loadtest.sh skus 9001 10），脚本只检查、不替你建；
#                  探针要求它们的限购是 0（loadtest.sh skus 建出来的就是 0）。
#   PROBE_IMAGE_TAG probe 用的 chaos 镜像的 tag，默认按当前工作区算（images.sh tag，和 make deploy 一样）。仓库里没有就用 images.sh 构建并推送。
#                  探针和业务服务不必是同一个 tag：它只走对外的 HTTP 接口。
#   LOADTEST_RIDER deploy 时设为 1，再叠 deploy/cluster/services/loadtest-rider/<服务>.yaml（阶段 10 的压测：gateway 多信发压机的地址、
#                  入口放开骑手的路由；只有 gateway 有这一层）。压完不带它再部署一次。
#   LOADTEST_GRANT1 deploy 时设为 1，再叠 deploy/cluster/services/loadtest-grant1/<服务>.yaml（8b 抢券压测的对照组：coupon 的
#                  COUPON_GRANT_MAX=1）。恢复时不带它再 deploy 一次。
#   LOADTEST_POOL128 deploy 时设为 1，再叠 deploy/cluster/services/loadtest-pool128/<服务>.yaml（coupon 的闸门连接池 128 条，
#                  查“过载时调闸门慢在哪”的对照组）。恢复时不带它再 deploy 一次。
#   LOADTEST_EMPTY deploy 时设为 1，再叠 deploy/cluster/services/loadtest-empty/（空表对照：DSN 指到 e2e_* 空库，Kafka、Redis 带前缀）。
#                  不要手工设：库要先建好，由 scripts/cluster/loadtest.sh empty-up、empty-down 成对地做。
# 服务之间走 Istio 的边车（设计文档 2d）：deploy、e2e-up 要求 istiod 已经装好（make mesh-up），在部署任何 release
# 之前对目标命名空间 kubectl apply deploy/cluster/mesh/（流量规则先于 Pod 存在），全部滚动完之后再应用
# deploy/cluster/mesh/security/（mTLS 严格模式和按身份的访问控制）。
# 端到端测试的完整流程（建库、部署、跑 Job、收日志）在 scripts/cluster/e2e.sh（make cluster-e2e）。
#
# 用 $KUBECONFIG_OUT 指向的 kubeconfig，不看当前的 context（这台机器上还有 OrbStack 的集群）。
# 在 macOS 自带的 bash 3.2 上运行：不用关联数组、mapfile 这些 bash 4 的特性。
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=scripts/cluster/cluster.env
source "$HERE/cluster.env"
ROOT="$(cd "$HERE/../.." && pwd)"
# e2e 用的函数，只定义不执行。
# shellcheck source=scripts/cluster/e2e-lib.sh
source "$HERE/e2e-lib.sh"

export KUBECONFIG="$KUBECONFIG_OUT"
if [[ ! -f "$KUBECONFIG" ]]; then
  echo "$KUBECONFIG not found; run scripts/cluster/k3s.sh kubeconfig first" >&2
  exit 1
fi

NS="${APP_NAMESPACE:-oppenheimer}"
CHART="$ROOT/deploy/charts/service"
VALUES="$ROOT/deploy/cluster/services"
# e2e 那一套（设计文档 2c 的 10.1）：同一个 chart、同样的镜像，values 在 $VALUES/<服务>.yaml 之上再叠
# $E2E_VALUES/common.yaml 和 $E2E_VALUES/<服务>.yaml。E2E_MODE=1 时 helm_args 带上这两层和每次运行的前缀。
E2E_NS="${E2E_NAMESPACE:-oppenheimer-e2e}"
E2E_VALUES="$VALUES/e2e"
E2E_MANIFESTS="$ROOT/deploy/cluster/e2e"
E2E_MODE=0
E2E_ROOT_SECRET="oppenheimer-e2e-root"
# Istio 的流量规则（对整个命名空间）和 mTLS、访问控制。
MESH_RULES="$ROOT/deploy/cluster/mesh"
MESH_SECURITY="$MESH_RULES/security/policies.yaml"
E2E_MESH_LOAD="$E2E_MANIFESTS/mesh-load.yaml"
# 依赖顺序：被依赖的先部署。order 启动时要预热对 inventory 的调用、落库时调 coupon、受理带配送的订单时调 location，
# payment 调 order，gateway 调所有（包括下单、领券、支付之前问的风控 risk）。
SERVICES=(inventory coupon location risk order payment orderindex cdc gateway)

# risk 的验证凭证签名密钥：本命名空间里的 Secret（chart 的 secretEnv 里 secret: risk-verify 引它），键 keys。
RISK_VERIFY_SECRET="risk-verify"

# 应用用的 Secret（本命名空间里），键名带上实例。chart 的 secretName 默认值是同一个名字。
SECRET_NAME="oppenheimer-mysql"
MYSQL_NS="mysql"
# 要复制的 Secret：<mysql 命名空间里的 Secret>:<键名里的实例>
MYSQL_SECRETS=(mysql-order-0-auth:order-0 mysql-order-1-auth:order-1 mysql-main-auth:main)
MYSQL_SECRET_KEYS=(app-password cdc-password)
# 测试 Job 自己要的 root 连接（停从库的复制线程、读 GTID、直接读各库、跑 archiver）。只复制到 e2e 的命名空间，
# 长期运行的那一套不需要也不该有 root 的密码。
E2E_ROOT_SECRET_KEYS=(root-password)

usage() {
  sed -n '2,51p' "${BASH_SOURCE[0]}" >&2
  exit 2
}

check_services() {
  local s a ok
  for s in "$@"; do
    ok=0
    for a in "${SERVICES[@]}"; do
      if [[ "$s" == "$a" ]]; then ok=1; fi
    done
    if [[ $ok -eq 0 ]]; then
      echo "unknown service: $s (valid: ${SERVICES[*]})" >&2
      exit 2
    fi
  done
}

# 按依赖顺序排列用户给的服务名（不带就是全部）。
ordered() { # [服务...]
  local s a
  if [[ $# -eq 0 ]]; then
    printf '%s\n' "${SERVICES[@]}"
    return
  fi
  check_services "$@"
  for a in "${SERVICES[@]}"; do
    for s in "$@"; do
      if [[ "$s" == "$a" ]]; then echo "$a"; fi
    done
  done
}

# 已经存在就不动它。不用 create --dry-run | apply：e2e 的命名空间由 e2e-lib.sh 的 e2e_claim_ns 用 create 建
#（带占用的标签），对它 apply 会报缺 last-applied 注解的警告。
ensure_namespace() {
  kubectl get namespace "$1" >/dev/null 2>&1 || kubectl create namespace "$1" >/dev/null
}

require_tag() {
  if [[ -z "${IMAGE_TAG:-}" ]]; then
    echo "IMAGE_TAG is not set. Set it to the tag of the images in the registry (scripts/cluster/images.sh tag prints the one for the current tree; make deploy does both steps)." >&2
    exit 2
  fi
}

# 业务服务的优先级类（deploy/cluster/services/priorityclass.yaml，ADR-0058）。集群级的对象，Pod 引用它，要先于它们存在。
apply_priority_class() {
  echo "==> priority class for the order path services"
  kubectl apply -f "$ROOT/deploy/cluster/services/priorityclass.yaml" >/dev/null
}

# Istio 的流量规则（超时、并发上限、摘除，deploy/cluster/mesh/）对目标命名空间应用，在部署任何 release 之前：
# 规则后建的话，新 Pod 起来的头几秒拿到的是默认行为（没有超时）。规则对没注入的 Pod 不起作用，先建无害。
# 规则里的 host 都是短名字，所以同一份文件对长期运行和 e2e 两个命名空间各 apply 一次。
apply_mesh_rules() {
  echo "==> istio traffic rules"
  # Pod 靠 istiod 的 webhook 注入边车；控制面不在的话 Pod 建不出来（webhook 的失败策略是 Fail），
  # 规则的 CRD 也不存在。在这里说清楚，比 kubectl apply 报“no matches for kind”好懂。
  if ! kubectl -n istio-system get deploy istiod >/dev/null 2>&1; then
    echo "istiod is not installed; run make mesh-up first" >&2
    exit 1
  fi
  # -f 一个目录不递归：security/ 子目录有意不被带上，那里的文件要先替换 __NS__（apply_mesh_security）。
  kubectl apply -n "$NS" -f "$MESH_RULES/" >/dev/null
  echo "    $MESH_RULES applied to $NS"
}

# mTLS 严格模式和按身份的访问控制（deploy/cluster/mesh/security/）。在 release 全部滚动完之后调用；
# 已经在用的命名空间里滚动之前也调用一次（deploy_releases 里说了为什么）。
# 文件里的 __NS__ 换成目标命名空间。e2e 的命名空间多一份：测试的发压 Pod 的身份和它调 inventory 的许可。
apply_mesh_security() {
  local f files=("$MESH_SECURITY")
  if [[ $E2E_MODE -eq 1 ]]; then files+=("$E2E_MESH_LOAD"); fi
  echo "==> istio mTLS (STRICT) and authorization policies"
  for f in "${files[@]}"; do
    sed "s/__NS__/$NS/g" "$f" | kubectl apply -n "$NS" -f - >/dev/null
  done
  echo "    applied to $NS"
}

# 所有 helm 子命令共用的参数：values、镜像。
helm_args() { # 服务 tag
  local s="$1" tag="$2"
  HELM_ARGS=(-n "$NS" -f "$VALUES/$s.yaml")
  # tag 用 --set-string：tag 是提交号的前 7 位，碰上全是数字的（7390796）时 --set 会把它当成整数，
  # 模板里的 printf "%s" 渲染出 %!s(int64=7390796)，Pod 报 InvalidImageName（2026-11-17 重建时遇到）。
  HELM_ARGS+=(--set "image.repository=$REGISTRY_ADDR/oppenheimer/$s" --set-string "image.tag=$tag")
  # 部署带故障代码的镜像（GO_TAGS 里有 faults，同 images.sh 的判断）时，五个业务服务挂上启动时读的开关清单（阶段 4）。
  # cdc 没有故障开关。平时的部署不打开，渲染结果和以前逐字节相同。
  if [[ " ${GO_TAGS:-} " == *" faults "* && "$s" != cdc ]]; then
    HELM_ARGS+=(--set startupOverrides.enabled=true)
  fi
  # LOADTEST=1：长期运行的那一套叠压测用的一层（scripts/cluster/loadtest.sh 的 pin、preflight 配合使用）。
  if [[ $E2E_MODE -eq 0 && "${LOADTEST:-0}" == 1 && -f "$VALUES/loadtest/$s.yaml" ]]; then
    HELM_ARGS+=(-f "$VALUES/loadtest/$s.yaml")
  fi
  # LOADTEST_RIDER=1：阶段 10 的压测那一层（gateway 多信发压机的地址、入口放开骑手的路由）。可以和 LOADTEST=1 一起设，后叠的覆盖先叠的。
  if [[ $E2E_MODE -eq 0 && "${LOADTEST_RIDER:-0}" == 1 && -f "$VALUES/loadtest-rider/$s.yaml" ]]; then
    HELM_ARGS+=(-f "$VALUES/loadtest-rider/$s.yaml")
  fi
  # LOADTEST_GRANT1=1：8b 抢券压测的对照组（coupon 的一份配额只有一张）。
  if [[ $E2E_MODE -eq 0 && "${LOADTEST_GRANT1:-0}" == 1 && -f "$VALUES/loadtest-grant1/$s.yaml" ]]; then
    HELM_ARGS+=(-f "$VALUES/loadtest-grant1/$s.yaml")
  fi
  # LOADTEST_POOL128=1：coupon 的闸门连接池 128 条的对照组（阶段 8 留下的“调闸门慢在哪”）。
  if [[ $E2E_MODE -eq 0 && "${LOADTEST_POOL128:-0}" == 1 && -f "$VALUES/loadtest-pool128/$s.yaml" ]]; then
    HELM_ARGS+=(-f "$VALUES/loadtest-pool128/$s.yaml")
  fi
  # LOADTEST_EMPTY=1：空表对照，长期运行的那一套指到 e2e_* 空库（只由 scripts/cluster/loadtest.sh empty-up 设）。
  if [[ $E2E_MODE -eq 0 && "${LOADTEST_EMPTY:-0}" == 1 ]]; then
    HELM_ARGS+=(-f "$VALUES/loadtest-empty/common.yaml")
    if [[ -f "$VALUES/loadtest-empty/$s.yaml" ]]; then
      HELM_ARGS+=(-f "$VALUES/loadtest-empty/$s.yaml")
    fi
  fi
  if [[ $E2E_MODE -eq 1 ]]; then
    HELM_ARGS+=(-f "$E2E_VALUES/common.yaml")
    if [[ -f "$E2E_VALUES/$s.yaml" ]]; then
      HELM_ARGS+=(-f "$E2E_VALUES/$s.yaml")
    fi
    # 再叠一层（E2E_OVERLAY_DIR，scripts/cluster/chaos.sh 用 deploy/cluster/services/chaos）：同一套 e2e 环境
    # 换一组配置，比如关限流、调短时限。没设就没有这一层。可以用冒号隔开写几个目录（scripts/cluster/bench.sh
    # 在 bench/ 之后再叠 bench-single/ 和临时生成的一层），按顺序叠，后面的覆盖前面的。
    local d dirs
    IFS=: read -r -a dirs <<<"${E2E_OVERLAY_DIR:-}"
    for d in ${dirs[@]+"${dirs[@]}"}; do
      [[ -n "$d" ]] || continue
      if [[ -f "$d/common.yaml" ]]; then
        HELM_ARGS+=(-f "$d/common.yaml")
      fi
      if [[ -f "$d/$s.yaml" ]]; then
        HELM_ARGS+=(-f "$d/$s.yaml")
      fi
    done
    # 每次运行不同的前缀（本机 scripts/e2e.sh 的 KAFKA_PREFIX、REDIS_PREFIX）。每个服务都给：用不到的服务不读它。
    # 值进 ConfigMap，变了校验和就变，重跑 e2e-up 会触发滚动。
    HELM_ARGS+=(--set-string "config.KAFKA_PREFIX=e2e-$E2E_RUN_ID."
      --set-string "config.REDIS_PREFIX=e2e-$E2E_RUN_ID:")
  fi
}

# 切到 e2e 那一套：命名空间换掉，helm_args 叠上 e2e 的 values。
use_e2e() {
  NS="$E2E_NS"
  E2E_MODE=1
  if [[ -z "${E2E_RUN_ID:-}" ]]; then
    E2E_RUN_ID="$(date +%s)"
  fi
  case "$E2E_RUN_ID" in
  *[!a-z0-9-]*)
    echo "E2E_RUN_ID must be lowercase letters, digits and '-', got $E2E_RUN_ID" >&2
    exit 2
    ;;
  esac
  local d dirs
  IFS=: read -r -a dirs <<<"${E2E_OVERLAY_DIR:-}"
  for d in ${dirs[@]+"${dirs[@]}"}; do
    if [[ -n "$d" && ! -d "$d" ]]; then
      echo "E2E_OVERLAY_DIR: $d is not a directory" >&2
      exit 2
    fi
  done
}

# 把 mysql 命名空间里三个实例的 app-password、cdc-password 复制成本命名空间的一个 Secret（Secret 不能跨命名空间引用）。
# 密码不进命令行参数和日志：值用 kubectl 的 go-template 读出（已经是 base64，直接放进 data），
# 清单经标准输入交给 kubectl，printf 是 shell 的内建命令，不起新进程。
# 用 server-side apply：它不写 last-applied-configuration 注解，密码不会再存一份在注解里。
# 每次都以源为准整份覆盖，源里的密码换了，重跑就同步过来。
# 参数：本命名空间里的 Secret 名，以及要复制的键（每个实例都复制这几个，键名前面加上实例）。
copy_secret() { # secret 名 键...
  local name="$1" spec src inst key val manifest
  shift
  manifest="apiVersion: v1
kind: Secret
type: Opaque
metadata:
  name: $name
  namespace: $NS
data:"
  for spec in "${MYSQL_SECRETS[@]}"; do
    src="${spec%%:*}"
    inst="${spec##*:}"
    for key in "$@"; do
      val="$(kubectl -n "$MYSQL_NS" get secret "$src" -o go-template="{{index .data \"$key\"}}" 2>/dev/null)" || val=""
      if [[ -z "$val" || "$val" == "<no value>" ]]; then
        echo "secret $MYSQL_NS/$src has no key $key (is the mysql release deployed? make middleware-up)" >&2
        return 1
      fi
      manifest="$manifest
  $inst-$key: \"$val\""
    done
  done
  printf '%s\n' "$manifest" | kubectl apply --server-side --force-conflicts --field-manager=services-sh -f - >/dev/null
  echo "    secret $NS/$name synced from $MYSQL_NS"
}

# 确保 Secret risk-verify 存在：没有就随机生成一个，已经有就不动（换密钥会让手里的凭证作废，所以不自动轮换）。
# 密钥只走管道：openssl 的输出经标准输入交给 kubectl，不落盘、不打印、不进命令行参数和 shell 历史。
# 不用 apply：每次部署都会调用，apply 会用新生成的值覆盖已有的密钥。e2e 的命名空间同理（deploy_releases 共用）。
ensure_risk_verify_secret() {
  if kubectl -n "$NS" get secret "$RISK_VERIFY_SECRET" >/dev/null 2>&1; then
    echo "    secret $NS/$RISK_VERIFY_SECRET exists, kept"
    return
  fi
  openssl rand -hex 32 | kubectl -n "$NS" create secret generic "$RISK_VERIFY_SECRET" --from-file=keys=/dev/stdin >/dev/null
  echo "    secret $NS/$RISK_VERIFY_SECRET created"
}

cmd_deploy() { # [服务...]
  require_tag
  echo "==> namespace $NS"
  ensure_namespace "$NS"
  echo "==> secret"
  copy_secret "$SECRET_NAME" "${MYSQL_SECRET_KEYS[@]}"
  deploy_releases "$@"
}

# 先应用流量规则，按依赖顺序逐个 helm upgrade --install --wait，滚动完再应用 mTLS 和访问控制，最后打印 Pod。
# deploy 和 e2e-up 共用。
deploy_releases() { # [服务...]
  local s list
  list=()
  while IFS= read -r s; do list+=("$s"); done < <(ordered "$@")

  apply_priority_class
  apply_mesh_rules
  # 访问控制已经在这个命名空间里生效时，滚动之前先下发一遍：这次要是多了一条调用边（名单里多了一个身份），
  # 新的调用方起来的那一刻就得已经被允许。只在滚动之后下发的话，新 Pod 的头十秒被拒绝（PERMISSION_DENIED）；
  # 2026-12-01 order 开始调 payment 那次就是，两次取消订单被答成 503。
  # 名单还不存在时（第一次安装，或者从手写边车换过来的途中）不提前下发：那时命名空间里可能还有不在网格里的 Pod，
  # STRICT 的 mTLS 先到会把它们挡住，所以仍然是“全部滚动完再下发”（设计文档 2d 的“应用的时机”）。
  # 名单已经在，说明上一次部署时全部服务都已经是 Istio 形态。滚动之后照旧再下发一遍。
  if kubectl -n "$NS" get authorizationpolicy order-callers >/dev/null 2>&1; then
    apply_mesh_security
  fi

  # risk 要在 Secret risk-verify 存在之后才起得来（secretKeyRef 找不到会 CreateContainerConfigError）。
  for s in ${list[@]+"${list[@]}"}; do
    if [[ "$s" == risk ]]; then
      echo "==> secret $RISK_VERIFY_SECRET"
      ensure_risk_verify_secret
    fi
  done

  for s in "${list[@]}"; do
    echo "==> $s (image tag $IMAGE_TAG)"
    helm_args "$s" "$IMAGE_TAG"
    helm upgrade --install "$s" "$CHART" "${HELM_ARGS[@]}" --wait --timeout 10m >/dev/null
  done

  apply_mesh_security

  echo "==> pods"
  kubectl -n "$NS" get pods -o wide
}

cmd_status() {
  echo "==> pods"
  kubectl -n "$NS" get pods -o wide
  echo "==> services"
  kubectl -n "$NS" get services
  echo "==> httproutes"
  kubectl -n "$NS" get httproutes
}

# 只渲染：不碰集群上的资源（helm template 不连集群）。没设 IMAGE_TAG 时用一个占位的 tag，输出只用来检查。
cmd_render() { # [服务]
  local s list tag="${IMAGE_TAG:-render-only}"
  list=()
  while IFS= read -r s; do list+=("$s"); done < <(ordered "$@")
  for s in "${list[@]}"; do
    helm_args "$s" "$tag"
    echo "---"
    echo "# service: $s"
    helm template "$s" "$CHART" "${HELM_ARGS[@]}"
  done
}

# ---------- 端到端测试那一套（设计文档 2c 的 10.1） ----------

# 命名空间、两个 Secret、OTLP 接收端的 Service。测试 Job 要在服务之前建（见 deploy/cluster/e2e/otlp-service.yaml），
# 它引用 root 的 Secret，所以这一步单独拿出来，scripts/cluster/e2e.sh 在建 Job 之前调用。可以重复执行。
cmd_e2e_prepare() {
  echo "==> namespace $NS"
  ensure_namespace "$NS"
  echo "==> secrets"
  copy_secret "$SECRET_NAME" "${MYSQL_SECRET_KEYS[@]}"
  copy_secret "$E2E_ROOT_SECRET" "${E2E_ROOT_SECRET_KEYS[@]}"
  echo "==> otlp receiver service"
  kubectl -n "$NS" apply -f "$E2E_MANIFESTS/otlp-service.yaml" >/dev/null
  echo "    service $NS/e2e-otlp"
  kubectl -n "$NS" apply -f "$E2E_MANIFESTS/load-serviceaccount.yaml" >/dev/null
}

cmd_e2e_up() { # [服务...]
  require_tag
  cmd_e2e_prepare
  echo "==> e2e run id $E2E_RUN_ID (KAFKA_PREFIX e2e-$E2E_RUN_ID., REDIS_PREFIX e2e-$E2E_RUN_ID:)"
  deploy_releases "$@"
}

# 先删命名空间并等它删完（服务都停了，不再写库、不再占着消费者组），再清中间件里的东西。
# 中间件的清理按 e2e- / e2e_ 前缀删，不区分运行号（scripts/cluster/e2e-lib.sh）。
# 订单库的 DROP 会复制到共用的从库；e2e_* 库不在 2b 的 MySQL chart 的 databases 里，备份不会导它们。
cmd_e2e_down() {
  echo "==> namespace $NS"
  if kubectl get namespace "$NS" >/dev/null 2>&1; then
    kubectl delete namespace "$NS" --wait --timeout 5m >/dev/null
    echo "    deleted"
  else
    echo "    not found"
  fi
  echo "==> mysql"
  e2e_drop_dbs
  echo "==> kafka"
  e2e_clean_kafka
  echo "==> redis"
  e2e_clean_redis
}

# ---------- 对账的 CronJob（设计文档 3c 的 3.7 节） ----------

RECON_MANIFEST="$ROOT/deploy/cluster/recon/cronjob.yaml"
RECON_CRONJOBS=(recon-hourly recon-daily)

# order Deployment 现在的镜像 tag：recon 要和部署着的服务是同一个提交。
current_order_tag() {
  local image
  image="$(kubectl -n "$NS" get deploy order -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null)" || image=""
  if [[ -z "$image" ]]; then
    return 1
  fi
  echo "${image##*:}"
}

cmd_recon_cron() {
  local tag="${RECON_IMAGE_TAG:-}" image
  if [[ -z "$tag" ]]; then
    tag="$(current_order_tag)" || {
      echo "cannot read the image of deploy/order in $NS; set RECON_IMAGE_TAG (or run make deploy first)" >&2
      exit 1
    }
  fi
  # 先问仓库有没有这个镜像：没有的话 CronJob 照样建出来，到点才在 Job 里 ImagePullBackOff，那时已经没人看着了。
  if ! curl -fsI -m 10 -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.oci.image.manifest.v1+json' \
    "http://$REGISTRY_ADDR/v2/oppenheimer/recon/manifests/$tag" >/dev/null 2>&1; then
    echo "image oppenheimer/recon:$tag is not in the registry $REGISTRY_ADDR (scripts/cluster/images.sh all recon with IMAGE_TAG=$tag builds it)" >&2
    exit 1
  fi
  image="$REGISTRY_ADDR/oppenheimer/recon:$tag"
  echo "==> secret (the CronJobs read $SECRET_NAME)"
  if ! kubectl -n "$NS" get secret "$SECRET_NAME" >/dev/null 2>&1; then
    echo "secret $NS/$SECRET_NAME not found; run services.sh deploy first" >&2
    exit 1
  fi
  echo "==> recon cronjobs (image $image)"
  # 不用 sed 的 / 做分隔符：镜像名里有 /。
  sed "s|__IMAGE__|$image|g" "$RECON_MANIFEST" | kubectl -n "$NS" apply -f - >/dev/null
  kubectl -n "$NS" get cronjob "${RECON_CRONJOBS[@]}"
}

# 暂停和恢复：只改 spec.suspend，不删对象，历史的 Job 还在。暂停不影响已经在跑的 Job，要停它自己 kubectl delete job。
recon_cron_suspend() { # true|false
  local c
  for c in "${RECON_CRONJOBS[@]}"; do
    kubectl -n "$NS" patch cronjob "$c" --type merge -p "{\"spec\":{\"suspend\":$1}}" >/dev/null ||
      {
        echo "cronjob $NS/$c not found; run services.sh recon-cron first" >&2
        exit 1
      }
  done
  kubectl -n "$NS" get cronjob "${RECON_CRONJOBS[@]}"
  if [[ "$1" == true ]]; then
    echo "    running jobs are not stopped:"
    kubectl -n "$NS" get jobs -l app.kubernetes.io/name=recon --no-headers 2>/dev/null | awk '$2 !~ /^1\/1$/' || true
  fi
}

# ---------- 常驻探针（设计文档 3c 的 3.6 节） ----------

PROBE_MANIFEST="$ROOT/deploy/cluster/probe/deployment.yaml"

# 把 "9001-9010,9020" 展开成每行一个 SKU。
expand_skus() {
  local part lo hi
  for part in ${1//,/ }; do
    if [[ "$part" =~ ^([0-9]+)-([0-9]+)$ ]]; then
      lo="${BASH_REMATCH[1]}"
      hi="${BASH_REMATCH[2]}"
      [[ "$hi" -ge "$lo" && $((hi - lo)) -lt 10000 ]] || return 1
      seq "$lo" "$hi"
    elif [[ "$part" =~ ^[0-9]+$ ]]; then
      echo "$part"
    else
      return 1
    fi
  done
}

# 只读：核对 SKU 在库存里都存在。库名前缀和 loadtest.sh 的 detect_dataset 一样（空表对照期间是 e2e_）。
# 不存在不替用户建：建 SKU 要选库存和商家，是压测准备的一部分。
probe_check_skus() { # SKU 列表
  local ids prefix="" pod found missing="" id
  ids="$(expand_skus "$1")" || {
    echo "invalid PROBE_SKUS '$1' (comma-separated ids and inclusive ranges, e.g. 9001-9010)" >&2
    return 1
  }
  [[ -n "$ids" ]] || {
    echo "PROBE_SKUS is empty" >&2
    return 1
  }
  if e2e_longrunning_on_e2e_dbs; then prefix="e2e_"; fi
  pod="$(e2e_mysql_pod mysql-main primary)"
  found="$(printf '%s\n' "SELECT sku_id, purchase_limit FROM ${prefix}inventory_db.sku_stock WHERE sku_id IN ($(echo "$ids" | paste -sd, -)) ORDER BY sku_id;" |
    e2e_root_sql "$pod" -N -B)"
  for id in $ids; do
    if ! echo "$found" | awk -F'\t' -v id="$id" '$1 == id {ok=1} END {exit !ok}'; then
      missing="$missing $id"
    fi
  done
  if [[ -n "$missing" ]]; then
    echo "skus not in ${prefix}inventory_db.sku_stock:$missing" >&2
    echo "create them first, e.g.: scripts/cluster/loadtest.sh skus 9001 10   (or set PROBE_SKUS)" >&2
    return 1
  fi
  # 限购不是 0 的 SKU：同一个用户号轮流重复下同一个 SKU，会被限购拒掉，探针会一直失败。
  if echo "$found" | awk -F'\t' '$2 != 0 {bad=1} END {exit !bad}'; then
    echo "some skus have purchase_limit != 0 (the probe needs 0, it reuses user ids):" >&2
    echo "$found" | awk -F'\t' '$2 != 0 {print "  sku " $1 " purchase_limit " $2}' >&2
    return 1
  fi
}

cmd_probe() {
  local tag="${PROBE_IMAGE_TAG:-}" skus="${PROBE_SKUS:-9001-9010}" image
  if [[ -z "$tag" ]]; then
    # 和 make deploy 一样按当前工作区算（有没提交的改动时带 -dirty-时间）。不沿用 order 的 tag：
    # 镜像是从工作区构建的，沿用的话会把工作区里的代码装进一个指向别的提交的名字里，
    # 而仓库里已经有同名镜像时又会跳过构建、跑的是旧代码。
    tag="$("$HERE/images.sh" tag)"
  fi
  echo "==> skus $skus"
  probe_check_skus "$skus" || exit 1
  # 同 loadtest.sh 的 ensure_image：仓库里没有这个 tag 才构建并推送。make deploy 默认不构建 chaos 镜像。
  if curl -fsI -m 10 -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.oci.image.manifest.v1+json' \
    "http://$REGISTRY_ADDR/v2/oppenheimer/chaos/manifests/$tag" >/dev/null 2>&1; then
    echo "==> chaos image $tag already in the registry"
  else
    echo "==> building chaos image $tag (from the working tree)"
    IMAGE_TAG="$tag" "$HERE/images.sh" all chaos
  fi
  image="$REGISTRY_ADDR/oppenheimer/chaos:$tag"
  echo "==> probe (image $image)"
  # 不用 sed 的 / 做分隔符：镜像名里有 /。
  sed -e "s|__IMAGE__|$image|g" -e "s|__IMAGE_TAG__|$tag|g" -e "s|__PROBE_SKUS__|$skus|g" \
    -e "s|__LB_GATEWAY_IP__|$LB_GATEWAY_IP|g" "$PROBE_MANIFEST" | kubectl -n "$NS" apply -f - >/dev/null
  kubectl -n "$NS" get deployment probe
}

# 停和启：只改副本数。Deployment 的 replicas 写在清单里，下一次 probe（apply）会改回 1。
probe_scale() { # 副本数
  kubectl -n "$NS" scale deployment probe --replicas="$1" >/dev/null ||
    {
      echo "deployment $NS/probe not found; run services.sh probe first" >&2
      exit 1
    }
  kubectl -n "$NS" get deployment probe
}

# ---------- 常驻的核对：钱的笔数和金额（设计文档 3c 第 8 节）、库存的计数对流水、派生数据的变更（设计文档 3e） ----------
# 三个都是 recon 镜像里的一个子命令，装法相同：按当前工作区算 tag，仓库里没有就构建推送，填占位符后 apply 并等就绪。

# 装一个常驻的核对：<名字> <清单> <tag 的覆盖值>
install_recon_watcher() {
  local name="$1" manifest="$2" tag="$3" image
  # 和 probe 一样按当前工作区算 tag：这些子命令在 recon 里是后加的，沿用现在部署的 tag 可能拿到没有它的旧镜像。
  [[ -n "$tag" ]] || tag="$("$HERE/images.sh" tag)"
  if curl -fsI -m 10 -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.oci.image.manifest.v1+json' \
    "http://$REGISTRY_ADDR/v2/oppenheimer/recon/manifests/$tag" >/dev/null 2>&1; then
    echo "==> recon image $tag already in the registry"
  else
    echo "==> building recon image $tag (from the working tree)"
    IMAGE_TAG="$tag" "$HERE/images.sh" all recon
  fi
  if ! kubectl -n "$NS" get secret "$SECRET_NAME" >/dev/null 2>&1; then
    echo "secret $NS/$SECRET_NAME not found; run services.sh deploy first" >&2
    exit 1
  fi
  image="$REGISTRY_ADDR/oppenheimer/recon:$tag"
  echo "==> $name (image $image)"
  sed -e "s|__IMAGE__|$image|g" -e "s|__IMAGE_TAG__|$tag|g" "$manifest" | kubectl -n "$NS" apply -f - >/dev/null
  kubectl -n "$NS" rollout status deployment "$name" --timeout=120s
}

cmd_recon_totals() { install_recon_watcher recon-totals "$ROOT/deploy/cluster/recon/totals.yaml" "${RECON_TOTALS_IMAGE_TAG:-}"; }
cmd_recon_stock() { install_recon_watcher recon-stock "$ROOT/deploy/cluster/recon/stock.yaml" "${RECON_STOCK_IMAGE_TAG:-}"; }
cmd_recon_changes() { install_recon_watcher recon-changes "$ROOT/deploy/cluster/recon/changes.yaml" "${RECON_CHANGES_IMAGE_TAG:-}"; }

cmd="${1:-}"
[[ -n "$cmd" ]] || usage
shift
case "$cmd" in
deploy) cmd_deploy "$@" ;;
status) cmd_status ;;
render) cmd_render "$@" ;;
e2e-prepare)
  use_e2e
  cmd_e2e_prepare
  ;;
e2e-up)
  use_e2e
  cmd_e2e_up "$@"
  ;;
e2e-down)
  use_e2e
  cmd_e2e_down
  ;;
e2e-render)
  use_e2e
  cmd_render "$@"
  ;;
recon-cron) cmd_recon_cron ;;
recon-cron-suspend) recon_cron_suspend true ;;
recon-cron-resume) recon_cron_suspend false ;;
recon-totals) cmd_recon_totals ;;
recon-stock) cmd_recon_stock ;;
recon-changes) cmd_recon_changes ;;
probe) cmd_probe ;;
probe-stop) probe_scale 0 ;;
probe-start) probe_scale 1 ;;
*) usage ;;
esac
