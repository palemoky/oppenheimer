#!/usr/bin/env bash
# 在 MacBook 上给集群装可观测的后端（设计文档 3a、ADR-0030）。每个子命令都可以重复运行。
#
#   monitoring.sh kps               kube-prometheus-stack：Prometheus、Alertmanager、Grafana、node-exporter、kube-state-metrics
#   monitoring.sh loki              Loki（单体模式，日志）
#   monitoring.sh tempo             Tempo（单体模式，链路；带 metrics-generator），并 apply Grafana 的数据源
#   monitoring.sh collector         OpenTelemetry Collector：gateway（Deployment，收 OTLP 转发给后端）和 agent（DaemonSet，读容器日志）
#   monitoring.sh exporters         MySQL、Redis 的 exporter（多目标模式，各一个 Deployment）、MySQL 的监控账号、Kafka 和入口 Envoy 的 PodMonitor
#   monitoring.sh istio             Istio 边车的 PodMonitor 和 istiod 的 ServiceMonitor（边车指标的标签裁剪在 mesh.sh up 提交的 Telemetry 里）
#   monitoring.sh keda              KEDA（命名空间 keda）：按 Prometheus 里的请求速率伸缩 gateway、order 用的；要在 services.sh deploy 之前装（chart 里有 ScaledObject）
#   monitoring.sh datasources       只 apply Grafana 的 Loki 和 Tempo 数据源（tempo 已经包含这一步）
#   monitoring.sh dashboards        把 deploy/cluster/monitoring/dashboards/*.json 做成 ConfigMap，Grafana 自动加载到文件夹 Oppenheimer
#   monitoring.sh rules             把 deploy/cluster/monitoring/rules/*.yaml（PrometheusRule，SLO 的记录规则和告警）服务端 apply 到集群，
#                                   删掉仓库里已经没有的；下发前先 promtool check rules（要 make promtool yq 装好 ./bin）；
#                                   规则的单元测试是 make rules-test，这里不跑
#   monitoring.sh alertmanager      Alertmanager 的配置（deploy/cluster/monitoring/alertmanager/）：路由、分组、抑制、Telegram 的模板。
#                                   做成 Secret alertmanager-oppenheimer，Alertmanager 自己重新加载，不重启。Telegram 的 token 和会话号
#                                   从仓库根目录的 .env 读（TELEGRAM_BOT_TOKEN、TELEGRAM_CHAT_ID，不入库）；没有就只发 webhook。
#                                   .env 里 AGENT_WEBHOOK=1 时两个接收端多发一份给诊断 Agent（没写或 0 就不发，Agent 没在跑时会发送失败）；
#                                   命令行上的环境变量 AGENT_WEBHOOK 优先于 .env，用来临时覆盖一次。
#                                   下发前先 amtool check-config（要 make amtool）。kps 会先调用它（Secret 要先于 Alertmanager 存在）
#   monitoring.sh alertsink         告警的 webhook 接收端（Deployment alertsink，只打日志、记数；chaos 镜像，仓库里没有就构建）
#   monitoring.sh agent             诊断 Agent（设计文档 3d，Deployment agent，services/agent；镜像仓库里没有就构建）：只读的 RBAC、存诊断记录的卷、
#                                   Secret agent-llm（.env 里的 ANTHROPIC_API_KEY、DEEPSEEK_API_KEY 等，
#                                   一个都没有就不建，Agent 照常起来但每次诊断都以 api_error 结束）；模型的后端由 .env 的 AGENT_PROVIDER、AGENT_MODEL 选。
#                                   不在 up 里。Alertmanager 的第二个 webhook 地址要另外打开：.env 里写 AGENT_WEBHOOK=1，再 monitoring.sh alertmanager
#   monitoring.sh podstat           按 Pod 的 TCP 重传和容器里按 origin 的匿名内存（设计文档 6b-pod-stats，DaemonSet podstat，
#                                   hostPID、只读；镜像同 agent，仓库里没有就构建）。不在 up 里
#   monitoring.sh opsnotes          ConfigMap agent-ops-notes（给诊断 Agent 的“计划内的事”的备注）：只声明它存在，不带 data。
#                                   服务端 apply、不加 --force-conflicts，不会冲掉脚本和人写进去的 data（agent 和 up 里也会调）
#   monitoring.sh alerts            只读：Alertmanager 里现在的告警（含被抑制、被静默的）
#   monitoring.sh silence '<匹配>' <时长> '<原因>'
#                                   加一条静默，例如 silence 'alertname=ProbeNoData' 2h '正式压测，探针停了'；多个匹配用空格分开。
#                                   计划内的操作之前加，原因必须写。silence list 列出现有的，silence expire <id> 提前结束一条
#   monitoring.sh inhibit-test      在集群上核对抑制规则：按 alertmanager/tests/inhibit.txt 塞合成的告警（4 分钟后自己过期，
#                                   不动任何组件，不发 Telegram），看每一条有没有被抑制、被谁抑制。改了 inhibit_rules 之后跑
#   monitoring.sh up                按顺序装全部：kps、loki、tempo、collector、exporters、istio、keda、dashboards、rules、alertsink
#   monitoring.sh agentmysql        诊断 Agent 的 MySQL 只读账号（Secret agent-mysql-auth 和三个主库上的账号 agent）；可以重复执行，不重启 MySQL
#   monitoring.sh status            只读：Pod 在哪个节点、卷、Helm release、Prometheus 的抓取目标里不健康的
#   monitoring.sh password          打印 Grafana 的管理员密码
#   monitoring.sh forward <名字>    端口转发到本机：prometheus（9090）、alertmanager（9093）。Ctrl-C 结束
#   monitoring.sh promql '<查询>'   对集群里的 Prometheus 执行一次即时查询，打印 JSON（脚本和排查用）
#
# 用 $KUBECONFIG_OUT 指向的 kubeconfig，不看当前的 context：这台机器上还有 OrbStack 的集群。
# 版本来自 cluster.env。在 macOS 自带的 bash 3.2 上运行。
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=scripts/cluster/cluster.env
source "$HERE/cluster.env"
ROOT="$(cd "$HERE/../.." && pwd)"
DEPLOY="$ROOT/deploy/cluster/monitoring"

export KUBECONFIG="$KUBECONFIG_OUT"
if [[ ! -f "$KUBECONFIG" ]]; then
  echo "$KUBECONFIG not found; run scripts/cluster/k3s.sh kubeconfig first" >&2
  exit 1
fi

NS="monitoring"
KPS_RELEASE="kps" # 资源名的前缀：kps-grafana、prometheus-kps-prometheus-0 ……

server_ip() {
  local spec
  for spec in "${NODES[@]}"; do
    if [[ "${spec%%:*}" == "k3s-server" ]]; then
      echo "$spec" | cut -d: -f2
      return 0
    fi
  done
  echo "k3s-server not found in cluster.env" >&2
  return 1
}

render() {
  sed -e "s#__SERVER_IP__#$(server_ip)#g" \
    -e "s#__PROMETHEUS_TAG__#$PROMETHEUS_VERSION#g" \
    -e "s#__GRAFANA_HOST__#$GRAFANA_HOST#g" \
    -e "s#__MYSQLD_EXPORTER_TAG__#$MYSQLD_EXPORTER_VERSION#g" \
    -e "s#__REDIS_EXPORTER_TAG__#$REDIS_EXPORTER_VERSION#g" \
    "$1"
}

# 经代理拉 chart 可能断：重试三次。
helm_retry() {
  local i
  for i in 1 2 3; do
    if "$@"; then return 0; fi
    echo "    helm failed (attempt $i), retrying in 10 s" >&2
    sleep 10
  done
  return 1
}

ensure_ns() {
  kubectl get namespace "$NS" >/dev/null 2>&1 || kubectl create namespace "$NS" >/dev/null
}

# Grafana 的管理员密码：第一次随机生成，之后不动（重跑不会换密码）。
ensure_grafana_secret() {
  if kubectl -n "$NS" get secret grafana-admin >/dev/null 2>&1; then
    return 0
  fi
  local pw
  # 不用 tr </dev/urandom | head：head 拿够就退出，tr 收到 SIGPIPE，在 pipefail 下整个脚本无声地退出。
  pw="$(openssl rand -hex 16)"
  kubectl -n "$NS" create secret generic grafana-admin \
    --from-literal=admin-user=admin --from-literal=admin-password="$pw" >/dev/null
  echo "==> generated the Grafana admin password (monitoring.sh password prints it)"
}

# 从仓库根目录的 .env 取一个变量的值（KEY=value 或 export KEY=value，值可以带引号）。不 source 整个文件：
# 里面可能有别的东西，而且 source 会执行它。值只进变量，不打印。
dotenv() { # <变量名>
  [[ -f "$ROOT/.env" ]] || return 0
  sed -n -E -e "s/^[[:space:]]*(export[[:space:]]+)?$1=//p" "$ROOT/.env" | tail -n 1 |
    sed -E -e 's/[[:space:]]+$//' -e 's/^"(.*)"$/\1/' -e "s/^'(.*)'\$/\1/"
}

# Alertmanager 的配置（设计文档 3c 的 3.5）。Secret alertmanager-oppenheimer 里三个键：
#   alertmanager.yaml   渲染过的配置（会话号填好，或者去掉了 Telegram 那一段）
#   oppenheimer.tmpl    通知的模板
#   telegram-token      机器人的 token（有的话）。operator 把 Secret 里的其他键原样挂到 /etc/alertmanager/config/，
#                       配置里用 bot_token_file 指过去，token 不出现在配置里
# 内容经文件交给 kubectl（--from-file），不出现在命令行参数里；服务端 apply，不留 last-applied 注解。
# Secret 变了之后 operator 重新生成配置，Alertmanager 的 config-reloader 自己加载，不用重启（约一分钟内）。
AM_SECRET="alertmanager-oppenheimer"
cmd_alertmanager() {
  if ! command -v amtool >/dev/null 2>&1 && [[ ! -x "$ROOT/bin/amtool" ]]; then
    echo "amtool not found; run 'make amtool' in the repo root (installs into ./bin)" >&2
    return 1
  fi
  # AGENT_WEBHOOK=1 时 Alertmanager 的两个接收端多发一份给 Agent（见 alertmanager.yaml 的 agent-begin）；
  # 不是 1 就去掉那一段：Agent 没在跑时 Alertmanager 会一直发送失败，还会为此自己报警。
  # 值从 .env 读，所以重跑这一步（包括 up）不会把开关悄悄改回去；命令行上的环境变量优先，用来临时覆盖一次。
  # 导出给 alertmanager-test.sh --render 读。
  local agent_webhook="${AGENT_WEBHOOK:-$(dotenv AGENT_WEBHOOK)}"
  agent_webhook="${agent_webhook:-0}"
  if [[ "$agent_webhook" != 0 && "$agent_webhook" != 1 ]]; then
    echo "AGENT_WEBHOOK must be 0 or 1 (got '$agent_webhook'; check .env)" >&2
    return 1
  fi
  export AGENT_WEBHOOK="$agent_webhook"
  "$ROOT/scripts/alertmanager-test.sh" >/dev/null || {
    echo "alertmanager config check failed; run make alertmanager-test to see why" >&2
    return 1
  }
  ensure_ns
  local dir token chat
  dir="$(mktemp -d)"
  token="$(dotenv TELEGRAM_BOT_TOKEN)"
  chat="$(dotenv TELEGRAM_CHAT_ID)"
  if [[ -n "$token" && -n "$chat" ]]; then
    "$ROOT/scripts/alertmanager-test.sh" --render "$dir" "$chat"
    (umask 077 && printf '%s' "$token" >"$dir/telegram-token")
    echo "==> alertmanager config: webhook + Telegram for critical (agent webhook: ${AGENT_WEBHOOK:-0})"
  else
    "$ROOT/scripts/alertmanager-test.sh" --render "$dir"
    echo "==> alertmanager config: webhook only (TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID not both set in .env; agent webhook: ${AGENT_WEBHOOK:-0})"
  fi
  local rc=0
  kubectl -n "$NS" create secret generic "$AM_SECRET" --from-file="$dir" --dry-run=client -o yaml |
    kubectl apply --server-side --force-conflicts --field-manager=monitoring-sh -f - >/dev/null || rc=$?
  rm -rf "${dir:?}"
  return "$rc"
}

# 告警的 webhook 接收端（设计文档 3c 第 2 节第 9 项）。镜像是 chaos 镜像里的 load alertsink，tag 按当前工作区算，
# 仓库里没有才构建并推送（同 services.sh probe）。
cmd_alertsink() {
  ensure_ns
  local tag="${ALERTSINK_IMAGE_TAG:-}" image
  [[ -n "$tag" ]] || tag="$("$HERE/images.sh" tag)"
  if curl -fsI -m 10 -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.oci.image.manifest.v1+json' \
    "http://$REGISTRY_ADDR/v2/oppenheimer/chaos/manifests/$tag" >/dev/null 2>&1; then
    echo "==> chaos image $tag already in the registry"
  else
    echo "==> building chaos image $tag (from the working tree)"
    IMAGE_TAG="$tag" "$HERE/images.sh" all chaos
  fi
  image="$REGISTRY_ADDR/oppenheimer/chaos:$tag"
  echo "==> alertsink (image $image)"
  sed -e "s|__IMAGE__|$image|g" -e "s|__IMAGE_TAG__|$tag|g" "$DEPLOY/alertsink.yaml" | kubectl apply -f - >/dev/null
  kubectl -n "$NS" rollout status deployment/alertsink --timeout=3m
}

# 运维备注的 ConfigMap（清单见 agent-ops-notes.yaml）：只声明存在，不带 data。服务端 apply，字段管理者名同别的清单，
# 不加 --force-conflicts：data 里的键是 chaos-steady.sh 和人用 kubectl patch 写的（别的字段管理者），清单里没有 data，
# apply 不会动它们；真有字段冲突时宁可报错也不抢。
cmd_opsnotes() {
  ensure_ns
  kubectl apply --server-side --field-manager=monitoring-sh -f "$DEPLOY/agent-ops-notes.yaml" >/dev/null
  echo "    configmap agent-ops-notes (no data in the manifest; runtime notes are kept)"
}

# 诊断 Agent（设计文档 3d、ADR-0038）。镜像是 deploy/docker/Dockerfile 的 SERVICE=agent，tag 按当前工作区算，
# 仓库里没有才构建并推送。不在 up 里：要显式运行，而且 Alertmanager 的第二个 webhook 地址默认不下发（见 cmd_alertmanager）。
# 模型的后端：.env 的 AGENT_PROVIDER（anthropic、deepseek、openai、openai-compatible，不写就是 anthropic）、
# AGENT_MODEL、AGENT_BASE_URL、AGENT_PRICE，原样填进清单的环境变量；空着的用程序里的默认值。
# 密钥：Secret agent-llm，键名就是环境变量名，.env 里有哪个放哪个（见 AGENT_KEY_VARS）。值经文件（umask 077）交给 kubectl，
# 不出现在命令行参数里，也不打印；服务端 apply，不留 last-applied 注解。一个都没有就不建 Secret
# （清单里的 secretRef 是 optional），Agent 能起来，但每次诊断都以 api_error 结束。
AGENT_KEY_VARS=(ANTHROPIC_API_KEY DEEPSEEK_API_KEY OPENAI_API_KEY LLM_API_KEY)
cmd_agent() {
  ensure_ns
  cmd_opsnotes
  local tag="${AGENT_IMAGE_TAG:-}" image dir var val rc=0
  local -a from=() found=()
  [[ -n "$tag" ]] || tag="$("$HERE/images.sh" tag)"
  if curl -fsI -m 10 -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.oci.image.manifest.v1+json' \
    "http://$REGISTRY_ADDR/v2/oppenheimer/agent/manifests/$tag" >/dev/null 2>&1; then
    echo "==> agent image $tag already in the registry"
  else
    echo "==> building agent image $tag (from the working tree)"
    IMAGE_TAG="$tag" "$HERE/images.sh" all agent
  fi
  image="$REGISTRY_ADDR/oppenheimer/agent:$tag"
  dir="$(mktemp -d)"
  for var in "${AGENT_KEY_VARS[@]}"; do
    val="$(dotenv "$var")"
    [[ -n "$val" ]] || continue
    (umask 077 && printf '%s' "$val" >"$dir/$var")
    from+=("--from-file=$var=$dir/$var")
    found+=("$var")
  done
  val=""
  if [[ ${#found[@]} -gt 0 ]]; then
    echo "==> secret agent-llm (from .env: ${found[*]})"
    kubectl -n "$NS" create secret generic agent-llm "${from[@]}" --dry-run=client -o yaml |
      kubectl apply --server-side --force-conflicts --field-manager=monitoring-sh -f - >/dev/null || rc=$?
  else
    echo "==> note: none of ${AGENT_KEY_VARS[*]} is set in .env; secret agent-llm is not created." >&2
    echo "    The agent will run, but every diagnosis will end in api_error until a key is added and this command is run again." >&2
  fi
  rm -rf "${dir:?}"
  [[ $rc -eq 0 ]] || return "$rc"
  local provider model base_url price
  provider="$(dotenv AGENT_PROVIDER)"
  model="$(dotenv AGENT_MODEL)"
  base_url="$(dotenv AGENT_BASE_URL)"
  price="$(dotenv AGENT_PRICE)"
  echo "==> agent backend: provider ${provider:-anthropic (default)}, model ${model:-provider default}"
  echo "==> agent (image $image)"
  sed -e "s|__IMAGE__|$image|g" -e "s|__IMAGE_TAG__|$tag|g" \
    -e "s|__AGENT_PROVIDER__|$provider|g" -e "s|__AGENT_MODEL__|$model|g" \
    -e "s|__AGENT_BASE_URL__|$base_url|g" -e "s|__AGENT_PRICE__|$price|g" "$DEPLOY/agent.yaml" | kubectl apply -f - >/dev/null
  # 密钥是在启动时从 Secret 读进环境变量的：Secret 变了而 Pod 没变时，要重启才能用上新密钥。
  if [[ ${#found[@]} -gt 0 ]]; then
    kubectl -n "$NS" rollout restart deployment/agent >/dev/null
  fi
  kubectl -n "$NS" rollout status deployment/agent --timeout=3m
  echo "==> to send alerts to the agent, set AGENT_WEBHOOK=1 in .env, then run:"
  echo "    scripts/cluster/monitoring.sh alertmanager"
}

# podstat（设计文档 6b-pod-stats）：DaemonSet，镜像是 agent 的那个（/app/podstat）。镜像的取法同 cmd_agent。
cmd_podstat() {
  ensure_ns
  local tag="${AGENT_IMAGE_TAG:-}" image
  [[ -n "$tag" ]] || tag="$("$HERE/images.sh" tag)"
  if curl -fsI -m 10 -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.oci.image.manifest.v1+json' \
    "http://$REGISTRY_ADDR/v2/oppenheimer/agent/manifests/$tag" >/dev/null 2>&1; then
    echo "==> agent image $tag already in the registry"
  else
    echo "==> building agent image $tag (from the working tree)"
    IMAGE_TAG="$tag" "$HERE/images.sh" all agent
  fi
  image="$REGISTRY_ADDR/oppenheimer/agent:$tag"
  echo "==> podstat (image $image)"
  sed -e "s|__IMAGE__|$image|g" -e "s|__IMAGE_TAG__|$tag|g" "$DEPLOY/podstat.yaml" | kubectl apply -f - >/dev/null
  kubectl -n "$NS" rollout status daemonset/podstat --timeout=3m
}

# amtool 在 Alertmanager 的容器里就有，经 kubectl exec 用它，不用端口转发。
am_tool() {
  kubectl -n "$NS" exec "alertmanager-$KPS_RELEASE-alertmanager-0" -c alertmanager -- \
    amtool --alertmanager.url=http://localhost:9093 "$@"
}

cmd_alerts() {
  am_tool alert query --active --inhibited --silenced --unprocessed -o extended
}

# 静默（设计文档 3c 的 3.5）：人手动加的、有期限的，原因必须写。
cmd_silence() {
  case "${1:-}" in
  list) am_tool silence query -o extended ;;
  expire) am_tool silence expire "${2:?usage: monitoring.sh silence expire <id>}" ;;
  "")
    echo "usage: $0 silence '<matchers>' <duration> '<comment>' | silence list | silence expire <id>" >&2
    return 2
    ;;
  *)
    local matchers="$1" duration="${2:?duration, e.g. 2h}" comment="${3:?comment: why this silence exists}"
    # shellcheck disable=SC2086 # 多个匹配按空格拆开
    am_tool silence add --author="${USER:-monitoring-sh}" --duration="$duration" --comment="$comment" $matchers
    ;;
  esac
}

# 在集群上核对抑制规则（设计文档 3c 第 5 节第 2 层；amtool 在本机只测得了路由，测不了抑制）。
# 把 alertmanager/tests/inhibit.txt 里的告警一次塞进 Alertmanager，再从它的 API 读每一条有没有被抑制、被谁抑制。
# 每条另加三个标签：synthetic=true、run=<这一次的编号>、case=<行号>。多出来的标签不影响 equal（它只比列出的那几个）。
# critical 的合成告警会走到 Telegram，所以先加一条只匹配 synthetic=true 的静默。静默不妨碍它当抑制的源：
# 抑制看的是“源告警在不在”，不看它有没有被通知出去。告警 4 分钟后自己过期，静默 7 分钟后自己结束。
cmd_inhibit_test() {
  local file="$DEPLOY/alertmanager/tests/inhibit.txt" run end n=0 lineno=0 line expect labels
  local tmp
  tmp="$(mktemp -d)"
  run="$(date -u +%H%M%S)"
  end="$(date -u -v+4M +%Y-%m-%dT%H:%M:%SZ)"

  # 静默比告警多活 3 分钟，到点自己结束；不在退出时撤：那时告警还在，撤了它们就发出去了（第一次跑就是这样漏的）。
  am_tool silence add --author="${USER:-monitoring-sh}" --duration=7m \
    --comment="monitoring.sh inhibit-test $run: synthetic alerts, keep them off Telegram" synthetic=true severity=critical >/dev/null
  # shellcheck disable=SC2064 # 现在就展开：退出时变量已经不在作用域里
  trap "rm -rf '$tmp'" EXIT

  : >"$tmp/add.sh"
  : >"$tmp/expect.tsv"
  while IFS= read -r line || [[ -n "$line" ]]; do
    lineno=$((lineno + 1))
    [[ "$line" =~ ^[[:space:]]*(#|$) ]] && continue
    expect="$(echo "${line%%|*}" | tr -d '[:space:]')"
    labels="$(echo "${line#*|}" | sed -e 's/^ *//' -e 's/ *$//')"
    case "$expect" in
    inhibited | active) ;;
    *)
      echo "inhibit.txt:$lineno: expected 'inhibited' or 'active', got '$expect'" >&2
      return 1
      ;;
    esac
    n=$((n + 1))
    # 标签里没有空格和引号（表里自己保证），按空格拆成参数。
    echo "amtool --alertmanager.url=http://localhost:9093 alert add --end=$end $labels synthetic=true run=$run case=$lineno || exit 1" >>"$tmp/add.sh"
    printf '%s\t%s\t%s\n' "$lineno" "$expect" "$labels" >>"$tmp/expect.tsv"
  done <"$file"

  echo "adding $n synthetic alerts (run=$run, expire at $end)"
  kubectl -n "$NS" exec -i "alertmanager-$KPS_RELEASE-alertmanager-0" -c alertmanager -- sh <"$tmp/add.sh"
  # 抑制器是从告警的订阅里异步收到源告警的，等它收齐。
  sleep 10
  am_tool alert query --active --inhibited --silenced --unprocessed -o json "run=$run" >"$tmp/alerts.json"

  # 每条告警：行号、被哪些告警抑制（指纹换成名字）。
  jq -r '
    (map({key: .fingerprint, value: .labels.alertname}) | from_entries) as $names
    | .[] | [.labels.case, ([.status.inhibitedBy[]? | $names[.] // .] | unique | join(","))] | @tsv
  ' "$tmp/alerts.json" >"$tmp/got.tsv"

  local fail=0 by got
  while IFS=$'\t' read -r lineno expect labels; do
    if ! by="$(awk -F'\t' -v c="$lineno" '$1 == c { print $2; found = 1 } END { exit !found }' "$tmp/got.tsv")"; then
      echo "FAIL  line $lineno: not in Alertmanager | $labels"
      fail=$((fail + 1))
      continue
    fi
    got=active
    [[ -n "$by" ]] && got=inhibited
    if [[ "$got" == "$expect" ]]; then
      printf 'ok    %-9s %s%s\n' "$got" "$labels" "${by:+   <- $by}"
    else
      printf 'FAIL  line %s: want %s, got %s%s | %s\n' "$lineno" "$expect" "$got" "${by:+ (by $by)}" "$labels"
      fail=$((fail + 1))
    fi
  done <"$tmp/expect.tsv"
  echo "$n cases, $fail failed"
  return "$((fail > 0))"
}

cmd_kps() {
  echo "==> kube-prometheus-stack $KPS_VERSION (Prometheus $PROMETHEUS_VERSION)"
  ensure_ns
  ensure_grafana_secret
  # values 里 Alertmanager 用现成的 Secret 当配置，它要先存在。
  cmd_alertmanager
  local values
  values="$(mktemp)"
  # shellcheck disable=SC2064 # 要的就是现在展开
  trap "rm -f '$values'" EXIT
  render "$DEPLOY/kube-prometheus-stack.yaml" >"$values"
  # CRD 很大，放进 Helm 的 release 记录会超过 Secret 的上限，chart 自己用一个 Job 来装和升级。
  helm_retry helm upgrade --install "$KPS_RELEASE" kube-prometheus-stack \
    --repo https://prometheus-community.github.io/helm-charts \
    --version "$KPS_VERSION" --namespace "$NS" \
    -f "$values" --wait --timeout 10m >/dev/null
  # Prometheus 和 Alertmanager 是 operator 根据自定义资源建的 StatefulSet，helm --wait 不等它们。
  kubectl -n "$NS" wait --for=condition=Available "prometheus/$KPS_RELEASE-prometheus" --timeout=5m
  kubectl -n "$NS" wait --for=condition=Available "alertmanager/$KPS_RELEASE-alertmanager" --timeout=5m
  render "$DEPLOY/grafana-route.yaml" | kubectl apply -f - >/dev/null
  render "$DEPLOY/prometheus-write-route.yaml" | kubectl apply -f - >/dev/null
  echo "    Grafana: curl -H 'Host: $GRAFANA_HOST' http://$LB_GATEWAY_IP/  (browser: add '$LB_GATEWAY_IP $GRAFANA_HOST' to /etc/hosts)"
  echo "    remote write (k6): POST http://$LB_GATEWAY_IP/api/v1/write (any Host)"
}

# Loki 和 Tempo 的 chart 在 grafana-community 的仓库（版本和来由见 cluster.env）。values 里没有占位符，直接用。
# 镜像 tag 用 cluster.env 里的版本覆盖：chart 升级时默认的应用版本可能前移，版本以 cluster.env 为准。
cmd_loki() {
  echo "==> Loki $LOKI_VERSION (chart $LOKI_CHART_VERSION)"
  ensure_ns
  helm_retry helm upgrade --install loki loki \
    --repo "$GRAFANA_COMMUNITY_REPO" \
    --version "$LOKI_CHART_VERSION" --namespace "$NS" \
    -f "$DEPLOY/loki.yaml" --set "loki.image.tag=$LOKI_VERSION" \
    --wait --timeout 10m >/dev/null
  echo "    OTLP: http://loki.$NS:3100/otlp  (Collector 的 otlphttp 导出器 endpoint 写 http://loki.$NS:3100/otlp)"
}

OTELCOL_REPO="https://open-telemetry.github.io/opentelemetry-helm-charts"

# 先装 gateway 再装 agent：agent 把日志发给 gateway，gateway 先就绪，agent 起来时就不会一开始就发送失败。
# 镜像 tag 同样用 cluster.env 的版本覆盖（chart 默认的应用版本落后）；镜像仓库在 values 里。
cmd_collector() {
  echo "==> OpenTelemetry Collector $OTELCOL_VERSION (chart $OTELCOL_CHART_VERSION)"
  ensure_ns
  local rel
  for rel in gateway agent; do
    helm_retry helm upgrade --install "otel-$rel" opentelemetry-collector \
      --repo "$OTELCOL_REPO" \
      --version "$OTELCOL_CHART_VERSION" --namespace "$NS" \
      -f "$DEPLOY/otel-$rel.yaml" --set "image.tag=$OTELCOL_VERSION" \
      --wait --timeout 10m >/dev/null
  done
  echo "    OTLP: otel-gateway.$NS:4317 (gRPC)、otel-gateway.$NS:4318 (HTTP)；agent 在每个节点上读容器日志"
}

# MySQL、Redis 的 exporter（设计文档 3a、ADR-0030 第 8 项）。三步：
#   1. Secret mysql-exporter-auth：监控账号的密码，第一次随机生成，之后不动
#   2. 在每个 MySQL 实例的主库上建（或对齐）监控账号 exporter；账号随复制到从库，不重启任何 MySQL Pod
#   3. apply 两个 exporter 的清单和 Kafka 的 PodMonitor，等 exporter 就绪
# Kafka 一侧（broker 的 JMX exporter、Kafka Exporter）在 deploy/cluster/kafka/kafka.yaml，
# 由 middleware.sh kafka 提交（那一步会滚动重启 broker）；它不放在这里，因为 Kafka 的资源由 Strimzi 的 Operator 管，
# 和 Kafka 的其余配置在同一个文件、同一次提交里才不会漂移。PodMonitor 在这里提交，因为它依赖 kps 装的 CRD。
# 依赖：kps 已装（ScrapeConfig、PodMonitor 的 CRD），MySQL 已装（middleware.sh mysql）。
MYSQL_NS="mysql"
MYSQL_INSTANCES=(mysql-order-0 mysql-order-1 mysql-main) # 要和 middleware.sh 的 MYSQL_RELEASES、mysqld-exporter.yaml 的目标一致

ensure_mysql_exporter_secret() {
  if kubectl -n "$NS" get secret mysql-exporter-auth >/dev/null 2>&1; then
    echo "    secret mysql-exporter-auth exists, keeping it"
    return 0
  fi
  echo "    creating secret mysql-exporter-auth with a random password"
  # 密码不打印，不出现在命令行参数里：清单经标准输入交给 kubectl，printf 是 shell 的内建命令。
  # 用 create 不用 apply：client-side apply 会把整份清单（含密码）存进 last-applied-configuration 注解。
  printf 'apiVersion: v1\nkind: Secret\ntype: Opaque\nmetadata:\n  name: mysql-exporter-auth\n  namespace: %s\nstringData:\n  password: "%s"\n' \
    "$NS" "$(openssl rand -hex 16)" | kubectl create -f - >/dev/null
}

# 在一个实例的主库上建监控账号。可以重复执行：CREATE USER IF NOT EXISTS 加 ALTER USER，密码每次对齐到 Secret
# （Secret 是唯一来源，重建 Secret 后重跑一次就一致了）。
# 主库以 <实例>-primary Service 指向的 Pod 为准；从库是只读的，账号靠复制过去，所以不能直接在从库上建。
# 权限只给 REPLICATION CLIENT（SHOW REPLICA STATUS 用，也是唯一一个采集器要的权限）：
#   全局状态、全局变量走 SHOW GLOBAL STATUS/VARIABLES，不需要权限；在 MySQL 9.7.4 上只授这一个，三个采集器都成功（实测）。
#   官方文档建议的 PROCESS、SELECT 是给 processlist、information_schema 这类采集器的，我们不开，就不给；以后开了再加。
# MAX_USER_CONNECTIONS 3：exporter 每个目标最多一个连接，留一点余量；账号被滥用时也占不满 max_connections。
# 语句和密码经标准输入传给 Pod 里的 mysql 客户端，root 密码用 Pod 自己的环境变量，都不出现在任何命令行参数里。
mysql_exporter_account() { # <实例>
  local rel="$1" primary
  primary="$(kubectl -n "$MYSQL_NS" get service "$rel-primary" -o jsonpath='{.spec.selector.statefulset\.kubernetes\.io/pod-name}')"
  if [[ -z "$primary" ]]; then
    echo "    $rel-primary has no pod-name selector; is $rel installed?" >&2
    return 1
  fi
  echo "    exporter account on $primary"
  local pw
  pw="$(kubectl -n "$NS" get secret mysql-exporter-auth -o jsonpath='{.data.password}' | base64 -d)"
  # shellcheck disable=SC2016 # $MYSQL_ROOT_PASSWORD 要在 Pod 里展开
  kubectl -n "$MYSQL_NS" exec -i "$primary" -c mysql -- \
    bash -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql --no-defaults -h127.0.0.1 -uroot --connect-timeout=5' <<SQL
CREATE USER IF NOT EXISTS 'exporter'@'%' IDENTIFIED BY '$pw' WITH MAX_USER_CONNECTIONS 3;
ALTER USER 'exporter'@'%' IDENTIFIED BY '$pw' WITH MAX_USER_CONNECTIONS 3;
GRANT REPLICATION CLIENT ON *.* TO 'exporter'@'%';
SQL
}

# 诊断 Agent 的 MySQL 只读账号（阶段 6b 的 MySQL 只读工具，设计 6b 第 5.6 节）。做法和上面 exporter 的账号一样：
# Secret agent-mysql-auth（monitoring 命名空间，一个随机密码，已存在就不动）是密码的唯一来源，
# 在每个实例的主库上 CREATE USER IF NOT EXISTS 加 ALTER USER 对齐；账号靠复制到从库。不重启任何 MySQL Pod，可以重复执行。
# 权限：
#   PROCESS              看所有会话（performance_schema.processlist、threads）、SHOW ENGINE INNODB STATUS（最近一次死锁）、
#                        information_schema.INNODB_TRX（长事务）
#   REPLICATION CLIENT   SHOW REPLICA STATUS、SHOW BINARY LOG STATUS
#   SELECT ON performance_schema.*   data_locks、data_lock_waits、events_statements_current（语句摘要）
# 故意不给：任何业务库的权限（读不到订单、库存、支付的数据）、任何写权限、sys 库（视图里的函数要 EXECUTE，用不着）。
# PROCESS 能看到别的会话的 SQL 原文，这是它本来的含义；工具给模型的是语句摘要（字面值是 ?）。
# MAX_USER_CONNECTIONS 5：工具的连接池每个实例最多 2 个，留一点余量；账号被滥用时占不满 max_connections。
ensure_agent_mysql_secret() {
  if kubectl -n "$NS" get secret agent-mysql-auth >/dev/null 2>&1; then
    echo "    secret agent-mysql-auth exists, keeping it"
    return 0
  fi
  echo "    creating secret agent-mysql-auth with a random password"
  printf 'apiVersion: v1\nkind: Secret\ntype: Opaque\nmetadata:\n  name: agent-mysql-auth\n  namespace: %s\nstringData:\n  password: "%s"\n' \
    "$NS" "$(openssl rand -hex 16)" | kubectl create -f - >/dev/null
}

agent_mysql_account() { # <实例>
  local rel="$1" primary
  primary="$(kubectl -n "$MYSQL_NS" get service "$rel-primary" -o jsonpath='{.spec.selector.statefulset\.kubernetes\.io/pod-name}')"
  if [[ -z "$primary" ]]; then
    echo "    $rel-primary has no pod-name selector; is $rel installed?" >&2
    return 1
  fi
  echo "    agent account on $primary"
  local pw
  pw="$(kubectl -n "$NS" get secret agent-mysql-auth -o jsonpath='{.data.password}' | base64 -d)"
  # shellcheck disable=SC2016 # $MYSQL_ROOT_PASSWORD 要在 Pod 里展开
  kubectl -n "$MYSQL_NS" exec -i "$primary" -c mysql -- \
    bash -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql --no-defaults -h127.0.0.1 -uroot --connect-timeout=5' <<SQL
CREATE USER IF NOT EXISTS 'agent'@'%' IDENTIFIED BY '$pw' WITH MAX_USER_CONNECTIONS 5;
ALTER USER 'agent'@'%' IDENTIFIED BY '$pw' WITH MAX_USER_CONNECTIONS 5;
GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'agent'@'%';
GRANT SELECT ON performance_schema.* TO 'agent'@'%';
SQL
}

cmd_agentmysql() {
  echo "==> agent's read-only MySQL account (agent@%, on the primary of each instance)"
  ensure_ns
  ensure_agent_mysql_secret
  local rel
  for rel in "${MYSQL_INSTANCES[@]}"; do
    agent_mysql_account "$rel"
  done
}

cmd_exporters() {
  echo "==> exporters: mysqld_exporter $MYSQLD_EXPORTER_VERSION, redis_exporter $REDIS_EXPORTER_VERSION"
  ensure_ns
  ensure_mysql_exporter_secret
  local rel
  for rel in "${MYSQL_INSTANCES[@]}"; do
    mysql_exporter_account "$rel"
  done
  local f
  for f in mysqld-exporter redis-exporter kafka-podmonitor ingress-podmonitor; do
    render "$DEPLOY/$f.yaml" | kubectl apply -f - >/dev/null
  done
  kubectl -n "$NS" rollout status deployment/mysqld-exporter --timeout=3m
  kubectl -n "$NS" rollout status deployment/redis-exporter --timeout=3m
  echo "    targets show up in Prometheus within one scrape interval (30 s); check: $0 status"
  echo "    Kafka: broker 和 Kafka Exporter 的指标要 middleware.sh kafka 提交 metricsConfig 之后才有（会滚动重启 broker）"
}

# Istio 的抓取对象。只依赖 kps 的 CRD，不依赖 Istio 装没装：istiod、边车不在时 Prometheus 里这两个目标是空的。
# 指标要有数据，要 mesh.sh up（Telemetry 和 proxyStatsMatcher）之后滚动重启过业务 Pod：
# 在那之前边车导出的是没裁过的标签，序列会比预期多（抓取时 metricRelabelings 只留了要用的指标名，不裁标签）。
cmd_istio() {
  echo "==> istio monitors: sidecar PodMonitor, istiod ServiceMonitor"
  ensure_ns
  render "$DEPLOY/istio-monitors.yaml" | kubectl apply -f - >/dev/null
  echo "    targets show up in Prometheus within one scrape interval (30 s); check: $0 status"
}

# KEDA（设计文档 3a 的 3.8）。装在自己的命名空间 keda：它是集群级的组件（一个聚合 API、一个准入 webhook、几个 CRD），
# 不属于可观测的后端；放在这个脚本里是因为它依赖 kps 的 CRD（ServiceMonitor）并且读的是这里装的 Prometheus。
# 业务服务的 chart 里有 ScaledObject，所以它要在 services.sh deploy 之前装好（CRD 不在时 helm 会直接失败）。
KEDA_NS="keda"
cmd_keda() {
  echo "==> KEDA $KEDA_VERSION"
  kubectl get namespace "$KEDA_NS" >/dev/null 2>&1 || kubectl create namespace "$KEDA_NS" >/dev/null
  helm_retry helm upgrade --install keda keda \
    --repo https://kedacore.github.io/charts \
    --version "$KEDA_VERSION" --namespace "$KEDA_NS" \
    -f "$DEPLOY/keda.yaml" --wait --timeout 10m >/dev/null
  # helm --wait 只等 Deployment；聚合 API 要 apiserver 探测到后端才可用，在那之前 HPA 取不到数。
  kubectl wait --for=condition=Available apiservice/v1beta1.external.metrics.k8s.io --timeout=2m
}

cmd_tempo() {
  echo "==> Tempo $TEMPO_VERSION (chart $TEMPO_CHART_VERSION)"
  ensure_ns
  helm_retry helm upgrade --install tempo tempo \
    --repo "$GRAFANA_COMMUNITY_REPO" \
    --version "$TEMPO_CHART_VERSION" --namespace "$NS" \
    -f "$DEPLOY/tempo.yaml" --set "tempo.tag=$TEMPO_VERSION" \
    --wait --timeout 10m >/dev/null
  echo "    OTLP: tempo.$NS:4317 (gRPC)、tempo.$NS:4318 (HTTP)"
  cmd_datasources
}

# 数据源放在 ConfigMap 里，Grafana 的 sidecar 自动加载；Loki 和 Tempo 还没装也可以先 apply。
cmd_datasources() {
  ensure_ns
  kubectl apply -f "$DEPLOY/datasources.yaml" >/dev/null
  echo "    Grafana datasources (loki, tempo) applied"
}

# 大盘的 JSON 在 deploy/cluster/monitoring/dashboards/，一个文件一个大盘，各自做成一个带 grafana_dashboard 标签的
# ConfigMap，Grafana 的 sidecar 自动加载到文件夹 Oppenheimer（不在界面上手工建，建了不留痕迹）。
# 用服务端 apply：客户端 apply 会把整个 JSON 再存一份到注解里，大盘稍大就超过注解的 256 KB 上限。
# 仓库里删掉的大盘，集群上对应的 ConfigMap 也删掉（按标签 oppenheimer.dashboard 认出是这个脚本建的）。
cmd_dashboards() {
  ensure_ns
  local dir="$DEPLOY/dashboards" f name keep=" "
  for f in "$dir"/*.json; do
    [[ -e "$f" ]] || continue
    python3 -c 'import json, sys; json.load(open(sys.argv[1]))' "$f" # 不是合法的 JSON 就在这里停下
    name="dashboard-$(basename "$f" .json)"
    keep="$keep$name "
    kubectl -n "$NS" create configmap "$name" --from-file="$f" --dry-run=client -o yaml |
      kubectl label --local -f - grafana_dashboard=1 oppenheimer.dashboard=1 -o yaml |
      kubectl annotate --local -f - grafana_folder=Oppenheimer -o yaml |
      kubectl apply --server-side --force-conflicts --field-manager=monitoring-sh -f - >/dev/null
    echo "    $name"
  done
  for name in $(kubectl -n "$NS" get configmap -l oppenheimer.dashboard=1 -o jsonpath='{.items[*].metadata.name}'); do
    if [[ "$keep" != *" $name "* ]]; then
      kubectl -n "$NS" delete configmap "$name" >/dev/null
      echo "    removed $name"
    fi
  done
}

# 规则（设计文档 3c 的 3.2、3.3）在 deploy/cluster/monitoring/rules/，一个文件一个 PrometheusRule，带标签 oppenheimer.rules=1，
# kps 的 Prometheus 按 ruleSelector 自动加载（operator 把它们转成规则文件，不用重启）。
# 下发前先用 promtool 检查：先把每个清单的 .spec.groups 抽成纯规则文件（scripts/rules-test.sh --extract），再 promtool check rules。
# 服务端 apply，字段管理者名同大盘；仓库里删掉的规则文件，集群上对应的 PrometheusRule 也删掉（按标签认）。
# 依赖：kps 已装（PrometheusRule 的 CRD）。
cmd_rules() {
  local dir="$DEPLOY/rules" f name keep=" " tmp
  if ! command -v promtool >/dev/null 2>&1 && [[ ! -x "$ROOT/bin/promtool" ]]; then
    echo "promtool not found; run 'make promtool yq' in the repo root (installs into ./bin)" >&2
    return 1
  fi
  if ! command -v yq >/dev/null 2>&1 && [[ ! -x "$ROOT/bin/yq" ]]; then
    echo "yq not found; run 'make promtool yq' in the repo root (installs into ./bin)" >&2
    return 1
  fi
  tmp="$(mktemp -d)"
  PATH="$ROOT/bin:$PATH"
  "$ROOT/scripts/rules-test.sh" --extract "$tmp"
  if ! promtool check rules "$tmp"/*.yaml; then
    rm -rf "${tmp:?}"
    return 1
  fi
  rm -rf "${tmp:?}"
  ensure_ns
  for f in "$dir"/*.yaml; do
    [[ -e "$f" ]] || continue
    name="$(yq '.metadata.name' "$f")"
    keep="$keep$name "
    kubectl apply --server-side --force-conflicts --field-manager=monitoring-sh -f "$f" >/dev/null
    echo "    $name"
  done
  for name in $(kubectl -n "$NS" get prometheusrule -l oppenheimer.rules=1 -o jsonpath='{.items[*].metadata.name}'); do
    if [[ "$keep" != *" $name "* ]]; then
      kubectl -n "$NS" delete prometheusrule "$name" >/dev/null
      echo "    removed $name"
    fi
  done
}

cmd_status() {
  kubectl -n "$NS" get pods -o wide
  kubectl -n "$NS" get pvc
  helm -n "$NS" list
  echo "==> scrape targets that are not up:"
  cmd_promql 'up == 0' | python3 -c '
import json, sys
r = json.load(sys.stdin)["data"]["result"]
for s in r:
    m = s["metric"]
    print("   ", m.get("job"), m.get("instance"))
print("    (none)" if not r else "    %d down" % len(r))'
  # exporter 抓取本身成功（up 1）不代表数据库是好的：连不上时 exporter 照样返回 200，只是 mysql_up、redis_up 是 0。
  echo "==> databases the exporters cannot reach (mysql_up / redis_up == 0):"
  cmd_promql '{__name__=~"mysql_up|redis_up"} == 0' | python3 -c '
import json, sys
r = json.load(sys.stdin)["data"]["result"]
for s in r:
    m = s["metric"]
    print("   ", m.get("job"), m.get("instance"))
print("    (none)" if not r else "    %d unreachable" % len(r))'
}

cmd_password() {
  kubectl -n "$NS" get secret grafana-admin -o jsonpath='{.data.admin-password}' | base64 -d
  echo
}

cmd_forward() {
  case "${1:-}" in
  prometheus) kubectl -n "$NS" port-forward "svc/$KPS_RELEASE-prometheus" 9090:9090 ;;
  alertmanager) kubectl -n "$NS" port-forward "svc/$KPS_RELEASE-alertmanager" 9093:9093 ;;
  *)
    echo "usage: $0 forward prometheus|alertmanager" >&2
    return 2
    ;;
  esac
}

# 经 apiserver 的代理访问 Prometheus，不用另开端口转发。
cmd_promql() {
  local q="${1:?usage: monitoring.sh promql '<query>'}"
  kubectl get --raw \
    "/api/v1/namespaces/$NS/services/http:$KPS_RELEASE-prometheus:9090/proxy/api/v1/query?query=$(python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1]))' "$q")"
}

cmd="${1:-}"
shift || true
case "$cmd" in
kps) cmd_kps ;;
loki) cmd_loki ;;
tempo) cmd_tempo ;;
collector) cmd_collector ;;
datasources) cmd_datasources ;;
exporters) cmd_exporters ;;
istio) cmd_istio ;;
keda) cmd_keda ;;
dashboards) cmd_dashboards ;;
rules) cmd_rules ;;
alertmanager) cmd_alertmanager ;;
alertsink) cmd_alertsink ;;
agent) cmd_agent ;;
podstat) cmd_podstat ;;
agentmysql) cmd_agentmysql ;;
opsnotes) cmd_opsnotes ;;
alerts) cmd_alerts ;;
silence) cmd_silence "$@" ;;
inhibit-test) cmd_inhibit_test ;;
up)
  cmd_kps
  cmd_loki
  cmd_tempo
  cmd_collector
  cmd_exporters
  cmd_istio
  cmd_keda
  cmd_dashboards
  cmd_rules
  cmd_alertsink
  cmd_opsnotes
  ;;
status) cmd_status ;;
password) cmd_password ;;
forward) cmd_forward "$@" ;;
promql) cmd_promql "$@" ;;
*)
  echo "usage: $0 kps | loki | tempo | collector | exporters | istio | keda | dashboards | rules | alertmanager | alertsink | agent | podstat | agentmysql | opsnotes | alerts | silence ... | inhibit-test | datasources | up | status | password | forward <name> | promql '<query>'" >&2
  exit 2
  ;;
esac
