#!/usr/bin/env bash
# 诊断 Agent 的评测编排（make agent-eval-build / agent-eval / agent-eval-status）。
# 对一串场景逐个做：注入 -> 等 -> 让若干个诊断 Agent 在本机并发诊断 -> 恢复。
# 注入和恢复用 chaos-run.sh，诊断用 services/agent 的 `agent eval question` 和 `agent eval diagnose`（本脚本只按命令行调用它们）。
#
#   agent-eval.sh build
#       在 services/agent 里构建二进制到 tmp/agent-eval/agent（go build ./cmd/agent）。
#       本机同时是压测的发压机，压测跑着的时候不能编译：所以构建是压测开始之前单独做的一步，run 不构建，找不到二进制就报错。
#   agent-eval.sh run --pass <名字> --variants <变体清单.json> [--skip-warmup] [--force-peak] [--skip-gate] [--redo] [--dry-run] <场景编号...>
#       一轮评测。场景按给定的顺序依次做（一次只能有一个进行中的注入）。
#         --skip-warmup  透传给 chaos-run.sh inject（压测没跑够 30 分钟也注入）
#         --force-peak   放行高峰时段（见下），并给 diagnose 带上 -force
#         --skip-gate    不做注入前的告警闸（e2e 里没有告警规则时用）
#         --redo         <场景>/state 已经是 recovered 的场景也重做（旧目录改名成带时间戳的后缀留着，不删）
#         --dry-run      不连集群、不注入、不起端口转发、不调二进制：只做不连集群的前置检查，打印将要执行的命令
#   agent-eval.sh status --pass <名字>
#       列出这一轮每个场景做到哪一步（只打印编号和状态）。
#
# 环境变量：
#   CHAOS_NS             目标命名空间，原样传给 chaos-run.sh（它自己校验），记进 pass.json
#   KUBECONFIG_OUT       kubeconfig 的路径，和别的 cluster 脚本一样读 cluster.env，默认 ~/.kube/oppenheimer.yaml
#   EVAL_PROM_PORT       Prometheus 端口转发的本机端口，默认 19090
#   EVAL_LOKI_PORT       Loki 端口转发的本机端口，默认 13100
#   EVAL_TEMPO_PORT      Tempo 端口转发的本机端口，默认 13200。只在变体清单里有变体点了工具组 tempo（tool_groups）时才起
#   EVAL_TEMPO_SVC       Tempo 的 Service，默认 tempo，HTTP 端口 3200（2026-12-06 在集群上核对过，/ready 可用）
#   EVAL_MYSQL_PORT      MySQL 端口转发的第一个本机端口，默认 13306；三组（mysql-main、mysql-order-0、mysql-order-1）依次加一。
#                        只在有变体点了工具组 mysql 时才起；密码从 Secret monitoring/agent-mysql-auth 读，
#                        经环境变量 MYSQL_AGENT_PASSWORD 交给评测进程（不进命令行、不落盘）。账号由 monitoring.sh agentmysql 建
#   EVAL_KNOWLEDGE_REF   工具组 knowledge 的语料取哪个提交时的 docs/，默认 ab31ad7（2026-11-24，故障实验的设计写出来之前）。
#                        只在有变体点了工具组 knowledge 时才用：导出到 tmp/agent-eval/knowledge-<提交>/，提交号记进 pass.json。
#                        现在的 docs/ 里写着场景的答案，换成更晚的提交会泄题（设计 6b 接入检索第 3 节）
#   EVAL_PROM_SVC        Prometheus 的 Service（命名空间 monitoring，端口 9090），默认 kps-prometheus
#                        （monitoring.sh 的 cmd_forward 里是 svc/$KPS_RELEASE-prometheus，KPS_RELEASE=kps）
#   EVAL_LOKI_SVC        Loki 的 Service，默认 loki，端口 3100（monitoring.sh 里没有 Loki 的端口转发，
#                        名字和端口来自它的 cmd_loki 打印的 http://loki.monitoring:3100，没有在集群上核对过）
#   EVAL_KUBE_IMPERSONATE  diagnose 用的身份，默认 system:serviceaccount:monitoring:agent
#   EVAL_CONCURRENCY     diagnose 的并发数（-concurrency），默认 12
#   GATE_QUIET_S         注入前的闸：“其余的告警”连续这么多秒都是空的才注入，默认 300
#   GATE_MAX_WAIT_S      闸最多等多久，等不到也照样往下做，默认 1800
#
# 对照场景：编号以 c 开头（c001、c002），“没有故障”的对照。不注入、不恢复、不需要 chaos/scenarios/<号>/：
#   闸 -> 记下此刻为 started -> agent eval question -since <started> -wait 15s -pending-wait 0（不带 -report，问的是巡检问题）
#   -> agent eval diagnose（不带 -fault-ends-at）-> 状态 recovered。可以排在场景列表的任何位置。
#
# 每个场景的步骤：
#   1. 前置检查，任何一项不过就停，不注入：二进制存在；变体清单存在且是合法 JSON；chaos-run.sh status 没有进行中的运行；
#      场景目录存在、scenario.yaml 里 blind: yes、风险档不是 3（第三档一律拒绝，没有开关可以放行）。
#      场景和变体清单的检查在整轮开始之前对所有场景做一遍，不会做到第五个才发现第五个编号写错。
#   1b. 告警闸（对照场景也做）：查 Prometheus 的 /api/v1/alerts，Watchdog 忽略、burn="slow" 的慢档燃烧告警（要几小时才消）不等，
#      其余的（firing 或 pending）连续 GATE_QUIET_S 秒都是空的才往下，每 15 秒查一次，最多等 GATE_MAX_WAIT_S，等不到也照样往下做。
#      结果写 <场景>/residual.json：checked_at、waited_seconds、clean、alerts（往下做前最后一次查到的、除 Watchdog 以外的全部告警，
#      含慢档；查询一直失败时是 null，另有 error 字段）。--skip-gate 不做，也不写 residual.json。
#   2. 高峰价的闸：DeepSeek 的高峰是 UTC 周一到周五 01:00-04:00 和 06:00-10:00（左闭右开）。"现在"到"现在加 30 分钟"（带 soak 的场景再加上 soak）
#      和高峰有重叠就拒绝开始这个场景，并打印高峰到几点结束；--force-peak 放行。
#      告警闸最多让开始推迟 GATE_MAX_WAIT_S（默认 30 分钟），所以高峰价的检查做两次：闸之前一次（早拒绝，不白等），闸之后、注入之前再做一次（以真正开始的时刻算）。
#   3. 端口转发：Prometheus 和 Loki 各一个 kubectl port-forward 到本机。整轮只起一次，每个场景开始前检查还活着（进程在、
#      端口上 /-/ready 或 /ready 回得来），死了重起；脚本退出时杀掉。
#   4. 注入：chaos-run.sh inject --scenario <编号>。它的标准输出和标准错误全部进 orchestrate.log，不打印到终端
#      （它会打印场景的内容）。注入失败：记 failed-inject，停掉整轮。成功后比较注入前后的 chaos/runs/，
#      取 sealed.json 的 scenario 等于这个编号的新目录作运行号，读 state.json 的 started_at、investigate_at 和 sealed.json 的 duration。
#   5. 等和提问：没有 soak 的：agent eval question -wait 4m；有 investigate_at 的先睡到那个时刻再 -wait 15s 并带 -pending-wait 0。
#   6. 诊断：先把运维备注（monitoring 命名空间的 ConfigMap agent-ops-notes，data 的值按键名排序、空行隔开）写到 <场景>/ops-notes.txt
#      （没有或为空就是空文件），用 -ops-notes-file 传给 agent eval diagnose，-concurrency 取 EVAL_CONCURRENCY。
#      diagnose 的 -fault-ends-at 是 started_at 加 duration。退出码非 0 不算致命：记进 <场景>/problems，继续恢复。
#   7. 恢复：chaos-run.sh recover。恢复失败是致命的：state 记 failed-recover，终端醒目地打印运行号，退出码 1，不做下一个。
#   8. 注入开始之后、恢复完成之前，脚本被 Ctrl-C、TERM 或者出错退出：EXIT 的 trap 一定先调 chaos-run.sh recover
#      （先看 status，没有进行中的运行就不调）。trap 里的恢复期间忽略 INT 和 TERM（恢复要几分钟到二十几分钟，中途打断会留下故障）；
#      真要放弃，另开一个终端：scripts/cluster/chaos-run.sh recover --all。
#      Ctrl-C 发给整个前台进程组，子命令一起收到；只给本脚本的 pid 发 TERM 时，bash 要等当前的子命令结束才处理。
#
# 目录（chaos/eval/runs/ 不入库）：
#   chaos/eval/runs/<pass>/pass.json            变体清单（解析后的 JSON）、git 提交号、开始时刻、场景列表、目标命名空间
#   chaos/eval/runs/<pass>/variants.json        变体清单的副本，内容原样；diagnose 读的是这一份；续跑时和传入的比对，不一样就拒绝
#   chaos/eval/runs/<pass>/port-forward.log     两个端口转发的输出
#   chaos/eval/runs/<pass>/<场景>/chaos-run     一行：对应的运行号
#   chaos/eval/runs/<pass>/<场景>/trigger.json  agent eval question 写的
#   chaos/eval/runs/<pass>/<场景>/residual.json 注入前闸的结果
#   chaos/eval/runs/<pass>/<场景>/ops-notes.txt 这个场景诊断时用的运维备注
#   chaos/eval/runs/<pass>/<场景>/diagnose.json 和各参赛者的子目录   agent eval diagnose 写的
#   chaos/eval/runs/<pass>/<场景>/orchestrate.log  这个场景所有子命令的输出（和本脚本自己的步骤记录）
#   chaos/eval/runs/<pass>/<场景>/state         injected / asked / diagnosed / recovered / failed-inject / failed-recover
#   chaos/eval/runs/<pass>/<场景>/problems      非致命的问题（问题没写出 trigger、diagnose 退出码非 0 等），没有问题就没有这个文件
#
# 续跑：state 是 recovered 的场景跳过（--redo 例外）。state 是 failed-inject 的场景重做（旧目录改名留着）；
# 是 injected / asked / diagnosed / failed-recover 的说明上一次中途停了，要人先确认集群上干净（chaos-run.sh status），
# 再加 --redo。
#
# 终端只打印场景编号、步骤、时刻、耗时、退出码，不打印场景的任何内容（目标、方式、report 的原文、告警名、问题原文）。
# 在 macOS 自带的 bash 3.2 上运行（不用关联数组、mapfile）。
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
# shellcheck source=scripts/cluster/cluster.env
source "$HERE/cluster.env"
export KUBECONFIG="$KUBECONFIG_OUT"

CHAOS_RUN="$HERE/chaos-run.sh"
SCEN_DIR="$ROOT/chaos/scenarios"
RUNS_DIR="$ROOT/chaos/runs"
EVAL_DIR="$ROOT/chaos/eval/runs"
AGENT_BIN="$ROOT/tmp/agent-eval/agent"
TNS="${CHAOS_NS:-oppenheimer}"

# DeepSeek 的高峰时段：UTC 周一到周五，小时，左闭右开。出处：services/agent/internal/llm/price.go 的 deepseekPeak
# （2026-11-24 从 DeepSeek 的价格页抄的）。那边改了，这里要跟着改。
PEAK_WEEKDAYS="1 2 3 4 5"      # date +%u：1 是周一
PEAK_HOURS="1-4 6-10"          # 每段 起-止，UTC 小时，左闭右开
PEAK_LOOKAHEAD_S=1800          # 一个没有 soak 的场景从开始到诊断结束最多要用的时长（等告警 4 分钟、诊断十几分钟，留余量）；
                               # 带 soak 的场景再加上 soak：模型是在 soak 之后才调的

PROM_PORT="${EVAL_PROM_PORT:-19090}"
LOKI_PORT="${EVAL_LOKI_PORT:-13100}"
PROM_SVC="${EVAL_PROM_SVC:-kps-prometheus}"
LOKI_SVC="${EVAL_LOKI_SVC:-loki}"
TEMPO_PORT="${EVAL_TEMPO_PORT:-13200}"
TEMPO_SVC="${EVAL_TEMPO_SVC:-tempo}"
USE_TEMPO=0 # 1：变体清单里有变体点了工具组 tempo，cmd_run 里定
MYSQL_PORT="${EVAL_MYSQL_PORT:-13306}"
MYSQL_NS=mysql
USE_MYSQL=0 # 1：变体清单里有变体点了工具组 mysql，cmd_run 里定
# 给 -mysql-instances 的值：三组的 <组>-primary Service 各一个端口转发。组名要和 monitoring.sh 的 MYSQL_INSTANCES 一致。
mysql_instances() {
  echo "mysql-main=127.0.0.1:$MYSQL_PORT,mysql-order-0=127.0.0.1:$((MYSQL_PORT + 1)),mysql-order-1=127.0.0.1:$((MYSQL_PORT + 2))"
}
KNOWLEDGE_REF="${EVAL_KNOWLEDGE_REF:-ab31ad755ff2cc66582fbff069164ac5c4b685f5}"
KNOWLEDGE_HEADINGS="历史,怎么人为触发它" # 快照里也去掉的节
KNOWLEDGE_DIR=""
USE_KNOWLEDGE=0 # 1：变体清单里有变体点了工具组 knowledge，cmd_run 里定
MON_NS=monitoring
IMPERSONATE="${EVAL_KUBE_IMPERSONATE:-system:serviceaccount:monitoring:agent}"

EVAL_CONCURRENCY="${EVAL_CONCURRENCY:-12}"
GATE_QUIET_S="${GATE_QUIET_S:-300}"
GATE_MAX_WAIT_S="${GATE_MAX_WAIT_S:-1800}"
GATE_POLL_S=15
OPS_NOTES_CM=agent-ops-notes

QUIET_WAIT=4m   # 没有 soak 的场景：最多等多久有新告警
SOAK_WAIT=15s   # 有 soak 的场景：睡到 investigate_at 之后再等多久

die() { echo "error: $1" >&2; exit "${2:-1}"; }
now() { date -u +%Y-%m-%dT%H:%M:%SZ; }

at_epoch() { # 秒 [date 的格式] -> UTC 的时刻（BSD date 用 -r，GNU 用 -d @）
  local f="${2:-+%Y-%m-%dT%H:%M:%SZ}"
  date -u -r "$1" "$f" 2>/dev/null || date -u -d "@$1" "$f"
}
to_epoch() { # 2006-01-02T15:04:05Z -> 秒
  date -u -j -f %Y-%m-%dT%H:%M:%SZ "$1" +%s 2>/dev/null || date -u -d "$1" +%s
}
dur_s() { # 30s 5m 1h -> 秒
  local n="${1%[smh]}"
  case "$1" in
  *s) echo "$n" ;;
  *m) echo $((n * 60)) ;;
  *h) echo $((n * 3600)) ;;
  esac
}

# ---- 终端和日志 ----
SCEN_LOG=/dev/null
say() { # 场景编号 文字：终端和场景日志都写
  local line
  line="$(now) $1: $2"
  echo "$line"
  printf '%s\n' "$line" >>"$SCEN_LOG"
}
note() { printf '%s %s\n' "$(now)" "$*" >>"$SCEN_LOG"; } # 只写日志

# 执行一条命令，标准输出和标准错误全进场景日志，返回它的退出码（不触发 set -e）。
run_logged() {
  local rc=0
  "$@" >>"$SCEN_LOG" 2>&1 || rc=$?
  return "$rc"
}

# ---- scenario.yaml 的顶层标量（只读顶层的 键: 值；不打印）----
yget() { # 编号 键
  local v
  v="$(sed -n "s/^$2:[[:space:]]*//p" "$SCEN_DIR/$1/scenario.yaml" | head -n 1 | sed 's/[[:space:]]*$//')"
  case "$v" in
  \"*\") v="${v#\"}"; v="${v%\"}" ;;
  \'*\') v="${v#\'}"; v="${v%\'}" ;;
  esac
  printf '%s' "$v"
}

# ---- 高峰闸 ----
# 现在到现在加“这个场景的 soak 加 PEAK_LOOKAHEAD_S”和高峰有重叠：打印高峰结束的时刻（秒）并返回 0；没有重叠返回 1。
# 闸在注入之前查：注入之后才发现模型调不了，这次注入就白做了。
peak_overlap() { # [soak 的秒数]
  local t0 t1 day0 off d wd w s e ws we
  t0="$(date -u +%s)"
  t1=$((t0 + ${1:-0} + PEAK_LOOKAHEAD_S))
  day0=$((t0 / 86400 * 86400))
  for off in 0 1; do # 今天和明天（窗口最长几个小时，最多跨一次午夜）
    d=$((day0 + off * 86400))
    wd="$(at_epoch "$d" +%u)"
    [[ " $PEAK_WEEKDAYS " == *" $wd "* ]] || continue
    for w in $PEAK_HOURS; do
      s="${w%-*}"
      e="${w#*-}"
      ws=$((d + s * 3600))
      we=$((d + e * 3600))
      if [[ $ws -lt $t1 && $we -gt $t0 ]]; then
        echo "$we"
        return 0
      fi
    done
  done
  return 1
}

# ---- 前置检查（不连集群的）----
need_tools() {
  local t
  for t in jq curl kubectl; do
    command -v "$t" >/dev/null 2>&1 || die "need $t" 2
  done
}

check_variants() { # 文件
  [[ -f "$1" ]] || die "variants file not found: $1" 2
  jq -e . "$1" >/dev/null 2>&1 || die "variants file is not valid JSON: $1" 2
}

is_control() { [[ "$1" =~ ^c[0-9]{3}$ ]]; } # 对照场景：没有故障

check_scenario() { # 编号
  local id="$1"
  is_control "$id" && return 0 # 对照场景没有 chaos/scenarios/<号>/
  [[ "$id" =~ ^[sc][0-9]{3}$ ]] || die "bad scenario id (want s or c + 3 digits): $id" 2
  [[ -f "$SCEN_DIR/$id/scenario.yaml" ]] || die "no such scenario: $id" 2
  [[ "$(yget "$id" blind)" == yes ]] || die "$id: not blind: yes (only scenarios proven on the cluster are evaluated)" 2
  case "$(yget "$id" risk)" in
  1 | 2) ;;
  3) die "$id: risk tier 3 is never evaluated (no override)" 2 ;;
  *) die "$id: risk must be 1 or 2" 2 ;;
  esac
}

# ---- 端口转发 ----
# shellcheck disable=SC2034 # 进程号经 pf_spec 给的变量名（PF_VAR）间接读写
PF_PROM_PID="" PF_LOKI_PID="" PF_TEMPO_PID="" PF_MYSQL0_PID="" PF_MYSQL1_PID="" PF_MYSQL2_PID="" PF_LOG=/dev/null
# 路径为空的是 TCP 的转发（MySQL）：只看本机的监听在不在。后端不通不算转发不健康——MySQL 挂了可能正是这一轮注入的故障，
# 那时要让工具自己把“连不上”告诉模型，而不是在这里停下。
pf_ready() { # 端口 路径
  if [[ -z "$2" ]]; then
    nc -z -G 3 127.0.0.1 "$1" >/dev/null 2>&1
    return
  fi
  curl -fsS --max-time 3 -o /dev/null "http://127.0.0.1:$1$2" 2>/dev/null
}
pf_alive() { # pid
  [[ -n "$1" ]] && kill -0 "$1" 2>/dev/null
}
# 一个端口转发的参数：设 PF_SVC、PF_PORT、PF_RPORT、PF_PATH 和存它进程号的变量名 PF_VAR。
pf_spec() { # prom|loki|tempo|mysql0|mysql1|mysql2
  PF_NS="$MON_NS"
  case "$1" in
  prom) PF_SVC="svc/$PROM_SVC" PF_PORT="$PROM_PORT" PF_RPORT=9090 PF_PATH=/-/ready PF_VAR=PF_PROM_PID ;;
  loki) PF_SVC="svc/$LOKI_SVC" PF_PORT="$LOKI_PORT" PF_RPORT=3100 PF_PATH=/ready PF_VAR=PF_LOKI_PID ;;
  tempo) PF_SVC="svc/$TEMPO_SVC" PF_PORT="$TEMPO_PORT" PF_RPORT=3200 PF_PATH=/ready PF_VAR=PF_TEMPO_PID ;;
  mysql0) PF_NS="$MYSQL_NS" PF_SVC=svc/mysql-main-primary PF_PORT="$MYSQL_PORT" PF_RPORT=3306 PF_PATH="" PF_VAR=PF_MYSQL0_PID ;;
  mysql1) PF_NS="$MYSQL_NS" PF_SVC=svc/mysql-order-0-primary PF_PORT="$((MYSQL_PORT + 1))" PF_RPORT=3306 PF_PATH="" PF_VAR=PF_MYSQL1_PID ;;
  mysql2) PF_NS="$MYSQL_NS" PF_SVC=svc/mysql-order-1-primary PF_PORT="$((MYSQL_PORT + 2))" PF_RPORT=3306 PF_PATH="" PF_VAR=PF_MYSQL2_PID ;;
  *) die "pf_spec: unknown port-forward $1" 2 ;;
  esac
}
# 这一轮要的端口转发：tempo 只在有变体用它时才起（不用它的轮次不该因为 Tempo 不可达而停）。
pf_names() {
  echo prom loki
  [[ "$USE_TEMPO" != 1 ]] || echo tempo
  [[ "$USE_MYSQL" != 1 ]] || echo mysql0 mysql1 mysql2
}
pf_start() { # pf_spec 的名字
  pf_spec "$1"
  kubectl -n "$PF_NS" port-forward "$PF_SVC" "$PF_PORT:$PF_RPORT" >>"$PF_LOG" 2>&1 &
  local pid=$!
  for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do
    pf_alive "$pid" || break # 起不来（端口被占、Service 不存在）：进程已经退出
    if pf_ready "$PF_PORT" "$PF_PATH"; then
      printf -v "$PF_VAR" '%s' "$pid"
      return 0
    fi
    sleep 1
  done
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  return 1
}
pf_stop() { # pf_spec 的名字
  pf_spec "$1"
  local pid="${!PF_VAR}"
  if [[ -n "$pid" ]]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  printf -v "$PF_VAR" '%s' ""
}
pf_ensure() { # 场景编号：这一轮要的都活着，死了重起；起不来返回 1
  local which
  for which in $(pf_names); do
    pf_spec "$which"
    if pf_alive "${!PF_VAR}" && pf_ready "$PF_PORT" "$PF_PATH"; then continue; fi
    say "$1" "port-forward $which not healthy, restarting"
    pf_stop "$which"
    pf_start "$which" || { say "$1" "port-forward $which failed to start (see port-forward.log)"; return 1; }
  done
}

# ---- 退出时的清理（trap）----
IN_FLIGHT=0   # 1：有注入可能在进行中，退出前必须恢复
CUR_ID="" CUR_RUN=""
cleanup() {
  local rc=$?
  trap '' INT TERM # 恢复期间不让 Ctrl-C 打断
  if [[ "$IN_FLIGHT" == 1 ]]; then
    local st
    st="$("$CHAOS_RUN" status 2>&1 || true)"
    if [[ "$st" == *"no active run"* ]]; then
      note "cleanup: no active run, nothing to recover"
    else
      echo "$(now) ${CUR_ID:-?}: exiting with an injection in flight, recovering (do not interrupt; this can take many minutes)"
      local rrc=0
      if [[ -n "$CUR_RUN" ]]; then
        "$CHAOS_RUN" recover --run "$CUR_RUN" >>"$SCEN_LOG" 2>&1 || rrc=$?
      else
        "$CHAOS_RUN" recover >>"$SCEN_LOG" 2>&1 || rrc=$?
      fi
      if [[ $rrc -ne 0 ]]; then
        [[ -z "$CUR_ID" ]] || echo failed-recover >"$EVAL_DIR/$PASS/$CUR_ID/state" 2>/dev/null || true
        banner_recover_failed "${CUR_RUN:-unknown}"
        [[ $rc -ne 0 ]] || rc=1
      else
        echo "$(now) ${CUR_ID:-?}: recovered in cleanup"
        [[ -z "$CUR_ID" ]] || echo recovered >"$EVAL_DIR/$PASS/$CUR_ID/state" 2>/dev/null || true
      fi
    fi
  fi
  pf_stop prom
  pf_stop loki
  pf_stop tempo
  pf_stop mysql0
  pf_stop mysql1
  pf_stop mysql2
  exit "$rc"
}
banner_recover_failed() { # 运行号
  {
    echo
    echo "################################################################"
    echo "#  RECOVER FAILED  run: $1  scenario: ${CUR_ID:-unknown}"
    echo "#  需要人工处理，见 chaos-run.sh 的总闸 recover --all"
    echo "#    scripts/cluster/chaos-run.sh recover --all"
    echo "################################################################"
  } >&2
}

# ---- 找运行号 ----
runs_snapshot() { # 每行一个现有的运行目录名
  local d
  for d in "$RUNS_DIR"/r*/; do
    [[ -d "$d" ]] || continue
    basename "$d"
  done
}

sleep_until() { # 秒（epoch）。分段睡，让信号能及时处理
  local t="$1" n
  while :; do
    n="$(date -u +%s)"
    [[ $n -lt $t ]] || return 0
    if [[ $((t - n)) -gt 5 ]]; then sleep 5; else sleep $((t - n)); fi
  done
}

add_problem() { # 目录 文字
  printf '%s %s\n' "$(now)" "$2" >>"$1/problems"
}


# ---- 注入前的告警闸 ----
# 查 Prometheus 的 /api/v1/alerts：Watchdog 忽略；burn="slow" 的慢档燃烧告警要几小时才消，不等；
# 其余的（firing 或 pending）连续 GATE_QUIET_S 秒都是空的才返回。每 GATE_POLL_S 秒查一次，最多等 GATE_MAX_WAIT_S，
# 等不到也返回 0（照样往下做）。结果写 <场景目录>/residual.json。查询失败重试，到上限还失败就是 alerts:null 加 error。
gate_query() { # -> 标准输出：除 Watchdog 和 severity 为 none、info 的以外的全部告警（和 agent eval question 的筛选一样），JSON 数组 [{name,state,burn}]；查询或解析失败返回非 0
  curl -fsS --max-time 10 "http://127.0.0.1:$PROM_PORT/api/v1/alerts" 2>/dev/null |
    jq -ce '[.data.alerts[] | select(.labels.alertname != "Watchdog" and ((.labels.severity // "") | IN("none", "info") | not))
             | {name: .labels.alertname, state: .state, burn: (.labels.burn // "")}]'
}
gate_wait() { # 场景编号 场景目录
  local id="$1" sdir="$2" t0 t quiet_since="" alerts="" err="" clean=false rest prev_rest="" q_rc
  t0="$(date -u +%s)"
  say "$id" "gate: waiting for no alerts (besides Watchdog and slow-burn) for ${GATE_QUIET_S}s, at most ${GATE_MAX_WAIT_S}s"
  while :; do
    t="$(date -u +%s)"
    q_rc=0
    alerts="$(gate_query)" || q_rc=$?
    if [[ $q_rc -ne 0 || -z "$alerts" ]]; then
      err="query of /api/v1/alerts failed"
      alerts=""
      quiet_since=""
      note "gate: $err"
      pf_ensure "$id" >/dev/null || true # 端口转发死了就重起；起不来下一轮再试
    else
      err=""
      rest="$(jq -r '[.[] | select(.burn != "slow")] | length' <<<"$alerts")"
      if [[ "$rest" != "$prev_rest" ]]; then
        note "gate: $rest non-slow alert(s) present"
        prev_rest="$rest"
      fi
      if [[ "$rest" == 0 ]]; then
        [[ -n "$quiet_since" ]] || quiet_since="$t"
        if [[ $((t - quiet_since)) -ge $GATE_QUIET_S ]]; then clean=true; break; fi
      else
        quiet_since=""
      fi
    fi
    if [[ $((t - t0)) -ge $GATE_MAX_WAIT_S ]]; then break; fi
    sleep_until $((t + GATE_POLL_S))
  done
  t="$(date -u +%s)"
  if [[ -n "$err" ]]; then
    jq -n --arg at "$(now)" --argjson w $((t - t0)) --arg e "$err" \
      '{checked_at: $at, waited_seconds: $w, clean: false, alerts: null, error: $e}' >"$sdir/residual.json"
    say "$id" "gate: still failing to query alerts after $((t - t0))s; continuing anyway (residual.json has the error)"
  else
    jq -n --arg at "$(now)" --argjson w $((t - t0)) --argjson c "$clean" --argjson a "$alerts" \
      '{checked_at: $at, waited_seconds: $w, clean: $c, alerts: $a}' >"$sdir/residual.json"
    if [[ "$clean" == true ]]; then
      say "$id" "gate: clean after $((t - t0))s"
    else
      say "$id" "gate: NOT clean after $((t - t0))s ($rest non-slow alert(s) still present); continuing anyway, see residual.json"
    fi
  fi
}

# ---- 高峰价的检查（闸之前和闸之后各做一次）----
# 返回 0：可以往下；1：要拒绝。$3 给了 recheck 时 --force-peak 放行不再重复打印。
peak_check() { # 场景编号 soak 的秒数 [recheck]
  local we
  if we="$(peak_overlap "$2")"; then
    if [[ "$FORCE_PEAK" == 1 ]]; then
      [[ -n "${3:-}" ]] || say "$1" "peak pricing overlaps this scenario's window (until $(at_epoch "$we")); --force-peak given, continuing"
    else
      say "$1" "refused: DeepSeek peak pricing overlaps this scenario's window, peak ends $(at_epoch "$we"); wait or use --force-peak"
      return 1
    fi
  fi
  return 0
}

# ---- 运维备注（诊断前写到场景目录，传给 diagnose）----
# 来源：monitoring 命名空间的 ConfigMap agent-ops-notes，data 的值按键名排序，空行隔开。
# 不存在或 data 为空：写空文件（照样传，空文件表示没有备注）。
write_ops_notes() { # 场景编号 场景目录
  local out rc=0
  : >"$2/ops-notes.txt"
  out="$(kubectl -n "$MON_NS" get configmap "$OPS_NOTES_CM" -o json 2>&1)" || rc=$?
  if [[ $rc -ne 0 ]]; then
    say "$1" "ops notes: configmap $OPS_NOTES_CM not readable (missing or kubectl error); empty notes file"
    note "ops notes: kubectl exit=$rc: $out"
    return 0
  fi
  if ! jq -r '(.data // {}) | to_entries | sort_by(.key) | map(.value) | join("\n\n")' <<<"$out" >"$2/ops-notes.txt.tmp" 2>>"$SCEN_LOG"; then
    rm -f "$2/ops-notes.txt.tmp"
    say "$1" "ops notes: could not parse the configmap; empty notes file"
    return 0
  fi
  mv "$2/ops-notes.txt.tmp" "$2/ops-notes.txt"
  if [[ -s "$2/ops-notes.txt" ]]; then
    say "$1" "ops notes: $(wc -c <"$2/ops-notes.txt" | tr -d ' ') bytes written"
  else
    say "$1" "ops notes: configmap has no data; empty notes file"
  fi
}

# 把 KNOWLEDGE_REF 时的文档导出到 KNOWLEDGE_DIR。每次重新导出，不信任目录里已有的：被人改过的语料看不出来。
export_knowledge() {
  local parent="$ROOT/tmp/agent-eval" tmp
  mkdir -p "$parent"
  tmp="$(mktemp -d "$parent/knowledge.XXXXXX")"
  git -C "$ROOT" archive "$KNOWLEDGE_REF" docs/runbooks docs/adr docs/postmortems | tar -x -C "$tmp" ||
    die "cannot export the knowledge snapshot at $KNOWLEDGE_REF" 2
  [[ ! -e "$KNOWLEDGE_DIR" ]] || command rm -r "$KNOWLEDGE_DIR"
  mv "$tmp" "$KNOWLEDGE_DIR"
}

# diagnose 的参数（数组 DIAG_ARGS）。$3 是故障结束的时刻，对照场景不给。
build_diag_args() { # 场景目录 [-fault-ends-at 的值]
  DIAG_ARGS=(eval diagnose -variants "$EVAL_DIR/$PASS/variants.json" -question-file "$1/trigger.json" -out "$1")
  [[ -z "${2:-}" ]] || DIAG_ARGS+=(-fault-ends-at "$2")
  DIAG_ARGS+=(-prometheus-url "http://127.0.0.1:$PROM_PORT" -loki-url "http://127.0.0.1:$LOKI_PORT"
    -kubeconfig "$KUBECONFIG" -impersonate "$IMPERSONATE" -concurrency "$EVAL_CONCURRENCY" -ops-notes-file "$1/ops-notes.txt")
  [[ "$USE_TEMPO" != 1 ]] || DIAG_ARGS+=(-tempo-url "http://127.0.0.1:$TEMPO_PORT")
  [[ "$USE_MYSQL" != 1 ]] || DIAG_ARGS+=(-mysql-instances "$(mysql_instances)")
  [[ "$USE_KNOWLEDGE" != 1 ]] || DIAG_ARGS+=(-knowledge-dir "$KNOWLEDGE_DIR" -knowledge-exclude-headings "$KNOWLEDGE_HEADINGS")
  [[ "$FORCE_PEAK" != 1 ]] || DIAG_ARGS+=(-force)
}

# 对照场景（没有故障）：闸之后记下此刻为 started，问巡检问题，诊断，不注入、不恢复。
# 终态同普通场景成功时一样：recovered。问题没写出 trigger 或 diagnose 退出码非 0 只记 problems，不致命。
run_control() { # 场景编号 场景目录 开始时刻（秒）
  local id="$1" sdir="$2" started t_step rc=0
  started="$(now)"
  echo "$started" >"$sdir/started"
  say "$id" "control (no fault): started=$started"
  t_step="$(date -u +%s)"
  say "$id" "question: wait=15s pending-wait=0 (patrol question, no -report)"
  run_logged "$AGENT_BIN" eval question -prometheus-url "http://127.0.0.1:$PROM_PORT" -since "$started" -wait 15s \
    -pending-wait 0 -out "$sdir/trigger.json" || rc=$?
  say "$id" "question exit=$rc elapsed=$(($(date -u +%s) - t_step))s"
  if [[ $rc -eq 0 && -s "$sdir/trigger.json" ]]; then
    echo asked >"$sdir/state"
    pf_ensure "$id" || add_problem "$sdir" "port-forward unhealthy before diagnose"
    write_ops_notes "$id" "$sdir"
    build_diag_args "$sdir"
    t_step="$(date -u +%s)"
    say "$id" "diagnose: start"
    rc=0
    run_logged "$AGENT_BIN" "${DIAG_ARGS[@]}" || rc=$?
    say "$id" "diagnose exit=$rc elapsed=$(($(date -u +%s) - t_step))s"
    if [[ $rc -eq 0 ]]; then echo diagnosed >"$sdir/state"; else add_problem "$sdir" "diagnose exit=$rc"; fi
  else
    add_problem "$sdir" "question exit=$rc or no trigger.json; diagnose skipped"
  fi
  echo recovered >"$sdir/state" # 没有可恢复的东西；状态机上和普通场景成功时的终态一样
  say "$id" "done total=$(($(date -u +%s) - $3))s$([[ -f "$sdir/problems" ]] && echo ' (with problems, see problems file)' || true)"
  return 0
}

# ---- 一个场景 ----
# 返回 0：这个场景做完了（可能带 problems）；非 0：整轮要停（致命）。
run_scenario() { # 编号
  local id="$1" sdir="$EVAL_DIR/$PASS/$1"
  local -a pend=()
  local t_start t_step before runid="" d sj_scen started investigate duration report soak ends_epoch wait rc
  local -a inj_args

  CUR_ID="$id" CUR_RUN=""
  mkdir -p "$sdir"
  SCEN_LOG="$sdir/orchestrate.log"
  t_start="$(date -u +%s)"
  say "$id" "start"

  # 前置：没有进行中的运行（以 chaos-run.sh status 为准）
  if [[ "$("$CHAOS_RUN" status 2>&1 || true)" != *"no active run"* ]]; then
    say "$id" "refused: chaos-run.sh status shows an active run; recover it first"
    echo failed-inject >"$sdir/state"
    return 1
  fi

  # 高峰闸（第一次：早拒绝，不白等告警闸；闸之后还要再查一次，见下）
  local soak_s=0
  soak=""
  if ! is_control "$id"; then
    soak="$(yget "$id" soak)"
    [[ -z "$soak" ]] || soak_s="$(dur_s "$soak")"
  fi
  if ! peak_check "$id" "$soak_s"; then return 1; fi

  # 端口转发
  pf_ensure "$id" || { echo failed-inject >"$sdir/state"; return 1; }

  # 告警闸：上一个实验的余波（和别的告警）没退干净就注入，诊断的一方会把它们当成这次故障的一部分
  if [[ "$SKIP_GATE" == 1 ]]; then
    say "$id" "gate: skipped (--skip-gate)"
  else
    gate_wait "$id" "$sdir"
    # 闸可能让开始推迟最多 GATE_MAX_WAIT_S：高峰价的窗口要按真正开始的时刻重新算
    if ! peak_check "$id" "$soak_s" recheck; then echo failed-inject >"$sdir/state"; return 1; fi
  fi

  if is_control "$id"; then
    run_control "$id" "$sdir" "$t_start"
    return $?
  fi

  # 注入
  inj_args=(inject --scenario "$id")
  [[ "$SKIP_WARMUP" != 1 ]] || inj_args+=(--skip-warmup)
  before="$(runs_snapshot)"
  IN_FLIGHT=1
  t_step="$(date -u +%s)"
  rc=0
  run_logged "$CHAOS_RUN" "${inj_args[@]}" || rc=$?
  say "$id" "inject exit=$rc elapsed=$(($(date -u +%s) - t_step))s"
  if [[ $rc -ne 0 ]]; then
    echo failed-inject >"$sdir/state"
    # 它自己的 trap 应当已经撤销；这里再确认一次，还有进行中的就恢复
    if [[ "$("$CHAOS_RUN" status 2>&1 || true)" == *"no active run"* ]]; then
      IN_FLIGHT=0
    else
      say "$id" "inject failed but a run is still active, recovering"
      rc=0
      run_logged "$CHAOS_RUN" recover || rc=$?
      say "$id" "recover exit=$rc"
      if [[ $rc -eq 0 ]]; then IN_FLIGHT=0; else banner_recover_failed unknown; echo failed-recover >"$sdir/state"; fi
    fi
    return 1
  fi

  # 找运行号：注入前后 chaos/runs/ 的差，取 sealed.json 的 scenario 等于这个编号的
  while IFS= read -r d; do
    [[ -n "$d" ]] || continue
    if [[ $'\n'"$before"$'\n' != *$'\n'"$d"$'\n'* ]]; then
      sj_scen="$(jq -r '.scenario // empty' "$RUNS_DIR/$d/sealed.json" 2>/dev/null || true)"
      if [[ "$sj_scen" == "$id" ]]; then runid="$d"; fi
    fi
  done < <(runs_snapshot)
  if [[ -z "$runid" ]]; then
    say "$id" "injected but could not identify the run id under chaos/runs/; recovering and stopping"
    echo failed-inject >"$sdir/state"
    rc=0
    run_logged "$CHAOS_RUN" recover || rc=$?
    say "$id" "recover exit=$rc"
    if [[ $rc -eq 0 ]]; then IN_FLIGHT=0; else banner_recover_failed unknown; echo failed-recover >"$sdir/state"; fi
    return 1
  fi
  CUR_RUN="$runid"
  echo "$runid" >"$sdir/chaos-run"
  echo injected >"$sdir/state"
  say "$id" "injected run=$runid"

  started="$(jq -r '.started_at // empty' "$RUNS_DIR/$runid/state.json")"
  investigate="$(jq -r '.investigate_at // empty' "$RUNS_DIR/$runid/state.json")"
  duration="$(jq -r '.duration // empty' "$RUNS_DIR/$runid/sealed.json")"
  report="$(yget "$id" report)"
  ends_epoch=""
  if [[ "$started" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}Z$ && "$duration" =~ ^[0-9]+[smh]$ ]]; then
    ends_epoch=$(($(to_epoch "$started") + $(dur_s "$duration")))
  fi

  if [[ -z "$ends_epoch" ]]; then
    say "$id" "problem: cannot read started_at or duration from the run; skipping question and diagnose"
    add_problem "$sdir" "no started_at/duration"
  else
    say "$id" "started_at=$started fault_ends_at=$(at_epoch "$ends_epoch")"
    # 等和提问
    pf_ensure "$id" || add_problem "$sdir" "port-forward unhealthy before question"
    pend=() # 带 soak 的路径给 -pending-wait 0；普通场景用 agent 的默认值（6m）
    if [[ -n "$investigate" && "$investigate" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}Z$ ]]; then
      say "$id" "soak: sleeping until $investigate"
      sleep_until "$(to_epoch "$investigate")"
      wait="$SOAK_WAIT"
      pend=(-pending-wait 0)
    else
      [[ -z "$soak" ]] || add_problem "$sdir" "scenario has soak but run has no investigate_at"
      wait="$QUIET_WAIT"
    fi
    t_step="$(date -u +%s)"
    say "$id" "question: wait=$wait"
    rc=0
    run_logged "$AGENT_BIN" eval question -prometheus-url "http://127.0.0.1:$PROM_PORT" -since "$started" -wait "$wait" \
      ${pend[@]+"${pend[@]}"} -report "$report" -out "$sdir/trigger.json" || rc=$?
    say "$id" "question exit=$rc elapsed=$(($(date -u +%s) - t_step))s"
    if [[ $rc -eq 0 && -s "$sdir/trigger.json" ]]; then
      echo asked >"$sdir/state"
      # 诊断
      pf_ensure "$id" || add_problem "$sdir" "port-forward unhealthy before diagnose"
      write_ops_notes "$id" "$sdir"
      build_diag_args "$sdir" "$(at_epoch "$ends_epoch")"
      t_step="$(date -u +%s)"
      say "$id" "diagnose: start"
      rc=0
      run_logged "$AGENT_BIN" "${DIAG_ARGS[@]}" || rc=$?
      say "$id" "diagnose exit=$rc elapsed=$(($(date -u +%s) - t_step))s"
      if [[ $rc -eq 0 ]]; then
        echo diagnosed >"$sdir/state"
      else
        add_problem "$sdir" "diagnose exit=$rc"
      fi
    else
      add_problem "$sdir" "question exit=$rc or no trigger.json; diagnose skipped"
    fi
  fi

  # 恢复（致命）
  t_step="$(date -u +%s)"
  say "$id" "recover: start"
  rc=0
  run_logged "$CHAOS_RUN" recover --run "$runid" || rc=$?
  say "$id" "recover exit=$rc elapsed=$(($(date -u +%s) - t_step))s"
  if [[ $rc -ne 0 ]]; then
    echo failed-recover >"$sdir/state"
    IN_FLIGHT=0 # 已经试过了，trap 里不再重复；留给人
    banner_recover_failed "$runid"
    return 1
  fi
  IN_FLIGHT=0
  echo recovered >"$sdir/state"
  say "$id" "done total=$(($(date -u +%s) - t_start))s$([[ -f "$sdir/problems" ]] && echo ' (with problems, see problems file)' || true)"
  return 0
}

# ---- 子命令 ----
cmd_build() {
  command -v go >/dev/null 2>&1 || die "need go" 2
  mkdir -p "$(dirname "$AGENT_BIN")"
  (cd "$ROOT/services/agent" && go build -o "$AGENT_BIN" ./cmd/agent)
  echo "built $AGENT_BIN"
}

PASS="" VARIANTS="" SKIP_WARMUP=0 FORCE_PEAK=0 SKIP_GATE=0 REDO=0 DRY_RUN=0
DIAG_ARGS=()
parse_pass() { # 校验 PASS
  [[ -n "$PASS" ]] || die "missing --pass <name>" 2
  [[ "$PASS" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || die "bad pass name: $PASS" 2
}

cmd_status() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
    --pass) PASS="${2:?--pass needs a value}"; shift 2 ;;
    *) die "status: unknown argument $1" 2 ;;
    esac
  done
  parse_pass
  [[ -d "$EVAL_DIR/$PASS" ]] || die "no such pass: $PASS" 2
  local d id st
  for d in "$EVAL_DIR/$PASS"/[sc][0-9][0-9][0-9]; do
    [[ -d "$d" ]] || continue
    id="$(basename "$d")"
    st="$(cat "$d/state" 2>/dev/null || echo unknown)"
    [[ ! -f "$d/problems" ]] || st="$st (problems: $(wc -l <"$d/problems" | tr -d ' '))"
    echo "$id $st"
  done
}

cmd_run() {
  local ids=() id
  while [[ $# -gt 0 ]]; do
    case "$1" in
    --pass) PASS="${2:?--pass needs a value}"; shift 2 ;;
    --variants) VARIANTS="${2:?--variants needs a value}"; shift 2 ;;
    --skip-warmup) SKIP_WARMUP=1; shift ;;
    --force-peak) FORCE_PEAK=1; shift ;;
    --skip-gate) SKIP_GATE=1; shift ;;
    --redo) REDO=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -*) die "run: unknown option $1" 2 ;;
    *) ids+=("$1"); shift ;;
    esac
  done
  parse_pass
  [[ -n "$VARIANTS" ]] || die "missing --variants <file>" 2
  [[ ${#ids[@]} -gt 0 ]] || die "no scenarios given" 2
  need_tools
  local v
  for v in EVAL_CONCURRENCY GATE_QUIET_S GATE_MAX_WAIT_S; do
    [[ "${!v}" =~ ^[0-9]+$ && "${!v}" -gt 0 ]] || die "$v must be a positive integer (got '${!v}')" 2
  done
  check_variants "$VARIANTS"
  if jq -e '[.variants[].tool_groups // [] | .[]] | index("tempo") != null' "$VARIANTS" >/dev/null; then USE_TEMPO=1; fi
  if jq -e '[.variants[].tool_groups // [] | .[]] | index("mysql") != null' "$VARIANTS" >/dev/null; then USE_MYSQL=1; fi
  if jq -e '[.variants[].tool_groups // [] | .[]] | index("knowledge") != null' "$VARIANTS" >/dev/null; then
    USE_KNOWLEDGE=1
    KNOWLEDGE_REF="$(git -C "$ROOT" rev-parse --verify --quiet "$KNOWLEDGE_REF^{commit}")" || die "EVAL_KNOWLEDGE_REF is not a commit" 2
    KNOWLEDGE_DIR="$ROOT/tmp/agent-eval/knowledge-${KNOWLEDGE_REF:0:12}"
  else
    KNOWLEDGE_REF=""
  fi
  for id in "${ids[@]}"; do check_scenario "$id"; done
  # 重复的编号
  local dups
  dups="$(printf '%s\n' "${ids[@]}" | sort | uniq -d)"
  [[ -z "$dups" ]] || die "duplicate scenario in the list" 2

  if [[ "$DRY_RUN" == 1 ]]; then
    dry_run "${ids[@]}"
    return 0
  fi

  [[ -x "$AGENT_BIN" ]] || die "$AGENT_BIN not found; run: make agent-eval-build (not built here: the machine is the load generator)" 2
  [[ -f "$KUBECONFIG" ]] || die "$KUBECONFIG not found; run scripts/cluster/k3s.sh kubeconfig first" 2

  local pdir="$EVAL_DIR/$PASS" sdir st ts started_at
  mkdir -p "$pdir"
  # 变体清单：续跑时必须和第一次的一样
  if [[ -f "$pdir/variants.json" ]]; then
    cmp -s "$VARIANTS" "$pdir/variants.json" || die "pass $PASS already exists with a different variants file; use a new --pass name" 2
  else
    cp "$VARIANTS" "$pdir/variants.json"
  fi
  # 清单里引用的系统提示（system_file，相对清单所在的目录）也要有一份：diagnose 读的是这一轮目录里的清单，
  # 相对路径按它找；同时留下“这一轮用的是哪份提示”。续跑时和第一次的不一样同样拒绝。
  local sf src
  while IFS= read -r sf; do
    [[ -n "$sf" ]] || continue
    [[ "$sf" != /* && "$sf" != */* ]] || die "system_file must be a plain file name next to the variants file (got '$sf')" 2
    src="$(dirname "$VARIANTS")/$sf"
    [[ -f "$src" ]] || die "system_file $src not found" 2
    if [[ -f "$pdir/$sf" ]]; then
      cmp -s "$src" "$pdir/$sf" || die "pass $PASS already exists with a different $sf; use a new --pass name" 2
    else
      cp "$src" "$pdir/$sf"
    fi
  done < <(jq -r '[.variants[].system_file // "" | select(. != "")] | unique | .[]' "$VARIANTS")
  started_at="$(now)"
  if [[ -f "$pdir/pass.json" ]]; then
    started_at="$(jq -r '.started_at' "$pdir/pass.json")"
    [[ "$(jq -r '.knowledge_ref // ""' "$pdir/pass.json")" == "$KNOWLEDGE_REF" ]] ||
      die "pass $PASS already exists with a different knowledge snapshot; use a new --pass name" 2
  fi
  [[ "$USE_KNOWLEDGE" != 1 ]] || export_knowledge
  jq -n --slurpfile v "$pdir/variants.json" --arg commit "$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || echo unknown)" \
    --arg kref "$KNOWLEDGE_REF" --arg started "$started_at" --arg ns "$TNS" --arg scen "$(printf '%s\n' "${ids[@]}")" --arg prev "$(jq -r '(.scenarios // [])[]' "$pdir/pass.json" 2>/dev/null || true)" \
    '{variants: $v[0], git_commit: $commit, started_at: $started, namespace: $ns,
      scenarios: ((($prev | split("\n")) + ($scen | split("\n"))) | map(select(. != "")) | unique)}
      + (if $kref == "" then {} else {knowledge_ref: $kref} end)' >"$pdir/pass.json.tmp"
  mv "$pdir/pass.json.tmp" "$pdir/pass.json"

  # 续跑的决定（动手之前全部看一遍）
  local todo=()
  for id in "${ids[@]}"; do
    sdir="$pdir/$id"
    st="$(cat "$sdir/state" 2>/dev/null || true)"
    case "$st" in
    "") todo+=("$id") ;;
    recovered)
      if [[ "$REDO" == 1 ]]; then todo+=("$id"); else echo "$id: already recovered, skipping (--redo to repeat)"; fi
      ;;
    failed-inject) todo+=("$id") ;;
    *)
      if [[ "$REDO" == 1 ]]; then todo+=("$id"); else die "$id: state is '$st' (stopped midway); check chaos-run.sh status, then use --redo" 2; fi
      ;;
    esac
  done
  [[ ${#todo[@]} -gt 0 ]] || { echo "nothing to do"; return 0; }

  # 现有的目录改名留着（状态不是空、不是跳过的）
  ts="$(date -u +%Y%m%dT%H%M%SZ)"
  for id in "${todo[@]}"; do
    sdir="$pdir/$id"
    [[ ! -e "$sdir" ]] || mv "$sdir" "$sdir.old-$ts"
  done

  # mysql 组的密码：现在就读，读不到在注入任何东西之前停下。只进环境变量（评测进程继承），不进命令行、日志和结果目录。
  if [[ "$USE_MYSQL" == 1 ]]; then
    MYSQL_AGENT_PASSWORD="$(kubectl -n "$MON_NS" get secret agent-mysql-auth -o jsonpath='{.data.password}' | base64 -d)" ||
      die "cannot read secret $MON_NS/agent-mysql-auth (run: monitoring.sh agentmysql)" 2
    [[ -n "$MYSQL_AGENT_PASSWORD" ]] || die "secret $MON_NS/agent-mysql-auth has no password (run: monitoring.sh agentmysql)" 2
    export MYSQL_AGENT_PASSWORD
  fi

  PF_LOG="$pdir/port-forward.log"
  : >>"$PF_LOG"
  trap cleanup EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM

  local failed=0
  for id in "${todo[@]}"; do
    if ! run_scenario "$id"; then
      failed=1
      echo "$(now) $id: stopping the pass (state: $(cat "$pdir/$id/state" 2>/dev/null || echo unknown))"
      break
    fi
  done
  CUR_ID="" CUR_RUN=""
  echo "$(now) pass $PASS: $([[ $failed -eq 0 ]] && echo finished || echo stopped); see: agent-eval.sh status --pass $PASS"
  return "$failed"
}

dry_run() { # 编号...
  local id pk we
  local sk="" fk=""
  [[ "$SKIP_WARMUP" != 1 ]] || sk=" --skip-warmup"
  [[ "$FORCE_PEAK" != 1 ]] || fk=" -force"
  local diag="-variants chaos/eval/runs/$PASS/variants.json -question-file chaos/eval/runs/$PASS/<id>/trigger.json -out chaos/eval/runs/$PASS/<id>"
  local diag2="-prometheus-url http://127.0.0.1:$PROM_PORT -loki-url http://127.0.0.1:$LOKI_PORT -kubeconfig $KUBECONFIG -impersonate $IMPERSONATE -concurrency $EVAL_CONCURRENCY -ops-notes-file chaos/eval/runs/$PASS/<id>/ops-notes.txt$fk"
  [[ "$USE_TEMPO" != 1 ]] || diag2+=" -tempo-url http://127.0.0.1:$TEMPO_PORT"
  [[ "$USE_MYSQL" != 1 ]] || diag2+=" -mysql-instances $(mysql_instances) (password: secret $MON_NS/agent-mysql-auth -> \$MYSQL_AGENT_PASSWORD)"
  [[ "$USE_KNOWLEDGE" != 1 ]] || diag2+=" -knowledge-dir tmp/agent-eval/$(basename "$KNOWLEDGE_DIR") (docs/ at commit ${KNOWLEDGE_REF:0:12}) -knowledge-exclude-headings $KNOWLEDGE_HEADINGS"
  echo "[dry-run] nothing is executed; static checks passed (variants valid JSON; scenarios exist, blind: yes, risk 1 or 2; control scenarios c### need nothing)"
  echo "[dry-run] env: KUBECONFIG=$KUBECONFIG CHAOS_NS=${CHAOS_NS:-<unset, chaos-run.sh default>}"
  echo "[dry-run] pass dir: chaos/eval/runs/$PASS/ (variants.json = copy of $VARIANTS)"
  echo "[dry-run] would check: $AGENT_BIN exists; chaos-run.sh status says 'no active run'"
  if we="$(peak_overlap)"; then
    pk="peak gate (scenarios without soak): DeepSeek peak overlaps the next 30m (ends $(at_epoch "$we")); a real run would $([[ "$FORCE_PEAK" == 1 ]] && echo continue || echo REFUSE)"
  else
    pk="peak gate: no overlap with the next 30m"
  fi
  echo "[dry-run] $pk (a real run checks it twice per scenario: before the alert gate and again after it, right before inject/question)"
  echo "[dry-run] once: kubectl -n $MON_NS port-forward svc/$PROM_SVC $PROM_PORT:9090 ; kubectl -n $MON_NS port-forward svc/$LOKI_SVC $LOKI_PORT:3100$([[ "$USE_TEMPO" != 1 ]] || echo " ; kubectl -n $MON_NS port-forward svc/$TEMPO_SVC $TEMPO_PORT:3200 (a variant uses tool group tempo)")$([[ "$USE_MYSQL" != 1 ]] || echo " ; kubectl -n $MYSQL_NS port-forward svc/<mysql-main|mysql-order-0|mysql-order-1>-primary, local ports $MYSQL_PORT to $((MYSQL_PORT + 2)) (a variant uses tool group mysql)") (killed on exit)"
  echo "[dry-run] on exit while an injection is in flight: chaos-run.sh recover [--run <run id>]"
  for id in "$@"; do
    echo "[dry-run] --- $id"
    if [[ "$SKIP_GATE" == 1 ]]; then
      echo "  alert gate: skipped (--skip-gate); no residual.json"
    else
      echo "  alert gate: GET http://127.0.0.1:$PROM_PORT/api/v1/alerts every ${GATE_POLL_S}s; ignore alertname=Watchdog and burn=slow; need the rest (firing or pending) empty for ${GATE_QUIET_S}s, wait at most ${GATE_MAX_WAIT_S}s then go on anyway; write chaos/eval/runs/$PASS/$id/residual.json"
    fi
    if is_control "$id"; then
      echo "  [control: no fault] no inject, no recover, no chaos/scenarios/$id needed"
      echo "  started = now (after the gate)"
      echo "  agent eval question -prometheus-url http://127.0.0.1:$PROM_PORT -since <started> -wait 15s -pending-wait 0 -out chaos/eval/runs/$PASS/$id/trigger.json   (no -report: patrol question)"
      echo "  kubectl -n $MON_NS get configmap $OPS_NOTES_CM -o json -> chaos/eval/runs/$PASS/$id/ops-notes.txt (values sorted by key, blank-line separated; empty file if missing)"
      echo "  agent eval diagnose ${diag//<id>/$id} ${diag2//<id>/$id}   (no -fault-ends-at)"
      echo "  state -> recovered"
      continue
    fi
    echo "  chaos-run.sh inject --scenario $id$sk   (stdout and stderr -> chaos/eval/runs/$PASS/$id/orchestrate.log)"
    echo "  find run id: new chaos/runs/r* dir whose sealed.json .scenario == $id; read started_at, investigate_at, duration"
    echo "  [no soak]   agent eval question -prometheus-url http://127.0.0.1:$PROM_PORT -since <started_at> -wait $QUIET_WAIT -report <report from scenario.yaml> -out chaos/eval/runs/$PASS/$id/trigger.json"
    echo "  [soak]      sleep until <investigate_at>, then the same with -wait $SOAK_WAIT -pending-wait 0"
    echo "  kubectl -n $MON_NS get configmap $OPS_NOTES_CM -o json -> chaos/eval/runs/$PASS/$id/ops-notes.txt (values sorted by key, blank-line separated; empty file if missing)"
    echo "  agent eval diagnose ${diag//<id>/$id} -fault-ends-at <started_at+duration> ${diag2//<id>/$id}"
    echo "  chaos-run.sh recover --run <run id>   (failure is fatal: the pass stops)"
  done
}

cmd="${1:-}"
[[ $# -gt 0 ]] && shift
case "$cmd" in
build) cmd_build ;;
run) cmd_run "$@" ;;
status) cmd_status "$@" ;;
-h | --help | "") sed -n '2,81p' "${BASH_SOURCE[0]}"; [[ -n "$cmd" ]] || exit 2 ;;
*) die "usage: agent-eval.sh build|run|status (see --help)" 2 ;;
esac
