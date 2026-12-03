#!/usr/bin/env bash
# 诊断 Agent 的评测编排（make agent-eval-build / agent-eval / agent-eval-status）。
# 对一串场景逐个做：注入 -> 等 -> 让若干个诊断 Agent 在本机并发诊断 -> 恢复。
# 注入和恢复用 chaos-run.sh，诊断用 services/agent 的 `agent eval question` 和 `agent eval diagnose`（本脚本只按命令行调用它们）。
#
#   agent-eval.sh build
#       在 services/agent 里构建二进制到 tmp/agent-eval/agent（go build ./cmd/agent）。
#       本机同时是压测的发压机，压测跑着的时候不能编译：所以构建是压测开始之前单独做的一步，run 不构建，找不到二进制就报错。
#   agent-eval.sh run --pass <名字> --variants <变体清单.json> [--skip-warmup] [--force-peak] [--redo] [--dry-run] <场景编号...>
#       一轮评测。场景按给定的顺序依次做（一次只能有一个进行中的注入）。
#         --skip-warmup  透传给 chaos-run.sh inject（压测没跑够 30 分钟也注入）
#         --force-peak   放行高峰时段（见下），并给 diagnose 带上 -force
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
#   EVAL_PROM_SVC        Prometheus 的 Service（命名空间 monitoring，端口 9090），默认 kps-prometheus
#                        （monitoring.sh 的 cmd_forward 里是 svc/$KPS_RELEASE-prometheus，KPS_RELEASE=kps）
#   EVAL_LOKI_SVC        Loki 的 Service，默认 loki，端口 3100（monitoring.sh 里没有 Loki 的端口转发，
#                        名字和端口来自它的 cmd_loki 打印的 http://loki.monitoring:3100，没有在集群上核对过）
#   EVAL_KUBE_IMPERSONATE  diagnose 用的身份，默认 system:serviceaccount:monitoring:agent
#
# 每个场景的步骤：
#   1. 前置检查，任何一项不过就停，不注入：二进制存在；变体清单存在且是合法 JSON；chaos-run.sh status 没有进行中的运行；
#      场景目录存在、scenario.yaml 里 blind: yes、风险档不是 3（第三档一律拒绝，没有开关可以放行）。
#      场景和变体清单的检查在整轮开始之前对所有场景做一遍，不会做到第五个才发现第五个编号写错。
#   2. 高峰价的闸：DeepSeek 的高峰是 UTC 周一到周五 01:00-04:00 和 06:00-10:00（左闭右开）。"现在"到"现在加 30 分钟"（带 soak 的场景再加上 soak）
#      和高峰有重叠就拒绝开始这个场景，并打印高峰到几点结束；--force-peak 放行。
#   3. 端口转发：Prometheus 和 Loki 各一个 kubectl port-forward 到本机。整轮只起一次，每个场景开始前检查还活着（进程在、
#      端口上 /-/ready 或 /ready 回得来），死了重起；脚本退出时杀掉。
#   4. 注入：chaos-run.sh inject --scenario <编号>。它的标准输出和标准错误全部进 orchestrate.log，不打印到终端
#      （它会打印场景的内容）。注入失败：记 failed-inject，停掉整轮。成功后比较注入前后的 chaos/runs/，
#      取 sealed.json 的 scenario 等于这个编号的新目录作运行号，读 state.json 的 started_at、investigate_at 和 sealed.json 的 duration。
#   5. 等和提问：没有 soak 的：agent eval question -wait 4m；有 investigate_at 的先睡到那个时刻再 -wait 15s。
#   6. 诊断：agent eval diagnose，-fault-ends-at 是 started_at 加 duration。退出码非 0 不算致命：记进 <场景>/problems，继续恢复。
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
MON_NS=monitoring
IMPERSONATE="${EVAL_KUBE_IMPERSONATE:-system:serviceaccount:monitoring:agent}"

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

check_scenario() { # 编号
  local id="$1"
  [[ "$id" =~ ^s[0-9]{3}$ ]] || die "bad scenario id (want s + 3 digits): $id" 2
  [[ -f "$SCEN_DIR/$id/scenario.yaml" ]] || die "no such scenario: $id" 2
  [[ "$(yget "$id" blind)" == yes ]] || die "$id: not blind: yes (only scenarios proven on the cluster are evaluated)" 2
  case "$(yget "$id" risk)" in
  1 | 2) ;;
  3) die "$id: risk tier 3 is never evaluated (no override)" 2 ;;
  *) die "$id: risk must be 1 or 2" 2 ;;
  esac
}

# ---- 端口转发 ----
PF_PROM_PID="" PF_LOKI_PID="" PF_LOG=/dev/null
pf_ready() { # 端口 路径
  curl -fsS --max-time 3 -o /dev/null "http://127.0.0.1:$1$2" 2>/dev/null
}
pf_alive() { # pid
  [[ -n "$1" ]] && kill -0 "$1" 2>/dev/null
}
pf_start() { # prom|loki
  local svc port rport path
  if [[ "$1" == prom ]]; then
    svc="svc/$PROM_SVC" port="$PROM_PORT" rport=9090 path=/-/ready
  else
    svc="svc/$LOKI_SVC" port="$LOKI_PORT" rport=3100 path=/ready
  fi
  kubectl -n "$MON_NS" port-forward "$svc" "$port:$rport" >>"$PF_LOG" 2>&1 &
  local pid=$!
  for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do
    pf_alive "$pid" || break # 起不来（端口被占、Service 不存在）：进程已经退出
    if pf_ready "$port" "$path"; then
      if [[ "$1" == prom ]]; then PF_PROM_PID="$pid"; else PF_LOKI_PID="$pid"; fi
      return 0
    fi
    sleep 1
  done
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  return 1
}
pf_stop() { # prom|loki
  local pid
  if [[ "$1" == prom ]]; then pid="$PF_PROM_PID"; else pid="$PF_LOKI_PID"; fi
  if [[ -n "$pid" ]]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  if [[ "$1" == prom ]]; then PF_PROM_PID=""; else PF_LOKI_PID=""; fi
}
pf_ensure() { # 场景编号：两个都活着，死了重起；起不来返回 1
  local which pid port path
  for which in prom loki; do
    if [[ "$which" == prom ]]; then pid="$PF_PROM_PID" port="$PROM_PORT" path=/-/ready; else pid="$PF_LOKI_PID" port="$LOKI_PORT" path=/ready; fi
    if pf_alive "$pid" && pf_ready "$port" "$path"; then continue; fi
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

# ---- 一个场景 ----
# 返回 0：这个场景做完了（可能带 problems）；非 0：整轮要停（致命）。
run_scenario() { # 编号
  local id="$1" sdir="$EVAL_DIR/$PASS/$1"
  local we t_start t_step before runid="" d sj_scen started investigate duration report soak ends_epoch wait rc
  local -a inj_args diag_args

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

  # 高峰闸
  soak="$(yget "$id" soak)"
  local soak_s=0
  [[ -z "$soak" ]] || soak_s="$(dur_s "$soak")"
  if we="$(peak_overlap "$soak_s")"; then
    if [[ "$FORCE_PEAK" == 1 ]]; then
      say "$id" "peak pricing overlaps this scenario's window (until $(at_epoch "$we")); --force-peak given, continuing"
    else
      say "$id" "refused: DeepSeek peak pricing overlaps this scenario's window, peak ends $(at_epoch "$we"); wait or use --force-peak"
      return 1
    fi
  fi

  # 端口转发
  pf_ensure "$id" || { echo failed-inject >"$sdir/state"; return 1; }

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
    if [[ -n "$investigate" && "$investigate" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}Z$ ]]; then
      say "$id" "soak: sleeping until $investigate"
      sleep_until "$(to_epoch "$investigate")"
      wait="$SOAK_WAIT"
    else
      [[ -z "$soak" ]] || add_problem "$sdir" "scenario has soak but run has no investigate_at"
      wait="$QUIET_WAIT"
    fi
    t_step="$(date -u +%s)"
    say "$id" "question: wait=$wait"
    rc=0
    run_logged "$AGENT_BIN" eval question -prometheus-url "http://127.0.0.1:$PROM_PORT" -since "$started" -wait "$wait" \
      -report "$report" -out "$sdir/trigger.json" || rc=$?
    say "$id" "question exit=$rc elapsed=$(($(date -u +%s) - t_step))s"
    if [[ $rc -eq 0 && -s "$sdir/trigger.json" ]]; then
      echo asked >"$sdir/state"
      # 诊断
      pf_ensure "$id" || add_problem "$sdir" "port-forward unhealthy before diagnose"
      diag_args=(eval diagnose -variants "$EVAL_DIR/$PASS/variants.json" -question-file "$sdir/trigger.json" -out "$sdir"
        -fault-ends-at "$(at_epoch "$ends_epoch")" -prometheus-url "http://127.0.0.1:$PROM_PORT"
        -loki-url "http://127.0.0.1:$LOKI_PORT" -kubeconfig "$KUBECONFIG" -impersonate "$IMPERSONATE")
      [[ "$FORCE_PEAK" != 1 ]] || diag_args+=(-force)
      t_step="$(date -u +%s)"
      say "$id" "diagnose: start"
      rc=0
      run_logged "$AGENT_BIN" "${diag_args[@]}" || rc=$?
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

PASS="" VARIANTS="" SKIP_WARMUP=0 FORCE_PEAK=0 REDO=0 DRY_RUN=0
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
  for d in "$EVAL_DIR/$PASS"/s[0-9][0-9][0-9]; do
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
  check_variants "$VARIANTS"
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
  started_at="$(now)"
  if [[ -f "$pdir/pass.json" ]]; then
    started_at="$(jq -r '.started_at' "$pdir/pass.json")"
  fi
  jq -n --slurpfile v "$pdir/variants.json" --arg commit "$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || echo unknown)" \
    --arg started "$started_at" --arg ns "$TNS" --arg scen "$(printf '%s\n' "${ids[@]}")" --arg prev "$(jq -r '(.scenarios // [])[]' "$pdir/pass.json" 2>/dev/null || true)" \
    '{variants: $v[0], git_commit: $commit, started_at: $started, namespace: $ns,
      scenarios: ((($prev | split("\n")) + ($scen | split("\n"))) | map(select(. != "")) | unique)}' >"$pdir/pass.json.tmp"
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
  echo "[dry-run] nothing is executed; static checks passed (variants valid JSON; scenarios exist, blind: yes, risk 1 or 2)"
  echo "[dry-run] env: KUBECONFIG=$KUBECONFIG CHAOS_NS=${CHAOS_NS:-<unset, chaos-run.sh default>}"
  echo "[dry-run] pass dir: chaos/eval/runs/$PASS/ (variants.json = copy of $VARIANTS)"
  echo "[dry-run] would check: $AGENT_BIN exists; chaos-run.sh status says 'no active run'"
  if we="$(peak_overlap)"; then
    pk="peak gate (scenarios without soak): DeepSeek peak overlaps the next 30m (ends $(at_epoch "$we")); a real run would $([[ "$FORCE_PEAK" == 1 ]] && echo continue || echo REFUSE)"
  else
    pk="peak gate: no overlap with the next 30m"
  fi
  echo "[dry-run] $pk"
  echo "[dry-run] once: kubectl -n $MON_NS port-forward svc/$PROM_SVC $PROM_PORT:9090 ; kubectl -n $MON_NS port-forward svc/$LOKI_SVC $LOKI_PORT:3100 (killed on exit)"
  echo "[dry-run] on exit while an injection is in flight: chaos-run.sh recover [--run <run id>]"
  for id in "$@"; do
    echo "[dry-run] --- $id"
    echo "  chaos-run.sh inject --scenario $id$sk   (stdout and stderr -> chaos/eval/runs/$PASS/$id/orchestrate.log)"
    echo "  find run id: new chaos/runs/r* dir whose sealed.json .scenario == $id; read started_at, investigate_at, duration"
    echo "  [no soak]   agent eval question -prometheus-url http://127.0.0.1:$PROM_PORT -since <started_at> -wait $QUIET_WAIT -report <report from scenario.yaml> -out chaos/eval/runs/$PASS/$id/trigger.json"
    echo "  [soak]      sleep until <investigate_at>, then the same with -wait $SOAK_WAIT"
    echo "  agent eval diagnose -variants chaos/eval/runs/$PASS/variants.json -question-file chaos/eval/runs/$PASS/$id/trigger.json -out chaos/eval/runs/$PASS/$id -fault-ends-at <started_at+duration> -prometheus-url http://127.0.0.1:$PROM_PORT -loki-url http://127.0.0.1:$LOKI_PORT -kubeconfig $KUBECONFIG -impersonate $IMPERSONATE$fk"
    echo "  chaos-run.sh recover --run <run id>   (failure is fatal: the pass stops)"
  done
}

cmd="${1:-}"
[[ $# -gt 0 ]] && shift
case "$cmd" in
build) cmd_build ;;
run) cmd_run "$@" ;;
status) cmd_status "$@" ;;
-h | --help | "") sed -n '2,63p' "${BASH_SOURCE[0]}"; [[ -n "$cmd" ]] || exit 2 ;;
*) die "usage: agent-eval.sh build|run|status (see --help)" 2 ;;
esac
