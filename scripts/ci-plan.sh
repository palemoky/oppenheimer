#!/usr/bin/env bash
# CI 的 detect 用：从这次改动的文件算出要跑哪些模块。
#
#   scripts/ci-plan.sh --all                                全跑（推到 main、手工触发时）
#   git diff --name-only <基线> <头> | scripts/ci-plan.sh    只跑受影响的（PR）
#
# 标准输出是一行 JSON：
#   full           是否全跑。envoy、rules 这两个 job 只在全跑时跑
#   code           有没有模块的代码变了。e2e、proto、openapi、check-faults 看它
#   modules        要 lint 和测试的模块，形如 "./services/order"
#   fault_modules  其中带 faults 标签文件的模块（Makefile 的 FAULT_MODULES），要再带标签跑一遍
#
# 一个改动的文件按下面的顺序归类，判断的理由写到标准错误：
#   1. 在某个模块的目录里（目录前缀最长的那个 go.mod）：这个模块的代码变了。
#   2. 在 DATA_DEPS 列出的目录里：读它的模块要重新测，但不算代码变了。
#   3. 仓库根目录下的 *.md：没有测试读它们，不触发任何 job。
#   4. 其余（.github、Makefile、go.work、deploy、scripts、chaos 等）：全跑。
#      它们要么是 CI 和测试环境本身，要么有测试直接读（deploy/envoy 的时限、deploy/cluster 的清单）。
# 受影响的模块 = 上面 1、2 得到的模块，加上经 go.mod 里指向本地目录的 replace 依赖它们的模块（传递）。
# 模块之间的依赖都写了 replace（AGENTS.md 的“Go”一节），所以 go.mod 就是依赖图，不需要先装 Go。
#
# 这只是 PR 上省时间的办法，不保证不漏：推到 main 的那一次总是全跑。
# 要在 PR 的分支上全跑一次，手工触发这个 workflow（gh workflow run ci.yml --ref <分支>）。
#
# 在 macOS 自带的 bash 3.2 上也能运行（本地试：git diff --name-only main | scripts/ci-plan.sh | jq .）。
# 模块的列表是用空格、换行分隔的字符串（bash 3.2 没有关联数组，目录名里也没有空格），下面故意不加引号让它分词。
# shellcheck disable=SC2086,SC2116
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd -P)"
cd "$ROOT"

# 目录 -> 读它的模块。retrieval 的评测集核对 docs/runbooks 里的文档和小节确实存在，
# services/agent 的知识库工具的测试读真实的 docs/（它经 replace 依赖 retrieval，不用单独列）。
DATA_DEPS="docs/ retrieval"

MODULES="$(git ls-files -- '*/go.mod' | sed 's|/go\.mod$||' | sort)"

in_list() { # in_list <项> <换行或空格分隔的列表>
  local x
  for x in $2; do
    if [ "$x" = "$1" ]; then return 0; fi
  done
  return 1
}

module_of() { # 文件属于哪个模块；不在任何模块里时输出空
  local best="" m
  for m in $MODULES; do
    case "$1" in
    "$m"/*) if [ ${#m} -gt ${#best} ]; then best="$m"; fi ;;
    esac
  done
  printf '%s' "$best"
}

# 每行“模块 它依赖的本地模块”。
EDGES="$(
  for m in $MODULES; do
    { grep -oE '=> +\.\.?/[^ ]+' "$m/go.mod" || true; } | sed -E 's/^=> +//' | while read -r rel; do
      dep="$(cd "$m/$rel" && pwd -P)"
      echo "$m ${dep#"$ROOT"/}"
    done
  done
)"

closure() { # 标准输入读模块，输出它们和（传递地）依赖它们的模块
  local set added m dep
  set="$(sort -u)"
  while :; do
    added=""
    while read -r m dep; do
      if [ -n "$m" ] && in_list "$dep" "$set" && ! in_list "$m" "$set $added"; then added="$added $m"; fi
    done <<<"$EDGES"
    if [ -z "$added" ]; then break; fi
    set="$(printf '%s\n' $set $added | sort -u)"
  done
  printf '%s\n' $set
}

full=false
code=""    # 代码变了的模块
data=""    # 读的数据变了的模块
if [ "${1:-}" = "--all" ]; then
  full=true
  echo "full run: requested with --all" >&2
else
  while IFS= read -r f; do
    if [ -z "$f" ]; then continue; fi
    m="$(module_of "$f")"
    if [ -n "$m" ]; then
      code="$code $m"
      continue
    fi
    matched=""
    while read -r prefix reader; do
      case "$f" in
      "$prefix"*) data="$data $reader"; matched=1 ;;
      esac
    done <<<"$DATA_DEPS"
    if [ -n "$matched" ]; then continue; fi
    case "$f" in
    */*) ;;
    *.md) continue ;;
    esac
    full=true
    echo "full run: $f is outside every module" >&2
    break
  done
fi

if [ "$full" = true ]; then
  affected="$MODULES"
  has_code=true
else
  code="$(printf '%s\n' $code | closure)"
  affected="$(printf '%s\n' $code $data | closure)"
  if [ -n "$code" ]; then has_code=true; else has_code=false; fi
  echo "code changed in: $(echo ${code:-none})" >&2
  echo "affected: $(echo ${affected:-none})" >&2
fi

# 带 faults 标签文件的模块。和 Makefile 的 FAULT_MODULES 是同一个定义（那边按 pkg、services/<名字> 截目录）。
fault=""
for f in $(git grep -lE '^//go:build faults' -- '*.go' || true); do
  m="$(module_of "$f")"
  if [ -n "$m" ] && in_list "$m" "$affected" && ! in_list "$m" "$fault"; then fault="$fault $m"; fi
done

to_json() { printf '%s\n' $1 | sed '/^$/d; s|^|./|' | sort | jq -R . | jq -sc .; }

jq -cn --argjson full "$full" --argjson code "$has_code" \
  --argjson modules "$(to_json "$affected")" --argjson fault_modules "$(to_json "$fault")" \
  '{full: $full, code: $code, modules: $modules, fault_modules: $fault_modules}'
