#!/usr/bin/env bash
# 把评测集分成开发集和留出集，写 chaos/eval/split.json。设计：docs/design/6a-agent-eval.md 第 2 节第 4 项，ADR-0062。
#
#   agent-eval-split.sh [--seed <字符串>] [--holdout <个数>] [--check]
#
# 评测集是 chaos/scenarios/ 里 scenario.yaml 写了 blind: yes 的场景（在集群上验过的）。
# 分法要满足两条：不由人挑；任何人在任何机器上重做得到同一个结果。所以不用随机数发生器
# （BSD awk 和 gawk 的 rand 不一样），用摘要排序：
#   1. 每个场景算 SHA-256(种子 + ":" + 编号)。
#   2. 按（风险档、类别、摘要）排序：同一档、同一类的挨在一起，组内的先后由摘要定。
#   3. 在这个顺序上等距取 --holdout 个做留出集（第 i 个取位置 floor((i + 0.5) * 总数 / 个数)）。
#      等距取样保证每一档、每一类在留出集里的份额和它在总体里的份额差不多。
# 其余的是开发集。
#
# --check 不写文件：重算一遍和现有的 split.json 比，不一样就退出码 1（池里加了新场景、或者有人手改了文件）。
# 池变了不要重分：新场景默认进开发集（手工加进 dev，写明日期），留出集一旦定下就不动，
# 否则“留出”的那几个可能已经被看过。
#
# 不连集群。macOS 自带的 bash 3.2 能运行。
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
SCENARIOS="$ROOT/chaos/scenarios"
OUT="$ROOT/chaos/eval/split.json"

SEED="20261203"
HOLDOUT=8
CHECK=false
while [[ $# -gt 0 ]]; do
  case "$1" in
  --seed) SEED="$2"; shift 2 ;;
  --holdout) HOLDOUT="$2"; shift 2 ;;
  --check) CHECK=true; shift ;;
  *) echo "error: unknown argument $1" >&2; exit 2 ;;
  esac
done

field() { # 文件 键 -> 顶层 "键: 值" 的值
  sed -n "s/^$2:[[:space:]]*//p" "$1" | head -1
}
sha() { printf '%s' "$1" | shasum -a 256 | cut -d' ' -f1; }

rows=""
for f in "$SCENARIOS"/s*/scenario.yaml; do
  [[ "$(field "$f" blind)" == "yes" ]] || continue
  id="$(field "$f" id)"
  rows+="$(field "$f" risk) $(field "$f" category) $(sha "$SEED:$id") $id"$'\n'
done
sorted="$(printf '%s' "$rows" | LC_ALL=C sort)"
total="$(printf '%s\n' "$sorted" | grep -c .)"
[[ "$HOLDOUT" -gt 0 && "$HOLDOUT" -lt "$total" ]] || { echo "error: --holdout must be between 1 and $((total - 1))" >&2; exit 2; }

json="$(printf '%s\n' "$sorted" | awk -v n="$total" -v k="$HOLDOUT" -v seed="$SEED" '
  BEGIN { for (i = 0; i < k; i++) pick[int((i + 0.5) * n / k)] = 1 }
  NF == 4 {
    if ((NR - 1) in pick) held = held (held == "" ? "" : ",") "\"" $4 "\""
    else dev = dev (dev == "" ? "" : ",") "\"" $4 "\""
  }
  END { printf "{\"seed\":\"%s\",\"total\":%d,\"dev\":[%s],\"holdout\":[%s]}\n", seed, n, dev, held }
' | jq -S '.dev |= sort | .holdout |= sort')"

if $CHECK; then
  [[ -f "$OUT" ]] || { echo "error: $OUT does not exist" >&2; exit 1; }
  if [[ "$(jq -S '{seed, total, dev, holdout}' "$OUT")" == "$json" ]]; then
    echo "split.json matches (dev $(jq '.dev | length' "$OUT"), holdout $(jq '.holdout | length' "$OUT"))"
    exit 0
  fi
  echo "error: split.json differs from a fresh split of the current pool" >&2
  exit 1
fi

mkdir -p "$(dirname "$OUT")"
printf '%s\n' "$json" >"$OUT"
echo "wrote $OUT: dev $(jq '.dev | length' "$OUT"), holdout $(jq '.holdout | length' "$OUT") (seed $SEED)"
