#!/bin/bash
set -euo pipefail
H=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd); OUT=${1:-$H/out}; mkdir -p "$OUT"
REPO=$(cd "$H/.." && pwd)
SYS=${SLACKSCOPE_SYSTEM:-$REPO/slackscope}
[ -f "$SYS/src/core/dag_classifier/dag_model.py" ] || { echo "fetch failed: $SYS/src/core/dag_classifier/dag_model.py" >&2; exit 2; }
export SLACKSCOPE_SYSTEM=$(cd "$SYS" && pwd)
SUBSET=${ALIBABA_SUBSET_DIR:-$OUT/alibaba_subset}
if [ ! -f "$SUBSET/index.json" ]; then
  [ -z "${ALIBABA_SUBSET_DIR:-}" ] || { echo "no index.json in ALIBABA_SUBSET_DIR=$SUBSET" >&2; exit 1; }
  "$H/fetch_subset.sh" "$OUT"
fi
export MPLCONFIGDIR=${MPLCONFIGDIR:-$OUT/.mpl} SLACKSCOPE_SIBLING_ORDER=group
python3 "$H/evaluate.py" "$SUBSET" "$OUT/eval"
python3 "$REPO/plots/table2.py" --eval "$OUT/eval/alibaba_traces" --out "$OUT/table2.tex"
python3 "$REPO/plots/table3.py" --eval "$OUT/eval/alibaba_traces" --out "$OUT/table3.tex"
python3 "$REPO/plots/fig4.py" --samples "$OUT/eval/alibaba_traces/slack_error_samples.csv" --out "$OUT"
echo "Tables 2 and 3: $OUT/table2.tex $OUT/table3.tex   Figure 4: $OUT/fig4_slack_error_cdf.pdf   all numbers: $OUT/eval/alibaba_traces/summary.json"
