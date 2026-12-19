#!/bin/bash
unset DEPLOYED
R=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
if [ -z "${RUN_POINT:-}" ]; then SYS=${SLACKSCOPE_SYSTEM:-$R/slackscope}
  [ -d "$SYS/src/core" ] || { echo "fetch failed: $SYS/src/core" >&2; exit 2; }; fi
export CONDITIONS=${CONDITIONS:-$R/harness/conditions.json} DURATION=${DURATION:-60} PROFILE_S=${PROFILE_S:-300}
export WORKLOADS=${WORKLOADS:-$R/workloads/default.json}
ROOT=${RESULTS:-$R/results_mini}; P=${RUN_POINT:-$R/experiments/run_point.sh}; WS=${*:-$(python3 -B "$R/harness/workloads.py" seeds "$WORKLOADS")}
CAL_ARM=${CAL_ARM:-fcfs_node:llr@fig7_node_fcfs}; CAL_SECOND=${CAL_SECOND:-}; CAL_K=${CAL_K:-0.8}
CAL_COARSE=${CAL_COARSE:-"0.3 0.4 0.5 0.6 0.7 0.8 0.9"}; CAL_FINE_STEP=${CAL_FINE_STEP:-0.05}; CAL_REPS=${CAL_REPS:-"21 22"}
CAL_ALPHA=${CAL_ALPHA:-$(python3 -B "$R/harness/workloads.py" get "$WORKLOADS" alpha)}; BASE_RPS=${BASE_RPS:-$(python3 -B "$R/harness/workloads.py" get "$WORKLOADS" base_rps)}
OUT=$ROOT/load_calibration; mkdir -p "$OUT"; say(){ echo "$(date '+%m-%d %H:%M') calibrate_load: $*" | tee -a "$OUT/progress.log"; }
FAILED=0; fail(){ FAILED=1; say "$@"; }
label(){ python3 -c "import sys; t=sys.argv[1]; s,_,c=t.partition('@'); a,_,b=s.partition(':'); print(f'{a}_{b}-{c}')" "$1"; }
REF=$(label "$CAL_ARM")
setup(){ local w=$1; unset DEPLOYED
  if [ -f "$ROOT/eval/ws$w/calibration/calibration/classifier-artifact.json" ] && [ -f "$ROOT/eval/ws$w/profile/unqueued_endpoint_p90.json" ]; then return 0; fi
  RESULTS=$ROOT bash $P deploy $w k8s_default || return 1; export DEPLOYED=$w.k8s_default
  RESULTS=$ROOT bash $P calibrate $w k8s_default && RESULTS=$ROOT bash $P profile $w k8s_default; }
share(){ mkdir -p $OUT/eval/ws$1; rm -rf $OUT/eval/ws$1/calibration $OUT/eval/ws$1/profile; cp -r $ROOT/eval/ws$1/calibration $ROOT/eval/ws$1/profile $OUT/eval/ws$1/; }
level(){ local w=$1 x=$2 r; for r in $CAL_REPS; do
  RESULTS=$OUT ALPHA=$CAL_ALPHA REP=$r bash $P point $w $r k8s_default $x $CAL_K $CAL_ARM $CAL_SECOND || fail "ws$w x$x r$r: failed, left out"; done; }
region(){ python3 -B "$R/harness/load_criterion.py" region "$OUT" --workload $1 --phase "$REF" --k $CAL_K --base-rps $BASE_RPS > "$OUT/eval/ws$1/load_calibration.json.tmp"; }
field(){ python3 -c "import json,sys; v=json.load(open(sys.argv[1])).get(sys.argv[2]); print('' if v is None else v)" "$1" "$2"; }
fine(){ python3 -c "import sys; e,s=float(sys.argv[1]),float(sys.argv[2]); print(' '.join(f'{x:g}' for x in (round(e-s,4), round(e+s,4)) if x > 0))" "$1" "$2"; }
say "start: workloads $WS, reference $CAL_ARM (+ ${CAL_SECOND:-nothing}), k $CAL_K, coarse $CAL_COARSE, fine step $CAL_FINE_STEP, traces $CAL_REPS, ${DURATION}-s runs"
for w in $WS; do
  setup $w || { fail "ws$w: setup failed"; continue; }
  export DEPLOYED=$w.k8s_default; share $w
  for x in $CAL_COARSE; do level $w $x; done
  region $w; J=$OUT/eval/ws$w/load_calibration.json.tmp
  for e in $(field $J low) $(field $J high); do for x in $(fine $e $CAL_FINE_STEP); do level $w $x; done; done
  region $w; rc=$?; [ $rc = 0 ] || FAILED=1; mv $J $OUT/eval/ws$w/load_calibration.json; mkdir -p $ROOT/eval/ws$w; cp $OUT/eval/ws$w/load_calibration.json $ROOT/eval/ws$w/
  say "ws$w: region $(field $OUT/eval/ws$w/load_calibration.json low)-$(field $OUT/eval/ws$w/load_calibration.json high), 1.0x = $(field $OUT/eval/ws$w/load_calibration.json default) of $BASE_RPS req/s ($(field $OUT/eval/ws$w/load_calibration.json default_rps) req/s)$([ $rc = 0 ] || echo ': NO DEFAULT, see the file')"
done
unset DEPLOYED; say "done$([ $FAILED = 0 ] || echo ', with failures (above)')"; exit $FAILED
