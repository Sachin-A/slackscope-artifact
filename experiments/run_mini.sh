#!/bin/bash
unset DEPLOYED
R=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
if [ -z "${RUN_POINT:-}" ]; then SYS=${SLACKSCOPE_SYSTEM:-$R/slackscope}
  [ -d "$SYS/src/core" ] || { echo "fetch failed: $SYS/src/core" >&2; exit 2; }; export SLACKSCOPE_SYSTEM=$(cd "$SYS" && pwd); fi
WORKLOADS=${WORKLOADS:-$R/workloads/default.json}
WSA=$(python3 -B "$R/harness/workloads.py" seeds "$WORKLOADS") || exit 2; SET_ALPHA=$(python3 -B "$R/harness/workloads.py" get "$WORKLOADS" alpha) || exit 2
export WORKLOADS CONDITIONS=${CONDITIONS:-$R/harness/conditions.json} DURATION=${DURATION:-60} PROFILE_S=${PROFILE_S:-300} ALPHA=${ALPHA:-$SET_ALPHA}
WS1=${WSA%% *}; WS2="$WS1 $(echo $WSA | cut -d' ' -f2)"
ROOT=${RESULTS:-$R/results_mini}; P=${RUN_POINT:-$R/experiments/run_point.sh}; REPS=${REPS:-${REP:-11}}; STAGES=${*:-"A B C D"}
SS=${SS_PLACEMENT:-learned}; RUN_NAME=${RUN_NAME:-mini}
CAL=${CAL_SCRIPT:-$R/experiments/calibrate_load.sh}; VRATE=${VARIANT_RATE:-"python3 -B $R/harness/variant_rate.py"}
WS_DEFAULT=${WS_DEFAULT:-$WSA}; WS_SWEEP=${WS_SWEEP:-$WS2}; WS_BURST=${WS_BURST:-${WS_SWEEP%% *}}
WS_QUEUE=${WS_QUEUE:-${WS_SWEEP%% *}}; WS_CASE=${WS_CASE:-${WS_QUEUE%% *}}; WS_STRUCT=${WS_STRUCT:-$WS1}
LOADS=${LOADS:-"0.8 1.2"}; BURSTS=${BURSTS:-"1.0 0.4 0.2"}; QBOUNDS=${QBOUNDS:-"10 50"}; F7=${FIG7_SWEEP:-1}
CASE_MULT=${CASE_MULT:-0.8}; CASE_K=${CASE_K:-1.0}
STRUCTURAL=${STRUCTURAL:-$R/workloads/structural.json}
if [ -z "${VARIANTS:-}" ]; then
  VARIANTS=$(python3 -B "$R/harness/workloads.py" variants "$STRUCTURAL") || exit 2
fi
BASELINES="fcfs:llr@cpu_lr_fcfs sjf:llr@cpu_lr_sjf tailclipper:llr@cpu_lr_tailclipper cameo:llr@cpu_lr_cameo grandslam:llr@cpu_lr_grandslam fifer:llr@cpu_lr_fifer"
SSLINES="slackscope_reqdl_sl:fmarg@slackscope slackscope_reqdl_sl:fmarg@slackscope_oracle slackscope_noclf_sl:fmarg@slackscope_noclf"
LADDER="fcfs_node:llr@fig7_node_fcfs slackscope_reqdl_sl:llr@scheduling_only slackscope_reqdl_sl:fmarg@fig7_sa_slack"
case $SS in
  learned) K_LINES="$BASELINES"; L_LINES="$SSLINES"; K_A="$LADDER fcfs:fmarg@fig7_lb_only"
           L_A="fcfs:llr@fig7_placement_only"; SS_ARM_GROUP=L;;
  k8s_default) K_LINES="$BASELINES $SSLINES"; L_LINES=""; K_A="$LADDER fcfs:fmarg@fig7_lb_only"; L_A=""
               SS_ARM_GROUP=K;;
  *) echo "SS_PLACEMENT must be learned or k8s_default" >&2; exit 2;;
esac
qk(){ local a out=""; for a in $BASELINES; do out="$out ${a}_q$1"; done; echo $out; }
qs(){ echo "slackscope_reqdl_sl:fmarg@slackscope_q$1"; }
f7(){ [ "$F7" = 1 ] && echo "$LADDER"; return 0; }
has(){ case " $1 " in *" $2 "*) return 0;; esac; return 1; }
mkdir -p "$ROOT"; say(){ echo "$(date '+%m-%d %H:%M') $RUN_NAME: $*" | tee -a "$ROOT/progress.log"; }
FAILED=0; fail(){ FAILED=1; say "$@"; }
mult(){ python3 -c "import sys; print(f'{float(sys.argv[1]) * float(sys.argv[2]):.4g}')" "$1" "$2"; }
pt(){ local res=$1 w=$2 x=$3 k=$4 pl=${PL:-k8s_default}; shift 4
  RESULTS=$res bash $P point $w $REP $pl $x $k "$@" && return 0
  say "ws$w x$x k$k ($res): failed; redeploying and retrying once"
  ( unset DEPLOYED; RESULTS=$res bash $P deploy $w $pl ) || { fail "ws$w: redeploy failed"; return 1; }
  RESULTS=$res bash $P point $w $REP $pl $x $k "$@" || { fail "ws$w x$x k$k ($res): failed again, left out"; return 1; }; }
pts(){ local r; for r in $REPS; do REP=$r pt "$@"; done; }
setup(){ local res=$1 w=$2 i; unset DEPLOYED
  for i in 1 2; do
    RESULTS=$res bash $P deploy $w k8s_default || { fail "ws$w ($res): deploy failed"; return 1; }
    export DEPLOYED=$w.k8s_default
    RESULTS=$res bash $P calibrate $w k8s_default && RESULTS=$res bash $P profile $w k8s_default && return 0
    unset DEPLOYED; [ $i = 1 ] && say "ws$w ($res): calibrate/profile failed; redeploying and trying once more"
  done; fail "ws$w ($res): calibrate/profile failed"; return 1; }
x1(){ local w=$1 f=$ROOT/eval/ws$1/load_calibration.json v="" kv
  for kv in ${LOAD_SCALES:-}; do [ "${kv%%:*}" = "$w" ] && v=${kv#*:}; done
  if [ -z "$v" ]; then
    [ -f "$f" ] || RESULTS=$ROOT RUN_POINT=$P DEPLOYED= bash "$CAL" $w >&2
    v=$(python3 -c "import json,sys; d=json.load(open(sys.argv[1])); print(d.get('default') or '')" "$f" 2>/dev/null)
  fi
  [ -n "$v" ] || { say "ws$w: no calibrated 1.0x ($f): its points are left out" >&2; return 1; }
  echo "$v"; }
calibrated(){ local w=$1 kv; for kv in ${LOAD_SCALES:-}; do [ "${kv%%:*}" = "$w" ] && { echo ${kv#*:}; return 0; }; done
  python3 -c "import json,sys; d=json.load(open(sys.argv[1])); v=d.get('default'); print(v) if v else sys.exit(1)" "$ROOT/eval/ws$w/load_calibration.json" 2>/dev/null; }
share(){ mkdir -p $2/eval/ws$3; rm -rf $2/eval/ws$3/calibration $2/eval/ws$3/profile; cp -r $1/eval/ws$3/calibration $1/eval/ws$3/profile $2/eval/ws$3/; }
learned(){ local res=$1 w=$2 x=$3; share $res $res/learned $w
  PLACE_LOAD=$x RESULTS=$res/learned bash $P place $w || { fail "ws$w: place failed"; return 1; }
  unset DEPLOYED; RESULTS=$res/learned bash $P deploy $w learned || { fail "ws$w: deploy on learned failed"; return 1; }
  export DEPLOYED=$w.learned; }
say "start: stages $STAGES, default $WS_DEFAULT, load sweep $WS_SWEEP (x $LOADS), burstiness $WS_BURST (k $BURSTS), queue $WS_QUEUE (bounds $QBOUNDS), cases $WS_CASE, structural $WS_STRUCT, traces $REPS, ${DURATION}-s runs, alpha $ALPHA, SlackScope on $SS, commit $(git -C "$R" rev-parse --short HEAD 2>/dev/null)"
for st in $STAGES; do case $st in
A) for w in $WS_DEFAULT; do setup $ROOT $w || continue; X=$(x1 $w) || { FAILED=1; continue; }
     pts $ROOT $w $X 0.1 $K_LINES $K_A
     if [ -n "$L_LINES" ] && learned $ROOT $w $X; then
       PL=learned pts $ROOT/learned $w $X 0.1 $L_LINES $L_A
     fi
     say "A ws$w done (1.0x = $X)"; done ;;
B|C)
   [ $st = C ] && [[ " $STAGES " == *" B "* ]] && continue
   doB=0; doC=0; [[ " $STAGES " == *" B "* ]] && doB=1; [[ " $STAGES " == *" C "* ]] && doC=1
   ALL=""; for w in $([ $doB = 1 ] && echo $WS_SWEEP $WS_BURST) $([ $doC = 1 ] && echo $WS_QUEUE $WS_CASE); do has "$ALL" $w || ALL="$ALL $w"; done
   for w in $ALL; do
     sw=0; bu=0; qu=0; ca=0
     [ $doB = 1 ] && has "$WS_SWEEP" $w && sw=1; [ $doB = 1 ] && has "$WS_BURST" $w && bu=1
     [ $doC = 1 ] && has "$WS_QUEUE" $w && qu=1; [ $doC = 1 ] && has "$WS_CASE" $w && ca=1
     setup $ROOT $w || continue; X=$(x1 $w) || { FAILED=1; continue; }; XC=$(mult $X $CASE_MULT)
     [ $sw = 1 ] && for m in $LOADS; do pts $ROOT $w $(mult $X $m) 0.1 $K_LINES $(f7); done
     [ $bu = 1 ] && for k in $BURSTS; do pts $ROOT $w $X $k $K_LINES $(f7); done
     if [ $qu = 1 ]; then share $ROOT $ROOT/queue_bound $w; for q in $QBOUNDS; do
       if [ $SS_ARM_GROUP = K ]; then pts $ROOT/queue_bound $w $X 0.1 $(qk $q) $(qs $q); else pts $ROOT/queue_bound $w $X 0.1 $(qk $q); fi; done; fi
     if [ $ca = 1 ]; then share $ROOT $ROOT/case_burst $w; share $ROOT $ROOT/case_scaleout $w
       CB="sjf:llr@cpu_lr_sjf"; CS="sjf:llr@cpu_lr_sjf sjf:llr@cpu_lr_sjf+scaleout"
       [ $SS_ARM_GROUP = K ] && { CB="$CB slackscope_reqdl_sl:fmarg@slackscope"; CS="$CS slackscope_reqdl_sl:fmarg@slackscope slackscope_reqdl_sl:fmarg@slackscope+scaleout"; }
       HARNESS_ARGS="--phase-load-step 60:10:1.6" DURATION=120 pts $ROOT/case_burst $w $XC $CASE_K $CB
       HARNESS_ARGS="--phase-endpoint-surge 30:1.3" DURATION=120 pts $ROOT/case_scaleout $w $XC $CASE_K $CS
     fi
     if [ -n "$L_LINES" ] && learned $ROOT $w $X; then
       [ $sw = 1 ] && for m in $LOADS; do PL=learned pts $ROOT/learned $w $(mult $X $m) 0.1 $L_LINES; done
       [ $bu = 1 ] && for k in $BURSTS; do PL=learned pts $ROOT/learned $w $X $k $L_LINES; done
       if [ $qu = 1 ]; then share $ROOT/learned $ROOT/queue_bound/learned $w; mkdir -p $ROOT/queue_bound/learned/eval/ws$w
         rm -rf $ROOT/queue_bound/learned/eval/ws$w/placement; cp -r $ROOT/learned/eval/ws$w/placement $ROOT/queue_bound/learned/eval/ws$w/
         for q in $QBOUNDS; do PL=learned pts $ROOT/queue_bound/learned $w $X 0.1 $(qs $q); done; fi
       if [ $ca = 1 ]; then for d in case_burst case_scaleout; do share $ROOT/learned $ROOT/$d/learned $w
           rm -rf $ROOT/$d/learned/eval/ws$w/placement; cp -r $ROOT/learned/eval/ws$w/placement $ROOT/$d/learned/eval/ws$w/; done
         HARNESS_ARGS="--phase-load-step 60:10:1.6" DURATION=120 PL=learned pts $ROOT/case_burst/learned $w $XC $CASE_K slackscope_reqdl_sl:fmarg@slackscope
         HARNESS_ARGS="--phase-endpoint-surge 30:1.3" DURATION=120 PL=learned pts $ROOT/case_scaleout/learned $w $XC $CASE_K slackscope_reqdl_sl:fmarg@slackscope slackscope_reqdl_sl:fmarg@slackscope+scaleout
       fi
     fi
     say "B/C ws$w done (1.0x = $X)"; done ;;
D) for w in $WS_STRUCT; do
     X=$(calibrated $w) || { setup $ROOT $w && X=$(x1 $w); } || { fail "D ws$w: no calibrated 1.0x, left out"; continue; }
     for v in $VARIANTS; do
       knob=${v%%:*} val=${v#*:}; name=$(echo "$knob-$val" | tr '/:.' '___')
       ( FAILED=0; unset SLACKSCOPE_DEPTH SLACKSCOPE_WIDTH SLACKSCOPE_FAMILY_MIX SLACKSCOPE_SLACKABLE_SPAN_FRACTION SLACKSCOPE_SLACK_CONTRAST_RATIO SLACKSCOPE_ENTRY_AMBIGUITY
         case $knob in ambiguity) export SLACKSCOPE_ENTRY_AMBIGUITY=$val; XV=$X;;
           depth) export SLACKSCOPE_DEPTH=$val; XV=$($VRATE --seed $w --scale $X --depth $val);;
           width) export SLACKSCOPE_WIDTH=$val; XV=$($VRATE --seed $w --scale $X --width $val);;
           mix) export SLACKSCOPE_FAMILY_MIX=$val; XV=$($VRATE --seed $w --scale $X --family-mix ${val#*:});;
           slackable) export SLACKSCOPE_SLACKABLE_SPAN_FRACTION=$val; XV=$($VRATE --seed $w --scale $X --slackable-span-fraction $val);;
           contrast) export SLACKSCOPE_SLACK_CONTRAST_RATIO=$val; XV=$($VRATE --seed $w --scale $X --slack-contrast-ratio $val);;
           *) say "D: unknown variant $v"; exit 1;; esac
         [ -n "$XV" ] || { say "D ws$w $knob=$val: no load"; exit 1; }
         S=$ROOT/struct_$name; setup $S $w && pts $S $w $XV 0.1 $K_LINES || exit 1
         if [ -n "$L_LINES" ]; then learned $S $w $XV && PL=learned pts $S/learned $w $XV 0.1 $L_LINES || exit 1; fi
         say "D ws$w $knob=$val done (1.0x = $XV)"; exit $FAILED ) || fail "D ws$w $knob=$val failed"
     done; done ;;
esac; done
unset DEPLOYED; RESULTS=$ROOT bash $P clean; say "done$([ $FAILED = 0 ] || echo ', with failures (above)')"; exit $FAILED
