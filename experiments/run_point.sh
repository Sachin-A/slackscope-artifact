#!/bin/bash
usage() { echo "usage: experiments/run_point.sh profile WS | calibrate WS | place WS | deploy WS PLACEMENT | point WS REP PLACEMENT LOAD K ARM... | clean" >&2; }
R=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
export KUBECONFIG=${KUBECONFIG:-$HOME/.kube/config}; NS=experiment-application
SYS=${SLACKSCOPE_SYSTEM:-$R/slackscope}
if [ ! -d "$SYS/src/core" ] && [ "${BASH_SOURCE[0]}" = "$0" ]; then echo "fetch failed: $SYS/src/core" >&2; exit 2; fi
export SLACKSCOPE_SYSTEM=$(cd "$SYS" 2>/dev/null && pwd || echo "$SYS") WORKLOADS=$(cd "$(dirname "${WORKLOADS:-$R/workloads/default.json}")" && pwd)/$(basename "${WORKLOADS:-default.json}")
RESULTS=${RESULTS:-$R/results}; LOG=$RESULTS/run.log; umask 077; mkdir -p "$RESULTS"
: "${CONDITIONS:?set CONDITIONS to a condition file, e.g. harness/conditions.json}"; CONDITIONS=$(cd "$(dirname "$CONDITIONS")" && pwd)/$(basename "$CONDITIONS")
export APP_REQUEST_SCALE=${APP_REQUEST_SCALE:-0.6} SLACKSCOPE_VIRTUAL_DEADLINE_MULT=${ALPHA:-1.5} SLACKSCOPE_CONDITIONS=$CONDITIONS SLACKSCOPE_WORK_DIR=${SLACKSCOPE_WORK_DIR:-$R/work} SLACKSCOPE_PLAIN_MESH=1
say(){ echo "$(date '+%m-%d %H:%M') $*" | tee -a "$LOG"; }
clean(){ timeout 90 kubectl -n $NS delete gateway slackscope-waypoint-plain --ignore-not-found >/dev/null 2>&1; timeout 90 kubectl -n $NS delete endpointslice -l endpointslice.kubernetes.io/managed-by=slackscope-deploy --ignore-not-found >/dev/null 2>&1; }
healthy(){ local bad; for h in $(seq 1 40); do bad=$(timeout 40 kubectl get nodes --no-headers 2>/dev/null | awk '$2!="Ready"' | wc -l); [ "$bad" = 0 ] && return 0; sleep 30; done; return 1; }
KNOBS="${HARNESS_ARGS:-}"; [ -n "${SLACKSCOPE_DEPTH:-}" ] && KNOBS="$KNOBS --depth $SLACKSCOPE_DEPTH"; [ -n "${SLACKSCOPE_WIDTH:-}" ] && KNOBS="$KNOBS --width $SLACKSCOPE_WIDTH"; [ -n "${SLACKSCOPE_FAMILY_MIX:-}" ] && KNOBS="$KNOBS --family-mix $SLACKSCOPE_FAMILY_MIX"
[ -n "${SLACKSCOPE_SLACKABLE_SPAN_FRACTION:-}" ] && KNOBS="$KNOBS --slackable-span-fraction $SLACKSCOPE_SLACKABLE_SPAN_FRACTION"; [ -n "${SLACKSCOPE_SLACK_CONTRAST_RATIO:-}" ] && KNOBS="$KNOBS --slack-contrast-ratio $SLACKSCOPE_SLACK_CONTRAST_RATIO"
[ -n "${SLACKSCOPE_ENTRY_AMBIGUITY:-}" ] && export SLACKSCOPE_ENTRY_AMBIGUITY && KNOBS="$KNOBS --entry-ambiguity $SLACKSCOPE_ENTRY_AMBIGUITY"
CUR=${DEPLOYED:-}
unset SLACKSCOPE_ORACLE_TYPE SLACKSCOPE_ORACLE_WORK; export SLACKSCOPE_SETTINGS_CHECK=enforce
verify_deployed(){ local got; got=$(kubectl -n $NS get configmap slackscope-runtime-metadata -o jsonpath='{.data.runtime-metadata\.json}' 2>/dev/null | python3 -B "$R/harness/deployed_knobs.py" 2>/dev/null)
  [ "$got" = "$1.$2" ] || { say "deployed is '$got', not $1.$2: refusing to measure"; return 1; }; }
placement_file(){ echo "$RESULTS/eval/ws$1/placement/learned_placement.json"; }
gate(){ local v rc; v=$(python3 -B "$R/harness/eval_gate.py" "$1" "$2" 2>&1); rc=$?; [ $rc = 0 ] && return 0; say "  $v: rejected"; return 1; }
reject(){ local to i=1; to="$1_rejected_$(date +%m%d-%H%M%S)"; while [ -e "$to.$i" ]; do i=$((i+1)); done; to="$to.$i"
  mv "$1" "$to" && say "  kept as $(basename "$to")"; }
deploy(){ [ "$CUR" = $1.$2 ] && return 0; local i PF=""
  if [ "$2" = learned ]; then PF=$(placement_file $1); [ -f "$PF" ] || { say "no learned placement for ws$1: run 'experiments/run_point.sh place $1' first"; return 1; }; fi
  for i in 1 2; do healthy; say "deploy ws$1 $2 (try $i)"
  if WS=$1 SLACKSCOPE_PLACEMENT_FILE=$PF timeout 2400 bash "$R/experiments/deploy.sh" $2 > "$RESULTS/deploy_ws$1_$2_$i.log" 2>&1; then kubectl -n $NS set resources deploy/trace-collector --limits=memory=768Mi >/dev/null; kubectl -n $NS rollout status deploy/trace-collector --timeout=180s >/dev/null; sleep 30; CUR=$1.$2; return 0; fi
  say "deploy FAILED ($i): $(tail -1 "$RESULTS/deploy_ws$1_$2_$i.log" | cut -c1-160)"; done; return 1; }
point(){ local ws=$1 r=$2 pl=$3 load=$4 k=$5 OUT=$RESULTS/ws$1/r$2/x$4k$5t$SLACKSCOPE_VIRTUAL_DEADLINE_MULT/$3 P=$RESULTS/eval/ws$1/profile seed=$(( $1*100+50+$2 )) PH; shift 5; [ -f $OUT/SUCCESS.txt ] && return 0
  [ -f $P/unqueued_endpoint_p90.json ] || { say "no profile for ws$ws: run 'experiments/run_point.sh profile $ws' first"; return 1; }
  local CAL=$RESULTS/eval/ws$ws/calibration/calibration/classifier-artifact.json
  [ -f $CAL ] || { say "no calibration for ws$ws: run 'experiments/run_point.sh calibrate $ws' first"; return 1; }
  gate calibration $RESULTS/eval/ws$ws/calibration && gate profile $P || { say "ws$ws: rejected calibration or profile: run calibrate and profile again"; return 1; }
  PH=$(python3 -c "import random,sys; a=sys.argv[2:]; random.Random(sys.argv[1]).shuffle(a); print(' '.join('--phase '+x for x in a))" "final.$ws.$r.$pl.$load.$k" "$@")
  deploy $ws $pl || return 1; verify_deployed $ws $pl || return 1; rm -rf $OUT; mkdir -p $OUT; say "run ws$ws r$r x$load k$k target $SLACKSCOPE_VIRTUAL_DEADLINE_MULT $pl"; cd "$R"
  printf 'workload=%s\nrepetition=%s\nplacement=%s\nload=%s\nk=%s\ntarget=%s\ntrace_seed=%s\nphases=%s\ncommit=%s\nconditions_sha=%s\nstarted=%s\n' $ws $r $pl $load $k $SLACKSCOPE_VIRTUAL_DEADLINE_MULT $seed "$PH" "$(git rev-parse HEAD 2>/dev/null)" "$(sha256sum < "$CONDITIONS" | cut -c1-12)" "$(date -Is)" > $OUT/manifest.txt
  [ $pl = learned ] && echo "placement_file_sha=$(sha256sum < "$(placement_file $ws)" | cut -c1-12)" >> $OUT/manifest.txt
  SLACKSCOPE_LOADGEN_SEED=$seed SLACKSCOPE_AGENT_ENV= SLACKSCOPE_APP_ENV= SLACKSCOPE_ROUTE_ENV= timeout 5400 env PYTHONPATH=".:$SLACKSCOPE_SYSTEM" python3 harness/run_experiment.py --kubeconfig "$KUBECONFIG" --skip-deploy $KNOBS --warmup-s 20 --cooldown-s 5 --classifier-artifact $CAL --include-request-records --no-slo-deadlines $PH --duration-s ${DURATION:-60} --phase-rps-scale $load --phase-burst-k $k --score-class-p90 --unqueued-profile $P/unqueued_p90.json --dump-phase-traces --output-dir $OUT > $OUT/run.log 2>&1
  say "  ws$ws r$r x$load k$k $pl: $(python3 -B "$R/harness/one_line.py" $OUT 2>&1 | tail -1)"; find $OUT \( -name spans.json -o -name spans_all.json -o -name '*stats_samples.json' -o -name '*.log' \) -size +200k ! -name run.log -exec gzip -f {} +
  [ -f $OUT/SUCCESS.txt ] || { say "run FAILED: $(tail -1 $OUT/run.log | cut -c1-200)"; return 1; }; }
profile(){ local ws=$1 pl=${2:-k8s_default} P=$RESULTS/eval/ws$1/profile CAL=$RESULTS/eval/ws$1/calibration/calibration/classifier-artifact.json try
  if [ -f $P/unqueued_endpoint_p90.json ]; then gate profile $P && return 0; reject $P; fi
  [ -f $CAL ] || { say "no calibration for ws$ws: run 'experiments/run_point.sh calibrate $ws' first"; return 1; }
  deploy $ws $pl || return 1; verify_deployed $ws $pl || return 1; cd "$R"
  for try in 1 2; do rm -rf $P; mkdir -p $P; say "profile ws$ws on stock Istio$([ $try = 2 ] && echo ', again on the same deployment')"
  SLACKSCOPE_AGENT_ENV= SLACKSCOPE_APP_ENV= SLACKSCOPE_ROUTE_ENV= timeout 3000 env PYTHONPATH=".:$SLACKSCOPE_SYSTEM" python3 harness/run_experiment.py --kubeconfig "$KUBECONFIG" --skip-deploy $KNOBS --warmup-s 20 --cooldown-s 5 --classifier-artifact $CAL --include-request-records --no-slo-deadlines --phase fcfs:llr@istio --duration-s ${PROFILE_S:-600} --phase-rps-scale 0.1 --phase-burst-k 1.0 --output-dir $P > $P/run.log 2>&1
  python3 "$R/harness/analyze_profile.py" $P > $P/analysis.txt 2>&1; [ -f $P/unqueued_endpoint_p90.json ] || { say "profile ws$ws FAILED"; return 1; }
  gate profile $P && { say "profiled ws$ws"; return 0; }; reject $P; done
  say "profile ws$ws: rejected twice on this deployment"; return 1; }
calibrate(){ local ws=$1 pl=${2:-k8s_default} C=$RESULTS/eval/ws$1/calibration try
  if [ -f $C/calibration/classifier-artifact.json ]; then gate calibration $C && return 0; reject $C; fi
  deploy $ws $pl || return 1; verify_deployed $ws $pl || return 1; cd "$R"
  for try in 1 2; do rm -rf $C; mkdir -p $C; say "calibrate ws$ws on $pl$([ $try = 2 ] && echo ', again on the same deployment')"
  printf 'workload=%s\nplacement=%s\ncommit=%s\nconditions_sha=%s\nstarted=%s\n' $ws $pl "$(git rev-parse HEAD 2>/dev/null)" "$(sha256sum < "$CONDITIONS" | cut -c1-12)" "$(date -Is)" > $C/manifest.txt
  SLACKSCOPE_LOADGEN_SEED=$(( ws*100+49 )) SLACKSCOPE_AGENT_ENV= SLACKSCOPE_APP_ENV= SLACKSCOPE_ROUTE_ENV= timeout 3000 env PYTHONPATH=".:$SLACKSCOPE_SYSTEM" python3 harness/run_experiment.py --kubeconfig "$KUBECONFIG" --skip-deploy $KNOBS --calibrate-only --calibration-duration-s ${CALIB_S:-120} --include-request-records --no-slo-deadlines --output-dir $C > $C/run.log 2>&1
  [ -f $C/calibration/classifier-artifact.json ] || { say "calibrate ws$ws FAILED: $(tail -1 $C/run.log | cut -c1-200)"; return 1; }
  gate calibration $C && { say "calibrated ws$ws"; return 0; }; reject $C; done
  say "calibrate ws$ws: rejected twice on this deployment"; return 1; }
place(){ local ws=$1 C=$RESULTS/eval/ws$1/calibration/calibration; local PF=$(placement_file $1); [ -f "$PF" ] && return 0
  [ -f $C/classifier-artifact.json ] || { say "no calibration for ws$ws: run 'experiments/run_point.sh calibrate $ws' first"; return 1; }
  [ -z "${HARNESS_ARGS:-}" ] || { say "place: not with HARNESS_ARGS ($HARNESS_ARGS)"; return 1; }
  mkdir -p "$(dirname "$PF")"; say "place ws$ws from its calibration"; cd "$R"
  local PX=""; if [ "${PLACE_PLATFORM:-}" = cluster ]; then
    kubectl get pods -A -o json > "$(dirname "$PF")/cluster_pods.json" && kubectl get nodes -o json > "$(dirname "$PF")/cluster_nodes.json" \
      || { say "place: cannot read the cluster's pods and nodes"; return 1; }
    PX="--platform-pods $(dirname "$PF")/cluster_pods.json --cluster-nodes $(dirname "$PF")/cluster_nodes.json"; fi
  if nice -n 10 env PYTHONPATH=".:$SLACKSCOPE_SYSTEM" timeout 7200 python3 -m src.core.service_placement.learned_placement --calibration $C --workload-seed $ws $PX \
      ${PLACE_OBJECTIVE:+--objective $PLACE_OBJECTIVE} ${PLACE_LOAD:+--load $PLACE_LOAD} ${PLACE_K:+--burst-k $PLACE_K} --alpha $SLACKSCOPE_VIRTUAL_DEADLINE_MULT --out "$PF.tmp" > "$(dirname "$PF")/place.log" 2>&1; then
    mv "$PF.tmp" "$PF"; say "placed ws$ws: $(tail -1 "$(dirname "$PF")/place.log" | cut -c1-160)"; else say "place ws$ws FAILED: $(tail -1 "$(dirname "$PF")/place.log" | cut -c1-200)"; return 1; fi; }
if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  trap 'exit 1' INT TERM
  case "${1:-}" in profile) shift; profile "$@";; calibrate) shift; calibrate "$@";; place) shift; place "$@";; point) shift; point "$@";; deploy) shift; deploy "$@";; clean) clean;; *) usage; exit 2;; esac
fi
