#!/bin/bash
R=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
WORKLOADS=${WORKLOADS:-$R/workloads/default.json}
export WORKLOADS; DEF=$(python3 -B "$R/harness/workloads.py" seeds "$WORKLOADS") || exit 2
WS=${*:-$DEF}
export RESULTS=${RESULTS:-$R/results} DURATION=${DURATION:-60} PROFILE_S=${PROFILE_S:-600} REPS=${REPS:-"11 12 13"} RUN_NAME=final
export WS_DEFAULT="$WS" WS_SWEEP="$WS" WS_BURST="$WS" WS_QUEUE="$WS" WS_STRUCT="$WS" WS_CASE=${WS_CASE:-${WS%% *}}
exec bash "$R/experiments/run_mini.sh" ${STAGES:-A B C D}
