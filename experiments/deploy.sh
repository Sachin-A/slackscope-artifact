#!/bin/bash
set -euo pipefail
R=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
PLACEMENT=${1:?placement: k8s_default|learned}
cd "$R"
SYS=${SLACKSCOPE_SYSTEM:-$R/slackscope}; [ -d "$SYS/src/core" ] || { echo "fetch failed: $SYS/src/core" >&2; exit 2; }
export SLACKSCOPE_SYSTEM=$(cd "$SYS" && pwd)
WORKLOADS=${WORKLOADS:-$R/workloads/default.json}
WENV=$(python3 -B "$R/harness/workloads.py" env "$WORKLOADS" "${WS:?workload seed}") || exit 2
eval "$WENV"
if [ "$PLACEMENT" = learned ]; then
  [ -f "${SLACKSCOPE_PLACEMENT_FILE:-}" ] || { echo "placement learned: set SLACKSCOPE_PLACEMENT_FILE to the file 'run_point.sh place' wrote" >&2; exit 2; }
  export SLACKSCOPE_PLACEMENT_FILE=$(cd "$(dirname "$SLACKSCOPE_PLACEMENT_FILE")" && pwd)/$(basename "$SLACKSCOPE_PLACEMENT_FILE")
else
  unset SLACKSCOPE_PLACEMENT_FILE
fi
export KUBECONFIG=${KUBECONFIG:-$HOME/.kube/config}
SLACKSCOPE_WORKER_NODES=$(python3 harness/nodes.py) || exit 2
export SLACKSCOPE_WORKER_NODES; N=$(wc -w <<< "$SLACKSCOPE_WORKER_NODES")
scaled(){ python3 -c "import sys; print(round(float(sys.argv[1]) * int(sys.argv[2]) / 10, 4))" "$1" "$N"; }
RATE=$WORKLOAD_BASE_RPS; [ "$N" = 10 ] || RATE=$(scaled "$WORKLOAD_BASE_RPS")
export SLACKSCOPE_TOTAL_RPS=$RATE
export SLACKSCOPE_PLACEMENT_ALGORITHM=$PLACEMENT
export SLACKSCOPE_PROVISION_FILL=${SLACKSCOPE_PROVISION_FILL:-0.75} SLACKSCOPE_MIN_REPLICAS=${SLACKSCOPE_MIN_REPLICAS:-2} SLACKSCOPE_MAX_REPLICAS=${SLACKSCOPE_MAX_REPLICAS:-8}
SINGLE=0.2; [ "$N" = 10 ] || SINGLE=$(scaled 0.2)
export SLACKSCOPE_SINGLE_COPY_BELOW=${SLACKSCOPE_SINGLE_COPY_BELOW:-$SINGLE}
export SLACKSCOPE_AGENT_MAX_CONCURRENCY=64 SLACKSCOPE_AGENT_INITIAL_WINDOW=8 SLACKSCOPE_AGENT_MIN_WINDOW=1
export SLACKSCOPE_AGENT_CONTROL_MODE=cpu_window SLACKSCOPE_AGENT_SERVICE_CONTROL_MODE=none SLACKSCOPE_AGENT_LOCAL_CONTROL_MODE=none
export SLACKSCOPE_INITIAL_AGENT_MODE=fcfs_svc SLACKSCOPE_INITIAL_ROUTE_MODE=local_least_requests
export SLACKSCOPE_WORK_DIR=${SLACKSCOPE_WORK_DIR:-$R/work}
export SLACKSCOPE_APP_REQUEST_SCALE=${APP_REQUEST_SCALE:-0.6} SLACKSCOPE_AGENT_CPU_REQUEST=${AGENT_CPU:-300m} SLACKSCOPE_ROUTE_CPU_REQUEST=${ROUTE_CPU:-200m}
nice -n 10 bash harness/deploy_workload.sh
