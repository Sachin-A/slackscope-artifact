#!/bin/bash
set -euo pipefail

NAMESPACE="${NAMESPACE:-experiment-application}"
KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}"
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
SYSTEM_ROOT="${SLACKSCOPE_SYSTEM:-${REPO_ROOT}/slackscope}"
[ -d "${SYSTEM_ROOT}/src/core/node_agent" ] || { echo "fetch failed: ${SYSTEM_ROOT}/src/core/node_agent" >&2; exit 2; }
SYSTEM_ROOT="$(cd "${SYSTEM_ROOT}" && pwd)"
GENERATOR="${REPO_ROOT}/harness/generate_manifests.py"
MANIFEST="${REPO_ROOT}/harness/slackscope-eval.yaml"
LOADGEN_SCRIPT="${REPO_ROOT}/harness/loadgen.py"
APP_DIR="${REPO_ROOT}/app/service"
NODE_AGENT_DIR="${SYSTEM_ROOT}/src/core/node_agent"
ROUTE_DIR="${SYSTEM_ROOT}/src/core/route_service"
WASM_DIR="${SYSTEM_ROOT}/src/core/wasm_filters/ingress"
WASM_HTTP_DOCKERFILE="${WASM_DIR}/http-server.Dockerfile"
WORK_DIR="${SLACKSCOPE_WORK_DIR:?set SLACKSCOPE_WORK_DIR to a private directory}"
mkdir -p "$WORK_DIR" && chmod 700 "$WORK_DIR"
BUNDLE_JSON="${WORK_DIR}/slackscope-eval-bundle.json"
DEFAULT_TAG="${SLACKSCOPE_IMAGE_TAG:-20260420-193500}"

APP_HASH="$(cat "${APP_DIR}/Dockerfile" "${APP_DIR}/go.mod" "${APP_DIR}"/*.go | sha256sum | awk '{print substr($1,1,12)}')"
NODE_AGENT_HASH="$(cat "${NODE_AGENT_DIR}/Dockerfile" "${NODE_AGENT_DIR}/go.mod" "${NODE_AGENT_DIR}"/*.go "${ROUTE_DIR}/go.mod" "${ROUTE_DIR}"/router/*.go | sha256sum | awk '{print substr($1,1,12)}')"
ROUTE_HASH="$(cat "${ROUTE_DIR}/Dockerfile" "${ROUTE_DIR}/go.mod" "${ROUTE_DIR}"/*.go "${ROUTE_DIR}"/router/*.go | sha256sum | awk '{print substr($1,1,12)}')"
TRACE_DIR="${REPO_ROOT}/app/trace_collector"
TRACE_HASH="$(cat "${TRACE_DIR}/Dockerfile" "${TRACE_DIR}/go.mod" "${TRACE_DIR}/main.go" | sha256sum | awk '{print substr($1,1,12)}')"

export KUBECONFIG
export SLACKSCOPE_IMAGE_TAG="${DEFAULT_TAG}"
export SLACKSCOPE_WORK_MODE="${SLACKSCOPE_WORK_MODE:-cpu}"
export SLACKSCOPE_SEED="${SLACKSCOPE_SEED:-42}"
export SLACKSCOPE_TOTAL_RPS="${SLACKSCOPE_TOTAL_RPS:-40}"
export SLACKSCOPE_BURST_K="${SLACKSCOPE_BURST_K:-0.8}"
export SLACKSCOPE_PLACEMENT_ALGORITHM="${SLACKSCOPE_PLACEMENT_ALGORITHM:-cpu_envelope_pairgain}"
export SLACKSCOPE_DEPTH="${SLACKSCOPE_DEPTH:-}"
export SLACKSCOPE_WIDTH="${SLACKSCOPE_WIDTH:-}"
export SLACKSCOPE_FAMILY_MIX="${SLACKSCOPE_FAMILY_MIX:-}"
export SLACKSCOPE_SLACKABLE_SPAN_FRACTION="${SLACKSCOPE_SLACKABLE_SPAN_FRACTION:-}"
export SLACKSCOPE_SLACK_CONTRAST_RATIO="${SLACKSCOPE_SLACK_CONTRAST_RATIO:-}"
export SLACKSCOPE_DISAMBIGUATION_PROBABILITY="${SLACKSCOPE_DISAMBIGUATION_PROBABILITY:-}"
export SLACKSCOPE_ENTRY_AMBIGUITY="${SLACKSCOPE_ENTRY_AMBIGUITY:-}"
export SLACKSCOPE_INITIAL_AGENT_MODE="${SLACKSCOPE_INITIAL_AGENT_MODE:-fcfs_node}"
export SLACKSCOPE_INITIAL_ROUTE_MODE="${SLACKSCOPE_INITIAL_ROUTE_MODE:-least_requests}"
export SLACKSCOPE_AGENT_CONTROL_MODE="${SLACKSCOPE_AGENT_CONTROL_MODE:-cpu_window}"
export SLACKSCOPE_AGENT_MAX_CONCURRENCY="${SLACKSCOPE_AGENT_MAX_CONCURRENCY:-16}"
export SLACKSCOPE_AGENT_MIN_WINDOW="${SLACKSCOPE_AGENT_MIN_WINDOW:-1}"
export SLACKSCOPE_AGENT_INITIAL_WINDOW="${SLACKSCOPE_AGENT_INITIAL_WINDOW:-4}"
export SLACKSCOPE_AGENT_SERVICE_CONTROL_MODE="${SLACKSCOPE_AGENT_SERVICE_CONTROL_MODE:-none}"
export SLACKSCOPE_AGENT_SERVICE_CONTROL_TICK_MS="${SLACKSCOPE_AGENT_SERVICE_CONTROL_TICK_MS:-1000}"
export SLACKSCOPE_AGENT_LOCAL_CONTROL_MODE="${SLACKSCOPE_AGENT_LOCAL_CONTROL_MODE:-none}"
export SLACKSCOPE_AGENT_LOCAL_INITIAL_CAP="${SLACKSCOPE_AGENT_LOCAL_INITIAL_CAP:-${SLACKSCOPE_AGENT_MAX_CONCURRENCY}}"
export SLACKSCOPE_AGENT_LOCAL_INITIAL_CAP_FRACTION="${SLACKSCOPE_AGENT_LOCAL_INITIAL_CAP_FRACTION:-1.0}"
export SLACKSCOPE_AGENT_LOCAL_MIN_CAP="${SLACKSCOPE_AGENT_LOCAL_MIN_CAP:-1}"
export SLACKSCOPE_APP_CPU_LIMIT_MODE="${SLACKSCOPE_APP_CPU_LIMIT_MODE:-auto}"
export SLACKSCOPE_APP_IMAGE="${SLACKSCOPE_APP_IMAGE:-slackscope/app:v3-${APP_HASH}}"
export SLACKSCOPE_NODE_AGENT_IMAGE="${SLACKSCOPE_NODE_AGENT_IMAGE:-slackscope/node:v3-${NODE_AGENT_HASH}}"
export SLACKSCOPE_TRACE_IMAGE="${SLACKSCOPE_TRACE_IMAGE:-slackscope/trace:${TRACE_HASH}}"
export SLACKSCOPE_ROUTE_IMAGE="${SLACKSCOPE_ROUTE_IMAGE:-slackscope/route:v3-${ROUTE_HASH}}"

WASM_URL="http://slackscope-wasm-http.${NAMESPACE}.svc.cluster.local:19080/plugin.wasm"
WASM_PLUGIN_RENDERED="${WORK_DIR}/slackscope-ingress-filter-synthetic.yaml"
WASM_SERVER_RENDERED="${WORK_DIR}/slackscope-wasm-http-synthetic.yaml"
APP_IMAGE_ARCHIVE="${WORK_DIR}/slackscope-experiment-service-image.tar"
NODE_AGENT_IMAGE_ARCHIVE="${WORK_DIR}/slack-node-agent-image.tar"
ROUTE_IMAGE_ARCHIVE="${WORK_DIR}/slackscope-route-service-image.tar"
TRACE_IMAGE_ARCHIVE="${WORK_DIR}/slackscope-trace-collector-image.tar"
WASM_HTTP_ARCHIVE="${WORK_DIR}/slackscope-wasm-http-image.tar"
IMAGE_LOAD_TIMEOUT_S="${SLACKSCOPE_IMAGE_LOAD_TIMEOUT_S:-1800}"

need() { command -v "$1" >/dev/null 2>&1 || { echo "missing $1" >&2; exit 1; }; }
need kubectl

need python3
NODES_PY="${REPO_ROOT}/harness/nodes.py"
read -r -a WORKER_NODES <<< "$(python3 "$NODES_PY")"
(( ${#WORKER_NODES[@]} > 0 )) || { echo "no worker nodes" >&2; exit 1; }
LOADGEN_NODE="$(python3 "$NODES_PY" --loadgen-node)"
export SLACKSCOPE_WORKER_NODES="${WORKER_NODES[*]}" SLACKSCOPE_NODE_COUNT="${#WORKER_NODES[@]}"
echo "worker nodes (${#WORKER_NODES[@]}): ${WORKER_NODES[*]}; load generator: ${LOADGEN_NODE}"
ROUTE_NODES=("${LOADGEN_NODE}" "${WORKER_NODES[@]}")
IMAGE_LOADER_IMAGE="${SLACKSCOPE_IMAGE_LOADER_IMAGE:-ubuntu:22.04}"
WASM_HTTP_REPLICAS="${SLACKSCOPE_WASM_HTTP_REPLICAS:-3}"
(( WASM_HTTP_REPLICAS <= ${#WORKER_NODES[@]} )) || WASM_HTTP_REPLICAS=${#WORKER_NODES[@]}

if [[ -z "${SLACKSCOPE_NODE_ADDRESSES:-}" ]]; then
  node_addresses=()
  for node in "${WORKER_NODES[@]}"; do
    ip="$(kubectl get node "$node" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')"
    [[ -n "$ip" ]] || { echo "no InternalIP for node $node" >&2; exit 1; }
    node_addresses+=("${node}=${ip}")
  done
  export SLACKSCOPE_NODE_ADDRESSES="${node_addresses[*]}"
fi
echo "node addresses for the proxies: ${SLACKSCOPE_NODE_ADDRESSES}"
if [[ -z "${SLACKSCOPE_LOADGEN_ADDRESS:-}" ]]; then
  SLACKSCOPE_LOADGEN_ADDRESS="$(kubectl get node "${LOADGEN_NODE}" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}' 2>/dev/null || true)"
  export SLACKSCOPE_LOADGEN_ADDRESS
fi
need python3
need docker

wait_pods_gone_by_label() {
  local ns="$1"
  local selector="$2"
  local timeout_s="${3:-180}"
  local end=$(( $(date +%s) + timeout_s ))
  while :; do
    local pods
    pods="$(kubectl -n "$ns" get pods -l "$selector" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || true)"
    if [[ -z "$pods" ]]; then
      return 0
    fi
    if (( $(date +%s) > end )); then
      return 1
    fi
    sleep 2
  done
}

loader_pod_name() {
  local node="$1"
  echo "image-loader-${node}"
}

cleanup_image_loaders() {
  local node pod
  for node in "${ROUTE_NODES[@]}"; do
    pod="$(loader_pod_name "$node")"
    kubectl -n "$NAMESPACE" delete pod "$pod" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  done
}

ensure_image_loader_pod() {
  local node="$1"
  local pod
  pod="$(loader_pod_name "$node")"
  if kubectl -n "$NAMESPACE" get pod "$pod" >/dev/null 2>&1; then
    kubectl -n "$NAMESPACE" wait --for=condition=Ready "pod/${pod}" --timeout=180s >/dev/null
    return
  fi
  cat <<EOF | kubectl -n "$NAMESPACE" apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata:
  name: ${pod}
  labels:
    app: synthetic-image-loader
    experiment: slackscope-eval
spec:
  nodeName: ${node}
  restartPolicy: Never
  hostPID: true
  tolerations:
  - operator: Exists
  containers:
  - name: loader
    image: ${IMAGE_LOADER_IMAGE}
    command: ["sleep", "infinity"]
    securityContext:
      privileged: true
    volumeMounts:
    - name: host
      mountPath: /host
  volumes:
  - name: host
    hostPath:
      path: /
      type: Directory
EOF
  kubectl -n "$NAMESPACE" wait --for=condition=Ready "pod/${pod}" --timeout=180s >/dev/null
}

node_has_image() {
  local pod="$1"
  local image="$2"
  kubectl -n "$NAMESPACE" exec "$pod" -- bash -lc \
    "chroot /host /usr/bin/ctr -n k8s.io images ls | grep -F -- ${image@Q} >/dev/null"
}

load_image_archive() {
  local archive="$1"
  local image="$2"
  shift 2
  local node pod remote_name
  remote_name="$(basename "$archive")"
  for node in "$@"; do
    pod="$(loader_pod_name "$node")"
    ensure_image_loader_pod "$node"
    if node_has_image "$pod" "$image"; then
      echo "  -> ${node} already has ${image}, skipping import"
      continue
    fi
    echo "  -> importing on ${node}"
    timeout "${IMAGE_LOAD_TIMEOUT_S}" \
      kubectl -n "$NAMESPACE" exec -i "$pod" -- bash -lc "cat >/host/tmp/${remote_name}" \
      <"$archive" >/dev/null 2>&1
    timeout "${IMAGE_LOAD_TIMEOUT_S}" \
      kubectl -n "$NAMESPACE" exec "$pod" -- bash -lc \
      "chroot /host /usr/bin/ctr -n k8s.io images import /tmp/${remote_name} >/dev/null 2>&1 && \
       chroot /host /usr/bin/ctr -n k8s.io images ls | grep -F -- ${image@Q} >/dev/null && \
       rm -f /host/tmp/${remote_name}" >/dev/null 2>&1
  done
}

trap cleanup_image_loaders EXIT

echo "[1/15] building and loading experiment-service image for ${SLACKSCOPE_APP_IMAGE}"
docker build -t "${SLACKSCOPE_APP_IMAGE}" "${APP_DIR}"
docker save -o "${APP_IMAGE_ARCHIVE}" "${SLACKSCOPE_APP_IMAGE}"
load_image_archive "${APP_IMAGE_ARCHIVE}" "${SLACKSCOPE_APP_IMAGE}" "${WORKER_NODES[@]}"

echo "[2/15] building and loading node-agent image for ${SLACKSCOPE_NODE_AGENT_IMAGE}"
docker build -t "${SLACKSCOPE_NODE_AGENT_IMAGE}" -f "${NODE_AGENT_DIR}/Dockerfile" "${SYSTEM_ROOT}/src/core"
docker save -o "${NODE_AGENT_IMAGE_ARCHIVE}" "${SLACKSCOPE_NODE_AGENT_IMAGE}"
load_image_archive "${NODE_AGENT_IMAGE_ARCHIVE}" "${SLACKSCOPE_NODE_AGENT_IMAGE}" "${WORKER_NODES[@]}"

echo "[3/15] building and loading route-service image for ${SLACKSCOPE_ROUTE_IMAGE}"
docker build -t "${SLACKSCOPE_ROUTE_IMAGE}" "${ROUTE_DIR}"
docker save -o "${ROUTE_IMAGE_ARCHIVE}" "${SLACKSCOPE_ROUTE_IMAGE}"
load_image_archive "${ROUTE_IMAGE_ARCHIVE}" "${SLACKSCOPE_ROUTE_IMAGE}" "${ROUTE_NODES[@]}"

echo "[3b/15] building and loading trace-collector image for ${SLACKSCOPE_TRACE_IMAGE}"
docker build -t "${SLACKSCOPE_TRACE_IMAGE}" "${TRACE_DIR}"
docker save -o "${TRACE_IMAGE_ARCHIVE}" "${SLACKSCOPE_TRACE_IMAGE}"
load_image_archive "${TRACE_IMAGE_ARCHIVE}" "${SLACKSCOPE_TRACE_IMAGE}" "${ROUTE_NODES[@]}"

echo "[4/15] generating manifests"
echo "  sizing: fill ${SLACKSCOPE_PROVISION_FILL:-0.75}, copies ${SLACKSCOPE_MIN_REPLICAS:-1}-${SLACKSCOPE_MAX_REPLICAS:-8}, app request scale ${SLACKSCOPE_APP_REQUEST_SCALE:-1.0}"
GENERATOR_ARGS=(
  --output "$MANIFEST"
  --bundle-out "$BUNDLE_JSON"
  --seed "${SLACKSCOPE_SEED}"
  --total-rps "${SLACKSCOPE_TOTAL_RPS}"
  --burst-k "${SLACKSCOPE_BURST_K}"
  --placement-algorithm "${SLACKSCOPE_PLACEMENT_ALGORITHM}"
)
if [[ -n "${SLACKSCOPE_DEPTH}" ]]; then
  GENERATOR_ARGS+=(--depth "${SLACKSCOPE_DEPTH}")
fi
if [[ -n "${SLACKSCOPE_WIDTH}" ]]; then
  GENERATOR_ARGS+=(--width "${SLACKSCOPE_WIDTH}")
fi
if [[ -n "${SLACKSCOPE_FAMILY_MIX}" ]]; then
  GENERATOR_ARGS+=(--family-mix "${SLACKSCOPE_FAMILY_MIX}")
fi
if [[ -n "${SLACKSCOPE_SLACKABLE_SPAN_FRACTION}" ]]; then
  GENERATOR_ARGS+=(--slackable-span-fraction "${SLACKSCOPE_SLACKABLE_SPAN_FRACTION}")
fi
if [[ -n "${SLACKSCOPE_SLACK_CONTRAST_RATIO}" ]]; then
  GENERATOR_ARGS+=(--slack-contrast-ratio "${SLACKSCOPE_SLACK_CONTRAST_RATIO}")
fi
if [[ -n "${SLACKSCOPE_DISAMBIGUATION_PROBABILITY}" ]]; then
  GENERATOR_ARGS+=(--disambiguation-probability "${SLACKSCOPE_DISAMBIGUATION_PROBABILITY}")
fi
if [[ -n "${SLACKSCOPE_ENTRY_AMBIGUITY}" ]]; then
  GENERATOR_ARGS+=(--entry-ambiguity "${SLACKSCOPE_ENTRY_AMBIGUITY}")
fi
python3 "$GENERATOR" \
  "${GENERATOR_ARGS[@]}"

echo "[5/15] refreshing load generator configmap from repo state"
kubectl -n "$NAMESPACE" create configmap slackscope-loadgen \
  --from-file=loadgen.py="$LOADGEN_SCRIPT" \
  --dry-run=client -o yaml | kubectl apply -f -

echo "[6/15] building ingress wasm filter with containerized Go"
docker build -q -t slackscope-wasm-build -f - "${WASM_DIR}" >/dev/null <<'DOCKERFILE'
FROM golang:1.24
WORKDIR /src
COPY . .
RUN GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o /plugin.wasm .
DOCKERFILE
docker run --rm slackscope-wasm-build cat /plugin.wasm > "${WASM_DIR}/plugin.wasm"
WASM_SHA="$(sha256sum "${WASM_DIR}/plugin.wasm" | awk '{print $1}')"
WASM_HTTP_IMAGE="${SLACKSCOPE_WASM_HTTP_IMAGE:-slackscope/wasm-http:${DEFAULT_TAG}-${WASM_SHA:0:12}}"

echo "[7/15] building and loading wasm-http image for ${WASM_HTTP_IMAGE}"
docker build -f "${WASM_HTTP_DOCKERFILE}" -t "${WASM_HTTP_IMAGE}" "${WASM_DIR}"
docker save -o "${WASM_HTTP_ARCHIVE}" "${WASM_HTTP_IMAGE}"
load_image_archive "${WASM_HTTP_ARCHIVE}" "${WASM_HTTP_IMAGE}" "${WORKER_NODES[@]}"

echo "[8/15] rendering in-cluster wasm server deployment"
cat >"$WASM_SERVER_RENDERED" <<EOF
apiVersion: v1
kind: Service
metadata:
  name: slackscope-wasm-http
  namespace: ${NAMESPACE}
  labels:
    app: slackscope-wasm-http
    experiment: slackscope-eval
spec:
  selector:
    app: slackscope-wasm-http
    experiment: slackscope-eval
  ports:
  - name: http
    port: 19080
    targetPort: 19080
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: slackscope-wasm-http
  namespace: ${NAMESPACE}
  labels:
    app: slackscope-wasm-http
    experiment: slackscope-eval
spec:
  replicas: ${WASM_HTTP_REPLICAS}
  selector:
    matchLabels:
      app: slackscope-wasm-http
      experiment: slackscope-eval
  template:
    metadata:
      labels:
        app: slackscope-wasm-http
        experiment: slackscope-eval
    spec:
      imagePullSecrets:
      - name: docker-creds
      affinity:
        nodeAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            nodeSelectorTerms:
            - matchExpressions:
              - key: kubernetes.io/hostname
                operator: In
                values:
$(printf '                - %s\n' "${WORKER_NODES[@]}")
        podAntiAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
          - labelSelector:
              matchLabels:
                app: slackscope-wasm-http
                experiment: slackscope-eval
            topologyKey: kubernetes.io/hostname
      containers:
      - name: wasm-http
        image: ${WASM_HTTP_IMAGE}
        imagePullPolicy: IfNotPresent
        ports:
        - containerPort: 19080
        readinessProbe:
          httpGet:
            path: /plugin.wasm
            port: 19080
          initialDelaySeconds: 2
          periodSeconds: 5
        livenessProbe:
          httpGet:
            path: /plugin.wasm
            port: 19080
          initialDelaySeconds: 5
          periodSeconds: 10
        resources:
          requests:
            cpu: 25m
            memory: 32Mi
          limits:
            cpu: 200m
            memory: 128Mi
EOF

echo "[9/15] rendering destination-aware WasmPlugin"
python3 - "$WASM_URL" "$WASM_SHA" "$BUNDLE_JSON" "$NAMESPACE" >"$WASM_PLUGIN_RENDERED" <<'PY'
import json
import os
import sys

import yaml

wasm_url, wasm_sha, bundle_json, namespace = sys.argv[1:5]
bundle = json.load(open(bundle_json, "r", encoding="utf-8"))
service_plan = bundle["service_plan"]
service_node_map = {}
worker_nodes = sorted({str(replica["node"]) for replicas in service_plan.values() for replica in replicas})
for service_alias, replicas in sorted(service_plan.items()):
    nodes = {str(replica["node"]) for replica in replicas}
    if len(nodes) == 1 and replicas:
        service_node_map[service_alias] = str(replicas[0]["node"])
    for replica in replicas:
        service_node_map[str(replica["host"])] = str(replica["node"])

doc = {
    "apiVersion": "extensions.istio.io/v1alpha1",
    "kind": "WasmPlugin",
    "metadata": {
        "name": "slackscope-ingress-filter",
        "namespace": namespace,
    },
    "spec": {
        "targetRefs": [
            {
                "group": "gateway.networking.k8s.io",
                "kind": "Gateway",
                "name": f"slackscope-waypoint-{node_name}",
            }
            for node_name in worker_nodes
        ],
        "url": wasm_url,
        "sha256": wasm_sha,
        "imagePullPolicy": "Always",
        "pluginConfig": {
            "log_level": "info",
            "node_agent_namespace": namespace,
            "node_agent_service_prefix": "slack-node-agent-at" if os.environ.get("SLACKSCOPE_NODE_ADDRESSES", "").strip() else "slack-node-agent",
            "header_destination_node": "x-slackscope-destination-node",
            "header_destination_service": "x-slackscope-destination-service",
            "service_node_map": service_node_map,
            "fast_path_poll_ms": int(os.environ.get("SLACKSCOPE_FAST_PATH_POLL_MS", "5")),
            "fast_path_batch": os.environ.get("SLACKSCOPE_FAST_PATH_BATCH", "0") == "1",
            "fast_path_answer_views": os.environ.get("SLACKSCOPE_FAST_PATH_ANSWER_VIEWS", "0") == "1",
        },
    },
}
print(yaml.safe_dump(doc, sort_keys=False))
PY

echo "[10/15] deleting stale live resources"
kubectl -n "$NAMESPACE" delete deploy,ds,svc,configmap -l experiment=slackscope-eval --ignore-not-found >/dev/null 2>&1 || true
kubectl -n "$NAMESPACE" delete endpointslice -l endpointslice.kubernetes.io/managed-by=slackscope-deploy --ignore-not-found >/dev/null 2>&1 || true
kubectl -n "$NAMESPACE" delete wasmplugin/slackscope-ingress-filter --ignore-not-found >/dev/null 2>&1 || true
kubectl -n "$NAMESPACE" delete gateway/slackscope-waypoint gateway/slackscope-waypoint-plain --ignore-not-found >/dev/null 2>&1 || true
for node in "${WORKER_NODES[@]}"; do
  kubectl -n "$NAMESPACE" delete "gateway/slackscope-waypoint-${node}" --ignore-not-found >/dev/null 2>&1 || true
done
for name in route-service trace-collector slackscope-wasm-http; do
  kubectl -n "$NAMESPACE" wait --for=delete "deploy/$name" --timeout=180s >/dev/null 2>&1 || true
  kubectl -n "$NAMESPACE" wait --for=delete "ds/$name" --timeout=180s >/dev/null 2>&1 || true
done
for node in "${WORKER_NODES[@]}"; do
  kubectl -n "$NAMESPACE" wait --for=delete "deploy/slack-node-agent-${node}" --timeout=180s >/dev/null 2>&1 || true
  kubectl -n "$NAMESPACE" wait --for=delete "deploy/slackscope-waypoint-${node}" --timeout=180s >/dev/null 2>&1 || true
done
kubectl -n "$NAMESPACE" wait --for=delete deploy/slackscope-waypoint --timeout=180s >/dev/null 2>&1 || true

echo "[11/15] applying live manifests and wasm server"
kubectl apply --server-side -f "$MANIFEST"
kubectl apply --server-side -f "$WASM_SERVER_RENDERED"

shape_waypoint() {
  local deploy="$1" body
  [[ -z "${SLACKSCOPE_WAYPOINT_CONCURRENCY:-}${SLACKSCOPE_WAYPOINT_CPU:-}" ]] && return 0
  body="$(WC="${SLACKSCOPE_WAYPOINT_CONCURRENCY:-}" WCPU="${SLACKSCOPE_WAYPOINT_CPU:-}" python3 -c '
import json, os
t = {}
if os.environ["WC"]:
    t["metadata"] = {"annotations": {"proxy.istio.io/config": json.dumps({"concurrency": int(os.environ["WC"])})}}
if os.environ["WCPU"]:
    t["spec"] = {"containers": [{"name": "istio-proxy", "resources": {"requests": {"cpu": os.environ["WCPU"]}}}]}
print(json.dumps({"spec": {"template": t}}))')"
  kubectl -n "$NAMESPACE" patch "deploy/${deploy}" --type=strategic -p "$body" >/dev/null
  echo "  ${deploy}: concurrency ${SLACKSCOPE_WAYPOINT_CONCURRENCY:-default}, cpu request ${SLACKSCOPE_WAYPOINT_CPU:-default}"
}

echo "[12/15] ensuring ambient waypoint shape"
kubectl label ns "$NAMESPACE" istio.io/dataplane-mode=ambient --overwrite >/dev/null
kubectl label ns "$NAMESPACE" istio.io/use-waypoint- --overwrite >/dev/null 2>&1 || true
for node in "${WORKER_NODES[@]}"; do
  gateway_name="slackscope-waypoint-${node}"
  cat <<EOF | kubectl apply --server-side -f - >/dev/null
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata:
  name: ${gateway_name}
  namespace: ${NAMESPACE}
  labels:
    istio.io/waypoint-for: service
spec:
  gatewayClassName: istio-waypoint
  listeners:
  - name: mesh
    port: 15008
    protocol: HBONE
EOF
  kubectl -n "$NAMESPACE" wait --for=condition=programmed "gateway/${gateway_name}" --timeout=300s >/dev/null
  for _ in $(seq 1 120); do
    if kubectl -n "$NAMESPACE" get "deploy/${gateway_name}" >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done
  kubectl -n "$NAMESPACE" get "deploy/${gateway_name}" >/dev/null
  kubectl -n "$NAMESPACE" patch "deploy/${gateway_name}" --type=strategic -p "{
    \"spec\": {
      \"replicas\": 1,
      \"strategy\": {
        \"type\": \"RollingUpdate\",
        \"rollingUpdate\": {
          \"maxSurge\": \"0%\",
          \"maxUnavailable\": \"100%\"
        }
      },
      \"template\": {
        \"metadata\": {
          \"labels\": {
            \"app\": \"waypoint-proxy\"
          }
        },
        \"spec\": {
          \"affinity\": {
            \"nodeAffinity\": {
              \"requiredDuringSchedulingIgnoredDuringExecution\": {
                \"nodeSelectorTerms\": [{
                  \"matchExpressions\": [{
                    \"key\": \"kubernetes.io/hostname\",
                    \"operator\": \"In\",
                    \"values\": [\"${node}\"]
                  }]
                }]
              }
            }
          },
          \"containers\": [{
            \"name\": \"istio-proxy\",
            \"startupProbe\": {
              \"failureThreshold\": 180,
              \"httpGet\": {
                \"path\": \"/healthz/ready\",
                \"port\": 15021,
                \"scheme\": \"HTTP\"
              },
              \"initialDelaySeconds\": 1,
              \"periodSeconds\": 1,
              \"successThreshold\": 1,
              \"timeoutSeconds\": 1
            }
          }]
        }
      }
    }
  }" >/dev/null
  shape_waypoint "${gateway_name}"
done

if [[ "${SLACKSCOPE_PLAIN_MESH:-0}" == "1" ]]; then
  kubectl apply --server-side -f - >/dev/null <<EOF
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata:
  name: slackscope-waypoint-plain
  namespace: ${NAMESPACE}
  labels:
    istio.io/waypoint-for: service
spec:
  gatewayClassName: istio-waypoint
  listeners:
  - name: mesh
    port: 15008
    protocol: HBONE
EOF
  kubectl -n "$NAMESPACE" wait --for=condition=programmed gateway/slackscope-waypoint-plain --timeout=300s >/dev/null
  for _ in $(seq 1 120); do kubectl -n "$NAMESPACE" get deploy/slackscope-waypoint-plain >/dev/null 2>&1 && break; sleep 1; done
  NODES_JSON="$(printf '"%s",' "${WORKER_NODES[@]}")"
  kubectl -n "$NAMESPACE" patch deploy/slackscope-waypoint-plain --type=strategic -p "{\"spec\":{\"replicas\":${#WORKER_NODES[@]},\"strategy\":{\"type\":\"RollingUpdate\",\"rollingUpdate\":{\"maxSurge\":\"0%\",\"maxUnavailable\":\"100%\"}},\"template\":{\"spec\":{\"affinity\":{\"nodeAffinity\":{\"requiredDuringSchedulingIgnoredDuringExecution\":{\"nodeSelectorTerms\":[{\"matchExpressions\":[{\"key\":\"kubernetes.io/hostname\",\"operator\":\"In\",\"values\":[${NODES_JSON%,}]}]}]}},\"podAntiAffinity\":{\"requiredDuringSchedulingIgnoredDuringExecution\":[{\"topologyKey\":\"kubernetes.io/hostname\",\"labelSelector\":{\"matchLabels\":{\"gateway.networking.k8s.io/gateway-name\":\"slackscope-waypoint-plain\"}}}]}}}}}}" >/dev/null
  shape_waypoint slackscope-waypoint-plain
  kubectl -n "$NAMESPACE" rollout status deploy/slackscope-waypoint-plain --timeout=600s
fi

echo "[13/15] collecting rollout targets"
APP_DEPLOYS="$(python3 - "$BUNDLE_JSON" <<'PY'
import json
import sys
bundle = json.load(open(sys.argv[1], 'r', encoding='utf-8'))
names = sorted({str(replica["host"]) for replicas in bundle["service_plan"].values() for replica in replicas})
print(" ".join(names))
PY
)"

echo "[14/15] waiting for core rollouts before Wasm attach"
kubectl -n "$NAMESPACE" rollout status deploy/slackscope-wasm-http --timeout=600s
kubectl -n "$NAMESPACE" rollout status deploy/trace-collector --timeout=600s
kubectl -n "$NAMESPACE" rollout status ds/route-service --timeout=600s
for node in "${WORKER_NODES[@]}"; do
  kubectl -n "$NAMESPACE" rollout status "deploy/slack-node-agent-${node}" --timeout=600s
  if ! kubectl -n "$NAMESPACE" rollout status "deploy/slackscope-waypoint-${node}" --timeout=900s; then
    kubectl -n "$NAMESPACE" get "deploy/slackscope-waypoint-${node}" -o wide || true
    kubectl -n "$NAMESPACE" get pods -l "gateway.networking.k8s.io/gateway-name=slackscope-waypoint-${node}" -o wide || true
    exit 1
  fi
done
for name in $APP_DEPLOYS; do
  kubectl -n "$NAMESPACE" rollout status "deploy/${name}" --timeout=600s
done

echo "[15/15] applying ingress WasmPlugin after wasm-http is ready"
kubectl -n "$NAMESPACE" apply --server-side -f "$WASM_PLUGIN_RENDERED"
kubectl -n "$NAMESPACE" delete pod --field-selector=status.phase=Failed --wait=false >/dev/null 2>&1 || true
cleanup_image_loaders

echo "[summary] placement: ${SLACKSCOPE_PLACEMENT_ALGORITHM}"
echo "[summary] total_rps: ${SLACKSCOPE_TOTAL_RPS}"
echo "[summary] burst_k: ${SLACKSCOPE_BURST_K}"
echo "[summary] depth: ${SLACKSCOPE_DEPTH:-default}"
echo "[summary] width: ${SLACKSCOPE_WIDTH:-default}"
echo "[summary] family_mix: ${SLACKSCOPE_FAMILY_MIX:-default}"
echo "[summary] slackable_span_fraction: ${SLACKSCOPE_SLACKABLE_SPAN_FRACTION:-default}"
echo "[summary] slack_contrast_ratio: ${SLACKSCOPE_SLACK_CONTRAST_RATIO:-default}"
echo "[summary] disambiguation_probability: ${SLACKSCOPE_DISAMBIGUATION_PROBABILITY:-default}"
echo "[summary] entry_ambiguity: ${SLACKSCOPE_ENTRY_AMBIGUITY:-default}"
echo "[summary] wasm url: ${WASM_URL}"
echo "[summary] wasm sha: ${WASM_SHA}"
kubectl -n "$NAMESPACE" get pods -o wide
kubectl -n "$NAMESPACE" get svc -o wide
