#!/bin/bash
set -euo pipefail
SETUP_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
. "$SETUP_DIR/lib.sh"
export KUBECONFIG=${KUBECONFIG:-/etc/kubernetes/admin.conf}
DL=${DOWNLOAD_DIR:-/opt/slackscope-setup}
WAIT_NODES=${WAIT_NODES:-$((1 + WORKER_COUNT))}
run mkdir -p "$DL"

fetch() {
  local url=$1 out=$2
  [ -s "$out" ] && return 0
  run curl -fsSL --retry 5 --retry-delay 5 -o "$out.part" "$url"
  run mv "$out.part" "$out"
}
k() { run kubectl "$@"; }
installed() { kubectl "$@" >/dev/null 2>&1; }

log "Calico $CALICO_VERSION"
have=$(kubectl -n kube-system get ds calico-node -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null || true)
if [ "${have##*:}" != "$CALICO_VERSION" ]; then
  fetch "https://raw.githubusercontent.com/projectcalico/calico/$CALICO_VERSION/manifests/calico.yaml" "$DL/calico-$CALICO_VERSION.yaml"
  if [ "$DRY_RUN" = 1 ] && [ ! -s "$DL/calico-$CALICO_VERSION.yaml" ]; then
    echo "+ render $DL/calico-rendered.yaml from it: images from $CALICO_REGISTRY/calico, CALICO_IPV4POOL_CIDR=$POD_CIDR," \
         "CALICO_IPV4POOL_IPIP=$CALICO_IPIP, IP_AUTODETECTION_METHOD=$CALICO_AUTODETECT, FELIX_XDPENABLED=false"
  else
    CALICO_REGISTRY=$CALICO_REGISTRY POD_CIDR=$POD_CIDR CALICO_IPIP=$CALICO_IPIP CALICO_AUTODETECT=$CALICO_AUTODETECT \
    python3 - "$DL/calico-$CALICO_VERSION.yaml" > "$DL/calico-rendered.yaml" <<'PY'
import os, sys, yaml
text = open(sys.argv[1]).read().replace("docker.io/calico/", os.environ["CALICO_REGISTRY"] + "/calico/")
docs = [d for d in yaml.safe_load_all(text) if d]
want = {"CALICO_IPV4POOL_CIDR": os.environ["POD_CIDR"], "CALICO_IPV4POOL_IPIP": os.environ["CALICO_IPIP"],
        "CALICO_IPV4POOL_VXLAN": "Never", "IP_AUTODETECTION_METHOD": os.environ["CALICO_AUTODETECT"], "FELIX_XDPENABLED": "false"}
found = False
for d in docs:
    if d.get("kind") == "DaemonSet" and d["metadata"]["name"] == "calico-node":
        for c in d["spec"]["template"]["spec"]["containers"]:
            if c["name"] != "calico-node":
                continue
            env = [e for e in c.get("env", []) if e["name"] not in want]
            env += [{"name": k, "value": v} for k, v in want.items()]
            c["env"] = env
            found = True
if not found:
    sys.exit("calico-node container not found in the manifest")
sys.stdout.write(yaml.safe_dump_all(docs, sort_keys=False))
PY
  fi
  k apply --server-side --force-conflicts -f "$DL/calico-rendered.yaml"
else
  log "  installed"
fi
k -n kube-system rollout status ds/calico-node --timeout=900s
k -n kube-system rollout status deploy/calico-kube-controllers --timeout=600s

log "Gateway API CRDs $GATEWAY_API_VERSION (standard channel)"
have=$(kubectl get crd gateways.gateway.networking.k8s.io -o jsonpath='{.metadata.annotations.gateway\.networking\.k8s\.io/bundle-version}' 2>/dev/null || true)
if [ "$have" != "$GATEWAY_API_VERSION" ]; then
  fetch "https://github.com/kubernetes-sigs/gateway-api/releases/download/$GATEWAY_API_VERSION/standard-install.yaml" "$DL/gateway-api-$GATEWAY_API_VERSION.yaml"
  k apply --server-side --force-conflicts -f "$DL/gateway-api-$GATEWAY_API_VERSION.yaml"
  k wait --for=condition=Established crd/gateways.gateway.networking.k8s.io crd/gatewayclasses.gateway.networking.k8s.io --timeout=120s
else
  log "  installed"
fi

log "Istio $ISTIO_VERSION, profile $ISTIO_PROFILE"
ISTIOCTL=$DL/istio-$ISTIO_VERSION/bin/istioctl
if [ ! -x "$ISTIOCTL" ]; then
  tgz=istioctl-$ISTIO_VERSION-linux-amd64.tar.gz
  fetch "https://github.com/istio/istio/releases/download/$ISTIO_VERSION/$tgz" "$DL/$tgz"
  fetch "https://github.com/istio/istio/releases/download/$ISTIO_VERSION/$tgz.sha256" "$DL/$tgz.sha256"
  if [ "$DRY_RUN" != 1 ]; then
    [ "$(awk '{print $1}' "$DL/$tgz.sha256")" = "$(sha256sum "$DL/$tgz" | awk '{print $1}')" ] || die "istioctl checksum mismatch"
  fi
  run mkdir -p "$DL/istio-$ISTIO_VERSION/bin"
  run tar -xzf "$DL/$tgz" -C "$DL/istio-$ISTIO_VERSION/bin"
fi
run ln -sf "$ISTIOCTL" /usr/local/bin/istioctl
have=$(kubectl -n istio-system get deploy istiod -o jsonpath='{.metadata.labels.operator\.istio\.io/version}' 2>/dev/null || true)
if [ "$have" = "$ISTIO_VERSION" ] && installed -n istio-system get ds ztunnel && installed -n istio-system get ds istio-cni-node; then
  log "  installed"
else
  run "$ISTIOCTL" install -y --set "profile=$ISTIO_PROFILE" --set "values.global.hub=$ISTIO_HUB" --set "values.global.tag=$ISTIO_VERSION"
fi
k -n istio-system rollout status deploy/istiod --timeout=600s
k -n istio-system rollout status ds/istio-cni-node --timeout=900s
k -n istio-system rollout status ds/ztunnel --timeout=900s
if [ "$DRY_RUN" != 1 ]; then
  for _ in $(seq 1 60); do installed get gatewayclass istio-waypoint && break; sleep 5; done
  installed get gatewayclass istio-waypoint || die "GatewayClass istio-waypoint did not appear (Gateway API CRDs installed after istiod? restart istiod)"
fi

if [ "$INSTALL_METRICS_SERVER" = 1 ]; then
  log "metrics-server $METRICS_SERVER_VERSION"
  have=$(kubectl -n kube-system get deploy metrics-server -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null || true)
  if [ "${have##*:}" != "$METRICS_SERVER_VERSION" ]; then
    fetch "https://github.com/kubernetes-sigs/metrics-server/releases/download/$METRICS_SERVER_VERSION/components.yaml" "$DL/metrics-server-$METRICS_SERVER_VERSION.yaml"
    if [ "$DRY_RUN" = 1 ] && [ ! -s "$DL/metrics-server-$METRICS_SERVER_VERSION.yaml" ]; then
      echo "+ render $DL/metrics-server-rendered.yaml with --kubelet-insecure-tls added"
    else
      python3 - "$DL/metrics-server-$METRICS_SERVER_VERSION.yaml" > "$DL/metrics-server-rendered.yaml" <<'PY'
import sys, yaml
docs = [d for d in yaml.safe_load_all(open(sys.argv[1])) if d]
for d in docs:
    if d.get("kind") == "Deployment" and d["metadata"]["name"] == "metrics-server":
        c = d["spec"]["template"]["spec"]["containers"][0]
        if "--kubelet-insecure-tls" not in c["args"]:
            c["args"].append("--kubelet-insecure-tls")
sys.stdout.write(yaml.safe_dump_all(docs, sort_keys=False))
PY
    fi
    k apply --server-side --force-conflicts -f "$DL/metrics-server-rendered.yaml"
  else
    log "  installed"
  fi
fi

log "namespace $EXPERIMENT_NAMESPACE and pull secret docker-creds"
if ! installed get ns "$EXPERIMENT_NAMESPACE"; then k create namespace "$EXPERIMENT_NAMESPACE"; fi
k label ns "$EXPERIMENT_NAMESPACE" istio.io/dataplane-mode=ambient --overwrite
for ns in "$EXPERIMENT_NAMESPACE" istio-system; do
  if [ -n "${DOCKERHUB_USER:-}" ] && [ -n "${DOCKERHUB_TOKEN:-}" ]; then
    if [ "$DRY_RUN" = 1 ]; then
      echo "+ kubectl -n $ns apply secret docker-creds (docker-registry, user $DOCKERHUB_USER)"
    else
      kubectl -n "$ns" create secret docker-registry docker-creds --docker-server=https://index.docker.io/v1/ \
        --docker-username="$DOCKERHUB_USER" --docker-password="$DOCKERHUB_TOKEN" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
    fi
  elif ! installed -n "$ns" get secret docker-creds; then
    k -n "$ns" create secret generic docker-creds --type=kubernetes.io/dockerconfigjson --from-literal=.dockerconfigjson='{"auths":{}}'
  fi
done

if [ "$WAIT_NODES" -gt 0 ] && [ "$DRY_RUN" != 1 ]; then
  log "waiting for $WAIT_NODES Ready nodes"
  for _ in $(seq 1 120); do
    ready=$(kubectl get nodes --no-headers 2>/dev/null | awk '$2 == "Ready"' | wc -l)
    [ "$ready" -ge "$WAIT_NODES" ] && break
    sleep 15
  done
  kubectl get nodes -o wide >&2
  [ "$ready" -ge "$WAIT_NODES" ] || die "only $ready of $WAIT_NODES nodes are Ready"
fi
log "add-ons installed"
