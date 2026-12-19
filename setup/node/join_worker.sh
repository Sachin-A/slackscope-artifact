#!/bin/bash
set -euo pipefail
SETUP_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
. "$SETUP_DIR/lib.sh"
NAME=${1:?usage: join_worker.sh NAME CONTROL_PLANE_IP:6443 TOKEN [CA_CERT_HASH]}
ENDPOINT=${2:?endpoint}
TOKEN=${3:?token}
HASH=${4:-}
require_root

if [ -f /etc/kubernetes/kubelet.conf ]; then
  log "[$NAME] already joined (/etc/kubernetes/kubelet.conf exists); 'kubeadm reset -f' first to join again"
  exit 0
fi
if [ -n "$HASH" ]; then ca=(--discovery-token-ca-cert-hash "$HASH"); else ca=(--discovery-token-unsafe-skip-ca-verification); fi
for i in $(seq 1 60); do
  if run kubeadm join "$ENDPOINT" --token "$TOKEN" "${ca[@]}" --node-name "$NAME" \
       --cri-socket unix:///var/run/containerd/containerd.sock; then
    log "[$NAME] joined"; exit 0
  fi
  log "[$NAME] join failed (try $i), retrying in 30 s"
  run kubeadm reset -f >/dev/null 2>&1 || true
  sleep 30
done
die "[$NAME] could not join $ENDPOINT"
