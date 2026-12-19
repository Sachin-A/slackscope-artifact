#!/bin/bash
set -euo pipefail
SETUP_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
. "$SETUP_DIR/lib.sh"
IP=${1:?usage: init_control_plane.sh INTERNAL_IP [EXTRA_SAN...]}
shift
require_root
NAME=$CONTROL_PLANE_NAME
export KUBECONFIG=/etc/kubernetes/admin.conf

api_ready() { kubectl get --raw /readyz >/dev/null 2>&1; }
if [ -f /etc/kubernetes/admin.conf ] && [ "$DRY_RUN" != 1 ]; then
  for _ in $(seq 1 36); do api_ready && break; sleep 5; done
  api_ready || die "[$NAME] kubeadm ran before but the API server is not ready: run 'sudo kubeadm reset -f' on $NAME, then run this again"
  log "[$NAME] control plane already initialised"
else
  sans="  - \"$IP\"
  - \"$NAME\""
  for s in "$@"; do sans="$sans
  - \"$s\""; done
  token_block=""
  if [ -n "${BOOTSTRAP_TOKEN:-}" ]; then
    token_block="bootstrapTokens:
- token: \"$BOOTSTRAP_TOKEN\"
  ttl: \"24h0m0s\"
  usages: [signing, authentication]
  groups: [\"system:bootstrappers:kubeadm:default-node-token\"]"
  fi
  write_file /etc/kubernetes/slackscope-kubeadm.yaml 0600 >/dev/null <<EOF
apiVersion: kubeadm.k8s.io/v1beta3
kind: InitConfiguration
$token_block
localAPIEndpoint:
  advertiseAddress: "$IP"
  bindPort: 6443
nodeRegistration:
  name: "$NAME"
  criSocket: unix:///var/run/containerd/containerd.sock
  kubeletExtraArgs:
    node-ip: "$IP"
---
apiVersion: kubeadm.k8s.io/v1beta3
kind: ClusterConfiguration
kubernetesVersion: "v$K8S_VERSION"
clusterName: kubernetes
imageRepository: registry.k8s.io
networking:
  dnsDomain: cluster.local
  podSubnet: "$POD_CIDR"
  serviceSubnet: "$SERVICE_CIDR"
apiServer:
  certSANs:
$sans
---
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
cgroupDriver: systemd
EOF
  run kubeadm config images pull --kubernetes-version "v$K8S_VERSION" --cri-socket unix:///var/run/containerd/containerd.sock
  log "[$NAME] kubeadm init"
  run kubeadm init --config /etc/kubernetes/slackscope-kubeadm.yaml
fi

if [ "$DRY_RUN" != 1 ]; then
  for _ in $(seq 1 60); do kubectl get --raw /readyz >/dev/null 2>&1 && break; sleep 5; done
  kubectl get --raw /readyz >/dev/null || die "API server not ready"
fi
if [ "$DRY_RUN" = 1 ] || kubectl get node "$NAME" -o jsonpath='{.spec.taints[*].key}' 2>/dev/null | grep -q 'node-role.kubernetes.io/control-plane'; then
  run kubectl taint nodes "$NAME" node-role.kubernetes.io/control-plane:NoSchedule-
fi

if [ -z "${BOOTSTRAP_TOKEN:-}" ]; then
  if [ "$DRY_RUN" = 1 ]; then
    echo "kubeadm join $IP:6443 --token DRYRUN.0000000000000000 --discovery-token-ca-cert-hash sha256:DRYRUN"
  else
    kubeadm token create --ttl 2h --print-join-command
  fi
fi
