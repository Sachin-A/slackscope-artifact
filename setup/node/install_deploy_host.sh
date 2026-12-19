#!/bin/bash
set -euo pipefail
SETUP_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
. "$SETUP_DIR/lib.sh"
U=${1:?usage: install_deploy_host.sh USER [REPO_DIR]}
REPO=${2:-}
require_root
OS_CODENAME=$(. /etc/os-release; echo "${VERSION_CODENAME:-jammy}")
HOME_U=$(getent passwd "$U" | cut -d: -f6)
[ -n "$HOME_U" ] || die "no user $U"

log "deploy host packages"
need=()
for p in git rsync jq python3-pip python3-venv python3-dev build-essential ca-certificates curl gpg; do
  dpkg -s "$p" >/dev/null 2>&1 || need+=("$p")
done
if [ ${#need[@]} -gt 0 ]; then apt_get update -q; apt_get install -q "${need[@]}"; fi

log "Docker $DOCKER_VERSION with the classic image store"
if [ ! -f /etc/apt/keyrings/docker.gpg ]; then
  run install -m 0755 -d /etc/apt/keyrings
  run bash -c 'curl -fsSL https://download.docker.com/linux/ubuntu/gpg | gpg --dearmor -o /etc/apt/keyrings/docker.gpg'
fi
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu $OS_CODENAME stable" |
  write_file /etc/apt/sources.list.d/docker.list 0644 >/dev/null
python3 - <<'PY' | write_file /etc/docker/daemon.json 0644 >/dev/null
import json, os
p = "/etc/docker/daemon.json"
d = json.load(open(p)) if os.path.exists(p) and os.path.getsize(p) else {}
d.setdefault("features", {})["containerd-snapshotter"] = False
print(json.dumps(d, indent=2))
PY
have=$(dpkg-query -W -f='${Version}' docker-ce 2>/dev/null || true)
if [ -z "$have" ]; then
  apt_get update -q
  ver=$(apt-cache madison docker-ce 2>/dev/null | awk -v v="$DOCKER_VERSION" '$3 ~ ":"v"-" {print $3; exit}')
  [ -n "$ver" ] || log "  docker-ce $DOCKER_VERSION not in the repository; installing the newest"
  apt_get install -q "docker-ce${ver:+=$ver}" "docker-ce-cli${ver:+=$ver}" docker-buildx-plugin
  run apt-mark hold docker-ce docker-ce-cli
else
  log "  docker-ce $have installed"
fi
run systemctl enable --now docker >/dev/null 2>&1 || true
if ! id -nG "$U" | tr ' ' '\n' | grep -qx docker; then run usermod -aG docker "$U"; fi

if [ -f /etc/kubernetes/admin.conf ]; then
  log "kubeconfig for $U"
  if [ -f "$HOME_U/.kube/config" ] && ! cmp -s /etc/kubernetes/admin.conf "$HOME_U/.kube/config"; then
    run cp "$HOME_U/.kube/config" "$HOME_U/.kube/config.bak.$(date +%s)"
  fi
  run install -d -m 0700 -o "$U" -g "$(id -gn "$U")" "$HOME_U/.kube"
  run install -m 0600 -o "$U" -g "$(id -gn "$U")" /etc/kubernetes/admin.conf "$HOME_U/.kube/config"
fi

if [ -n "$REPO" ] && [ -f "$REPO/requirements.txt" ]; then
  log "Python requirements for $U from $REPO/requirements.txt"
  pipu() { run sudo -u "$U" -H python3 -m pip install --user -q "$@"; }
  if ! pipu -r "$REPO/requirements.txt"; then
    log "  retrying with PyYAML built against Cython < 3"
    pipu "cython<3" wheel setuptools
    pipu --no-build-isolation "$(grep -i '^pyyaml' "$REPO/requirements.txt")"
    pipu -r "$REPO/requirements.txt"
  fi
else
  log "no artifact checkout given: install its requirements later with 'python3 -m pip install --user -r requirements.txt'"
fi
log "deploy host ready (log in again for the docker group to apply)"
