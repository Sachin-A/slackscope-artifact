#!/bin/bash
set -euo pipefail
SETUP_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
. "$SETUP_DIR/lib.sh"

NAME=${1:?usage: prepare_node.sh NAME INTERNAL_IP HOSTS_FILE}
IP=${2:?internal IP}
HOSTS_FILE=${3:?hosts file}
require_root
K8S_MINOR=v${K8S_VERSION%.*}

OS_VERSION_ID=$(. /etc/os-release; echo "${VERSION_ID:-}")
OS_CODENAME=$(. /etc/os-release; echo "${VERSION_CODENAME:-jammy}")
if [ "$OS_VERSION_ID" != "22.04" ]; then log "warning: written for Ubuntu 22.04, this is $(. /etc/os-release; echo "${PRETTY_NAME:-unknown}")"; fi
ip -o addr show | grep -qw "$IP" || [ "$DRY_RUN" = 1 ] || die "$IP is not an address of this machine"

log "[$NAME] hostname and /etc/hosts"
if [ "$(hostname)" != "$NAME" ]; then run hostnamectl set-hostname "$NAME"; fi
block=$(hosts_parse "$HOSTS_FILE" | awk '{print $3, $1}')
newhosts=$(awk '/^# BEGIN slackscope-cluster/{skip=1} !skip{print} /^# END slackscope-cluster/{skip=0}' /etc/hosts |
  awk -v n="$NAME" '!($1 == "127.0.1.1" && $2 == n)')
printf '%s\n# BEGIN slackscope-cluster\n%s\n# END slackscope-cluster\n' "$newhosts" "$block" | write_file /etc/hosts 0644 >/dev/null

log "[$NAME] swap off"
if [ -n "$(swapon --show --noheadings 2>/dev/null)" ]; then run swapoff -a; fi
if grep -Eq '^[^#].*\sswap\s' /etc/fstab; then run sed -i -E 's|^([^#].*\sswap\s.*)$|# \1|' /etc/fstab; fi

log "[$NAME] background apt jobs off (they take CPU during runs and hold the apt lock)"
for u in unattended-upgrades.service apt-daily.timer apt-daily-upgrade.timer; do
  if systemctl is-enabled "$u" >/dev/null 2>&1; then run systemctl disable --now "$u"; fi
done

log "[$NAME] base packages"
need_pkgs=()
for p in apt-transport-https ca-certificates curl gpg conntrack socat ebtables ethtool jq python3-yaml iptables; do
  dpkg -s "$p" >/dev/null 2>&1 || need_pkgs+=("$p")
done
if [ ${#need_pkgs[@]} -gt 0 ]; then apt_get update -q; apt_get install -q "${need_pkgs[@]}"; fi
run systemctl enable --now systemd-timesyncd >/dev/null 2>&1 || true

log "[$NAME] kernel modules and sysctls"
modules="overlay br_netfilter ip_tables iptable_filter iptable_nat iptable_mangle iptable_raw ip6_tables ip6table_filter
ip6table_nat ip6table_mangle ip6table_raw nf_conntrack xt_REDIRECT xt_connmark xt_conntrack xt_mark xt_owner xt_tcpudp
xt_multiport xt_comment"
echo "$modules" | tr ' ' '\n' | grep -v '^$' | write_file /etc/modules-load.d/slackscope-k8s.conf 0644 >/dev/null
for m in $modules; do
  lsmod | awk '{print $1}' | grep -qx "$m" || run modprobe "$m" 2>/dev/null || log "  module $m not loaded (may be built in)"
done
changed=$(write_file /etc/sysctl.d/90-slackscope-k8s.conf 0644 <<'EOF'
net.bridge.bridge-nf-call-iptables = 1
net.bridge.bridge-nf-call-ip6tables = 1
net.ipv4.ip_forward = 1
fs.inotify.max_user_instances = 8192
fs.inotify.max_user_watches = 524288
EOF
)
if [ -n "$changed" ]; then run sysctl --system >/dev/null; fi

log "[$NAME] iptables backend: $IPTABLES_MODE"
for t in iptables ip6tables; do
  want=/usr/sbin/$t-$IPTABLES_MODE
  cur=$(update-alternatives --query "$t" 2>/dev/null | awk '/^Value:/{print $2}')
  if [ -x "$want" ] && [ "$cur" != "$want" ]; then run update-alternatives --set "$t" "$want"; fi
done

log "[$NAME] containerd $CONTAINERD_VERSION (Docker's containerd.io package)"
if [ ! -f /etc/apt/keyrings/docker.gpg ]; then
  run install -m 0755 -d /etc/apt/keyrings
  run bash -c 'curl -fsSL https://download.docker.com/linux/ubuntu/gpg | gpg --dearmor -o /etc/apt/keyrings/docker.gpg'
  run chmod a+r /etc/apt/keyrings/docker.gpg
fi
docker_list="deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu $OS_CODENAME stable"
docker_repo_changed=$(echo "$docker_list" | write_file /etc/apt/sources.list.d/docker.list 0644)
have=$(dpkg-query -W -f='${Version}' containerd.io 2>/dev/null || true)
if [ "${have%%-*}" != "$CONTAINERD_VERSION" ]; then
  if [ -n "$docker_repo_changed" ] || [ -z "$have" ]; then apt_get update -q; fi
  pkgver=$(apt-cache madison containerd.io 2>/dev/null | awk -v v="$CONTAINERD_VERSION" '$3 ~ "^"v"-" {print $3; exit}')
  if [ -z "$pkgver" ]; then
    pkgver=$(apt-cache madison containerd.io 2>/dev/null | awk '$3 ~ /^1\.7\./ {print $3; exit}')
    log "  containerd.io $CONTAINERD_VERSION is not in the repository; using ${pkgver:-the newest}"
  fi
  run apt-mark unhold containerd.io >/dev/null 2>&1 || true
  apt_get install -q --allow-downgrades "containerd.io${pkgver:+=$pkgver}"
  run apt-mark hold containerd.io
fi
[ -x /usr/bin/ctr ] || [ "$DRY_RUN" = 1 ] || die "/usr/bin/ctr is missing: the deploy imports images with it"
if command -v containerd >/dev/null 2>&1; then
  cfg=$(containerd config default |
    sed -E -e 's/^(\s*)SystemdCgroup = false/\1SystemdCgroup = true/' \
           -e "s|^(\s*)sandbox_image = .*|\1sandbox_image = \"$PAUSE_IMAGE\"|" \
           -e '/\[plugins."io.containerd.grpc.v1.cri".registry\]/,/^\s*\[/ s|^(\s*)config_path = .*|\1config_path = "/etc/containerd/certs.d"|')
  changed=$(echo "$cfg" | write_file /etc/containerd/config.toml 0644)
  if [ -n "$DOCKERHUB_MIRROR" ]; then
    m=$(printf 'server = "https://registry-1.docker.io"\n\n[host."https://%s"]\n  capabilities = ["pull", "resolve"]\n' "${DOCKERHUB_MIRROR#https://}" |
      write_file /etc/containerd/certs.d/docker.io/hosts.toml 0644)
    changed="$changed$m"
  fi
  if [ -n "$changed" ]; then run systemctl restart containerd; fi
else
  log "  (dry run: containerd not installed here, config not rendered)"
fi
run systemctl enable --now containerd >/dev/null 2>&1 || true
write_file /etc/crictl.yaml 0644 >/dev/null <<'EOF'
runtime-endpoint: unix:///run/containerd/containerd.sock
image-endpoint: unix:///run/containerd/containerd.sock
timeout: 10
EOF

log "[$NAME] kubeadm, kubelet, kubectl $K8S_VERSION"
if [ ! -f /etc/apt/keyrings/kubernetes-apt-keyring.gpg ] || ! grep -q "/$K8S_MINOR/" /etc/apt/sources.list.d/kubernetes.list 2>/dev/null; then
  run install -m 0755 -d /etc/apt/keyrings
  run bash -c "curl -fsSL https://pkgs.k8s.io/core:/stable:/$K8S_MINOR/deb/Release.key | gpg --dearmor --yes -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg"
fi
k8s_repo_changed=$(echo "deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/$K8S_MINOR/deb/ /" |
  write_file /etc/apt/sources.list.d/kubernetes.list 0644)
want="$K8S_VERSION-$K8S_PKG_REVISION"
missing=()
for p in kubelet kubeadm kubectl; do
  [ "$(dpkg-query -W -f='${Version}' "$p" 2>/dev/null || true)" = "$want" ] || missing+=("$p=$want")
done
if [ ${#missing[@]} -gt 0 ]; then
  if [ -n "$k8s_repo_changed" ] || ! apt-cache policy kubeadm 2>/dev/null | grep -q "$want"; then apt_get update -q; fi
  run apt-mark unhold kubelet kubeadm kubectl >/dev/null 2>&1 || true
  apt_get install -q --allow-downgrades --allow-change-held-packages "${missing[@]}"
  run apt-mark hold kubelet kubeadm kubectl
fi
kubelet_changed=$(echo "KUBELET_EXTRA_ARGS=\"--node-ip=$IP --hostname-override=$NAME\"" | write_file /etc/default/kubelet 0644)
run systemctl enable kubelet >/dev/null 2>&1 || true
if [ -n "$kubelet_changed" ] && [ -f /etc/kubernetes/kubelet.conf ]; then run systemctl restart kubelet; fi

if [ -n "$NODE_CPUS" ]; then
  log "[$NAME] limit to $NODE_CPUS online CPUs"
  write_file /usr/local/sbin/slackscope-cpus 0755 >/dev/null <<'EOF'
#!/bin/bash
keep=${1:?}
for d in /sys/devices/system/cpu/cpu[0-9]*; do
  n=${d##*cpu}
  [ -f "$d/online" ] || continue
  if [ "$n" -ge "$keep" ]; then echo 0 > "$d/online"; else echo 1 > "$d/online"; fi
done
EOF
  unit_changed=$(write_file /etc/systemd/system/slackscope-cpus.service 0644 <<EOF
[Unit]
Description=Limit the node to $NODE_CPUS CPUs for the SlackScope experiments
Before=containerd.service kubelet.service
DefaultDependencies=no
After=sysinit.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/local/sbin/slackscope-cpus $NODE_CPUS

[Install]
WantedBy=multi-user.target
EOF
)
  online=$(nproc)
  if [ -n "$unit_changed" ]; then run systemctl daemon-reload; fi
  run systemctl enable slackscope-cpus.service >/dev/null 2>&1
  if [ "$online" != "$NODE_CPUS" ]; then
    run /usr/local/sbin/slackscope-cpus "$NODE_CPUS"
    if [ -f /etc/kubernetes/kubelet.conf ]; then run systemctl restart kubelet; fi
  fi
fi

log "[$NAME] prepared: $(hostname), containerd $(dpkg-query -W -f='${Version}' containerd.io 2>/dev/null || echo none), kubelet $(dpkg-query -W -f='${Version}' kubelet 2>/dev/null || echo none), $(nproc) CPUs"
