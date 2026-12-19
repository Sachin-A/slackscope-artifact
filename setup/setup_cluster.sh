#!/bin/bash
usage() { echo "usage: setup/setup_cluster.sh -H HOSTS -u SSH_USER [-i KEY] [--repo DIR|--no-repo] [--deploy-host kmaster|none] [--kubeconfig-out FILE] [--logs DIR] [--dry-run] [--yes] [PHASE...]" >&2; }
set -euo pipefail
SETUP_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$SETUP_DIR/lib.sh"

HOSTS="" SSH_USER="" SSH_KEY="" REPO=$(cd "$SETUP_DIR/.." && pwd) DEPLOY_HOST=kmaster KUBECONFIG_OUT="" YES=0
LOG_DIR="$SETUP_DIR/logs/$(date +%Y%m%d-%H%M%S)"
PHASES=()
while [ $# -gt 0 ]; do
  case $1 in
    -H) HOSTS=$2; shift 2;;
    -u) SSH_USER=$2; shift 2;;
    -i) SSH_KEY=$2; shift 2;;
    --repo) REPO=$(cd "$2" && pwd); shift 2;;
    --no-repo) REPO=""; shift;;
    --deploy-host) DEPLOY_HOST=$2; shift 2;;
    --kubeconfig-out) KUBECONFIG_OUT=$2; shift 2;;
    --logs) LOG_DIR=$2; shift 2;;
    --dry-run) DRY_RUN=1; shift;;
    --yes) YES=1; shift;;
    -h|--help) usage; exit 0;;
    -*) die "unknown option $1";;
    *) PHASES+=("$1"); shift;;
  esac
done
export DRY_RUN
[ -n "$HOSTS" ] || die "give the hosts file with -H (see setup/hosts.example)"
[ -n "$SSH_USER" ] || die "give the ssh user with -u"
hosts_check "$HOSTS"
[ ${#PHASES[@]} -gt 0 ] || PHASES=(ssh-check prepare init join addons deploy-host kubeconfig verify)
case $DEPLOY_HOST in kmaster|none) ;; *) die "--deploy-host is kmaster or none";; esac
mkdir -p "$LOG_DIR"

CP=$CONTROL_PLANE_NAME
CP_SSH=$(host_field "$HOSTS" "$CP" 2)
CP_IP=$(host_field "$HOSTS" "$CP" 3)
REMOTE=/opt/slackscope-setup/bundle
SSH_OPTS=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=15 -o ServerAliveInterval=30)
[ -n "$SSH_KEY" ] && SSH_OPTS+=(-i "$SSH_KEY")

ENV_ARGS=""
for v in $(grep -o ': "${[A-Z0-9_]*:=' "$SETUP_DIR/cluster.env" | sed -e 's/^: "\${//' -e 's/:=$//'); do
  ENV_ARGS="$ENV_ARGS $v=$(printf '%q' "${!v}")"
done

on() {
  local name=$1 cmd=$2 addr
  addr=$(host_field "$HOSTS" "$name" 2)
  if [ "$DRY_RUN" = 1 ]; then
    printf '+ ssh %s@%s %q\n' "$SSH_USER" "$addr" "$cmd"
    return 0
  fi
  ssh "${SSH_OPTS[@]}" "$SSH_USER@$addr" "$cmd"
}
node_script() {
  local name=$1 script=$2 args=""; shift 2
  local a; for a in "$@"; do args="$args $(printf '%q' "$a")"; done
  on "$name" "sudo -n env$ENV_ARGS bash $REMOTE/node/$script$args"
}
each() {
  local names=() pids=() failed=() n i
  while [ "$1" != -- ]; do names+=("$1"); shift; done; shift
  for n in "${names[@]}"; do
    if [ "$DRY_RUN" = 1 ]; then "$@" "$n"; continue; fi
    ( "$@" "$n" ) > "$LOG_DIR/${PHASE}_$n.log" 2>&1 &
    pids+=($!)
  done
  [ "$DRY_RUN" = 1 ] && return 0
  for i in "${!pids[@]}"; do wait "${pids[$i]}" || failed+=("${names[$i]}"); done
  if [ ${#failed[@]} -gt 0 ]; then
    for n in "${failed[@]}"; do log "--- $PHASE failed on $n (last lines of $LOG_DIR/${PHASE}_$n.log):"; tail -15 "$LOG_DIR/${PHASE}_$n.log" >&2; done
    die "$PHASE failed on: ${failed[*]}"
  fi
  log "$PHASE done on ${#names[@]} nodes (logs: $LOG_DIR)"
}

push_bundle() {
  local name=$1
  if [ "$DRY_RUN" = 1 ]; then
    echo "+ tar -C $SETUP_DIR -czf - . | ssh $SSH_USER@$(host_field "$HOSTS" "$name" 2) 'sudo tar -xzf - -C $REMOTE'; the hosts file to $REMOTE/hosts.txt"
    return 0
  fi
  tar -C "$SETUP_DIR" --exclude=./logs -czf - . | on "$name" "sudo -n mkdir -p $REMOTE && sudo -n tar -xzf - -C $REMOTE"
  hosts_parse "$HOSTS" | on "$name" "sudo -n tee $REMOTE/hosts.txt >/dev/null"
}

mapfile -t ALL < <(node_names)
mapfile -t WORKERS < <(worker_names)

phase_ssh_check() {
  check_one() {
    local name=$1
    on "$name" 'set -e; sudo -n true || { echo "no passwordless sudo"; exit 1; }; . /etc/os-release;
      echo "$(hostname) ${PRETTY_NAME} cpus=$(nproc) mem_mib=$(free -m | awk "/^Mem:/{print \$2}")"'
  }
  each "${ALL[@]}" -- check_one
  [ "$DRY_RUN" = 1 ] && return 0
  local n; for n in "${ALL[@]}"; do printf '  %-8s %s\n' "$n" "$(tail -1 "$LOG_DIR/ssh-check_$n.log")" >&2; done
}

phase_prepare() {
  prep_one() {
    local name=$1
    push_bundle "$name"
    node_script "$name" prepare_node.sh "$name" "$(host_field "$HOSTS" "$name" 3)" "$REMOTE/hosts.txt"
  }
  each "${ALL[@]}" -- prep_one
}

JOIN_CMD=""
phase_init() {
  local sans=() out
  [ "$CP_SSH" != "$CP_IP" ] && sans+=("$CP_SSH")
  push_bundle "$CP"
  out=$(node_script "$CP" init_control_plane.sh "$CP_IP" "${sans[@]}" 2> >(tee "$LOG_DIR/init_$CP.log" >&2))
  JOIN_CMD=$(echo "$out" | grep '^kubeadm join' | tail -1 || true)
  if [ "$DRY_RUN" = 1 ]; then
    echo "$out"
    JOIN_CMD="kubeadm join $CP_IP:6443 --token DRYRUN.0000000000000000 --discovery-token-ca-cert-hash sha256:DRYRUN"
  fi
  [ -n "$JOIN_CMD" ] || die "init printed no join command (see $LOG_DIR/init_$CP.log)"
}

phase_join() {
  if [ -z "$JOIN_CMD" ]; then
    JOIN_CMD=$(on "$CP" "sudo -n kubeadm token create --ttl 2h --print-join-command" | grep '^kubeadm join' | tail -1 || true)
    [ "$DRY_RUN" = 1 ] && JOIN_CMD="kubeadm join $CP_IP:6443 --token DRYRUN.0000000000000000 --discovery-token-ca-cert-hash sha256:DRYRUN"
  fi
  [ -n "$JOIN_CMD" ] || die "no join command from $CP (is the control plane up? run the init phase)"
  JOIN_ENDPOINT=$(echo "$JOIN_CMD" | awk '{print $3}')
  JOIN_TOKEN=$(echo "$JOIN_CMD" | sed -n 's/.*--token \([^ ]*\).*/\1/p')
  JOIN_HASH=$(echo "$JOIN_CMD" | sed -n 's/.*--discovery-token-ca-cert-hash \([^ ]*\).*/\1/p')
  join_one() {
    local name=$1
    push_bundle "$name"
    node_script "$name" join_worker.sh "$name" "$JOIN_ENDPOINT" "$JOIN_TOKEN" "$JOIN_HASH"
  }
  each "${WORKERS[@]}" -- join_one
}

phase_addons() {
  push_bundle "$CP"
  if [ "$DRY_RUN" = 1 ]; then node_script "$CP" install_addons.sh; return 0; fi
  if ! printf '%s\n%s\n' "${DOCKERHUB_USER:-}" "${DOCKERHUB_TOKEN:-}" |
    on "$CP" "sudo -n env$ENV_ARGS bash -c 'IFS= read -r DOCKERHUB_USER; IFS= read -r DOCKERHUB_TOKEN; export DOCKERHUB_USER DOCKERHUB_TOKEN; exec bash $REMOTE/node/install_addons.sh'" \
    2>&1 | tee "$LOG_DIR/addons_$CP.log" >&2; then
    die "addons failed (see $LOG_DIR/addons_$CP.log)"
  fi
}

phase_deploy_host() {
  [ "$DEPLOY_HOST" = none ] && { log "deploy-host: skipped (--deploy-host none)"; return 0; }
  push_bundle "$CP"
  local rhome=/home/$SSH_USER
  if [ "$DRY_RUN" != 1 ]; then rhome=$(on "$CP" 'echo $HOME'); fi
  if [ -n "$REPO" ]; then
    log "copying the artifact $REPO to $CP:~/slackscope (without .git, work/ and results)"
    if [ "$DRY_RUN" = 1 ]; then
      echo "+ tar -C $REPO -czf - . | ssh $SSH_USER@$CP_SSH 'mkdir -p ~/slackscope && tar -xzf - -C ~/slackscope'"
    else
      tar -C "$REPO" --exclude=./.git --exclude=./work --exclude='./results*' --exclude=./setup/logs \
        --exclude=./classifier_eval/out --exclude=./plots/out -czf - . |
        on "$CP" "mkdir -p ~/slackscope && tar -xzf - -C ~/slackscope"
      SYS=${SLACKSCOPE_SYSTEM:-$REPO/slackscope}
      if [ -d "$SYS/src/core" ] && [ "$(cd "$SYS" && pwd)" != "$REPO/slackscope" ]; then
        tar -C "$SYS" -czf - . | on "$CP" "mkdir -p ~/slackscope/slackscope && tar -xzf - -C ~/slackscope/slackscope"
      fi
    fi
  fi
  if ! node_script "$CP" install_deploy_host.sh "$SSH_USER" ${REPO:+"$rhome/slackscope"} 2>&1 | tee "$LOG_DIR/deploy-host_$CP.log" >&2; then
    die "deploy-host failed (see $LOG_DIR/deploy-host_$CP.log)"
  fi
}

phase_kubeconfig() {
  [ -n "$KUBECONFIG_OUT" ] || { log "kubeconfig: on $CP at ~/.kube/config (add --kubeconfig-out FILE for a copy here)"; return 0; }
  if [ "$DRY_RUN" = 1 ]; then on "$CP" "sudo -n cat /etc/kubernetes/admin.conf"; echo "+ write $KUBECONFIG_OUT (server https://$CP_SSH:6443)"; return 0; fi
  mkdir -p "$(dirname "$KUBECONFIG_OUT")"
  ( umask 077; on "$CP" "sudo -n cat /etc/kubernetes/admin.conf" | sed -E "s|^(\s*server: https://)[^:]+(:6443)|\1$CP_SSH\2|" > "$KUBECONFIG_OUT" )
  log "kubeconfig written to $KUBECONFIG_OUT (export KUBECONFIG=$KUBECONFIG_OUT)"
}

phase_verify() {
  push_bundle "$CP"
  log "preflight, cluster checks on $CP"
  if [ "$DEPLOY_HOST" = kmaster ]; then
    on "$CP" "env$ENV_ARGS KUBECONFIG=\$HOME/.kube/config bash $REMOTE/preflight.sh --cluster-only" || VERIFY_FAILED=1
  else
    on "$CP" "sudo -n env$ENV_ARGS KUBECONFIG=/etc/kubernetes/admin.conf bash $REMOTE/preflight.sh --cluster-only --no-deploy-host" || VERIFY_FAILED=1
  fi
  log "preflight, node checks over ssh"
  local key=(); [ -n "$SSH_KEY" ] && key=(--ssh-key "$SSH_KEY")
  if [ "$DRY_RUN" = 1 ]; then echo "+ $SETUP_DIR/preflight.sh --nodes-only --steal-load --hosts $HOSTS --ssh-user $SSH_USER ${key[*]}"; return 0; fi
  bash "$SETUP_DIR/preflight.sh" --nodes-only --steal-load --hosts "$HOSTS" --ssh-user "$SSH_USER" "${key[@]}" || VERIFY_FAILED=1
  [ "${VERIFY_FAILED:-0}" = 0 ] || die "preflight found failures (above)"
}

phase_reset() {
  [ "$YES" = 1 ] || die "reset wipes Kubernetes from every node: add --yes"
  reset_one() {
    on "$1" "sudo -n kubeadm reset -f; sudo -n rm -rf /etc/cni/net.d /var/lib/calico /etc/kubernetes/slackscope-kubeadm.yaml;
             sudo -n iptables -F; sudo -n iptables -t nat -F; sudo -n iptables -t mangle -F; sudo -n iptables -X; true"
  }
  each "${ALL[@]}" -- reset_one
}

log "hosts: $HOSTS ($CP at $CP_SSH, internal $CP_IP); ssh user $SSH_USER; phases: ${PHASES[*]}; dry run: $DRY_RUN"
for PHASE in "${PHASES[@]}"; do
  log "=== $PHASE"
  case $PHASE in
    ssh-check) phase_ssh_check;;
    prepare) phase_prepare;;
    init) phase_init;;
    join) phase_join;;
    addons) phase_addons;;
    deploy-host) phase_deploy_host;;
    kubeconfig) phase_kubeconfig;;
    verify) phase_verify;;
    reset) phase_reset;;
    *) die "unknown phase $PHASE";;
  esac
done
log "done: ${PHASES[*]}"
