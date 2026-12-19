SETUP_DIR=${SETUP_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)}
. "$SETUP_DIR/cluster.env"

DRY_RUN=${DRY_RUN:-0}

log() { echo "[$(date '+%H:%M:%S')] $*" >&2; }
die() { log "ERROR: $*"; exit 1; }

run() {
  if [ "$DRY_RUN" = 1 ]; then
    printf '+'; printf ' %q' "$@"; printf '\n'
  else
    "$@"
  fi
}

write_file() {
  local path=$1 mode=${2:-0644} tmp
  tmp=$(mktemp)
  cat > "$tmp"
  if [ -f "$path" ] && cmp -s "$tmp" "$path"; then rm -f "$tmp"; return 0; fi
  if [ "$DRY_RUN" = 1 ]; then
    { echo "+ write $path (mode $mode):"; sed 's/^/    /' "$tmp"; } >&2; rm -f "$tmp"
  else
    mkdir -p "$(dirname "$path")"; install -m "$mode" "$tmp" "$path"; rm -f "$tmp"
  fi
  echo changed
}

require_root() {
  [ "$DRY_RUN" = 1 ] && return 0
  [ "$(id -u)" = 0 ] || die "run as root (sudo)"
}

worker_names() { local i; for i in $(seq 1 "$WORKER_COUNT"); do echo "${WORKER_PREFIX}$i"; done; }
node_names() { echo "$CONTROL_PLANE_NAME"; worker_names; }

apt_get() { run env DEBIAN_FRONTEND=noninteractive apt-get -o DPkg::Lock::Timeout=900 -o Dpkg::Options::=--force-confold -y "$@"; }

hosts_parse() {
  local file=$1
  [ -f "$file" ] || die "hosts file $file not found"
  awk '{sub(/#.*/, "")} NF { if (NF < 2 || NF > 3) { printf "hosts file line %d: expected NAME SSH_ADDRESS [INTERNAL_IP]\n", NR > "/dev/stderr"; exit 2 }
        print $1, $2, (NF == 3 ? $3 : $2) }' "$file"
}

hosts_check() {
  local file=$1 parsed want got
  parsed=$(hosts_parse "$file") || die "bad hosts file $file"
  want=$(node_names | sort | tr '\n' ' ')
  got=$(echo "$parsed" | awk '{print $1}' | sort | tr '\n' ' ')
  if [ "$want" != "$got" ]; then
    die "hosts file $file must name exactly: $want(got: $got)"
  fi
  [ "$(echo "$parsed" | awk '{print $3}' | sort | uniq -d)" = "" ] || die "hosts file $file: duplicate internal IPs"
}

host_field() {
  hosts_parse "$1" | awk -v n="$2" -v f="$3" '$1 == n {print $f}'
}
