#!/bin/bash
usage() { echo "usage: setup/preflight.sh [--hosts FILE --ssh-user USER [--ssh-key KEY] [--steal-load]] [--cluster-only|--nodes-only] [--no-deploy-host]" >&2; }
set -uo pipefail
SETUP_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$SETUP_DIR/cluster.env"
HOSTS="" SSH_USER="" SSH_KEY="" DO_CLUSTER=1 DO_NODES=1 DO_DEPLOY=1 STEAL_LOAD=0
while [ $# -gt 0 ]; do
  case $1 in
    --hosts) HOSTS=$2; shift 2;;
    --ssh-user) SSH_USER=$2; shift 2;;
    --ssh-key) SSH_KEY=$2; shift 2;;
    --steal-load) STEAL_LOAD=1; shift;;
    --cluster-only) DO_NODES=0; shift;;
    --nodes-only) DO_CLUSTER=0; DO_DEPLOY=0; shift;;
    --no-deploy-host) DO_DEPLOY=0; shift;;
    -h|--help) usage; exit 0;;
    *) echo "unknown option $1" >&2; exit 2;;
  esac
done
OUT=$(mktemp -d)
trap 'rm -rf "$OUT"' EXIT
: > "$OUT/results"
res() {
  printf '%-4s  %-28s %s\n' "$1" "$2" "$3" | tee -a "$OUT/results"
}
export K8S_VERSION POD_CIDR CALICO_VERSION ISTIO_VERSION GATEWAY_API_VERSION EXPERIMENT_NAMESPACE CONTROL_PLANE_NAME WORKER_COUNT WORKER_PREFIX

if [ "$DO_CLUSTER" = 1 ]; then
  echo "== cluster (KUBECONFIG=${KUBECONFIG:-~/.kube/config})"
  if ! command -v kubectl >/dev/null; then
    res FAIL kubectl "kubectl not found"
  elif ! kubectl version -o json > "$OUT/version.json" 2>/dev/null || ! python3 -c 'import json,sys; json.load(open(sys.argv[1]))["serverVersion"]' "$OUT/version.json" 2>/dev/null; then
    res FAIL api-server "cannot reach the API server with kubectl"
  else
    g() { local f=$1; shift; kubectl get "$@" -o json > "$OUT/$f.json" 2>/dev/null || echo '{}' > "$OUT/$f.json"; }
    g nodes nodes
    g pods pods -A
    g ds ds -A
    g deploy deploy -A
    g istiocni -n istio-system configmap istio-cni-config
    g calicocfg -n kube-system configmap calico-config
    g ippools ippools.crd.projectcalico.org
    g crd_gw crd gateways.gateway.networking.k8s.io
    g crd_wasm crd wasmplugins.extensions.istio.io
    g gwclass gatewayclass istio-waypoint
    g ns namespace "$EXPERIMENT_NAMESPACE"
    g metrics apiservice v1beta1.metrics.k8s.io
    kubectl -n "$EXPERIMENT_NAMESPACE" get secret docker-creds -o name > "$OUT/secret.txt" 2>/dev/null || : > "$OUT/secret.txt"
    mkdir -p "$OUT/configz"
    for n in $(python3 -c 'import json,sys; [print(i["metadata"]["name"]) for i in json.load(open(sys.argv[1])).get("items", [])]' "$OUT/nodes.json"); do
      kubectl get --raw "/api/v1/nodes/$n/proxy/configz" > "$OUT/configz/$n.json" 2>/dev/null || rm -f "$OUT/configz/$n.json"
    done
    python3 - "$OUT" <<'PY' | tee -a "$OUT/results"
import ipaddress, json, os, sys
D = sys.argv[1]
E = os.environ
def load(name):
    try:
        return json.load(open(os.path.join(D, name + ".json")))
    except Exception:
        return {}
def res(status, name, detail=""):
    print("%-4s  %-28s %s" % (status, name, detail))
def cpu_m(q):
    q = str(q)
    if q.endswith("m"):
        return float(q[:-1])
    if q.endswith("n"):
        return float(q[:-1]) / 1e6
    return float(q) * 1000
def mem_gib(q):
    q = str(q)
    units = {"Ki": 2**10, "Mi": 2**20, "Gi": 2**30, "Ti": 2**40, "k": 1e3, "M": 1e6, "G": 1e9}
    for u, f in units.items():
        if q.endswith(u):
            return float(q[:-len(u)]) * f / 2**30
    return float(q) / 2**30
def minor(v):
    p = v.lstrip("v").split(".")
    return int(p[0]), int(p[1])
def tag(image):
    return image.rsplit(":", 1)[-1] if ":" in image.rsplit("/", 1)[-1] else ""

cp = E["CONTROL_PLANE_NAME"]
workers = ["%s%d" % (E["WORKER_PREFIX"], i) for i in range(1, int(E["WORKER_COUNT"]) + 1)]
want_nodes = [cp] + workers
ns_exp = E["EXPERIMENT_NAMESPACE"]
pod_cidr = ipaddress.ip_network(E["POD_CIDR"])

sv = load("version").get("serverVersion", {}).get("gitVersion", "?")
expected = "v" + E["K8S_VERSION"]
try:
    mj, mn = minor(sv)
    if sv == expected:
        res("PASS", "kubernetes-version", "%s (expected: %s)" % (sv, expected))
    elif mj == 1 and 29 <= mn <= 33:
        res("WARN", "kubernetes-version", "%s, expected %s; Istio 1.27 supports 1.29-1.33" % (sv, expected))
    else:
        res("FAIL", "kubernetes-version", "%s: Istio 1.27 supports Kubernetes 1.29-1.33 (expected: %s)" % (sv, expected))
except Exception:
    res("FAIL", "kubernetes-version", "cannot read the server version")

nodes = {n["metadata"]["name"]: n for n in load("nodes").get("items", [])}
present = [n for n in want_nodes if n in nodes]
missing = [n for n in want_nodes if n not in nodes]
extra = sorted(set(nodes) - set(want_nodes))
if missing:
    res("FAIL", "node-names", "missing %s (the deploy needs %s and %s..%s)" % (",".join(missing), cp, workers[0], workers[-1]))
else:
    res("PASS", "node-names", "%s, %s..%s" % (cp, workers[0], workers[-1]))
if extra:
    res("WARN", "extra-nodes", "nodes the experiments do not use: %s" % ",".join(extra))

notready = [n for n in present if not any(c["type"] == "Ready" and c["status"] == "True" for c in nodes[n]["status"].get("conditions", []))]
res("FAIL" if notready else "PASS", "nodes-ready", ("not Ready: " + ",".join(notready)) if notready else "%d/%d Ready" % (len(present), len(want_nodes)))

kv = sorted({nodes[n]["status"]["nodeInfo"]["kubeletVersion"] for n in present})
try:
    bad = [v for v in kv if minor(v) != minor(sv)]
except Exception:
    bad = kv
res("FAIL" if bad else "PASS", "kubelet-versions", ",".join(kv) + (" (differ from the API server %s)" % sv if bad else ""))

rt = {n: nodes[n]["status"]["nodeInfo"]["containerRuntimeVersion"] for n in present}
bad = [n for n, v in rt.items() if not v.startswith("containerd://")]
res("FAIL" if bad else "PASS", "container-runtime", ("not containerd: " + ",".join(bad)) if bad else ",".join(sorted(set(rt.values()))))

arch = {nodes[n]["status"]["nodeInfo"]["architecture"] for n in present}
res("PASS" if arch == {"amd64"} else "FAIL", "architecture", ",".join(sorted(arch)) + ("" if arch == {"amd64"} else " (images are built for amd64)"))

bad = ["%s=%s" % (n, nodes[n]["status"]["capacity"]["cpu"]) for n in present if cpu_m(nodes[n]["status"]["capacity"]["cpu"]) != 4000]
res("FAIL" if bad else "PASS", "cpus", ("not 4 CPUs: " + ", ".join(bad)) if bad else "4 on every node")
bad = ["%s=%s" % (n, nodes[n]["status"]["allocatable"]["cpu"]) for n in present
       if cpu_m(nodes[n]["status"]["allocatable"]["cpu"]) != cpu_m(nodes[n]["status"]["capacity"]["cpu"])]
res("WARN" if bad else "PASS", "cpu-reservations", ("allocatable below capacity (kube/system reserved): " + ", ".join(bad)) if bad else "allocatable = capacity (no reservations)")
mem = {n: mem_gib(nodes[n]["status"]["capacity"]["memory"]) for n in present}
low = ["%s=%.1fGiB" % (n, g) for n, g in mem.items() if g < (7.5 if n == cp else 3.5)]
high = ["%s=%.1fGiB" % (n, g) for n, g in mem.items() if n != cp and g > 6.0]
if low:
    res("FAIL", "memory", "below %s 8 GiB / workers 4 GiB: %s" % (cp, ", ".join(low)))
elif high:
    res("WARN", "memory", "workers above 4 GiB (harmless): " + ", ".join(high))
else:
    wm = [mem[w] for w in workers if w in mem] or [0]
    res("PASS", "memory", "%s %.1f GiB, workers %.1f-%.1f GiB" % (cp, mem.get(cp, 0), min(wm), max(wm)))

tainted = ["%s(%s)" % (n, ",".join(t["key"] for t in nodes[n]["spec"].get("taints", []) if t.get("effect") in ("NoSchedule", "NoExecute")))
           for n in present if any(t.get("effect") in ("NoSchedule", "NoExecute") for t in nodes[n]["spec"].get("taints", []))]
res("FAIL" if tainted else "PASS", "schedulable", ("tainted: " + " ".join(tainted)) if tainted else "no NoSchedule/NoExecute taints (kmaster included)")

cz_dir = os.path.join(D, "configz")
cz = {}
for n in present:
    try:
        cz[n] = json.load(open(os.path.join(cz_dir, n + ".json")))["kubeletconfig"]
    except Exception:
        pass
if not cz:
    res("SKIP", "kubelet-config", "configz not readable through the API server")
else:
    bad = []
    for n, k in sorted(cz.items()):
        if k.get("cgroupDriver") != "systemd":
            bad.append("%s cgroupDriver=%s" % (n, k.get("cgroupDriver")))
        if k.get("cpuManagerPolicy", "none") not in ("none", "", None):
            bad.append("%s cpuManagerPolicy=%s" % (n, k.get("cpuManagerPolicy")))
        if k.get("cpuCFSQuota") is False:
            bad.append("%s cpuCFSQuota=false" % n)
        if k.get("reservedSystemCPUs"):
            bad.append("%s reservedSystemCPUs=%s" % (n, k.get("reservedSystemCPUs")))
    unread = [n for n in present if n not in cz]
    res("FAIL" if bad else "PASS", "kubelet-config", "; ".join(bad) if bad else "systemd cgroups, CFS quota, CPU manager none on %d nodes%s" % (len(cz), (" (unreadable: %s)" % ",".join(unread)) if unread else ""))

ds = {(d["metadata"]["namespace"], d["metadata"]["name"]): d for d in load("ds").get("items", [])}
def ds_check(ns, name, label, want_tag=None, tag_prefix=None):
    d = ds.get((ns, name))
    if not d:
        res("FAIL", label, "DaemonSet %s/%s not found" % (ns, name))
        return
    st = d.get("status", {})
    ready, desired = st.get("numberReady", 0), st.get("desiredNumberScheduled", 0)
    img = d["spec"]["template"]["spec"]["containers"][0]["image"]
    t = tag(img)
    detail = "%d/%d ready, %s" % (ready, desired, img)
    if ready < desired or desired < len(present):
        res("FAIL", label, detail + " (not on every node)")
    elif want_tag and t != want_tag and not t.startswith(want_tag + "-"):
        res("WARN" if tag_prefix and t.startswith(tag_prefix) else "FAIL", label, detail + " (expected: %s)" % want_tag)
    else:
        res("PASS", label, detail)

ds_check("kube-system", "calico-node", "calico", E["CALICO_VERSION"], E["CALICO_VERSION"].rsplit(".", 1)[0])
ds_check("kube-system", "kube-proxy", "kube-proxy")
ds_check("istio-system", "ztunnel", "istio-ztunnel", E["ISTIO_VERSION"], E["ISTIO_VERSION"].rsplit(".", 1)[0])
ds_check("istio-system", "istio-cni-node", "istio-cni", E["ISTIO_VERSION"], E["ISTIO_VERSION"].rsplit(".", 1)[0])

pools = load("ippools").get("items", [])
match = [p for p in pools if p.get("spec", {}).get("cidr") == E["POD_CIDR"]]
if match:
    s = match[0]["spec"]
    res("PASS", "calico-pool", "%s ipip=%s vxlan=%s natOutgoing=%s" % (s.get("cidr"), s.get("ipipMode"), s.get("vxlanMode"), s.get("natOutgoing")))
else:
    res("FAIL", "calico-pool", "no Calico IPPool with cidr %s (found: %s); the agents accept proxy clients from %s"
        % (E["POD_CIDR"], ",".join(p.get("spec", {}).get("cidr", "?") for p in pools) or "none", E["POD_CIDR"]))
cni = load("calicocfg").get("data", {}).get("cni_network_config", "")
res("PASS" if '"portmap"' in cni else "FAIL", "cni-portmap", "portmap plugin in the Calico CNI config (the agents use hostPorts)" if '"portmap"' in cni else "no portmap plugin in calico-config: the agents' hostPorts will not work")

pods = load("pods").get("items", [])
outside = []
for p in pods:
    ip = p.get("status", {}).get("podIP")
    if not ip or p["spec"].get("hostNetwork") or p.get("status", {}).get("phase") != "Running":
        continue
    try:
        if ipaddress.ip_address(ip) not in pod_cidr:
            outside.append("%s/%s=%s" % (p["metadata"]["namespace"], p["metadata"]["name"], ip))
    except ValueError:
        pass
res("FAIL" if outside else "PASS", "pod-ips", ("outside %s: %s" % (E["POD_CIDR"], ", ".join(outside[:5]))) if outside else "every pod IP in %s" % E["POD_CIDR"])

deps = {(d["metadata"]["namespace"], d["metadata"]["name"]): d for d in load("deploy").get("items", [])}
istiod = deps.get(("istio-system", "istiod"))
if not istiod:
    res("FAIL", "istiod", "Deployment istio-system/istiod not found")
else:
    c = istiod["spec"]["template"]["spec"]["containers"][0]
    t = tag(c["image"])
    avail = istiod.get("status", {}).get("availableReplicas", 0) or 0
    env = {e["name"]: e.get("value") for e in c.get("env", [])}
    if avail < 1:
        res("FAIL", "istiod", "no available replica")
    elif t == E["ISTIO_VERSION"] or t.startswith(E["ISTIO_VERSION"] + "-"):
        res("PASS", "istiod", "%s, %d available" % (c["image"], avail))
    elif t.startswith(E["ISTIO_VERSION"].rsplit(".", 1)[0]):
        res("WARN", "istiod", "%s (expected: %s)" % (c["image"], E["ISTIO_VERSION"]))
    else:
        res("FAIL", "istiod", "%s (needs Istio %s)" % (c["image"], E["ISTIO_VERSION"]))
    cniconf = load("istiocni").get("data", {})
    amb = env.get("PILOT_ENABLE_AMBIENT") == "true" and cniconf.get("AMBIENT_ENABLED") == "true"
    res("PASS" if amb else "FAIL", "istio-ambient", "PILOT_ENABLE_AMBIENT=%s, istio-cni AMBIENT_ENABLED=%s" % (env.get("PILOT_ENABLE_AMBIENT"), cniconf.get("AMBIENT_ENABLED")))

crd = load("crd_gw")
if crd.get("metadata"):
    served = [v["name"] for v in crd["spec"]["versions"] if v.get("served")]
    bv = crd["metadata"].get("annotations", {}).get("gateway.networking.k8s.io/bundle-version", "?")
    ch = crd["metadata"].get("annotations", {}).get("gateway.networking.k8s.io/channel", "?")
    if "v1" not in served:
        res("FAIL", "gateway-api-crds", "Gateway CRD %s does not serve v1 (the deploy's Gateways are gateway.networking.k8s.io/v1)" % bv)
    else:
        res("PASS" if bv == E["GATEWAY_API_VERSION"] else "WARN", "gateway-api-crds", "%s %s%s" % (bv, ch, "" if bv == E["GATEWAY_API_VERSION"] else " (expected: %s)" % E["GATEWAY_API_VERSION"]))
else:
    res("FAIL", "gateway-api-crds", "CRD gateways.gateway.networking.k8s.io not found")
gc = load("gwclass")
if gc.get("metadata"):
    acc = any(c["type"] == "Accepted" and c["status"] == "True" for c in gc.get("status", {}).get("conditions", []))
    res("PASS" if acc else "FAIL", "gatewayclass-waypoint", "istio-waypoint, controller %s, accepted=%s" % (gc["spec"].get("controllerName"), acc))
else:
    res("FAIL", "gatewayclass-waypoint", "GatewayClass istio-waypoint not found (the waypoints use it)")
res("PASS" if load("crd_wasm").get("metadata") else "FAIL", "wasmplugin-crd", "wasmplugins.extensions.istio.io" + ("" if load("crd_wasm").get("metadata") else " not found"))

ns = load("ns")
if ns.get("metadata"):
    lab = ns["metadata"].get("labels", {}).get("istio.io/dataplane-mode")
    psa = ns["metadata"].get("labels", {}).get("pod-security.kubernetes.io/enforce")
    if psa and psa != "privileged":
        res("FAIL", "experiment-namespace", "%s enforces pod security %s: the image loader pods are privileged" % (ns_exp, psa))
    else:
        res("PASS", "experiment-namespace", "%s exists, dataplane-mode=%s%s" % (ns_exp, lab, "" if lab == "ambient" else " (the deploy sets ambient)"))
else:
    res("FAIL", "experiment-namespace", "%s missing: the deploy starts its image loader pods there before applying manifests" % ns_exp)
sec = open(os.path.join(D, "secret.txt")).read().strip()
res("PASS" if sec else "WARN", "pull-secret", "docker-creds in %s" % ns_exp + ("" if sec else " missing (pods only log a warning; setup creates an empty one)"))
ms = load("metrics")
avail = any(c["type"] == "Available" and c["status"] == "True" for c in ms.get("status", {}).get("conditions", []))
res("PASS" if avail else "WARN", "metrics-server", "metrics API available" if avail else "metrics API not available (optional)")

req = {}
foreign = {}
for p in pods:
    if p.get("status", {}).get("phase") not in ("Running", "Pending"):
        continue
    n = p["spec"].get("nodeName")
    nsn = p["metadata"]["namespace"]
    if not n or nsn == ns_exp:
        continue
    r = sum(cpu_m(c.get("resources", {}).get("requests", {}).get("cpu", 0)) for c in p["spec"]["containers"])
    req[n] = req.get(n, 0) + r
    if nsn not in ("kube-system", "istio-system"):
        foreign.setdefault(n, []).append("%s/%s" % (nsn, p["metadata"]["name"]))
over = ["%s=%dm" % (n, req.get(n, 0)) for n in workers if req.get(n, 0) > 1200]
over += ["%s=%dm" % (cp, req.get(cp, 0))] if req.get(cp, 0) > 3250 else []
res("FAIL" if over else "PASS", "cpu-left-for-experiment",
    ("platform CPU requests above budget (workers 1200m, %s 3250m): %s" % (cp, ", ".join(over))) if over else
    "platform requests: workers %d-%dm (budget 1200m), %s %dm (budget 3250m)" % (min(req.get(w, 0) for w in workers), max(req.get(w, 0) for w in workers), cp, req.get(cp, 0)))
fl = ["%s: %s" % (n, ",".join(v)) for n, v in sorted(foreign.items()) if n in want_nodes]
res("WARN" if fl else "PASS", "other-workloads", ("pods outside kube-system/istio-system/%s: %s" % (ns_exp, "; ".join(fl))) if fl else "nothing else runs on the nodes")
PY
  fi
  if [ "$DO_NODES" = 0 ] || [ -z "$HOSTS" ]; then
    res SKIP cpu-steal "hypervisor CPU overcommit is measured on the machines: add --hosts FILE --ssh-user USER"
  fi
fi

if [ "$DO_DEPLOY" = 1 ]; then
  echo "== deploy host ($(hostname))"
  if command -v kubectl >/dev/null; then
    cv=$(kubectl version --client -o json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["clientVersion"]["gitVersion"])' 2>/dev/null)
    sv=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["serverVersion"]["gitVersion"])' "$OUT/version.json" 2>/dev/null)
    skew=$(python3 -c 'import sys; a=sys.argv[1].lstrip("v").split("."); b=sys.argv[2].lstrip("v").split("."); print(abs(int(a[1])-int(b[1])))' "$cv" "${sv:-$cv}" 2>/dev/null || echo 9)
    if [ "${skew:-9}" -le 1 ]; then res PASS kubectl-client "$cv (server ${sv:-?})"; else res WARN kubectl-client "$cv is more than one minor version from the server ${sv:-?}"; fi
  else
    res FAIL kubectl-client "kubectl not found"
  fi
  if ! command -v docker >/dev/null; then
    res FAIL docker "docker not found (images are built on the deploy host)"
  elif ! docker info >/dev/null 2>&1; then
    res FAIL docker "docker daemon not reachable by $(id -un) (in the docker group? log in again after joining it)"
  else
    drv=$(docker info --format '{{.Driver}}' 2>/dev/null)
    res PASS docker "server $(docker version --format '{{.Server.Version}}' 2>/dev/null), storage driver $drv"
    if docker info --format '{{json .DriverStatus}}' 2>/dev/null | grep -q 'io.containerd.snapshotter'; then
      res WARN docker-image-store "containerd image store: 'docker save' archives may not import with ctr; set \"features\": {\"containerd-snapshotter\": false}"
    else
      res PASS docker-image-store "classic store"
    fi
    free=$(df -Pk "$(docker info --format '{{.DockerRootDir}}' 2>/dev/null || echo /)" 2>/dev/null | awk 'NR==2{print int($4/1048576)}')
    if [ "${free:-0}" -ge 15 ]; then res PASS docker-disk "${free} GiB free for image builds"; else res WARN docker-disk "${free:-?} GiB free in Docker's root (builds need about 15 GiB)"; fi
  fi
  if python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3, 8) else 1)' 2>/dev/null; then
    res PASS python "$(python3 --version 2>&1)"
    miss=$(python3 - <<'PY'
import importlib
missing = []
for m in ["numpy", "pandas", "networkx", "yaml", "sklearn", "scipy", "matplotlib", "joblib"]:
    try:
        importlib.import_module(m)
    except Exception:
        missing.append(m)
print(" ".join(missing))
PY
)
    if [ -z "$miss" ]; then res PASS python-packages "requirements.txt importable"; else res FAIL python-packages "missing: $miss (python3 -m pip install --user -r requirements.txt)"; fi
  else
    res FAIL python "python3 3.8 or later needed"
  fi
fi

if [ "$DO_NODES" = 1 ]; then
  if [ -z "$HOSTS" ] || [ -z "$SSH_USER" ]; then
    [ "$DO_CLUSTER" = 1 ] || res SKIP nodes "give --hosts FILE --ssh-user USER"
  else
    echo "== nodes (over ssh as $SSH_USER)"
    SSH_OPTS=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=15)
    [ -n "$SSH_KEY" ] && SSH_OPTS+=(-i "$SSH_KEY")
    probe='set -u; L='"$STEAL_LOAD"'
      cpu() { awk "/^cpu /{t=0; for(i=2;i<=9;i++) t+=\$i; print t, \$9}" /proc/stat; }
      pids=""; if [ "$L" = 1 ]; then for i in $(seq 1 $(nproc)); do timeout 6 sh -c "while :; do :; done" & pids="$pids $!"; done; fi
      a=$(cpu); sleep 5; b=$(cpu)
      for p in $pids; do kill $p 2>/dev/null; done
      echo "hostname=$(hostname)"
      echo "nproc=$(nproc)"
      echo "steal_pct=$(echo "$a $b" | awk "{dt=\$3-\$1; ds=\$4-\$2; printf \"%.2f\", (dt>0 ? 100*ds/dt : 0)}")"
      echo "virt=$(systemd-detect-virt 2>/dev/null || echo unknown)"
      echo "swap_kib=$(awk "/^SwapTotal:/{print \$2}" /proc/meminfo)"
      echo "ctr=$( [ -x /usr/bin/ctr ] && echo yes || echo no)"
      echo "ip_forward=$(cat /proc/sys/net/ipv4/ip_forward)"
      echo "br_netfilter=$( [ -d /sys/module/br_netfilter ] && echo yes || echo no)"
      echo "ntp=$(timedatectl show -p NTPSynchronized --value 2>/dev/null || echo unknown)"
      echo "iptables=$(iptables --version 2>/dev/null | sed -n "s/.*(\(.*\)).*/\1/p")"'
    while read -r name addr _ip; do
      ( ssh "${SSH_OPTS[@]}" "$SSH_USER@$addr" "bash -c $(printf '%q' "$probe")" > "$OUT/node_$name.txt" 2>"$OUT/node_$name.err" || echo "error=ssh failed: $(tail -1 "$OUT/node_$name.err")" >> "$OUT/node_$name.txt" ) &
    done < <(awk '{sub(/#.*/, "")} NF {print $1, $2, (NF == 3 ? $3 : $2)}' "$HOSTS")
    wait
    export STEAL_LOAD
    python3 - "$OUT" "$HOSTS" <<'PY' | tee -a "$OUT/results"
import os, sys
D, hosts = sys.argv[1], sys.argv[2]
def res(status, name, detail=""):
    print("%-4s  %-28s %s" % (status, name, detail))
names = []
for line in open(hosts):
    line = line.split("#", 1)[0].split()
    if line:
        names.append(line[0])
info = {}
for n in names:
    kv = {}
    try:
        for l in open(os.path.join(D, "node_%s.txt" % n)):
            if "=" in l:
                k, v = l.rstrip("\n").split("=", 1)
                kv[k] = v
    except Exception:
        kv["error"] = "no output"
    info[n] = kv
err = ["%s (%s)" % (n, kv["error"]) for n, kv in info.items() if "error" in kv]
if err:
    res("FAIL", "ssh", "; ".join(err))
ok = {n: kv for n, kv in info.items() if "error" not in kv}
def check(name, bad, good):
    res("FAIL" if bad else "PASS", name, ("; ".join(bad)) if bad else good)
check("hostnames", ["%s is %s" % (n, kv.get("hostname")) for n, kv in ok.items() if kv.get("hostname") != n], "each machine is named as in the hosts file")
check("online-cpus", ["%s has %s" % (n, kv.get("nproc")) for n, kv in ok.items() if kv.get("nproc") != "4"], "4 online CPUs on every machine")
steal = {n: float(kv.get("steal_pct", "0") or 0) for n, kv in ok.items()}
hi = ["%s %.1f%%" % (n, s) for n, s in steal.items() if s >= 5]
mid = ["%s %.1f%%" % (n, s) for n, s in steal.items() if 1 <= s < 5]
virt = sorted({kv.get("virt", "?") for kv in ok.values()})
if hi:
    res("FAIL", "cpu-steal", "hypervisor overcommit, CPU stolen over 5 s: %s" % ", ".join(hi))
elif mid:
    res("WARN", "cpu-steal", "some CPU stolen over 5 s: %s" % ", ".join(mid))
elif steal:
    res("PASS", "cpu-steal", "max %.2f%% over 5 s (%s; virt %s)" % (max(steal.values()), "under load" if os.environ.get("STEAL_LOAD") == "1" else "idle sample, --steal-load is stricter", ",".join(virt)))
check("swap-off", ["%s" % n for n, kv in ok.items() if kv.get("swap_kib", "0") not in ("0", "")], "no swap")
check("ctr", [n for n, kv in ok.items() if kv.get("ctr") != "yes"], "/usr/bin/ctr on every machine (the deploy imports images with it)")
check("forwarding", ["%s ip_forward=%s br_netfilter=%s" % (n, kv.get("ip_forward"), kv.get("br_netfilter")) for n, kv in ok.items()
                     if kv.get("ip_forward") != "1" or kv.get("br_netfilter") != "yes"], "ip_forward=1 and br_netfilter on every machine")
ntp = [n for n, kv in ok.items() if kv.get("ntp") != "yes"]
res("WARN" if ntp else "PASS", "clock-sync", ("not synchronised (spans from different nodes are compared): " + ",".join(ntp)) if ntp else "NTP synchronised everywhere")
ipt = sorted({kv.get("iptables", "?") for kv in ok.values()})
res("PASS" if len(ipt) == 1 else "WARN", "iptables-backend", ",".join(ipt) + ("" if len(ipt) == 1 else " (mixed across machines)"))
PY
  fi
fi

echo "== summary"
p=$(grep -c '^PASS' "$OUT/results"); f=$(grep -c '^FAIL' "$OUT/results"); w=$(grep -c '^WARN' "$OUT/results"); s=$(grep -c '^SKIP' "$OUT/results")
echo "PASS $p   FAIL $f   WARN $w   SKIP $s"
[ "$f" = 0 ]
