import glob, gzip, json, os, statistics, subprocess, sys, collections
if len(sys.argv) != 2 or sys.argv[1] in ("-h", "--help"):
    sys.exit("usage: analyze_profile.py PROFILE_DIR")

root = sys.argv[1]
phase = (glob.glob(os.path.join(root, "fcfs_llr-istio")) + glob.glob(os.path.join(root, "fcfs_llr")))[0]
label = os.path.basename(phase)
recs = json.load(open(glob.glob(os.path.join(phase, "*_loadgen.json"))[0]))["requests"]
ok = [r for r in recs if r.get("ok") and not r.get("shed")]
print(f"  requests: {len(recs)}   ok: {len(ok)}   failed/shed: {len(recs)-len(ok)}")

_sp = os.path.join(phase, f"{label}_measured_stats_samples.json")
samples = json.load(gzip.open(_sp + ".gz", "rt") if not os.path.exists(_sp) and os.path.exists(_sp + ".gz") else open(_sp)) if (os.path.exists(_sp) or os.path.exists(_sp + ".gz")) else []
queued = []
for s in samples:
    for node, st in (s.get("stats") or {}).items():
        if isinstance(st, dict):
            queued.append(int(st.get("queued", 0) or 0))
if queued:
    queued.sort()
    print(f"  agent queue depth over {len(queued)} node-samples: median {queued[len(queued)//2]}  "
          f"p99 {queued[int(.99*len(queued))]}  max {queued[-1]}  "
          f"(zero in {100*sum(1 for q in queued if q==0)/len(queued):.1f}%)")

by = collections.defaultdict(list)
for r in ok:
    by[str(r["class_id"])].append(r)
def q(v, p):
    v = sorted(v); return v[min(len(v) - 1, int(p * len(v)))]
out = {}
print("  class    n   work_p50  latency_p50  latency_p90  overhead_p50")
for c in sorted(by, key=int):
    rs = by[c]
    lat = [r["latency_ms"] for r in rs]
    work = [r["ideal_latency_ms"] for r in rs]
    oh = [r["latency_ms"] - r["ideal_latency_ms"] for r in rs]
    out[c] = q(lat, 0.9)
    print(f"  {c:>5s} {len(rs):5d}  {q(work,.5):8.0f}  {q(lat,.5):11.0f}  {q(lat,.9):11.0f}  {q(oh,.5):12.0f}")
json.dump(out, open(os.path.join(root, "unqueued_p90.json"), "w"), indent=1, sort_keys=True)
print(f"  wrote {os.path.join(root, 'unqueued_p90.json')}")

wl_path = os.path.join(root, "workload-config.json")
if not os.path.exists(wl_path):
    cm = json.loads(subprocess.check_output(["kubectl", "--kubeconfig", os.environ.get("KUBECONFIG", os.path.expanduser("~/.kube/config")), "-n",
                                             "experiment-application", "get", "configmap",
                                             "slackscope-runtime-metadata", "-o", "json"]))
    open(wl_path, "w").write(cm["data"]["workload-config.json"])
root_of = {str(c["class_id"]): c["root_path"] for c in json.load(open(wl_path))["classes"]}
by_ep = collections.defaultdict(list)
for r in ok:
    by_ep[root_of[str(r["class_id"])]].append(r["latency_ms"])
ep = {e: q(v, 0.9) for e, v in by_ep.items()}
print("  endpoint                          n   latency_p90  classes")
for e in sorted(ep):
    print(f"  {e:32s} {len(by_ep[e]):5d} {ep[e]:11.0f}  {sorted(int(c) for c, x in root_of.items() if x == e)}")
json.dump(ep, open(os.path.join(root, "unqueued_endpoint_p90.json"), "w"), indent=1, sort_keys=True)
print(f"  wrote {os.path.join(root, 'unqueued_endpoint_p90.json')}")
