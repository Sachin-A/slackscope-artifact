#!/usr/bin/env python3
from __future__ import annotations

import argparse
import glob
import gzip
import json
import math
import os
import re
import sys
from typing import Any, Dict, List, Optional, Sequence

RULE = {"min_empty": 0.05, "max_episode_frac": 0.25, "min_ge2": 0.10, "min_served": 0.97}
REFERENCE = "fcfs_llr-cpu_lr_fcfs"
POINT_RE = re.compile(r"x(?P<load>[\d.]+)k(?P<k>[\d.]+)t(?P<t>[\d.]+)$")


def _load_json(path: str) -> Any:
    if os.path.exists(path):
        with open(path) as fp:
            return json.load(fp)
    if os.path.exists(path + ".gz"):
        with gzip.open(path + ".gz", "rt") as fp:
            return json.load(fp)
    raise FileNotFoundError(path)


def queue_health(samples: Sequence[Dict[str, Any]], window_s: Optional[float] = None) -> Dict[str, Any]:
    rows = sorted((float(s["ts"]), s.get("stats") or {}) for s in samples if s.get("ts") is not None)
    if len(rows) < 3:
        raise ValueError(f"too few stats samples ({len(rows)})")
    nodes = sorted({n for _, st in rows for n, v in st.items() if isinstance(v, dict) and "queued" in v})
    gaps = [b[0] - a[0] for a, b in zip(rows, rows[1:])]
    med = sorted(gaps)[len(gaps) // 2]
    dts = gaps + [med]
    span = sum(dts)
    series = {n: [float((st.get(n) or {}).get("queued", 0) or 0) for _, st in rows] for n in nodes}
    mean_q = {n: sum(q * dt for q, dt in zip(series[n], dts)) / span for n in nodes}
    hot = max(nodes, key=lambda n: (mean_q[n], n))
    q = series[hot]
    empty = sum(dt for x, dt in zip(q, dts) if x <= 0) / span
    ge2 = sum(dt for x, dt in zip(q, dts) if x >= 2) / span
    longest = run = 0.0
    for x, dt in zip(q, dts):
        run = run + dt if x > 0 else 0.0
        longest = max(longest, run)
    cpu = [float((st.get(hot) or {}).get("cpu_utilization", float("nan"))) for _, st in rows]
    cpu = [c for c in cpu if not math.isnan(c)]
    return {"hottest_node": hot, "mean_queued": mean_q[hot], "empty": empty, "ge2": ge2, "longest_episode_s": longest,
            "window_s": float(window_s if window_s else span), "sample_interval_s": med, "samples": len(rows),
            "hottest_cpu_mean": (sum(cpu) / len(cpu)) if cpu else None,
            "nodes_mean_queued": {n: round(v, 3) for n, v in sorted(mean_q.items())}}


def served_and_miss(loadgen: Dict[str, Any]) -> Dict[str, Any]:
    reqs = [r for r in loadgen.get("requests") or [] if r.get("stream", "base") == "base"]
    n = len(reqs)
    if not n:
        raise ValueError("no request records (run with --include-request-records)")
    ok = sum(1 for r in reqs if r.get("ok") and not r.get("shed") and not r.get("error"))
    late = sum(1 for r in reqs if r.get("ok") and not r.get("shed") and r.get("slo_ms") and float(r["latency_ms"]) > float(r["slo_ms"]))
    return {"requests": n, "served": ok / n, "dropped_or_failed": (n - ok) / n, "miss": (n - ok + late) / n}


def score_phase(phase_dir: str, window_s: Optional[float] = None) -> Dict[str, Any]:
    label = os.path.basename(phase_dir.rstrip("/"))
    samples = _load_json(os.path.join(phase_dir, f"{label}_measured_stats_samples.json"))
    loadgen = _load_json(os.path.join(phase_dir, f"{label}_loadgen.json"))
    cfg = loadgen.get("config") or {}
    if window_s is None and cfg.get("duration_s") is not None:
        window_s = float(cfg["duration_s"]) - float(cfg.get("warmup_s", 0)) - float(cfg.get("cooldown_s", 0))
    out = queue_health(samples, window_s)
    out.update(served_and_miss(loadgen))
    out["rps_scale"] = cfg.get("rps_scale")
    out["burst_k"] = cfg.get("burst_k")
    out["trace_seed"] = cfg.get("seed")
    out["valid_unsmoothed"] = valid(out)
    return out


def valid(s: Dict[str, Any]) -> bool:
    return (s["empty"] >= RULE["min_empty"] and s["longest_episode_s"] <= RULE["max_episode_frac"] * s["window_s"]
            and s["ge2"] >= RULE["min_ge2"] and s["served"] >= RULE["min_served"])


def isotonic(ys: Sequence[float], increasing: bool = True) -> List[float]:
    vals = list(ys) if increasing else [-y for y in ys]
    blocks = [[v, 1] for v in vals]
    i = 0
    while i < len(blocks) - 1:
        if blocks[i][0] / blocks[i][1] > blocks[i + 1][0] / blocks[i + 1][1]:
            blocks[i][0] += blocks[i + 1][0]
            blocks[i][1] += blocks[i + 1][1]
            del blocks[i + 1]
            i = max(i - 1, 0)
        else:
            i += 1
    out: List[float] = []
    for s, n in blocks:
        out += [s / n] * n
    return out if increasing else [-y for y in out]


def region(levels: Dict[float, List[Dict[str, Any]]], base_rps: float) -> Dict[str, Any]:
    grid = sorted(levels)
    keys = ("empty", "ge2", "longest_episode_s", "served", "mean_queued", "miss", "window_s")
    raw = [{k: sum(t[k] for t in levels[m]) / len(levels[m]) for k in keys} for m in grid]
    smooth = {"empty": isotonic([r["empty"] for r in raw], increasing=False), "ge2": isotonic([r["ge2"] for r in raw]),
              "longest_episode_s": isotonic([r["longest_episode_s"] for r in raw]),
              "served": isotonic([r["served"] for r in raw], increasing=False), "mean_queued": isotonic([r["mean_queued"] for r in raw]),
              "miss": isotonic([r["miss"] for r in raw])}
    rows = []
    for i, m in enumerate(grid):
        s = {k: v[i] for k, v in smooth.items()}
        s["window_s"] = raw[i]["window_s"]
        rows.append({"load": m, "rps": m * base_rps, "traces": len(levels[m]), "raw": raw[i], "smooth": s, "valid": valid(s)})
    low = next((r for r in rows if r["smooth"]["ge2"] >= RULE["min_ge2"]), None)
    valid_rows = [r for r in rows if r["valid"]]
    first_bad = next((r["load"] for r in rows if not r["valid"] and r["smooth"]["ge2"] >= RULE["min_ge2"]), None)
    high = None
    if valid_rows:
        cands = [r for r in valid_rows if first_bad is None or r["load"] < first_bad]
        high = cands[-1] if cands else None
    out: Dict[str, Any] = {"rule": RULE, "levels": rows, "base_rps": base_rps, "low": low and low["load"], "high": high and high["load"]}
    if low is None or high is None or high["load"] < low["load"]:
        out["default"] = None
        out["why"] = ("queues never form on the grid (extend it upwards)" if low is None else
                      "no valid level at or above the level where queues form (extend the grid downwards or use finer steps)")
        return out
    mid_rps = 0.5 * (low["rps"] + high["rps"])
    inside = [r for r in rows if low["load"] <= r["load"] <= high["load"]]
    mid = min(inside, key=lambda r: (abs(r["rps"] - mid_rps), r["load"]))
    out["default"] = mid["load"]
    out["default_rps"] = mid["rps"]
    out["sweep"] = {"0.8x": round(0.8 * mid["load"], 4), "1.0x": mid["load"], "1.2x": round(1.2 * mid["load"], 4)}
    if low["load"] == grid[0] or high["load"] == grid[-1]:
        out["warning"] = "the region touches the end of the grid: extend the grid to see its edge"
    return out


def reference_phases(root: str, workload: str, phase: str, k: Optional[str]) -> Dict[float, List[str]]:
    by: Dict[float, List[str]] = {}
    for d in glob.glob(os.path.join(root, f"ws{workload}", "r*", "x*", "*", phase)):
        m = POINT_RE.search(os.path.basename(os.path.dirname(os.path.dirname(d))))
        if not m or (k is not None and m["k"] != k):
            continue
        if not os.path.exists(os.path.join(d, "PHASE_COMPLETE.json")):
            continue
        by.setdefault(float(m["load"]), []).append(d)
    return by


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=("point", "region"))
    ap.add_argument("paths", nargs="+")
    ap.add_argument("--phase", default=REFERENCE)
    ap.add_argument("--workload")
    ap.add_argument("--k", default=None)
    ap.add_argument("--base-rps", type=float, default=90.36)
    a = ap.parse_args(argv)
    if a.mode == "point":
        for p in a.paths:
            d = p if os.path.basename(p.rstrip("/")) == a.phase else os.path.join(p, a.phase)
            try:
                row = score_phase(d)
            except (FileNotFoundError, ValueError) as exc:
                row = {"error": str(exc)}
            row["phase_dir"] = d
            print(json.dumps(row, sort_keys=True))
        return 0
    if not a.workload:
        ap.error("region needs --workload")
    phases = reference_phases(a.paths[0], a.workload, a.phase, a.k)
    if not phases:
        raise SystemExit(f"no completed {a.phase} phases for ws{a.workload} under {a.paths[0]}")
    levels = {m: [score_phase(d) for d in ds] for m, ds in phases.items()}
    out = region(levels, a.base_rps)
    out["workload"] = a.workload
    print(json.dumps(out, indent=1, sort_keys=True))
    return 0 if out.get("default") is not None else 3


if __name__ == "__main__":
    sys.exit(main())
