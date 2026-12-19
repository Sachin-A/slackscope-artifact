#!/usr/bin/env python3
from __future__ import annotations

import argparse
import collections
import contextlib
import csv
import gzip
import json
import math
import os
import pathlib
import sys
from typing import Any, Iterable

MISS_TARGETS = (5.0, 10.0, 20.0)
T95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262, 10: 2.228, 11: 2.201,
       12: 2.179, 13: 2.160, 14: 2.145, 15: 2.131, 16: 2.120, 17: 2.110, 18: 2.101, 19: 2.093, 20: 2.086, 25: 2.060, 30: 2.042}
DEFAULT_QUEUE_BOUND = 20
KNOBS = ("depth", "width", "family_mix", "slackable_span_fraction", "slack_contrast_ratio", "disambiguation_probability", "entry_ambiguity")
DEFAULT_WORKERS, DEFAULT_BASE_RPS = 10, 90.36

def t95(df: int) -> float:
    if df <= 0:
        return float("nan")
    if df in T95:
        return T95[df]
    keys = sorted(T95)
    return next((T95[k] for k in keys if k >= df), 1.96)


def mean_ci(values: list[float]) -> tuple[float, float, int]:
    vals = [v for v in values if v is not None and not math.isnan(v)]
    n = len(vals)
    if not n:
        return float("nan"), float("nan"), 0
    m = sum(vals) / n
    if n == 1:
        return m, float("nan"), 1
    sd = math.sqrt(sum((v - m) ** 2 for v in vals) / (n - 1))
    return m, t95(n - 1) * sd / math.sqrt(n), n


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return float("nan")
    s = sorted(values)
    pos = (len(s) - 1) * pct
    lo, hi = math.floor(pos), math.ceil(pos)
    return s[lo] if lo == hi else s[lo] * (hi - pos) + s[hi] * (pos - lo)


def load_json(path: pathlib.Path) -> Any:
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as fp:
        return json.load(fp)


REQUIRED_META = ("workload", "repetition", "placement", "load", "k", "target")


def point_meta(point: pathlib.Path) -> tuple[dict[str, Any], str]:
    manifest = point / "manifest.txt"
    if not manifest.exists():
        return {}, "no manifest.txt"
    meta: dict[str, Any] = {"conditions_sha": ""}
    for line in manifest.read_text().splitlines():
        key, _, value = line.partition("=")
        if key in ("load", "k", "target"):
            with contextlib.suppress(ValueError):
                meta[key] = float(value)
        elif key in ("workload", "repetition", "placement", "trace_seed", "commit", "conditions_sha"):
            meta[key] = value.strip()
    missing = [k for k in REQUIRED_META if meta.get(k) in (None, "")]
    if missing:
        return meta, f"manifest without {', '.join(missing)}"
    knobs = {}
    if (point / "final_summary.json").exists():
        with contextlib.suppress(Exception):
            summary = load_json(point / "final_summary.json")
            op = summary.get("operating_point") or {}
            knobs = {k: op.get(k) for k in KNOBS if op.get(k) is not None}
            runtime = summary.get("runtime_metadata") or {}
            workers = len(runtime.get("worker_nodes") or [])
            if workers and workers != DEFAULT_WORKERS:
                knobs.update(workers=workers, base_rps=runtime.get("total_rps"))
    meta["knobs"] = json.dumps(knobs, sort_keys=True)
    return meta, ""


def find_points(roots: Iterable[str]) -> list[pathlib.Path]:
    out = set()
    for root in roots:
        for summary in pathlib.Path(root).rglob("final_summary.json"):
            out.add(summary.parent)
    return sorted(out)


def phase_files(point: pathlib.Path) -> list[pathlib.Path]:
    files = []
    for sub in sorted(point.iterdir()):
        if not sub.is_dir() or sub.name in ("calibration", "preflight", "profile"):
            continue
        for name in (f"{sub.name}_loadgen.json", f"{sub.name}_loadgen.json.gz"):
            if (sub / name).exists():
                files.append(sub / name)
                break
    return files


def measured_count(summary: dict) -> int:
    if "requests" in summary:
        return len(summary.get("requests") or [])
    return int(((summary.get("groups") or {}).get("all") or {}).get("count", summary.get("measured_requests", 0)) or 0)


def phase_validity(summary: dict, phase_dir: pathlib.Path) -> tuple[str, list[str], bool]:
    reasons: list[str] = []
    marker = phase_dir / "PHASE_COMPLETE.json"
    complete: dict = {}
    if marker.exists():
        with contextlib.suppress(Exception):
            complete = load_json(marker)
        if not complete.get("complete", False):
            return "incomplete", ["PHASE_COMPLETE.json does not say complete"], False
    elif not (phase_dir / "hot_activity.json").exists():
        return "incomplete", ["the harness did not complete this phase (no PHASE_COMPLETE.json or hot_activity.json)"], False
    flagged = bool(complete.get("flagged"))
    notes: list[str] = []
    if flagged:
        if float(complete.get("error_rate", 0)) > float(complete.get("flagged_threshold", 0)):
            notes.append(f"flagged: error rate {100 * float(complete.get('error_rate', 0)):.2f}% above the harness's threshold "
                         f"(errors score as drops)")
        if complete.get("drain_error"):
            notes.append(f"flagged: {complete['drain_error'][:200]}")
        notes = notes or ["flagged (harness record)"]
    if measured_count(summary) <= 0:
        return "invalid", ["no measured requests"] + notes, flagged
    if complete and complete.get("valid") is False:
        reasons += list(complete.get("invalid_reasons") or ["the harness marked the phase invalid"])
    if (phase_dir / "INVALID.txt").exists():
        reasons += [r for r in (phase_dir / "INVALID.txt").read_text().splitlines() if r.strip()]
    block = summary.get("loadgen")
    if not block:
        return "invalid", reasons + ["no load-generator record"] + notes, flagged
    if not block.get("open_loop"):
        reasons.append("load generator not open loop")
    if summary.get("valid") is False:
        reasons += list(summary.get("invalid_reasons") or ["marked invalid"])
    hv = summary.get("harness_validity") or {}
    if hv and not hv.get("valid", True):
        reasons += list(hv.get("reasons") or [])
    return ("invalid" if reasons else "ok"), sorted(set(reasons)) + notes, flagged


def phase_metrics(summary: dict) -> dict[str, float]:
    cfg = summary.get("config", {})
    window = float(cfg.get("duration_s", 0)) - float(cfg.get("warmup_s", 0)) - float(cfg.get("cooldown_s", 0))
    fail_ms = float(cfg.get("request_timeout_s", 60.0)) * 1000.0
    reqs = summary.get("requests")
    if reqs:
        n = len(reqs)
        served = [r for r in reqs if r["ok"]]
        lat = [float(r["latency_ms"]) for r in served]
        late = sum(1 for r in served if float(r["latency_ms"]) > float(r["slo_ms"]))
        shed = sum(1 for r in reqs if not r["ok"] and r.get("shed"))
        slow = [float(r["latency_ms"]) / float(r["ideal_latency_ms"]) for r in served if float(r.get("ideal_latency_ms") or 0) > 0]
        return {
            "requests": n,
            "miss": 100.0 * (late + n - len(served)) / n,
            "late": 100.0 * late / n,
            "drop": 100.0 * (n - len(served)) / n,
            "shed": 100.0 * shed / n,
            "error": 100.0 * (n - len(served) - shed) / n,
            "p50": percentile(lat, 0.50),
            "p99": percentile(lat, 0.99),
            "p99_all": percentile(lat + [fail_ms] * (n - len(served)), 0.99),
            "p99_slowdown": percentile(slow, 0.99),
            "goodput": (len(served) - late) / window if window > 0 else float("nan"),
            "offered_rps": n / window if window > 0 else float("nan"),
        }
    g = summary["groups"]["all"]
    n = int(g["count"])
    return {
        "requests": n, "miss": 100.0 * g["miss_rate"], "late": 100.0 * g.get("late_rate", g["miss_rate"] - (n - g["ok_count"]) / max(n, 1)),
        "drop": 100.0 * (n - g["ok_count"]) / max(n, 1), "shed": 100.0 * g["shed_count"] / max(n, 1),
        "error": 100.0 * g["error_count"] / max(n, 1), "p50": g["p50_ms"], "p99": g["p99_ms"],
        "p99_all": g.get("p99_all_ms", float("nan")), "p99_slowdown": g.get("p99_slowdown", float("nan")),
        "goodput": g["goodput_rps"], "offered_rps": g.get("offered_rps", float("nan")),
    }


def system_name(phase_dir: pathlib.Path, conditions: dict) -> tuple[str, str, dict]:
    info = {}
    if (phase_dir / "phase.json").exists():
        info = load_json(phase_dir / "phase.json")
    cond = str(info.get("condition", ""))
    env = dict(info.get("condition_env") or {}) or dict(conditions.get(cond, {}) or {})
    system = env.get("system") or phase_dir.name
    if info.get("scaleout"):
        system += " + scale-out"
    return system, cond, env


METRICS = ("miss", "late", "drop", "shed", "error", "p50", "p99", "p99_all", "p99_slowdown", "goodput", "offered_rps")


def base_rps(setting: str) -> float:
    for part in setting.split():
        key, _, value = part.partition("=")
        if key == "base_rps":
            with contextlib.suppress(ValueError):
                return float(value)
    return DEFAULT_BASE_RPS


def setting_of(row: dict) -> str:
    knobs = json.loads(row.get("knobs") or "{}")
    parts = [f"k={row['k']:g}", f"alpha={row['target']:g}", f"conditions={row.get('conditions_sha') or '?'}",
             f"queue_bound={row.get('queue_bound', DEFAULT_QUEUE_BOUND)}"]
    parts += [f"{k}={v}" for k, v in sorted(knobs.items())]
    return " ".join(parts)


def collect(points: list[pathlib.Path], conditions: dict) -> tuple[list[dict], list[dict], list[dict]]:
    rows, skipped, skipped_points = [], [], []
    for point in points:
        meta, why = point_meta(point)
        if why:
            skipped_points.append({"point": str(point), "reason": why})
            continue
        for f in phase_files(point):
            phase_dir = f.parent
            try:
                summary = load_json(f)
            except Exception as exc:
                skipped.append({"point": str(point), "phase": phase_dir.name, "status": "unreadable", "reasons": [str(exc)]})
                continue
            status, reasons, flagged = phase_validity(summary, phase_dir)
            system, cond, env = system_name(phase_dir, conditions)
            row = dict(meta, point=str(point), phase=phase_dir.name, system=system, condition=cond, status=status,
                       flagged=flagged, reasons="; ".join(reasons),
                       queue_bound=int(env.get("queue_bound", DEFAULT_QUEUE_BOUND) or DEFAULT_QUEUE_BOUND),
                       segments=json.dumps(summary.get("config", {}).get("load_segments") or []))
            row["setting"] = setting_of(row)
            if status == "ok":
                row.update(phase_metrics(summary))
            row["_timeseries"] = summary.get("timeseries") or []
            row["_scaleout"] = summary.get("scaleout") or {}
            rows.append(row)
            if status != "ok" or flagged:
                skipped.append({"point": str(point), "phase": phase_dir.name, "status": status if status != "ok" else "flagged",
                                "reasons": reasons})
    placements = collections.defaultdict(set)
    for r in rows:
        placements[r["system"]].add(r.get("placement", ""))
    for r in rows:
        r["base_system"] = r["system"]
        if len(placements[r["system"]]) > 1:
            r["system"] = f"{r['system']} [{r.get('placement', '')}]"
    return rows, skipped, skipped_points


def capacity(curve: list[tuple[float, float]], target: float) -> tuple[float, str, bool]:
    pts = sorted(curve)
    monotone = all(b[1] >= a[1] - 1e-9 for a, b in zip(pts, pts[1:]))
    if not pts:
        return float("nan"), "", True
    if pts[-1][1] <= target:
        return pts[-1][0], ">=", monotone
    if all(m > target for _, m in pts):
        return pts[0][0], "<", monotone
    for (x0, m0), (x1, m1) in reversed(list(zip(pts, pts[1:]))):
        if m0 <= target < m1:
            return x0 + (target - m0) * (x1 - x0) / (m1 - m0), "", monotone
    return float("nan"), "", monotone


def by_workload(rows: list[dict], *, scenario: str = "") -> dict[tuple, dict[str, float]]:
    acc: dict[tuple, list[dict]] = collections.defaultdict(list)
    for r in rows:
        if r["segments"] != scenario:
            continue
        acc[(r["setting"], r["system"], r["workload"], r["load"])].append(r)
    out = {}
    for key, rs in acc.items():
        out[key] = {m: sum(float(x[m]) for x in rs) / len(rs) for m in METRICS}
        out[key]["repetitions"] = len(rs)
    return out


def coverage(wl: dict[tuple, dict], setting: str) -> tuple[dict[float, set], list[tuple], dict]:
    systems = sorted({k[1] for k in wl if k[0] == setting})
    workloads = sorted({k[2] for k in wl if k[0] == setting})
    loads = sorted({k[3] for k in wl if k[0] == setting})
    have = {(s, l): {k[2] for k in wl if k[0] == setting and k[1] == s and k[3] == l} for s in systems for l in loads}
    missing = [(w, l, s) for l in loads for s in systems for w in workloads if w not in have[(s, l)]]
    common = {}
    for l in loads:
        present = [have[(s, l)] for s in systems if have[(s, l)]]
        common[l] = set.intersection(*present) if present else set()
    return common, missing, have


def write_csv(path: pathlib.Path, rows: list[dict], fields: list[str]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fp:
        w = csv.DictWriter(fp, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: (f"{v:.4g}" if isinstance(v, float) else v) for k, v in r.items()})


def fmt(m: float, h: float, digits: int = 1) -> str:
    if math.isnan(m):
        return "-"
    return f"{m:.{digits}f}" + ("" if math.isnan(h) else f" ± {h:.{digits}f}")


def resolve_reference(rows: list[dict], reference: str) -> None:
    names = {r["base_system"] for r in rows} | {r["system"] for r in rows}
    if reference not in names:
        raise SystemExit(f"--reference {reference!r} is not among the scored systems: {sorted({r['system'] for r in rows})}")


def paired_differences(wl_rows: list[dict], reference: str) -> tuple[dict[tuple, list[float]], list[str]]:
    is_ref = lambda r: r["base_system"] == reference or r["system"] == reference
    refs: dict[tuple, list[dict]] = collections.defaultdict(list)
    for r in wl_rows:
        if is_ref(r):
            refs[(r["setting"], r["workload"], r["repetition"], r["load"])].append(r)
    per: dict[tuple, dict[str, list[float]]] = collections.defaultdict(lambda: collections.defaultdict(list))
    unpaired: list[str] = []
    for r in wl_rows:
        cands = refs.get((r["setting"], r["workload"], r["repetition"], r["load"]), [])
        same = [c for c in cands if c["placement"] == r["placement"]]
        if same:
            ref = same[0]
        elif len({c["placement"] for c in cands}) == 1:
            ref = cands[0]
        else:
            if not is_ref(r):
                unpaired.append(f"{r['system']} ws{r['workload']} r{r['repetition']} x{r['load']:g} ({r['placement']}): "
                                + ("no reference run on this trace" if not cands else "reference on other placements only"))
            continue
        if ref is r or ref["system"] == r["system"]:
            continue
        for metric in ("miss", "drop", "p99", "goodput"):
            per[(r["setting"], r["system"], ref["system"], r["load"], metric)][r["workload"]].append(float(r[metric]) - float(ref[metric]))
    out = {key: [sum(v) / len(v) for _, v in sorted(by_w.items())] for key, by_w in per.items()}
    return out, unpaired


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("roots", nargs="+")
    ap.add_argument("--out", required=True)
    ap.add_argument("--reference", default="CPU_LR_SJF")
    ap.add_argument("--conditions", default=str(pathlib.Path(__file__).resolve().parent / "conditions.json"))
    ap.add_argument("--no-figures", action="store_true")
    args = ap.parse_args()
    out = pathlib.Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    conditions = load_json(pathlib.Path(args.conditions)) if os.path.exists(args.conditions) else {}

    rows, skipped, skipped_points = collect(find_points(args.roots), conditions)
    scored = [r for r in rows if r["status"] == "ok"]
    report: list[str] = []
    say = report.append
    say(f"{len(rows)} phases found, {len(scored)} scored, {len(rows) - len(scored)} left out; {len(skipped_points)} directories skipped")
    for p in skipped_points:
        say(f"  SKIPPED POINT {p['point']}: {p['reason']}")
    for s in skipped:
        kind = "SCORED BUT FLAGGED" if s["status"] == "flagged" else f"LEFT OUT [{s['status'].upper()}]"
        say(f"  {kind} {s['point']} {s['phase']}: {'; '.join(s['reasons'])}")
    write_csv(out / "phases.csv", rows, ["workload", "repetition", "placement", "load", "k", "target", "conditions_sha", "queue_bound",
                                         "knobs", "system", "phase", "condition", "status", "flagged", "reasons", "requests",
                                         *METRICS, "point", "segments"])
    if not scored:
        (out / "report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")
        print("\n".join(report))
        raise SystemExit("no phase to score")
    resolve_reference(scored, args.reference)

    steady = [r for r in scored if r["segments"] == "[]"]
    wl = by_workload(steady, scenario="[]")
    curves, caps, paired = [], [], []
    pairs, unpaired = paired_differences(steady, args.reference)
    for setting in sorted({k[0] for k in wl}):
        systems = sorted({k[1] for k in wl if k[0] == setting})
        loads = sorted({k[3] for k in wl if k[0] == setting})
        common, missing, have = coverage(wl, setting)
        say(f"\n== load sweep [{setting}]: mean over the workloads every system has at that load, 95% CI ==")
        for w, l, s in missing:
            say(f"  MISSING {s} ws{w} x{l:g}")
        for l in loads:
            wider = [s for s in systems if len(have[(s, l)]) > len(common[l])]
            if wider:
                say(f"  x{l:g}: means over the {len(common[l])} workload(s) common to all systems ({', '.join('ws' + w for w in sorted(common[l]))}); "
                    f"{', '.join(wider)} also ran on others")
        for metric, label, digits in (("miss", "miss %", 1), ("drop", "drop %", 1), ("late", "late %", 1), ("p99", "p99 served ms", 0),
                                      ("p99_slowdown", "p99 slowdown", 1), ("p99_all", "p99 all ms", 0), ("goodput", "on-time req/s", 1)):
            say(f"-- {label}")
            say("  " + "system".ljust(34) + "".join(f"x{l:<15g}" for l in loads))
            for system in systems:
                cells = []
                for load in loads:
                    vals = [wl[(setting, system, w, load)][metric] for w in sorted(common[load]) if (setting, system, w, load) in wl]
                    m, h, n = mean_ci(vals)
                    cells.append(f"{fmt(m, h, digits)} (n={n})" if n else "-")
                    if n:
                        curves.append({"setting": setting, "system": system, "load": load, "metric": metric, "mean": m, "ci95": h,
                                       "workloads": n, "system_workloads": len(have[(system, load)])})
                say("  " + system[:33].ljust(34) + "".join(c.ljust(16) for c in cells))
        say(f"-- capacity: highest offered load (x {base_rps(setting):g} req/s) with miss <= target, per workload; mean ± CI over workloads with an "
            "interpolated capacity; [on the mean curve]")
        for system in systems:
            parts = []
            workloads = sorted({k[2] for k in wl if k[0] == setting and k[1] == system})
            for target in MISS_TARGETS:
                kept, excluded, nonmono = [], [], []
                for w in workloads:
                    curve = [(l, wl[(setting, system, w, l)]["miss"]) for l in loads if (setting, system, w, l) in wl]
                    c, flag, mono = capacity(curve, target)
                    if len(curve) < len(loads):
                        flag = "gap"
                    if not mono:
                        nonmono.append(w)
                    caps.append({"setting": setting, "system": system, "workload": w, "miss_target": target, "capacity": c,
                                 "flag": flag, "monotone": mono, "loads": len(curve)})
                    (excluded if flag else kept).append((w, c, flag))
                m, h, n = mean_ci([c for _, c, _ in kept])
                caps.append({"setting": setting, "system": system, "workload": "mean", "miss_target": target, "capacity": m,
                             "ci95": h, "workloads": n, "flag": "", "excluded": ";".join(f"ws{w}:{f}{c:.2f}" for w, c, f in excluded)})
                mean_curve = [(c["load"], c["mean"]) for c in curves if c["setting"] == setting and c["system"] == system and c["metric"] == "miss"]
                cm, cflag, _ = capacity(mean_curve, target)
                if len(mean_curve) < len(loads):
                    cflag = "gap"
                caps.append({"setting": setting, "system": system, "workload": "mean curve", "miss_target": target, "capacity": cm,
                             "flag": cflag, "monotone": True, "loads": len(mean_curve)})
                parts.append(f"{target:g}%: {fmt(m, h, 2)} (n={n})" + f" [{cflag}{cm:.2f}]"
                             + (f" left out: {', '.join(f'ws{w} {f}{c:.2f}' for w, c, f in excluded)}" if excluded else "")
                             + (f" (non-monotone: ws{','.join(nonmono)})" if nonmono else ""))
            say("  " + system[:33].ljust(34) + " | ".join(parts))
        say("-- on-time throughput peak: load of the highest mean on-time throughput")
        for system in systems:
            g = [(c["load"], c["mean"]) for c in curves if c["setting"] == setting and c["system"] == system and c["metric"] == "goodput"]
            if g:
                best = max(g, key=lambda x: x[1])
                say(f"  {system[:33].ljust(34)}peak {best[1]:.1f} req/s at x{best[0]:g}" + (" (still growing at the largest load)" if best[0] == max(x[0] for x in g) else ""))
        keys = sorted(k for k in pairs if k[0] == setting)
        if not keys:
            say(f"-- paired difference to {args.reference}: the reference did not run in this setting")
            continue
        say(f"-- paired difference to {args.reference} (system - reference, miss %), per trace then per workload, mean ± CI over workloads")
        for system, ref_label in sorted({(k[1], k[2]) for k in keys}):
            cells = []
            for load in loads:
                for metric in ("miss", "drop", "p99", "goodput"):
                    diffs = pairs.get((setting, system, ref_label, load, metric), [])
                    m, h, n = mean_ci(diffs)
                    if n:
                        paired.append({"setting": setting, "system": system, "reference": ref_label, "load": load, "metric": metric,
                                       "mean_diff": m, "ci95": h, "workloads": n})
                    if metric == "miss":
                        cells.append(f"{fmt(m, h, 1)} (n={n})" if n else "-")
            say("  " + f"{system[:28]} vs {ref_label[:20]}".ljust(52) + "".join(c.ljust(16) for c in cells))
    for u in unpaired:
        say(f"  UNPAIRED {u}")
    write_csv(out / "curves.csv", curves, ["setting", "system", "load", "metric", "mean", "ci95", "workloads", "system_workloads"])
    write_csv(out / "capacity.csv", caps, ["setting", "system", "workload", "miss_target", "capacity", "ci95", "workloads", "flag",
                                           "excluded", "monotone", "loads"])
    write_csv(out / "paired.csv", paired, ["setting", "system", "reference", "load", "metric", "mean_diff", "ci95", "workloads"])

    series = []
    for r in scored:
        if r["segments"] == "[]":
            continue
        for s in r["_timeseries"]:
            series.append({"setting": r["setting"], "system": r["system"], "workload": r.get("workload"), "load": r.get("load"),
                           "segments": r["segments"], "phase": r["phase"], "t_s": s["t_s"], "count": s["count"],
                           "dropped": s["dropped"], "p95_over_budget_served": s["p95_latency_over_budget_served"],
                           "p95_over_budget_all": s["p95_latency_over_budget_all"],
                           "scaleout_ready_s": (r["_scaleout"] or {}).get("ready_at_phase_s", "")})
    if series:
        write_csv(out / "case_timeseries.csv", series, list(series[0].keys()))
        say("\n== case studies: p95 latency / budget per second (served requests), mean over workloads ==")
        for setting, seg in sorted({(s["setting"], s["segments"]) for s in series}):
            say(f"-- [{setting}] segments {seg}")
            for system in sorted({s["system"] for s in series if s["segments"] == seg and s["setting"] == setting}):
                pts = collections.defaultdict(list)
                for s in series:
                    if s["segments"] == seg and s["setting"] == setting and s["system"] == system:
                        pts[s["t_s"]].append(float(s["p95_over_budget_served"]))
                ready = sorted({s["scaleout_ready_s"] for s in series if s["system"] == system and s["segments"] == seg
                                and s["setting"] == setting and s["scaleout_ready_s"] != ""})
                line = " ".join(f"{sum(v) / len(v):.2f}" for _, v in sorted(pts.items()))
                say(f"  {system[:40].ljust(41)}{line}" + (f"  (new copy Ready at {', '.join(f'{x:.1f}' for x in ready)} s)" if ready else ""))
    (out / "report.txt").write_text("\n".join(report) + "\n", encoding="utf-8")
    print("\n".join(report))
    if not args.no_figures:
        figures(out, curves, series)


PALETTE = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
ORDER = ["SlackScope", "CPU_LR_SJF", "CPU_LR_FCFS", "CPU_LR_TailClipper", "CPU_LR_Cameo", "CPU_LR_GrandSLAm", "CPU_LR_Fifer", "Istio"]


def color_for(system: str, others: list[str]) -> tuple[str, str]:
    base = system.split(" [")[0].split(" + ")[0]
    style = "--" if " + scale-out" in system else "-"
    if base in ORDER:
        return PALETTE[ORDER.index(base)], style
    return "#666666", ":"


def figures(out: pathlib.Path, curves: list[dict], series: list[dict]) -> None:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except Exception as exc:
        print(f"no figures (matplotlib unavailable: {exc})", file=sys.stderr)
        return
    plt.rcParams.update({"font.size": 8, "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
                         "grid.color": "#e6e6e6", "grid.linewidth": 0.6, "lines.linewidth": 2, "lines.markersize": 4})
    for idx, setting in enumerate(sorted({c["setting"] for c in curves})):
        panels = (("miss", "miss rate (%)"), ("drop", "drop rate (%)"), ("late", "late rate (%)"),
                  ("p99", "p99 latency, served (ms)"), ("goodput", "on-time throughput (req/s)"))
        fig, axes = plt.subplots(1, len(panels), figsize=(14, 2.8), constrained_layout=True)
        systems = sorted({c["system"] for c in curves if c["setting"] == setting},
                         key=lambda s: (ORDER.index(s.split(" [")[0]) if s.split(" [")[0] in ORDER else 99, s))
        for ax, (metric, ylabel) in zip(axes, panels):
            for system in systems:
                pts = sorted((c["load"], c["mean"], c["ci95"]) for c in curves if c["system"] == system and c["metric"] == metric
                             and c["setting"] == setting)
                if not pts:
                    continue
                color, style = color_for(system, systems)
                xs, ys, hs = zip(*pts)
                ax.errorbar(xs, ys, yerr=[0 if math.isnan(h) else h for h in hs], color=color, linestyle=style, marker="o",
                            capsize=2, label=system)
            ax.set_xlabel(f"offered load (x {base_rps(setting):g} req/s)")
            ax.set_ylabel(ylabel)
        axes[0].legend(fontsize=6, frameon=False)
        fig.suptitle(f"load sweep [{setting}]: mean over common workloads, 95% CI", fontsize=8)
        name = f"load_sweep_{idx + 1}"
        (out / f"{name}.setting.txt").write_text(setting + "\n")
        fig.savefig(out / f"{name}.pdf")
        fig.savefig(out / f"{name}.png", dpi=150)
        plt.close(fig)
    for cidx, (setting, seg) in enumerate(sorted({(s["setting"], s["segments"]) for s in series})):
        fig, ax = plt.subplots(figsize=(4.5, 2.6), constrained_layout=True)
        systems = sorted({s["system"] for s in series if s["segments"] == seg and s["setting"] == setting})
        for system in systems:
            pts = collections.defaultdict(list)
            for s in series:
                if s["segments"] == seg and s["setting"] == setting and s["system"] == system:
                    pts[s["t_s"]].append(float(s["p95_over_budget_served"]))
            xs = sorted(pts)
            color, style = color_for(system, systems)
            ax.plot(xs, [sum(pts[x]) / len(pts[x]) for x in xs], color=color, linestyle=style, label=system)
            ready = [float(s["scaleout_ready_s"]) for s in series if s["segments"] == seg and s["setting"] == setting
                     and s["system"] == system and s["scaleout_ready_s"] != ""]
            for x in sorted(set(ready)):
                ax.axvline(x, color=color, linestyle=style, linewidth=0.8, alpha=0.6)
        ax.axhline(1.0, color="#999999", linewidth=1)
        ax.set_xlabel("time (s)")
        ax.set_ylabel("p95 latency / budget")
        ax.legend(fontsize=6, frameon=False)
        tag = f"case_{cidx + 1}"
        (out / f"{tag}.setting.txt").write_text(f"{setting}\nsegments {seg}\n")
        fig.savefig(out / f"{tag}.pdf")
        fig.savefig(out / f"{tag}.png", dpi=150)
        plt.close(fig)


if __name__ == "__main__":
    main()
