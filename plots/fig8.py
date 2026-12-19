import collections
import json

import numpy as np

import common as C

STYLE = {"CPU_LR_SJF": ("#c0392b", "-"), "CPU_LR_SJF + scale-out": ("#c0392b", "--"),
         "SlackScope": ("#1f5fa8", "-"), "SlackScope + scale-out": ("#1f5fa8", "--")}


def user_series(dirs):
    rows = [r for r in C.read_csv(dirs, "case_timeseries.csv") if C.base_name(r["system"]) in STYLE]
    cases = {r["segments"] for r in rows if "+ scale-out" in r["system"]}
    if not cases:
        raise SystemExit("no scale-out case in case_timeseries.csv")
    seg = sorted(cases)[0]
    rows = [r for r in rows if r["segments"] == seg]
    by = collections.defaultdict(lambda: collections.defaultdict(list))
    for r in rows:
        v = float(r["p95_over_budget_served"]) if r["p95_over_budget_served"] not in ("", "nan") else float("nan")
        by[C.base_name(r["system"])][float(r["t_s"])].append(v)
    t = sorted({x for s in by.values() for x in s})
    systems = {s: [float(np.nanmean(d[x])) if d.get(x) else None for x in t] for s, d in by.items()}
    up = next((float(g["start_s"]) for g in json.loads(seg) if g.get("classes")), None)
    ready = [float(r["scaleout_ready_s"]) for r in rows if r.get("scaleout_ready_s") not in (None, "")]
    return {"t_s": t, "systems": systems, "load_increase_s": up, "new_copies_s": float(np.mean(ready)) if ready else None}


def main():
    a = C.arguments(None)
    d = user_series(a.data)
    t = d["t_s"]
    fig, ax = C.plt.subplots(figsize=(3.4, 2.4))
    for name, (color, dash) in STYLE.items():
        ys = d["systems"].get(name)
        if ys:
            ax.plot(t, [np.nan if y is None else y for y in ys], dash, color=color, lw=1.4, label=name)
    ax.axhline(1.0, color="#555555", lw=0.8, ls=":")
    ax.text(max(t) + 1 - 0.5, 1.01, "budget", fontsize=7, color="#555555", va="bottom", ha="right")
    if d.get("load_increase_s") is not None:
        ax.axvline(d["load_increase_s"], color="#999999", lw=0.6)
    if d.get("new_copies_s") is not None:
        ax.axvline(d["new_copies_s"], color="#999999", lw=0.6, ls="--")
    ax.set_xlabel("Time (s)", fontsize=8)
    ax.set_ylabel("p95 latency / budget", fontsize=8)
    ax.tick_params(labelsize=7)
    ax.set_xlim(min(t) if a.data else 5.0, max(t) + 1)
    ax.legend(fontsize=6, frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=2)
    fig.tight_layout()
    C.save(fig, a.out, "fig8_scaleout")


if __name__ == "__main__":
    main()
