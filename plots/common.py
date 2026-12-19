import argparse
import collections
import csv
import json
import math
import os
import sys

import numpy as np
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patheffects as pe

HERE = os.path.dirname(os.path.abspath(__file__))
CLASSIFIER_EVAL = os.path.join(os.path.dirname(HERE), "classifier_eval", "results")
CONDITIONS = os.path.join(HERE, os.pardir, "harness", "conditions.json")

T95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262, 10: 2.228,
       11: 2.201, 12: 2.179, 13: 2.160, 14: 2.145, 15: 2.131, 16: 2.120, 17: 2.110, 18: 2.101, 19: 2.093, 20: 2.086,
       25: 2.060, 30: 2.042}

SYSTEMS = [
    ("CPU_LR_FCFS", "#7f7f7f", "o"),
    ("CPU_LR_SJF", "#bcbd22", "v"),
    ("CPU_LR_TailClipper", "#9467bd", "s"),
    ("CPU_LR_Cameo", "#ff7f0e", "D"),
    ("CPU_LR_GrandSLAm", "#8c564b", "<"),
    ("CPU_LR_Fifer", "#e377c2", ">"),
    ("SlackScope", "#1f5fa8", "*"),
    ("SlackScope, oracle DAG", "#d62728", "x"),
    ("SlackScope, no call graph", "#2ca02c", "^"),
]
LADDER = [
    ("CPU_LR_FCFS", "#7f7f7f", "o"),
    ("node FCFS", "#9467bd", "s"),
    ("CPU_LR_Slack", "#2ca02c", "^"),
    ("CPU_SA_Slack", "#17becf", "P"),
    ("SlackScope", "#1f5fa8", "*"),
    ("SlackScope, oracle DAG", "#d62728", "x"),
    ("SlackScope, empty DAG", "#8c564b", "d"),
]
LADDER_NAMES = {
    "CPU_LR_FCFS": "CPU_LR_FCFS",
    "Fig. 7: node FCFS": "node FCFS",
    "Ablation: scheduling only": "CPU_LR_Slack",
    "Fig. 7: CPU_SA_Slack": "CPU_SA_Slack",
    "SlackScope": "SlackScope",
    "SlackScope, oracle DAG": "SlackScope, oracle DAG",
    "SlackScope, no call graph": "SlackScope, empty DAG",
}

SWEEPS = [
    ("load", "Offered load", r"load ($\times$ calibrated)", 1.0),
    ("burstiness", "Burstiness", "gamma $k$ (smaller = burstier)", 0.1),
    ("depth", "DAG depth", "critical-path stages", 4),
    ("topology_mix", "Topology mix", "template family weights", "balanced"),
    ("slackable_spans", "Slackable spans", "P(side stage has float)", 0.78),
    ("slack_contrast", "Slack contrast", "median float / request latency", 0.096),
]
KNOB_SWEEP = {"depth": "depth", "family_mix": "topology_mix", "slackable_span_fraction": "slackable_spans",
              "slack_contrast_ratio": "slack_contrast"}
MIX_NAMES = {"0.6/0.2/0.2": "serial", "0.2/0.6/0.2": "mixed", "0.2/0.2/0.6": "parallel"}
DEFAULT_K = 0.1
QUEUE_BOUND = 20


def arguments(doc):
    ap = argparse.ArgumentParser(description=doc)
    ap.add_argument("--data", nargs="+", metavar="RESULTS", required=True,
                    help="RESULTS directories (their score/) or scorer output directories")
    ap.add_argument("--out", default=os.path.join(HERE, "out"), help="output directory (default plots/out)")
    a = ap.parse_args()
    if a.data:
        dirs, missing = [], []
        for d in a.data:
            score = os.path.join(d, "score")
            if os.path.isfile(os.path.join(d, "phases.csv")) or os.path.isfile(os.path.join(d, "case_timeseries.csv")):
                dirs.append(d)
            elif os.path.isdir(score):
                dirs.append(score)
            else:
                missing.append(d)
        if missing:
            sys.exit(f"no scorer output in {', '.join(missing)} (expected DIR/score or a directory with phases.csv; "
                     "run harness/score.py RESULTS --out RESULTS/score)")
        a.data = dirs
    return a


def save(fig, out, name):
    os.makedirs(out, exist_ok=True)
    path = os.path.join(out, name + ".pdf")
    fig.savefig(path, bbox_inches="tight")
    fig.savefig(os.path.join(out, name + ".png"), bbox_inches="tight", dpi=200)
    plt.close(fig)
    print("wrote", path)


def mean_ci(values):
    vals = [v for v in values if v == v]
    if not vals:
        return None, None
    m = float(np.mean(vals))
    if len(vals) < 2:
        return m, 0.0
    df = len(vals) - 1
    t = T95.get(df) or next((T95[k] for k in sorted(T95) if k >= df), 1.96)
    return m, float(t * np.std(vals, ddof=1) / math.sqrt(len(vals)))


def base_name(system):
    return system.split(" [")[0]


def read_csv(dirs, name):
    rows, found = [], False
    for d in dirs:
        path = os.path.join(d, name)
        if not os.path.exists(path):
            continue
        found = True
        with open(path, newline="") as fp:
            rows += list(csv.DictReader(fp))
    if not found:
        sys.exit(f"no {name} in {', '.join(dirs)}")
    return rows


def _num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return float("nan")


def _level(knob, value):
    if knob == "family_mix":
        value = str(value)
        return value.split(":", 1)[0] if ":" in value else MIX_NAMES.get(value, value)
    return _num(value) if knob != "depth" else int(_num(value))


def user_sweeps(dirs, metric, names=None):
    names = names or {}
    vals = collections.defaultdict(lambda: collections.defaultdict(list))
    rows = []
    for r in read_csv(dirs, "phases.csv"):
        if r.get("status") != "ok" or (r.get("segments") or "[]") != "[]":
            continue
        if int(_num(r.get("queue_bound") or QUEUE_BOUND)) != QUEUE_BOUND:
            continue
        knobs = {k: v for k, v in json.loads(r.get("knobs") or "{}").items() if k not in ("workers", "base_rps")}
        system = base_name(r["system"])
        system = names.get(system, system) if names else system
        rows.append((r["workload"], _num(r["load"]), _num(r["k"]), knobs, system, _num(r.get(metric))))
    x1 = collections.defaultdict(list)
    for w, load, k, knobs, _, _ in rows:
        if not knobs and abs(k - DEFAULT_K) < 1e-9:
            x1[w].append(load)
    x1 = {w: float(np.median(v)) for w, v in x1.items()}
    defaults = {key: level for key, _, _, level in SWEEPS}
    for w, load, k, knobs, system, v in rows:
        if knobs:
            if len(knobs) != 1 or next(iter(knobs)) not in KNOB_SWEEP or abs(k - DEFAULT_K) > 1e-9:
                continue
            knob, value = next(iter(knobs.items()))
            vals[(KNOB_SWEEP[knob], _level(knob, value), system)][w].append(v)
            continue
        if w not in x1:
            continue
        mult = round(load / x1[w], 2)
        if abs(k - DEFAULT_K) < 1e-9:
            vals[("load", mult, system)][w].append(v)
        if abs(mult - 1.0) < 1e-9:
            vals[("burstiness", k, system)][w].append(v)
            if abs(k - DEFAULT_K) < 1e-9:
                for key in ("depth", "topology_mix", "slackable_spans", "slack_contrast"):
                    vals[(key, defaults[key], system)][w].append(v)
    out = {}
    for (sweep, level, system), by_w in vals.items():
        m, h = mean_ci([float(np.mean(x)) for x in by_w.values()])
        out.setdefault(sweep, {}).setdefault(system, {})[level] = (m, h)
    result = {}
    for sweep, systems in out.items():
        levels = sorted({lv for s in systems.values() for lv in s}, key=_order(sweep))
        result[sweep] = {"x": levels, "systems": {
            s: {"mean": [d.get(lv, (None, None))[0] for lv in levels], "ci95": [d.get(lv, (None, None))[1] for lv in levels]}
            for s, d in systems.items()}}
    return result


def _order(sweep):
    if sweep == "topology_mix":
        order = ["serial", "balanced", "mixed", "parallel"]
        return lambda x: (order.index(x) if x in order else len(order), str(x))
    if sweep == "burstiness":
        return lambda x: -x
    return lambda x: x


def ladder_names():
    names = dict(LADDER_NAMES)
    if os.path.exists(CONDITIONS):
        with open(CONDITIONS) as fp:
            for env in json.load(fp).values():
                if isinstance(env, dict) and env.get("fig7") and env.get("system"):
                    names[env["system"]] = env["fig7"]
    return names


def panel(ax, sweep, title, xlabel, data, styles):
    levels = data["x"]
    cats = any(isinstance(x, str) for x in levels)
    xs = list(range(len(levels))) if cats else levels
    for name, color, marker in styles:
        s = data["systems"].get(name)
        if not s:
            continue
        ys = [np.nan if v is None else v for v in s["mean"]]
        errs = [0.0 if v is None or v != v else v for v in s["ci95"]]
        if all(y != y for y in ys):
            continue
        top = name == "SlackScope"
        bar = ax.errorbar(xs, ys, yerr=errs, label=name, color=color, marker=marker,
                          markersize=6.0 if top else 4.2, linewidth=2.4 if top else 1.3,
                          capsize=2.2, elinewidth=0.9, zorder=20 if top else 3)
        if top:
            halo = [pe.Stroke(linewidth=4.2, foreground="white"), pe.Normal()]
            bar[0].set_path_effects(halo)
            for m in bar[1]:
                m.set_path_effects(halo)
    if cats:
        ax.set_xticks(xs)
        ax.set_xticklabels([str(x) for x in levels], fontsize=8)
    ax.set_title(title, fontsize=10)
    ax.set_xlabel(xlabel, fontsize=8.5)
    ax.tick_params(labelsize=8)
    ax.grid(alpha=0.25, linewidth=0.4)
    ax.set_ylim(bottom=0)


def sweep_figure(sweeps, ylabel, styles, out, name, ncol, keys=None, figsize=(7.0, 3.3), shape=(2, 3), legend_y=-0.06,
                 legend_size=8):
    keys = keys or [s[0] for s in SWEEPS]
    layout = [s for s in SWEEPS if s[0] in keys]
    fig, axes = plt.subplots(shape[0], shape[1], figsize=figsize)
    axes = np.atleast_2d(axes)
    for ax, (key, title, xlabel, _) in zip(axes.flat, layout):
        if key in sweeps:
            panel(ax, key, title, xlabel, sweeps[key], styles)
        else:
            ax.set_title(title, fontsize=10)
            ax.text(0.5, 0.5, "no data", transform=ax.transAxes, ha="center", va="center", fontsize=8, color="#777777")
    for ax in axes[:, 0]:
        ax.set_ylabel(ylabel, fontsize=8.5)
    handles, labels = {}, []
    for ax in axes.flat:
        for h, lab in zip(*ax.get_legend_handles_labels()):
            if lab not in handles:
                handles[lab] = h
    order = [n for n, _, _ in styles if n in handles]
    fig.legend([handles[n] for n in order], order, loc="lower center", ncol=ncol, fontsize=legend_size, frameon=False,
               bbox_to_anchor=(0.5, legend_y), columnspacing=1.6, handletextpad=0.5)
    fig.tight_layout(rect=(0, 0.055, 1, 1))
    fig.subplots_adjust(left=0.105 if shape[0] == 1 else 0.075, right=0.94 if shape[0] == 1 else 0.995, wspace=0.30)
    save(fig, out, name)


def classifier_eval(eval_dir=None):
    if not eval_dir:
        with open(os.path.join(CLASSIFIER_EVAL, "tables_2_3.json")) as fp:
            return json.load(fp)
    for name in ("summary.json", "accuracy_by_depth.csv"):
        if not os.path.isfile(os.path.join(eval_dir, name)):
            sys.exit(f"no {name} in {eval_dir} (give the OUT/eval/alibaba_traces directory of classifier_eval/run.sh)")
    with open(os.path.join(eval_dir, "summary.json")) as fp:
        s = json.load(fp)
    ceil, sl, meta = s["ceilings"]["empirical_eval"], s["slack_error_ms"], s["eval_meta"]
    rows = []
    with open(os.path.join(eval_dir, "accuracy_by_depth.csv"), newline="") as fp:
        for row in csv.DictReader(fp):
            d = row["depth"]
            rows.append({"depth": int(d), "spans": int(row["n"]), "child_set": float(row["child_exact"]),
                         "child_set_ceiling": ceil["by_depth"][d]["child_set"],
                         "sibling_order_given_true_children": float(row["edge_exact_gt_pred"]),
                         "template_top1": float(row["template_top1_acc"]),
                         "template_top1_ceiling": ceil["by_depth"][d]["template_top1"],
                         "slack_within_10pct_budget": sl["by_depth"][d]["within_10pct_slo"]})
    return {"spans": s["eval_rows_total"], "held_out_traces": meta["eval_paths_total"],
            "training_traces": meta["train_paths_total"], "call_graphs": meta["eval_classes"],
            "accuracy": {"child_set": s["child_set"]["exact_match_accuracy"], "child_set_ceiling": ceil["child_set"],
                         "sibling_order_given_true_children": s["edge_set_gt_pred"]["exact_match_accuracy"],
                         "sibling_order_predicted_children": s["edge_set_pred_pred"]["exact_match_accuracy"],
                         "child_set_and_sibling_order": s["combined_structure"]["span_exact_accuracy"],
                         "child_set_and_sibling_order_ceiling": s["ceilings"]["empirical_eval_structure"],
                         "template_top1": s["template_prediction"]["span_top1_accuracy"],
                         "template_top1_ceiling": ceil["template_top1"],
                         "true_template_in_candidate_set": s["template_prediction"]["span_in_plausible_accuracy"],
                         "child_set_order_and_template": s["combined_pipeline"]["span_exact_accuracy"]},
            "slack_error_ms": {"p50": sl["p50_ms"], "p95": sl["p95_ms"], "p99": sl["p99_ms"]},
            "slack_within_10pct_budget": sl["within_10pct_slo"],
            "slack_overestimated_gt_10pct_budget": sl["overestimate_gt_10pct_slo"],
            "median_budget_ms": sl["median_slo_ms"], "by_depth": rows}


def table_arguments(doc, name):
    ap = argparse.ArgumentParser(description=doc)
    ap.add_argument("--eval", metavar="DIR", help="OUT/eval/alibaba_traces of classifier_eval/run.sh (default: the included values)")
    ap.add_argument("--out", default=os.path.join(HERE, "out", name),
                    help=f"LaTeX output file, or a directory to write {name} in (default plots/out/{name})")
    a = ap.parse_args()
    if os.path.isdir(a.out):
        a.out = os.path.join(a.out, name)
    return a


def write_table(lines, out):
    os.makedirs(os.path.dirname(os.path.abspath(out)), exist_ok=True)
    with open(out, "w") as fp:
        fp.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    print("wrote", out)
