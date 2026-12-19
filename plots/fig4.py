import argparse
import csv
import os
import sys

import numpy as np

import common as C


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--samples", default=os.path.join(C.CLASSIFIER_EVAL, "slack_error_ms.csv"))
    ap.add_argument("--out", default=os.path.join(C.HERE, "out"))
    ap.add_argument("--xmax", type=float, default=10.0)
    a = ap.parse_args()

    if not os.path.isfile(a.samples):
        sys.exit(f"no such file: {a.samples}")
    with open(a.samples, newline="") as fp:
        v = np.array([float(r["abs_slack_error_ms"]) for r in csv.DictReader(fp)])
    if not len(v):
        sys.exit(f"no abs_slack_error_ms values in {a.samples}")
    v.sort()
    n = len(v)
    p95, p99 = (float(np.percentile(v, q)) for q in (95, 99))
    zero_frac = float((v == 0).mean())
    beyond = float((v > a.xmax).mean())

    ys = np.arange(1, n + 1, dtype=float) / n
    fig, ax = C.plt.subplots(figsize=(3.35, 2.25))
    ax.plot(v, ys, color="#1f5fa8", linewidth=1.6, solid_joinstyle="round")
    ax.fill_between(v, ys, color="#1f5fa8", alpha=0.10)
    ax.plot([0], [zero_frac], marker="o", markersize=3.4, color="#1f5fa8", zorder=5)
    ax.annotate(f"{100 * zero_frac:.0f}% exact", xy=(0, zero_frac), xytext=(0.9, zero_frac - 0.20),
                fontsize=8, color="#1f5fa8",
                arrowprops=dict(arrowstyle="-", color="#1f5fa8", lw=0.6, shrinkA=0, shrinkB=1))
    for x, lab, y in ((p95, f"p95 = {p95:.1f} ms", 0.60), (p99, f"p99 = {p99:.1f} ms", 0.38)):
        ax.axvline(x, color="#606060", linestyle=":", linewidth=0.9)
        ax.annotate(lab, xy=(x, y), xytext=(x + 0.35, y), fontsize=8, color="#303030", va="center", ha="left")
    ax.text(0.98, 0.06, f"{100 * beyond:.1f}% beyond {a.xmax:.0f} ms (max {v.max():.0f} ms)",
            transform=ax.transAxes, fontsize=7.2, color="#606060", ha="right", va="bottom")
    ax.set_xlim(0, a.xmax)
    ax.set_ylim(0, 1.02)
    ax.set_xlabel("absolute slack estimation error (ms)", fontsize=9)
    ax.set_ylabel("fraction of spans", fontsize=9)
    ax.tick_params(labelsize=8)
    ax.grid(alpha=0.25, linewidth=0.4)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    fig.tight_layout(pad=0.2)
    C.save(fig, a.out, "fig4_slack_error_cdf")
    print(f"n={n}, exact={100 * zero_frac:.1f}%, p95={p95:.2f} ms, p99={p99:.2f} ms, beyond {a.xmax:.0f} ms={100 * beyond:.2f}%")


if __name__ == "__main__":
    main()
