#!/usr/bin/env python3
from __future__ import annotations

import argparse
import functools
import json
import os
import sys

R = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@functools.lru_cache(maxsize=1)
def generator():
    n = len((os.environ.get("SLACKSCOPE_WORKER_NODES") or "").split()) or int(os.environ.get("SLACKSCOPE_NODE_COUNT", "10") or 10)
    os.environ.setdefault("SLACKSCOPE_PROVISION_FILL", "0.75")
    os.environ.setdefault("SLACKSCOPE_MIN_REPLICAS", "2")
    os.environ.setdefault("SLACKSCOPE_MAX_REPLICAS", "8")
    os.environ.setdefault("SLACKSCOPE_SINGLE_COPY_BELOW", str(0.2 if n == 10 else round(0.2 * n / 10, 4)))
    sys.path[:0] = [R, os.path.join(R, "harness")]
    import generate_manifests as G
    return G


def rates(seed: int, depth=None, family_mix=None, slackable=None, contrast=None, width=None) -> dict:
    G = generator()
    default = G.provisioned_rps(G.live_app(seed=seed), None)
    variant = G.provisioned_rps(G.live_app(seed=seed, depth=depth, width=width, slackable_span_fraction=slackable,
                                           slack_contrast_ratio=contrast), family_mix)
    return {"seed": seed, "provisioned_rps_default": default, "provisioned_rps_variant": variant, "ratio": variant / default}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, required=True)
    ap.add_argument("--scale", type=float, required=True, help="the workload's calibrated 1.0x")
    ap.add_argument("--depth", type=int, default=None)
    ap.add_argument("--width", type=int, default=None)
    ap.add_argument("--family-mix", default=None)
    ap.add_argument("--slackable-span-fraction", type=float, default=None)
    ap.add_argument("--slack-contrast-ratio", type=float, default=None)
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    out = rates(a.seed, a.depth, a.family_mix, a.slackable_span_fraction, a.slack_contrast_ratio, a.width)
    out["default_scale"] = a.scale
    out["scale"] = round(a.scale * out["ratio"], 4)
    print(json.dumps(out, sort_keys=True) if a.json else f"{out['scale']:g}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
