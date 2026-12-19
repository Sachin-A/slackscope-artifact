import json
import os
import shlex
import sys

GENERATORS = ("alibaba_v2",)
KNOBS = {
    "depth": ("SLACKSCOPE_DEPTH", "depth", int),
    "width": ("SLACKSCOPE_WIDTH", "width", int),
    "family_mix": ("SLACKSCOPE_FAMILY_MIX", "mix", str),
    "slackable_span_fraction": ("SLACKSCOPE_SLACKABLE_SPAN_FRACTION", "slackable", float),
    "slack_contrast_ratio": ("SLACKSCOPE_SLACK_CONTRAST_RATIO", "contrast", float),
    "entry_ambiguity": ("SLACKSCOPE_ENTRY_AMBIGUITY", "ambiguity", float),
}
SET_KEYS = {"generator", "alpha", "base_rps", "burst_k", "class_mix", "workloads"}
WORKLOAD_KEYS = {"name", "seed", "class_mix", "knobs"}
VARIANT_KEYS = {"name", "label", "knobs"}
CLASS_MIXES = ("generator",)


def _fail(msg):
    raise SystemExit(f"workloads: {msg}")


def _knobs(where, knobs):
    if not isinstance(knobs, dict):
        _fail(f"{where}: knobs must be an object")
    for k, v in knobs.items():
        if k not in KNOBS:
            _fail(f"{where}: unknown knob {k!r} (known: {', '.join(sorted(KNOBS))})")
        try:
            KNOBS[k][2](v)
        except (TypeError, ValueError):
            _fail(f"{where}: knob {k} has a bad value {v!r}")
    return knobs


def load_set(path):
    d = json.load(open(path))
    if "variants" in d:
        _fail(f"{path} is a variant file, not a workload set")
    extra = set(d) - SET_KEYS
    if extra:
        _fail(f"{path}: unknown keys {sorted(extra)}")
    if d.get("generator") not in GENERATORS:
        _fail(f"{path}: generator {d.get('generator')!r} not supported (supported: {', '.join(GENERATORS)})")
    for key in ("alpha", "base_rps", "burst_k"):
        if not isinstance(d.get(key), (int, float)) or d[key] <= 0:
            _fail(f"{path}: {key} must be a positive number")
    if d.get("class_mix", "generator") not in CLASS_MIXES:
        _fail(f"{path}: class_mix {d.get('class_mix')!r} not supported")
    seen = set()
    for i, w in enumerate(d.get("workloads") or []):
        where = f"{path}: workloads[{i}]"
        extra = set(w) - WORKLOAD_KEYS
        if extra:
            _fail(f"{where}: unknown keys {sorted(extra)}")
        if not isinstance(w.get("seed"), int):
            _fail(f"{where}: seed must be an integer")
        if w["seed"] in seen:
            _fail(f"{where}: seed {w['seed']} listed twice")
        seen.add(w["seed"])
        if w.get("class_mix", d.get("class_mix", "generator")) not in CLASS_MIXES:
            _fail(f"{where}: class_mix {w.get('class_mix')!r} not supported")
        _knobs(where, w.get("knobs", {}))
    if not seen:
        _fail(f"{path}: no workloads")
    return d


def load_variants(path):
    d = json.load(open(path))
    extra = set(d) - {"variants"}
    if extra or not isinstance(d.get("variants"), dict) or "default" not in d["variants"]:
        _fail(f"{path}: expected {{\"variants\": {{\"default\": [...], ...}}}}")
    for group, items in d["variants"].items():
        for i, v in enumerate(items):
            where = f"{path}: variants.{group}[{i}]"
            if set(v) - VARIANT_KEYS:
                _fail(f"{where}: unknown keys {sorted(set(v) - VARIANT_KEYS)}")
            if len(_knobs(where, v.get("knobs", {}))) != 1:
                _fail(f"{where}: a variant changes exactly one knob")
    return d


def workload(d, seed):
    for w in d["workloads"]:
        if w["seed"] == int(seed):
            return w
    return None


def deploy_env(path, seed, environ=os.environ):
    d = load_set(path)
    w = workload(d, seed)
    if w is None:
        _fail(f"workload {seed} is not in {path}")
    out = [("SLACKSCOPE_SEED", str(int(seed))), ("SLACKSCOPE_WORKLOAD_GENERATOR", d["generator"]),
           ("WORKLOAD_BASE_RPS", repr(float(d["base_rps"]))), ("SLACKSCOPE_BURST_K", repr(float(d["burst_k"])))]
    for k, v in w.get("knobs", {}).items():
        var = KNOBS[k][0]
        if not str(environ.get(var, "")).strip():
            out.append((var, str(v)))
    return out


def variant_tokens(path, groups=("default",)):
    d = load_variants(path)
    tokens = []
    for group in groups:
        if group not in d["variants"]:
            _fail(f"{path}: no variant group {group!r}")
        for v in d["variants"][group]:
            (k, val), = v["knobs"].items()
            token = KNOBS[k][1]
            tokens.append(f"{token}:{v['label']}:{val}" if k == "family_mix" else f"{token}:{val}")
    return tokens


def main(argv):
    if len(argv) < 2 or argv[0] not in ("seeds", "get", "env", "variants", "check"):
        print("usage: workloads.py seeds|get|env|variants|check FILE [ARG ...]", file=sys.stderr)
        return 2
    cmd, path = argv[0], argv[1]
    if cmd == "seeds":
        print(" ".join(str(w["seed"]) for w in load_set(path)["workloads"]))
    elif cmd == "get":
        d = load_set(path)
        if len(argv) < 3 or argv[2] not in d:
            _fail(f"{path}: no key {argv[2:3]}")
        print(d[argv[2]])
    elif cmd == "env":
        for k, v in deploy_env(path, argv[2]):
            print(f"export {k}={shlex.quote(v)}")
    elif cmd == "variants":
        print(" ".join(variant_tokens(path, argv[2:] or ("default",))))
    else:
        for p in argv[1:]:
            (load_variants if "variants" in json.load(open(p)) else load_set)(p)
            print(f"{p}: ok")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
