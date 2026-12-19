#!/usr/bin/env python3
import json
import os
import sys


def mix(text):
    parts = [float(x) for x in str(text).split(":")[-1].split("/")]
    total = sum(parts) or 1.0
    return [round(x / total, 6) for x in parts]


def differences(meta, env):
    out = []
    e, a = env.get("SLACKSCOPE_ENTRY_AMBIGUITY", "").strip(), meta.get("entry_ambiguity")
    if (a is not None) if not e else (a is None or abs(float(e) - float(a)) >= 1e-9):
        out.append(f"entry_ambiguity {a}")
    st = meta.get("structural") or {}
    want = {}
    if env.get("SLACKSCOPE_DEPTH", "").strip():
        want["depth"] = int(env["SLACKSCOPE_DEPTH"])
    if env.get("SLACKSCOPE_WIDTH", "").strip():
        want["width"] = int(env["SLACKSCOPE_WIDTH"])
    if env.get("SLACKSCOPE_FAMILY_MIX", "").strip():
        want["family_mix"] = mix(env["SLACKSCOPE_FAMILY_MIX"])
    for key, var in (("slackable_span_fraction", "SLACKSCOPE_SLACKABLE_SPAN_FRACTION"),
                     ("slack_contrast_ratio", "SLACKSCOPE_SLACK_CONTRAST_RATIO")):
        if env.get(var, "").strip():
            want[key] = round(float(env[var]), 9)
    have = dict(st)
    if "family_mix" in have:
        m = have["family_mix"]
        have["family_mix"] = [round(float(m[k]), 6) for k in ("serial_like", "mixed", "parallel_like")]
    for key in ("slackable_span_fraction", "slack_contrast_ratio"):
        if key in have:
            have[key] = round(float(have[key]), 9)
    if "family_mix" in want and want["family_mix"] == mix("0.33/0.33/0.33") and "family_mix" not in have:
        want.pop("family_mix")
    if want != have:
        out.append(f"structural {have}")
    return out


def main():
    meta = json.load(sys.stdin)
    diff = differences(meta, os.environ)
    print(f"{meta.get('seed')}.{meta.get('placement_algorithm')}" + "".join(f" with {d}" for d in diff))


if __name__ == "__main__":
    main()
