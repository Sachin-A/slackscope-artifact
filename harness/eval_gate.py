from __future__ import annotations

import glob
import json
import os
import sys


STALL_MS = float(os.environ.get("EVAL_GATE_STALL_MS", "10000") or 0)


def loadgen_outputs(kind: str, directory: str) -> list[str]:
    if kind == "calibration":
        return sorted(glob.glob(os.path.join(directory, "calibration", "calibration_loadgen.json")))
    if kind == "profile":
        return sorted(glob.glob(os.path.join(directory, "*", "*_loadgen.json")))
    raise ValueError(f"kind must be calibration or profile, not {kind!r}")


def verdict(kind: str, directory: str) -> tuple[int, str]:
    files = loadgen_outputs(kind, directory)
    if not files:
        return 2, f"{kind} {directory}: no load generator output"
    total = failed = stalled = 0
    slowest = 0.0
    for path in files:
        with open(path, encoding="utf-8") as fp:
            summary = json.load(fp)
        requests = int(summary.get("measured_requests") or len(summary.get("requests") or []))
        total += requests
        failed += int(summary.get("failure_count") or 0)
        for r in summary.get("requests") or []:
            ms = float(r.get("latency_ms") or 0.0)
            slowest = max(slowest, ms)
            if STALL_MS > 0 and ms > STALL_MS:
                stalled += 1
    if total == 0:
        return 1, f"{kind} {directory}: no measured requests"
    if failed:
        return 1, f"{kind} {directory}: {failed} of {total} requests failed"
    if stalled:
        return 1, f"{kind} {directory}: {stalled} of {total} requests took over {STALL_MS:.0f} ms (slowest {slowest:.0f} ms)"
    return 0, f"{kind} {directory}: all {total} requests answered"


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print("usage: python3 harness/eval_gate.py calibration|profile DIR", file=sys.stderr)
        return 2
    code, text = verdict(argv[1], argv[2])
    print(text)
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv))
