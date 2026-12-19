import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

REPO = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "harness"))
import load_criterion as LC


def samples(queues_by_node, dt=0.5):
    return [{"ts": 1000.0 + i * dt, "stats": {n: {"queued": q[i], "cpu_utilization": 0.5} for n, q in queues_by_node.items()}}
            for i in range(len(next(iter(queues_by_node.values()))))]


class QueueHealth(unittest.TestCase):
    def test_hottest_node_and_its_statistics(self):
        hot = [0, 0, 3, 3, 3, 0, 1, 2, 0, 0]
        s = LC.queue_health(samples({"a": [0] * 10, "b": hot}), window_s=5.0)
        self.assertEqual(s["hottest_node"], "b")
        self.assertAlmostEqual(s["empty"], 0.5)
        self.assertAlmostEqual(s["ge2"], 0.4)
        self.assertAlmostEqual(s["longest_episode_s"], 1.5)

    def test_rule(self):
        base = {"empty": 0.5, "ge2": 0.2, "longest_episode_s": 2.0, "window_s": 35.0, "served": 0.99}
        self.assertTrue(LC.valid(base))
        for k, v in (("empty", 0.04), ("ge2", 0.09), ("longest_episode_s", 9.0), ("served", 0.96)):
            self.assertFalse(LC.valid(dict(base, **{k: v})), k)


class Region(unittest.TestCase):
    def level(self, ge2, empty, served, longest=2.0):
        return {"empty": empty, "ge2": ge2, "longest_episode_s": longest, "served": served, "mean_queued": ge2 * 5, "miss": 0.2,
                "window_s": 35.0}

    def test_midpoint_of_the_valid_region(self):
        levels = {0.3: [self.level(0.02, 0.95, 1.0)], 0.4: [self.level(0.12, 0.8, 1.0)], 0.5: [self.level(0.25, 0.6, 0.99)],
                  0.6: [self.level(0.4, 0.4, 0.98)], 0.7: [self.level(0.6, 0.04, 0.975)], 0.8: [self.level(0.8, 0.03, 0.9)]}
        out = LC.region(levels, 90.36)
        self.assertEqual((out["low"], out["high"]), (0.4, 0.6))
        self.assertEqual(out["default"], 0.5)
        self.assertEqual(out["sweep"], {"0.8x": 0.4, "1.0x": 0.5, "1.2x": 0.6})

    def test_isotonic_smoothing_removes_a_lucky_trace(self):
        levels = {0.4: [self.level(0.12, 0.8, 1.0)], 0.5: [self.level(0.3, 0.6, 0.96)], 0.6: [self.level(0.35, 0.5, 0.99)],
                  0.7: [self.level(0.5, 0.02, 0.9)]}
        out = LC.region(levels, 90.36)
        self.assertEqual(out["high"], 0.6)

    def test_no_queues_on_the_grid(self):
        out = LC.region({0.3: [self.level(0.0, 1.0, 1.0)], 0.4: [self.level(0.05, 0.9, 1.0)]}, 90.36)
        self.assertIsNone(out["default"])
        self.assertIn("never form", out["why"])


STUB = r"""#!/bin/bash
echo "$RESULTS|$*" >> "$STUB_LOG"
case "$1" in
  calibrate) mkdir -p "$RESULTS/eval/ws$2/calibration/calibration" && touch "$RESULTS/eval/ws$2/calibration/calibration/classifier-artifact.json";;
  profile) mkdir -p "$RESULTS/eval/ws$2/profile" && touch "$RESULTS/eval/ws$2/profile/unqueued_endpoint_p90.json";;
  point) python3 - "$@" <<'EOF'
import json, os, sys
_, ws, rep, pl, load, k, *arms = sys.argv[1:]
ge2 = max(0.0, (float(load) - 0.35) * 1.0); empty = max(0.0, 1.0 - 2 * float(load) + 0.3); served = 1.0 if float(load) < 0.75 else 0.9
for arm in arms:
    s, _, c = arm.partition("@"); a, _, b = s.partition(":"); label = f"{a}_{b}-{c}"
    d = os.path.join(os.environ["RESULTS"], f"ws{ws}", f"r{rep}", f"x{load}k{k}t1.5", pl, label); os.makedirs(d, exist_ok=True)
    n = 100; q = [2 if (i % 20) / 20 < ge2 else (1 if (i % 20) / 20 < 1 - empty else 0) for i in range(n)]
    json.dump([{"ts": 1000 + 0.35 * i, "stats": {"knode1": {"queued": q[i]}, "knode2": {"queued": 0}}} for i in range(n)],
              open(os.path.join(d, f"{label}_measured_stats_samples.json"), "w"))
    reqs = [{"ok": i < served * 200, "shed": False, "error": "", "latency_ms": 10, "slo_ms": 100, "stream": "base"} for i in range(200)]
    json.dump({"config": {"duration_s": 60, "warmup_s": 20, "cooldown_s": 5, "rps_scale": float(load), "burst_k": float(k)}, "requests": reqs},
              open(os.path.join(d, f"{label}_loadgen.json"), "w"))
    open(os.path.join(d, "PHASE_COMPLETE.json"), "w").write("{}")
EOF
;;
esac
exit 0
"""


class Sweep(unittest.TestCase):
    def test_coarse_then_fine_and_the_default_is_written(self):
        with tempfile.TemporaryDirectory() as tmp:
            stub = os.path.join(tmp, "stub.sh")
            with open(stub, "w") as fp:
                fp.write(STUB)
            os.chmod(stub, 0o700)
            log = os.path.join(tmp, "calls.log")
            env = dict(os.environ, RUN_POINT=stub, STUB_LOG=log, RESULTS=os.path.join(tmp, "res"), CAL_REPS="21")
            env.pop("DEPLOYED", None)
            subprocess.run(["bash", str(REPO / "experiments/calibrate_load.sh"), "77"], env=env, check=True, capture_output=True, text=True)
            calls = [line.rstrip("\n").split("|", 1)[1].split() for line in open(log)]
            pts = [c for c in calls if c[0] == "point"]
            loads = sorted({float(c[4]) for c in pts})
            self.assertTrue({0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9} <= set(loads))
            self.assertTrue(set(loads) - {0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9}, "fine levels around the edges")
            for c in pts:
                self.assertEqual((c[2], c[3], c[5]), ("21", "k8s_default", "0.8"))
                self.assertEqual(c[6:], ["fcfs_node:llr@fig7_node_fcfs"])
            out = json.load(open(os.path.join(tmp, "res/eval/ws77/load_calibration.json")))
            self.assertIsNotNone(out["default"])
            self.assertLessEqual(out["low"], out["default"])
            self.assertLessEqual(out["default"], out["high"])


if __name__ == "__main__":
    unittest.main()
