import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

REPO = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "harness"))
import eval_gate


def write(path, obj):
    path = pathlib.Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj))


class VerdictTest(unittest.TestCase):
    def test_calibration(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(eval_gate.verdict("calibration", tmp)[0], 2)
            write(f"{tmp}/calibration/calibration_loadgen.json", {"measured_requests": 2707, "failure_count": 231})
            code, text = eval_gate.verdict("calibration", tmp)
            self.assertEqual(code, 1)
            self.assertIn("231 of 2707", text)
            write(f"{tmp}/calibration/calibration_loadgen.json", {"measured_requests": 2701, "failure_count": 0})
            self.assertEqual(eval_gate.verdict("calibration", tmp)[0], 0)
            write(f"{tmp}/calibration/calibration_loadgen.json", {"measured_requests": 0, "failure_count": 0})
            self.assertEqual(eval_gate.verdict("calibration", tmp)[0], 1)

    def test_stalled_requests_reject(self):
        with tempfile.TemporaryDirectory() as tmp:
            reqs = [{"latency_ms": 100.0, "ok": True}] * 135 + [{"latency_ms": 30096.2, "ok": True}] * 55
            write(f"{tmp}/calibration/calibration_loadgen.json", {"measured_requests": 190, "failure_count": 0, "requests": reqs})
            code, text = eval_gate.verdict("calibration", tmp)
            self.assertEqual(code, 1)
            self.assertIn("55 of 190 requests took over 10000 ms", text)
            saved = eval_gate.STALL_MS
            try:
                eval_gate.STALL_MS = 0
                self.assertEqual(eval_gate.verdict("calibration", tmp)[0], 0)
            finally:
                eval_gate.STALL_MS = saved
            write(f"{tmp}/calibration/calibration_loadgen.json",
                  {"measured_requests": 2, "failure_count": 0, "requests": [{"latency_ms": 734.2}, {"latency_ms": 4565.0}]})
            self.assertEqual(eval_gate.verdict("calibration", tmp)[0], 0)

    def test_profile_counts_every_phase(self):
        with tempfile.TemporaryDirectory() as tmp:
            write(f"{tmp}/fcfs_llr-istio/fcfs_llr-istio_loadgen.json", {"measured_requests": 2488, "failure_count": 0})
            self.assertEqual(eval_gate.verdict("profile", tmp)[0], 0)
            write(f"{tmp}/other/other_loadgen.json", {"requests": [{}] * 10, "failure_count": 1})
            self.assertEqual(eval_gate.verdict("profile", tmp), (1, f"profile {tmp}: 1 of 2498 requests failed"))

    def test_cli(self):
        with tempfile.TemporaryDirectory() as tmp:
            write(f"{tmp}/calibration/calibration_loadgen.json", {"measured_requests": 10, "failure_count": 2})
            proc = subprocess.run([sys.executable, str(REPO / "harness/eval_gate.py"), "calibration", tmp], capture_output=True, text=True)
            self.assertEqual(proc.returncode, 1)
            self.assertEqual(subprocess.run([sys.executable, str(REPO / "harness/eval_gate.py")], capture_output=True).returncode, 2)


DRIVER = r"""
set -u
source "$REPO/experiments/run_point.sh"
deploy(){ echo "deploy $*" >> "$CALLS"; }
verify_deployed(){ :; }
timeout(){ local out="" n f; while [ $# -gt 0 ]; do [ "$1" = --output-dir ] && out=$2; shift; done
  n=$(( $(cat "$TMPD/count" 2>/dev/null || echo 0) + 1 )); echo $n > "$TMPD/count"; f=$(echo $FAILS | cut -d' ' -f$n)
  echo "harness $(basename "$out") $f" >> "$CALLS"
  if [ "$(basename "$out")" = calibration ]; then mkdir -p "$out/calibration"; echo '{}' > "$out/calibration/classifier-artifact.json"
    echo "{\"measured_requests\": 100, \"failure_count\": $f}" > "$out/calibration/calibration_loadgen.json"
  else mkdir -p "$out/fcfs_llr-istio"; echo "{\"measured_requests\": 100, \"failure_count\": $f}" > "$out/fcfs_llr-istio/fcfs_llr-istio_loadgen.json"; fi; }
python3(){ if [[ "$1" == *analyze_profile.py ]]; then echo '{}' > "$2/unqueued_endpoint_p90.json"; return 0; fi; command python3 "$@"; }
$CMD; echo "rc=$?" >> "$CALLS"
"""


class RunPointGateTest(unittest.TestCase):
    def run_cmd(self, cmd, fails, prepare=None):
        with tempfile.TemporaryDirectory() as tmp:
            res = os.path.join(tmp, "res")
            os.makedirs(res)
            if prepare:
                prepare(res)
            calls = os.path.join(tmp, "calls")
            env = dict(os.environ, REPO=str(REPO), RESULTS=res, CALLS=calls, TMPD=tmp, FAILS=fails, CMD=cmd,
                       CONDITIONS=str(REPO / "harness/conditions.json"))
            subprocess.run(["bash", "-c", DRIVER], env=env, check=True, capture_output=True, text=True)
            with open(calls) as fp:
                lines = fp.read().splitlines()
            kept = sorted(os.listdir(os.path.join(res, "eval", "ws77"))) if os.path.isdir(os.path.join(res, "eval", "ws77")) else []
            run_log = pathlib.Path(res, "run.log")
            log = run_log.read_text() if run_log.exists() else ""
            return lines, kept, log

    def test_a_clean_calibration_is_accepted_once(self):
        lines, kept, _ = self.run_cmd("calibrate 77", "0")
        self.assertEqual(lines, ["deploy 77 k8s_default", "harness calibration 0", "rc=0"])
        self.assertEqual(kept, ["calibration"])

    def test_a_failed_calibration_is_kept_aside_and_redone_on_the_same_deployment(self):
        lines, kept, log = self.run_cmd("calibrate 77", "5 0")
        self.assertEqual(lines, ["deploy 77 k8s_default", "harness calibration 5", "harness calibration 0", "rc=0"])
        self.assertEqual(kept[0], "calibration")
        self.assertEqual(len(kept), 2)
        self.assertTrue(kept[1].startswith("calibration_rejected_"))
        self.assertIn("5 of 100 requests failed: rejected", log)
        self.assertIn("again on the same deployment", log)

    def test_two_failures_fail_the_call(self):
        lines, kept, log = self.run_cmd("calibrate 77", "5 7")
        self.assertEqual(lines[-1], "rc=1")
        self.assertEqual(len([k for k in kept if k.startswith("calibration_rejected_")]), 2)
        self.assertNotIn("calibration", kept)
        self.assertIn("rejected twice on this deployment", log)

    def test_an_earlier_failed_calibration_is_not_reused(self):
        def broken(res):
            write(f"{res}/eval/ws77/calibration/calibration/classifier-artifact.json", {})
            write(f"{res}/eval/ws77/calibration/calibration/calibration_loadgen.json", {"measured_requests": 2675, "failure_count": 218})
        lines, kept, _ = self.run_cmd("calibrate 77", "0", broken)
        self.assertEqual(lines, ["deploy 77 k8s_default", "harness calibration 0", "rc=0"])
        self.assertTrue(any(k.startswith("calibration_rejected_") for k in kept))

    def test_an_earlier_clean_calibration_is_reused(self):
        def clean(res):
            write(f"{res}/eval/ws77/calibration/calibration/classifier-artifact.json", {})
            write(f"{res}/eval/ws77/calibration/calibration/calibration_loadgen.json", {"measured_requests": 2701, "failure_count": 0})
        lines, _, _ = self.run_cmd("calibrate 77", "", clean)
        self.assertEqual(lines, ["rc=0"])

    def with_calibration(self, res):
        write(f"{res}/eval/ws77/calibration/calibration/classifier-artifact.json", {})
        write(f"{res}/eval/ws77/calibration/calibration/calibration_loadgen.json", {"measured_requests": 2701, "failure_count": 0})

    def test_the_profile_has_the_same_gate(self):
        lines, kept, _ = self.run_cmd("profile 77", "2 0", self.with_calibration)
        self.assertEqual(lines, ["deploy 77 k8s_default", "harness profile 2", "harness profile 0", "rc=0"])
        self.assertTrue(any(k.startswith("profile_rejected_") for k in kept))
        lines, _, _ = self.run_cmd("profile 77", "2 2", self.with_calibration)
        self.assertEqual(lines[-1], "rc=1")
        lines, _, _ = self.run_cmd("profile 77", "0", self.with_calibration)
        self.assertEqual(lines[-1], "rc=0")

    def test_a_point_refuses_a_rejected_calibration(self):
        def broken(res):
            write(f"{res}/eval/ws77/calibration/calibration/classifier-artifact.json", {})
            write(f"{res}/eval/ws77/calibration/calibration/calibration_loadgen.json", {"measured_requests": 2675, "failure_count": 218})
            write(f"{res}/eval/ws77/profile/unqueued_endpoint_p90.json", {})
            write(f"{res}/eval/ws77/profile/fcfs_llr-istio/fcfs_llr-istio_loadgen.json", {"measured_requests": 2463, "failure_count": 0})
        lines, _, log = self.run_cmd("point 77 11 k8s_default 0.6 0.1 fcfs:llr@istio", "", broken)
        self.assertEqual(lines, ["rc=1"])
        self.assertIn("rejected calibration or profile", log)


STUB = r"""#!/bin/bash
echo "$*" >> "$STUB_LOG"
if [ "$1" = calibrate ]; then n=$(( $(cat "$STUB_LOG.n" 2>/dev/null || echo 0) + 1 )); echo $n > "$STUB_LOG.n"
  [ $n -le ${CAL_FAILS:-0} ] && exit 1; mkdir -p "$RESULTS/eval/ws$2/calibration/calibration"; fi
[ "$1" = profile ] && mkdir -p "$RESULTS/eval/ws$2/profile"
exit 0
"""


class RunMiniSetupTest(unittest.TestCase):
    def run_mini(self, cal_fails):
        with tempfile.TemporaryDirectory() as tmp:
            stub = os.path.join(tmp, "stub.sh")
            with open(stub, "w") as fp:
                fp.write(STUB)
            os.chmod(stub, 0o700)
            log = os.path.join(tmp, "calls.log")
            env = dict(os.environ, RUN_POINT=stub, STUB_LOG=log, RESULTS=os.path.join(tmp, "mini"), SS_PLACEMENT="k8s_default",
                       WS_DEFAULT="77", CAL_FAILS=str(cal_fails), CONDITIONS=str(REPO / "harness/conditions.json"))
            for k in ("F2_RESULTS", "DEPLOYED"):
                env.pop(k, None)
            p = subprocess.run(["bash", str(REPO / "experiments/run_mini.sh"), "A"], env=env, capture_output=True, text=True)
            self.assertIn(p.returncode, (0, 1), p.stderr)
            with open(log) as fp:
                return [line.split()[0] for line in fp.read().splitlines()]

    def test_a_rejected_calibration_gets_a_fresh_deployment_once(self):
        calls = self.run_mini(1)
        self.assertEqual(calls[:5], ["deploy", "calibrate", "deploy", "calibrate", "profile"])
        self.assertIn("point", calls)

    def test_twice_rejected_leaves_the_workload_out(self):
        calls = self.run_mini(2)
        self.assertEqual(calls[:4], ["deploy", "calibrate", "deploy", "calibrate"])
        self.assertNotIn("point", calls)
        self.assertNotIn("profile", calls)

    def test_clean_setup_is_unchanged(self):
        self.assertEqual(self.run_mini(0)[:3], ["deploy", "calibrate", "profile"])


if __name__ == "__main__":
    unittest.main()
