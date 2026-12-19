from __future__ import annotations

import json
import pathlib
import subprocess
import sys
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run_experiment as e2e

NESTED_BODY = json.dumps({
    "children": ["svc-27-s29@/op/svc-27-s29/rpc/s29-op0"], "elapsed_ms": 124.99,
    "error": "call http://svc-27-s29:8080/op/svc-27-s29/rpc/s29-op0 returned 502: call http://svc-15-s14:8080/op/svc-15-s14/mc/op "
             "returned 503: upstream connect error or disconnect/reset before headers. reset reason: connection termination",
    "path": "/op/svc-00-e01/http/e01-op0", "service": "svc-00-e01"}) + "\n"
DIRECT_BODY = "upstream connect error or disconnect/reset before headers. reset reason: connection termination"


def probe_result(status, body="", ok=None):
    return {"status": status, "ok": status == 200 if ok is None else ok, "body": body, "request_id": "probe-x"}


class StaleMeshResetTest(unittest.TestCase):
    def test_the_observed_failures_are_recognised(self):
        self.assertTrue(e2e.stale_mesh_reset(probe_result(502, NESTED_BODY)))
        self.assertTrue(e2e.stale_mesh_reset(probe_result(503, DIRECT_BODY)))

    def test_other_failures_are_not(self):
        for result in (probe_result(200, "{}"),
                       probe_result(503, "no healthy upstream"),
                       probe_result(503, "upstream connect error or disconnect/reset before headers. reset reason: connection failure"),
                       probe_result(502, "outgoing call failed: EOF"),
                       probe_result(504, DIRECT_BODY),
                       probe_result(0, "timed out"),
                       {"status": None, "body": DIRECT_BODY},
                       {"status": "n/a", "body": DIRECT_BODY},
                       {}):
            self.assertFalse(e2e.stale_mesh_reset(result), result)


class ProbeUntilOkTest(unittest.TestCase):
    def run_loop(self, results, attempts=e2e.SMOKE_ATTEMPTS):
        calls = {"probe": 0, "flush": 0, "sleeps": []}
        seq = list(results)

        def probe():
            calls["probe"] += 1
            return seq.pop(0) if len(seq) > 1 else seq[0], [{"ts": calls["probe"]}]

        def flush():
            calls["flush"] += 1
            return {"ok": True, "requests": 220, "failed": 9}

        saved = e2e.log
        e2e.log = lambda message: None
        try:
            out = e2e.probe_until_ok(probe, flush, class_id=6, attempts=attempts, sleep=calls["sleeps"].append)
        finally:
            e2e.log = saved
        return out, calls

    def test_a_healthy_probe_is_unchanged(self):
        (result, samples, flushes), calls = self.run_loop([probe_result(200, "{}")])
        self.assertTrue(result["ok"])
        self.assertEqual((calls["probe"], calls["flush"], calls["sleeps"], flushes), (1, 0, [], []))
        self.assertEqual(samples, [{"ts": 1}])

    def test_stale_connections_are_flushed_before_the_next_attempt(self):
        (result, _, flushes), calls = self.run_loop([probe_result(502, NESTED_BODY), probe_result(503, DIRECT_BODY),
                                                     probe_result(200, "{}")])
        self.assertTrue(result["ok"])
        self.assertEqual((calls["probe"], calls["flush"]), (3, 2))
        self.assertEqual(calls["sleeps"], [e2e.SMOKE_FLUSH_SETTLE_S] * 2)
        self.assertEqual([f["attempt"] for f in flushes], [1, 2])
        self.assertEqual(flushes[0]["failed"], 9)

    def test_other_failures_keep_the_rollout_settle(self):
        (result, _, flushes), calls = self.run_loop([probe_result(503, "no healthy upstream"), probe_result(200, "{}")])
        self.assertTrue(result["ok"])
        self.assertEqual((calls["flush"], calls["sleeps"], flushes), (0, [e2e.SMOKE_SETTLE_S], []))

    def test_the_retries_stay_bounded_and_a_persistent_failure_still_fails(self):
        (result, _, flushes), calls = self.run_loop([probe_result(502, NESTED_BODY)])
        self.assertFalse(result["ok"])
        self.assertEqual(calls["probe"], e2e.SMOKE_ATTEMPTS)
        self.assertEqual(len(flushes), e2e.SMOKE_ATTEMPTS)
        with self.assertRaises(e2e.RunError):
            e2e.validate_smoke(kubeconfig="k", namespace="ns", smoke_result=result, spans_payload={}, waypoint_logs={},
                               agent_logs={}, placement={}, expected_span_count=1)

    def test_the_same_bound_as_before(self):
        self.assertEqual(e2e.SMOKE_ATTEMPTS, 12)
        self.assertEqual(e2e.SMOKE_SETTLE_S, 15.0)


class FlushCommandTest(unittest.TestCase):
    def setUp(self):
        self.saved = (e2e.NO_SLO_DEADLINES, e2e.SLO_TABLE_JSON, e2e.SLO_MODE, e2e.SLACKSCOPE_PLAIN)

    def tearDown(self):
        e2e.NO_SLO_DEADLINES, e2e.SLO_TABLE_JSON, e2e.SLO_MODE, e2e.SLACKSCOPE_PLAIN = self.saved

    def probe_cmd(self):
        seen = {}

        class Stop(Exception):
            pass

        def popen(cmd, **kw):
            seen["cmd"] = cmd
            raise Stop()

        saved = e2e.subprocess.Popen
        e2e.subprocess.Popen = popen
        try:
            with self.assertRaises(Stop):
                e2e.run_single_request("k", "ns", "pod", class_id=3)
        finally:
            e2e.subprocess.Popen = saved
        return seen["cmd"]

    @staticmethod
    def value(cmd, flag):
        return cmd[cmd.index(flag) + 1]

    def test_a_short_unrecorded_open_loop_run(self):
        e2e.NO_SLO_DEADLINES, e2e.SLACKSCOPE_PLAIN = True, False
        cmd = e2e.smoke_flush_command("ns", "pod", threads=256)
        self.assertEqual(cmd[:6], ["kubectl", "-n", "ns", "exec", "pod", "--"])
        self.assertEqual((self.value(cmd, "--warmup-s"), self.value(cmd, "--cooldown-s")), ("0", "0"))
        self.assertEqual(float(self.value(cmd, "--duration-s")), e2e.SMOKE_FLUSH_DURATION_S)
        self.assertEqual(float(self.value(cmd, "--rps-scale")), e2e.SMOKE_FLUSH_RPS_SCALE)
        self.assertEqual(self.value(cmd, "--threads"), "256")
        self.assertEqual(self.value(cmd, "--burst-k"), "1.0")
        for absent in ("--single-class", "--include-results", "--output", "--load-segments", "LOADGEN_PLAIN_SUFFIX=-plain"):
            self.assertNotIn(absent, cmd)
        self.assertFalse([a for a in cmd if "ORACLE" in a])

    def test_the_flush_seed_is_no_trace_seed(self):
        seed = int(self.value(e2e.smoke_flush_command("ns", "pod", threads=1), "--seed"))
        self.assertEqual(seed, e2e.SMOKE_FLUSH_SEED)
        self.assertLess(seed, 1 * 100 + 49)

    def test_the_flush_carries_what_the_probe_carries(self):
        for no_slo, table in ((True, ""), (False, json.dumps({"3": 500.0})), (False, "")):
            e2e.NO_SLO_DEADLINES, e2e.SLO_TABLE_JSON = no_slo, table
            probe, flush = self.probe_cmd(), e2e.smoke_flush_command("ns", "pod", threads=1)
            for flag in ("--omit-slo-header", "--fixed-slo-json"):
                self.assertEqual(flag in probe, flag in flush, (no_slo, table, flag))
            if table and not no_slo:
                self.assertEqual(self.value(flush, "--fixed-slo-json"), table)
        e2e.SLACKSCOPE_PLAIN, e2e.SLO_MODE = True, "per_request_oracle"
        probe, flush = self.probe_cmd(), e2e.smoke_flush_command("ns", "pod", threads=1)
        for kv in ("LOADGEN_PLAIN_SUFFIX=-plain", "SLO_MODE=per_request_oracle"):
            self.assertIn(kv, probe)
            self.assertIn(kv, flush)


class FlushRunTest(unittest.TestCase):
    def run_flush(self, fake):
        saved = e2e.subprocess.run
        e2e.subprocess.run = fake
        try:
            return e2e.flush_stale_mesh_connections("k", "ns", "pod", threads=8)
        finally:
            e2e.subprocess.run = saved

    def test_reports_what_the_requests_met(self):
        summary = {"completed_requests": 231, "failure_count": 17, "submitted_requests": 231}
        record = self.run_flush(lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, json.dumps(summary), ""))
        self.assertEqual((record["ok"], record["requests"], record["failed"]), (True, 231, 17))

    def test_never_raises(self):
        def timeout(cmd, **kw):
            raise subprocess.TimeoutExpired(cmd, kw.get("timeout"))
        self.assertEqual(self.run_flush(timeout)["ok"], False)
        record = self.run_flush(lambda cmd, **kw: subprocess.CompletedProcess(cmd, 1, "", "error: pod not found"))
        self.assertFalse(record["ok"])
        self.assertIn("pod not found", record["error"])
        self.assertIn("error", self.run_flush(lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, "[1, 2]", "")))


class WiringTest(unittest.TestCase):
    def test_the_calibration_smoke_uses_the_loop(self):
        src = (HERE / "run_experiment.py").read_text(encoding="utf-8")
        main = src[src.index("def main() -> None:"):]
        self.assertEqual(main.count("probe_until_ok("), 1)
        self.assertEqual(main.count("flush_stale_mesh_connections("), 1)
        self.assertLess(main.index("probe_until_ok("), main.index('artifact_path = calibration_dir / "classifier-artifact.json"'))


if __name__ == "__main__":
    unittest.main()
