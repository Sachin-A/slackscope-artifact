from __future__ import annotations

import json
import pathlib
import sys
import unittest

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(ROOT / "harness"))
import run_experiment as e2e
import loadgen as live


def failure(i):
    return {"request_id": f"r{i}", "ok": False, "shed": False, "status": 0, "error": "timed out"}


class ErrorRateTest(unittest.TestCase):
    def test_load_generator_counts_every_failure(self):
        measured = [failure(i) for i in range(400)] + [{"request_id": "s", "ok": False, "shed": True}] + \
                   [{"request_id": f"ok{i}", "ok": True, "shed": False} for i in range(600)]
        out = live.failure_summary(measured)
        self.assertEqual(out["failure_count"], 400)
        self.assertEqual(len(out["failures"]), 50)

    def summary(self, measured, errors):
        return {"submitted_requests": measured, "completed_requests": measured, "measured_requests": measured,
                "failure_count": errors, "failures": [failure(i) for i in range(min(errors, 50))]}

    def test_an_error_rate_never_aborts_the_point(self):
        record = e2e.validate_measured_phase(self.summary(1000, 100), [], label="arm")
        self.assertTrue(record["flagged"])
        self.assertEqual(record["error_count"], 100)
        self.assertAlmostEqual(record["error_rate"], 0.1)
        self.assertEqual(record["invalid_reasons"], [])

    def test_high_load_errors_are_counted_past_the_sample(self):
        record = e2e.validate_measured_phase(self.summary(20000, 1000), [], label="arm")
        self.assertEqual(record["error_count"], 1000)
        self.assertTrue(record["flagged"])

    def test_no_measured_requests_is_an_invalid_phase_not_an_abort(self):
        record = e2e.validate_measured_phase({"submitted_requests": 0, "completed_requests": 0, "measured_requests": 0}, [],
                                             label="arm")
        self.assertTrue(record["invalid_reasons"])

    def test_completion_marker(self):
        record = e2e.validate_measured_phase(self.summary(1000, 3), [], label="arm")
        marker = e2e.phase_completion({"harness_validity": {"valid": True, "reasons": []}}, record)
        self.assertEqual((marker["complete"], marker["valid"], marker["flagged"]), (True, True, False))
        bad = e2e.phase_completion({"harness_validity": {"valid": False, "reasons": ["send lateness"]}}, record)
        self.assertFalse(bad["valid"])
        self.assertIn("send lateness", bad["invalid_reasons"])


class SettingsCheckTest(unittest.TestCase):
    def setUp(self):
        self.saved = (e2e.SLACKSCOPE_ORACLE_TYPE, e2e.SLACKSCOPE_ORACLE_WORK)
        e2e.SLACKSCOPE_ORACLE_TYPE = e2e.SLACKSCOPE_ORACLE_WORK = False

    def tearDown(self):
        e2e.SLACKSCOPE_ORACLE_TYPE, e2e.SLACKSCOPE_ORACLE_WORK = self.saved

    def agent(self, **extra):
        env = {"AGENT_SCHEDULER_MODE": "slackscope_reqdl", "AGENT_NODE_QUEUE_LIMIT": "20", "AGENT_SERVICE_QUEUE_LIMIT": "0"}
        env.update(extra)
        return {"knode1": env}

    def test_the_agents_embedded_router_oracle_is_checked(self):
        out = e2e.check_arm_settings("slackscope_reqdl_sl", {}, self.agent(ROUTE_ORACLE_REQUEST_TYPE="true"))
        self.assertTrue(any("ROUTE_ORACLE_REQUEST_TYPE" in v for v in out), out)
        self.assertEqual(e2e.check_arm_settings("slackscope_reqdl_sl", {"oracle": "type"}, self.agent(ROUTE_ORACLE_REQUEST_TYPE="true")), [])

    def test_another_queue_bound_needs_a_declared_study(self):
        env = self.agent(AGENT_NODE_QUEUE_LIMIT="10")
        out = e2e.check_arm_settings("slackscope_reqdl_sl", {"queue_bound": 10}, env)
        self.assertTrue(any("queue_bound_study" in v for v in out), out)
        self.assertEqual(e2e.check_arm_settings("slackscope_reqdl_sl", {"queue_bound": 10, "queue_bound_study": True}, env), [])


class SmokeProbeTest(unittest.TestCase):
    def capture(self):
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

    def test_probes_carry_no_deadline_when_the_phases_carry_none(self):
        saved = e2e.NO_SLO_DEADLINES
        e2e.NO_SLO_DEADLINES = True
        try:
            self.assertIn("--omit-slo-header", self.capture())
        finally:
            e2e.NO_SLO_DEADLINES = saved

    def test_probes_use_the_phases_slo_table(self):
        saved = (e2e.NO_SLO_DEADLINES, e2e.SLO_TABLE_JSON)
        e2e.NO_SLO_DEADLINES, e2e.SLO_TABLE_JSON = False, json.dumps({"3": 500.0})
        try:
            cmd = self.capture()
            self.assertIn("--fixed-slo-json", cmd)
            self.assertNotIn("--omit-slo-header", cmd)
        finally:
            e2e.NO_SLO_DEADLINES, e2e.SLO_TABLE_JSON = saved


if __name__ == "__main__":
    unittest.main()
