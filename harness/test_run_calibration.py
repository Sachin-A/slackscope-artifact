from __future__ import annotations

import copy
import json
import pathlib
import sys
import unittest
from unittest import mock

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run_experiment as e2e

TESTDATA = e2e.SYSTEM_ROOT / "src" / "core" / "node_agent" / "testdata"


def learned():
    return (json.loads((TESTDATA / "learned_classifier_artifact.json").read_text()),
            json.loads((TESTDATA / "learned_remaining_work.json").read_text()))


@unittest.skipUnless(TESTDATA.is_dir(), f"fetch failed: {TESTDATA}")
class CalibrationPathTest(unittest.TestCase):
    def test_edge_log_passes_only_request_id_and_latency(self):
        summary = {"requests": [
            {"request_id": "a", "latency_ms": 12.5, "ok": True, "class_id": 3, "request_type": "class-3", "slo_ms": 99},
            {"request_id": "b", "latency_ms": 40.0, "ok": False, "class_id": 1},
        ]}
        self.assertEqual(e2e.edge_latency_records(summary), {"a": 12.5})

    def test_learned_artifact_passes_validation(self):
        art, rem = learned()
        out = e2e.validate_artifact(art, rem)
        self.assertEqual(out["template_count"], len(art["templates"]))

    def test_validation_rejects_generator_inputs(self):
        art, rem = learned()
        key = sorted(art["templates"])[0]
        cases = []
        a = copy.deepcopy(art); a["templates"]["class-0"] = a["templates"].pop(key); cases.append((a, rem))
        a = copy.deepcopy(art); a["templates"][key]["zero_queue_p90_ms"] = 100.0; cases.append((a, rem))
        a = copy.deepcopy(art); a["templates"][key]["latency_p90_ms"] = 0.0; cases.append((a, rem))
        r = copy.deepcopy(rem); r["source"] = "deadline_tables.remaining_quantiles_by_template"; cases.append((art, r))
        r = copy.deepcopy(rem)
        r["positions"] = {s: [p for p in rows if p["template"] != key] for s, rows in r["positions"].items()}
        cases.append((art, r))
        for a, r in cases:
            with self.assertRaises(e2e.RunError):
                e2e.validate_artifact(a, r)

    def test_saved_artifact_flags_are_checked_before_touching_the_cluster(self):
        for argv in (["--calibrate-only", "--classifier-artifact", str(TESTDATA / "learned_classifier_artifact.json")],
                     ["--classifier-artifact", "/nonexistent/classifier-artifact.json"],
                     ["--remaining-work-artifact", str(TESTDATA / "learned_remaining_work.json")]):
            with mock.patch.object(sys, "argv", ["run_experiment.py", *argv]), \
                    mock.patch.object(e2e, "run_cmd", side_effect=AssertionError("cluster touched")), \
                    mock.patch.object(e2e, "kubectl", side_effect=AssertionError("cluster touched")):
                with self.assertRaises(e2e.RunError):
                    e2e.main()


if __name__ == "__main__":
    unittest.main()
