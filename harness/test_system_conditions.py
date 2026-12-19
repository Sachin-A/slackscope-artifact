from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run_experiment as e2e

BASE = {
    "slackscope": {"agent": "A=1 B=2", "route": "R=1", "app": "W=5", "system": "SlackScope"},
    "cpu_lr_fcfs": {"agent": "A=9", "route": "R=0", "app": "W=5", "system": "CPU_LR_FCFS"},
}


class SystemConditionsTest(unittest.TestCase):
    def test_no_system_file_keeps_the_conditions(self):
        self.assertEqual(e2e.merged_conditions(BASE, {}), BASE)

    def test_system_file_replaces_and_adds_settings_of_named_conditions_only(self):
        out = e2e.merged_conditions(BASE, {"slackscope": {"agent": "B=3 C=4"}})
        self.assertEqual(out["slackscope"]["agent"], "A=1 B=3 C=4")
        self.assertEqual(out["slackscope"]["route"], "R=1")
        self.assertEqual(out["cpu_lr_fcfs"], BASE["cpu_lr_fcfs"])
        self.assertEqual(BASE["slackscope"]["agent"], "A=1 B=2")

    def test_system_file_may_add_a_condition(self):
        out = e2e.merged_conditions(BASE, {"slackscope_x": {"agent": "A=2", "route": "R=1", "app": "W=5", "system": "SlackScope"}})
        self.assertEqual(out["slackscope_x"]["agent"], "A=2")

    def test_the_system_checkout_supplies_the_file(self):
        with tempfile.TemporaryDirectory() as d:
            base, system = pathlib.Path(d, "conditions.json"), pathlib.Path(d, "system")
            system.mkdir()
            base.write_text(json.dumps(BASE))
            pathlib.Path(system, "conditions.json").write_text(json.dumps({"slackscope": {"agent": "B=7"}}))
            code = "import json, run_experiment as e; print(json.dumps(e.SLACKSCOPE_CONDITIONS))"
            env = dict(os.environ, SLACKSCOPE_CONDITIONS=str(base), SLACKSCOPE_SYSTEM=str(system), PYTHONPATH=str(HERE))
            out = json.loads(subprocess.run([sys.executable, "-B", "-c", code], env=env, check=True, capture_output=True, text=True).stdout)
            self.assertEqual(out["slackscope"]["agent"], "A=1 B=7")
            self.assertEqual(out["cpu_lr_fcfs"], BASE["cpu_lr_fcfs"])


if __name__ == "__main__":
    unittest.main()
