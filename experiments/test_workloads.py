import hashlib
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

REPO = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "harness"))
import workloads as W

SYSTEM = pathlib.Path(os.environ.get("SLACKSCOPE_SYSTEM") or (REPO / "slackscope"))
GENERATOR = REPO / "harness/generate_manifests.py"
DEPLOY_ENV = {
    "SLACKSCOPE_PLACEMENT_ALGORITHM": "k8s_default", "SLACKSCOPE_PROVISION_FILL": "0.75", "SLACKSCOPE_MIN_REPLICAS": "2",
    "SLACKSCOPE_MAX_REPLICAS": "8", "SLACKSCOPE_SINGLE_COPY_BELOW": "0.2", "SLACKSCOPE_APP_REQUEST_SCALE": "0.6",
    "SLACKSCOPE_APP_IMAGE": "a:1", "SLACKSCOPE_NODE_AGENT_IMAGE": "n:1", "SLACKSCOPE_TRACE_IMAGE": "t:1",
    "SLACKSCOPE_ROUTE_IMAGE": "r:1",
}


def render(env_extra, out_dir):
    env = {k: v for k, v in os.environ.items() if not k.startswith("SLACKSCOPE_")}
    env.update(DEPLOY_ENV, MPLCONFIGDIR=out_dir, SLACKSCOPE_SYSTEM=str(SYSTEM), **env_extra)
    out = os.path.join(out_dir, "manifest.yaml")
    subprocess.run([sys.executable, "-B", str(GENERATOR), "--output", out, "--bundle-out", os.path.join(out_dir, "bundle.json")],
                   env=env, check=True, capture_output=True, text=True)
    return hashlib.sha256(pathlib.Path(out).read_bytes()).hexdigest()


class WorkloadFiles(unittest.TestCase):
    def test_default_is_the_papers_set(self):
        d = W.load_set(REPO / "workloads/default.json")
        self.assertEqual([w["seed"] for w in d["workloads"]], [67, 68, 69])
        self.assertEqual((d["generator"], d["alpha"], d["base_rps"], d["burst_k"]), ("alibaba_v2", 1.5, 90.36, 0.1))
        self.assertTrue(all(not w.get("knobs") for w in d["workloads"]))

    def test_structural_variants_are_the_papers_levels(self):
        path = REPO / "workloads/structural.json"
        self.assertEqual(" ".join(W.variant_tokens(path)),
                         "depth:3 depth:5 mix:serial:0.6/0.2/0.2 mix:mixed:0.2/0.6/0.2 mix:parallel:0.2/0.2/0.6 slackable:0.6 "
                         "slackable:0.9 slackable:1.0 contrast:0.05 contrast:0.25 contrast:0.4")

    def test_deploy_env(self):
        env = dict(W.deploy_env(REPO / "workloads/default.json", 68, environ={}))
        self.assertEqual(env, {"SLACKSCOPE_SEED": "68", "SLACKSCOPE_WORKLOAD_GENERATOR": "alibaba_v2",
                               "WORKLOAD_BASE_RPS": "90.36", "SLACKSCOPE_BURST_K": "0.1"})

    def test_rejects_what_the_generator_cannot_do(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            base = json.loads((REPO / "workloads/default.json").read_text())
            for change in ({"generator": "other"}, {"class_mix": "urgent_deferrable"}, {"workloads": [{"seed": 1, "knobs": {"x": 1}}]},
                           {"workloads": [{"seed": 1, "alpha": 2.0}]}, {"extra": 1}):
                p = os.path.join(tmp, "w.json")
                pathlib.Path(p).write_text(json.dumps(dict(base, **change)))
                with self.assertRaises(SystemExit):
                    W.load_set(p)
            with self.assertRaises(SystemExit):
                W.deploy_env(REPO / "workloads/default.json", 99, environ={})


@unittest.skipUnless((SYSTEM / "src/core/service_placement").is_dir(), f"fetch failed: {SYSTEM / 'src/core/service_placement'}")
class RenderedManifests(unittest.TestCase):
    def test_default_set_renders_the_papers_workload(self):
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
            from_env = render({"SLACKSCOPE_SEED": "67", "SLACKSCOPE_TOTAL_RPS": "90.36", "SLACKSCOPE_BURST_K": "0.1"}, a)
            env = dict(W.deploy_env(REPO / "workloads/default.json", 67, environ={}))
            env["SLACKSCOPE_TOTAL_RPS"] = env.pop("WORKLOAD_BASE_RPS")
            from_set = render(env, b)
        self.assertEqual(from_set, from_env)


if __name__ == "__main__":
    unittest.main()
