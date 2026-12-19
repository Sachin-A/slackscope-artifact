from __future__ import annotations

import json
import os
import pathlib
import sys
import tempfile
import types
import unittest

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(ROOT))
import run_experiment as e2e
import score as score
from src.core.service_placement import learned_placement as LP
import nodes as live_nodes

NS = "experiment-application"


def fake_cluster(workers, loadgen="kmaster", *, drop_agent=None):
    plan = {"svc-a": [{"host": "svc-a", "node": workers[0]}],
            "svc-b": [{"host": "svc-b-r0", "node": workers[0]}, {"host": "svc-b-r1", "node": workers[-1]}]}
    runtime_cfg = {"runtime_metadata": {"worker_nodes": list(workers)}, "placement": {"service_plan": plan}}
    ready = {"conditions": [{"type": "Ready", "status": "True"}]}
    nodes = {"items": [{"metadata": {"name": n}, "status": ready} for n in [loadgen, *workers]]}

    def pod(name, node, labels):
        return {"metadata": {"name": name, "labels": labels}, "spec": {"nodeName": node, "containers": [{"name": "c", "env": []}]},
                "status": {"phase": "Running"}}

    pods = [pod(f"route-service-{i}", n, {"app": "route-service", "experiment": "slackscope-eval"})
            for i, n in enumerate([loadgen, *workers])]
    pods += [pod(f"slack-node-agent-{n}-5d9f-x{i}", n, {"app": "slack-node-agent", "experiment": "slackscope-eval"})
             for i, n in enumerate(workers) if n != drop_agent]
    pods += [pod(f"slackscope-waypoint-{n}-77c-y{i}", n, {"app": "waypoint-proxy"}) for i, n in enumerate(workers)]
    pods += [pod(f"{r['host']}-abc-z", r["node"], {"app": s, "experiment": "slackscope-eval"}) for s, reps in plan.items() for r in reps]

    def svc(name, waypoint=""):
        return {"metadata": {"name": name, "labels": {"istio.io/use-waypoint": waypoint} if waypoint else {}}}

    services = [svc(f"slack-node-agent-{n}", f"slackscope-waypoint-{n}") for n in workers]
    services += [svc("svc-a", f"slackscope-waypoint-{workers[0]}"), svc("svc-b"),
                 svc("svc-b-r0", f"slackscope-waypoint-{workers[0]}"), svc("svc-b-r1", f"slackscope-waypoint-{workers[-1]}")]
    wasm = {"spec": {"url": "http://slackscope-wasm-http.x/plugin.wasm", "sha256": "SHA",
                     "targetRefs": [{"name": f"slackscope-waypoint-{n}"} for n in workers]}}
    return runtime_cfg, {"nodes": nodes, "pods": {"items": pods}, "svc": {"items": services}, "wasm": json.dumps(wasm)}


class HarnessWorkers(unittest.TestCase):
    def setUp(self):
        self.saved = (e2e.kubectl, e2e.kubectl_json, e2e.save_cluster_snapshot, e2e.sha256_file, e2e.LOADGEN_NODE)

    def tearDown(self):
        e2e.kubectl, e2e.kubectl_json, e2e.save_cluster_snapshot, e2e.sha256_file, e2e.LOADGEN_NODE = self.saved

    def install(self, objects):
        def kubectl_json(_kubeconfig, *args):
            if args[-2:] == ("get", "nodes"):
                return objects["nodes"]
            if args[-2:] == ("get", "pods"):
                return objects["pods"]
            if args[-2:] == ("get", "svc"):
                return objects["svc"]
            raise AssertionError(args)
        e2e.kubectl_json = kubectl_json
        e2e.kubectl = lambda _kubeconfig, *args, **kw: types.SimpleNamespace(stdout=objects["wasm"])
        e2e.save_cluster_snapshot = lambda *a, **k: None
        e2e.sha256_file = lambda _path: "SHA"

    def preflight(self, runtime_cfg):
        with tempfile.TemporaryDirectory() as tmp:
            e2e.preflight_checks("kc", NS, pathlib.Path(tmp), runtime_cfg=runtime_cfg)

    def test_preflight_and_settings_check_on_the_default_cluster_four_knodes_and_other_names(self):
        for workers, loadgen in (([f"knode{i}" for i in range(1, 11)], "kmaster"), ([f"knode{i}" for i in range(1, 5)], "kmaster"),
                                 (["worker-a", "worker-b", "worker-c"], "cp-0")):
            with self.subTest(workers=workers):
                e2e.LOADGEN_NODE = loadgen
                runtime_cfg, objects = fake_cluster(workers, loadgen)
                self.install(objects)
                self.preflight(runtime_cfg)
                observed_env = e2e.collect_experiment_env("kc", NS, workers)
                self.assertEqual(sorted(observed_env["agents"]), sorted(workers))
                self.assertEqual(len(observed_env["app_pods"]), 3)

    def test_a_missing_agent_or_a_wrong_load_generator_node_is_refused(self):
        workers = ["worker-a", "worker-b", "worker-c"]
        runtime_cfg, objects = fake_cluster(workers, "cp-0", drop_agent="worker-b")
        self.install(objects)
        e2e.LOADGEN_NODE = "cp-0"
        with self.assertRaisesRegex(e2e.RunError, "node-agent pods"):
            self.preflight(runtime_cfg)
        with self.assertRaisesRegex(e2e.RunError, "no running node agent on \\['worker-b'\\]"):
            e2e.collect_experiment_env("kc", NS, workers)
        runtime_cfg, objects = fake_cluster(workers, "cp-0")
        self.install(objects)
        e2e.LOADGEN_NODE = "kmaster"
        with self.assertRaisesRegex(e2e.RunError, "missing node kmaster"):
            self.preflight(runtime_cfg)

    def test_agents_of_nodes_outside_the_deployment_are_not_its_agents(self):
        runtime_cfg, objects = fake_cluster([f"knode{i}" for i in range(1, 11)])
        self.install(objects)
        observed_env = e2e.collect_experiment_env("kc", NS, [f"knode{i}" for i in range(1, 5)])
        self.assertEqual(sorted(observed_env["agents"]), [f"knode{i}" for i in range(1, 5)])


class WorkerNames(unittest.TestCase):
    NODES = {"items": [
        {"metadata": {"name": n, "labels": lab}, "spec": spec, "status": {"conditions": [{"type": "Ready", "status": st}]}}
        for n, lab, spec, st in (
            ("kmaster", {"node-role.kubernetes.io/control-plane": ""}, {}, "True"),
            ("knode10", {}, {}, "True"), ("knode2", {}, {}, "True"), ("knode1", {}, {}, "True"),
            ("knode3", {}, {"unschedulable": True}, "True"), ("knode4", {}, {}, "False"),
            ("knode5", {}, {"taints": [{"key": "x", "effect": "NoSchedule"}]}, "True"), ("knode6", {}, {}, "True"))]}

    def test_default_is_the_paper_cluster(self):
        self.assertEqual(live_nodes.worker_nodes({}), [f"knode{i}" for i in range(1, 11)])
        self.assertEqual(live_nodes.worker_nodes({"SLACKSCOPE_NODE_COUNT": "4"}), ["knode1", "knode2", "knode3", "knode4"])
        self.assertEqual(live_nodes.loadgen_node({}), "kmaster")

    def test_names_and_discovery(self):
        self.assertEqual(live_nodes.worker_nodes({"SLACKSCOPE_WORKER_NODES": "w-a, w-b w-c"}), ["w-a", "w-b", "w-c"])
        found = live_nodes.worker_nodes({"SLACKSCOPE_WORKER_NODES": "discover"}, nodes_json=self.NODES)
        self.assertEqual(found, ["knode1", "knode2", "knode6", "knode10"])
        self.assertEqual(live_nodes.worker_nodes({"SLACKSCOPE_WORKER_NODES": "discover", "SLACKSCOPE_NODE_COUNT": "2"},
                                                 nodes_json=self.NODES), ["knode1", "knode2"])

    def test_unusable_names_are_refused(self):
        for env in ({"SLACKSCOPE_WORKER_NODES": "node-1.cluster.example"}, {"SLACKSCOPE_WORKER_NODES": "plain"},
                    {"SLACKSCOPE_WORKER_NODES": "a a"}, {"SLACKSCOPE_WORKER_NODES": "kmaster b"},
                    {"SLACKSCOPE_WORKER_NODES": "a b", "SLACKSCOPE_NODE_COUNT": "3"},
                    {"SLACKSCOPE_WORKER_NODES": "discover", "SLACKSCOPE_NODE_COUNT": "9"}, {"SLACKSCOPE_NODE_COUNT": "0"}):
            with self.subTest(env=env), self.assertRaises(ValueError):
                live_nodes.worker_nodes(env, nodes_json=self.NODES)


class ScorerSettings(unittest.TestCase):
    def point(self, tmp, workers, rate):
        p = pathlib.Path(tmp) / f"w{len(workers)}"
        p.mkdir()
        (p / "manifest.txt").write_text("workload=100\nrepetition=11\nplacement=k8s_default\nload=0.6\nk=0.1\ntarget=2.0\n")
        (p / "final_summary.json").write_text(json.dumps({"operating_point": {}, "runtime_metadata": {
            "worker_nodes": workers, "total_rps": rate}}))
        return p

    def test_a_small_cluster_is_its_own_setting_with_its_own_rate(self):
        with tempfile.TemporaryDirectory() as tmp:
            paper, _ = score.point_meta(self.point(tmp, [f"knode{i}" for i in range(1, 11)], 90.36))
            small, _ = score.point_meta(self.point(tmp, ["knode1", "knode2", "knode3", "knode4"], 36.144))
        self.assertEqual(paper["knobs"], "{}")
        self.assertEqual(json.loads(small["knobs"]), {"workers": 4, "base_rps": 36.144})
        row = lambda m: dict(m, k=0.1, target=2.0)
        self.assertNotEqual(score.setting_of(row(paper)), score.setting_of(row(small)))
        self.assertEqual(score.base_rps(score.setting_of(row(paper))), 90.36)
        self.assertEqual(score.base_rps(score.setting_of(row(small))), 36.144)


class PlatformRequests(unittest.TestCase):
    def test_paper_table_for_its_workers_and_the_largest_entry_elsewhere(self):
        paper = [f"knode{i}" for i in range(1, 11)]
        self.assertEqual(LP.default_platform_requests(paper), LP.PLATFORM_REQUESTS)
        self.assertEqual(LP.default_platform_requests(paper[:4]), {n: 1.75 for n in paper[:4]})

    def test_cluster_requests_count_everything_but_the_application(self):
        def pod(ns, node, cpu, labels, phase="Running"):
            return {"metadata": {"namespace": ns, "labels": labels}, "spec": {"nodeName": node, "containers": [
                {"resources": {"requests": {"cpu": cpu}}}]}, "status": {"phase": phase}}
        app = {"app": "svc-a", "experiment": "slackscope-eval"}
        pods = {"items": [pod(NS, "knode1", "300m", {"app": "slack-node-agent", "experiment": "slackscope-eval"}),
                          pod(NS, "knode1", "100m", {"gateway.networking.k8s.io/gateway-name": "slackscope-waypoint-knode1"}),
                          pod("istio-system", "knode1", "500m", {"app": "istiod"}), pod("kube-system", "knode2", "0.25", {}),
                          pod(NS, "knode1", "1200m", app), pod(NS, "knode2", "700m", app),
                          pod("kube-system", "knode2", "1", {}, phase="Succeeded"), pod("kube-system", "kmaster", "1", {})]}
        self.assertEqual(LP.cluster_platform_requests(["knode1", "knode2"], pods), {"knode1": 0.9, "knode2": 0.25})


if __name__ == "__main__":
    unittest.main()
