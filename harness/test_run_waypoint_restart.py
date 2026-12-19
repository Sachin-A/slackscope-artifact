from __future__ import annotations

import json
import pathlib
import sys
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run_experiment as e2e

NODES = ["knode1", "knode2"]


def pod(name, gateway, ip, ready=True, terminating=False):
    meta = {"name": name, "labels": {e2e.WAYPOINT_LABEL: gateway}}
    if terminating:
        meta["deletionTimestamp"] = "2026-12-18T14:00:00Z"
    return {"metadata": meta, "status": {"podIP": ip, "conditions": [{"type": "Ready", "status": "True" if ready else "False"}]}}


EXPECTED = {"slackscope-waypoint-knode1": 1, "slackscope-waypoint-knode2": 1, e2e.PLAIN_WAYPOINT: 2}


def new_pods():
    return [pod("wp1-new", "slackscope-waypoint-knode1", "10.0.0.1"), pod("wp2-new", "slackscope-waypoint-knode2", "10.0.0.2"),
            pod("plain-a", e2e.PLAIN_WAYPOINT, "10.0.0.3"), pod("plain-b", e2e.PLAIN_WAYPOINT, "10.0.0.4")]


def new_endpoints():
    return {"slackscope-waypoint-knode1": ["10.0.0.1"], "slackscope-waypoint-knode2": ["10.0.0.2"],
            e2e.PLAIN_WAYPOINT: ["10.0.0.4", "10.0.0.3"]}


class ReadinessTest(unittest.TestCase):
    def test_every_waypoint_kind_is_restarted(self):
        self.assertEqual(e2e.waypoint_deploys(NODES), ["slackscope-waypoint-knode1", "slackscope-waypoint-knode2", e2e.PLAIN_WAYPOINT])

    def test_ready_when_only_new_pods_serve(self):
        self.assertEqual(e2e.fresh_waypoints_ready(new_pods(), new_endpoints(), {"wp1-old", "plain-old"}, EXPECTED), [])

    def test_waits_for_the_old_pods_to_go(self):
        pods = new_pods() + [pod("wp1-old", "slackscope-waypoint-knode1", "10.0.0.9", terminating=True)]
        self.assertTrue(e2e.fresh_waypoints_ready(pods, new_endpoints(), {"wp1-old"}, EXPECTED))

    def test_waits_for_every_new_pod_to_be_ready(self):
        pods = new_pods()
        pods[2] = pod("plain-a", e2e.PLAIN_WAYPOINT, "10.0.0.3", ready=False)
        out = e2e.fresh_waypoints_ready(pods, new_endpoints(), set(), EXPECTED)
        self.assertTrue(any(e2e.PLAIN_WAYPOINT in w for w in out), out)
        self.assertTrue(e2e.fresh_waypoints_ready(new_pods()[:3], new_endpoints(), set(), EXPECTED))

    def test_waits_until_the_services_point_at_the_new_pods(self):
        stale = new_endpoints()
        stale["slackscope-waypoint-knode2"] = ["10.0.0.9"]
        out = e2e.fresh_waypoints_ready(new_pods(), stale, set(), EXPECTED)
        self.assertEqual(len(out), 1)
        self.assertIn("slackscope-waypoint-knode2", out[0])
        missing = new_endpoints()
        del missing[e2e.PLAIN_WAYPOINT]
        self.assertTrue(e2e.fresh_waypoints_ready(new_pods(), missing, set(), EXPECTED))


class FakeCluster:

    def __init__(self, serve_after_restart=True):
        self.calls: list[tuple[str, ...]] = []
        self.restarted = False
        self.serve = serve_after_restart

    def kubectl(self, kubeconfig, *args, check=True, input_text=None):
        self.calls.append(tuple(args))
        if "restart" in args:
            self.restarted = True

    def kubectl_json(self, kubeconfig, *args):
        self.calls.append(("json",) + tuple(args))
        if args[-1] == f"deploy/{e2e.PLAIN_WAYPOINT}":
            return {"spec": {"replicas": 2}}
        if "pods" in args:
            if not self.restarted:
                return {"items": [pod("wp1-old", "slackscope-waypoint-knode1", "10.0.0.8"), pod("wp2-old", "slackscope-waypoint-knode2", "10.0.0.9")]}
            return {"items": new_pods() if self.serve else []}
        if "endpoints" in args:
            eps = new_endpoints() if self.restarted and self.serve else {}
            return {"items": [{"metadata": {"name": k}, "subsets": [{"addresses": [{"ip": ip} for ip in v]}]} for k, v in eps.items()]
                    + [{"metadata": {"name": "svc-00-e01-r0"}, "subsets": [{"addresses": [{"ip": "10.1.0.1"}]}]}]}
        raise AssertionError(args)


class RestartTest(unittest.TestCase):
    def run_restart(self, cluster, timeout_s=300.0):
        saved = (e2e.kubectl, e2e.kubectl_json, e2e.log, e2e.time.sleep)
        e2e.kubectl, e2e.kubectl_json, e2e.log, e2e.time.sleep = cluster.kubectl, cluster.kubectl_json, (lambda m: None), (lambda s: None)
        try:
            return e2e.restart_waypoints("k", "ns", NODES, timeout_s=timeout_s)
        finally:
            e2e.kubectl, e2e.kubectl_json, e2e.log, e2e.time.sleep = saved

    def test_restarts_both_kinds_and_waits_for_them(self):
        cluster = FakeCluster()
        record = self.run_restart(cluster)
        restarts = [c for c in cluster.calls if "restart" in c]
        self.assertEqual(len(restarts), 1)
        self.assertEqual(sorted(restarts[0][restarts[0].index("restart") + 1:]),
                         sorted(f"deploy/{n}" for n in e2e.waypoint_deploys(NODES)))
        statuses = [c[c.index("status") + 1] for c in cluster.calls if "status" in c]
        self.assertEqual(sorted(statuses), sorted(f"deploy/{n}" for n in e2e.waypoint_deploys(NODES)))
        self.assertEqual(record["replaced_pods"], 2)
        self.assertEqual(record["waypoints"], e2e.waypoint_deploys(NODES))
        self.assertEqual(e2e.LAST_WAYPOINT_RESTART, record)

    def test_a_waypoint_that_never_serves_fails_the_run(self):
        with self.assertRaises(e2e.RunError):
            self.run_restart(FakeCluster(serve_after_restart=False), timeout_s=-1.0)


class SetModesTest(unittest.TestCase):

    def run_set_modes(self, switch, scheduler_mode="slackscope_reqdl_sl", lb_mode="fmarg", calibration=False):
        order: list[str] = []
        names = ("patch_app_cpu_limits", "require_node_proxy", "kubectl", "agent_address", "rollout_wait_all", "restart_waypoints",
                 "wait_for_ready_endpoints")
        saved = {n: getattr(e2e, n) for n in names}
        saved_switch = e2e.RESTART_WAYPOINTS
        e2e.patch_app_cpu_limits = lambda *a, **k: order.append("cpu_limits")
        e2e.require_node_proxy = lambda *a, **k: None
        e2e.kubectl = lambda kubeconfig, *args, **k: order.append("restart " + args[-1] if "restart" in args else "kubectl")
        e2e.agent_address = lambda kubeconfig, namespace, node: f"{node}:18080"
        e2e.rollout_wait_all = lambda *a, **k: order.append("rollout_wait_all")
        e2e.restart_waypoints = lambda *a, **k: order.append("restart_waypoints")
        e2e.wait_for_ready_endpoints = lambda *a, **k: order.append("wait_for_ready_endpoints")
        e2e.RESTART_WAYPOINTS = switch
        try:
            e2e.set_modes("k", "ns", worker_nodes=NODES, app_deploys=["svc-00-e01-r0"], scheduler_mode=scheduler_mode,
                          lb_mode=lb_mode, calibration=calibration)
        finally:
            for n, f in saved.items():
                setattr(e2e, n, f)
            e2e.RESTART_WAYPOINTS = saved_switch
        return order

    def test_off_by_default_and_unchanged_when_off(self):
        self.assertFalse(e2e.RESTART_WAYPOINTS)
        self.assertNotIn("restart_waypoints", self.run_set_modes(False))

    def test_on_after_the_pods_and_before_the_settle_in_every_arm(self):
        for mode, lb, calib in (("slackscope_reqdl_sl", "fmarg", False), ("fcfs", "llr", False), ("sjf", "llr", False),
                                ("fcfs_node", "lr", True)):
            order = self.run_set_modes(True, mode, lb, calib)
            self.assertEqual(order.count("restart_waypoints"), 1, (mode, order))
            i = order.index("restart_waypoints")
            self.assertEqual(order[i - 1], "rollout_wait_all")
            self.assertEqual(order[i + 1], "wait_for_ready_endpoints")
            self.assertLess(order.index("restart deploy/svc-00-e01-r0"), i)

    def test_recorded_with_each_phase_only_when_on(self):
        src = (HERE / "run_experiment.py").read_text(encoding="utf-8")
        self.assertIn('**({"waypoint_restart": dict(LAST_WAYPOINT_RESTART)} if RESTART_WAYPOINTS else {}),', src)


if __name__ == "__main__":
    unittest.main()
