from __future__ import annotations

import json
import os
import pathlib
import sys
import tempfile
import unittest

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent
FINAL = ROOT / "harness/conditions.json"
sys.path.insert(0, str(HERE))
import run_experiment as e2e

ADDR = {"knode1": "a1:8080", "knode2": "a2:8080"}


class Base(unittest.TestCase):
    def setUp(self):
        self.saved = (e2e.SLACKSCOPE_CONDITIONS, e2e.NO_SLO_DEADLINES, e2e.SLACKSCOPE_AGENT_ENV, e2e.SLACKSCOPE_ROUTE_ENV, e2e.SLACKSCOPE_APP_ENV, e2e.SLACKSCOPE_PLAIN,
                      e2e.SLACKSCOPE_ORACLE_TYPE, e2e.SLACKSCOPE_ORACLE_WORK)
        e2e.SLACKSCOPE_CONDITIONS = json.load(open(FINAL))
        e2e.NO_SLO_DEADLINES = True
        e2e.SLACKSCOPE_ORACLE_TYPE = e2e.SLACKSCOPE_ORACLE_WORK = False

    def tearDown(self):
        (e2e.SLACKSCOPE_CONDITIONS, e2e.NO_SLO_DEADLINES, e2e.SLACKSCOPE_AGENT_ENV, e2e.SLACKSCOPE_ROUTE_ENV, e2e.SLACKSCOPE_APP_ENV, e2e.SLACKSCOPE_PLAIN,
         e2e.SLACKSCOPE_ORACLE_TYPE, e2e.SLACKSCOPE_ORACLE_WORK) = self.saved

    def phases(self, *tokens):
        return e2e.parse_phase_specs(list(tokens))


class FinalConditionsTest(Base):
    def test_every_system_of_the_plan_passes(self):
        phases = self.phases(*[c["phase"] for c in e2e.SLACKSCOPE_CONDITIONS.values()])
        self.assertEqual(len(phases), 31)
        self.assertEqual({k: v for k, v in e2e.static_condition_check(phases).items() if v}, {})

    def test_systems_named_and_queues_declared(self):
        names = {c["system"] for c in e2e.SLACKSCOPE_CONDITIONS.values()}
        for system in ("Istio", "CPU_LR_FCFS", "CPU_LR_SJF", "CPU_LR_TailClipper", "CPU_LR_Cameo", "CPU_LR_GrandSLAm",
                       "CPU_LR_Fifer", "SlackScope", "SlackScope, oracle DAG", "SlackScope, no call graph", "Node FCFS"):
            self.assertIn(system, names)
        baselines = {c["agent"] for k, c in e2e.SLACKSCOPE_CONDITIONS.items() if k.startswith("cpu_lr_") and not c.get("queue_bound_study")}
        self.assertEqual(len(baselines), 1, "every baseline runs the same agent environment")


    def test_slackscope_runs_the_papers_minimum_slack_rule_by_default(self):
        self.assertEqual([k for k, c in e2e.SLACKSCOPE_CONDITIONS.items() if "AGENT_AMBIGUOUS_DEADLINE" in c["agent"]], [])

    def test_derived_deadline_needs_an_alpha(self):
        e2e.NO_SLO_DEADLINES = False
        out = e2e.static_condition_check(self.phases("grandslam:llr@cpu_lr_grandslam", "fifer:llr@cpu_lr_fifer", "sjf:llr@cpu_lr_sjf"))
        self.assertTrue(out["grandslam_llr-cpu_lr_grandslam"] and out["fifer_llr-cpu_lr_fifer"])
        self.assertEqual(out["sjf_llr-cpu_lr_sjf"], [])


class Figure7Test(Base):
    FIG7_LINES = {"CPU_LR_FCFS", "node FCFS", "CPU_LR_Slack", "CPU_SA_Slack", "SlackScope", "SlackScope, oracle DAG",
                   "SlackScope, empty DAG"}

    def planned(self, key):
        phase = self.phases(e2e.SLACKSCOPE_CONDITIONS[key]["phase"])[0]
        e2e.apply_condition(key)
        env = e2e.agent_settings(phase.scheduler_mode, "n", {"n": "agent:8080"})
        env.update(kv.split("=", 1) for kv in e2e.agent_wiring_env(e2e.route_mode_name(phase.lb_mode), ""))
        return phase, env

    def diff(self, base, new):
        (pa, a), (pb, b) = self.planned(base), self.planned(new)
        return ((pa.scheduler_mode, pa.lb_mode), (pb.scheduler_mode, pb.lb_mode)), {k: (a.get(k), b.get(k)) for k in set(a) | set(b) if a.get(k) != b.get(k)}

    def same_condition_except(self, base, new, *parts):
        a, b = e2e.SLACKSCOPE_CONDITIONS[base], e2e.SLACKSCOPE_CONDITIONS[new]
        for part in ("agent", "route", "app", "queue", "placement"):
            if part not in parts:
                self.assertEqual(a[part], b[part], f"{new} vs {base}: {part}")
        self.assertEqual(b["base"], base)

    def test_fmarg_routers_use_the_reuse_limit(self):
        fmarg = [k for k, c in e2e.SLACKSCOPE_CONDITIONS.items() if ":fmarg@" in c["phase"]]
        self.assertTrue(fmarg)
        for key in fmarg:
            self.assertIn("ROUTE_FMARG_REUSE=1", e2e.SLACKSCOPE_CONDITIONS[key]["route"].split(), key)
            _, env = self.planned(key)
            self.assertEqual(env.get("ROUTE_FMARG_REUSE"), "1", key)

    def test_labels_are_the_papers_legend(self):
        self.assertEqual({c["fig7"] for c in e2e.SLACKSCOPE_CONDITIONS.values() if "fig7" in c}, self.FIG7_LINES)

    def test_node_fcfs_is_cpu_lr_slack_in_arrival_order(self):
        self.same_condition_except("scheduling_only", "fig7_node_fcfs")
        modes, d = self.diff("scheduling_only", "fig7_node_fcfs")
        self.assertEqual(modes, (("slackscope_reqdl_sl", "llr"), ("fcfs_node", "llr")))
        self.assertEqual(d, {"AGENT_SCHEDULER_MODE": ("slackscope_reqdl", "fcfs_node"), "AGENT_SLACK_LAST": ("true", "false")})

    def test_cpu_sa_slack_is_slackscope_on_kubernetes_placement_without_the_deadline_term(self):
        self.same_condition_except("no_placement", "fig7_sa_slack", "route")
        a, b = e2e.SLACKSCOPE_CONDITIONS["no_placement"]["route"].split(), e2e.SLACKSCOPE_CONDITIONS["fig7_sa_slack"]["route"].split()
        self.assertEqual(set(a) ^ set(b), {"ROUTE_MARGINAL_DEADLINE_TERM=false"})
        modes, d = self.diff("no_placement", "fig7_sa_slack")
        self.assertEqual(modes[0], modes[1])
        self.assertEqual(d, {"ROUTE_MARGINAL_DEADLINE_TERM": (None, "false")})

    def test_load_balancing_only_is_cpu_lr_fcfs_with_slackscopes_router(self):
        self.same_condition_except("cpu_lr_fcfs", "fig7_lb_only")
        modes, d = self.diff("cpu_lr_fcfs", "fig7_lb_only")
        self.assertEqual(modes, (("fcfs", "llr"), ("fcfs", "fmarg")))
        self.assertEqual(d, {"ROUTE_MODE": ("local_least_requests", "marginal_deadline")})

    def test_node_queue_load_balancing_only_is_node_fcfs_with_slackscopes_router(self):
        self.same_condition_except("fig7_node_fcfs", "node_fcfs")
        modes, d = self.diff("fig7_node_fcfs", "node_fcfs")
        self.assertEqual(modes, (("fcfs_node", "llr"), ("fcfs_node", "fmarg")))
        self.assertEqual(d, {"ROUTE_MODE": ("local_least_requests", "marginal_deadline")})

    def test_placement_only_is_cpu_lr_fcfs_on_the_learned_deployment(self):
        self.same_condition_except("cpu_lr_fcfs", "fig7_placement_only", "placement")
        self.assertEqual((e2e.SLACKSCOPE_CONDITIONS["cpu_lr_fcfs"]["placement"], e2e.SLACKSCOPE_CONDITIONS["fig7_placement_only"]["placement"]),
                         ("k8s_default", "learned"))
        modes, d = self.diff("cpu_lr_fcfs", "fig7_placement_only")
        self.assertEqual((modes, d), ((("fcfs", "llr"), ("fcfs", "llr")), {}))

    def test_deadline_term_switch_is_guarded_both_ways(self):
        env = {"AGENT_SCHEDULER_MODE": "slackscope_reqdl", "AGENT_NODE_QUEUE_LIMIT": "20", "AGENT_SERVICE_QUEUE_LIMIT": "0"}
        sa, ss = e2e.SLACKSCOPE_CONDITIONS["fig7_sa_slack"], e2e.SLACKSCOPE_CONDITIONS["no_placement"]
        self.assertEqual(e2e.check_arm_settings("slackscope_reqdl_sl", sa, {"k": dict(env, ROUTE_MARGINAL_DEADLINE_TERM="false")}), [])
        self.assertTrue(e2e.check_arm_settings("slackscope_reqdl_sl", sa, {"k": env}))
        self.assertEqual(e2e.check_arm_settings("slackscope_reqdl_sl", ss, {"k": env}), [])
        self.assertTrue(e2e.check_arm_settings("slackscope_reqdl_sl", ss, {"k": dict(env, ROUTE_MARGINAL_DEADLINE_TERM="false")}))
        e2e.apply_condition("no_placement")
        self.assertIn("ROUTE_MARGINAL_DEADLINE_TERM-", e2e.unset_condition_keys("route", e2e.SLACKSCOPE_ROUTE_ENV))


class EqualBufferTest(Base):

    def setUp(self):
        super().setUp()
        self.saved_pods = dict(e2e.NODE_APP_PODS)
        e2e.NODE_APP_PODS.clear()
        e2e.NODE_APP_PODS.update(e2e.node_app_pods({"s1": [{"node": "knode1"}, {"node": "knode2"}], "s2": [{"node": "knode1"}, {"node": "knode2"}],
                                                     "s3": [{"node": "knode1"}]}))

    def tearDown(self):
        e2e.NODE_APP_PODS.clear()
        e2e.NODE_APP_PODS.update(self.saved_pods)
        e2e.apply_condition("")
        super().tearDown()




class NodeFcfsTest(Base):
    def test_node_fcfs_is_slackscopes_machinery_in_arrival_order(self):
        env = dict(kv.split("=", 1) for kv in e2e.shedding_env("fcfs_node", "knode1", ADDR))
        self.assertEqual((env["AGENT_NODE_QUEUE_LIMIT"], env["AGENT_SERVICE_QUEUE_LIMIT"]), (str(e2e.LIVE_NODE_QUEUE_LIMIT), "0"))
        self.assertEqual((env["AGENT_EVICT_POLICY"], env["AGENT_CANCEL_REQUESTS"]), ("rescue", "true"))
        self.assertTrue(env["AGENT_REMAINING_WORK_PATH"])
        self.assertEqual((env["AGENT_SLACK_LAST"], env["AGENT_LATE_LAST"]), ("false", "false"))

    def test_calibration_keeps_admission_open(self):
        env = dict(kv.split("=", 1) for kv in e2e.shedding_env("fcfs_node", "knode1", ADDR, calibration=True))
        self.assertEqual(env["AGENT_NODE_QUEUE_LIMIT"], "0")
        self.assertEqual(env["AGENT_EVICT_POLICY"], "drop_tail")

    def test_guard_refuses_a_drop_tail_node_fcfs(self):
        cond = dict(e2e.SLACKSCOPE_CONDITIONS["node_fcfs"])
        env = {"AGENT_SCHEDULER_MODE": "fcfs_node", "AGENT_NODE_QUEUE_LIMIT": "20", "AGENT_SERVICE_QUEUE_LIMIT": "0",
               "AGENT_EVICT_POLICY": "drop_tail", "AGENT_CANCEL_REQUESTS": "false"}
        self.assertTrue(e2e.check_arm_settings("fcfs_node", cond, {"knode1": env}))


class ExperimentEnvTest(Base):
    def test_unset_variables_take_the_agents_defaults(self):
        env = {"AGENT_SCHEDULER_MODE": "sjf_svc", "AGENT_SERVICE_QUEUE_LIMIT": "20"}
        out = e2e.check_arm_settings("sjf", {}, {"knode1": env})
        self.assertTrue(any("AGENT_SJF_ESTIMATE" in v and "'type'" in v for v in out), out)

    def test_oracles_need_a_declaration(self):
        env = {"AGENT_SCHEDULER_MODE": "slackscope_reqdl", "AGENT_NODE_QUEUE_LIMIT": "20", "AGENT_ORACLE_REQUEST_TYPE": "true"}
        self.assertTrue(e2e.check_arm_settings("slackscope_reqdl_sl", {}, {"knode1": env}))
        self.assertEqual(e2e.check_arm_settings("slackscope_reqdl_sl", {"oracle": "type"}, {"knode1": env}), [])
        router = {"route-service-x": {"ROUTE_ORACLE_REQUEST_TYPE": "true"}}
        ok_agent = dict(env, AGENT_ORACLE_REQUEST_TYPE="false")
        self.assertTrue(e2e.check_arm_settings("slackscope_reqdl_sl", {}, {"knode1": ok_agent}, router))

    def test_guard_reads_running_pods_logs_and_refuses(self):
        def pod(name, node, env, labels=None):
            return {"metadata": {"name": name, "labels": labels or {}}, "status": {"phase": "Running"},
                    "spec": {"nodeName": node, "containers": [{"name": name.rsplit("-", 2)[0],
                                                               "env": [{"name": k, "value": v} for k, v in env.items()]}]}}
        good = e2e.agent_settings("sjf", "knode1", ADDR)
        cond = e2e.apply_condition("cpu_lr_sjf")
        good = e2e.agent_settings("sjf", "knode1", ADDR)
        pods = [pod("slack-node-agent-knode1-abc-1", "knode1", good),
                pod("slack-node-agent-knode2-abc-2", "knode2", dict(good, AGENT_SJF_ESTIMATE="type")),
                pod("route-service-xyz", "knode1", {"ROUTE_ORACLE_REQUEST_TYPE": "false"}),
                pod("svc-00-e01-r0-abc-3", "knode1", {"GOMAXPROCS": "64"}, {"experiment": "slackscope-eval", "app": "svc-00-e01"})]
        saved = e2e.kubectl_json
        e2e.kubectl_json = lambda *a, **k: {"items": pods}
        try:
            with tempfile.TemporaryDirectory() as tmp:
                phase = self.phases("sjf:llr@cpu_lr_sjf")[0]
                with self.assertRaises(e2e.RunError) as err:
                    e2e.verify_arm_settings("k", "ns", ["knode1", "knode2"], phase, cond, pathlib.Path(tmp))
                self.assertIn("knode2", str(err.exception))
                saved_record = json.load(open(pathlib.Path(tmp) / "experiment_env.json"))
                self.assertEqual(saved_record["agent_settings"]["knode1"]["AGENT_SJF_ESTIMATE"], "endpoint")
                pods[1] = pod("slack-node-agent-knode2-abc-2", "knode2", good)
                record = e2e.verify_arm_settings("k", "ns", ["knode1", "knode2"], phase, cond, pathlib.Path(tmp))
                self.assertEqual(record["violations"], [])
        finally:
            e2e.kubectl_json = saved


class ValidityAndCaseTest(Base):
    def test_a_summary_without_loadgen_is_not_valid(self):
        self.assertFalse(e2e.loadgen_validity({"groups": {}})["valid"])
        self.assertTrue(e2e.loadgen_validity({"loadgen": {"open_loop": True}, "valid": True, "invalid_reasons": []})["valid"])
        bad = e2e.loadgen_validity({"loadgen": {"open_loop": True}, "valid": False, "invalid_reasons": ["send lateness p99 80 ms"]})
        self.assertEqual(bad["reasons"], ["send lateness p99 80 ms"])

    def test_scaleout_token(self):
        p = self.phases("sjf:llr@cpu_lr_sjf", "sjf:llr@cpu_lr_sjf+scaleout")
        self.assertEqual([x.label for x in p], ["sjf_llr-cpu_lr_sjf", "sjf_llr-cpu_lr_sjf-scaleout"])
        self.assertEqual([x.scaleout for x in p], [False, True])
        self.assertEqual(p[1].condition, "cpu_lr_sjf")

    def test_busiest_endpoint_and_service(self):
        cfg = pathlib.Path(os.environ.get("LOADGEN_STUB_CONFIG", "/nonexistent"))
        if not (cfg / "workload-config.json").exists():
            self.skipTest("LOADGEN_STUB_CONFIG not set")
        wc, rm, pl = (json.load(open(cfg / n)) for n in ("workload-config.json", "runtime-metadata.json", "placement.json"))
        ep = e2e.busiest_endpoint(wc, rm)
        self.assertIn(ep, e2e.endpoint_classes(wc))
        svc = e2e.busiest_service(wc, rm, pl, ep, 1.3)
        self.assertIn(svc, pl["service_plan"])


if __name__ == "__main__":
    unittest.main()
