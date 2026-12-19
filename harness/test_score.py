from __future__ import annotations

import json
import math
import pathlib
import subprocess
import sys
import tempfile
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import score as score


def requests(n, miss_pct, drop_pct, slo=100.0):
    out = []
    for i in range(n):
        dropped = i < n * drop_pct / 100.0
        late = not dropped and i < n * miss_pct / 100.0
        out.append({"request_id": f"r{i}", "sent_offset_s": 10.0 + i * 0.01, "ok": not dropped, "shed": dropped,
                    "latency_ms": 150.0 if late else 50.0 + i % 7, "slo_ms": slo, "ideal_latency_ms": 25.0, "status": 503 if dropped else 200})
    return out


def write_manifest(point, ws, rep, load, k=0.1, target=2.0, placement="k8s_default", sha="abc123"):
    point.mkdir(parents=True, exist_ok=True)
    (point / "manifest.txt").write_text(f"workload={ws}\nrepetition={rep}\nplacement={placement}\nload={load}\nk={k}\n"
                                        f"target={target}\nconditions_sha={sha}\n")
    if not (point / "final_summary.json").exists():
        (point / "final_summary.json").write_text("{}")


def write_phase(point, label, system, miss, drop, *, valid=True, no_loadgen=False, segments=None, series=None, complete=True,
                condition_extra=None, n=1000):
    d = point / label
    d.mkdir(parents=True)
    summary = {"config": {"duration_s": 120, "warmup_s": 10, "cooldown_s": 10, "request_timeout_s": 60,
                          "load_segments": segments or []},
               "requests": requests(n, miss, drop), "groups": {"all": {"count": n, "miss_rate": 0.0, "ok_count": n, "shed_count": 0,
                                                                         "error_count": 0, "p50_ms": 0, "p99_ms": 0, "goodput_rps": 0}}}
    if not no_loadgen:
        summary.update(loadgen={"open_loop": True, "version": "open-loop-2"}, valid=valid,
                       invalid_reasons=[] if valid else ["send lateness p99 90 ms > bound 50 ms"])
    if series:
        summary["timeseries"] = series
    (d / f"{label}_loadgen.json").write_text(json.dumps(summary))
    env = {"system": system}
    env.update(condition_extra or {})
    (d / "phase.json").write_text(json.dumps({"condition": system.lower(), "condition_env": env}))
    if complete:
        (d / "PHASE_COMPLETE.json").write_text(json.dumps({"complete": True, "valid": valid, "measured_requests": n, "flagged": False}))


class CapacityTest(unittest.TestCase):
    def test_interpolates_the_last_crossing(self):
        curve = [(0.3, 2.0), (0.45, 4.0), (0.6, 8.0), (0.75, 30.0), (0.9, 60.0)]
        self.assertAlmostEqual(score.capacity(curve, 5.0)[0], 0.45 + 0.15 * (1 / 4))
        self.assertAlmostEqual(score.capacity(curve, 20.0)[0], 0.6 + 0.15 * (12 / 22))
        self.assertEqual(score.capacity(curve, 80.0)[:2], (0.9, ">="))
        self.assertEqual(score.capacity(curve, 1.0)[:2], (0.3, "<"))

    def test_flags_non_monotone(self):
        self.assertFalse(score.capacity([(0.3, 2.0), (0.45, 12.0), (0.6, 8.0), (0.75, 30.0)], 10.0)[2])

    def test_ci(self):
        m, h, n = score.mean_ci([10.0, 12.0, 14.0])
        self.assertEqual((m, n), (12.0, 3))
        self.assertAlmostEqual(h, 4.303 * 2.0 / math.sqrt(3), places=3)


class TreeTest(unittest.TestCase):
    def test_tree(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp) / "runs"
            for ws, offset in (("70", 0.0), ("71", 2.0)):
                for load, base in ((0.3, 2.0), (0.6, 10.0), (0.9, 40.0)):
                    for pl, system, factor in (("k8s_default", "CPU_LR_SJF", 1.5), ("learned", "SlackScope", 1.0)):
                        point = root / f"ws{ws}/r1/x{load}k0.1t2.0/{pl}"
                        write_manifest(point, ws, 1, load, placement=pl)
                        write_phase(point, f"{system.lower()}_x", system, min(95.0, base * factor + offset), 1.0)
            bad = root / "ws70/r1/x0.6k0.1t2.0/k8s_default"
            write_phase(bad, "fifer_x", "CPU_LR_Fifer", 5.0, 1.0, valid=False)
            write_phase(bad, "old_x", "CPU_LR_Cameo", 5.0, 1.0, no_loadgen=True)
            case = root / "ws70/r9/x1.0k0.1t2.0/k8s_default"
            write_manifest(case, "70", 9, 1.0)
            series = [{"t_s": float(t), "count": 10, "dropped": 0, "p95_latency_over_budget_served": 0.8 + 0.01 * t,
                       "p95_latency_over_budget_all": 0.9} for t in range(5)]
            write_phase(case, "sjf_step", "CPU_LR_SJF", 10.0, 1.0, segments=[{"start_s": 2, "end_s": 3, "rps_multiplier": 1.6}], series=series)
            out = pathlib.Path(tmp) / "out"
            proc = subprocess.run([sys.executable, str(HERE / "score.py"), str(root), "--out", str(out), "--no-figures"],
                                  capture_output=True, text=True)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            report = (out / "report.txt").read_text()
            self.assertIn("LEFT OUT [INVALID]", report)
            self.assertIn("send lateness p99 90 ms", report)
            self.assertIn("no load-generator record", report)
            self.assertNotIn("CPU_LR_Fifer", report.split("== load sweep")[1])
            caps = list(__import__("csv").DictReader(open(out / "capacity.csv")))
            ss = {(c["workload"], c["miss_target"]): c for c in caps if c["system"] == "SlackScope"}
            self.assertAlmostEqual(float(ss[("70", "20")]["capacity"]), 0.7, places=3)
            self.assertEqual(ss[("70", "5")]["flag"], "")
            self.assertIn("case studies", report)
            self.assertTrue((out / "case_timeseries.csv").exists())
            paired = list(__import__("csv").DictReader(open(out / "paired.csv")))
            self.assertTrue(any(p["system"] == "SlackScope" and p["metric"] == "miss" for p in paired))


def run_scorer(root, out, *extra):
    proc = subprocess.run([sys.executable, str(HERE / "score.py"), str(root), "--out", str(out), "--no-figures", *extra],
                          capture_output=True, text=True)
    report = (out / "report.txt").read_text() if (out / "report.txt").exists() else ""
    return proc, report


def rows(path):
    import csv
    with open(path) as fp:
        return list(csv.DictReader(fp))


class ScorerEdgeCaseTest(unittest.TestCase):

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp(prefix="score-review-"))
        self.root = self.tmp / "results"
        self.out = self.tmp / "score"

    def sweep(self, systems, workloads=("70", "71", "72"), loads=(0.3, 0.6, 0.9), miss=lambda s, w, l: 10.0 * l, skip=(), **kw):
        for ws in workloads:
            for load in loads:
                for system, placement in systems:
                    if (system, ws, load) in skip:
                        continue
                    point = self.root / f"ws{ws}/r1/x{load}k0.1t2.0/{placement}"
                    write_manifest(point, ws, 1, load, placement=placement, **kw)
                    write_phase(point, f"{system.lower().replace(' ', '_')}_x", system, miss(system, ws, load), 1.0)

    def test_profile_and_calibration_directories_are_skipped_not_fatal(self):
        self.sweep([("Istio", "k8s_default"), ("SlackScope", "learned")])
        profile = self.root / "eval/ws70/profile"
        profile.mkdir(parents=True)
        (profile / "final_summary.json").write_text("{}")
        write_phase(profile, "fcfs_llr-istio", "Istio", 1.0, 0.0)
        calib = self.root / "eval/ws70/calibration"
        calib.mkdir(parents=True)
        (calib / "manifest.txt").write_text("workload=70\nplacement=k8s_default\n")
        (calib / "final_summary.json").write_text("{}")
        proc, report = run_scorer(self.root, self.out, "--reference", "Istio")
        self.assertEqual(proc.returncode, 0, proc.stderr[-1500:])
        self.assertIn("SKIPPED POINT", report)
        self.assertIn("eval/ws70/profile", report)

    def test_reference_on_both_placements_pairs_on_the_same_placement(self):
        self.sweep([("Istio", "k8s_default"), ("Istio", "learned"), ("CPU_LR_SJF", "k8s_default"), ("SlackScope", "learned")],
                   miss=lambda s, w, l: {"Istio": 30.0, "CPU_LR_SJF": 20.0, "SlackScope": 10.0}[s] * l + (5.0 if "learned" else 0))
        proc, report = run_scorer(self.root, self.out, "--reference", "Istio")
        self.assertEqual(proc.returncode, 0, proc.stderr[-1500:])
        paired = rows(self.out / "paired.csv")
        sjf = [p for p in paired if p["system"].startswith("CPU_LR_SJF") and p["metric"] == "miss"]
        ss = [p for p in paired if p["system"].startswith("SlackScope") and p["metric"] == "miss"]
        self.assertTrue(sjf and ss, "no paired differences to Istio")
        self.assertTrue(all(p["reference"] == "Istio [k8s_default]" for p in sjf), sjf)
        self.assertTrue(all(p["reference"] == "Istio [learned]" for p in ss), ss)

    def test_a_missing_reference_fails_loudly(self):
        self.sweep([("Istio", "k8s_default"), ("SlackScope", "learned")])
        proc, _ = run_scorer(self.root, self.out, "--reference", "CPU_LR_SJF")
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("CPU_LR_SJF", proc.stderr)

    def test_phases_the_harness_did_not_complete_are_left_out(self):
        self.sweep([("Istio", "k8s_default"), ("SlackScope", "learned")], workloads=("70",), loads=(0.6,))
        point = self.root / "ws70/r1/x0.6k0.1t2.0/k8s_default"
        write_phase(point, "aborted_x", "CPU_LR_FCFS", 1.0, 0.0, complete=False)
        write_phase(point, "empty_x", "CPU_LR_Cameo", 0.0, 0.0, n=0)
        proc, report = run_scorer(self.root, self.out, "--reference", "Istio")
        self.assertEqual(proc.returncode, 0, proc.stderr[-1500:])
        self.assertIn("LEFT OUT [INCOMPLETE]", report)
        self.assertIn("aborted_x", report)
        self.assertIn("empty_x", report)
        scored = {r["system"] for r in rows(self.out / "phases.csv") if r["status"] == "ok"}
        self.assertNotIn("CPU_LR_FCFS", scored)
        self.assertNotIn("CPU_LR_Cameo", scored)

    def test_a_flagged_phase_is_scored_and_listed(self):
        self.sweep([("Istio", "k8s_default"), ("SlackScope", "learned")], workloads=("70",), loads=(0.6,))
        (self.root / "ws70/r1/x0.6k0.1t2.0/learned/slackscope_x/PHASE_COMPLETE.json").write_text(json.dumps(
            {"complete": True, "valid": True, "flagged": True, "error_rate": 0.02, "flagged_threshold": 0.005, "measured_requests": 1000}))
        proc, report = run_scorer(self.root, self.out, "--reference", "Istio")
        self.assertEqual(proc.returncode, 0, proc.stderr[-1500:])
        self.assertIn("SCORED BUT FLAGGED", report)
        self.assertIn("SlackScope", {r["system"] for r in rows(self.out / "phases.csv") if r["status"] == "ok"})

    def test_missing_data_is_listed_and_means_use_common_workloads(self):
        self.sweep([("Istio", "k8s_default"), ("SlackScope", "learned")],
                   miss=lambda s, w, l: {"70": 10.0, "71": 20.0, "72": 60.0}[w] if s == "Istio" else 5.0,
                   skip={("SlackScope", "72", 0.6)})
        proc, report = run_scorer(self.root, self.out, "--reference", "Istio")
        self.assertEqual(proc.returncode, 0, proc.stderr[-1500:])
        self.assertIn("MISSING", report)
        self.assertRegex(report, r"MISSING.*SlackScope.*ws72.*x0\.6|MISSING.*ws72.*x0\.6.*SlackScope")
        istio = [c for c in rows(self.out / "curves.csv") if c["system"].startswith("Istio") and c["metric"] == "miss" and float(c["load"]) == 0.6]
        self.assertEqual(len(istio), 1)
        self.assertAlmostEqual(float(istio[0]["mean"]), 15.0, places=3)
        self.assertEqual(istio[0]["workloads"], "2")

    def test_censored_and_gapped_capacities_stay_out_of_the_mean(self):
        curves = {("70",): {0.3: 1.0, 0.6: 2.0, 0.9: 3.0},
                  ("71",): {0.3: 2.0, 0.6: 8.0, 0.9: 20.0},
                  ("72",): {0.3: 2.0, 0.6: 8.0, 0.9: 20.0}}
        self.sweep([("SlackScope", "learned"), ("Istio", "k8s_default")], miss=lambda s, w, l: curves[(w,)][l],
                   skip={("SlackScope", "72", 0.6), ("Istio", "72", 0.6)})
        proc, report = run_scorer(self.root, self.out, "--reference", "Istio")
        self.assertEqual(proc.returncode, 0, proc.stderr[-1500:])
        caps = rows(self.out / "capacity.csv")
        ss = {c["workload"]: c for c in caps if c["system"].startswith("SlackScope") and c["miss_target"] == "5"}
        self.assertEqual(ss["70"]["flag"], ">=")
        self.assertEqual(ss["72"]["flag"], "gap")
        self.assertEqual(ss["mean"]["workloads"], "1")
        self.assertAlmostEqual(float(ss["mean"]["capacity"]), 0.45, places=3)

    def test_points_differing_in_conditions_queue_bound_or_knobs_are_never_pooled(self):
        self.sweep([("SlackScope", "learned")], workloads=("70", "71"), loads=(0.6,), miss=lambda s, w, l: 10.0, sha="aaa")
        for ws in ("70", "71"):
            point = self.root / f"ws{ws}/r2/x0.6k0.1t2.0/learned"
            write_manifest(point, ws, 2, 0.6, placement="learned", sha="bbb")
            write_phase(point, "slackscope_x", "SlackScope", 30.0, 1.0)
            point = self.root / f"ws{ws}/r3/x0.6k0.1t2.0/learned"
            write_manifest(point, ws, 3, 0.6, placement="learned", sha="aaa")
            write_phase(point, "slackscope_x", "SlackScope", 50.0, 1.0, condition_extra={"queue_bound": 10, "queue_bound_study": True})
            point = self.root / f"ws{ws}/r4/x0.6k0.1t2.0/learned"
            write_manifest(point, ws, 4, 0.6, placement="learned", sha="aaa")
            (point / "final_summary.json").write_text(json.dumps({"operating_point": {"depth": 5}}))
            write_phase(point, "slackscope_x", "SlackScope", 70.0, 1.0)
        proc, report = run_scorer(self.root, self.out, "--reference", "SlackScope")
        self.assertEqual(proc.returncode, 0, proc.stderr[-1500:])
        means = sorted(round(float(c["mean"]), 3) for c in rows(self.out / "curves.csv") if c["metric"] == "miss")
        self.assertEqual(means, [10.0, 30.0, 50.0, 70.0])


if __name__ == "__main__":
    unittest.main()
