import os
import pathlib
import subprocess
import tempfile
import unittest

REPO = pathlib.Path(__file__).resolve().parents[1]
STUB = r"""#!/bin/bash
echo "$RESULTS|$ALPHA|${HARNESS_ARGS:-}|$DURATION|${SLACKSCOPE_DEPTH:-}/${SLACKSCOPE_WIDTH:-}/${SLACKSCOPE_FAMILY_MIX:-}/${SLACKSCOPE_SLACKABLE_SPAN_FRACTION:-}/${SLACKSCOPE_SLACK_CONTRAST_RATIO:-}/${SLACKSCOPE_ENTRY_AMBIGUITY:-}|${PLACE_LOAD:-}|$*" >> "$STUB_LOG"
case "$1" in
  calibrate) mkdir -p "$RESULTS/eval/ws$2/calibration/calibration";;
  profile) mkdir -p "$RESULTS/eval/ws$2/profile";;
  place) mkdir -p "$RESULTS/eval/ws$2/placement" && echo '{}' > "$RESULTS/eval/ws$2/placement/learned_placement.json";;
esac
exit 0
"""
CAL = r"""#!/bin/bash
echo "CAL|$RESULTS|$*" >> "$STUB_LOG"
for w in "$@"; do case $w in 67) v=0.55;; 68) v=0.6;; 69) v=0.5;; *) v=null;; esac
  mkdir -p "$RESULTS/eval/ws$w"; echo "{\"default\": $v}" > "$RESULTS/eval/ws$w/load_calibration.json"; done
"""
VRATE = r"""#!/bin/bash
echo "VRATE|$*" >> "$STUB_LOG"
echo 0.4242
"""
BASELINES = {"fcfs:llr@cpu_lr_fcfs", "sjf:llr@cpu_lr_sjf", "tailclipper:llr@cpu_lr_tailclipper", "cameo:llr@cpu_lr_cameo",
             "grandslam:llr@cpu_lr_grandslam", "fifer:llr@cpu_lr_fifer"}
SSLINES = {"slackscope_reqdl_sl:fmarg@slackscope", "slackscope_reqdl_sl:fmarg@slackscope_oracle", "slackscope_noclf_sl:fmarg@slackscope_noclf"}
LADDER = {"fcfs_node:llr@fig7_node_fcfs", "slackscope_reqdl_sl:llr@scheduling_only", "slackscope_reqdl_sl:fmarg@fig7_sa_slack"}
EXTRAS = {"fcfs:llr@istio", "fcfs_node:fmarg@node_fcfs", "slackscope_reqdl_sl:fmarg@no_placement"}


def run(script, tmp, stages="A", rc=0, **env_extra):
    stubs = {}
    for name, text in (("stub.sh", STUB), ("cal.sh", CAL), ("vrate.sh", VRATE)):
        stubs[name] = os.path.join(tmp, name)
        with open(stubs[name], "w") as fp:
            fp.write(text)
        os.chmod(stubs[name], 0o700)
    log = os.path.join(tmp, "calls.log")
    env = dict(os.environ, RUN_POINT=stubs["stub.sh"], CAL_SCRIPT=stubs["cal.sh"], VARIANT_RATE=stubs["vrate.sh"], STUB_LOG=log,
               RESULTS=os.path.join(tmp, "res"), CONDITIONS=str(REPO / "harness/conditions.json"))
    for k in ("DEPLOYED", "REPS", "REP", "ALPHA", "LOAD_SCALES",
              "FIG7_SWEEP", "SS_PLACEMENT", "DURATION", "STAGES", "CASE_MULT", "CASE_K", "WS_DEFAULT", "WS_SWEEP",
              "WS_BURST", "WS_QUEUE", "WS_CASE", "WS_STRUCT", "VARIANTS", "LOADS", "BURSTS", "QBOUNDS", "WORKLOADS", "STRUCTURAL"):
        env.pop(k, None)
    env.update({k: str(v) for k, v in env_extra.items()})
    args = ["bash", str(REPO / "experiments" / script)] + ([] if script == "run_final.sh" else stages.split())
    if script == "run_final.sh":
        env["STAGES"] = stages
    p = subprocess.run(args, env=env, capture_output=True, text=True)
    if p.returncode != rc:
        raise AssertionError(f"{script} exited {p.returncode}, expected {rc}:\n{p.stdout}\n{p.stderr}")
    with open(log) as fp:
        return [line.rstrip("\n").split("|") for line in fp]


def points(calls, tmp):
    out = []
    root = os.path.join(tmp, "res")
    for c in calls:
        if c[0] == "CAL" or c[0] == "VRATE":
            continue
        res, alpha, harness, duration, knobs, _place_load, args = c
        a = args.split()
        if a[0] == "point":
            out.append({"res": os.path.relpath(res, root), "ws": a[1], "rep": a[2], "pl": a[3], "load": a[4], "k": a[5],
                        "arms": set(a[6:]), "alpha": alpha, "harness": harness, "duration": duration, "knobs": knobs})
    return out


def arms(pts, **where):
    out = set()
    for p in pts:
        if all(p[k] == v for k, v in where.items()):
            out |= p["arms"]
    return out


class StageA(unittest.TestCase):
    def test_learned_default_point_is_the_papers(self):
        with tempfile.TemporaryDirectory() as tmp:
            calls = run("run_mini.sh", tmp, "A")
            pts = points(calls, tmp)
            self.assertEqual({p["alpha"] for p in pts}, {"1.5"})
            for ws, x in (("67", "0.55"), ("68", "0.6"), ("69", "0.5")):
                mine = [p for p in pts if p["ws"] == ws]
                self.assertEqual({(p["load"], p["k"]) for p in mine}, {(x, "0.1")}, "one point: the calibrated 1.0x")
                k8s = arms(mine, pl="k8s_default", res=".")
                learned = arms(mine, pl="learned", res="learned")
                self.assertEqual(k8s, BASELINES | LADDER | {"fcfs:fmarg@fig7_lb_only"})
                self.assertEqual(learned, SSLINES | {"fcfs:llr@fig7_placement_only"})
            place = [c for c in calls if c[0] not in ("CAL", "VRATE") and c[6].startswith("place")]
            self.assertEqual({(c[6].split()[1], c[5]) for c in place}, {("67", "0.55"), ("68", "0.6"), ("69", "0.5")})
            self.assertEqual(sorted(c[2] for c in calls if c[0] == "CAL"), ["67", "68", "69"])

    def test_kubernetes_placement_has_no_placement_arms(self):
        with tempfile.TemporaryDirectory() as tmp:
            pts = points(run("run_mini.sh", tmp, "A", SS_PLACEMENT="k8s_default"), tmp)
            self.assertEqual({p["pl"] for p in pts}, {"k8s_default"})
            self.assertEqual(arms(pts, ws="67"), BASELINES | SSLINES | LADDER | {"fcfs:fmarg@fig7_lb_only"})

    def test_no_extra_arms(self):
        with tempfile.TemporaryDirectory() as tmp:
            pts = points(run("run_mini.sh", tmp, "A B C D"), tmp)
            self.assertFalse(set().union(*(p["arms"] for p in pts)) & EXTRAS)

    def test_load_scales_skip_the_calibration_and_a_missing_one_skips_the_workload(self):
        with tempfile.TemporaryDirectory() as tmp:
            calls = run("run_mini.sh", tmp, "A", LOAD_SCALES="67:0.33 68:0.44 69:0.66")
            self.assertFalse([c for c in calls if c[0] == "CAL"])
            self.assertEqual({(p["ws"], p["load"]) for p in points(calls, tmp)}, {("67", "0.33"), ("68", "0.44"), ("69", "0.66")})
        with tempfile.TemporaryDirectory() as tmp:
            pts = points(run("run_mini.sh", tmp, "A", rc=1, WS_DEFAULT="67 80"), tmp)
            self.assertEqual({p["ws"] for p in pts}, {"67"})


class StagesBC(unittest.TestCase):
    def test_sweeps_queue_bounds_and_cases(self):
        with tempfile.TemporaryDirectory() as tmp:
            pts = points(run("run_mini.sh", tmp, "B C"), tmp)
            main = [p for p in pts if p["res"] in (".", "learned")]
            self.assertEqual({(p["ws"], p["load"], p["k"]) for p in main},
                             {("67", "0.44", "0.1"), ("67", "0.66", "0.1"), ("68", "0.48", "0.1"), ("68", "0.72", "0.1"),
                              ("67", "0.55", "1.0"), ("67", "0.55", "0.4"), ("67", "0.55", "0.2")})
            for p in main:
                want = BASELINES | LADDER if p["pl"] == "k8s_default" else SSLINES
                self.assertEqual(p["arms"], want, p)
            q = [p for p in pts if p["res"].startswith("queue_bound")]
            self.assertEqual({(p["ws"], p["load"], p["k"]) for p in q}, {("67", "0.55", "0.1")})
            for bound in ("10", "50"):
                self.assertEqual(arms(q, pl="k8s_default") & {a for a in arms(q) if a.endswith("_q" + bound)},
                                 {a + "_q" + bound for a in BASELINES})
                self.assertIn("slackscope_reqdl_sl:fmarg@slackscope_q" + bound, arms(q, pl="learned"))
            burst = [p for p in pts if p["res"].startswith("case_burst")]
            scale = [p for p in pts if p["res"].startswith("case_scaleout")]
            self.assertEqual({(p["load"], p["k"], p["harness"], p["duration"]) for p in burst},
                             {("0.44", "1.0", "--phase-load-step 60:10:1.6", "120")})
            self.assertEqual({(p["load"], p["k"], p["harness"]) for p in scale}, {("0.44", "1.0", "--phase-endpoint-surge 30:1.3")})
            self.assertEqual(arms(burst), {"sjf:llr@cpu_lr_sjf", "slackscope_reqdl_sl:fmarg@slackscope"})
            self.assertEqual(arms(scale), {"sjf:llr@cpu_lr_sjf", "sjf:llr@cpu_lr_sjf+scaleout", "slackscope_reqdl_sl:fmarg@slackscope",
                                           "slackscope_reqdl_sl:fmarg@slackscope+scaleout"})
            self.assertEqual({p["pl"] for p in scale if "slackscope_reqdl_sl:fmarg@slackscope" in p["arms"]}, {"learned"})

    def test_figure7_sweep_off(self):
        with tempfile.TemporaryDirectory() as tmp:
            pts = points(run("run_mini.sh", tmp, "B", FIG7_SWEEP=0), tmp)
            self.assertFalse(arms(pts) & LADDER)


class Structural(unittest.TestCase):
    def test_structural_variants_at_the_papers_levels(self):
        with tempfile.TemporaryDirectory() as tmp:
            calls = run("run_mini.sh", tmp, "A D")
            pts = points(calls, tmp)
            struct = [p for p in pts if p["res"].startswith("struct_")]
            self.assertEqual({p["res"].split("/")[0] for p in struct},
                             {"struct_depth-3", "struct_depth-5", "struct_mix-serial_0_6_0_2_0_2", "struct_mix-mixed_0_2_0_6_0_2",
                              "struct_mix-parallel_0_2_0_2_0_6", "struct_slackable-0_6", "struct_slackable-0_9", "struct_slackable-1_0",
                              "struct_contrast-0_05", "struct_contrast-0_25", "struct_contrast-0_4"})
            self.assertEqual({(p["load"], p["k"], p["alpha"]) for p in struct}, {("0.4242", "0.1", "1.5")})
            for p in struct:
                self.assertEqual(p["arms"], BASELINES if p["pl"] == "k8s_default" else SSLINES, p)
            knobs = {p["res"].split("/")[0]: p["knobs"] for p in struct}
            self.assertEqual(knobs["struct_contrast-0_25"], "////0.25/")
            self.assertEqual(knobs["struct_mix-mixed_0_2_0_6_0_2"], "//mixed:0.2/0.6/0.2///")
            vr = [c[1] for c in calls if c[0] == "VRATE"]
            self.assertIn("--seed 67 --scale 0.55 --slack-contrast-ratio 0.25", vr)
            self.assertIn("--seed 67 --scale 0.55 --family-mix 0.2/0.6/0.2", vr)
            places = [c for c in calls if c[0] not in ("CAL", "VRATE") and c[6].startswith("place") and "struct_" in c[0]]
            self.assertEqual(len(places), 11)
            self.assertEqual({c[5] for c in places}, {"0.4242"})



class Workloads(unittest.TestCase):
    def test_papers_seeds_by_default(self):
        with tempfile.TemporaryDirectory() as tmp:
            pts = points(run("run_mini.sh", tmp, "A B C D"), tmp)
            self.assertEqual({p["ws"] for p in pts}, {"67", "68", "69"})
            self.assertEqual({p["ws"] for p in pts if p["res"].startswith("struct_")}, {"67"})



class RunFinal(unittest.TestCase):
    def test_three_workloads_three_traces_everywhere(self):
        with tempfile.TemporaryDirectory() as tmp:
            pts = points(run("run_final.sh", tmp, "A B C D"), tmp)
            self.assertEqual({p["duration"] for p in pts if not p["res"].startswith("case_")}, {"60"})
            a = [p for p in pts if p["res"] in (".", "learned") and p["k"] == "0.1"]
            for ws, xs in (("67", {"0.55", "0.44", "0.66"}), ("68", {"0.6", "0.48", "0.72"}), ("69", {"0.5", "0.4", "0.6"})):
                for x in xs:
                    reps = {p["rep"] for p in a if p["ws"] == ws and p["load"] == x}
                    self.assertEqual(reps, {"11", "12", "13"}, (ws, x))
            bursts = {(p["ws"], p["k"]) for p in pts if p["res"] == "." and p["k"] != "0.1"}
            self.assertEqual(bursts, {(w, k) for w in ("67", "68", "69") for k in ("1.0", "0.4", "0.2")})
            q = {p["ws"] for p in pts if p["res"].startswith("queue_bound")}
            self.assertEqual(q, {"67", "68", "69"})
            self.assertEqual({p["ws"] for p in pts if p["res"].startswith("case_")}, {"67"})
            self.assertEqual({p["ws"] for p in pts if p["res"].startswith("struct_")}, {"67", "68", "69"})


if __name__ == "__main__":
    unittest.main()
