import json
import os
import subprocess
import sys
import unittest

R = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [R, os.path.join(R, "harness")]
import generate_manifests as G
import deployed_knobs as DK


def side_slackable(app):
    meta = app["calibration_manifest"]["template_meta"]
    vals = meta.values() if isinstance(meta, dict) else meta
    sides = [v for t in vals for s, v in t["slackable"].items() if "_side_" in s]
    return sum(sides), len(sides)


class Mapping(unittest.TestCase):
    def test_identity_on_the_papers_axes(self):
        self.assertEqual(G.structural_params_override(None, None), {})
        self.assertEqual(G.structural_params_override(0.9, 0.25), {"slackable_side_prob": 0.9, "slack_frac_median": 0.25})
        with self.assertRaises(ValueError):
            G.structural_params_override(1.2, None)
        with self.assertRaises(ValueError):
            G.structural_params_override(None, 0.0)

    def test_knobs_vary_the_workload_and_unset_changes_nothing(self):
        from exps.synth.runner import _build_app_v2
        base = G.live_app(seed=77, max_empirical_values=16)
        same = _build_app_v2(smoke=False, seed=77)
        self.assertEqual(side_slackable(base), side_slackable(same))
        n, total = side_slackable(base)
        self.assertEqual(side_slackable(G.live_app(seed=77, slackable_span_fraction=1.0, max_empirical_values=16)), (total, total))
        self.assertLess(side_slackable(G.live_app(seed=77, slackable_span_fraction=0.6, max_empirical_values=16))[0], n + 1)
        wide = G.live_app(seed=77, slack_contrast_ratio=0.4, max_empirical_values=16)
        self.assertEqual(wide["calibration_manifest"]["params"]["slack_frac_median"], 0.4)
        self.assertEqual(base["calibration_manifest"]["params"]["slack_frac_median"], same["calibration_manifest"]["params"]["slack_frac_median"])
        self.assertNotEqual(json.dumps(wide["span_empirical_by_class"], sort_keys=True, default=str),
                            json.dumps(base["span_empirical_by_class"], sort_keys=True, default=str))

    def test_width_offsets_every_templates_side_calls(self):
        side = lambda app: sum(t["side_nodes"] for t in app["calibration_manifest"]["template_meta"].values())
        base, narrow, wide = (side(G.live_app(seed=67, width=w, max_empirical_values=16)) for w in (None, 2, 4))
        self.assertLess(narrow, base)
        self.assertGreater(wide, base)
        self.assertEqual(side(G.live_app(seed=67, width=3, max_empirical_values=16)), base)

    def test_recorded_only_when_set(self):
        self.assertEqual(G.structural_knobs(None, None, None, None), {})
        self.assertEqual(G.structural_knobs(None, "0.33/0.33/0.33", None, None), {})
        got = G.structural_knobs(3, "serial:0.6/0.2/0.2", 0.9, 0.25, width=4)
        self.assertEqual((got["depth"], got["width"]), (3, 4))
        self.assertAlmostEqual(got["family_mix"]["serial_like"], 0.6)
        self.assertEqual((got["slackable_span_fraction"], got["slack_contrast_ratio"]), (0.9, 0.25))


class DeployedKnobs(unittest.TestCase):
    def test_agreement_and_differences(self):
        meta = {"seed": 77, "placement_algorithm": "learned"}
        self.assertEqual(DK.differences(meta, {}), [])
        self.assertTrue(DK.differences(meta, {"SLACKSCOPE_DEPTH": "3"}))
        meta["structural"] = G.structural_knobs(3, "serial:0.6/0.2/0.2", None, 0.25)
        self.assertEqual(DK.differences(meta, {"SLACKSCOPE_DEPTH": "3", "SLACKSCOPE_FAMILY_MIX": "serial:0.6/0.2/0.2",
                                               "SLACKSCOPE_SLACK_CONTRAST_RATIO": "0.25"}), [])
        self.assertTrue(DK.differences(meta, {"SLACKSCOPE_DEPTH": "3", "SLACKSCOPE_FAMILY_MIX": "serial:0.6/0.2/0.2"}))
        self.assertTrue(DK.differences({"seed": 77, "entry_ambiguity": 0.87}, {}))
        self.assertEqual(DK.differences({"seed": 67, "structural": {"width": 2}}, {"SLACKSCOPE_WIDTH": "2"}), [])
        self.assertTrue(DK.differences({"seed": 67, "structural": {"width": 2}}, {}))
        self.assertEqual(DK.differences({"seed": 77, "entry_ambiguity": 0.87}, {"SLACKSCOPE_ENTRY_AMBIGUITY": "0.87"}), [])


class VariantRate(unittest.TestCase):
    def test_same_fraction_of_its_own_provisioned_load(self):
        out = subprocess.run([sys.executable, "-B", os.path.join(R, "harness", "variant_rate.py"), "--seed", "77", "--scale", "0.5",
                              "--family-mix", "0.6/0.2/0.2", "--json"], check=True, capture_output=True, text=True, cwd=R)
        d = json.loads(out.stdout.strip().splitlines()[-1])
        self.assertAlmostEqual(d["scale"], round(0.5 * d["provisioned_rps_variant"] / d["provisioned_rps_default"], 4))
        self.assertNotEqual(d["provisioned_rps_variant"], d["provisioned_rps_default"])


if __name__ == "__main__":
    unittest.main()
