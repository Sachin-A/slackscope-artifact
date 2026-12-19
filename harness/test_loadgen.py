from __future__ import annotations

import json
import os
import pathlib
import random
import subprocess
import sys
import tempfile
import time
import unittest

import loadgen as live

HERE = pathlib.Path(__file__).resolve().parent
UNDER_TEST = os.environ.get("LOADGEN_UNDER_TEST", str(HERE / "loadgen.py"))


def _class_specs(rps=(20.0, 7.0, 3.0), k=0.1):
    return {i: {"rps": r, "burst_k": k} for i, r in enumerate(rps)}


def _thread_generator_draws(specs, *, seed, rps_scale, stop_s, burst_k=None, segments=(), share=0, shares=1):
    out = []

    def producer(class_id, spec, seed_offset, rate_multiplier=1.0, start_s=0.0, end_s=None):
        rps = float(spec["rps"]) * rps_scale * rate_multiplier
        k = float(burst_k) if burst_k is not None else float(spec["burst_k"])
        rng = random.Random(seed + seed_offset)
        scale = (1.0 / rps) / k
        next_send = float(start_s)
        stop = stop_s if end_s is None else min(stop_s, float(end_s))
        seq = 0 if start_s == 0.0 else 1_000_000 * (seed_offset % 1000 + 1)
        while next_send <= stop:
            if seq % shares == share:
                out.append((round(next_send, 9), class_id, seq))
            seq += 1
            next_send += rng.gammavariate(k, scale)

    for idx, class_id in enumerate(sorted(specs)):
        producer(class_id, specs[class_id], 1000 + idx)
    for seg_idx, seg in enumerate(segments):
        for idx, class_id in enumerate(sorted(specs)):
            if seg.get("classes") is not None and class_id not in seg["classes"]:
                continue
            producer(class_id, specs[class_id], 5000 + 100 * seg_idx + idx, seg["rps_multiplier"] - 1.0,
                     seg["start_s"], seg["end_s"])
    return sorted(out)


class ScheduleTest(unittest.TestCase):
    def test_same_draws_as_the_thread_generator(self):
        specs = _class_specs()
        segs = [{"start_s": 5.0, "end_s": 15.0, "rps_multiplier": 1.6}, {"start_s": 8.0, "end_s": 30.0, "rps_multiplier": 1.3, "classes": [1]}]
        for kw in ({}, {"burst_k": 1.0}, {"share": 1, "shares": 3}):
            got = sorted((round(e.offset_s, 9), e.class_id, e.seq) for e in live.build_schedule(
                specs, seed=6954, rps_scale=0.9, stop_s=30.0, segments=segs, **kw))
            self.assertEqual(got, _thread_generator_draws(specs, seed=6954, rps_scale=0.9, stop_s=30.0, segments=segs, **kw))

    def test_seed_fixes_the_stream(self):
        specs = _class_specs()
        a = live.build_schedule(specs, seed=7, rps_scale=0.6, stop_s=20.0)
        b = live.build_schedule(specs, seed=7, rps_scale=0.6, stop_s=20.0)
        c = live.build_schedule(specs, seed=8, rps_scale=0.6, stop_s=20.0)
        self.assertEqual(live.schedule_digest(a), live.schedule_digest(b))
        self.assertNotEqual(live.schedule_digest(a), live.schedule_digest(c))
        self.assertEqual([e.offset_s for e in a], sorted(e.offset_s for e in a))

    def test_segment_starting_at_zero_gets_its_own_ids(self):
        specs = _class_specs()
        sched = live.build_schedule(specs, seed=7, rps_scale=0.6, stop_s=20.0,
                                    segments=[{"start_s": 0.0, "end_s": 10.0, "rps_multiplier": 1.6}])
        ids = [e.request_id for e in sched]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertTrue(any(e.stream == "segment0" for e in sched))

    def test_request_ids_carry_no_class(self):
        specs = _class_specs()
        relabelled = {c + 40: v for c, v in specs.items()}
        a = live.build_schedule(specs, seed=11, rps_scale=0.9, stop_s=20.0)
        b = live.build_schedule(relabelled, seed=11, rps_scale=0.9, stop_s=20.0)
        self.assertEqual([(e.offset_s, e.request_id) for e in a], [(e.offset_s, e.request_id) for e in b])
        self.assertEqual([e.class_id + 40 for e in a], [e.class_id for e in b])
        for e in a:
            self.assertRegex(e.request_id, r"^r[0-9a-f]{16}-[0-9]+$")
            self.assertEqual(e.request_id, live.opaque_request_id(11, int(e.request_id.rsplit("-", 1)[1])))
        self.assertNotEqual(a[0].request_id, live.build_schedule(specs, seed=12, rps_scale=0.9, stop_s=20.0)[0].request_id)

    def test_a_share_keeps_the_full_traces_ids(self):
        specs = _class_specs()
        full = {(e.class_id, e.seq): e.request_id for e in live.build_schedule(specs, seed=5, rps_scale=0.9, stop_s=20.0)}
        parts = [live.build_schedule(specs, seed=5, rps_scale=0.9, stop_s=20.0, share=i, shares=3) for i in range(3)]
        self.assertEqual(sum(len(p) for p in parts), len(full))
        self.assertTrue(all(full[(e.class_id, e.seq)] == e.request_id for p in parts for e in p))

    def test_load_step_adds_the_declared_load(self):
        specs = _class_specs(rps=(50.0,), k=1.0)
        sched = live.build_schedule(specs, seed=3, rps_scale=1.0, stop_s=400.0,
                                    segments=[{"start_s": 100.0, "end_s": 300.0, "rps_multiplier": 1.6}])
        inside = sum(1 for e in sched if 100.0 <= e.offset_s < 300.0) / 200.0
        outside = sum(1 for e in sched if e.offset_s < 100.0 or e.offset_s >= 300.0) / 200.0
        self.assertAlmostEqual(inside / outside, 1.6, delta=0.05)


class ScoringTest(unittest.TestCase):
    def rows(self):
        def row(lat, slo, status, shed=False, ideal=10.0):
            return {"latency_ms": lat, "slo_ms": slo, "ok": status == 200, "shed": shed, "ideal_latency_ms": ideal}
        return [row(10, 20, 200), row(30, 20, 200), row(5, 20, 503, shed=True), row(5, 20, 502), row(15, 20, 200, ideal=5.0)]

    def test_rates_add_up(self):
        out = live.summarize_requests(self.rows(), window_s=2.0, fail_latency_ms=1000.0)
        self.assertAlmostEqual(out["late_rate"], 1 / 5)
        self.assertAlmostEqual(out["shed_rate"], 1 / 5)
        self.assertAlmostEqual(out["error_rate"], 1 / 5)
        self.assertAlmostEqual(out["drop_rate"], 2 / 5)
        self.assertAlmostEqual(out["miss_rate"], out["late_rate"] + out["drop_rate"])
        self.assertAlmostEqual(out["on_time_throughput_rps"], 1.0)
        self.assertAlmostEqual(out["offered_rps"], 2.5)

    def test_all_request_percentiles_count_drops_as_the_timeout(self):
        out = live.summarize_requests(self.rows(), window_s=2.0, fail_latency_ms=1000.0)
        self.assertEqual(out["p99_ms"], live.percentile([10, 30, 15], 0.99))
        self.assertEqual(out["p50_all_ms"], 30)
        self.assertEqual(out["p99_all_ms"], live.percentile([10, 30, 15, 1000, 1000], 0.99))
        self.assertEqual(out["p99_slowdown"], live.percentile([1.0, 3.0, 3.0], 0.99))

    def test_series_by_intended_second(self):
        rows = [dict(r, sent_offset_s=t, send_lateness_ms=1.0) for r, t in zip(self.rows(), (0.1, 0.9, 1.2, 1.3, 2.5))]
        series = live.per_second_series(rows, fail_latency_ms=1000.0)
        self.assertEqual([s["t_s"] for s in series], [0.0, 1.0, 2.0])
        self.assertEqual([s["count"] for s in series], [2, 2, 1])
        self.assertAlmostEqual(series[1]["p95_latency_over_budget_all"], 50.0)




if __name__ == "__main__":
    unittest.main()
