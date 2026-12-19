import unittest

import loadgen as live


class IdealLatencyTest(unittest.TestCase):
    def test_shared_join_is_counted_once_on_longest_path(self):
        def span(name, work, children=()):
            return {
                "span_id": name,
                "service": name,
                "path": "/" + name,
                "distribution": {"type": "constant", "constant_ms": work},
                "children": [{"span_id": child, "dep": dep} for child, dep in children],
            }

        template = {
            "root_span_id": "root",
            "spans": [
                span("root", 10, (("left", "start"), ("right", "start"), ("join", "finish"))),
                span("left", 20, (("join", "finish"),)),
                span("right", 30, (("join", "finish"),)),
                span("join", 40),
            ],
        }
        self.assertEqual(
            live.compute_request_ideal_latency_ms(template, request_id="r1", process_seed="seed"),
            70.0,
        )

    def test_cycle_is_rejected(self):
        template = {
            "root_span_id": "a",
            "spans": [
                {"span_id": "a", "service": "a", "path": "/a", "distribution": {"type": "constant", "constant_ms": 1}, "children": [{"span_id": "b"}]},
                {"span_id": "b", "service": "b", "path": "/b", "distribution": {"type": "constant", "constant_ms": 1}, "children": [{"span_id": "a"}]},
            ],
        }
        with self.assertRaises(ValueError):
            live.compute_request_ideal_latency_ms(template, request_id="r1", process_seed="seed")


class SummaryTest(unittest.TestCase):
    def test_shed_and_failed_requests_are_misses(self):
        def row(latency, slo, status, shed=False):
            return {"latency_ms": latency, "slo_ms": slo, "ok": status == 200, "shed": shed, "ideal_latency_ms": 1.0}

        items = [row(10, 20, 200), row(30, 20, 200), row(5, 20, 503, shed=True), row(5, 20, 502)]
        out = live.summarize_requests(items, window_s=2.0)
        self.assertEqual((out["count"], out["ok_count"], out["shed_count"], out["error_count"]), (4, 2, 1, 1))
        self.assertAlmostEqual(out["miss_rate"], 3 / 4)
        self.assertAlmostEqual(out["miss_rate_ok_only"], 1 / 2)
        self.assertAlmostEqual(out["goodput_rps"], 0.5)
        self.assertEqual(out["p99_on_time_ms"], 10)

    def test_shed_detection(self):
        self.assertTrue(live.is_shed_response(503, "shed:queue full"))
        self.assertFalse(live.is_shed_response(503, "upstream connect error"))
        self.assertFalse(live.is_shed_response(200, "shed:"))
        self.assertTrue(live.is_shed_response(502, '{"error": "call http://x/op: dropped by admission queue bound"}'))
        self.assertFalse(live.is_shed_response(502, "call http://x/op returned 503"))


if __name__ == "__main__":
    unittest.main()
