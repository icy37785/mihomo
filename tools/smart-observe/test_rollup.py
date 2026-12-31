import json
import unittest
from rollup import Rollup


class RollupTest(unittest.TestCase):
    def test_live_windows_are_separate_from_receipt_totals(self):
        rows = []
        self.info = lambda line: rows.append(json.loads(line))
        stats = Rollup(self)
        base = dict(time="2026-12-30T10:00:00", flow_id="private")
        stats.record(dict(base, event="smart_route_selected", network="udp", chains=["YouTube"],
                          candidate_audit=dict(pool_id=1, members=2, exits=2, video_cdn=1)))
        for domain, size in (("googlevideo.com", 100), ("googlevideo.com", 0), ("live.example", 30)):
            stats.record(dict(base, event="smart_media_window", media_domain=domain, downloaded_bytes=size))
        stats.record(dict(base, outcome="response", downloaded_bytes=100))
        stats.flush()
        counts = rows[0]["counts"]
        self.assertEqual(counts["youtube_windows"], 2)
        self.assertEqual(counts["youtube_empty_windows"], 1)
        self.assertEqual(counts["youtube_window_bytes"], 100)
        self.assertEqual(counts["other_media_window_bytes"], 30)
        self.assertEqual(counts["bytes"], 100)
        self.assertNotIn("googlevideo.com", str(rows))

    def test_delta_and_eviction(self):
        rows = []
        self.info = lambda line: rows.append(json.loads(line))
        stats = Rollup(self, limit=1)
        selection = dict(time="2026-12-23T10:59:00", event="smart_route_selected",
                         chains=["private", "YouTube"], network="tcp",
                         delivered_endpoint_id="a"*32, preferred_endpoint_id="b"*32,
                         candidate_audit=dict(pool_id=12, members=5, exits=4, video_cdn=1, delivery_cold=1, reliability_promoted=1))
        for flow in ("old", "new"):
            stats.record(dict(selection, flow_id=flow))
        stats.flush()
        for flow in ("old", "new", "new"):
            stats.record(dict(time="2026-12-23T11:01:00", flow_id=flow, outcome="response",
                              health_action="late_avoid", selection_elapsed_ms=50, first_response_ms=950))
        stats.flush()
        stats.flush()
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["counts"], {"selected": 2, "alternate": 2, "delivery_cold": 2, "reliability_promoted": 2})
        self.assertEqual(rows[1]["counts"]["response"], 1)
        self.assertEqual(rows[1]["counts"]["wait_ge_1s"], 1)
        self.assertEqual(rows[1]["counts"]["late_avoid"], 1)
        self.assertEqual(rows[1]["hour"], "2026-12-23T11")
        self.assertNotIn("private", str(rows))

    def test_cache_reasons_and_temporary_promotions(self):
        rows = []
        self.info = lambda line: rows.append(json.loads(line))
        stats = Rollup(self)
        flags = ("cache_miss", "cache_expired", "cache_changed", "cache_target_skip",
                 "cache_exit_skip", "delivery_spread")
        for flag in flags:
            audit = dict(pool_id=3, members=4, exits=3)
            audit[flag] = 1
            if flag.endswith("_skip"):
                audit["delivery_replacement"] = 1
            stats.record(dict(time="2026-12-26T22:23:00", event="smart_route_selected",
                              flow_id=flag, chains=["private", "GitHub"], network="tcp",
                              candidate_audit=audit))
        stats.flush()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["counts"], dict.fromkeys(flags, 1) |
                         {"selected": 6, "delivery_replacement": 2})
        self.assertNotIn("private", str(rows))

    def test_quality_decision_and_shared_slowdown(self):
        rows = []
        self.info = lambda line: rows.append(json.loads(line))
        stats = Rollup(self)
        flags = ("delivery_relative", "delivery_trial", "delivery_filtered", "delivery_cooling",
                 "delivery_priority", "delivery_no_history", "delivery_keep_native",
                 "delivery_no_gain", "delivery_single", "delivery_bypass")
        for flag in flags:
            audit = dict(pool_id=1, members=3, exits=3)
            audit[flag] = 1
            stats.record(dict(time="2026-12-26T23:20:00", event="smart_route_selected",
                              flow_id=flag, chains=["private", "AI"], network="tcp",
                              candidate_audit=audit))
        stats.record(dict(time="2026-12-26T23:20:05", flow_id=flags[0],
                          outcome="response", health_action="late_shared"))
        stats.flush()
        counts = rows[0]["counts"]
        for flag in flags + ("late_shared",):
            self.assertEqual(counts[flag], 1)
        self.assertNotIn("private", str(rows))

    def test_winner_timing(self):
        rows = []
        self.info = lambda line: rows.append(json.loads(line))
        stats = Rollup(self)
        for endpoint, start in (("a", 0), ("b", 860)):
            stats.record(dict(time="2026-12-28T05:00:00", event="smart_route_selected",
                              flow_id=endpoint, chains=["private", "AI"], network="tcp",
                              preferred_endpoint_id="a", delivered_endpoint_id=endpoint,
                              candidate_audit=dict(pool_id=1, members=2, exits=2,
                                                   winner_start_ms=start, winner_dial_ms=80,
                                                   delivery_head_trial=1)))
        stats.flush()
        counts = rows[0]["counts"]
        self.assertEqual(counts["delivery_head_trial"], 2)
        self.assertEqual(counts["alternate_start_ms"], 860)
        self.assertEqual(counts["alternate_dial_ms"], 80)
        self.assertEqual(counts["primary_start_ms"], 0)
        self.assertEqual(counts["primary_timed"], 1)
