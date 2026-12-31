"""Bounded, incremental counters for the sanitized Smart decision stream."""
from collections import Counter, OrderedDict, defaultdict
import json
import time


class Rollup:
    def __init__(self, output, limit=8192):
        self.output = output
        self.limit = limit
        self.pending = OrderedDict()
        self.counts = defaultdict(Counter)
        self.next_flush = 0

    def record(self, row):
        now = time.monotonic()
        if now >= self.next_flush:
            self.flush()
            self.next_flush = now + 300
        flow = row.get("flow_id")
        if not flow:
            return
        event = row.get("event")
        hour = row["time"][:13]
        if event == "smart_route_selected":
            audit = row.get("candidate_audit", {})
            chains = row.get("chains") or []
            if not chains or "pool_id" not in audit:
                return
            video = bool(audit.get("video_cdn"))
            endpoint = row.get("delivered_endpoint_id", "")
            # Only retain opaque CDN fingerprints, never names or destinations.
            route = endpoint if video and len(endpoint) == 32 and all(
                c in "0123456789abcdef" for c in endpoint) else ""
            key = (chains[-1], row["network"], audit["pool_id"], audit["members"],
                   audit["exits"], video, route)
            self.pending[flow] = key
            if len(self.pending) > self.limit:
                self.pending.popitem(last=False)
            counts = self.counts[hour, key]
            counts["selected"] += 1
            for flag in ("reliability_promoted", "delivery_cold", "delivery_stalls", "delivery_probation",
                         "cache_miss", "cache_expired", "cache_changed", "cache_target_skip",
                         "cache_exit_skip", "delivery_replacement", "delivery_spread",
                         "delivery_relative", "delivery_trial", "delivery_head_trial", "delivery_filtered", "delivery_cooling",
                         "delivery_priority", "delivery_no_history", "delivery_keep_native",
                         "delivery_no_gain", "delivery_single", "delivery_bypass"):
                if audit.get(flag):
                    counts[flag] += 1
            alternate = endpoint and row.get("preferred_endpoint_id") != endpoint
            if alternate:
                counts["alternate"] += 1
            if "winner_start_ms" in audit and "winner_dial_ms" in audit:
                prefix = "alternate_" if alternate else "primary_"
                counts[prefix + "timed"] += 1
                counts[prefix + "start_ms"] += audit["winner_start_ms"]
                counts[prefix + "dial_ms"] += audit["winner_dial_ms"]
        elif event == "smart_media_window" and flow in self.pending:
            counts = self.counts[hour, self.pending[flow]]
            prefix = "youtube_" if row.get("media_domain") == "googlevideo.com" else "other_media_"
            counts[prefix + "windows"] += 1
            counts[prefix + "window_bytes"] += row["downloaded_bytes"]
            if not row["downloaded_bytes"]:
                counts[prefix + "empty_windows"] += 1
        elif event == "smart_media_health" and flow in self.pending:
            self.counts[hour, self.pending[flow]][row["health_action"]] += 1
        elif "outcome" in row and flow in self.pending:
            counts = self.counts[hour, self.pending.pop(flow)]
            counts[row["outcome"]] += 1
            action = row.get("health_action")
            if action in ("late_avoid", "late_recovered", "late_shared"):
                counts[action] += 1
            counts["bytes"] += row.get("downloaded_bytes", 0)
            if "first_response_ms" in row:
                wait = row["first_response_ms"] + row.get("selection_elapsed_ms", 0)
                counts["replies"] += 1
                counts["wait_ms"] += wait
                if wait >= 1000:
                    counts["wait_ge_1s"] += 1
            if row.get("downloaded_bytes", 0) >= 2 << 20 and row.get("sustained_bytes_per_second", 0) > 0:
                counts["rated"] += 1
                counts["rate_sum"] += round(row["sustained_bytes_per_second"])

    def flush(self):
        for (hour, key), counts in self.counts.items():
            fields = ("business", "network", "pool_id", "members", "exits", "video_cdn", "endpoint")
            self.output.info(json.dumps(dict(zip(fields, key), hour=hour, counts=counts),
                                        ensure_ascii=False, separators=(",", ":")))
        self.counts.clear()
