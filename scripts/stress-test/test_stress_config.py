import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from stress_test import (
    Config,
    attach_gateway_metric_deltas,
    build_request,
    client_ip_for_index,
    parse_prometheus_metric,
)


class StressConfigTest(unittest.TestCase):

    def test_ip_pool_has_unique_reserved_addresses(self):
        values = [client_ip_for_index(i, 4096) for i in range(4096)]

        self.assertEqual(len(values), len(set(values)))
        self.assertTrue(all(value.startswith("198.18.") for value in values))

    def test_build_request_uses_explicit_client_ip(self):
        request = build_request("chat", "test-key", "mock-model",
                                client_ip="198.18.1.1")

        self.assertEqual(request["headers"]["X-Forwarded-For"], "198.18.1.1")
        self.assertEqual(request["json"]["model"], "mock-model")

    def test_http2_is_opt_in(self):
        self.assertFalse(Config().http2)

    def test_system_proxy_is_opt_in_for_local_benchmarks(self):
        self.assertFalse(Config().trust_env)

    def test_parses_prometheus_counter_with_labels(self):
        payload = """
# HELP prismgate_response_cache_hits_total Response cache hits
# TYPE prismgate_response_cache_hits_total counter
prismgate_response_cache_hits_total{application="prism-gate"} 12.0
"""

        self.assertEqual(
            parse_prometheus_metric(payload, "prismgate_response_cache_hits_total"),
            12.0,
        )

    def test_attaches_cache_metric_delta_without_fabricating_missing_values(self):
        summary = {"by_scenario": {"cache": {"cache_hits": None}}}

        attach_gateway_metric_deltas(
            summary,
            {"cache_requests": 10.0, "cache_hits": 3.0},
            {"cache_requests": 30.0, "cache_hits": 11.0},
            ["cache"],
        )

        self.assertEqual(summary["gateway_metrics"]["cache_requests_delta"], 20)
        self.assertEqual(summary["gateway_metrics"]["cache_hits_delta"], 8)
        self.assertEqual(summary["gateway_metrics"]["cache_hit_rate"], 0.4)
        self.assertEqual(summary["by_scenario"]["cache"]["cache_hits"], 8)

        unavailable = {"by_scenario": {"cache": {"cache_hits": None}}}
        attach_gateway_metric_deltas(unavailable, {}, {}, ["cache"])
        self.assertIsNone(unavailable["gateway_metrics"]["cache_hits_delta"])
        self.assertIsNone(unavailable["by_scenario"]["cache"]["cache_hits"])
