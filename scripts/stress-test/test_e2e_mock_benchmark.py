import asyncio
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from e2e_mock_benchmark import (  # noqa: E402
    build_body,
    build_mock_command,
    client_ip,
    metric_value,
    parse_args,
    percentile,
    public_config,
    ready_port,
    Config,
)


class E2EMockBenchmarkTest(unittest.TestCase):

    def test_parses_mock_ready_port(self):
        self.assertEqual(
            ready_port("MOCK_UPSTREAM_READY host=127.0.0.1 port=43210 delay_ms=5"),
            43210,
        )
        self.assertIsNone(ready_port("not ready"))

    def test_builds_stream_and_non_stream_payloads(self):
        self.assertNotIn("stream", build_body("mock-model", False))
        self.assertTrue(build_body("mock-model", True)["stream"])

    def test_percentile_and_benchmark_ip_are_deterministic(self):
        self.assertEqual(percentile([30.0, 10.0, 20.0], 50), 20.0)
        self.assertEqual(client_ip(0), "198.18.0.1")
        self.assertEqual(client_ip(254), "198.18.1.1")

    def test_metric_parser_sums_labeled_samples(self):
        payload = """
# HELP prismgate_gateway_rejections_total rejected
# TYPE prismgate_gateway_rejections_total counter
prismgate_gateway_rejections_total{reason=\"concurrency\"} 2
prismgate_gateway_rejections_total{reason=\"other\"} 3
"""
        self.assertEqual(metric_value(payload, "prismgate_gateway_rejections_total"), 5.0)
        self.assertIsNone(metric_value(payload, "missing_metric"))

    def test_report_config_redacts_credentials(self):
        values = public_config(Config(api_key="secret-key", db_password="secret-password"))

        self.assertEqual(values["api_key"], "******")
        self.assertEqual(values["db_password"], "******")
        self.assertNotIn("secret-key", values.values())
        self.assertNotIn("secret-password", values.values())



    def test_cli_and_mock_command_support_disconnect_slow_consumer_and_trust_env(self):
        config = parse_args([
            "--mock-disconnect-after", "3",
            "--stream-read-delay-ms", "25",
            "--trust-env",
        ])

        self.assertEqual(config.mock_disconnect_after, 3)
        self.assertEqual(config.stream_read_delay_ms, 25)
        self.assertTrue(config.trust_env)
        command = build_mock_command(config)
        self.assertIn("--disconnect-after", command)
        self.assertEqual(command[command.index("--disconnect-after") + 1], "3")


    def test_request_once_treats_inline_stream_error_as_failure(self):
        class FakeStreamResponse:
            def __init__(self, status_code, lines):
                self.status_code = status_code
                self._lines = lines

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def aiter_lines(self):
                for line in self._lines:
                    yield line

            async def aread(self):
                return b""

        class FakeClient:
            def stream(self, *args, **kwargs):
                return FakeStreamResponse(200, [
                    "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}",
                    "data: {\"error\":{\"message\":\"stream dropped\",\"code\":\"stream_interrupted\"}}",
                    "data: [DONE]",
                ])

        from e2e_mock_benchmark import request_once
        result = asyncio.run(request_once(None, FakeClient(), Config(), 0, True))

        self.assertEqual(result.status, 502)
        self.assertEqual(result.chunks, 2)
        self.assertIn("stream dropped", result.error)

if __name__ == "__main__":
    unittest.main()
