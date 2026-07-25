import asyncio
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from mock_upstream import MockSettings, start_server


class MockUpstreamTest(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        self.server = await start_server("127.0.0.1", 0, MockSettings(
            delay_ms=0, chunk_delay_ms=0, chunks=3, status=200))
        self.port = self.server.sockets[0].getsockname()[1]

    async def asyncTearDown(self):
        self.server.close()
        await self.server.wait_closed()

    async def request(self, body, headers=None):
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        payload = json.dumps(body).encode("utf-8")
        request_headers = {
            "Host": "mock",
            "Content-Type": "application/json",
            "Content-Length": str(len(payload)),
            "Connection": "close",
        }
        if headers:
            request_headers.update(headers)
        lines = ["POST /v1/chat/completions HTTP/1.1\r\n"]
        lines.extend(f"{name}: {value}\r\n" for name, value in request_headers.items())
        writer.write(("".join(lines) + "\r\n").encode("latin-1") + payload)
        await writer.drain()

        status_line = await reader.readline()
        status = int(status_line.split()[1])
        response_headers = {}
        while True:
            line = await reader.readline()
            if line in (b"\r\n", b"\n", b""):
                break
            name, value = line.decode("latin-1").split(":", 1)
            response_headers[name.lower()] = value.strip()

        chunks = []
        if response_headers.get("transfer-encoding") == "chunked":
            while True:
                size = int((await reader.readline()).strip(), 16)
                if size == 0:
                    await reader.readline()
                    break
                chunks.append(await reader.readexactly(size))
                await reader.readexactly(2)
        else:
            length = int(response_headers.get("content-length", "0"))
            chunks.append(await reader.readexactly(length))
        writer.close()
        await writer.wait_closed()
        return status, b"".join(chunks)

    async def test_non_stream_response_is_deterministic(self):
        status, body = await self.request({"model": "mock-model", "stream": False})

        self.assertEqual(status, 200)
        parsed = json.loads(body)
        self.assertEqual(parsed["model"], "mock-model")
        self.assertEqual(parsed["usage"]["total_tokens"], 8)
        self.assertEqual(parsed["choices"][0]["message"]["content"], "mock-response")

    async def test_stream_response_has_fixed_chunks_and_done(self):
        status, body = await self.request({"model": "mock-model", "stream": True})

        self.assertEqual(status, 200)
        text = body.decode("utf-8")
        self.assertEqual(text.count("chat.completion.chunk"), 4)
        self.assertIn("data: [DONE]", text)

    async def test_status_header_overrides_one_request(self):
        status, body = await self.request(
            {"model": "mock-model"},
            {"X-Mock-Status": "503"},
        )

        self.assertEqual(status, 503)
        self.assertIn(b"mock_503", body)


if __name__ == "__main__":
    unittest.main()
