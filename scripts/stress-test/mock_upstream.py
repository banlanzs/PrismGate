#!/usr/bin/env python3
"""确定性 OpenAI 兼容 Mock 上游。

用于网关基准测试，不连接任何真实模型服务。支持：
  - 固定首包延迟和 SSE chunk 间隔
  - 固定 chunk 数
  - 固定 HTTP 状态码
  - 在指定 chunk 后断开连接

示例：
  python mock_upstream.py --port 18080 --delay-ms 5 --chunk-delay-ms 10 --chunks 8
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from dataclasses import dataclass, replace
from http import HTTPStatus
from typing import Dict, Optional, Tuple


MAX_BODY_BYTES = 2 * 1024 * 1024
MAX_DELAY_MS = 60_000
MAX_CHUNKS = 256


@dataclass(frozen=True)
class MockSettings:
    delay_ms: int = 0
    chunk_delay_ms: int = 10
    chunks: int = 4
    status: int = 200
    disconnect_after: int = 0


def _bounded_int(value: str, minimum: int, maximum: int) -> int:
    parsed = int(value)
    return max(minimum, min(maximum, parsed))


def settings_from_headers(base: MockSettings, headers: Dict[str, str]) -> MockSettings:
    """允许直接调用 Mock 时用请求头覆盖单次行为，网关基准通常使用进程级参数。"""
    values = {}
    for header, field, minimum, maximum in (
            ("x-mock-delay-ms", "delay_ms", 0, MAX_DELAY_MS),
            ("x-mock-chunk-delay-ms", "chunk_delay_ms", 0, MAX_DELAY_MS),
            ("x-mock-chunks", "chunks", 1, MAX_CHUNKS),
            ("x-mock-status", "status", 100, 599),
            ("x-mock-disconnect-after", "disconnect_after", 0, MAX_CHUNKS)):
        raw = headers.get(header)
        if raw is not None:
            try:
                values[field] = _bounded_int(raw, minimum, maximum)
            except ValueError:
                continue
    return replace(base, **values)


def _json_bytes(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _error_body(status: int) -> bytes:
    return _json_bytes({
        "error": {
            "message": f"mock upstream returned HTTP {status}",
            "type": "mock_error",
            "code": f"mock_{status}",
        }
    })


def _model_from_body(body: bytes) -> str:
    try:
        value = json.loads(body)
        model = value.get("model")
        return model if isinstance(model, str) and model else "mock-model"
    except (ValueError, TypeError):
        return "mock-model"


def _non_stream_body(model: str) -> bytes:
    return _json_bytes({
        "id": "chatcmpl-mock",
        "object": "chat.completion",
        "created": 1_700_000_000,
        "model": model,
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": "mock-response"},
            "finish_reason": "stop",
        }],
        "usage": {
            "prompt_tokens": 5,
            "completion_tokens": 3,
            "total_tokens": 8,
        },
    })


def _stream_events(model: str, chunks: int) -> list[bytes]:
    events: list[bytes] = []
    for index in range(chunks):
        content = "mock-response"[index:index + 1] or "x"
        finish_reason = "stop" if index == chunks - 1 else None
        events.append(_json_bytes({
            "id": "chatcmpl-mock",
            "object": "chat.completion.chunk",
            "created": 1_700_000_000,
            "model": model,
            "choices": [{
                "index": 0,
                "delta": {"role": "assistant" if index == 0 else None, "content": content},
                "finish_reason": finish_reason,
            }],
        }))
    # 单独的 usage 尾事件，覆盖网关对 include_usage 的解析路径。
    events.append(_json_bytes({
        "id": "chatcmpl-mock",
        "object": "chat.completion.chunk",
        "created": 1_700_000_000,
        "model": model,
        "choices": [],
        "usage": {"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8},
    }))
    return events


async def _read_request(reader: asyncio.StreamReader) -> Optional[Tuple[str, str, Dict[str, str], bytes, bool]]:
    try:
        request_line = await asyncio.wait_for(reader.readline(), timeout=30)
    except asyncio.TimeoutError:
        return None
    if not request_line:
        return None
    parts = request_line.decode("latin-1").strip().split()
    if len(parts) != 3:
        return None

    headers: Dict[str, str] = {}
    for _ in range(100):
        line = await reader.readline()
        if not line or line in (b"\r\n", b"\n"):
            break
        name, separator, value = line.decode("latin-1").partition(":")
        if separator:
            headers[name.strip().lower()] = value.strip()

    try:
        content_length = int(headers.get("content-length", "0"))
    except ValueError:
        content_length = 0
    if content_length < 0 or content_length > MAX_BODY_BYTES:
        return parts[0], parts[1], headers, b"", False
    body = await reader.readexactly(content_length) if content_length else b""
    keep_alive = parts[2] == "HTTP/1.1" and headers.get("connection", "").lower() != "close"
    return parts[0], parts[1], headers, body, keep_alive


async def _write_headers(writer: asyncio.StreamWriter, status: int,
                         headers: Dict[str, str], keep_alive: bool) -> None:
    try:
        reason = HTTPStatus(status).phrase
    except ValueError:
        reason = "Mock Status"
    lines = [f"HTTP/1.1 {status} {reason}\r\n"]
    for name, value in headers.items():
        lines.append(f"{name}: {value}\r\n")
    lines.append(f"Connection: {'keep-alive' if keep_alive else 'close'}\r\n")
    lines.append("\r\n")
    writer.write("".join(lines).encode("latin-1"))
    await writer.drain()


async def _send_json(writer: asyncio.StreamWriter, status: int, body: bytes,
                     keep_alive: bool) -> None:
    await _write_headers(writer, status, {
        "Content-Type": "application/json; charset=utf-8",
        "Content-Length": str(len(body)),
    }, keep_alive)
    writer.write(body)
    await writer.drain()


async def _write_chunk(writer: asyncio.StreamWriter, payload: bytes) -> None:
    writer.write(f"{len(payload):X}\r\n".encode("ascii"))
    writer.write(payload)
    writer.write(b"\r\n")
    await writer.drain()


async def _send_stream(writer: asyncio.StreamWriter, model: str,
                       settings: MockSettings, keep_alive: bool) -> bool:
    await asyncio.sleep(settings.delay_ms / 1000)
    await _write_headers(writer, 200, {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-cache",
        "Transfer-Encoding": "chunked",
    }, keep_alive)

    events = _stream_events(model, settings.chunks)
    sent = 0
    for event in events:
        if sent:
            await asyncio.sleep(settings.chunk_delay_ms / 1000)
        await _write_chunk(writer, b"data: " + event + b"\n\n")
        sent += 1
        if settings.disconnect_after and sent >= settings.disconnect_after:
            return False
    await _write_chunk(writer, b"data: [DONE]\n\n")
    writer.write(b"0\r\n\r\n")
    await writer.drain()
    return keep_alive


async def _handle_request(writer: asyncio.StreamWriter, request: tuple,
                          base_settings: MockSettings) -> bool:
    method, path, headers, body, keep_alive = request
    settings = settings_from_headers(base_settings, headers)

    if method == "GET" and path in ("/health", "/healthz"):
        await _send_json(writer, 200, _json_bytes({"status": "ok"}), keep_alive)
        return keep_alive
    if method == "GET" and path == "/v1/models":
        await _send_json(writer, 200, _json_bytes({
            "object": "list",
            "data": [{"id": "mock-model", "object": "model", "owned_by": "mock"}],
        }), keep_alive)
        return keep_alive
    if method != "POST" or path != "/v1/chat/completions":
        await _send_json(writer, 404, _error_body(404), keep_alive)
        return keep_alive

    try:
        parsed = json.loads(body)
    except (ValueError, TypeError):
        await _send_json(writer, 400, _error_body(400), keep_alive)
        return keep_alive
    if not isinstance(parsed, dict):
        await _send_json(writer, 400, _error_body(400), keep_alive)
        return keep_alive

    if settings.status != 200:
        await asyncio.sleep(settings.delay_ms / 1000)
        await _send_json(writer, settings.status, _error_body(settings.status), keep_alive)
        return keep_alive

    model = _model_from_body(body)
    if bool(parsed.get("stream")):
        return await _send_stream(writer, model, settings, keep_alive)

    await asyncio.sleep(settings.delay_ms / 1000)
    await _send_json(writer, 200, _non_stream_body(model), keep_alive)
    return keep_alive


async def _client_connected(reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                            settings: MockSettings) -> None:
    try:
        while not writer.is_closing():
            request = await _read_request(reader)
            if request is None:
                break
            keep_alive = await _handle_request(writer, request, settings)
            if not keep_alive:
                break
    except (asyncio.IncompleteReadError, ConnectionError, BrokenPipeError):
        pass
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, BrokenPipeError):
            pass


async def start_server(host: str, port: int, settings: MockSettings) -> asyncio.AbstractServer:
    return await asyncio.start_server(
        lambda reader, writer: _client_connected(reader, writer, settings),
        host,
        port,
        limit=MAX_BODY_BYTES,
    )


def _env_int(name: str, default: int, minimum: int, maximum: int) -> int:
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        return _bounded_int(raw, minimum, maximum)
    except ValueError:
        return default


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="PrismGate 确定性 OpenAI Mock 上游")
    parser.add_argument("--host", default=os.environ.get("MOCK_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=_env_int("MOCK_PORT", 18080, 1, 65535))
    parser.add_argument("--delay-ms", type=int,
                        default=_env_int("MOCK_DELAY_MS", 0, 0, MAX_DELAY_MS))
    parser.add_argument("--chunk-delay-ms", type=int,
                        default=_env_int("MOCK_CHUNK_DELAY_MS", 10, 0, MAX_DELAY_MS))
    parser.add_argument("--chunks", type=int,
                        default=_env_int("MOCK_CHUNKS", 4, 1, MAX_CHUNKS))
    parser.add_argument("--status", type=int,
                        default=_env_int("MOCK_STATUS", 200, 100, 599))
    parser.add_argument("--disconnect-after", type=int,
                        default=_env_int("MOCK_DISCONNECT_AFTER", 0, 0, MAX_CHUNKS))
    return parser.parse_args()


async def main() -> None:
    args = parse_args()
    settings = MockSettings(args.delay_ms, args.chunk_delay_ms, args.chunks,
                            args.status, args.disconnect_after)
    server = await start_server(args.host, args.port, settings)
    sockets = server.sockets or []
    bound = sockets[0].getsockname() if sockets else (args.host, args.port)
    print(f"MOCK_UPSTREAM_READY host={bound[0]} port={bound[1]} "
          f"delay_ms={settings.delay_ms} chunk_delay_ms={settings.chunk_delay_ms} "
          f"chunks={settings.chunks} status={settings.status} "
          f"disconnect_after={settings.disconnect_after}", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
