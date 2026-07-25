#!/usr/bin/env python3
"""用临时数据库渠道执行真实网关 Chat/SSE 端到端基准。

脚本会：
  1. 启动确定性本地 Mock 上游；
  2. 在 MySQL 中创建唯一临时渠道、Key 和模型映射；
  3. 通过网关真实入口执行短请求和/或 SSE；
  4. 输出延迟、TTFT、错误率和网关分段指标；
  5. 默认删除临时配置及其 usage_log，不触碰既有渠道。

Docker 网关默认使用 ``host.docker.internal`` 访问宿主机 Mock；
宿主机直接运行网关时请传 ``--upstream-host 127.0.0.1``。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import re
import sys
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Optional


READY_PORT = re.compile(r"\bport=(\d+)\b")
SCRIPT_DIR = Path(__file__).resolve().parent


@dataclass(frozen=True)
class Config:
    gateway_url: str = "http://127.0.0.1:8899"
    upstream_url: Optional[str] = None
    upstream_host: str = "host.docker.internal"
    mock_bind_host: str = "0.0.0.0"
    mock_port: int = 0
    mock_delay_ms: int = 5
    mock_chunk_delay_ms: int = 10
    mock_chunks: int = 4
    mock_disconnect_after: int = 0
    api_key: str = "sk-gateway-root"
    model: str = "mock-model"
    scenario: str = "both"
    requests: int = 12
    concurrency: int = 4
    timeout_seconds: float = 30.0
    connect_timeout_seconds: float = 5.0
    stream_read_delay_ms: int = 0
    trust_env: bool = False
    db_host: str = "127.0.0.1"
    db_port: int = 3307
    db_user: str = "root"
    db_password: str = "root"
    db_name: str = "prism_gate"
    output: Optional[str] = None
    keep_channel: bool = False


@dataclass(frozen=True)
class RequestResult:
    latency_ms: float
    ttft_ms: Optional[float]
    status: int
    chunks: int
    error: Optional[str]


def percentile(values: list[float], p: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, math.ceil(len(ordered) * p / 100) - 1))
    return ordered[index]


def ready_port(line: str) -> Optional[int]:
    match = READY_PORT.search(line or "")
    return int(match.group(1)) if match else None


def metric_value(payload: str, metric_name: str) -> Optional[float]:
    """按样本名汇总 Prometheus 指标，忽略 HELP/TYPE 和非法值。"""
    total = 0.0
    found = False
    for raw in payload.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.split()
        if len(fields) < 2 or fields[0].split("{", 1)[0] != metric_name:
            continue
        try:
            value = float(fields[1])
        except ValueError:
            continue
        if math.isfinite(value):
            total += value
            found = True
    return total if found else None


def build_body(model: str, streaming: bool) -> dict[str, Any]:
    body: dict[str, Any] = {
        "model": model,
        "messages": [{"role": "user", "content": "benchmark"}],
        "max_tokens": 8,
    }
    if streaming:
        body["stream"] = True
    return body


def public_config(config: Config) -> dict[str, Any]:
    values = asdict(config)
    values["api_key"] = "******"
    values["db_password"] = "******"
    return values


def client_ip(index: int) -> str:
    # RFC 2544/benchmark 保留段，避免把压测来源伪装成真实用户地址。
    return f"198.18.{(index // 254) % 254}.{index % 254 + 1}"


def connect_db(config: Config):
    try:
        import pymysql
    except ImportError as exc:  # pragma: no cover - 环境依赖提示
        raise RuntimeError("需要 pymysql：python -m pip install pymysql") from exc
    return pymysql.connect(
        host=config.db_host,
        port=config.db_port,
        user=config.db_user,
        password=config.db_password,
        database=config.db_name,
        charset="utf8mb4",
        autocommit=True,
    )


def create_temp_channel(conn, base_url: str, model: str) -> tuple[int, str]:
    suffix = uuid.uuid4().hex[:12]
    name = f"e2e_mock_{suffix}"
    upstream_key = f"mock-upstream-{suffix}"
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO channel "
            "(name, provider_type, protocol, base_url, api_key, weight, priority, status, fail_count, open_count) "
            "VALUES (%s, 'OPENAI', 'OPENAI_CHAT', %s, %s, 1, 0, 1, 0, 0)",
            (name, base_url.rstrip("/"), upstream_key),
        )
        channel_id = int(cur.lastrowid)
        cur.execute(
            "INSERT INTO channel_key (channel_id, key_value, key_index, status, fail_count, open_count) "
            "VALUES (%s, %s, 0, 1, 0, 0)",
            (channel_id, upstream_key),
        )
        cur.execute(
            "INSERT INTO model_mapping (gateway_model, channel_id, upstream_model, enabled) "
            "VALUES (%s, %s, %s, 1)",
            (model, channel_id, model),
        )
    return channel_id, name


def cleanup_temp_channel(conn, channel_id: int) -> None:
    """按依赖顺序清除临时渠道和由它产生的日志。"""
    with conn.cursor() as cur:
        cur.execute("DELETE FROM usage_log WHERE channel_id = %s", (channel_id,))
        cur.execute("DELETE FROM model_mapping WHERE channel_id = %s", (channel_id,))
        cur.execute("DELETE FROM channel_key WHERE channel_id = %s", (channel_id,))
        cur.execute("DELETE FROM channel WHERE id = %s", (channel_id,))


def build_mock_command(config: Config) -> list[str]:
    return [
        sys.executable,
        str(SCRIPT_DIR / "mock_upstream.py"),
        "--host",
        config.mock_bind_host,
        "--port",
        str(config.mock_port),
        "--delay-ms",
        str(config.mock_delay_ms),
        "--chunk-delay-ms",
        str(config.mock_chunk_delay_ms),
        "--chunks",
        str(config.mock_chunks),
        "--disconnect-after",
        str(config.mock_disconnect_after),
    ]

async def start_mock(config: Config):
    command = build_mock_command(config)
    process = await asyncio.create_subprocess_exec(
        *command,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        line = await asyncio.wait_for(process.stdout.readline(), timeout=5)  # type: ignore[union-attr]
    except asyncio.TimeoutError:
        process.terminate()
        await process.wait()
        raise RuntimeError("Mock 上游未在 5 秒内启动")
    text = line.decode("utf-8", errors="replace").strip()
    port = ready_port(text)
    if port is None:
        process.terminate()
        await process.wait()
        raise RuntimeError(f"无法解析 Mock 就绪输出：{text}")
    return process, port


async def stop_mock(process) -> None:
    if process is None or process.returncode is not None:
        return
    process.terminate()
    try:
        await asyncio.wait_for(process.wait(), timeout=5)
    except asyncio.TimeoutError:
        process.kill()
        await process.wait()


async def wait_gateway(httpx, base_url: str, trust_env: bool) -> None:
    async with httpx.AsyncClient(base_url=base_url, trust_env=trust_env, timeout=3.0) as client:
        for _ in range(20):
            try:
                response = await client.get("/actuator/health")
                if response.status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.5)
    raise RuntimeError(f"网关健康检查失败：{base_url}/actuator/health")


async def fetch_metrics(httpx, config: Config) -> dict[str, Optional[float]]:
    names = (
        "prismgate_gateway_route_duration_seconds_count",
        "prismgate_gateway_upstream_duration_seconds_count",
        "prismgate_gateway_ttft_seconds_count",
        "prismgate_gateway_rejections_total",
    )
    try:
        async with httpx.AsyncClient(base_url=config.gateway_url.rstrip("/"), trust_env=config.trust_env, timeout=5.0) as client:
            response = await client.get(
                "/actuator/prometheus",
                headers={"Authorization": f"Bearer {config.api_key}"},
            )
        if response.status_code != 200:
            return {name: None for name in names}
        return {name: metric_value(response.text, name) for name in names}
    except httpx.HTTPError:
        return {name: None for name in names}


async def request_once(httpx, client, config: Config, index: int, streaming: bool) -> RequestResult:
    headers = {
        "Authorization": f"Bearer {config.api_key}",
        "Content-Type": "application/json",
        "X-Forwarded-For": client_ip(index),
        "User-Agent": "PrismGate-E2E-Benchmark/1.0",
    }
    started = time.perf_counter()
    ttft: Optional[float] = None
    chunks = 0
    try:
        if streaming:
            async with client.stream(
                "POST",
                "/v1/chat/completions",
                headers=headers,
                json=build_body(config.model, True),
            ) as response:
                status = response.status_code
                inline_error: Optional[str] = None
                if status == 200:
                    async for line in response.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        data = line[5:].strip()
                        if data == "[DONE]":
                            continue
                        chunks += 1
                        if ttft is None:
                            ttft = (time.perf_counter() - started) * 1000
                        # 检测流内的内联 error 事件（如网关注入的 stream_interrupted）
                        if not inline_error:
                            try:
                                parsed = json.loads(data)
                            except json.JSONDecodeError:
                                parsed = None
                            if isinstance(parsed, dict) and "error" in parsed:
                                inline_error = json.dumps(parsed["error"])
                                status = 502
                        if config.stream_read_delay_ms > 0:
                            await asyncio.sleep(config.stream_read_delay_ms / 1000)
                error = inline_error or (None if status == 200 else (await response.aread()).decode("utf-8", errors="replace")[:200])
        else:
            response = await client.post(
                "/v1/chat/completions",
                headers=headers,
                json=build_body(config.model, False),
            )
            status = response.status_code
            error = None if status == 200 else response.text[:200]
        return RequestResult(
            latency_ms=(time.perf_counter() - started) * 1000,
            ttft_ms=ttft,
            status=status,
            chunks=chunks,
            error=error,
        )
    except Exception as exc:  # 客户端连接/超时也要进入报告
        return RequestResult(
            latency_ms=(time.perf_counter() - started) * 1000,
            ttft_ms=ttft,
            status=0,
            chunks=chunks,
            error=f"{type(exc).__name__}: {str(exc)[:160]}",
        )


async def run_scenario(httpx, config: Config, streaming: bool) -> dict[str, Any]:
    limits = httpx.Limits(
        max_connections=max(config.concurrency + 2, 4),
        max_keepalive_connections=max(config.concurrency, 2),
    )
    timeout = httpx.Timeout(config.timeout_seconds, connect=config.connect_timeout_seconds)
    semaphore = asyncio.Semaphore(config.concurrency)

    async with httpx.AsyncClient(
        base_url=config.gateway_url.rstrip("/"),
        limits=limits,
        timeout=timeout,
        trust_env=config.trust_env,
    ) as client:
        async def run(index: int) -> RequestResult:
            async with semaphore:
                return await request_once(httpx, client, config, index, streaming)

        results = await asyncio.gather(*(run(index) for index in range(config.requests)))

    latencies = [item.latency_ms for item in results]
    ttfts = [item.ttft_ms for item in results if item.ttft_ms is not None]
    successes = sum(item.status == 200 for item in results)
    return {
        "streaming": streaming,
        "requests": len(results),
        "success": successes,
        "error_rate": round((len(results) - successes) / len(results), 4) if results else 0.0,
        "latency_ms": {
            "p50": percentile(latencies, 50),
            "p95": percentile(latencies, 95),
            "p99": percentile(latencies, 99),
            "max": max(latencies) if latencies else None,
        },
        "ttft_ms": {
            "p50": percentile(ttfts, 50),
            "p95": percentile(ttfts, 95),
            "samples": len(ttfts),
        },
        "chunks": sum(item.chunks for item in results),
        "status_counts": {
            str(status): sum(item.status == status for item in results)
            for status in sorted({item.status for item in results})
        },
        "errors": [item.error for item in results if item.error][:5],
    }


def parse_args(argv: Optional[list[str]] = None) -> Config:
    parser = argparse.ArgumentParser(description="PrismGate 隔离 Mock 渠道 Chat/SSE 端到端基准")
    parser.add_argument("--gateway-url", default=Config.gateway_url)
    parser.add_argument("--upstream-url", help="完整 Mock 地址；可含 {port}，默认按 --upstream-host 生成")
    parser.add_argument("--upstream-host", default=Config.upstream_host)
    parser.add_argument("--mock-bind-host", default=Config.mock_bind_host)
    parser.add_argument("--mock-port", type=int, default=Config.mock_port)
    parser.add_argument("--mock-delay-ms", type=int, default=Config.mock_delay_ms)
    parser.add_argument("--mock-chunk-delay-ms", type=int, default=Config.mock_chunk_delay_ms)
    parser.add_argument("--mock-chunks", type=int, default=Config.mock_chunks)
    parser.add_argument("--mock-disconnect-after", type=int, default=Config.mock_disconnect_after)
    parser.add_argument("--api-key", default=Config.api_key)
    parser.add_argument("--model", default=Config.model)
    parser.add_argument("--scenario", choices=("chat", "stream", "both"), default=Config.scenario)
    parser.add_argument("--requests", type=int, default=Config.requests)
    parser.add_argument("--concurrency", type=int, default=Config.concurrency)
    parser.add_argument("--timeout", type=float, default=Config.timeout_seconds, dest="timeout_seconds")
    parser.add_argument("--connect-timeout", type=float, default=Config.connect_timeout_seconds,
                        dest="connect_timeout_seconds")
    parser.add_argument("--stream-read-delay-ms", type=int, default=Config.stream_read_delay_ms)
    parser.add_argument("--trust-env", action="store_true", default=Config.trust_env)
    parser.add_argument("--db-host", default=Config.db_host)
    parser.add_argument("--db-port", type=int, default=Config.db_port)
    parser.add_argument("--db-user", default=Config.db_user)
    parser.add_argument("--db-password", default=Config.db_password)
    parser.add_argument("--db-name", default=Config.db_name)
    parser.add_argument("--output")
    parser.add_argument("--keep-channel", action="store_true")
    values = vars(parser.parse_args(argv))
    return Config(**values)


async def async_main(config: Config) -> int:
    try:
        import httpx
    except ImportError:
        print("需要 httpx：python -m pip install httpx", file=sys.stderr)
        return 2

    process = None
    conn = None
    channel_id: Optional[int] = None
    report: dict[str, Any] = {"config": public_config(config)}
    try:
        process, port = await start_mock(config)
        upstream_url = config.upstream_url.format(port=port) if config.upstream_url else f"http://{config.upstream_host}:{port}"
        report["upstream_url"] = upstream_url
        conn = connect_db(config)
        channel_id, channel_name = create_temp_channel(conn, upstream_url, config.model)
        report["temporary_channel"] = {"id": channel_id, "name": channel_name}
        print(f"临时渠道已创建：id={channel_id}, upstream={upstream_url}")

        await wait_gateway(httpx, config.gateway_url.rstrip("/"), config.trust_env)
        report["metrics_before"] = await fetch_metrics(httpx, config)
        scenarios = (False, True) if config.scenario == "both" else (config.scenario == "stream",)
        report["scenarios"] = []
        for streaming in scenarios:
            result = await run_scenario(httpx, config, streaming)
            report["scenarios"].append(result)
            label = "stream" if streaming else "chat"
            print(f"{label}: success={result['success']}/{result['requests']} "
                  f"p95={result['latency_ms']['p95']!r}ms ttft_p95={result['ttft_ms']['p95']!r}ms")
        report["metrics_after"] = await fetch_metrics(httpx, config)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        if config.output:
            output = Path(config.output)
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
            print(f"报告已写入：{output}")
        return 0
    finally:
        if conn is not None and channel_id is not None and not config.keep_channel:
            try:
                cleanup_temp_channel(conn, channel_id)
                print(f"临时渠道已清理：id={channel_id}")
            except Exception as exc:
                print(f"[WARN] 临时渠道清理失败：{exc}", file=sys.stderr)
        if conn is not None:
            conn.close()
        await stop_mock(process)


def main() -> int:
    try:
        return asyncio.run(async_main(parse_args()))
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        print(f"[ERROR] {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
