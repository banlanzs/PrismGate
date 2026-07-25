#!/usr/bin/env python3
"""
PrismGate 全面并发压测工具
===============================
特性:
  - 异步 HTTP 客户端 (httpx + asyncio),真并发非线程池模拟
  - API Key 池化: 每虚拟用户独立 key,规避用户级限流(60/min/key)
  - 多场景: 非流式/流式/跨协议/缓存命中/混合
  - Docker 容器资源实时监控 (CPU/MEM/NET IO)
  - 延迟分位数: p50/p75/p90/p95/p99/p999 (水库采样, O(1) 内存)
  - 自动报告: JSON 结构化 + 可读文本 + 延迟分布直方图

用法:
  # 1) 先跑 setup.sh 创建测试用户
  # 2) 运行压测
  python stress_test.py --api-keys-file test_keys.txt --max-concurrency 1000

  # 快速冒烟 (100 并发 / 60s)
  python stress_test.py --api-keys-file test_keys.txt --max-concurrency 100 --duration 60

  # 全场景混合压测
  python stress_test.py --api-keys-file test_keys.txt --max-concurrency 1000 --scenario mixed

依赖: pip install httpx
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import random
import subprocess
import sys
import textwrap
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

try:
    import httpx
except ImportError:
    print("需要 httpx 库, 请运行: pip install httpx")
    sys.exit(1)

# ---------------------------------------------------------------------------
# 类型与配置
# ---------------------------------------------------------------------------

@dataclass
class Config:
    """压测配置,全部可通过 CLI 覆盖."""
    base_url: str = "http://localhost:8899"
    api_keys_file: str = "test_keys.txt"
    api_key: Optional[str] = None
    fixed_model: Optional[str] = None
    output_dir: str = "results"

    # 并发与时长
    max_concurrency: int = 1000          # 峰值并发数
    duration_seconds: int = 420          # 总时长(含 ramp-up/ramp-down)
    ramp_up_seconds: int = 120           # 爬坡时长(线性递增)
    sustain_seconds: int = 180           # 稳态保持时长
    ramp_down_seconds: int = 120         # 降载时长(线性递减)
    request_interval_ms: int = 0         # 每连接请求间隔(0=一发即停)

    # 场景
    scenario: str = "chat"               # chat | stream | cross | cache | mixed

    # HTTP
    request_timeout_seconds: float = 60.0
    connect_timeout_seconds: float = 10.0
    http2: bool = False                 # 网关服务端未显式开启 HTTP/2，默认关闭避免失真
    trust_env: bool = False             # 本地基准不继承系统代理；远端测试可显式开启
    ip_pool_size: int = 4096            # 足够大的来源 IP 池，避免 IP 限流成为瓶颈

    # 监控
    docker_monitor_interval: float = 5.0 # 秒
    no_docker_monitor: bool = False      # 禁用 Docker 监控
    progress_interval: float = 2.0

    # 采样
    latency_reservoir_size: int = 20_000 # 水库采样上限
    validate_models: bool = False         # 启动前验证模型可用性


_PROMETHEUS_GATEWAY_METRICS = {
    "cache_requests": "prismgate_response_cache_requests_total",
    "cache_hits": "prismgate_response_cache_hits_total",
}


def parse_prometheus_metric(payload: str, metric_name: str) -> Optional[float]:
    """读取一个 Prometheus 样本；同名多标签序列按总和返回。"""
    total = 0.0
    found = False
    for raw_line in payload.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.split()
        if len(fields) < 2 or fields[0].split("{", 1)[0] != metric_name:
            continue
        try:
            value = float(fields[1])
        except ValueError:
            continue
        if not math.isfinite(value):
            continue
        total += value
        found = True
    return total if found else None


async def fetch_gateway_metrics(client: httpx.AsyncClient, api_key: str) -> Dict[str, float]:
    """读取受鉴权的网关指标；不可用时返回空字典，不中断压测。"""
    try:
        response = await client.get(
            "/actuator/prometheus",
            headers={"Authorization": f"Bearer {api_key}"},
            timeout=5.0,
        )
    except httpx.HTTPError:
        return {}
    if response.status_code != 200:
        return {}

    result: Dict[str, float] = {}
    for name, prometheus_name in _PROMETHEUS_GATEWAY_METRICS.items():
        value = parse_prometheus_metric(response.text, prometheus_name)
        if value is not None:
            result[name] = value
    return result


def attach_gateway_metric_deltas(summary: Dict[str, Any], before: Dict[str, float],
                                 after: Dict[str, float], scenarios: List[str]) -> None:
    """将压测窗口内的缓存计数增量加入报告，指标缺失或重置时保留为 None。"""
    def delta(name: str) -> Optional[int]:
        start = before.get(name)
        end = after.get(name)
        if start is None or end is None or end < start:
            return None
        return int(round(end - start))

    requests_delta = delta("cache_requests")
    hits_delta = delta("cache_hits")
    hit_rate = None
    if requests_delta is not None and hits_delta is not None and requests_delta > 0:
        hit_rate = hits_delta / requests_delta

    summary["gateway_metrics"] = {
        "source": "actuator/prometheus",
        "cache_requests_delta": requests_delta,
        "cache_hits_delta": hits_delta,
        "cache_hit_rate": hit_rate,
    }
    if scenarios == ["cache"] and hits_delta is not None and "cache" in summary["by_scenario"]:
        summary["by_scenario"]["cache"]["cache_hits"] = hits_delta


# ---------------------------------------------------------------------------
# Model Pool — 从 DB 实时查询所有可用模型
# ---------------------------------------------------------------------------

@dataclass
class ModelEntry:
    model: str
    protocol: str          # channel 出口协议: OPENAI_CHAT / ANTHROPIC / GEMINI / OPENAI_RESPONSES

# 场景 → 入口路径 + 模型过滤 (按出口协议)
_SCENARIO_SPEC = {
    "chat":   {"path": "/v1/chat/completions", "protocols": None},       # None = 所有协议
    "stream": {"path": "/v1/chat/completions", "protocols": None},
    "cross":  {"path": "/v1/messages",          "protocols": None},
    "cache":  {"path": "/v1/chat/completions",  "protocols": None},
}

# 回退: DB 连不上时用
_FALLBACK_MODELS = ["deepseek-v4-flash", "deepseek-v4-pro", "glm-5.2",
                     "claude-haiku-4-5-20251001", "claude-opus-4-8"]


def discover_models() -> Dict[str, List[str]]:
    """从 MySQL 直接查询所有可用 gateway_model,按场景分组.

    返回: {"chat": [model...], "stream": [...], "cross": [...], "cache": [...]}
    每个场景包含所有已启用的 gateway_model (跨协议转换由网关 IR 层处理).
    """
    models_by_proto: Dict[str, List[str]] = {}

    try:
        # 动态导入,避免非压测场景的依赖
        import pymysql
        conn = pymysql.connect(
            host="127.0.0.1", port=3307, user="root", password="root",
            database="prism_gate", charset="utf8mb4",
        )
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT DISTINCT mm.gateway_model, c.protocol
                    FROM model_mapping mm
                    JOIN channel c ON c.id = mm.channel_id
                    WHERE mm.enabled = 1 AND c.status IN (1, 2)
                    ORDER BY c.protocol, mm.gateway_model
                """)
                for model, proto in cur.fetchall():
                    if model and proto:
                        models_by_proto.setdefault(proto, []).append(model)
        finally:
            conn.close()
    except Exception as e:
        print(f"  [WARN] DB 查询模型失败: {e}, 使用回退列表")
        return {sc: list(_FALLBACK_MODELS) for sc in _SCENARIO_SPEC}

    if not models_by_proto:
        print("  [WARN] DB 中没有可用模型, 使用回退列表")
        return {sc: list(_FALLBACK_MODELS) for sc in _SCENARIO_SPEC}

    # 去重并排序
    for proto in models_by_proto:
        models_by_proto[proto] = sorted(set(models_by_proto[proto]))

    # 全量模型列表 (所有协议合并去重)
    all_models = sorted(set(m for lst in models_by_proto.values() for m in lst))

    # 所有场景都用全量模型 (IR 层会处理协议转换)
    result = {sc: list(all_models) for sc in _SCENARIO_SPEC}

    # 打印统计
    for proto, models in sorted(models_by_proto.items()):
        print(f"    {proto}: {len(models)} models")
    print(f"    总计: {len(all_models)} 个唯一模型 (全部场景共享)")

    return result


@dataclass
class RequestResult:
    """单次请求的完整指标."""
    timestamp: float
    latency_ms: float              # 端到端耗时(含建连)
    ttfb_ms: Optional[float]       # 首字节时间(流式时为首个 SSE chunk)
    status: int                    # HTTP 状态码, 0=连接失败, -1=超时
    error: Optional[str]
    scenario: str
    tokens: Optional[int] = None   # 响应 token 数(非流式)
    chunks: int = 0                # 流式 chunk 数
    cached: bool = False
    model: str = ""                # 实际使用的模型
    profile: str = ""              # 客户端 profile 名


class ReservoirSampler:
    """水库采样: 固定容量,等概率保留, O(1) 内存."""
    def __init__(self, capacity: int):
        self.capacity = capacity
        self.samples: List[float] = []
        self._count = 0

    def add(self, value: float) -> None:
        self._count += 1
        if len(self.samples) < self.capacity:
            self.samples.append(value)
        else:
            r = random.randint(0, self._count - 1)
            if r < self.capacity:
                self.samples[r] = value

    def percentile(self, p: float) -> float:
        if not self.samples:
            return 0.0
        return float(
            sorted(self.samples)[int(math.ceil(p / 100 * len(self.samples)) - 1)]
        )

    def __len__(self) -> int:
        return self._count


@dataclass
class ScenarioStats:
    """按场景聚合的统计."""
    total: int = 0
    success: int = 0
    failed: int = 0
    latencies: ReservoirSampler = field(default_factory=lambda: ReservoirSampler(20_000))
    ttfb_samples: ReservoirSampler = field(default_factory=lambda: ReservoirSampler(10_000))
    status_counts: Dict[int, int] = field(default_factory=lambda: defaultdict(int))
    error_counts: Dict[str, int] = field(default_factory=lambda: defaultdict(int))
    total_tokens: int = 0
    total_chunks: int = 0
    cache_hits: int = 0
    model_counts: Dict[str, int] = field(default_factory=lambda: defaultdict(int))
    profile_counts: Dict[str, int] = field(default_factory=lambda: defaultdict(int))

    def record(self, r: RequestResult, model: str = "") -> None:
        self.total += 1
        self.latencies.add(r.latency_ms)
        if r.ttfb_ms is not None:
            self.ttfb_samples.add(r.ttfb_ms)
        self.status_counts[r.status] += 1
        if r.status == 200:
            self.success += 1
        else:
            self.failed += 1
        if r.error:
            self.error_counts[r.error] += 1
        if r.tokens:
            self.total_tokens += r.tokens
        self.total_chunks += r.chunks
        if r.cached:
            self.cache_hits += 1
        if model:
            self.model_counts[model] += 1
        if r.profile:
            self.profile_counts[r.profile] += 1


class TimelinePoint:
    """时序采样点 (供时序图)."""
    def __init__(self, elapsed_s: float, rps: float, latency_p50: float,
                 latency_p95: float, error_rate: float, active: int):
        self.elapsed = elapsed_s
        self.rps = rps
        self.latency_p50 = latency_p50
        self.latency_p95 = latency_p95
        self.error_rate = error_rate
        self.active = active


# ---------------------------------------------------------------------------
# Docker 资源监控
# ---------------------------------------------------------------------------

class DockerMonitor(threading.Thread):
    """后台线程,定时采集 docker stats 并写入 csv 文件."""

    def __init__(self, interval: float, output_path: str):
        super().__init__(daemon=True)
        self.interval = interval
        self.output_path = output_path
        self._stop = threading.Event()

    def run(self) -> None:
        fmt = "{{.Name}},{{.CPUPerc}},{{.MemUsage}},{{.MemPerc}},{{.NetIO}},{{.BlockIO}},{{.PIDs}}"
        with open(self.output_path, "w", encoding="utf-8") as f:
            f.write("timestamp,container,cpu_pct,mem_usage,mem_pct,net_io,block_io,pids\n")
            while not self._stop.is_set():
                try:
                    ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
                    proc = subprocess.run(
                        ["docker", "stats", "--no-stream",
                         "--format", fmt,
                         "prism-gate", "prism-gate-mysql", "prism-gate-redis"],
                        capture_output=True, text=True, timeout=15,
                    )
                    for line in proc.stdout.strip().split("\n"):
                        if line:
                            f.write(f"{ts},{line}\n")
                    f.flush()
                except Exception as e:
                    f.write(f"{ts},_error_,,,,{e},,\n")
                    f.flush()
                self._stop.wait(self.interval)

    def stop(self) -> None:
        self._stop.set()


# ---------------------------------------------------------------------------
# Client Profiles — 按出口协议模拟真实客户端
# ---------------------------------------------------------------------------
# 规则: 出口协议 OpenAI 类(OPENAI_CHAT/OPENAI_RESPONSES) → Codex UA
#       出口协议 Anthropic → Claude Code UA

CLIENT_PROFILES = {
    "codex": {
        "name": "codex",
        "headers": {
            "User-Agent": "codex_cli_rs/0.142.4 (Windows 10.0.26200; x64)",
            "x-stainless-arch": "x64",
            "x-stainless-os": "Windows",
            "x-stainless-lang": "rs",
            "x-stainless-package-version": "0.142.4",
            "x-stainless-runtime": "codex_cli_rs",
            "x-stainless-runtime-version": "0.142.4",
        },
        "auth_style": "bearer",       # Authorization: Bearer <key>
        "desc": "Codex CLI (OpenAI 协议出口)",
    },
    "claude-code": {
        "name": "claude-code",
        "headers": {
            "User-Agent": "claude-code/2.1.196 (cli)",
            "anthropic-client-sdk-runtime": "claude-code/2.1.196",
            "anthropic-version": "2023-06-01",
        },
        "auth_style": "anthropic",     # x-api-key + Bearer + anthropic-version
        "desc": "Claude Code (Anthropic 协议出口)",
    },
}

# 场景 → 出口协议 → 客户端 profile 映射
# chat/stream/cache 走 OPENAI_CHAT 出口 → Codex
# cross 走 ANTHROPIC 入口,模型池为 ANTHROPIC 模型 → Claude Code
_SCENARIO_PROFILE = {
    "chat":   "codex",
    "stream": "codex",
    "cache":  "codex",
    "cross":  "claude-code",
}


def get_profile(scenario: str) -> Dict[str, Any]:
    """按场景(出口协议)返回对应客户端 profile."""
    name = _SCENARIO_PROFILE.get(scenario, "codex")
    return CLIENT_PROFILES[name]


# 伪造 IP 池 (内网/公网混合)
_FAKE_IPS = [
    "192.168.1.100", "192.168.1.101", "10.0.0.55", "10.0.0.77",
    "172.16.0.23", "172.16.0.45", "203.0.113.10", "203.0.113.20",
    "198.51.100.5", "198.51.100.15", "223.5.5.5", "119.29.29.29",
    "114.114.114.114", "8.8.8.8", "1.1.1.1", "100.64.0.1",
    "100.64.0.2", "192.0.2.10", "192.0.2.20", "198.18.0.10",
]

# 场景模板 (不含 model, build_request 时动态填入)
_SCENARIO_DEFAULTS = {
    "chat": {
        "method": "POST",
        "path": "/v1/chat/completions",
        "headers": {"Content-Type": "application/json"},
        "body_skeleton": {"messages": [{"role": "user", "content": "hi"}], "max_tokens": 10},
        "stream": False,
    },
    "stream": {
        "method": "POST",
        "path": "/v1/chat/completions",
        "headers": {"Content-Type": "application/json", "Accept": "text/event-stream"},
        "body_skeleton": {"messages": [{"role": "user", "content": "hi"}], "max_tokens": 10, "stream": True},
        "stream": True,
    },
    "cross": {
        "method": "POST",
        "path": "/v1/messages",
        "headers": {"Content-Type": "application/json"},
        "body_skeleton": {"messages": [{"role": "user", "content": "hi"}], "max_tokens": 10},
        "stream": False,
    },
    "cache": {
        "method": "POST",
        "path": "/v1/chat/completions",
        "headers": {"Content-Type": "application/json"},
        "body_skeleton": {"messages": [{"role": "user", "content": "hello world"}], "max_tokens": 5, "temperature": 0},
        "stream": False,
    },
}


def build_request(scenario: str, api_key: str, model: str,
                  profile: Optional[Dict[str, Any]] = None,
                  client_ip: Optional[str] = None) -> dict:
    """用 api_key + model + client profile 填充请求参数."""
    if profile is None:
        profile = get_profile(scenario)
    tmpl = _SCENARIO_DEFAULTS[scenario]

    # 合并客户端 profile headers
    headers = {}
    for k, v in profile.get("headers", {}).items():
        headers[k] = v

    # 场景特定 headers
    if scenario == "stream":
        headers["Accept"] = "text/event-stream"

    # 鉴权头: 按 profile 的 auth_style 注入
    auth_style = profile.get("auth_style", "bearer")
    if auth_style == "anthropic":
        headers["x-api-key"] = api_key
        # Claude Code 同时发 Bearer 兼容网关
        headers["Authorization"] = f"Bearer {api_key}"
    else:
        headers["Authorization"] = f"Bearer {api_key}"

    # Content-Type
    if "Content-Type" not in headers:
        headers["Content-Type"] = "application/json"

    # 伪造客户端 IP；调用方传入时使用可控的足量池，旧调用仍保留随机回退。
    headers["X-Forwarded-For"] = client_ip or random.choice(_FAKE_IPS)
    headers["X-Real-IP"] = headers["X-Forwarded-For"]

    body = dict(tmpl["body_skeleton"])
    body["model"] = model
    return {
        "method": tmpl["method"],
        "url": tmpl["path"],
        "headers": headers,
        "json": body,
        "is_stream": tmpl.get("stream", False),
    }


def client_ip_for_index(index: int, pool_size: int) -> str:
    """生成 RFC  reserved benchmark 地址，前 pool_size 个值互不重复。"""
    size = max(1, min(pool_size, 65_024))
    value = index % size
    return f"198.18.{(value // 254) % 256}.{value % 254 + 1}"


# ---------------------------------------------------------------------------
# 核心 Worker
# ---------------------------------------------------------------------------

class StressRunner:
    """压测主控: 并发控制 + 指标收集 + 时序采样."""

    def __init__(self, config: Config, api_keys: List[str],
                 model_pool: Dict[str, List[str]], client: httpx.AsyncClient):
        self.cfg = config
        self.keys = api_keys
        self.models = model_pool
        self.client = client

        # 全局统计 (按场景)
        self.stats: Dict[str, ScenarioStats] = defaultdict(ScenarioStats)
        self.global_sampler = ReservoirSampler(config.latency_reservoir_size)

        # 时序采样
        self.timeline: List[TimelinePoint] = []
        self._window_results: List[RequestResult] = []
        self._window_lock = threading.Lock()

        # 并发控制
        self._sem: Optional[asyncio.Semaphore] = None
        self._active_count = 0
        self._active_lock = threading.Lock()

        # 进度
        self._start_time: float = 0.0
        self._stop_event = asyncio.Event()
        self._ip_index = 0

    def _next_client_ip(self) -> str:
        index = self._ip_index
        self._ip_index += 1
        return client_ip_for_index(index, self.cfg.ip_pool_size)

    # ---- 单次请求 ----
    async def _do_request(self, scenario: str) -> RequestResult:
        key = random.choice(self.keys)
        models = self.models.get(scenario, self.models.get("chat", ["deepseek-v4-flash"]))
        model = self.cfg.fixed_model or random.choice(models)
        profile = get_profile(scenario)
        req = build_request(scenario, key, model, profile, self._next_client_ip())
        t0 = time.perf_counter()

        def _mk(status, err=None, ttfb=None, tokens=None, chunks=0, cached=False):
            return RequestResult(time.time(), (time.perf_counter() - t0) * 1000,
                                 ttfb, status, err, scenario, tokens=tokens,
                                 chunks=chunks, cached=cached, model=model,
                                 profile=profile["name"])

        try:
            if req["is_stream"]:
                return await self._do_stream(req, scenario, t0, model, profile["name"])
            else:
                return await self._do_nonstream(req, scenario, t0, model, profile["name"])
        except httpx.TimeoutException:
            return _mk(-1, "timeout")
        except Exception as e:
            err_kind = type(e).__name__
            if isinstance(e, httpx.ConnectError):
                err_kind = "connect_error"
            elif isinstance(e, httpx.RemoteProtocolError):
                err_kind = "remote_protocol_error"
            return _mk(0, err_kind)

    async def _do_nonstream(self, req: dict, scenario: str, t0: float,
                            model: str, profile_name: str) -> RequestResult:
        resp = await self.client.request(
            method=req["method"],
            url=req["url"],
            headers=req["headers"],
            json=req["json"],
            timeout=self.cfg.request_timeout_seconds,
        )
        elapsed = (time.perf_counter() - t0) * 1000
        tokens = None
        try:
            body = resp.json()
            if "usage" in body:
                u = body["usage"]
                tokens = u.get("total_tokens", 0)
        except Exception:
            pass
        return RequestResult(
            time.time(), elapsed, None, resp.status_code,
            None if resp.status_code == 200 else f"http_{resp.status_code}",
            scenario, tokens=tokens, model=model, profile=profile_name,
        )

    async def _do_stream(self, req: dict, scenario: str, t0: float,
                         model: str, profile_name: str) -> RequestResult:
        ttfb_ms: Optional[float] = None
        chunks = 0
        status = 200
        error: Optional[str] = None

        async with self.client.stream(
            method=req["method"],
            url=req["url"],
            headers=req["headers"],
            json=req["json"],
            timeout=self.cfg.request_timeout_seconds,
        ) as resp:
            status = resp.status_code
            if status != 200:
                body = await resp.aread()
                elapsed = (time.perf_counter() - t0) * 1000
                return RequestResult(time.time(), elapsed, None, status,
                                     f"http_{status}:{body[:200]}", scenario,
                                     model=model, profile=profile_name)
            async for line in resp.aiter_lines():
                if ttfb_ms is None:
                    ttfb_ms = (time.perf_counter() - t0) * 1000
                if line.startswith("data:") and not line.startswith("data: [DONE]"):
                    chunks += 1
        elapsed = (time.perf_counter() - t0) * 1000
        return RequestResult(time.time(), elapsed, ttfb_ms, status, error, scenario,
                             chunks=chunks, model=model, profile=profile_name)

    # ---- Worker 协程 ----
    async def _worker(self, scenario: str) -> None:
        """在 semaphore 控制下持续发请求,直到 stop_event 触发."""
        while not self._stop_event.is_set():
            async with self._sem:
                with self._active_lock:
                    self._active_count += 1
                try:
                    result = await self._do_request(scenario)
                finally:
                    with self._active_lock:
                        self._active_count -= 1

            # 记录
            self.stats[scenario].record(result, result.model)
            self.global_sampler.add(result.latency_ms)

            with self._window_lock:
                self._window_results.append(result)

            # 间隔控制
            if self.cfg.request_interval_ms > 0:
                await asyncio.sleep(self.cfg.request_interval_ms / 1000)

    # ---- 并发爬坡控制 ----
    def _target_concurrency(self, elapsed: float) -> int:
        """根据当前时间和阶段返回目标并发数."""
        total = self.cfg.ramp_up_seconds + self.cfg.sustain_seconds + self.cfg.ramp_down_seconds
        ramp_up_end = self.cfg.ramp_up_seconds
        sustain_end = ramp_up_end + self.cfg.sustain_seconds

        if elapsed <= ramp_up_end:
            # 线性爬坡
            return max(1, int(self.cfg.max_concurrency * elapsed / ramp_up_end))
        elif elapsed <= sustain_end:
            return self.cfg.max_concurrency
        else:
            # 线性降载
            progress = (elapsed - sustain_end) / max(self.cfg.ramp_down_seconds, 1)
            return max(1, int(self.cfg.max_concurrency * (1 - progress)))

    # ---- 时序采样 ----
    def _sample_timeline(self, elapsed: float, active: int) -> None:
        with self._window_lock:
            if not self._window_results:
                return
            window = self._window_results
            self._window_results = []

        total = len(window)
        if total == 0:
            return
        # 计算窗口 RPS (按窗口内 first→last 时间差, 或 elapsed 增量)
        valid = [r for r in window if r.status == 200]
        errors = total - len(valid)
        lats = sorted([r.latency_ms for r in window])
        p50 = lats[int(len(lats) * 0.5)] if lats else 0
        p95 = lats[int(len(lats) * 0.95)] if lats else 0
        rps = total / max(self.cfg.progress_interval, 1)
        er = errors / total if total else 0

        self.timeline.append(TimelinePoint(elapsed, rps, p50, p95, er, active))

    # ---- 进度显示 ----
    async def _progress_reporter(self) -> None:
        while not self._stop_event.is_set():
            await asyncio.sleep(self.cfg.progress_interval)
            elapsed = time.perf_counter() - self._start_time
            target = self._target_concurrency(elapsed)
            active = self._active_count

            total_all = sum(s.total for s in self.stats.values())
            success_all = sum(s.success for s in self.stats.values())
            failed_all = sum(s.failed for s in self.stats.values())

            # 从最近窗口估算 RPS
            rps_str = "…"
            if total_all > 0:
                rps_str = f"{total_all / max(elapsed, 0.1):.1f}"

            self._sample_timeline(elapsed, active)

            bar_width = 30
            filled = int(bar_width * min(1.0, active / max(self.cfg.max_concurrency, 1)))
            bar = "█" * filled + "░" * (bar_width - filled)

            print(
                f"\r[{elapsed:6.1f}s] [{bar}] act={active:>4d}/{self.cfg.max_concurrency:<4d}"
                f"  rps={rps_str:>7s}  ok={success_all:>6d}  err={failed_all:>5d}"
                f"  p50={self.global_sampler.percentile(50):.0f}ms"
                f"  p95={self.global_sampler.percentile(95):.0f}ms",
                end="", flush=True,
            )

    # ---- 主循环 ----
    async def run(self, scenarios: List[str]) -> Dict[str, Any]:
        self._start_time = time.perf_counter()
        total_duration = (
            self.cfg.ramp_up_seconds + self.cfg.sustain_seconds + self.cfg.ramp_down_seconds
        )

        print(f"\n{'='*70}")
        print(f"  PrismGate 并发压测")
        print(f"  目标: {self.cfg.base_url}")
        print(f"  峰值并发: {self.cfg.max_concurrency} | 场景: {', '.join(scenarios)}")
        print(f"  时长: 爬坡 {self.cfg.ramp_up_seconds}s → 稳态 {self.cfg.sustain_seconds}s"
              f" → 降载 {self.cfg.ramp_down_seconds}s")
        print(f"  API Keys: {len(self.keys)} 个")
        print(f"{'='*70}\n")

        # 启动进度 reporter
        reporter_task = asyncio.create_task(self._progress_reporter())

        # 启动 worker 池 (每种场景分配一个 worker 协程)
        # 但更好的方式: 每个活跃"虚拟用户"是一个 worker 协程
        # 我们用动态 worker 池: 每 N 秒检查目标并发,增/减 worker
        workers: List[asyncio.Task] = []
        self._sem = asyncio.Semaphore(1)  # 起步 1

        async def _concurrency_controller():
            """动态调整 semaphore 值以匹配目标并发.

            增加并发: release() 递增 _value 并唤醒等待者.
            降低并发: acquire() 消耗许可 (等 worker 释放后才会拿到).
            """
            last_target = 1
            tick = 1.0  # 每秒检查一次
            while not self._stop_event.is_set():
                await asyncio.sleep(tick)
                elapsed = time.perf_counter() - self._start_time
                target = self._target_concurrency(elapsed)
                diff = target - last_target
                if diff > 0:
                    # release() 原子递增 _value 并唤醒一个等待者
                    for _ in range(diff):
                        self._sem.release()
                elif diff < 0:
                    # acquire() 消耗许可: 等某个 worker 释放后拿到, 实现降并发
                    for _ in range(-diff):
                        try:
                            await asyncio.wait_for(
                                self._sem.acquire(), timeout=5.0)
                        except asyncio.TimeoutError:
                            break  # worker 卡住了? 停止降载
                last_target = target

            # 停止所有 worker
            self._stop_event.set()

        # 启动 worker 协程
        num_workers = self.cfg.max_concurrency  # 预创建足够 worker
        for i in range(num_workers):
            scenario = random.choice(scenarios)
            workers.append(asyncio.create_task(self._worker(scenario)))

        controller = asyncio.create_task(_concurrency_controller())

        # 等待总时长
        await asyncio.sleep(total_duration)
        self._stop_event.set()

        # 等待所有 worker 和 controller 结束
        for w in workers:
            w.cancel()
        controller.cancel()
        reporter_task.cancel()

        try:
            await asyncio.gather(*workers, controller, reporter_task,
                                 return_exceptions=True)
        except asyncio.CancelledError:
            pass

        print("\n")

        # 汇总结果
        total_all = sum(s.total for s in self.stats.values())
        success_all = sum(s.success for s in self.stats.values())
        failed_all = sum(s.failed for s in self.stats.values())
        elapsed = time.perf_counter() - self._start_time

        summary = {
            "config": {
                "base_url": self.cfg.base_url,
                "max_concurrency": self.cfg.max_concurrency,
                "scenarios": scenarios,
                "ramp_up_s": self.cfg.ramp_up_seconds,
                "sustain_s": self.cfg.sustain_seconds,
                "ramp_down_s": self.cfg.ramp_down_seconds,
                "total_keys": len(self.keys),
                "fixed_model": self.cfg.fixed_model,
                "ip_pool_size": self.cfg.ip_pool_size,
                "http2": self.cfg.http2,
                "trust_env": self.cfg.trust_env,
            },
            "overall": {
                "total_requests": total_all,
                "success": success_all,
                "failed": failed_all,
                "success_rate": success_all / max(total_all, 1),
                "avg_rps": total_all / max(elapsed, 0.1),
                "duration_s": elapsed,
            },
            "latency": {
                "p50": self.global_sampler.percentile(50),
                "p75": self.global_sampler.percentile(75),
                "p90": self.global_sampler.percentile(90),
                "p95": self.global_sampler.percentile(95),
                "p99": self.global_sampler.percentile(99),
                "p999": self.global_sampler.percentile(99.9),
                "samples": len(self.global_sampler.samples),
            },
            "by_scenario": {},
            "timeline": [
                {"elapsed": p.elapsed, "rps": p.rps, "p50": p.latency_p50,
                 "p95": p.latency_p95, "error_rate": p.error_rate, "active": p.active}
                for p in self.timeline
            ],
        }

        for name, s in self.stats.items():
            summary["by_scenario"][name] = {
                "total": s.total,
                "success": s.success,
                "failed": s.failed,
                "p50": s.latencies.percentile(50),
                "p95": s.latencies.percentile(95),
                "p99": s.latencies.percentile(99),
                # 单次响应没有稳定的缓存标记；缓存场景由压测窗口的 Actuator counter 增量回填。
                "cache_hits": None,
                "total_tokens": s.total_tokens,
                "total_chunks": s.total_chunks,
                "status_counts": dict(s.status_counts),
                "error_counts": dict(s.error_counts),
                "model_counts": dict(s.model_counts),
                "profile_counts": dict(s.profile_counts),
            }

        return summary


# ---------------------------------------------------------------------------
# 报告生成
# ---------------------------------------------------------------------------

def print_report(summary: Dict[str, Any]) -> None:
    """打印人类可读报告."""
    ov = summary["overall"]
    lat = summary["latency"]
    cfg = summary["config"]

    print(f"\n{'='*70}")
    print(f"  压测报告")
    print(f"  时间: {datetime.now(timezone.utc).isoformat(timespec='seconds')}Z")
    print(f"  目标: {cfg['base_url']}")
    print(f"  场景: {', '.join(cfg['scenarios'])}")
    print(f"{'='*70}")

    print(f"\n  ┌─ 总体指标 ─────────────────────────────────────")
    print(f"  │ 请求总数:   {ov['total_requests']:>8d}")
    print(f"  │ 成功:       {ov['success']:>8d}  ({ov['success_rate']*100:.1f}%)")
    print(f"  │ 失败:       {ov['failed']:>8d}  ({(1-ov['success_rate'])*100:.1f}%)")
    print(f"  │ 平均 RPS:   {ov['avg_rps']:>8.1f}")
    print(f"  │ 总时长:     {ov['duration_s']:>8.1f}s")
    print(f"  └────────────────────────────────────────────────")

    gateway_metrics = summary.get("gateway_metrics")
    if gateway_metrics:
        def metric_text(value: Any) -> str:
            return "不可用" if value is None else str(value)

        print(f"\n  ┌─ 网关运行指标 (Actuator) ─────────────────────")
        print(f"  │ 缓存请求增量: {metric_text(gateway_metrics.get('cache_requests_delta'))}")
        print(f"  │ 缓存命中增量: {metric_text(gateway_metrics.get('cache_hits_delta'))}")
        rate = gateway_metrics.get("cache_hit_rate")
        print(f"  │ 缓存命中率:   {'不可用' if rate is None else f'{rate * 100:.1f}%'}")
        print(f"  └────────────────────────────────────────────────")

    print(f"\n  ┌─ 延迟分布 (ms) ───────────────────────────────")
    print(f"  │  p50:  {lat['p50']:>8.1f}")
    print(f"  │  p75:  {lat['p75']:>8.1f}")
    print(f"  │  p90:  {lat['p90']:>8.1f}")
    print(f"  │  p95:  {lat['p95']:>8.1f}")
    print(f"  │  p99:  {lat['p99']:>8.1f}")
    print(f"  │ p999:  {lat['p999']:>8.1f}")
    print(f"  └────────────────────────────────────────────────")

    # 按场景明细
    print(f"\n  ┌─ 场景明细 ────────────────────────────────────")
    header = f"  │ {'场景':<10} {'总数':>6} {'成功':>6} {'失败':>6} {'p50':>7} {'p95':>7} {'p99':>7}"
    print(header)
    print(f"  │ {'-'*55}")
    for name, s in summary["by_scenario"].items():
        print(
            f"  │ {name:<10} {s['total']:>6} {s['success']:>6} {s['failed']:>6}"
            f" {s['p50']:>6.0f}ms {s['p95']:>6.0f}ms {s['p99']:>6.0f}ms"
        )
    print(f"  └────────────────────────────────────────────────")

    # 状态码分布
    # 模型分布 (Top 20)
    print(f"\n  ┌─ 模型分布 (Top 20) ───────────────────────────")
    all_models: Dict[str, int] = defaultdict(int)
    for s in summary["by_scenario"].values():
        for m, c in s.get("model_counts", {}).items():
            all_models[m] += c
    for i, (model, cnt) in enumerate(sorted(all_models.items(), key=lambda x: -x[1])[:20]):
        bar = "█" * min(30, int(cnt / max(all_models.values()) * 30))
        print(f"  │ {model:<35} {cnt:>6d}  {bar}")
    print(f"  └────────────────────────────────────────────────")

    print(f"\n  ┌─ HTTP 状态码分布 ─────────────────────────────")
    all_sc: Dict[int, int] = defaultdict(int)
    for s in summary["by_scenario"].values():
        for code, count in s["status_counts"].items():
            all_sc[code] += count
    for code in sorted(all_sc, key=lambda x: int(x) if isinstance(x, str) else x):
        c = int(code) if isinstance(code, str) else code
        bar = "█" * min(40, int(all_sc[code] / max(all_sc.values()) * 40))
        print(f"  │  {c:>3d}: {all_sc[code]:>6d}  {bar}")
    print(f"  └────────────────────────────────────────────────")

    # 延迟直方图
    print(f"\n  ┌─ 延迟分布概览 ─────────────────────────────────")
    p_pairs = [
        ("p0-p50", 0, lat["p50"]),
        ("p50-p75", lat["p50"], lat["p75"]),
        ("p75-p90", lat["p75"], lat["p90"]),
        ("p90-p95", lat["p90"], lat["p95"]),
        ("p95-p99", lat["p95"], lat["p99"]),
        ("p99-p99.9", lat["p99"], lat["p999"]),
    ]
    weights = [50, 25, 15, 5, 3.9, 0.9]
    max_w = max(weights)
    for (label, lo, hi), w in zip(p_pairs, weights):
        bar = "█" * int(w / max_w * 40)
        print(f"  │ {label:<12} [{lo:>8.1f}-{hi:>8.1f}ms] {bar}")
    print(f"  └────────────────────────────────────────────────")


def generate_json_report(summary: Dict[str, Any], docker_csv: Optional[str],
                         output_dir: str) -> str:
    """生成完整 JSON 报告并返回路径."""
    os.makedirs(output_dir, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    report_path = os.path.join(output_dir, f"stress_report_{ts}.json")

    # 解析 Docker 数据
    docker_data = _parse_docker_csv(docker_csv) if docker_csv else None

    report = {
        "report_generated": datetime.now(timezone.utc).isoformat(),
        "summary": summary,
        "docker_stats": docker_data,
    }

    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False, default=str)

    return report_path


def _parse_docker_csv(csv_path: str) -> Dict[str, Any]:
    """解析 Docker stats CSV,返回聚合统计."""
    if not os.path.exists(csv_path):
        return {"error": "csv not found", "path": csv_path}

    containers: Dict[str, List[Dict]] = defaultdict(list)
    with open(csv_path, encoding="utf-8") as f:
        header = f.readline()
        for line in f:
            parts = [p.strip() for p in line.split(",")]
            if len(parts) < 7 or parts[1].startswith("_error"):
                continue
            try:
                cpu = float(parts[2].replace("%", ""))
                mem_usage, mem_limit_str = _parse_mem_usage(parts[3])
                mem_pct = float(parts[4].replace("%", ""))
                containers[parts[1]].append({
                    "ts": parts[0], "cpu_pct": cpu,
                    "mem_mb": round(mem_usage, 2),
                    "mem_limit_mb": round(mem_limit_str, 2),
                    "mem_pct": mem_pct,
                    "net_io": parts[5], "block_io": parts[6],
                })
            except (ValueError, IndexError):
                continue

    result = {}
    for name, points in containers.items():
        if not points:
            continue
        cpu_vals = [p["cpu_pct"] for p in points]
        mem_vals = [p["mem_mb"] for p in points]
        result[name] = {
            "samples": len(points),
            "cpu": {
                "avg": round(sum(cpu_vals) / len(cpu_vals), 2),
                "max": round(max(cpu_vals), 2),
                "p95": round(sorted(cpu_vals)[int(len(cpu_vals) * 0.95)], 2),
            },
            "mem_mb": {
                "avg": round(sum(mem_vals) / len(mem_vals), 2),
                "max": round(max(mem_vals), 2),
                "min": round(min(mem_vals), 2),
            },
            "points": points,  # 保留原始数据
        }
    return result


def _parse_mem_usage(mem_str: str) -> Tuple[float, float]:
    """解析 '123.4MiB / 768MiB' → (usage_mb, limit_mb)."""
    parts = mem_str.split("/")
    usage = _to_mb(parts[0].strip()) if parts else 0
    limit = _to_mb(parts[1].strip()) if len(parts) > 1 else 0
    return usage, limit


def _to_mb(s: str) -> float:
    s = s.upper().replace("B", "").strip()
    if "KI" in s:
        return float(s.replace("KI", "")) / 1024
    elif "MI" in s:
        return float(s.replace("MI", ""))
    elif "GI" in s:
        return float(s.replace("GI", "")) * 1024
    elif "TI" in s:
        return float(s.replace("TI", "")) * 1024 * 1024
    return float(s) / (1024 * 1024)  # assume bytes


# ---------------------------------------------------------------------------
# 富文本报告 (Markdown + ASCII 图表)
# ---------------------------------------------------------------------------

def generate_markdown_report(summary: Dict[str, Any], docker_csv: Optional[str],
                             output_dir: str) -> str:
    """生成 Markdown 报告,含 ASCII 图表."""
    os.makedirs(output_dir, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    path = os.path.join(output_dir, f"stress_report_{ts}.md")

    ov = summary["overall"]
    lat = summary["latency"]
    cfg = summary["config"]
    tl = summary["timeline"]

    lines = []
    lines.append(f"# PrismGate 并发压测报告\n")
    lines.append(f"**生成时间**: {datetime.now(timezone.utc).isoformat(timespec='seconds')}Z\n")
    lines.append(f"**目标**: `{cfg['base_url']}`\n")
    lines.append(f"**场景**: {', '.join(cfg['scenarios'])}\n")

    lines.append("## 1. 压测配置\n")
    lines.append("| 参数 | 值 |")
    lines.append("|------|-----|")
    lines.append(f"| 峰值并发 | {cfg['max_concurrency']} |")
    lines.append(f"| 爬坡时长 | {cfg['ramp_up_s']}s |")
    lines.append(f"| 稳态时长 | {cfg['sustain_s']}s |")
    lines.append(f"| 降载时长 | {cfg['ramp_down_s']}s |")
    lines.append(f"| API Key 池 | {cfg['total_keys']} |")
    lines.append("")

    lines.append("## 2. 总体指标\n")
    lines.append("| 指标 | 值 |")
    lines.append("|------|-----|")
    lines.append(f"| 请求总数 | {ov['total_requests']} |")
    lines.append(f"| 成功 | {ov['success']} ({ov['success_rate']*100:.1f}%) |")
    lines.append(f"| 失败 | {ov['failed']} ({(1-ov['success_rate'])*100:.1f}%) |")
    lines.append(f"| 平均 RPS | {ov['avg_rps']:.1f} |")
    lines.append(f"| 总时长 | {ov['duration_s']:.1f}s |")
    lines.append("")

    gateway_metrics = summary.get("gateway_metrics")
    if gateway_metrics:
        cache_requests_delta = gateway_metrics.get("cache_requests_delta")
        cache_hits_delta = gateway_metrics.get("cache_hits_delta")
        lines.append("### 网关运行指标（Actuator/Prometheus）\n")
        lines.append("| 指标 | 压测窗口增量 |")
        lines.append("|------|--------------|")
        lines.append(f"| 缓存请求 | {'不可用' if cache_requests_delta is None else cache_requests_delta} |")
        lines.append(f"| 缓存命中 | {'不可用' if cache_hits_delta is None else cache_hits_delta} |")
        hit_rate = gateway_metrics.get("cache_hit_rate")
        lines.append(f"| 缓存命中率 | {'不可用' if hit_rate is None else f'{hit_rate * 100:.1f}%'} |")
        lines.append("")

    lines.append("## 3. 延迟分布\n")
    lines.append("| 分位 | 延迟 (ms) |")
    lines.append("|------|-----------|")
    for p in [50, 75, 90, 95, 99, 99.9]:
        key = f"p{int(p)}" if p != 99.9 else "p999"
        lines.append(f"| p{p} | {lat[key]:.1f} |")
    lines.append("")

    lines.append("### 延迟 ASCII 直方图 (对数尺度)\n")
    lines.append("```")
    lines.append(_ascii_histogram(lat))
    lines.append("```\n")

    lines.append("## 4. 场景明细\n")
    lines.append("| 场景 | 总数 | 成功 | 失败 | p50 | p95 | p99 | 缓存命中 |")
    lines.append("|------|------|------|------|-----|-----|-----|----------|")
    for name, s in summary["by_scenario"].items():
        cache_hits = s.get("cache_hits")
        cache_hits_text = "-" if cache_hits is None else str(cache_hits)
        lines.append(
            f"| {name} | {s['total']} | {s['success']} | {s['failed']} |"
            f" {s['p50']:.0f}ms | {s['p95']:.0f}ms | {s['p99']:.0f}ms |"
            f" {cache_hits_text} |"
        )
    lines.append("")

    # 模型分布
    lines.append("## 5. 模型分布 (Top 20)\n")
    lines.append("| 模型 | 请求数 |")
    lines.append("|------|--------|")
    all_models: Dict[str, int] = defaultdict(int)
    for s in summary["by_scenario"].values():
        for m, c in s.get("model_counts", {}).items():
            all_models[m] += c
    for m, c in sorted(all_models.items(), key=lambda x: -x[1])[:20]:
        lines.append(f"| {m} | {c} |")
    lines.append("")

    # 时序 RPS 图
    if tl:
        lines.append("## 6. 时序 RPS\n")
        lines.append("```")
        lines.append(_ascii_timeseries(tl, "rps", "RPS"))
        lines.append("```\n")

        lines.append("## 7. 时序延迟\n")
        lines.append("```")
        lines.append(_ascii_timeseries(tl, "p95", "P95 Latency (ms)"))
        lines.append("```\n")

    # Docker 资源
    docker_data = _parse_docker_csv(docker_csv) if docker_csv else None
    if docker_data:
        lines.append("## 8. Docker 资源监控\n")
        lines.append("| 容器 | CPU avg | CPU max | CPU p95 | MEM avg | MEM max |")
        lines.append("|------|---------|---------|---------|---------|---------|")
        for name, d in docker_data.items():
            lines.append(
                f"| {name} | {d['cpu']['avg']:.1f}% | {d['cpu']['max']:.1f}% |"
                f" {d['cpu']['p95']:.1f}% | {d['mem_mb']['avg']:.0f}MB |"
                f" {d['mem_mb']['max']:.0f}MB |"
            )
        lines.append("")

        # CPU 时序图
        lines.append("### CPU 使用率时序\n")
        lines.append("```")
        lines.append(_ascii_docker_timeseries(docker_data, "cpu_pct", "CPU %"))
        lines.append("```\n")

    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))

    return path


def _ascii_histogram(lat: Dict[str, float]) -> str:
    """生成对数尺度延迟直方图."""
    buckets = [
        (0, 50, "0-50ms"),
        (50, 100, "50-100ms"),
        (100, 250, "100-250ms"),
        (250, 500, "250-500ms"),
        (500, 1000, "0.5-1s"),
        (1000, 2500, "1-2.5s"),
        (2500, 5000, "2.5-5s"),
        (5000, 10000, "5-10s"),
        (10000, 30000, "10-30s"),
        (30000, 60000, "30s+"),
    ]
    # 用分位数近似分布: p0-p50, p50-p75, p75-p90, p90-p95, p95-p99, p99+
    # 简化: 显示关键分位之间的密度
    pairs = [
        (0, lat["p50"], "p0-p50"),
        (lat["p50"], lat["p75"], "p50-p75"),
        (lat["p75"], lat["p90"], "p75-p90"),
        (lat["p90"], lat["p95"], "p90-p95"),
        (lat["p95"], lat["p99"], "p95-p99"),
        (lat["p99"], lat["p999"], "p99-p99.9"),
    ]

    max_width = 50
    weights = [25, 15, 10, 5, 4, 0.9]  # 各区间占比近似
    max_w = max(weights)
    lines = []
    for (lo, hi, label), w in zip(pairs, weights):
        bar = "█" * int(w / max_w * max_width)
        lines.append(f"  {label:<12} [{lo:>6.0f}-{hi:>6.0f}ms] {bar} ({w:.0f}%)")
    return "\n".join(lines)


def _ascii_timeseries(tl: List[Any], field: str, title: str) -> str:
    """ASCII 时序折线图. tl 支持 dict 和 object 两种元素."""
    if not tl:
        return "  (无数据)"
    def _get(p, f):
        return p[f] if isinstance(p, dict) else getattr(p, f)
    vals = [_get(p, field) for p in tl]
    max_v = max(vals) or 1
    height = 12
    width = 60
    step = max(1, len(tl) // width)

    lines = [f"  {title} (max={max_v:.1f})"]
    for row in range(height, -1, -1):
        line = "  "
        for i in range(0, len(tl), step):
            v = vals[i]
            y = int(v / max_v * height)
            if y >= row:
                line += "█"
            elif y == row - 1:
                line += "▄"
            elif y == row - 2:
                line += "▁"
            else:
                line += " "
        lines.append(line)
    lines.append(f"  0s{' '*(width-3)}{tl[-1].elapsed:.0f}s"
                 if hasattr(tl[-1], 'elapsed') else
                 f"  0s{' '*(width-3)}{tl[-1]['elapsed']:.0f}s")
    return "\n".join(lines)


def _ascii_docker_timeseries(data: Dict[str, Any], field: str, title: str) -> str:
    """Docker 资源时序图."""
    lines = []
    for name, d in data.items():
        pts = d.get("points", [])[:200]  # 最多取 200 点
        if not pts:
            continue
        vals = [p.get(field, 0) for p in pts]
        max_v = max(vals) or 1
        height = 8
        width = 60
        step = max(1, len(pts) // width)

        lines.append(f"  {name} - {title} (max={max_v:.1f})")
        for row in range(height, -1, -1):
            line = "  "
            for i in range(0, len(pts), step):
                y = int(vals[i] / max_v * height)
                line += "█" if y >= row else " "
            lines.append(line)
        lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def load_api_keys(path: str) -> List[str]:
    """加载 API key 列表 (每行一个, 或 user_id:key 格式)."""
    keys = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if ":" in line:
                keys.append(line.split(":", 1)[1])
            else:
                keys.append(line)
    return keys


def parse_args() -> Config:
    p = argparse.ArgumentParser(
        description="PrismGate 全面并发压测工具",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=textwrap.dedent("""\
        示例:
          # 冒烟测试 (100 并发 / 60s)
          python stress_test.py --keys test_keys.txt --max-concurrency 100 --duration 60

          # 全量压测 (1000 并发 / 7min)
          python stress_test.py --keys test_keys.txt --max-concurrency 1000

          # 混合场景
          python stress_test.py --keys test_keys.txt --scenario mixed
        """),
    )
    p.add_argument("--base-url", default="http://localhost:8899")
    p.add_argument("--api-keys-file", "--keys", dest="api_keys_file",
                   default="test_keys.txt", help="API key 列表文件")
    p.add_argument("--api-key", dest="api_key",
                   help="直接使用一个 API key；适合已有测试用户的短基准")
    p.add_argument("--model", dest="fixed_model",
                   help="固定模型名；设置后不访问 MySQL 发现模型")
    p.add_argument("--output-dir", default="results")
    p.add_argument("--max-concurrency", type=int, default=1000)
    p.add_argument("--duration", type=int, default=420,
                   dest="duration_seconds",
                   help="总测试时长(秒), 含 ramp-up/sustain/ramp-down")
    p.add_argument("--ramp-up", type=int, default=120, dest="ramp_up_seconds")
    p.add_argument("--sustain", type=int, default=180, dest="sustain_seconds")
    p.add_argument("--ramp-down", type=int, default=120, dest="ramp_down_seconds")
    p.add_argument("--scenario", default="chat",
                   choices=["chat", "stream", "cross", "cache", "mixed"])
    p.add_argument("--request-timeout", type=float, default=60.0,
                   dest="request_timeout_seconds")
    p.add_argument("--connect-timeout", type=float, default=10.0,
                   dest="connect_timeout_seconds")
    p.add_argument("--ip-pool-size", type=int, default=4096,
                   help="X-Forwarded-For 地址池大小，默认 4096")
    p.add_argument("--http2", action="store_true", default=False,
                   help="显式启用 HTTP/2；默认按网关当前 HTTP/1.1 能力测试")
    p.add_argument("--trust-env", action="store_true", default=False,
                   dest="trust_env",
                   help="继承 HTTP(S)/SOCKS 代理环境变量；默认关闭，避免 localhost 基准被代理干扰")
    p.add_argument("--no-docker-monitor", action="store_true", default=False,
                   dest="no_docker_monitor",
                   help="禁用 Docker 资源监控")
    p.add_argument("--validate", action="store_true", default=False,
                   dest="validate_models",
                   help="启动前逐模型探测,过滤不可用模型")
    parsed = vars(p.parse_args())
    # 只取 Config dataclass 有的字段
    cfg_fields = {f.name for f in Config.__dataclass_fields__.values()}
    return Config(**{k: v for k, v in parsed.items() if k in cfg_fields})


async def main() -> int:
    cfg = parse_args()

    # 校验
    if not cfg.api_key and not os.path.exists(cfg.api_keys_file):
        print(f"[ERROR] API keys 文件不存在: {cfg.api_keys_file}")
        print(f"  请先运行: bash setup.sh {cfg.max_concurrency}")
        return 1

    # 若 duration 覆盖了 ramp_up/sustain/ramp_down, 按比例分配
    if cfg.duration_seconds != 420:
        total = cfg.duration_seconds
        cfg.ramp_up_seconds = max(10, total // 5)          # 20%
        cfg.sustain_seconds = max(10, total * 3 // 5)      # 60%
        cfg.ramp_down_seconds = max(10, total // 5)        # 20%

    keys = [cfg.api_key] if cfg.api_key else load_api_keys(cfg.api_keys_file)
    if not keys:
        print("[ERROR] 至少需要一个 API key（--api-key 或 --api-keys-file）")
        return 1
    if len(keys) < cfg.max_concurrency:
        print(f"[WARN] API keys 不足: {len(keys)} < {cfg.max_concurrency} (并发数)")
        print(f"  限流是 per-key 的,key 不足时高并发可能触发 429。")
        print(f"  建议: bash setup.sh {cfg.max_concurrency}")

    # 场景解析
    scenario_map = {
        "chat": ["chat"],
        "stream": ["stream"],
        "cross": ["cross"],
        "cache": ["cache"],
        "mixed": ["chat", "stream", "cross"],
    }
    scenarios = scenario_map[cfg.scenario]

    # 显式模型用于确定性 Mock 基准；未指定时才查询 DB，保留真实上游体验测试。
    if cfg.fixed_model:
        model_pool = {sc: [cfg.fixed_model] for sc in scenarios}
        print(f"\n[固定模型] {cfg.fixed_model}（跳过 MySQL 模型发现）")
    else:
        print(f"\n[模型发现] 查询网关中所有可用模型...")
        model_pool = discover_models()
    for sc in scenarios:
        models = model_pool.get(sc, [])
        print(f"  [{sc}] {len(models)} models")

    # 可选: 快速验证模型可用性 (过滤 404/502)
    if cfg.validate_models:
        print(f"\n[模型验证] 逐模型探测...")
        key = keys[0] if keys else ""
        for sc in scenarios:
            ok_models = []
            for m in model_pool.get(sc, []):
                spec = _SCENARIO_SPEC[sc]
                try:
                    # 用场景对应的客户端 profile 伪装 UA (与正式压测一致)
                    probe_profile = get_profile(sc)
                    probe_headers = dict(probe_profile["headers"])
                    probe_headers["Authorization"] = f"Bearer {key}"
                    probe_headers["Content-Type"] = "application/json"
                    resp = httpx.post(
                        f"{cfg.base_url}{spec['path']}",
                        headers=probe_headers,
                        json={"model": m, "messages": [{"role": "user", "content": "hi"}], "max_tokens": 3},
                        timeout=15,
                    )
                    if resp.status_code == 200:
                        ok_models.append(m)
                    else:
                        print(f"    {sc}/{m}: {resp.status_code} (跳过)")
                except Exception:
                    print(f"    {sc}/{m}: TIMEOUT (跳过)")
            if ok_models:
                model_pool[sc] = ok_models
                print(f"  [OK] {sc}: {len(ok_models)} 个有效模型")
    print()

    # HTTP 客户端
    limits = httpx.Limits(
        max_connections=cfg.max_concurrency + 50,
        max_keepalive_connections=cfg.max_concurrency,
    )
    async with httpx.AsyncClient(
        base_url=cfg.base_url,
        timeout=httpx.Timeout(cfg.request_timeout_seconds,
                              connect=cfg.connect_timeout_seconds),
        limits=limits,
        http2=cfg.http2,
        trust_env=cfg.trust_env,
        # 哨兵 User-Agent: 所有请求都会经过 build_request 显式设置为 Codex/Claude Code UA,
        # 这个默认值只在意外漏设时出现,避免暴露 python-httpx/x.x.x
        headers={"User-Agent": "MISSING-PROFILE"},
    ) as client:
        # Docker 监控
        monitor: Optional[DockerMonitor] = None
        docker_csv: Optional[str] = None
        if not cfg.no_docker_monitor:
            os.makedirs(cfg.output_dir, exist_ok=True)
            docker_csv = os.path.join(cfg.output_dir,
                                      f"docker_stats_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv")
            monitor = DockerMonitor(cfg.docker_monitor_interval, docker_csv)
            monitor.start()
            print(f"[Docker 监控] 启动, 写入 {docker_csv}")

        gateway_metrics_before = await fetch_gateway_metrics(client, keys[0])
        try:
            runner = StressRunner(cfg, keys, model_pool, client)
            summary = await runner.run(scenarios)
        finally:
            if monitor:
                monitor.stop()
        gateway_metrics_after = await fetch_gateway_metrics(client, keys[0])
        attach_gateway_metric_deltas(summary, gateway_metrics_before,
                                     gateway_metrics_after, scenarios)

        # 报告
        print_report(summary)

        json_path = generate_json_report(summary, docker_csv, cfg.output_dir)
        print(f"\n[JSON 报告] {json_path}")

        md_path = generate_markdown_report(summary, docker_csv, cfg.output_dir)
        print(f"[MD  报告] {md_path}")

        if docker_csv and os.path.exists(docker_csv):
            print(f"[Docker CSV] {docker_csv}")

    return 0


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main()))
    except KeyboardInterrupt:
        print("\n\n[中断] 用户取消")
        sys.exit(130)
