# PrismGate 并发压测方案

## 概述

对 PrismGate 进行**可重复的并发压测**，覆盖确定性网关基准和真实上游体验测试。压测工具链基于 Python asyncio + httpx 实现真异步并发（非线程池模拟），同时采集 Docker 容器资源指标，生成结构化报告。

本目录有两种测试模式：

1. **确定性网关基准（推荐用于性能回归）**：使用 `mock_upstream.py`，固定首包延迟、SSE chunk 数和状态码，不产生真实模型费用；`--model` 可跳过测试前的 MySQL 模型发现，`--api-key` 可直接使用已有测试身份。
2. **真实上游体验测试**：连接实际模型服务，观察端到端体验和协议兼容性；延迟、限流和费用受上游影响，不能与确定性基准的吞吐数字直接合并。

## 核心设计

### 为什么不用传统压测工具

| 工具 | 问题 |
|------|------|
| Apache Bench (ab) | 单 URL,不支持动态 API Key 池化,不支持 SSE 流式 |
| wrk/wrk2 | 不支持请求体动态化,无法按请求切换 API Key |
| k6 | 需额外安装,脚本语法非标准 JS |
| JMeter | GUI 重,CI 集成差,资源消耗大 |

**自研方案优势**: Python stdlib 即可跑, httpx 真 async, API Key 池化规避限流, Docker stats 同步采集, 报告一键生成。

### 压测架构

```
┌──────────────────────────────────────────────────┐
│                  stress_test.py                   │
│                                                   │
│  ┌──────────┐  ┌──────────┐  ┌───────────────┐  │
│  │ Key Pool │  │ Async    │  │ Docker Monitor│  │
│  │ (N keys) │  │ Workers  │  │ (后台线程)     │  │
│  │          │  │ (×1000)  │  │ docker stats  │  │
│  └────┬─────┘  └────┬─────┘  └───────┬───────┘  │
│       │             │                 │           │
│       ▼             ▼                 ▼           │
│  ┌──────────────────────────────────────────────┐ │
│  │      httpx.AsyncClient (HTTP/1.1 默认)       │ │
│  │         Semaphore 并发控制                     │ │
│  └────────────────────┬─────────────────────────┘ │
│                       │                            │
│              Results  │  Metrics                   │
│              ┌────────▼────────┐                   │
│              │ StatsCollector  │                   │
│              │ + Reservoir     │                   │
│              │ + Timeline      │                   │
│              └────────┬────────┘                   │
│                       │                            │
│                       ▼                            │
│              ┌────────────────┐                   │
│              │ JSON + MD 报告 │                   │
│              └────────────────┘                   │
└──────────────────────────────────────────────────┘
                       │
                       ▼
         ┌─────────────────────────┐
         │   PrismGate (Docker)  │
         │   port 8899             │
         │   mem_limit: 896m       │
         │   cpus: 1.0             │
         └───────────┬─────────────┘
                     │
         ┌───────────▼────────────┐
         │  MySQL 8.0  |  Redis 7 │
         │  mem: 512m  |  mem:96m │
         └────────────────────────┘
```

## 快速开始

### 1. 环境准备

```bash
# 确保 Docker 服务在运行
docker compose up -d

# 安装 Python 依赖
pip install httpx pymysql

# 创建测试用户 (默认 1000 个)
# 推荐: Python 版 (跨平台, Windows/Linux/macOS 通用)
cd scripts/stress-test
python setup.py 1000

# 或: Shell 版 (Linux/Docker 环境)
bash setup.sh 1000
```

> **Windows Git Bash 用户**: 如果 `bash setup.sh` 报 `docker.sock` 连接错误，是因为 Git Bash 子 shell 未继承 Docker Desktop 的 `DOCKER_HOST` 环境变量。直接用 `python setup.py 1000` 即可（纯 Python + pymysql 连 DB，不依赖 Docker CLI）。

### 2. 确定性网关基准（本地 Mock）

先启动固定行为的 OpenAI 兼容 Mock：

```bash
cd scripts/stress-test
python mock_upstream.py --port 18080 --delay-ms 5 --chunk-delay-ms 10 --chunks 4
```

在网关中创建一个 OpenAI Chat 渠道，地址指向 Mock：

- 网关在宿主机运行：`http://127.0.0.1:18080`
- 网关在 Docker 中运行：`http://host.docker.internal:18080`

使用固定身份和模型运行短请求基准（不会查询 MySQL 模型列表）：

```bash
python stress_test.py \
  --api-keys-file test_keys.txt \
  --model mock-model \
  --max-concurrency 100 \
  --ip-pool-size 4096 \
  --duration 60 \
  --scenario chat
```

流式基准可以单独运行，便于观察 TTFT、连接占用和内存：

```bash
python stress_test.py \
  --api-keys-file test_keys.txt \
  --model mock-model \
  --max-concurrency 100 \
  --scenario stream
```

Mock 支持 `--status 500`、`--disconnect-after 2` 等进程级故障注入参数；直接请求 Mock 时还可用 `X-Mock-*` 请求头覆盖单次行为，详见 `mock_upstream.py --help`。

`--ip-pool-size` 只降低按来源 IP 限流的干扰，不会绕过按用户/API Key 的限流；持续高并发应准备足量测试 Key，或仅在隔离基准环境临时提高限流阈值。`--api-key` 适合已有测试用户的短冒烟测试。当前 Mock 覆盖 OpenAI Chat 的 `chat`/`stream` 场景，`cross` 场景仍需对应协议上游。

#### 2.1 自动创建并清理临时 Mock 渠道（推荐端到端冒烟）

不想手工改渠道配置时，可由脚本启动 Mock，并在 MySQL 中创建唯一的临时渠道、Key 和 `mock-model` 映射。脚本通过真实网关入口执行 Chat 与 SSE，结束后按依赖顺序删除临时配置及其用量日志：

```bash
cd scripts/stress-test
python e2e_mock_benchmark.py \
  --gateway-url http://127.0.0.1:8899 \
  --upstream-host host.docker.internal \
  --api-key sk-gateway-root \
  --requests 12 \
  --concurrency 4 \
  --scenario both \
  --mock-disconnect-after 2 \
  --stream-read-delay-ms 25 \
  --output results/e2e_mock.json
```

网关若直接运行在宿主机，把 `--upstream-host` 改为 `127.0.0.1`。默认 Mock 绑定随机端口，避免占用已有服务；若需要保留临时渠道排查，可加 `--keep-channel`，否则脚本会自动清理。该脚本默认关闭系统代理继承，适合本机确定性基准。`--mock-disconnect-after` 可模拟上游在指定 chunk 后断流，`--stream-read-delay-ms` 可在客户端每读到一个 SSE 事件后人为等待，用于近似慢消费者；远端代理链路验证可显式加 `--trust-env`。

### 3. 真实上游冒烟测试 (100 并发 / 60s)

验证工具链正常,确认网关响应正确:

```bash
cd scripts/stress-test
python stress_test.py \
  --api-keys-file test_keys.txt \
  --max-concurrency 100 \
  --duration 60
```

### 4. 真实上游全量压测 (1000 并发 / 7min)

```bash
python stress_test.py \
  --api-keys-file test_keys.txt \
  --max-concurrency 1000 \
  --scenario mixed
```

### 5. 查看报告

```bash
ls results/
# stress_report_20260719_143022.json   # 结构化 JSON (供程序消费)
# stress_report_20260719_143022.md     # Markdown 报告 (供人阅读)
# docker_stats_20260719_143022.csv     # Docker 资源时序 (供 Excel 分析)
```

## 场景说明

| 场景 | 端点 | 特点 | 测试目的 |
|------|------|------|----------|
| `chat` | `POST /v1/chat/completions` | 非流式,短回复 | 基础吞吐,纯转发延迟 |
| `stream` | `POST /v1/chat/completions` + SSE | 流式,长连接 | 连接保持,TTFB,内存 |
| `cross` | `POST /v1/messages` (A→O) | IR 转换链路 | CPU 密集 (序列化/反序列化) |
| `cache` | `POST /v1/chat/completions` | `temperature=0` 的相同请求重复 | 仅在实际选择跨协议出口时观察 Caffeine 命中；同协议透传不会读取该缓存 |
| `mixed` | 以上三种混合 (1:1:1) | 真实流量模拟 | 综合性能 |

## 压测阶段

```
并发数
  │
1000├────────          ████████████████████          ────────
    │        ██        ██                ██        ██
 500├      ██  ██    ██                  ██    ██
    │    ██      ████                      ████
  10├──██                                    ██──
    └────┬────────────┬──────────────────┬────────────┬──→ 时间
       爬坡 120s    稳态 180s          降载 120s    结束
```

1. **爬坡 (Ramp-up, 120s)**: 并发从 10 线性增至 1000,观察延迟-RPS 关系曲线
2. **稳态 (Sustain, 180s)**: 维持峰值并发,观察稳态吞吐和资源利用率
3. **降载 (Ramp-down, 120s)**: 线性降载,观察释放速度和内存回收

## 采集指标

### 应用层

| 类别 | 指标 | 采集方式 |
|------|------|----------|
| 吞吐 | RPS (每秒请求数) | 时序窗口聚合 |
| 延迟 | min / max / mean / p50 / p75 / p90 / p95 / p99 / p999 | 水库采样 |
| TTFB | 首字节时间 (流式) | 首个 SSE chunk 时间戳 |
| 错误 | 4xx / 5xx / timeout / connection_error | 按类型分组 |
| 业务 | token 消耗 | 响应体解析 |
| 网关运行态 | 缓存请求/命中增量、命中率 | 压测前后读取 `/actuator/prometheus`；无权限或端点不可用时标记为不可用 |

Actuator 计数器是实例级统计；压测期间若有其他请求进入同一网关，缓存增量会包含这些流量，应在隔离实例中采集。

### 基础设施

| 容器 | 指标 | 采集方式 |
|------|------|----------|
| prism-gate | CPU% / MEM / NET IO / BLOCK IO / PIDs | `docker stats --no-stream` |
| prism-gate-mysql | 同上 | 同上 |
| prism-gate-redis | 同上 | 同上 |

### 衍生分析

- **延迟-RPS 曲线**: 找出系统容量拐点 (延迟陡增时对应的 RPS)
- **长尾分析**: p999/p99 比值,判断是否有偶发大延迟
- **缓存效果**: cache 场景的命中率 vs 延迟改善
- **跨协议代价**: cross vs chat 场景的延迟增量 = IR 序列化开销

## 关键设计决策

### API Key 池化

网关限流是**用户级**（Redis 滑动窗口 60 req/min/key），1000 并发各用不同 key 才能绕过限流。`setup.sh` 在 DB 创建 N 个测试用户（`sk-stress-{random}`），`stress_test.py` 每请求随机取 key。

### 水库采样 (Reservoir Sampling)

全量存储 10 万+ 延迟数据会撑爆内存。水库采样固定容量 20k，等概率保留，O(1) 内存计算 p50-p999 分位数无偏。

### 并发控制: asyncio.Semaphore

不是"起 1000 个线程"，而是 1000 个协程共享一个 Semaphore。Semaphore 值按爬坡曲线动态调整：每秒计算 target 并增减许可数。

### 真实上游调用

真实上游模式走**真实上游 LLM API**（中转站），短 prompt ("hi" + max_tokens=10) 将 token 消耗降到最低。确定性网关基准应使用上一节的 Mock，不应把 Mock 结果当成模型服务端到端延迟。

> ⚠️ **成本警告**: 如果使用付费 API（如 OpenAI 官方），请先用 `--max-concurrency 10 --duration 30` 估算成本后再放大。

## CLI 参数参考

```
usage: stress_test.py [-h] [--base-url BASE_URL]
                      [--api-keys-file API_KEYS_FILE]
                      [--api-key API_KEY] [--model FIXED_MODEL]
                      [--output-dir OUTPUT_DIR]
                      [--max-concurrency MAX_CONCURRENCY]
                      [--duration DURATION]
                      [--ramp-up RAMP_UP] [--sustain SUSTAIN]
                      [--ramp-down RAMP_DOWN]
                      [--scenario {chat,stream,cross,cache,mixed}]
                      [--request-timeout REQUEST_TIMEOUT]
                      [--connect-timeout CONNECT_TIMEOUT]
                      [--ip-pool-size IP_POOL_SIZE] [--http2] [--trust-env]
                      [--no-docker-monitor]
```

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `--base-url` | `http://localhost:8899` | 网关地址 |
| `--api-keys-file` | `test_keys.txt` | API Key 池文件 |
| `--api-key` | 无 | 直接使用一个 API Key，适合确定性短基准 |
| `--model` | 自动发现 | 固定模型名；设置后跳过 MySQL 模型发现 |
| `--max-concurrency` | `1000` | 峰值并发数 |
| `--duration` | `420` | 总时长(秒),自动按 20%/60%/20% 分配三个阶段 |
| `--ramp-up` | `120` | 爬坡时长 (覆盖自动分配) |
| `--sustain` | `180` | 稳态时长 |
| `--ramp-down` | `120` | 降载时长 |
| `--scenario` | `chat` | 压测场景 |
| `--request-timeout` | `60.0` | 单请求超时(秒) |
| `--connect-timeout` | `10.0` | 建连超时(秒) |
| `--ip-pool-size` | `4096` | RFC 预留来源 IP 池大小，降低 IP 限流干扰 |
| `--http2` | 关闭 | 显式启用 HTTP/2；当前网关默认按 HTTP/1.1 基准测试 |
| `--trust-env` | 关闭 | 继承系统 HTTP(S)/SOCKS 代理；远端测试需要时显式开启 |
| `--no-docker-monitor` | `false` | 禁用 Docker 监控 |

`--http2` 默认关闭是有意的：当前网关未显式开启服务端 HTTP/2，只有在前置代理或部署配置确实启用 HTTP/2 时才打开，避免测试协议能力失真。
`--trust-env` 默认关闭是为了让 localhost 确定性基准绕过开发机代理；开启前请确认代理支持当前 httpx 配置。

## 报告解读指南

### 健康系统特征

- p50 < 2000ms, p95 < 5000ms, p99 < 10000ms
- 错误率 < 1% (429 不算错,说明限流生效)
- Docker CPU < 80%, 内存无持续上涨 (无泄漏)
- 降载阶段延迟回落,系统恢复

### 异常信号

| 现象 | 可能原因 |
|------|----------|
| p99 远大于 p95 (5×+) | GC STW / Redis 抖动 / 上游偶尔慢 |
| 错误率突然跳升 | 上游限流 / 连接池耗尽 / OOM |
| 内存持续上涨不回落 | 内存泄漏 (检查 ByteBuf 释放) |
| RPS 增长但 p50 不变 | 还未到瓶颈,可继续加压 |
| RPS 不增反降 + p50 暴增 | 已过容量拐点,系统过载 |
| 容器 PIDs 爆增 | 虚拟线程泄漏或连接泄漏 |

## 文件结构

```
scripts/stress-test/
├── README.md            # 本文档
├── setup.py             # 环境准备脚本 (Python 版, 推荐)
├── setup.sh             # 环境准备脚本 (Shell 版)
├── mock_upstream.py     # 确定性 OpenAI 兼容 Mock 上游
├── stress_test.py       # 主压测脚本 (Python asyncio)
├── test_mock_upstream.py # Mock 回归测试
├── test_stress_config.py # 压测配置回归测试
├── test_keys.txt        # API Key 池 (setup 脚本自动生成)
└── results/             # 报告输出目录
    ├── stress_report_*.json
    ├── stress_report_*.md
    └── docker_stats_*.csv
```

## 故障排查

### "API keys 文件不存在"

```bash
bash setup.sh 1000    # 先创建测试用户
```

### "httpx 模块不存在"

```bash
pip install httpx
```

### "prism-gate-mysql 容器未运行"

```bash
docker compose up -d mysql
# 等待 healthy 后再跑 setup.sh
```

### 大量 429 (rate_limit_exceeded)

Key 池不够大或限流阈值太低。解决方案:
1. 增加测试用户 `bash setup.sh 2000`
2. 或临时调高限流 `application.yml` → `ratelimit.max-requests: 6000`

### 大量连接超时

网关 Netty worker 线程不够或连接池耗尽。观察 Docker stats 中 gateway CPU 是否打满。
可尝试: 增加 `--connect-timeout 30` 或降低 `--max-concurrency`。

### Windows Docker stats 无数据

Windows 下 `docker stats` 格式可能略有不同。检查:
```bash
docker stats --no-stream --format "{{.Name}},{{.CPUPerc}},{{.MemUsage}},{{.MemPerc}},{{.NetIO}},{{.BlockIO}},{{.PIDs}}"
```
