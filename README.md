# LLM Gateway —— 多协议 AI API 网关

> **Java 21 + Spring Boot 3 + WebFlux** | OpenAI / Anthropic / Gemini 三协议 9 组合互转

## 🎯 项目定位

一个**多协议 AI API 网关**，通过统一中间表示（IR）+ 双向 Codec 架构，实现任意 SDK 调任意模型的自动格式转换。

**核心价值**：用 IR 架构解决 N×M 协议转换问题，变成 N+M 的 Codec 实现。

---

## 🏗️ 项目结构（模块化分层）

```
com.banlan.llmgateway/
│
├── core/                              ⭐ 核心层（简历重点）
│   ├── ir/                            统一中间表示 (8 个 Unified* 类)
│   ├── codec/                         协议编解码接口 + 注册表
│   │   └── impl/                      三协议实现
│   │       ├── openai/                OpenAI Chat Codec
│   │       ├── anthropic/             Anthropic Messages Codec
│   │       └── gemini/                Gemini v1beta Codec
│   ├── router/                        路由 & 负载均衡
│   └── service/                       核心业务
│       ├── ChatService                ⭐ 协议转换引擎
│       ├── ChannelService             渠道选择
│       └── UsageService               用量记录
│
├── gateway/                           网关基础设施层
│   ├── filter/                        AuthFilter (API Key 鉴权)
│   ├── exception/                     全局异常处理
│   └── resilience/                    可靠性组件
│       ├── HealthService              健康熔断 (CLOSED/OPEN/HALF_OPEN)
│       ├── RateLimiter                Redis 滑动窗口限流
│       └── ResponseCache              Caffeine IR 响应缓存
│
├── admin/                             管理后台（独立模块）
│   ├── controller/                    REST API + Thymeleaf 看板
│   ├── service/                       AdminService
│   └── dto/                           数据传输对象
│
├── ingress/                           入口协议层
│   ├── openai/                        POST /v1/chat/completions
│   ├── anthropic/                     POST /v1/messages
│   └── gemini/                        POST /v1beta/models/{model}:generateContent
│
└── infra/                             基础设施层
    ├── config/                        WebClientConfig, OpenApiConfig
    ├── entity/                        数据库实体 (Channel, AppUser, UsageLog, ModelMapping)
    └── mapper/                        MyBatis-Plus Mapper
```

---

## 🎯 分层职责

| 层 | 职责 | 面试重点 |
|---|---|---|
| **core/** | 核心业务逻辑 | IR 抽象、Codec 自注册、N×M→N+M |
| **gateway/** | 网关基础设施 | 鉴权、熔断、限流、缓存 |
| **admin/** | 管理后台 | CRUD、Thymeleaf、聚合统计 |
| **ingress/** | 协议入口 | 三协议端点、流式/非流式分流 |
| **infra/** | 基础设施 | MyBatis-Plus、WebClient 配置 |

### 设计原则

- **core/** 是最内层，不依赖其他业务包
- **gateway/** 提供横切关注点，被 core/ 使用
- **admin/** 独立模块，只依赖 infra/
- **ingress/** 薄层，只调用 core/service
- **infra/** 最外层，只提供数据访问

---

## ⚡ 核心特性

### 1. 协议矩阵（9/9 格全通）

```
              ── 出口协议 (Egress) ──
              OpenAI   Anthropic   Gemini
           ┌────────┬──────────┬────────┐
入 OpenAI   │   透传  │  O→A 转换 │  O→G   │
口 Anthropic│  A→O   │   透传    │  A→G   │
协 Gemini   │  G→O   │  G→A     │  透传   │
议          └────────┴──────────┴────────┘
```

### 2. 转换流水线

```
客户端请求 → decode → IR → encode → 上游 API → decodeUpstream → IR → encodeClient → 客户端响应
```

### 3. 关键技术点

- **IR 抽象**：三协议差异对齐（system 位置、role 映射、config 嵌套、finish_reason、usage）
- **Codec 自注册**：`@Component` + `CodecRegistry`，开闭原则
- **流式处理**：SSE 实时推送，支持跨协议流式转换
- **可靠性**：健康熔断、Redis 滑动窗口限流、Caffeine 缓存

---

## 🛠️ 技术栈

| 类别 | 选型 |
|---|---|
| 语言 | Java 21 |
| 框架 | Spring Boot 3.3 |
| Web | Spring WebFlux + Reactor |
| HTTP 客户端 | WebClient |
| 持久层 | MyBatis-Plus |
| 数据库 | MySQL 8 |
| 缓存 | Caffeine + Redis 7 |
| 接口文档 | springdoc-openapi (Swagger UI) |
| 模板引擎 | Thymeleaf (管理后台) |

---

## 📊 项目统计

- **代码行数**：~5200 行
- **Java 文件**：53 个
- **测试用例**：81 个（全部通过）
- **协议支持**：4 种（OpenAI Chat / OpenAI Responses / Anthropic / Gemini）
- **矩阵组合**：16 种（4×4，含工具调用 + 流式）

---

## 🚀 快速开始

### 1. 环境准备

- Java 21
- MySQL 8
- Redis 7
- Docker (可选)

### 2. 启动项目

```bash
# 编译
mvn clean compile

# 运行测试
mvn test

# 启动应用
mvn spring-boot:run
```

### 3. 验证接口

```bash
# OpenAI 格式调用
curl -X POST http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer sk-gateway-root" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hello"}]}'

# Anthropic 格式调用
curl -X POST http://localhost:8080/v1/messages \
  -H "Authorization: Bearer sk-gateway-root" \
  -H "Content-Type: application/json" \
  -d '{"model":"claude-3-5-sonnet","max_tokens":100,"messages":[{"role":"user","content":"hello"}]}'

# Gemini 格式调用
curl -X POST http://localhost:8080/v1beta/models/gemini-2.5-flash:generateContent \
  -H "Authorization: Bearer sk-gateway-root" \
  -H "Content-Type: application/json" \
  -d '{"contents":[{"parts":[{"text":"hello"}]}]}'
```

---

## 📚 文档

- **[DESIGN.md](./DESIGN.md)**：详细设计文档（协议矩阵、IR 设计、避坑清单）
- **[Swagger UI](http://localhost:8080/swagger-ui.html)**：API 接口文档
- **[管理后台](http://localhost:8080/admin/ui/channels)**：Thymeleaf 看板

---

## 💡 面试表达要点

### 1. 一句话概括

> "用 IR 架构解决 N×M 协议转换问题，变成 N+M 的 Codec 实现"

### 2. 核心价值（面试重点）

- **IR 抽象**：三协议差异对齐（system 位置、role 映射、config 嵌套、finish_reason、usage）
- **Codec 自注册**：`@Component` + `CodecRegistry`，开闭原则
- **流式处理**：SSE 分层错误处理（建连失败 vs 流中断）

### 3. 技术深度点

- OpenAI `tool_calls.arguments` 是 JSON 字符串（二次解析坑）
- Gemini `model` role 映射（不是 `assistant`）
- 流式 usage 三协议位置不同

---

## 📈 项目进度

- [x] W1-W2：骨架 + OpenAI 流式透传
- [x] W3-W4：O↔A 双向转换
- [x] W5：引入 Gemini
- [x] W6：工具调用互转
- [x] W6.5：流式跨协议转换
- [x] W7：计费 + 健康熔断
- [x] W8：Prompt 缓存 + 限流
- [x] W9：G↔A + 管理后台
- [x] W9.5：Swagger UI
- [x] W9.6：Thymeleaf 看板
- [x] W10.1：OpenAI Responses API（/v1/responses，第四协议，矩阵扩为 4×4=16 组合）
- [x] W10.2：Responses 流式（StreamCodec，事件驱动 SSE，Codex CLI 兼容）

---

## 📝 License

MIT
