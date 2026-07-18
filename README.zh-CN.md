# LLM Gateway

[English](README.md) | [中文](README.zh-CN.md)

多协议 AI API 网关，技术栈为 **Java 21 + Spring Boot 3.3 + WebFlux**。通过 **IR + 双向 Codec** 实现任意 SDK 调任意上游模型（N×M → N+M）。

## 特性

| 方向 | 说明 |
|------|------|
| 协议 | OpenAI Chat · OpenAI Responses · Anthropic Messages · Google Gemini |
| 转换 | 4×4 协议矩阵；支持流式与工具/函数调用 |
| 调度 | 模型映射；负载均衡：`round_robin` / `weighted` / `least_used` / `latency` |
| 可靠性 | 熔断半开、Redis 滑动窗口限流、Caffeine IR 缓存 |
| 运维 | 请求日志与官方价成本、Thymeleaf 管理台、Swagger UI |

**流水线：** `客户端 → decode → IR → encode → 上游 → decodeUpstream → IR → encodeClient → 客户端`

## 技术栈

- Java 21、Spring Boot 3.3.13、WebFlux、WebClient  
- MyBatis-Plus、MySQL 8、Flyway  
- Redis 7（限流）、Caffeine（响应缓存）  
- Thymeleaf 管理台、springdoc OpenAPI 2.6  

## 端口

| 方式 | 网关 | MySQL | Redis |
|------|------|-------|-------|
| Docker Compose | **`8899`**（→ 容器 8080） | `3307`（→ 3306） | `6380`（→ 6379） |
| 本地 jar | `8080` | `3306` | `6379` |

## 快速开始（Docker）

```bash
docker compose up -d --build
```

| 地址 | 说明 |
|------|------|
| http://localhost:8899/ | 管理台 |
| http://localhost:8899/swagger-ui.html | API 文档 |
| http://localhost:8899/dashboard | 看板 |

管理台账号：`admin` / `changeme`  
默认网关 API Key：**`sk-gateway-root`**

```bash
curl -s http://localhost:8899/v1/chat/completions \
  -H "Authorization: Bearer sk-gateway-root" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hi"}]}'
```

调真实上游前，请在管理台配置渠道与模型映射。

## API

| 协议 | 路径 |
|------|------|
| OpenAI Chat | `POST /v1/chat/completions` |
| OpenAI Responses | `POST /v1/responses` |
| Anthropic | `POST /v1/messages` |
| Gemini | `POST /v1beta/models/{model}:generateContent` |
| Gemini 流式 | `POST /v1beta/models/{model}:streamGenerateContent` |
| 模型列表 | `GET /v1/models` |

鉴权：`Authorization: Bearer <gateway api_key>`

## 结构

```
com.banlan.llmgateway/
├── core/       # IR、Codec、路由、ChatService
├── gateway/    # 鉴权、限流、熔断、缓存
├── admin/      # REST + Thymeleaf 管理台
├── ingress/    # 协议入口
└── infra/      # 实体、Mapper、配置
```

架构见 `DESIGN.md`。

## 许可

用于学习 / 作品集展示。
