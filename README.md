# LLM Gateway

[English](README.md) | [中文](README.zh-CN.md)

Multi-protocol AI API gateway built with **Java 21 + Spring Boot 3.3 + WebFlux**. Any client SDK can reach any upstream model via **IR + bidirectional codecs** (N×M → N+M).

## Features

| Area | Detail |
|------|--------|
| Protocols | OpenAI Chat · OpenAI Responses · Anthropic Messages · Google Gemini |
| Conversion | Full 4×4 matrix; streaming + tool/function calling |
| Routing | Model mapping; LB: `round_robin` / `weighted` / `least_used` / `latency` |
| Resilience | Circuit breaker (half-open), Redis sliding-window rate limit, Caffeine IR cache |
| Ops | Usage logs & official-price cost, Thymeleaf admin, Swagger UI |

**Pipeline:** `client → decode → IR → encode → upstream → decodeUpstream → IR → encodeClient → client`

## Stack

- Java 21, Spring Boot 3.3.13, WebFlux, WebClient  
- MyBatis-Plus, MySQL 8, Flyway  
- Redis 7 (rate limit), Caffeine (response cache)  
- Thymeleaf admin, springdoc OpenAPI 2.6  

## Ports

| Mode | Gateway | MySQL | Redis |
|------|---------|-------|-------|
| Docker Compose | **`8899`** (→ container 8080) | `3307` (→ 3306) | `6380` (→ 6379) |
| Local jar | `8080` | `3306` | `6379` |

## Quick start (Docker)

```bash
docker compose up -d --build
```

| URL | Notes |
|-----|--------|
| http://localhost:8899/ | Admin console |
| http://localhost:8899/swagger-ui.html | API docs |
| http://localhost:8899/dashboard | Dashboard |

Admin basic auth: `admin` / `changeme`  
Default gateway API key: **`sk-gateway-root`**

```bash
curl -s http://localhost:8899/v1/chat/completions \
  -H "Authorization: Bearer sk-gateway-root" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hi"}]}'
```

Configure channels and model mappings in the admin UI before calling real upstreams.

## API

| Protocol | Path |
|----------|------|
| OpenAI Chat | `POST /v1/chat/completions` |
| OpenAI Responses | `POST /v1/responses` |
| Anthropic | `POST /v1/messages` |
| Gemini | `POST /v1beta/models/{model}:generateContent` |
| Gemini stream | `POST /v1beta/models/{model}:streamGenerateContent` |
| Models | `GET /v1/models` |

Auth: `Authorization: Bearer <gateway api_key>`

## Layout

```
com.banlan.llmgateway/
├── core/       # IR, codecs, router, ChatService
├── gateway/    # auth, rate limit, health, cache
├── admin/      # REST + Thymeleaf UI
├── ingress/    # protocol endpoints
└── infra/      # entities, mappers, config
```

See `DESIGN.md` for architecture.

## License

Learning / portfolio use.
