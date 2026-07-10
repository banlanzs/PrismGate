package com.banlan.llmgateway.ingress.openai;

import com.banlan.llmgateway.core.codec.impl.openai.OpenAIChatCodec;
import com.banlan.llmgateway.gateway.filter.AuthFilter;
import com.banlan.llmgateway.core.service.ChatService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * OpenAI Chat Completions 入口。同 path 两个方法按 Accept 头分流:
 *   - 非流式(默认): Mono<ResponseEntity<String>>, 不设 produces, 走 ResponseEntityResultHandler
 *   - 流式: produces=TEXT_EVENT_STREAM, Flux<ServerSentEvent<String>>, 走 SSE writer
 *
 * 非流式不设 produces=APPLICATION_JSON: 显式 produces 会让 ResponseBodyResultHandler 接管,
 * 把 ResponseEntity 当普通 bean Jackson 序列化(输出 headers/body/statusCode wrapper).
 * 不设 produces 时 Spring 识别 ResponseEntity 返回类型走 ResponseEntityResultHandler.
 *
 * 流式 produces=TEXT_EVENT_STREAM: 客户端发 Accept: text/event-stream 命中此方法.
 * body.stream 字段仍由 ChatService 校验.
 */
@Tag(name = "OpenAI Chat", description = "OpenAI Chat Completions 协议入口 (/v1/chat/completions)")
@RestController
@RequiredArgsConstructor
public class OpenAIChatController {

    private final ChatService chatService;
    private final ObjectMapper objectMapper;

    /** 非流式入口（默认）。curl 不带 Accept 也会命中此方法。 */
    @PostMapping(value = "/v1/chat/completions")
    public Mono<ResponseEntity<String>> chat(@RequestBody String rawBody, ServerWebExchange exchange) {
        if (isStream(rawBody)) {
            // body.stream=true 但未带 Accept: text/event-stream：以 Accept 为准报错
            return Mono.error(new com.banlan.llmgateway.gateway.exception.GatewayException(
                    400, "invalid_request_error", "accept_mismatch",
                    "request has stream=true but Accept is not text/event-stream"));
        }
        Long userId = exchange.getAttribute(AuthFilter.USER_ID_ATTR);
        String ua = extractUserAgent(exchange);
        String ip = extractClientIp(exchange);
        return chatService.chatNonStream(OpenAIChatCodec.PROTOCOL, rawBody, userId, ua, ip)
                .map(body -> ResponseEntity.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(body));
    }

    /** 流式入口：客户端须带 Accept: text/event-stream。 */
    @PostMapping(value = "/v1/chat/completions", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> chatStream(@RequestBody String rawBody, ServerWebExchange exchange) {
        if (!isStream(rawBody)) {
            return Flux.just(ServerSentEvent.<String>builder()
                    .data("{\"error\":{\"message\":\"stream=false but Accept is text/event-stream\",\"type\":\"invalid_request_error\",\"code\":\"accept_mismatch\"}}")
                    .build(),
                    ServerSentEvent.<String>builder().data("[DONE]").build());
        }
        Long userId = exchange.getAttribute(AuthFilter.USER_ID_ATTR);
        String ua = extractUserAgent(exchange);
        String ip = extractClientIp(exchange);
        return chatService.chatStream(OpenAIChatCodec.PROTOCOL, rawBody, userId, ua, ip);
    }

    /** 判断请求体 stream 字段（默认 false）。 */
    private boolean isStream(String rawBody) {
        try {
            JsonNode root = objectMapper.readTree(rawBody);
            JsonNode s = root.get("stream");
            return s != null && s.asBoolean(false);
        } catch (Exception e) {
            return false;
        }
    }

    /** 提取 User-Agent. */
    private String extractUserAgent(ServerWebExchange exchange) {
        return exchange.getRequest().getHeaders().getFirst("User-Agent");
    }

    /** 提取客户端 IP: X-Forwarded-For 优先 (反向代理), 否则 RemoteAddress. */
    private String extractClientIp(ServerWebExchange exchange) {
        String xff = exchange.getRequest().getHeaders().getFirst("X-Forwarded-For");
        if (xff != null && !xff.isBlank()) {
            // X-Forwarded-For: client, proxy1, proxy2 → 取第一个
            return xff.split(",")[0].trim();
        }
        if (exchange.getRequest().getRemoteAddress() != null) {
            return exchange.getRequest().getRemoteAddress().getAddress().getHostAddress();
        }
        return null;
    }
}
