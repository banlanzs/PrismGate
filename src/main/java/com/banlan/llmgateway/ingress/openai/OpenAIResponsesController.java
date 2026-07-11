package com.banlan.llmgateway.ingress.openai;

import com.banlan.llmgateway.core.codec.impl.openai.OpenAIResponsesCodec;
import com.banlan.llmgateway.gateway.exception.GatewayException;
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
 * OpenAI Responses 入口 (/v1/responses).
 * W10.1 非流式 + W10.2 流式.
 *
 * 同 path 两个方法按 Accept 头分流 (与 OpenAIChatController 一致):
 *   - 非流式(默认): Mono<ResponseEntity<String>>, 不设 produces, 走 ResponseEntityResultHandler
 *   - 流式: produces=TEXT_EVENT_STREAM, Flux<ServerSentEvent<String>>, 走 SSE writer
 *
 * Responses 流式是事件驱动 (event:response.xxx + data:{type:...}),
 * 客户端发 stream=true + Accept: text/event-stream 命中流式方法.
 */
@Tag(name = "OpenAI Responses", description = "OpenAI Responses 协议入口 (/v1/responses), Codex CLI / Agents SDK 默认路径")
@RestController
@RequiredArgsConstructor
public class OpenAIResponsesController {

    private final ChatService chatService;
    private final ObjectMapper objectMapper;

    /** 非流式入口。curl 不带 Accept 也会命中此方法。 */
    @PostMapping(value = "/v1/responses")
    public Mono<ResponseEntity<String>> responses(@RequestBody String rawBody, ServerWebExchange exchange) {
        if (isStream(rawBody)) {
            return Mono.error(new GatewayException(
                    400, "invalid_request_error", "accept_mismatch",
                    "request has stream=true but Accept is not text/event-stream"));
        }
        Long userId = exchange.getAttribute(AuthFilter.USER_ID_ATTR);
        String ua = exchange.getRequest().getHeaders().getFirst("User-Agent");
        String ip = extractClientIp(exchange);
        return chatService.chatNonStream(OpenAIResponsesCodec.PROTOCOL, rawBody, userId, ua, ip,
                        exchange.getRequest().getHeaders())
                .map(body -> ResponseEntity.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(body));
    }

    /** 流式入口：客户端须带 Accept: text/event-stream。 */
    @PostMapping(value = "/v1/responses", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> responsesStream(@RequestBody String rawBody, ServerWebExchange exchange) {
        if (!isStream(rawBody)) {
            return Flux.just(ServerSentEvent.<String>builder()
                            .data("{\"error\":{\"message\":\"stream=false but Accept is text/event-stream\",\"type\":\"invalid_request_error\",\"code\":\"accept_mismatch\"}}")
                            .build(),
                    ServerSentEvent.<String>builder().data("[DONE]").build());
        }
        Long userId = exchange.getAttribute(AuthFilter.USER_ID_ATTR);
        String ua = exchange.getRequest().getHeaders().getFirst("User-Agent");
        String ip = extractClientIp(exchange);
        return chatService.chatStream(OpenAIResponsesCodec.PROTOCOL, rawBody, userId, ua, ip,
                exchange.getRequest().getHeaders());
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

    private String extractClientIp(ServerWebExchange exchange) {
        String xff = exchange.getRequest().getHeaders().getFirst("X-Forwarded-For");
        if (xff != null && !xff.isBlank()) {
            return xff.split(",")[0].trim();
        }
        if (exchange.getRequest().getRemoteAddress() != null) {
            return exchange.getRequest().getRemoteAddress().getAddress().getHostAddress();
        }
        return null;
    }
}
