package com.banlan.llmgateway.ingress.anthropic;

import com.banlan.llmgateway.core.codec.impl.anthropic.AnthropicCodec;
import com.banlan.llmgateway.gateway.filter.AuthFilter;
import com.banlan.llmgateway.core.service.ChatService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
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
 * Anthropic Messages 入口 (POST /v1/messages).
 * W4 起支持: Anthropic SDK 调本网关, 走 IR 转换到任意出口协议 (A->O / 透传 A->A).
 *
 * 鉴权复用 AuthFilter: Authorization: Bearer <gateway api_key>.
 * anthropic-sdk 用 auth_token (发 Bearer) 而非 api_key.
 *
 * Claude Code / Anthropic SDK 的流式请求不保证发送 Accept: text/event-stream，
 * 因此按请求体 stream 字段选择 JSON 或 SSE 响应，不能只依赖内容协商分流.
 */
@Tag(name = "Anthropic Messages", description = "Anthropic Messages 协议入口 (/v1/messages)")
@RestController
@RequiredArgsConstructor
public class AnthropicController {

    private final ChatService chatService;
    private final ObjectMapper objectMapper;

    @PostMapping(value = "/v1/messages")
    public Mono<ResponseEntity<?>> messages(@RequestBody String rawBody, ServerWebExchange exchange) {
        Long userId = exchange.getAttribute(AuthFilter.USER_ID_ATTR);
        String ua = exchange.getRequest().getHeaders().getFirst("User-Agent");
        String ip = extractClientIp(exchange);
        if (isStream(rawBody)) {
            Flux<ServerSentEvent<String>> body = chatService.chatStream(
                    AnthropicCodec.PROTOCOL, rawBody, userId, ua, ip, exchange.getRequest().getHeaders());
            return Mono.just(ResponseEntity.ok()
                    .contentType(MediaType.TEXT_EVENT_STREAM)
                    .body(body));
        }
        return chatService.chatNonStream(AnthropicCodec.PROTOCOL, rawBody, userId, ua, ip,
                        exchange.getRequest().getHeaders())
                .map(body -> (ResponseEntity<?>) ResponseEntity.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(body));
    }

    private boolean isStream(String rawBody) {
        try {
            JsonNode stream = objectMapper.readTree(rawBody).get("stream");
            return stream != null && stream.asBoolean(false);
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
