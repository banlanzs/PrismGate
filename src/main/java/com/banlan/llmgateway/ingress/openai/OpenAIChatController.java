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
 * OpenAI Chat Completions 入口。
 * OpenAI-compatible clients do not consistently send Accept: text/event-stream,
 * so JSON or SSE is selected from the request body stream field.
 */
@Tag(name = "OpenAI Chat", description = "OpenAI Chat Completions 协议入口 (/v1/chat/completions)")
@RestController
@RequiredArgsConstructor
public class OpenAIChatController {

    private final ChatService chatService;
    private final ObjectMapper objectMapper;

    @PostMapping(value = "/v1/chat/completions")
    public Mono<ResponseEntity<?>> chat(@RequestBody String rawBody, ServerWebExchange exchange) {
        Long userId = exchange.getAttribute(AuthFilter.USER_ID_ATTR);
        String ua = extractUserAgent(exchange);
        String ip = extractClientIp(exchange);
        if (isStream(rawBody)) {
            Flux<ServerSentEvent<String>> body = chatService.chatStream(
                    OpenAIChatCodec.PROTOCOL, rawBody, userId, ua, ip, exchange.getRequest().getHeaders());
            return Mono.just(ResponseEntity.ok()
                    .contentType(MediaType.TEXT_EVENT_STREAM)
                    .body(body));
        }
        return chatService.chatNonStream(OpenAIChatCodec.PROTOCOL, rawBody, userId, ua, ip,
                        exchange.getRequest().getHeaders())
                .map(body -> (ResponseEntity<?>) ResponseEntity.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(body));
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
