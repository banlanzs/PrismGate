package com.banlan.llmgateway.ingress.anthropic;

import com.banlan.llmgateway.core.codec.impl.anthropic.AnthropicCodec;
import com.banlan.llmgateway.gateway.filter.AuthFilter;
import com.banlan.llmgateway.core.service.ChatService;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * Anthropic Messages 入口 (POST /v1/messages).
 * W4 起支持: Anthropic SDK 调本网关, 走 IR 转换到任意出口协议 (A->O / 透传 A->A).
 *
 * 鉴权复用 AuthFilter: Authorization: Bearer <gateway api_key>.
 * anthropic-sdk 用 auth_token (发 Bearer) 而非 api_key.
 *
 * 流式 (stream=true) W4 不支持: 跨协议流式转换留 W6, 同协议透传流式也留 W6 统一实现.
 */
@Tag(name = "Anthropic Messages", description = "Anthropic Messages 协议入口 (/v1/messages)")
@RestController
@RequiredArgsConstructor
public class AnthropicController {

    private final ChatService chatService;

    @PostMapping(value = "/v1/messages", produces = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<String>> messages(@RequestBody String rawBody, ServerWebExchange exchange) {
        Long userId = exchange.getAttribute(AuthFilter.USER_ID_ATTR);
        String ua = exchange.getRequest().getHeaders().getFirst("User-Agent");
        String ip = extractClientIp(exchange);
        return chatService.chatNonStream(AnthropicCodec.PROTOCOL, rawBody, userId, ua, ip)
                .map(body -> ResponseEntity.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(body));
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
