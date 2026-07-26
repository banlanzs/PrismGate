package com.banlan.prismgate.ingress.openai;

import com.banlan.prismgate.core.service.ImageService;
import com.banlan.prismgate.gateway.filter.AuthFilter;
import io.swagger.v3.oas.annotations.Operation;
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
 * OpenAI Images 兼容入口：POST /v1/images/generations。
 * 路由 IMAGE 渠道，baseUrl 为完整生图端点；响应 OpenAI Images 格式。
 */
@Tag(name = "OpenAI Images", description = "OpenAI Images 生图入口 (/v1/images/generations)")
@RestController
@RequiredArgsConstructor
public class OpenAIImagesController {

    private final ImageService imageService;

    @Operation(summary = "图片生成", description = "OpenAI 兼容生图；model 映射到 IMAGE 渠道并透传 prompt 等参数")
    @PostMapping(value = "/v1/images/generations", consumes = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<String>> generate(@RequestBody String rawBody, ServerWebExchange exchange) {
        Long userId = exchange.getAttribute(AuthFilter.USER_ID_ATTR);
        String ua = extractUserAgent(exchange);
        String ip = extractClientIp(exchange);
        return imageService.generate(rawBody, userId, ua, ip, exchange.getRequest().getHeaders())
                .map(body -> ResponseEntity.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(body));
    }

    private String extractUserAgent(ServerWebExchange exchange) {
        return exchange.getRequest().getHeaders().getFirst("User-Agent");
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
