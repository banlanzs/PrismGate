package com.banlan.prismgate.admin.controller;

import com.banlan.prismgate.admin.service.KeyPortalService;
import com.banlan.prismgate.gateway.resilience.PortalRateGuard;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 未认证门户：展示 API Key 调用情况与余额查询。
 * 路径不走管理后台会话，也不走网关 API Key 鉴权白名单以外的代理入口。
 */
@Controller
@RequiredArgsConstructor
public class KeyPortalController {

    private static final int MIN_KEY_LEN = 8;
    private static final int MAX_KEY_LEN = 512;
    private static final Duration UNIFORM_DELAY = Duration.ofMillis(180);

    private final KeyPortalService keyPortalService;
    private final PortalRateGuard portalRateGuard;

    @GetMapping("/portal")
    public String portalPage() {
        return "admin/portal";
    }

    /**
     * 查询指定 Key 的用量与余额。
     * Key 可来自 Authorization Bearer / X-API-Key / JSON body.apiKey。
     */
    @PostMapping(value = "/portal/api/status", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<ResponseEntity<Map<String, Object>>> status(
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @RequestHeader(value = "X-API-Key", required = false) String xApiKey,
            @RequestBody(required = false) Map<String, Object> body,
            ServerWebExchange exchange) {

        String clientIp = resolveClientIp(exchange.getRequest());
        if (!portalRateGuard.allow(clientIp)) {
            return Mono.just(ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                    .body(errorBody("rate_limited", "查询过于频繁，请稍后再试")));
        }

        String apiKey = extractApiKey(authorization, xApiKey, body);
        String range = body != null && body.get("range") != null
                ? String.valueOf(body.get("range"))
                : "all";

        if (apiKey == null || apiKey.length() < MIN_KEY_LEN || apiKey.length() > MAX_KEY_LEN) {
            // 与无效 key 统一延迟，降低时序侧信道
            return Mono.delay(UNIFORM_DELAY)
                    .thenReturn(ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                            .body(errorBody("invalid_api_key", "API Key 无效或已禁用")));
        }

        return keyPortalService.queryStatus(apiKey, range)
                .delayElement(UNIFORM_DELAY)
                .map(opt -> {
                    if (opt.isEmpty()) {
                        return ResponseEntity.status(HttpStatus.UNAUTHORIZED)
                                .body(errorBody("invalid_api_key", "API Key 无效或已禁用"));
                    }
                    return ResponseEntity.ok(opt.get());
                });
    }

    private static String extractApiKey(String authorization, String xApiKey, Map<String, Object> body) {
        if (authorization != null && authorization.regionMatches(true, 0, "Bearer ", 0, 7)) {
            String token = authorization.substring(7).trim();
            if (!token.isEmpty()) {
                return token;
            }
        }
        if (xApiKey != null && !xApiKey.isBlank()) {
            return xApiKey.trim();
        }
        if (body != null && body.get("apiKey") != null) {
            String fromBody = String.valueOf(body.get("apiKey")).trim();
            if (!fromBody.isEmpty() && !"null".equals(fromBody)) {
                return fromBody;
            }
        }
        return null;
    }

    private static String resolveClientIp(ServerHttpRequest request) {
        // 优先使用 TCP 远端地址，避免客户端伪造 X-Forwarded-For 绕过限流
        if (request.getRemoteAddress() != null && request.getRemoteAddress().getAddress() != null) {
            return request.getRemoteAddress().getAddress().getHostAddress();
        }
        String xff = request.getHeaders().getFirst("X-Forwarded-For");
        if (xff != null && !xff.isBlank()) {
            return xff.split(",")[0].trim();
        }
        return "unknown";
    }

    private static Map<String, Object> errorBody(String code, String message) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("ok", false);
        m.put("code", code);
        m.put("message", message);
        return m;
    }
}
