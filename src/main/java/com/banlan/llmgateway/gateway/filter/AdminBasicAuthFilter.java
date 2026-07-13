package com.banlan.llmgateway.gateway.filter;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;

/**
 * Admin UI Basic Auth 过滤器。
 *
 * <p>拦截 {@code /admin/ui/**}（含表单提交、fetch-models、settings 等 UI 接口）。
 * 环境变量 {@code ADMIN_USER}/{@code ADMIN_PASSWORD} 均设置时启用；
 * 未设置则直接放行（本地开发/简历演示友好）。
 *
 * <p>Order 比 {@link AuthFilter}({@code -100}) 更早（{@code -110}），先做 Basic Auth 再走原白名单。
 *
 * <p>生产部署 checklist：在 docker-compose / 启动参数注入 {@code ADMIN_USER}/{@code ADMIN_PASSWORD}。
 */
@Slf4j
@Component
@Order(-110)
public class AdminBasicAuthFilter implements WebFilter {

    private static final String PROTECTED_PREFIX = "/admin/ui";
    private static final String BASIC = "Basic ";

    @Value("${admin.ui.user:}")
    private String adminUser;

    @Value("${admin.ui.password:}")
    private String adminPassword;

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String path = exchange.getRequest().getURI().getPath();
        if (!path.startsWith(PROTECTED_PREFIX)) {
            return chain.filter(exchange);
        }
        // 未配置账号密码 → 视为本地/演示模式，直接放行（首启告警一次由 log 观察）
        if (adminUser == null || adminUser.isBlank()
                || adminPassword == null || adminPassword.isBlank()) {
            return chain.filter(exchange);
        }
        String auth = exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        if (auth == null || !auth.startsWith(BASIC)) {
            return challenge(exchange);
        }
        String decoded;
        try {
            decoded = new String(Base64.getDecoder().decode(auth.substring(BASIC.length()).trim()),
                    StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            return challenge(exchange);
        }
        int idx = decoded.indexOf(':');
        if (idx < 0) {
            return challenge(exchange);
        }
        String user = decoded.substring(0, idx);
        String pass = decoded.substring(idx + 1);
        // 恒时比较，避免时序侧信道
        if (!constantTimeEquals(user, adminUser) || !constantTimeEquals(pass, adminPassword)) {
            return challenge(exchange);
        }
        return chain.filter(exchange);
    }

    private Mono<Void> challenge(ServerWebExchange exchange) {
        ServerHttpResponse resp = exchange.getResponse();
        resp.setStatusCode(HttpStatus.UNAUTHORIZED);
        resp.getHeaders().set(HttpHeaders.WWW_AUTHENTICATE, "Basic realm=\"llm-gateway-admin\"");
        return resp.setComplete();
    }

    private static boolean constantTimeEquals(String a, String b) {
        if (a == null || b == null) {
            return false;
        }
        byte[] ab = a.getBytes(StandardCharsets.UTF_8);
        byte[] bb = b.getBytes(StandardCharsets.UTF_8);
        return MessageDigest.isEqual(ab, bb);
    }
}
