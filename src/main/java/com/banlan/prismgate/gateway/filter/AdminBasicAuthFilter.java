package com.banlan.prismgate.gateway.filter;

import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/** 控制台会话鉴权，登录后才能访问管理页面和管理 API。 */
@Component
@Order(-110)
public class AdminBasicAuthFilter implements WebFilter {
    public static final String SESSION_KEY = "adminAuthenticated";

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String path = exchange.getRequest().getURI().getPath();
        if (!isConsolePath(path) || "/login".equals(path) || "/setup".equals(path) || path.startsWith("/portal")) return chain.filter(exchange);
        return exchange.getSession().flatMap(session -> {
            if (Boolean.TRUE.equals(session.getAttributes().get(SESSION_KEY))) return chain.filter(exchange);
            if (path.startsWith("/api/")) {
                exchange.getResponse().setStatusCode(HttpStatus.UNAUTHORIZED);
                return exchange.getResponse().setComplete();
            }
            exchange.getResponse().setStatusCode(HttpStatus.FOUND);
            exchange.getResponse().getHeaders().setLocation(java.net.URI.create("/login"));
            return exchange.getResponse().setComplete();
        });
    }

    private static boolean isConsolePath(String path) {
        return "/".equals(path) || "/landing".equals(path) || path.startsWith("/dashboard") || path.startsWith("/channels")
                || path.startsWith("/playground") || path.startsWith("/tokens") || path.startsWith("/users")
                || path.startsWith("/usage") || path.startsWith("/logs")
                || path.startsWith("/prices") || path.startsWith("/settings") || "/logout".equals(path) || path.startsWith("/api/");
    }
}

