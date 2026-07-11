package com.banlan.llmgateway.gateway.filter;

import com.banlan.llmgateway.gateway.exception.ErrorResponse;
import com.banlan.llmgateway.infra.entity.AppUser;
import com.banlan.llmgateway.infra.mapper.AppUserMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.Set;

/**
 * API Key 鉴权过滤器（WebFlux WebFilter）。
 * 校验 Authorization: Bearer <api_key>，查 app_user 表 status=1。
 * 阻塞 DB 调用用 boundedElastic 包装，避免阻塞 Reactor 事件循环。
 */
@Component
@RequiredArgsConstructor
@Order(-100)
public class AuthFilter implements WebFilter {

    private final AppUserMapper appUserMapper;
    private final ObjectMapper objectMapper;

    private static final String BEARER = "Bearer ";
    public static final String USER_ID_ATTR = "userId";

    // Knife4j / springdoc / 管理后台 UI 白名单
    private static final Set<String> WHITELIST_PREFIX = Set.of(
            "/swagger-ui", "/v3/api-docs", "/doc.html", "/webjars/", "/favicon.ico",
            "/admin/ui", "/css/", "/js/"
    );

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String path = exchange.getRequest().getURI().getPath();
        for (String p : WHITELIST_PREFIX) {
            if (path.startsWith(p)) {
                return chain.filter(exchange);
            }
        }
        String auth = exchange.getRequest().getHeaders().getFirst("Authorization");
        if (auth == null || !auth.startsWith(BEARER)) {
            return writeError(exchange, HttpStatus.UNAUTHORIZED, "missing_api_key",
                    "Authorization Bearer token required");
        }
        String apiKey = auth.substring(BEARER.length()).trim();
        return Mono.fromCallable(() -> appUserMapper.selectOne(
                        new LambdaQueryWrapper<AppUser>().eq(AppUser::getApiKey, apiKey)))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(user -> {
                    if (user == null || user.getStatus() == null || user.getStatus() != 1) {
                        return writeError(exchange, HttpStatus.UNAUTHORIZED, "invalid_api_key",
                                "API key not found or disabled");
                    }
                    exchange.getAttributes().put(USER_ID_ATTR, user.getId());
                    return chain.filter(exchange);
                });
    }

    private Mono<Void> writeError(ServerWebExchange exchange, HttpStatus status, String code, String message) {
        ServerHttpResponse resp = exchange.getResponse();
        resp.setStatusCode(status);
        resp.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        try {
            byte[] bytes = objectMapper.writeValueAsBytes(new ErrorResponse(
                    new ErrorResponse.ErrorDetail(message, "invalid_request_error", code)));
            DataBuffer buf = resp.bufferFactory().wrap(bytes);
            return resp.writeWith(Mono.just(buf));
        } catch (Exception e) {
            return Mono.error(e);
        }
    }
}
