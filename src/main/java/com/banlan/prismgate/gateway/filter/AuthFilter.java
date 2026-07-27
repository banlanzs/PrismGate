package com.banlan.prismgate.gateway.filter;

import com.banlan.prismgate.gateway.exception.ErrorResponse;
import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.gateway.resilience.TokenPolicyService;
import com.banlan.prismgate.infra.entity.AppUser;
import com.banlan.prismgate.infra.mapper.AppUserMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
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

import java.time.Duration;
import java.util.Arrays;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;

/**
 * API Key 鉴权过滤器（WebFlux WebFilter）。
 * 支持 Bearer、X-API-Key、x-goog-api-key 和 Gemini key 查询参数。
 * 阻塞 DB 调用用 boundedElastic 包装，避免阻塞 Reactor 事件循环。
 *
 * <p>Caffeine 缓存 30s TTL：命中直接放行，未命中查 DB 后回填。
 * DB 异常时若缓存有旧值可继续使用（避免 DB 抖动阻塞业务）。
 * Optional.empty 表示"确认不存在/被禁用"，也缓存 30s 防止暴力枚举打 DB。
 */
@Slf4j
@Component
@RequiredArgsConstructor
@Order(-100)
public class AuthFilter implements WebFilter {

    private final AppUserMapper appUserMapper;
    private final ObjectMapper objectMapper;
    private final SettingService settingService;
    private final TokenPolicyService tokenPolicyService;

    private static final String BEARER = "Bearer ";
    public static final String USER_ID_ATTR = "userId";
    public static final String USER_ATTR = "authenticatedUser";
    public static final String USER_CONTEXT_KEY = AuthFilter.class.getName() + ".user";

    // Knife4j / springdoc / 管理后台 UI 白名单
    private static final Set<String> WHITELIST_PREFIX = Set.of(
            "/swagger-ui", "/v3/api-docs", "/doc.html", "/webjars/", "/favicon.ico", "/favicon.png",
            "/admin/ui", "/css/", "/js/", "/login", "/setup", "/portal", "/actuator/health"
    );

    /** apiKey -> Optional<AppUser>；empty 表示确认无效（也缓存以防枚举打 DB）。 */
    private final Cache<String, Optional<AppUser>> userCache = Caffeine.newBuilder()
            .maximumSize(500)
            .expireAfterWrite(Duration.ofSeconds(30))
            .build();

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String path = exchange.getRequest().getURI().getPath();
        if (isConsolePath(path)) {
            return chain.filter(exchange);
        }
        for (String p : WHITELIST_PREFIX) {
            if (path.startsWith(p)) {
                return chain.filter(exchange);
            }
        }
        // 客户端 UA 白名单（仅外部 API 路径；管理后台和公开端点已在上方放行）。
        // 全局白名单开启时在鉴权前拦截，行为与历史一致（不泄漏 key 是否有效）。
        // 全局关闭时改用令牌级白名单——那必须先知道是哪个令牌，故推迟到 dispatch()。
        if (settingService.getBool("ua_allowlist_enabled", false)
                && !uaMatches(settingService.get("ua_allowlist", ""), userAgentOf(exchange))) {
            return writeError(exchange, HttpStatus.FORBIDDEN, "client_not_allowed",
                    "client user agent is not in the allowlist");
        }
        String apiKey = extractApiKey(exchange);
        if (apiKey == null) {
            return writeError(exchange, HttpStatus.UNAUTHORIZED, "missing_api_key",
                    "API key required");
        }
        Optional<AppUser> cached = userCache.getIfPresent(apiKey);
        if (cached != null) {
            return dispatch(exchange, chain, cached);
        }
        return Mono.fromCallable(() -> loadUser(apiKey))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(loaded -> {
                    // 只在 DB 查询成功时缓存（含"确认不存在"也缓存以防暴力枚举）
                    userCache.put(apiKey, loaded);
                    return dispatch(exchange, chain, loaded);
                })
                .onErrorResume(e -> {
                    // DB 抖动：不缓存结果（避免 Codex P1 缓存污染），返回 503 而非 401
                    // 合法用户不应因 DB 瞬断被当作无效 key
                    log.warn("auth db lookup failed (not caching): {}", e.toString());
                    return writeError(exchange, HttpStatus.SERVICE_UNAVAILABLE,
                            "service_unavailable", "authentication temporarily unavailable");
                });
    }

    /** 用户变更（禁用/删除/轮转 key）后主动失效缓存，避免 30s TTL 内仍可用。 */
    public void invalidateUserCache() {
        userCache.invalidateAll();
    }

    private Optional<AppUser> loadUser(String apiKey) {
        AppUser user = appUserMapper.selectOne(
                new LambdaQueryWrapper<AppUser>().eq(AppUser::getApiKey, apiKey));
        if (user == null || user.getStatus() == null || user.getStatus() != 1) {
            return Optional.empty();
        }
        return Optional.of(user);
    }

    private Mono<Void> dispatch(ServerWebExchange exchange, WebFilterChain chain,
                                Optional<AppUser> user) {
        if (user.isEmpty()) {
            return writeError(exchange, HttpStatus.UNAUTHORIZED, "invalid_api_key",
                    "API key not found or disabled");
        }
        AppUser authenticatedUser = user.get();
        // 预热令牌策略：随后的限流 / 并发判定在 Reactor 事件循环上同步取值，不能查库
        TokenPolicyService.TokenPolicy policy = tokenPolicyService.prime(authenticatedUser);
        // 令牌级 UA 白名单：仅在全局白名单关闭时生效（开启时已在 filter() 里判过）
        if (policy.uaAllowlistEnabled()
                && !settingService.getBool("ua_allowlist_enabled", false)
                && !uaMatches(policy.uaAllowlist(), userAgentOf(exchange))) {
            return writeError(exchange, HttpStatus.FORBIDDEN, "client_not_allowed",
                    "client user agent is not in the allowlist");
        }
        exchange.getAttributes().put(USER_ID_ATTR, authenticatedUser.getId());
        exchange.getAttributes().put(USER_ATTR, authenticatedUser);
        return chain.filter(exchange)
                .contextWrite(context -> context.put(USER_CONTEXT_KEY, authenticatedUser));
    }

    private static boolean isConsolePath(String path) {
        return "/".equals(path) || "/landing".equals(path) || path.startsWith("/dashboard") || path.startsWith("/channels")
                || path.startsWith("/playground") || path.startsWith("/tokens") || path.startsWith("/users")
                || path.startsWith("/usage") || path.startsWith("/logs")
                || path.startsWith("/prices") || path.startsWith("/settings") || "/logout".equals(path) || path.startsWith("/api/");
    }

    private static String userAgentOf(ServerWebExchange exchange) {
        return exchange.getRequest().getHeaders().getFirst("User-Agent");
    }

    /** 白名单已启用时的匹配：缺失 UA、空白名单或未匹配任一前缀均拒绝。 */
    private static boolean uaMatches(String list, String ua) {
        if (ua == null || ua.isBlank()) return false;
        if (list == null || list.isBlank()) return false;
        String lowerUa = ua.trim().toLowerCase(Locale.ROOT);
        return Arrays.stream(list.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(prefix -> prefix.toLowerCase(Locale.ROOT))
                .anyMatch(lowerUa::startsWith);
    }

    private String extractApiKey(ServerWebExchange exchange) {
        String auth = exchange.getRequest().getHeaders().getFirst("Authorization");
        if (auth != null && auth.startsWith(BEARER)) {
            String token = auth.substring(BEARER.length()).trim();
            if (!token.isEmpty()) {
                return token;
            }
        }
        String apiKey = exchange.getRequest().getHeaders().getFirst("X-API-Key");
        if (apiKey == null || apiKey.isBlank()) {
            apiKey = exchange.getRequest().getHeaders().getFirst("x-goog-api-key");
        }
        if (apiKey == null || apiKey.isBlank()) {
            apiKey = exchange.getRequest().getQueryParams().getFirst("key");
        }
        return apiKey == null || apiKey.isBlank() ? null : apiKey.trim();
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

