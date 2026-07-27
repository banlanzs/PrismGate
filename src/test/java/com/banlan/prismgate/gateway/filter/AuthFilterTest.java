package com.banlan.prismgate.gateway.filter;

import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.gateway.resilience.TokenPolicyService;
import com.banlan.prismgate.infra.entity.AppUser;
import com.banlan.prismgate.infra.mapper.AppUserMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AuthFilterTest {

    @Test
    void xApiKey_authenticatesAnthropicCompatibleClient() {
        AppUserMapper mapper = mock(AppUserMapper.class);
        AppUser user = new AppUser();
        user.setId(7L);
        user.setStatus(1);
        when(mapper.selectOne(any())).thenReturn(user);
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), mock(SettingService.class), new TokenPolicyService());
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/v1/messages")
                        .header("X-API-Key", "test-key")
                        .build());
        WebFilterChain chain = mock(WebFilterChain.class);
        when(chain.filter(exchange)).thenReturn(Mono.empty());

        filter.filter(exchange, chain).block();

        verify(chain).filter(exchange);
        assertThat((Long) exchange.getAttribute(AuthFilter.USER_ID_ATTR)).isEqualTo(7L);
    }

    @Test
    void propagatesAuthenticatedUserThroughReactorContext() {
        AppUserMapper mapper = mock(AppUserMapper.class);
        AppUser user = new AppUser();
        user.setId(8L);
        user.setStatus(1);
        when(mapper.selectOne(any())).thenReturn(user);
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), mock(SettingService.class), new TokenPolicyService());
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/v1/chat/completions")
                        .header("X-API-Key", "context-key")
                        .build());
        WebFilterChain chain = mock(WebFilterChain.class);
        when(chain.filter(exchange)).thenReturn(Mono.deferContextual(context -> {
            assertThat((AppUser) context.get(AuthFilter.USER_CONTEXT_KEY)).isSameAs(user);
            return Mono.empty();
        }));

        filter.filter(exchange, chain).block();
    }

    @Test
    void logout_skipsApiKeyAuthentication() {
        AppUserMapper mapper = mock(AppUserMapper.class);
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), mock(SettingService.class), new TokenPolicyService());
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/logout").build());
        WebFilterChain chain = mock(WebFilterChain.class);
        when(chain.filter(exchange)).thenReturn(Mono.empty());

        filter.filter(exchange, chain).block();

        verify(chain).filter(exchange);
    }

    @Test
    void favicon_skipsApiKeyAuthentication() {
        AppUserMapper mapper = mock(AppUserMapper.class);
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), mock(SettingService.class), new TokenPolicyService());
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/favicon.png").build());
        WebFilterChain chain = mock(WebFilterChain.class);
        when(chain.filter(exchange)).thenReturn(Mono.empty());

        filter.filter(exchange, chain).block();

        verify(chain).filter(exchange);
    }

    @Test
    void actuatorHealthIsPublicButMetricsRemainProtected() {
        AppUserMapper mapper = mock(AppUserMapper.class);
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), mock(SettingService.class), new TokenPolicyService());

        MockServerWebExchange health = MockServerWebExchange.from(
                MockServerHttpRequest.get("/actuator/health").build());
        WebFilterChain healthChain = mock(WebFilterChain.class);
        when(healthChain.filter(health)).thenReturn(Mono.empty());
        filter.filter(health, healthChain).block();
        verify(healthChain).filter(health);

        MockServerWebExchange metrics = MockServerWebExchange.from(
                MockServerHttpRequest.get("/actuator/prometheus").build());
        filter.filter(metrics, mock(WebFilterChain.class)).block();
        assertThat(metrics.getResponse().getStatusCode())
                .isEqualTo(org.springframework.http.HttpStatus.UNAUTHORIZED);
    }

    @Test
    void managementAliases_skipApiKeyAuthentication() {
        AppUserMapper mapper = mock(AppUserMapper.class);
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), mock(SettingService.class), new TokenPolicyService());
        WebFilterChain chain = mock(WebFilterChain.class);
        when(chain.filter(any())).thenReturn(Mono.empty());

        for (MockServerHttpRequest.BaseBuilder<?> request : new MockServerHttpRequest.BaseBuilder[]{
                MockServerHttpRequest.post("/users"), MockServerHttpRequest.get("/landing")}) {
            MockServerWebExchange exchange = MockServerWebExchange.from(request.build());
            filter.filter(exchange, chain).block();
            verify(chain).filter(exchange);
        }
    }

    @Test
    void portal_skipsApiKeyAuthentication() {
        AppUserMapper mapper = mock(AppUserMapper.class);
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), mock(SettingService.class), new TokenPolicyService());
        WebFilterChain chain = mock(WebFilterChain.class);
        when(chain.filter(any())).thenReturn(Mono.empty());

        for (String path : new String[]{"/portal", "/portal/api/status"}) {
            MockServerWebExchange exchange = MockServerWebExchange.from(
                    MockServerHttpRequest.get(path).build());
            filter.filter(exchange, chain).block();
            verify(chain).filter(exchange);
        }
    }

    @Test
    void clientAllowlist_allowsOnlyMatchingUserAgent() {
        AppUserMapper mapper = mock(AppUserMapper.class);
        AppUser user = new AppUser();
        user.setId(9L);
        user.setStatus(1);
        when(mapper.selectOne(any())).thenReturn(user);
        SettingService settings = mock(SettingService.class);
        when(settings.getBool("ua_allowlist_enabled", false)).thenReturn(true);
        when(settings.get("ua_allowlist", "")).thenReturn("claude-code, codex-desktop");
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), settings, new TokenPolicyService());
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/v1/messages")
                        .header("X-API-Key", "allow-key")
                        .header("User-Agent", "Claude-Code/2.1")
                        .build());
        WebFilterChain chain = mock(WebFilterChain.class);
        when(chain.filter(exchange)).thenReturn(Mono.empty());

        filter.filter(exchange, chain).block();

        verify(chain).filter(exchange);
        assertThat(exchange.getResponse().getStatusCode()).isNull();
    }

    @Test
    void clientAllowlist_rejectsMissingOrUnmatchedUserAgent() {
        AppUserMapper mapper = mock(AppUserMapper.class);
        SettingService settings = mock(SettingService.class);
        when(settings.getBool("ua_allowlist_enabled", false)).thenReturn(true);
        when(settings.get("ua_allowlist", "")).thenReturn("claude-code");
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), settings, new TokenPolicyService());
        WebFilterChain chain = mock(WebFilterChain.class);

        for (MockServerHttpRequest request : new MockServerHttpRequest[]{
                MockServerHttpRequest.post("/v1/messages")
                        .header("X-API-Key", "blocked-key")
                        .header("User-Agent", "curl/8.0")
                        .build(),
                MockServerHttpRequest.post("/v1/messages")
                        .header("X-API-Key", "blocked-key")
                        .build()}) {
            MockServerWebExchange exchange = MockServerWebExchange.from(request);
            filter.filter(exchange, chain).block();
            assertThat(exchange.getResponse().getStatusCode())
                    .isEqualTo(org.springframework.http.HttpStatus.FORBIDDEN);
        }

        verify(chain, never()).filter(any());
    }

    @Test
    void globalAllowlistOff_appliesPerTokenAllowlist() {
        SettingService settings = mock(SettingService.class); // ua_allowlist_enabled 默认 false
        AppUserMapper mapper = mock(AppUserMapper.class);
        when(mapper.selectOne(any())).thenReturn(tokenWithAllowlist(11L, "codex"));
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), settings, new TokenPolicyService());

        MockServerWebExchange allowed = MockServerWebExchange.from(
                MockServerHttpRequest.post("/v1/messages")
                        .header("X-API-Key", "token-ua-key")
                        .header("User-Agent", "Codex/1.0")
                        .build());
        WebFilterChain chain = mock(WebFilterChain.class);
        when(chain.filter(allowed)).thenReturn(Mono.empty());
        filter.filter(allowed, chain).block();
        verify(chain).filter(allowed);

        MockServerWebExchange rejected = MockServerWebExchange.from(
                MockServerHttpRequest.post("/v1/messages")
                        .header("X-API-Key", "token-ua-key")
                        .header("User-Agent", "curl/8.0")
                        .build());
        filter.filter(rejected, mock(WebFilterChain.class)).block();
        assertThat(rejected.getResponse().getStatusCode())
                .isEqualTo(org.springframework.http.HttpStatus.FORBIDDEN);
    }

    @Test
    void globalAllowlistOff_tokenWithoutAllowlistAcceptsAnyUserAgent() {
        SettingService settings = mock(SettingService.class);
        AppUserMapper mapper = mock(AppUserMapper.class);
        AppUser user = new AppUser();
        user.setId(12L);
        user.setStatus(1);
        when(mapper.selectOne(any())).thenReturn(user);
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), settings, new TokenPolicyService());

        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/v1/messages")
                        .header("X-API-Key", "no-ua-policy")
                        .header("User-Agent", "curl/8.0")
                        .build());
        WebFilterChain chain = mock(WebFilterChain.class);
        when(chain.filter(exchange)).thenReturn(Mono.empty());

        filter.filter(exchange, chain).block();

        verify(chain).filter(exchange);
    }

    /** 全局开启时以全局白名单为准，令牌自身的白名单不参与判断。 */
    @Test
    void globalAllowlistOn_overridesPerTokenAllowlist() {
        SettingService settings = mock(SettingService.class);
        when(settings.getBool("ua_allowlist_enabled", false)).thenReturn(true);
        when(settings.get("ua_allowlist", "")).thenReturn("claude-code");
        AppUserMapper mapper = mock(AppUserMapper.class);
        when(mapper.selectOne(any())).thenReturn(tokenWithAllowlist(13L, "codex"));
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), settings, new TokenPolicyService());

        // 全局放行、令牌白名单不含它 —— 应放行
        MockServerWebExchange allowed = MockServerWebExchange.from(
                MockServerHttpRequest.post("/v1/messages")
                        .header("X-API-Key", "override-key")
                        .header("User-Agent", "claude-code/2.1")
                        .build());
        WebFilterChain chain = mock(WebFilterChain.class);
        when(chain.filter(allowed)).thenReturn(Mono.empty());
        filter.filter(allowed, chain).block();
        verify(chain).filter(allowed);

        // 令牌白名单含它、全局不含 —— 应拒绝
        MockServerWebExchange rejected = MockServerWebExchange.from(
                MockServerHttpRequest.post("/v1/messages")
                        .header("X-API-Key", "override-key")
                        .header("User-Agent", "codex/1.0")
                        .build());
        filter.filter(rejected, mock(WebFilterChain.class)).block();
        assertThat(rejected.getResponse().getStatusCode())
                .isEqualTo(org.springframework.http.HttpStatus.FORBIDDEN);
    }

    private static AppUser tokenWithAllowlist(Long id, String allowlist) {
        AppUser user = new AppUser();
        user.setId(id);
        user.setStatus(1);
        user.setUaAllowlistEnabled(1);
        user.setUaAllowlist(allowlist);
        return user;
    }

    @Test
    void clientAllowlist_rejectsNullSettingWithoutThrowing() {
        AppUserMapper mapper = mock(AppUserMapper.class);
        SettingService settings = mock(SettingService.class);
        when(settings.getBool("ua_allowlist_enabled", false)).thenReturn(true);
        when(settings.get("ua_allowlist", "")).thenReturn(null);
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), settings, new TokenPolicyService());
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/v1/messages")
                        .header("X-API-Key", "blocked-key")
                        .header("User-Agent", "codex/1.0")
                        .build());

        filter.filter(exchange, mock(WebFilterChain.class)).block();

        assertThat(exchange.getResponse().getStatusCode())
                .isEqualTo(org.springframework.http.HttpStatus.FORBIDDEN);
    }
}
