package com.banlan.prismgate.gateway.filter;

import com.banlan.prismgate.gateway.resilience.SettingService;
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
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), mock(SettingService.class));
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
    void logout_skipsApiKeyAuthentication() {
        AppUserMapper mapper = mock(AppUserMapper.class);
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), mock(SettingService.class));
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
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), mock(SettingService.class));
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/favicon.png").build());
        WebFilterChain chain = mock(WebFilterChain.class);
        when(chain.filter(exchange)).thenReturn(Mono.empty());

        filter.filter(exchange, chain).block();

        verify(chain).filter(exchange);
    }

    @Test
    void managementAliases_skipApiKeyAuthentication() {
        AppUserMapper mapper = mock(AppUserMapper.class);
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), mock(SettingService.class));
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
        AuthFilter filter = new AuthFilter(mapper, new ObjectMapper(), mock(SettingService.class));
        WebFilterChain chain = mock(WebFilterChain.class);
        when(chain.filter(any())).thenReturn(Mono.empty());

        for (String path : new String[]{"/portal", "/portal/api/status"}) {
            MockServerWebExchange exchange = MockServerWebExchange.from(
                    MockServerHttpRequest.get(path).build());
            filter.filter(exchange, chain).block();
            verify(chain).filter(exchange);
        }
    }
}