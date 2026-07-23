package com.banlan.prismgate.gateway.filter;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AdminBasicAuthFilterTest {
    private final AdminBasicAuthFilter filter = new AdminBasicAuthFilter();
    @Test void redirectsUnauthenticatedConsolePageToLogin() {
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/channels").build());
        filter.filter(exchange, mock(WebFilterChain.class)).block();
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.FOUND);
        assertThat(exchange.getResponse().getHeaders().getLocation()).hasPath("/login");
    }
    @Test void rejectsUnauthenticatedConsoleApi() {
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/api/logs").build());
        filter.filter(exchange, mock(WebFilterChain.class)).block();
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
    }
    @Test void passesAuthenticatedSession() {
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/channels").build());
        exchange.getSession().block().getAttributes().put(AdminBasicAuthFilter.SESSION_KEY, true);
        WebFilterChain chain = mock(WebFilterChain.class); when(chain.filter(exchange)).thenReturn(Mono.empty());
        filter.filter(exchange, chain).block(); verify(chain).filter(exchange);
    }
    @Test void skipsGatewayApi() {
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/v1/chat/completions").build());
        WebFilterChain chain = mock(WebFilterChain.class); when(chain.filter(exchange)).thenReturn(Mono.empty());
        filter.filter(exchange, chain).block(); verify(chain).filter(exchange);
    }
    @Test void passesAuthenticatedLogout() {
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.post("/logout").build());
        exchange.getSession().block().getAttributes().put(AdminBasicAuthFilter.SESSION_KEY, true);
        WebFilterChain chain = mock(WebFilterChain.class); when(chain.filter(exchange)).thenReturn(Mono.empty());
        filter.filter(exchange, chain).block(); verify(chain).filter(exchange);
    }

    @Test void managementAliases_requireAdminSessionInsteadOfApiKey() {
        for (MockServerHttpRequest.BaseBuilder<?> request : new MockServerHttpRequest.BaseBuilder[]{
                MockServerHttpRequest.post("/users"), MockServerHttpRequest.get("/landing")}) {
            MockServerWebExchange exchange = MockServerWebExchange.from(request.build());
            WebFilterChain chain = mock(WebFilterChain.class);
            when(chain.filter(exchange)).thenReturn(Mono.empty());
            filter.filter(exchange, chain).block();
            assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.FOUND);
            assertThat(exchange.getResponse().getHeaders().getLocation()).hasPath("/login");
        }
    }

    @Test void portal_isPublicWithoutAdminSession() {
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/portal").build());
        WebFilterChain chain = mock(WebFilterChain.class); when(chain.filter(exchange)).thenReturn(Mono.empty());
        filter.filter(exchange, chain).block(); verify(chain).filter(exchange);
        assertThat(exchange.getResponse().getStatusCode()).isNull();
    }

    @Test void portalApi_isPublicWithoutAdminSession() {
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.post("/portal/api/status").build());
        WebFilterChain chain = mock(WebFilterChain.class); when(chain.filter(exchange)).thenReturn(Mono.empty());
        filter.filter(exchange, chain).block(); verify(chain).filter(exchange);
    }
}