package com.banlan.llmgateway.infra.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;
import reactor.netty.transport.ProxyProvider;

import java.net.URI;

/**
 * WebClient：调上游 API。
 * 若设了 HTTPS_PROXY/HTTP_PROXY 环境变量（如容器内走宿主 Clash 代理），自动配 HTTP 代理，
 * 绕过容器 DNS 被 Clash fake-ip 劫持（解析到 127.x 虚假 IP）的问题。
 */
@Configuration
public class WebClientConfig {

    @Bean
    public WebClient webClient() {
        HttpClient httpClient = HttpClient.create();
        String proxy = System.getenv("HTTPS_PROXY");
        if (proxy == null || proxy.isBlank()) {
            proxy = System.getenv("HTTP_PROXY");
        }
        if (proxy != null && !proxy.isBlank()) {
            try {
                URI u = URI.create(proxy);
                String host = u.getHost();
                int port = u.getPort() > 0 ? u.getPort() : 7890;
                if (host != null) {
                    httpClient = httpClient.proxy(spec -> spec
                            .type(ProxyProvider.Proxy.HTTP)
                            .host(host)
                            .port(port));
                }
            } catch (Exception ignored) {
            }
        }
        return WebClient.builder()
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .codecs(configurer -> configurer.defaultCodecs()
                        .maxInMemorySize(WebFluxConfig.MAX_IN_MEMORY_SIZE))
                .build();
    }
}
