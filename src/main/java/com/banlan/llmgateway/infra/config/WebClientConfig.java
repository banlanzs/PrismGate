package com.banlan.llmgateway.infra.config;

import io.netty.channel.ChannelOption;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;
import reactor.netty.transport.ProxyProvider;

import java.net.URI;
import java.time.Duration;

/**
 * WebClient：调上游 API。
 * 若设了 HTTPS_PROXY/HTTP_PROXY 环境变量（如容器内走宿主 Clash 代理），自动配 HTTP 代理，
 * 绕过容器 DNS 被 Clash fake-ip 劫持（解析到 127.x 虚假 IP）的问题。
 *
 * <p>超时策略（P1-1）：
 * <ul>
 *   <li>{@code connectTimeout=10s}：TCP 握手兜底，快速失败让健康熔断能识别到坏渠道</li>
 *   <li>{@code responseTimeout=5min}：仅作最外层兜底，不打断正常流式（LLM 长 completion 可持续 2-3 分钟）；
 *       计划文档原写 60s 会误杀正常流式，此处按实际场景调整</li>
 * </ul>
 */
@Configuration
public class WebClientConfig {

    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration RESPONSE_TIMEOUT = Duration.ofMinutes(5);

    @Bean
    public WebClient webClient() {
        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) CONNECT_TIMEOUT.toMillis())
                .responseTimeout(RESPONSE_TIMEOUT);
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
