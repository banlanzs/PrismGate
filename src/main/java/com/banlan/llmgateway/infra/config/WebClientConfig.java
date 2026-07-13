package com.banlan.llmgateway.infra.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.reactive.ClientHttpConnector;
import org.springframework.web.reactive.function.client.WebClient;

/**
 * WebClient：调上游 API。
 *
 * <p>这里返回的是“委托型”客户端：其连接器把每一次连接转发给
 * {@link WebClientProvider#getConnector()} 当前生效的、含代理配置的连接器。
 * 这样「系统设置」里改代理后无需重启即可生效，
 * 且各注入点（ChatService / AdminService / ChannelTestService）类型仍是 WebClient，无需改动。
 *
 * <p>超时策略（P1-1）：
 * <ul>
 *   <li>{@code connectTimeout=10s}：TCP 握手兜底，快速失败让健康熔断能识别到坏渠道</li>
 *   <li>{@code responseTimeout=5min}：仅作最外层兜底，不打断正常流式（LLM 长 completion 可持续 2-3 分钟）</li>
 * </ul>
 */
@Configuration
public class WebClientConfig {

    @Bean
    public WebClient webClient(WebClientProvider provider) {
        ClientHttpConnector delegating = (method, uri, callback) ->
                provider.getConnector().connect(method, uri, callback);
        return WebClient.builder()
                .clientConnector(delegating)
                .codecs(configurer -> configurer.defaultCodecs()
                        .maxInMemorySize(WebFluxConfig.MAX_IN_MEMORY_SIZE))
                .build();
    }
}
