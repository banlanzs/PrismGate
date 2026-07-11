package com.banlan.llmgateway.infra.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.http.codec.ServerCodecConfigurer;
import org.springframework.web.reactive.config.WebFluxConfigurer;

/** WebFlux request decoding limit for Claude Code conversation and tool payloads. */
@Configuration
public class WebFluxConfig implements WebFluxConfigurer {

    public static final int MAX_IN_MEMORY_SIZE = 16 * 1024 * 1024;

    @Override
    public void configureHttpMessageCodecs(ServerCodecConfigurer configurer) {
        configurer.defaultCodecs().maxInMemorySize(MAX_IN_MEMORY_SIZE);
    }
}
