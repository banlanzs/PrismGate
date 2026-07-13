package com.banlan.llmgateway.gateway.security;

import com.banlan.llmgateway.gateway.exception.GatewayException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class UrlSafetyValidatorTest {

    @Test
    void rejectsMetadataIp_169_254_169_254() {
        assertThatThrownBy(() -> UrlSafetyValidator.validate("http://169.254.169.254/latest/meta-data/"))
                .isInstanceOf(GatewayException.class)
                .hasMessageContaining("forbidden");
    }

    @Test
    void rejectsLoopback() {
        assertThatThrownBy(() -> UrlSafetyValidator.validate("http://127.0.0.1:8080/models"))
                .isInstanceOf(GatewayException.class);
    }

    @Test
    void rejectsPrivateIp() {
        assertThatThrownBy(() -> UrlSafetyValidator.validate("http://10.0.0.5:9000/v1/models"))
                .isInstanceOf(GatewayException.class);
    }

    @Test
    void rejectsNonHttpScheme() {
        assertThatThrownBy(() -> UrlSafetyValidator.validate("ftp://example.com/models"))
                .isInstanceOf(GatewayException.class);
    }

    @Test
    void acceptsPublicHost() {
        // 合法公共域名应放行（不抛异常）
        UrlSafetyValidator.validate("https://api.openai.com/v1/models");
        UrlSafetyValidator.validate("https://api.xiaomimimo.com/anthropic");
    }
}
