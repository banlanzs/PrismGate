package com.banlan.prismgate.gateway.exception;

import com.banlan.prismgate.infra.entity.Channel;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ClientSafeErrorsTest {

    @Test
    void publicUpstream_hasNoTargetDetails() {
        String msg = ClientSafeErrors.publicUpstream(502);
        assertThat(msg).doesNotContain("http", "channelId", "://");
        assertThat(msg).contains("502");
    }

    @Test
    void internalUpstream_keepsUrlAndChannelForOps() {
        Channel ch = new Channel();
        ch.setId(79L);
        ch.setName("grok2api 生图");
        String internal = ClientSafeErrors.internalUpstream(502,
                "{\"error\":{\"message\":\"上游服务暂不可用\"}}",
                "http://20.46.169.45:8000/v1/images/generations", ch);
        assertThat(internal).contains("http://20.46.169.45:8000");
        assertThat(internal).contains("channelId=79");
        assertThat(internal).contains("grok2api");
        assertThat(internal).contains("上游服务暂不可用");
    }

    @Test
    void sanitizeForClient_stripsUrlChannelAndUpstreamBody() {
        String leaked = "upstream returned 502 · http://20.46.169.45:8000/v1/images/generations "
                + "[channelId=79, name=grok2api 生图]: {\"error\":{\"message\":\"上游服务暂不可用\"}}";
        String safe = ClientSafeErrors.sanitizeForClient(leaked);
        assertThat(safe).doesNotContain("20.46.169.45");
        assertThat(safe).doesNotContain("channelId");
        assertThat(safe).doesNotContain("grok2api");
        assertThat(safe).doesNotContain("http://");
        assertThat(safe).contains("502");
    }

    @Test
    void sanitizeForClient_keepsBaseUrlValidationMessagesIntact() {
        // 这些文案字面含 baseUrl（TARGET_HINT 命中），但无动态内容，必须原样送达；
        // 否则管理员填错渠道地址只会看到「upstream request failed」，无从排查
        for (String msg : new String[]{
                ClientSafeErrors.BASE_URL_REQUIRED,
                ClientSafeErrors.BASE_URL_INVALID,
                ClientSafeErrors.BASE_URL_SCHEME,
                ClientSafeErrors.BASE_URL_HOST_MISSING,
                ClientSafeErrors.BASE_URL_UNRESOLVABLE,
                ClientSafeErrors.BASE_URL_FORBIDDEN}) {
            assertThat(ClientSafeErrors.sanitizeForClient(msg)).isEqualTo(msg);
        }
    }

    @Test
    void sanitizeForClient_stillConvergesBaseUrlMessagesCarryingRealTarget() {
        // 白名单只认精确字面量：一旦拼进真实地址就不再放行
        String leaked = ClientSafeErrors.BASE_URL_FORBIDDEN + ": http://169.254.169.254/latest";
        String safe = ClientSafeErrors.sanitizeForClient(leaked);
        assertThat(safe).doesNotContain("169.254.169.254");
        assertThat(safe).isNotEqualTo(leaked);
    }

    @Test
    void sanitizeForClient_preservesKnownSafeMessages() {
        assertThat(ClientSafeErrors.sanitizeForClient(ClientSafeErrors.publicUnreachable()))
                .isEqualTo(ClientSafeErrors.publicUnreachable());
        assertThat(ClientSafeErrors.sanitizeForClient("rate limit exceeded, retry later"))
                .isEqualTo("rate limit exceeded, retry later");
    }

    @Test
    void sanitizeForClient_stripsChannelIdInProse() {
        assertThat(ClientSafeErrors.sanitizeForClient("channel is not an image provider: 79"))
                .doesNotContain("79");
        assertThat(ClientSafeErrors.sanitizeForClient("No available model mapping for channel: 13"))
                .doesNotContain("13")
                .doesNotContain("channel:");
    }

    @Test
    void gatewayException_getMessageNeverContainsTarget() {
        String leaked = "upstream returned 502 · http://20.46.169.45:8000/v1/images/generations "
                + "[channelId=79, name=grok2api]";
        GatewayException ex = new GatewayException(502, "upstream_error", "upstream_error", leaked, leaked);
        assertThat(ex.getMessage()).doesNotContain("20.46", "channelId", "http://", "grok2api");
        assertThat(ex.getInternalDetail()).contains("20.46.169.45");
    }
}
