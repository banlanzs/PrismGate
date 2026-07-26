package com.banlan.prismgate.gateway.exception;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.reactive.resource.NoResourceFoundException;

import static org.assertj.core.api.Assertions.assertThat;

class GlobalExceptionHandlerTest {

    @Test
    void handleNotFound_preserves404Status() {
        GlobalExceptionHandler handler = new GlobalExceptionHandler();

        var response = handler.handleNotFound(new NoResourceFoundException("/admin/ui/model-mapping"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(response.getBody().error().code()).isEqualTo("not_found");
    }

    @Test
    void handleGateway_stripsChannelTargetFromClientMessage() {
        GlobalExceptionHandler handler = new GlobalExceptionHandler();
        String leaked = "upstream returned 502 · http://20.46.169.45:8000/v1/images/generations "
                + "[channelId=79, name=grok2api 生图]: {\"error\":{\"message\":\"上游服务暂不可用\"}}";
        GatewayException ex = new GatewayException(502, "upstream_error", "upstream_error", leaked);

        var response = handler.handleGateway(ex);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
        String msg = response.getBody().error().message();
        assertThat(msg).doesNotContain("20.46.169.45");
        assertThat(msg).doesNotContain("channelId");
        assertThat(msg).doesNotContain("grok2api");
        assertThat(msg).doesNotContain("http://");
    }

    @Test
    void handleGateway_keepsSafePublicMessage() {
        GlobalExceptionHandler handler = new GlobalExceptionHandler();
        String safe = ClientSafeErrors.publicUpstream(502);
        GatewayException ex = new GatewayException(502, "upstream_error", "upstream_error", safe);

        var response = handler.handleGateway(ex);

        assertThat(response.getBody().error().message()).isEqualTo(safe);
    }
}
