package com.banlan.llmgateway.gateway.exception;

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
}
