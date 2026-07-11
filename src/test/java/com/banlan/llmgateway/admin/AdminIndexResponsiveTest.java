package com.banlan.llmgateway.admin;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class AdminIndexResponsiveTest {

    @Test
    void projectNavigation_hasMobileSingleColumnLayout() throws Exception {
        String html;
        try (var stream = getClass().getResourceAsStream("/templates/admin/index.html")) {
            assertThat(stream).isNotNull();
            html = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }

        assertThat(html).contains("class=\"project-main");
        assertThat(html).contains("class=\"project-grid");
        assertThat(html).contains("grid-template-columns:minmax(0,1fr)");
    }
}
