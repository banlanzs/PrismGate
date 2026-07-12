package com.banlan.llmgateway.admin;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class AdminIndexResponsiveTest {

    @Test
    void projectNavigation_hasMobileSingleColumnLayout() throws Exception {
        String html = readResource("/templates/admin/index.html");
        String css = readResource("/static/css/app.css");
        char quote = '"';

        assertThat(html).contains("class=" + quote + "launcher-hero");
        assertThat(html).contains("class=" + quote + "screen-grid");
        assertThat(css).contains("@media (max-width: 640px)");
        assertThat(css).contains(".screen-grid { grid-template-columns: minmax(0, 1fr); }");
    }

    private String readResource(String path) throws Exception {
        try (var stream = getClass().getResourceAsStream(path)) {
            assertThat(stream).isNotNull();
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
