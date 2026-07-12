package com.banlan.llmgateway.admin;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class AdminTemplateStructureTest {

    @Test
    void projectNavigation_hasOnlyOneLogsSidebarLink() throws Exception {
        String html;
        try (var stream = getClass().getResourceAsStream("/templates/fragments/layout.html")) {
            assertThat(stream).isNotNull();
            html = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }

        char quote = '"';
        String logsLink = "th:href=" + quote + "@{/admin/ui/logs}" + quote;
        assertThat(countOccurrences(html, logsLink)).isEqualTo(1);
    }

    private int countOccurrences(String text, String value) {
        int count = 0;
        int index = 0;
        while ((index = text.indexOf(value, index)) >= 0) {
            count++;
            index += value.length();
        }
        return count;
    }
}
