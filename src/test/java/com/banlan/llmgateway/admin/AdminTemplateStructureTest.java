package com.banlan.llmgateway.admin;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class AdminTemplateStructureTest {

    @Test
    void projectNavigation_hasOnlyOneLogsSidebarLink() throws Exception {
        String html = readLayout();

        char quote = '"';
        String logsLink = "th:href=" + quote + "@{/admin/ui/logs}" + quote;
        assertThat(countOccurrences(html, logsLink)).isEqualTo(1);
    }

    @Test
    void sidebarBrandOwnsProjectNavigationLink() throws Exception {
        String html = readLayout();
        char quote = '"';
        String brandLink = "<a th:href=" + quote + "@{/admin/ui}" + quote
                + " class=" + quote + "sidebar-brand" + quote;

        assertThat(html).contains(brandLink);
        assertThat(html).contains("activePage == 'index'");
        assertThat(countOccurrences(html, ">项目导航<")).isZero();
    }

    @Test
    void createChannelModal_exposesModelConfigurationEntry() throws Exception {
        String html = readChannels();

        assertThat(html).contains("id=\"createModelSelection\"");
        assertThat(html).contains("id=\"createModelTableBody\"");
        assertThat(html).contains("onclick=\"addManualModelRow('create')\"");
        assertThat(html).contains("onclick=\"fetchModels('create')\"");
    }

    private String readLayout() throws Exception {
        try (var stream = getClass().getResourceAsStream("/templates/fragments/layout.html")) {
            assertThat(stream).isNotNull();
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private String readChannels() throws Exception {
        try (var stream = getClass().getResourceAsStream("/templates/admin/channels.html")) {
            assertThat(stream).isNotNull();
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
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
