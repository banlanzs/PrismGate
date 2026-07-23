package com.banlan.prismgate.admin;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class AdminLogsDetailModalTest {

    @Test
    void requestDetail_usesWideModalAndSeparatesHeadersFromBodies() throws Exception {
        String html;
        try (var stream = getClass().getResourceAsStream("/templates/admin/logs.html")) {
            assertThat(stream).isNotNull();
            html = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }

        assertThat(html).contains("class=\"modal log-detail-modal\"");
        assertThat(html).containsPattern(
                "(?s)<div class=\"modal-overlay\" id=\"log-detail-overlay\">\\s*"
                        + "<section class=\"modal log-detail-modal\"");
        assertThat(html).contains("id=\"copyTraceBtn\" data-toggle=\"copy\"");
        assertThat(html).contains("id=\"downloadLogBtn\"");
        assertThat(html).contains("downloadSingleLog");
        assertThat(html).contains("buildSingleLogExportText");
        assertThat(html).contains("sep('1. 概要')");
        assertThat(html).contains("sep('5. 上游请求')");
        assertThat(html).contains("sep('6. 上游响应')");
        assertThat(html).contains("prism-gate-log-");
        assertThat(html).doesNotContain("id=\"log-drawer-panel\"");
        assertThat(html).contains("请求头", "请求体", "响应头", "响应体");
        assertThat(html).contains("fmtHeadersPretty(d.reqHeaders)", "fmtHeadersPretty(d.respHeaders)");
    }
}
