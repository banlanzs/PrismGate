package com.banlan.llmgateway.admin;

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
        assertThat(html).doesNotContain("id=\"log-drawer-panel\"");
        assertThat(html).contains("请求头", "请求体", "响应头", "响应体");
        assertThat(html).contains("fmtHeaders(d.reqHeaders)", "fmtHeaders(d.respHeaders)");
    }
}
