package com.banlan.llmgateway.admin;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class AdminLogsTokenStatsTest {

    @Test
    void logsPageShowsTokenAndCacheBreakdown() throws Exception {
        String html;
        try (var stream = getClass().getResourceAsStream("/templates/admin/logs.html")) {
            assertThat(stream).isNotNull();
            html = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }

        assertThat(html)
                .contains("<th data-log-column=\"tokens\">Token</th>")
                .contains("<th data-log-column=\"cacheRead\">读缓存</th>")
                .contains("<th data-log-column=\"cacheWrite\">写缓存</th>")
                .contains("cacheReadTokens")
                .contains("cacheWriteTokens")
                .contains("总计：")
                .contains("%命中")
                .contains("%写入");
    }
}
