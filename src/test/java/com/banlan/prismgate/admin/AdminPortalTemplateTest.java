package com.banlan.prismgate.admin;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class AdminPortalTemplateTest {

    @Test
    void portalPage_exposesKeyQueryAndSecurityCopy() throws Exception {
        String html = Files.readString(Path.of("src/main/resources/templates/admin/portal.html"), StandardCharsets.UTF_8);
        assertThat(html).contains("Key 状态查询");
        assertThat(html).contains("/portal/api/status");
        assertThat(html).contains("近 1 分钟 RPM");
        assertThat(html).contains("Key 余额");
        assertThat(html).contains("不会保存你的 Key");
        assertThat(html).contains("data-range=\"all\"");
        assertThat(html).contains("function compact");
    }

    @Test
    void loginPage_linksToPortal() throws Exception {
        String html = Files.readString(Path.of("src/main/resources/templates/admin/login.html"), StandardCharsets.UTF_8);
        assertThat(html).contains("href=\"/portal\"");
        assertThat(html).contains("查询 API Key 用量与余额");
    }
}
