package com.banlan.prismgate.admin;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class AdminTemplateStructureTest {

    @Test
    void projectNavigation_hasOnlyOneLogsSidebarLink() throws Exception {
        String html = readLayout();

        char quote = '"';
        String logsLink = "th:href=" + quote + "@{/logs}" + quote;
        assertThat(countOccurrences(html, logsLink)).isEqualTo(1);
    }

    @Test
    void sidebarBrand_returnsToDashboard() throws Exception {
        String html = readLayout();
        char quote = '"';
        String brandLink = "<a th:href=" + quote + "@{/dashboard}" + quote
                + " class=" + quote + "sidebar-brand" + quote;

        assertThat(html).contains(brandLink);
        assertThat(html).contains("activePage == 'dashboard'");
        assertThat(countOccurrences(html, ">项目导航<")).isZero();
    }

    @Test
    void sharedShell_exposesAccessibleNavigationAndOverlayRuntime() throws Exception {
        String layout = readLayout();
        String javascript = readTemplate("/static/js/app.js");
        String css = readTemplate("/static/css/app.css");

        assertThat(layout).contains("class=\"mobile-menu-btn\" data-toggle=\"sidebar\" aria-label=\"打开导航\" aria-expanded=\"false\"");
        assertThat(layout).contains("data-toggle=\"theme\" title=\"切换主题\" aria-label=\"切换主题\"");
        assertThat(javascript).contains("function trapOverlayFocus(event)");
        assertThat(javascript).contains("lastOverlayTrigger.focus()");
        assertThat(javascript).contains("setAttribute('aria-selected'");
        assertThat(javascript).contains("setMobileSidebarOpen(false)");
        assertThat(css).contains("@media (prefers-reduced-motion: reduce)");
        assertThat(css).contains(".sidebar-backdrop:not([hidden])");
    }

    @Test
    void projectLogo_isUsedByConsoleAndAuthenticationPages() throws Exception {
        String layout = readLayout();
        String login = readTemplate("/templates/admin/login.html");
        String setup = readTemplate("/templates/admin/setup.html");

        assertThat(layout).contains("th:href=\"@{/favicon.png}\"");
        assertThat(layout).contains("class=\"logo-icon\" th:src=\"@{/favicon.png}\"");
        assertThat(login).contains("rel=\"icon\" type=\"image/png\" href=\"/favicon.png\"");
        assertThat(login).contains("class=\"auth-brand-mark\" src=\"/favicon.png\"");
        assertThat(setup).contains("rel=\"icon\" type=\"image/png\" href=\"/favicon.png\"");
        assertThat(setup).contains("class=\"auth-brand-mark\" src=\"/favicon.png\"");
    }

    @Test
    void createChannelModal_exposesModelConfigurationEntry() throws Exception {
        String html = readChannels();

        assertThat(html).contains("id=\"createModelSelection\"");
        assertThat(html).contains("id=\"createModelTableBody\"");
        assertThat(html).contains("onclick=\"addManualModelRow('create')\"");
        assertThat(html).contains("onclick=\"fetchModels('create')\"");
    }

    @Test
    void createChannelApiKey_exposesEyeToggleAndResetsIt() throws Exception {
        String html = readChannels();

        assertThat(html).contains("class=\"secret-input-wrap\"");
        assertThat(html).contains("id=\"createApiKeyToggle\"");
        assertThat(html).contains("aria-controls=\"createApiKey\"");
        assertThat(html).contains("id=\"createApiKeyEye\"");
        assertThat(html).contains("id=\"createApiKeyEyeOff\"");
        assertThat(html).contains("onclick=\"toggleCreateApiKeyVisibility()\"");
        assertThat(html).contains("function toggleCreateApiKeyVisibility()");
        assertThat(html).contains("resetCreateApiKeyVisibility();");
        assertThat(html).doesNotContain("id=\"editApiKeyToggle\"");
    }

    @Test
    void channels_exposeCopyPagingSelectAllAndPasswordManagerGuards() throws Exception {
        String html = readChannels();

        assertThat(html).contains("copyChannel(");
        assertThat(html).contains("id=\"createSourceChannelId\"");
        assertThat(html).contains("id=\"channel-page-size\"");
        assertThat(html).contains("gw-channel-page-size");
        assertThat(html).contains("id=\"createModelSelectAll\"");
        assertThat(html).contains("for=\"createModelSelectAll\"");
        assertThat(html).contains("id=\"createModelSelectionCount\"");
        assertThat(html).contains("onchange=\"toggleAllModels('create', this.checked)\"");
        assertThat(html).contains("setModelRows('create', mappings);");
        assertThat(html).contains("id=\"editModelSelectAll\"");
        assertThat(html).contains("for=\"editModelSelectAll\"");
        assertThat(html).contains("id=\"editModelSelectionCount\"");
        assertThat(html).contains("function toggleAllModels(");
        assertThat(html).contains("autocomplete=\"one-time-code\"");
        assertThat(html).contains("data-lpignore=\"true\"");
        assertThat(html).contains("data-1p-ignore");
        assertThat(html).contains("data-bwignore=\"true\"");
    }

    @Test
    void channelStatus_isManagedFromListInsteadOfEditForm() throws Exception {
        String html = readChannels();

        assertThat(html).contains("/status");
        assertThat(html).contains("启用").contains("禁用");
        assertThat(html).doesNotContain("id=\"editStatus\"");
    }

    @Test
    void users_exposeQuotaRangeUnlimitedModeAndEditAction() throws Exception {
        String html = readTemplate("/templates/admin/users.html");

        assertThat(html).contains("max=\"1000000000000\"");
        // 配额二选一：Token / 次数 / 不限 单选，取代原先两个独立的「无限」勾选框
        assertThat(html).contains("name=\"createQuotaMode\"");
        assertThat(html).contains("id=\"createQuotaTokenField\"");
        assertThat(html).contains("id=\"createQuotaRequestsField\"");
        assertThat(html).contains("id=\"edit-user-modal\"");
        assertThat(html).contains("id=\"createChannelScope\"");
        assertThat(html).contains("id=\"createModelScope\"");
        assertThat(html).contains("form.action = '/users/' + button.dataset.id");
        assertThat(html).doesNotContain("form.action = '/tokens/'");
        assertThat(html).contains("编辑");
    }

    @Test
    void users_exposePerTokenLimitAndClientControls() throws Exception {
        String html = readTemplate("/templates/admin/users.html");

        // 开关状态靠同名 hidden 提交：checkbox 未勾选时浏览器不发送该字段，
        // 少了 hidden 就会让「取消勾选后保存」静默保持原值
        for (String field : new String[]{
                "rateUserEnabled", "rateIpEnabled", "concurrencyEnabled", "uaAllowlistEnabled"}) {
            assertThat(html).contains("<input type=\"hidden\" name=\"" + field + "\" id=\"create");
            assertThat(html).contains("<input type=\"hidden\" name=\"" + field + "\" id=\"edit");
        }
        for (String field : new String[]{
                "rateUserMax", "rateUserWindow", "rateIpMax", "rateIpWindow",
                "concurrencyMax", "uaAllowlist"}) {
            assertThat(html).contains("name=\"" + field + "\"");
        }
        // 编辑弹窗回填依赖行内 data-*
        assertThat(html).contains("th:data-rate-user-enabled=\"${u.rateUserEnabled}\"");
        assertThat(html).contains("th:data-ua-allowlist=\"${u.uaAllowlist}\"");
        assertThat(html).contains("data-limit=\"createRateUser\"");
        assertThat(html).contains("data-limit=\"editUaAllowlist\"");
    }

    @Test
    void users_labelCostColumnAsConsumed() throws Exception {
        String html = readTemplate("/templates/admin/users.html");

        assertThat(html).contains("<th>已消费</th>");
    }

    @Test
    void logs_exposePersistentColumnSettings() throws Exception {
        String html = readTemplate("/templates/admin/logs.html");

        assertThat(html).contains("id=\"log-column-modal\"");
        assertThat(html).contains("data-log-column=\"channel\"");
        assertThat(html).contains("localStorage.setItem('gw-log-columns'");
        assertThat(html).contains("localStorage.getItem('gw-log-columns'");
    }

    @Test
    void settings_exposesDataExportOptions() throws Exception {
        String html = readTemplate("/templates/admin/settings.html");

        assertThat(html).contains("数据导出");
        assertThat(html).contains("id=\"exportChannels\"");
        assertThat(html).contains("id=\"exportLogs\"");
        assertThat(html).contains("id=\"exportSettings\"");
        assertThat(html).contains("id=\"exportTokens\"");
        assertThat(html).contains("id=\"exportMaskSecrets\"");
        assertThat(html).contains("id=\"importFile\"");
        assertThat(html).contains("/api/export?");
        assertThat(html).contains("/api/import");
    }

    @Test
    void settings_exposesRequestLogCleanupControls() throws Exception {
        String html = readTemplate("/templates/admin/settings.html");

        assertThat(html).contains("id=\"requestLogRetention\"");
        assertThat(html).contains("id=\"clearRequestLogs\"");
        assertThat(html).contains("request_log_clear_interval_days");
        assertThat(html).contains("max=\"30\"");
        assertThat(html).contains("/api/logs/clear");
    }

    @Test
    void settings_exposesClientUserAgentAllowlist() throws Exception {
        String html = readTemplate("/templates/admin/settings.html");

        assertThat(html).contains("启用全局客户端白名单");
        assertThat(html).contains("id=\"uaAllowlistEnabled\"");
        assertThat(html).contains("id=\"uaAllowlist\"");
        assertThat(html).contains("ua_allowlist_enabled");
        assertThat(html).contains("ua_allowlist");
        assertThat(html).doesNotContain("ua_blocklist");
        assertThat(html).doesNotContain("启用客户端黑名单");
    }

    @Test
    void settings_exposesBoundedFailureSnapshotControls() throws Exception {
        String html = readTemplate("/templates/admin/settings.html");

        assertThat(html).contains("id=\"debugBodyLimitKb\"");
        assertThat(html).contains("id=\"debugFailureSamplePercent\"");
        assertThat(html).contains("id=\"debugFailureBodyLimitKb\"");
        assertThat(html).contains("debug_log_body_limit_kb");
        assertThat(html).contains("debug_failure_sample_percent");
        assertThat(html).contains("debug_failure_body_limit_kb");
    }

    @Test
    void settings_exposesCircuitBreakerControls() throws Exception {
        String html = readTemplate("/templates/admin/settings.html");

        assertThat(html).contains("id=\"circuitBreakerEnabled\"");
        assertThat(html).contains("circuit_breaker_enabled");
        assertThat(html).contains("/api/circuit/reset-all");
        assertThat(html).contains("一键清除全部熔断");
    }

    @Test
    void channels_exposesCircuitBreakerToolbarAndReset() throws Exception {
        String html = readTemplate("/templates/admin/channels.html");

        assertThat(html).contains("id=\"circuitBreakerToggle\"");
        assertThat(html).contains("reset-circuit-btn");
        assertThat(html).contains("/api/channels/");
        assertThat(html).contains("/circuit/reset");
        assertThat(html).contains("/api/circuit/reset-all");
    }

    @Test
    void sidebarFooter_exposesLogoutMenu() throws Exception {
        String html = readLayout();

        assertThat(html).contains("class=\"sidebar-footer account-menu\"");
        assertThat(html).contains("data-toggle=\"account-menu\"");
        assertThat(html).contains("th:action=\"@{/logout}\"");
        assertThat(html).contains("退出登录");
    }

    @Test
    void sidebar_exposesPlaygroundEntry() throws Exception {
        String html = readLayout();

        assertThat(html).contains("@{/playground}");
        assertThat(html).contains("activePage == 'playground'");
        assertThat(html).contains("测试场");
    }

    @Test
    void playground_exposesModelSettingsAndConversationSurface() throws Exception {
        String html = readTemplate("/templates/admin/playground.html");

        assertThat(html).contains("id=\"playground-model-source\"");
        assertThat(html).contains("id=\"playground-channel\"");
        assertThat(html).contains("id=\"playground-model\"");
        assertThat(html).contains("id=\"playground-temperature\"");
        assertThat(html).contains("id=\"playground-max-tokens\"");
        assertThat(html).contains("id=\"playground-system-prompt\"");
        assertThat(html).contains("id=\"playground-messages\"");
        assertThat(html).contains("id=\"playground-form\"");
        assertThat(html).contains("data-chat-endpoint=\"/api/playground/chat\"");
    }

    @Test
    void dashboardKpis_exposeTimeRangeTabs() throws Exception {
        String html = readTemplate("/templates/admin/dashboard.html");

        assertThat(html).contains("class=\"kpi-section\"");
        assertThat(html).contains("class=\"kpi-grid dashboard-kpi-grid\"");
        assertThat(html).contains("@{/dashboard(range='today')}");
        assertThat(html).contains("@{/dashboard(range='this_week')}");
        assertThat(html).contains("@{/dashboard(range='this_month')}");
    }

    private String readLayout() throws Exception {
        try (var stream = getClass().getResourceAsStream("/templates/fragments/layout.html")) {
            assertThat(stream).isNotNull();
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private String readChannels() throws Exception {
        return readTemplate("/templates/admin/channels.html");
    }

    private String readTemplate(String path) throws Exception {
        try (var stream = getClass().getResourceAsStream(path)) {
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
