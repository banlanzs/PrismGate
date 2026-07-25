package com.banlan.prismgate.admin.service;

import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.entity.AppUser;
import com.banlan.prismgate.infra.entity.ModelMapping;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.mapper.AppUserMapper;
import com.banlan.prismgate.infra.mapper.ChannelKeyMapper;
import com.banlan.prismgate.infra.mapper.ChannelMapper;
import com.banlan.prismgate.core.router.ChannelKeyService;
import com.banlan.prismgate.infra.mapper.DebugLogMapper;
import com.banlan.prismgate.infra.mapper.ModelMappingMapper;
import com.banlan.prismgate.infra.mapper.UsageLogMapper;
import com.banlan.prismgate.gateway.resilience.SettingService;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.web.reactive.function.client.WebClient;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.when;

class AdminServiceTest {

    @Test
    void listUsage_convertsUtcTimeToUtc8() {
        UsageLogMapper usageLogMapper = mock(UsageLogMapper.class);
        UsageLog usageLog = new UsageLog();
        usageLog.setCreatedAt(LocalDateTime.of(2026, 7, 11, 0, 30));
        when(usageLogMapper.selectList(any())).thenReturn(List.of(usageLog));

        AdminService service = new AdminService(
                mock(ChannelMapper.class),
                mock(ModelMappingMapper.class),
                mock(AppUserMapper.class),
                usageLogMapper,
                mock(DebugLogMapper.class),
                mock(SettingService.class),
                mock(WebClient.class),
                null,
                mock(ChannelKeyMapper.class),
                mock(ChannelKeyService.class));

        List<UsageLog> result = service.listUsage(null, null, 100).block();

        assertThat(result).singleElement()
                .extracting(UsageLog::getCreatedAt)
                .isEqualTo(LocalDateTime.of(2026, 7, 11, 8, 30));
    }

    @Test
    void listChannels_backfillsModelsFromMappingsAndMasksApiKey() {
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        ModelMappingMapper mappingMapper = mock(ModelMappingMapper.class);
        Channel channel = new Channel();
        channel.setId(12L);
        channel.setApiKey("ak_2lu98F86K7SX50X3MA9c53r842c3u");
        ModelMapping mapping = new ModelMapping();
        mapping.setChannelId(12L);
        mapping.setUpstreamModel("LongCat-2.0");
        when(channelMapper.selectList(null)).thenReturn(List.of(channel));
        when(mappingMapper.selectList(null)).thenReturn(List.of(mapping));

        AdminService service = new AdminService(
                channelMapper, mappingMapper, mock(AppUserMapper.class), mock(UsageLogMapper.class),
                mock(DebugLogMapper.class), mock(SettingService.class), mock(WebClient.class),null,mock(ChannelKeyMapper.class),mock(ChannelKeyService.class));

        Channel result = service.listChannels().block().getFirst();

        assertThat(result.getModels()).isEqualTo("[\"LongCat-2.0\"]");
        assertThat(result.getApiKey()).startsWith("ak_2l").endsWith("2c3u").contains("******");
        assertThat(result.getApiKey()).doesNotContain("K7SX50X3MA9c53r84");
    }

    @Test
    void copyChannel_inheritsSavedSecretWhenReplacementIsBlank() {
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        Channel source = new Channel();
        source.setApiKey("sk-source-secret");
        when(channelMapper.selectById(12L)).thenReturn(source);
        AdminService service = new AdminService(
                channelMapper, mock(ModelMappingMapper.class), mock(AppUserMapper.class),
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class),null,mock(ChannelKeyMapper.class),mock(ChannelKeyService.class));
        Channel copy = new Channel();
        copy.setApiKey("");
        copy.setBaseUrl("https://api.example.com/v1/");

        service.copyChannel(12L, copy).block();

        ArgumentCaptor<Channel> captor = ArgumentCaptor.forClass(Channel.class);
        verify(channelMapper).insert(captor.capture());
        assertThat(captor.getValue().getApiKey()).isEqualTo("sk-source-secret");
        // normalizeBaseUrl 统一去掉末尾版本前缀（/v1、/v1beta），因为 egressPath 会自带
        assertThat(captor.getValue().getBaseUrl()).isEqualTo("https://api.example.com");
    }

    @Test
    void clearUsageLogs_deletesAllRequestLogsAndResetsCycle() {
        UsageLogMapper usageLogMapper = mock(UsageLogMapper.class);
        SettingService settingService = mock(SettingService.class);
        when(usageLogMapper.delete(null)).thenReturn(4);
        AdminService service = new AdminService(
                mock(ChannelMapper.class), mock(ModelMappingMapper.class), mock(AppUserMapper.class),
                usageLogMapper, mock(DebugLogMapper.class),
                settingService, mock(WebClient.class),null,mock(ChannelKeyMapper.class),mock(ChannelKeyService.class));

        Integer deleted = service.clearUsageLogs().block();

        assertThat(deleted).isEqualTo(4);
        verify(usageLogMapper).delete(null);
        verify(settingService).set(eq("request_log_last_cleared_at"), anyString());
    }

    @Test
    void exportData_masksSecretsAndFiltersAdminSettings() {
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        AppUserMapper userMapper = mock(AppUserMapper.class);
        SettingService settingService = mock(SettingService.class);
        Channel channel = new Channel();
        channel.setApiKey("sk-channel-secret-value");
        AppUser user = new AppUser();
        user.setApiKey("sk-user-secret-value");
        when(channelMapper.selectList(null)).thenReturn(List.of(channel));
        when(userMapper.selectList(null)).thenReturn(List.of(user));
        when(settingService.getAll()).thenReturn(new java.util.HashMap<>(Map.of(
                "proxy_mode", "system",
                "admin_ui_username", "admin",
                "admin_ui_password_hash", "hash")));
        AdminService service = new AdminService(
                channelMapper, mock(ModelMappingMapper.class), userMapper,
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                settingService, mock(WebClient.class),null,mock(ChannelKeyMapper.class),mock(ChannelKeyService.class));

        Map<String, Object> result = service.exportData(java.util.Set.of("channels", "settings", "tokens"), true).block();

        Map<String, Object> channels = (Map<String, Object>) result.get("channels");
        Channel exportedChannel = ((List<Channel>) channels.get("items")).getFirst();
        AppUser exportedUser = ((List<AppUser>) result.get("tokens")).getFirst();
        Map<String, String> settings = (Map<String, String>) result.get("settings");
        assertThat(exportedChannel.getApiKey()).contains("******").doesNotContain("secret-value");
        assertThat(exportedUser.getApiKey()).contains("******").doesNotContain("secret-value");
        assertThat(settings).containsEntry("proxy_mode", "system");
        assertThat(settings).doesNotContainKeys("admin_ui_username", "admin_ui_password_hash");
    }

    @Test
    void exportData_canKeepSecretsForRestorableBackup() {
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        AppUserMapper userMapper = mock(AppUserMapper.class);
        Channel channel = new Channel();
        channel.setApiKey("sk-channel-secret-value");
        AppUser user = new AppUser();
        user.setApiKey("sk-user-secret-value");
        when(channelMapper.selectList(null)).thenReturn(List.of(channel));
        when(userMapper.selectList(null)).thenReturn(List.of(user));

        AdminService service = new AdminService(
                channelMapper, mock(ModelMappingMapper.class), userMapper,
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class),null,mock(ChannelKeyMapper.class),mock(ChannelKeyService.class));

        Map<String, Object> result = service.exportData(java.util.Set.of("channels", "tokens"), false).block();

        Map<String, Object> channels = (Map<String, Object>) result.get("channels");
        Channel exportedChannel = ((List<Channel>) channels.get("items")).getFirst();
        AppUser exportedUser = ((List<AppUser>) result.get("tokens")).getFirst();
        assertThat(result).containsEntry("secretsMasked", false);
        assertThat(exportedChannel.getApiKey()).isEqualTo("sk-channel-secret-value");
        assertThat(exportedUser.getApiKey()).isEqualTo("sk-user-secret-value");
    }

    @Test
    void importData_keepsExistingSecretsWhenBackupIsMasked() {
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        AppUserMapper userMapper = mock(AppUserMapper.class);
        Channel existingChannel = new Channel();
        existingChannel.setId(12L);
        existingChannel.setApiKey("sk-existing-channel");
        AppUser existingUser = new AppUser();
        existingUser.setId(7L);
        existingUser.setApiKey("sk-existing-user");
        when(channelMapper.selectById(12L)).thenReturn(existingChannel);
        when(userMapper.selectById(7L)).thenReturn(existingUser);

        AdminService service = new AdminService(
                channelMapper, mock(ModelMappingMapper.class), userMapper,
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class),null,mock(ChannelKeyMapper.class),mock(ChannelKeyService.class));
        Channel backupChannel = new Channel();
        backupChannel.setId(12L);
        backupChannel.setName("restored-channel");
        backupChannel.setApiKey("sk-ab******wxyz");
        AppUser backupUser = new AppUser();
        backupUser.setId(7L);
        backupUser.setUsername("restored-user");
        backupUser.setApiKey("sk-us******wxyz");
        Map<String, Object> backup = Map.of(
                "channels", Map.of("items", List.of(backupChannel)),
                "tokens", List.of(backupUser));

        Map<String, Object> result = service.importData(backup).block();

        ArgumentCaptor<Channel> channelCaptor = ArgumentCaptor.forClass(Channel.class);
        ArgumentCaptor<AppUser> userCaptor = ArgumentCaptor.forClass(AppUser.class);
        verify(channelMapper).updateById(channelCaptor.capture());
        verify(userMapper).updateById(userCaptor.capture());
        assertThat(result).containsEntry("success", true);
        assertThat(channelCaptor.getValue().getApiKey()).isEqualTo("sk-existing-channel");
        assertThat(userCaptor.getValue().getApiKey()).isEqualTo("sk-existing-user");
    }

    @Test
    void importData_regeneratesApiKeyWhenCreatingMaskedToken() {
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        AppUserMapper userMapper = mock(AppUserMapper.class);
        when(userMapper.selectById(99L)).thenReturn(null);

        AdminService service = new AdminService(
                channelMapper, mock(ModelMappingMapper.class), userMapper,
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class), null,
                mock(ChannelKeyMapper.class), mock(ChannelKeyService.class));

        AppUser backupUser = new AppUser();
        backupUser.setId(99L);
        backupUser.setUsername("fresh-user");
        backupUser.setApiKey("sk-ab******wxyz"); // 脱敏备份，本地无对应用户
        Map<String, Object> backup = Map.of("tokens", List.of(backupUser));

        Map<String, Object> result = service.importData(backup).block();

        ArgumentCaptor<AppUser> userCaptor = ArgumentCaptor.forClass(AppUser.class);
        verify(userMapper).insert(userCaptor.capture());
        assertThat(result).containsEntry("success", true);
        assertThat(result).containsEntry("tokens", 1);
        assertThat(result).containsEntry("tokensKeyRegenerated", 1);
        assertThat(userCaptor.getValue().getApiKey()).startsWith("sk-");
        assertThat(userCaptor.getValue().getApiKey()).doesNotContain("******");
        assertThat(userCaptor.getValue().getApiKey()).isNotBlank();
    }

    @Test
    void mappingsByChannel_preservesMultipleGatewayModelsForOneUpstreamModel() {
        ModelMappingMapper mappingMapper = mock(ModelMappingMapper.class);
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        ModelMapping first = new ModelMapping();
        first.setChannelId(12L);
        first.setGatewayModel("mimo-v2.5");
        first.setUpstreamModel("mimo-v2.5");
        ModelMapping second = new ModelMapping();
        second.setChannelId(12L);
        second.setGatewayModel("gpt-4o");
        second.setUpstreamModel("mimo-v2.5");
        when(mappingMapper.selectList(null)).thenReturn(List.of(first, second));
        Channel ch = new Channel();
        ch.setId(12L);
        when(channelMapper.selectList(null)).thenReturn(List.of(ch));

        AdminService service = new AdminService(
                channelMapper, mappingMapper, mock(AppUserMapper.class),
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class),null,mock(ChannelKeyMapper.class),mock(ChannelKeyService.class));

        Map<Long, List<ModelMapping>> result = service.mappingsByChannel().block();

        assertThat(result).containsOnlyKeys(12L);
        assertThat(result.get(12L)).extracting(ModelMapping::getGatewayModel)
                .containsExactly("mimo-v2.5", "gpt-4o");
        assertThat(result.get(12L)).extracting(ModelMapping::getUpstreamModel)
                .containsOnly("mimo-v2.5");
    }

    @Test
    void mappingsByChannel_excludesOrphanMappingsOfDeletedChannels() {
        ModelMappingMapper mappingMapper = mock(ModelMappingMapper.class);
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        ModelMapping live = new ModelMapping();
        live.setChannelId(1L);
        live.setGatewayModel("alive-model");
        live.setUpstreamModel("u1");
        ModelMapping orphan = new ModelMapping();
        orphan.setChannelId(99L);
        orphan.setGatewayModel("deleted-channel-model");
        orphan.setUpstreamModel("u99");
        when(mappingMapper.selectList(null)).thenReturn(List.of(live, orphan));
        Channel ch = new Channel();
        ch.setId(1L);
        when(channelMapper.selectList(null)).thenReturn(List.of(ch));

        AdminService service = new AdminService(
                channelMapper, mappingMapper, mock(AppUserMapper.class),
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class), null,
                mock(ChannelKeyMapper.class), mock(ChannelKeyService.class));

        Map<Long, List<ModelMapping>> result = service.mappingsByChannel().block();
        List<String> active = service.listActiveGatewayModels().block();

        assertThat(result).containsOnlyKeys(1L);
        assertThat(active).containsExactly("alive-model");
        assertThat(active).doesNotContain("deleted-channel-model");
    }

    @Test
    void deleteChannel_alsoRemovesModelMappings() {
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        ModelMappingMapper mappingMapper = mock(ModelMappingMapper.class);
        AdminService service = new AdminService(
                channelMapper, mappingMapper, mock(AppUserMapper.class),
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class), null,
                mock(ChannelKeyMapper.class), mock(ChannelKeyService.class));

        service.deleteChannel(42L).block();

        verify(mappingMapper).delete(any());
        verify(channelMapper).deleteById(42L);
    }

    @Test
    void updateChannel_doesNotOverwriteSavedKeyOrModelsWithBlankFields() {
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        AdminService service = new AdminService(
                channelMapper, mock(ModelMappingMapper.class), mock(AppUserMapper.class),
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class),null,mock(ChannelKeyMapper.class),mock(ChannelKeyService.class));
        Channel update = new Channel();
        update.setApiKey("");
        update.setModels("");

        service.updateChannel(12L, update).block();

        ArgumentCaptor<Channel> captor = ArgumentCaptor.forClass(Channel.class);
        verify(channelMapper).updateById(captor.capture());
        assertThat(captor.getValue().getApiKey()).isNull();
        assertThat(captor.getValue().getModels()).isNull();
    }

    @Test
    void fetchUpstreamModels_prefersKeyPoolOverStaleChannelApiKey() {
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        Channel saved = new Channel();
        saved.setApiKey("stale-fallback-key");
        when(channelMapper.selectById(12L)).thenReturn(saved);
        ChannelKeyService keyService = mock(ChannelKeyService.class);
        com.banlan.prismgate.infra.entity.ChannelKey poolKey =
                new com.banlan.prismgate.infra.entity.ChannelKey();
        poolKey.setKeyValue("fresh-pool-key");
        when(keyService.listEnabled(12L)).thenReturn(List.of(poolKey));
        AtomicReference<String> usedKey = new AtomicReference<>();
        AdminService service = new AdminService(
                channelMapper, mock(ModelMappingMapper.class), mock(AppUserMapper.class),
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class), null,
                mock(ChannelKeyMapper.class), keyService) {
            @Override
            public reactor.core.publisher.Mono<List<String>> fetchUpstreamModels(
                    String baseUrl, String apiKey, String protocol, String modelsPath) {
                usedKey.set(apiKey);
                return reactor.core.publisher.Mono.just(List.of("LongCat-2.0"));
            }
        };

        List<String> result = service.fetchUpstreamModels(
                12L, "https://api.longcat.chat/anthropic", "", "ANTHROPIC").block();

        assertThat(result).containsExactly("LongCat-2.0");
        assertThat(usedKey.get()).isEqualTo("fresh-pool-key");
    }

    @Test
    void fetchUpstreamModels_fallsBackToChannelApiKeyWhenPoolEmpty() {
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        Channel saved = new Channel();
        saved.setApiKey("saved-key");
        when(channelMapper.selectById(12L)).thenReturn(saved);
        ChannelKeyService keyService = mock(ChannelKeyService.class);
        when(keyService.listEnabled(12L)).thenReturn(List.of());
        when(keyService.listByChannel(12L)).thenReturn(List.of());
        AtomicReference<String> usedKey = new AtomicReference<>();
        AdminService service = new AdminService(
                channelMapper, mock(ModelMappingMapper.class), mock(AppUserMapper.class),
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class), null,
                mock(ChannelKeyMapper.class), keyService) {
            @Override
            public reactor.core.publisher.Mono<List<String>> fetchUpstreamModels(
                    String baseUrl, String apiKey, String protocol, String modelsPath) {
                usedKey.set(apiKey);
                return reactor.core.publisher.Mono.just(List.of("m1"));
            }
        };

        service.fetchUpstreamModels(12L, "https://api.example.com", "", "OPENAI_CHAT").block();
        assertThat(usedKey.get()).isEqualTo("saved-key");
    }

    @Test
    void updateSettings_clampsRequestLogClearIntervalToThirtyDays() {
        SettingService settingService = mock(SettingService.class);
        when(settingService.getAll()).thenReturn(new java.util.HashMap<>(Map.of(
                "request_log_clear_interval_days", "30")));
        AdminService service = new AdminService(
                mock(ChannelMapper.class), mock(ModelMappingMapper.class), mock(AppUserMapper.class),
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                settingService, mock(WebClient.class),null,mock(ChannelKeyMapper.class),mock(ChannelKeyService.class));

        Map<String, String> result = service.updateSettings(
                Map.of("request_log_clear_interval_days", "90")).block();

        verify(settingService).set("request_log_clear_interval_days", "30");
        assertThat(result).containsEntry("request_log_clear_interval_days", "30");
    }

    @Test
    void updateSettings_acceptsClientAllowlistAndIgnoresLegacyBlocklistKeys() {
        SettingService settingService = mock(SettingService.class);
        when(settingService.getAll()).thenReturn(new java.util.HashMap<>(Map.of(
                "ua_allowlist_enabled", "true",
                "ua_allowlist", "claude-code")));
        AdminService service = new AdminService(
                mock(ChannelMapper.class), mock(ModelMappingMapper.class), mock(AppUserMapper.class),
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                settingService, mock(WebClient.class), null,
                mock(ChannelKeyMapper.class), mock(ChannelKeyService.class));

        Map<String, String> result = service.updateSettings(Map.of(
                "ua_allowlist_enabled", "true",
                "ua_allowlist", "claude-code",
                "ua_blocklist", "curl")).block();

        verify(settingService).set("ua_allowlist_enabled", "true");
        verify(settingService).set("ua_allowlist", "claude-code");
        verify(settingService, never()).set("ua_blocklist", "curl");
        assertThat(result).containsEntry("ua_allowlist", "claude-code");
    }

    @Test
    void updateSettings_clampsDebugSnapshotControls() {
        SettingService settingService = mock(SettingService.class);
        when(settingService.getAll()).thenReturn(new java.util.HashMap<>(Map.of(
                "debug_log_body_limit_kb", "512",
                "debug_failure_sample_percent", "0",
                "debug_failure_body_limit_kb", "64")));
        AdminService service = new AdminService(
                mock(ChannelMapper.class), mock(ModelMappingMapper.class), mock(AppUserMapper.class),
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                settingService, mock(WebClient.class), null,
                mock(ChannelKeyMapper.class), mock(ChannelKeyService.class));

        Map<String, String> result = service.updateSettings(Map.of(
                "debug_log_body_limit_kb", "9999",
                "debug_failure_sample_percent", "-10",
                "debug_failure_body_limit_kb", "invalid")).block();

        verify(settingService).set("debug_log_body_limit_kb", "512");
        verify(settingService).set("debug_failure_sample_percent", "0");
        verify(settingService).set("debug_failure_body_limit_kb", "64");
        assertThat(result).containsEntry("debug_failure_sample_percent", "0");
    }

    @Test
    void updateChannelStatus_updatesOnlyStatus() {
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        AdminService service = serviceWith(channelMapper, mock(AppUserMapper.class));

        service.updateChannelStatus(12L, 0).block();

        ArgumentCaptor<Channel> captor = ArgumentCaptor.forClass(Channel.class);
        verify(channelMapper).updateById(captor.capture());
        assertThat(captor.getValue()).satisfies(channel -> {
            assertThat(channel.getId()).isEqualTo(12L);
            assertThat(channel.getStatus()).isZero();
            assertThat(channel.getName()).isNull();
            assertThat(channel.getApiKey()).isNull();
        });
    }

    @Test
    void createUser_acceptsZeroAsUnlimitedQuota() {
        AppUserMapper userMapper = mock(AppUserMapper.class);
        AdminService service = serviceWith(mock(ChannelMapper.class), userMapper);
        AppUser user = new AppUser();
        user.setQuotaToken(0L);

        service.createUser(user).block();

        ArgumentCaptor<AppUser> captor = ArgumentCaptor.forClass(AppUser.class);
        verify(userMapper).insert(captor.capture());
        assertThat(captor.getValue().getQuotaToken()).isZero();
    }

    @Test
    void createUser_rejectsQuotaAboveSupportedRange() {
        AdminService service = serviceWith(mock(ChannelMapper.class), mock(AppUserMapper.class));
        AppUser user = new AppUser();
        user.setQuotaToken(AdminService.MAX_QUOTA_TOKEN + 1);

        assertThatThrownBy(() -> service.createUser(user).block())
                .hasMessageContaining("quotaToken");
    }

    @Test
    void updateUser_doesNotOverwriteApiKeyWhenBlankAndRejectsNegativeQuota() {
        AppUserMapper userMapper = mock(AppUserMapper.class);
        AdminService service = serviceWith(mock(ChannelMapper.class), userMapper);
        AppUser user = new AppUser();
        user.setApiKey(" ");
        user.setQuotaToken(10L);

        service.updateUser(7L, user).block();

        ArgumentCaptor<AppUser> captor = ArgumentCaptor.forClass(AppUser.class);
        verify(userMapper).updateById(captor.capture());
        assertThat(captor.getValue().getApiKey()).isNull();

        AppUser invalid = new AppUser();
        invalid.setQuotaToken(-1L);
        assertThatThrownBy(() -> service.updateUser(7L, invalid).block())
                .hasMessageContaining("quotaToken");
    }

    private static AdminService serviceWith(ChannelMapper channelMapper, AppUserMapper appUserMapper) {
        return new AdminService(
                channelMapper, mock(ModelMappingMapper.class), appUserMapper,
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class),null,mock(ChannelKeyMapper.class),mock(ChannelKeyService.class));
    }
}
