package com.banlan.llmgateway.admin.service;

import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.entity.AppUser;
import com.banlan.llmgateway.infra.entity.ModelMapping;
import com.banlan.llmgateway.infra.entity.UsageLog;
import com.banlan.llmgateway.infra.mapper.AppUserMapper;
import com.banlan.llmgateway.infra.mapper.ChannelMapper;
import com.banlan.llmgateway.infra.mapper.DebugLogMapper;
import com.banlan.llmgateway.infra.mapper.ModelMappingMapper;
import com.banlan.llmgateway.infra.mapper.UsageLogMapper;
import com.banlan.llmgateway.gateway.resilience.SettingService;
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
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.mock;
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
                null);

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
                mock(DebugLogMapper.class), mock(SettingService.class), mock(WebClient.class), null);

        Channel result = service.listChannels().block().getFirst();

        assertThat(result.getModels()).isEqualTo("[\"LongCat-2.0\"]");
        assertThat(result.getApiKey()).startsWith("ak_2l").endsWith("2c3u").contains("******");
        assertThat(result.getApiKey()).doesNotContain("K7SX50X3MA9c53r84");
    }

    @Test
    void mappingsByChannel_preservesMultipleGatewayModelsForOneUpstreamModel() {
        ModelMappingMapper mappingMapper = mock(ModelMappingMapper.class);
        ModelMapping first = new ModelMapping();
        first.setChannelId(12L);
        first.setGatewayModel("mimo-v2.5");
        first.setUpstreamModel("mimo-v2.5");
        ModelMapping second = new ModelMapping();
        second.setChannelId(12L);
        second.setGatewayModel("gpt-4o");
        second.setUpstreamModel("mimo-v2.5");
        when(mappingMapper.selectList(null)).thenReturn(List.of(first, second));

        AdminService service = new AdminService(
                mock(ChannelMapper.class), mappingMapper, mock(AppUserMapper.class),
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class), null);

        Map<Long, List<ModelMapping>> result = service.mappingsByChannel().block();

        assertThat(result).containsOnlyKeys(12L);
        assertThat(result.get(12L)).extracting(ModelMapping::getGatewayModel)
                .containsExactly("mimo-v2.5", "gpt-4o");
        assertThat(result.get(12L)).extracting(ModelMapping::getUpstreamModel)
                .containsOnly("mimo-v2.5");
    }

    @Test
    void updateChannel_doesNotOverwriteSavedKeyOrModelsWithBlankFields() {
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        AdminService service = new AdminService(
                channelMapper, mock(ModelMappingMapper.class), mock(AppUserMapper.class),
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class), null);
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
    void fetchUpstreamModels_usesSavedKeyWhenEditingWithBlankKey() {
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        Channel saved = new Channel();
        saved.setApiKey("saved-key");
        when(channelMapper.selectById(12L)).thenReturn(saved);
        AtomicReference<String> usedKey = new AtomicReference<>();
        AdminService service = new AdminService(
                channelMapper, mock(ModelMappingMapper.class), mock(AppUserMapper.class),
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                mock(SettingService.class), mock(WebClient.class), null) {
            @Override
            public reactor.core.publisher.Mono<List<String>> fetchUpstreamModels(
                    String baseUrl, String apiKey, String protocol) {
                usedKey.set(apiKey);
                return reactor.core.publisher.Mono.just(List.of("LongCat-2.0"));
            }
        };

        List<String> result = service.fetchUpstreamModels(
                12L, "https://api.longcat.chat/anthropic", "", "ANTHROPIC").block();

        assertThat(result).containsExactly("LongCat-2.0");
        assertThat(usedKey.get()).isEqualTo("saved-key");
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
                mock(SettingService.class), mock(WebClient.class), null);
    }
}
