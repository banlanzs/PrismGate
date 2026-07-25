package com.banlan.prismgate.admin.controller;

import com.banlan.prismgate.admin.service.AdminService;
import com.banlan.prismgate.infra.entity.Channel;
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
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.ui.ExtendedModelMap;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class AdminUiControllerTest {

    private final TestAdminService adminService = new TestAdminService();
    private final AdminUiController controller = new AdminUiController(adminService, null);

    @Test
    void root_redirectsToDashboardAndLandingKeepsProjectNavigation() {
        ExtendedModelMap model = new ExtendedModelMap();

        assertThat(controller.index()).isEqualTo("redirect:/dashboard");
        assertThat(controller.landing(model).block()).isEqualTo("admin/index");
        assertThat(model.get("active")).isEqualTo("index");
    }

    @Test
    void logs_returnsDedicatedPage() {
        assertThat(controller.logs()).isEqualTo("admin/logs");
    }

    @Test
    void logsData_returnsRecentLogsWithChannelNames() {
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/logs").build());

        ResponseEntity<Map<String, Object>> entity = controller.logsData(
                100, 0, "today", null, null, null, null, null, exchange).block();

        assertThat(entity).isNotNull();
        assertThat(entity.getBody()).isNotNull();
        assertThat(entity.getBody().get("logs")).isNotNull();
        assertThat(entity.getBody().get("total")).isNotNull();
        assertThat(entity.getBody().get("channelNameMap")).isNotNull();
    }

    @Test
    void channels_exposesCompleteMappingsAndGatewayModelNames() {
        Channel channel = new Channel();
        channel.setId(12L);
        ModelMapping first = mapping(12L, "mimo-v2.5", "mimo-v2.5");
        ModelMapping second = mapping(12L, "gpt-4o", "mimo-v2.5");
        adminService.channels = List.of(channel);
        adminService.mappings = Map.of(12L, List.of(first, second));
        ExtendedModelMap model = new ExtendedModelMap();

        String view = controller.channels(model).block();

        assertThat(view).isEqualTo("admin/channels");
        assertThat(model.get("channelMappingsMap")).isEqualTo(adminService.mappings);
        assertThat((Map<Long, List<String>>) model.get("channelGatewayModelsMap"))
                .containsEntry(12L, List.of("mimo-v2.5", "gpt-4o"));
    }

    @Test
    void playground_exposesOnlySanitizedAvailableOptions() {
        Channel channel = new Channel();
        channel.setId(12L);
        channel.setName("demo");
        channel.setStatus(1);
        channel.setApiKey("secret-key");
        ModelMapping mapping = mapping(12L, "gateway-model", "upstream-model");
        mapping.setEnabled(1);
        adminService.channels = List.of(channel);
        adminService.mappings = Map.of(12L, List.of(mapping));
        ExtendedModelMap model = new ExtendedModelMap();

        String view = controller.playground(model).block();

        assertThat(view).isEqualTo("admin/playground");
        assertThat(model.get("playgroundGatewayModels")).isEqualTo(List.of("gateway-model"));
        assertThat(model.get("playgroundChannels").toString()).contains("gateway-model", "demo");
        assertThat(model.get("playgroundChannels").toString()).doesNotContain("secret-key");
    }

    private static ModelMapping mapping(Long channelId, String gatewayModel, String upstreamModel) {
        ModelMapping mapping = new ModelMapping();
        mapping.setChannelId(channelId);
        mapping.setGatewayModel(gatewayModel);
        mapping.setUpstreamModel(upstreamModel);
        return mapping;
    }

    private static class TestAdminService extends AdminService {
        private List<UsageLog> logs = List.of();
        private List<Channel> channels = List.of();
        private Map<Long, List<ModelMapping>> mappings = Map.of();

        TestAdminService() {
            super(mock(ChannelMapper.class), mock(ModelMappingMapper.class),
                    mock(AppUserMapper.class), mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                    mock(SettingService.class), mock(WebClient.class),null,mock(ChannelKeyMapper.class),mock(ChannelKeyService.class));
        }

        @Override
        public Mono<Map<String, Object>> listLogsAdvanced(int limit, int offset, String range,
                                                          Integer status, Long channelId,
                                                          Integer isStreaming, String model, String logSource) {
            return Mono.just(Map.of("logs", logs, "total", logs.size(), "channelNameMap", Map.of()));
        }

        @Override
        public Mono<List<Channel>> listChannels() {
            return Mono.just(channels);
        }

        @Override
        public Mono<Map<Long, List<ModelMapping>>> mappingsByChannel() {
            return Mono.just(mappings);
        }
    }
}
