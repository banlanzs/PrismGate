package com.banlan.llmgateway.admin.controller;

import com.banlan.llmgateway.admin.service.AdminService;
import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.entity.UsageLog;
import com.banlan.llmgateway.infra.mapper.AppUserMapper;
import com.banlan.llmgateway.infra.mapper.ChannelMapper;
import com.banlan.llmgateway.infra.mapper.DebugLogMapper;
import com.banlan.llmgateway.infra.mapper.ModelMappingMapper;
import com.banlan.llmgateway.infra.mapper.UsageLogMapper;
import com.banlan.llmgateway.gateway.resilience.SettingService;
import org.junit.jupiter.api.Test;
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
    void logs_returnsDedicatedPage() {
        assertThat(controller.logs()).isEqualTo("admin/logs");
    }

    @Test
    void logsData_returnsRecentLogsWithChannelNames() {
        Map<String, Object> result = controller.logsData(100, 0, "today", null, null, null, null, null).block();

        assertThat(result).isNotNull();
        assertThat(result.get("logs")).isNotNull();
        assertThat(result.get("total")).isNotNull();
        assertThat(result.get("channelNameMap")).isNotNull();
    }

    private static class TestAdminService extends AdminService {
        private List<UsageLog> logs = List.of();
        private List<Channel> channels = List.of();

        TestAdminService() {
            super(mock(ChannelMapper.class), mock(ModelMappingMapper.class),
                    mock(AppUserMapper.class), mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                    mock(SettingService.class), mock(WebClient.class));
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
    }
}
