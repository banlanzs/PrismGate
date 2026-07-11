package com.banlan.llmgateway.admin.controller;

import com.banlan.llmgateway.admin.service.AdminService;
import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.entity.UsageLog;
import com.banlan.llmgateway.infra.mapper.AppUserMapper;
import com.banlan.llmgateway.infra.mapper.ChannelMapper;
import com.banlan.llmgateway.infra.mapper.ModelMappingMapper;
import com.banlan.llmgateway.infra.mapper.UsageLogMapper;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class AdminUiControllerTest {

    private final TestAdminService adminService = new TestAdminService();
    private final AdminUiController controller = new AdminUiController(adminService);

    @Test
    void logs_returnsDedicatedPage() {
        assertThat(controller.logs()).isEqualTo("admin/logs");
    }

    @Test
    void logsData_returnsRecentLogsWithChannelNames() {
        UsageLog usageLog = new UsageLog();
        usageLog.setId(10L);
        usageLog.setChannelId(2L);
        Channel channel = new Channel();
        channel.setId(2L);
        channel.setName("OpenAI 主渠道");
        adminService.logs = List.of(usageLog);
        adminService.channels = List.of(channel);

        Map<String, Object> result = controller.logsData(100).block();

        assertThat(result).isNotNull();
        assertThat(result.get("logs")).isEqualTo(List.of(usageLog));
        assertThat(result.get("channelNameMap")).isEqualTo(Map.of(2L, "OpenAI 主渠道"));
    }

    private static class TestAdminService extends AdminService {
        private List<UsageLog> logs = List.of();
        private List<Channel> channels = List.of();

        TestAdminService() {
            super(mock(ChannelMapper.class), mock(ModelMappingMapper.class),
                    mock(AppUserMapper.class), mock(UsageLogMapper.class), mock(WebClient.class));
        }

        @Override
        public Mono<List<UsageLog>> listUsage(Long userId, String gatewayModel, int limit) {
            return Mono.just(logs);
        }

        @Override
        public Mono<List<Channel>> listChannels() {
            return Mono.just(channels);
        }
    }
}
