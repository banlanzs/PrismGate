package com.banlan.llmgateway.admin.service;

import com.banlan.llmgateway.infra.entity.UsageLog;
import com.banlan.llmgateway.infra.mapper.AppUserMapper;
import com.banlan.llmgateway.infra.mapper.ChannelMapper;
import com.banlan.llmgateway.infra.mapper.DebugLogMapper;
import com.banlan.llmgateway.infra.mapper.ModelMappingMapper;
import com.banlan.llmgateway.infra.mapper.UsageLogMapper;
import com.banlan.llmgateway.gateway.resilience.SettingService;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;

import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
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
                mock(WebClient.class));

        List<UsageLog> result = service.listUsage(null, null, 100).block();

        assertThat(result).singleElement()
                .extracting(UsageLog::getCreatedAt)
                .isEqualTo(LocalDateTime.of(2026, 7, 11, 8, 30));
    }
}
