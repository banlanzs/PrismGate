package com.banlan.prismgate.admin.service;

import com.banlan.prismgate.admin.dto.UsageLogSummary;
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
import org.springframework.web.reactive.function.client.WebClient;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AdminServiceLogsStatsTest {

    @Test
    void listLogsAdvanced_usesSqlSummaryNotFullTableSelect() {
        UsageLogMapper usageLogMapper = mock(UsageLogMapper.class);
        ChannelMapper channelMapper = mock(ChannelMapper.class);

        UsageLogSummary summary = new UsageLogSummary();
        summary.setTotalCost(new BigDecimal("1.25"));
        summary.setSuccessCount(3L);
        summary.setFailedCount(1L);
        summary.setAvgLatencyMs(120.4);
        summary.setRequestCount(4L);

        when(usageLogMapper.selectCount(any())).thenReturn(4L);
        when(usageLogMapper.summarizeFiltered(any(), isNull(), isNull(), isNull(), isNull(), isNull(), isNull()))
                .thenReturn(summary);
        when(usageLogMapper.selectList(any())).thenReturn(List.of(new UsageLog()));
        when(channelMapper.selectBatchIds(any())).thenReturn(List.of());

        AdminService service = new AdminService(
                channelMapper,
                mock(ModelMappingMapper.class),
                mock(AppUserMapper.class),
                usageLogMapper,
                mock(DebugLogMapper.class),
                mock(SettingService.class),
                mock(WebClient.class),
                null,
                mock(ChannelKeyMapper.class),
                mock(ChannelKeyService.class));

        Map<String, Object> result = service.listLogsAdvanced(50, 0, "today", null, null, null, null, null).block();

        assertThat(result).isNotNull();
        assertThat(result.get("total")).isEqualTo(4);
        assertThat((BigDecimal) result.get("totalCost")).isEqualByComparingTo(new BigDecimal("1.25"));
        assertThat(result.get("successCount")).isEqualTo(3L);
        assertThat(result.get("failedCount")).isEqualTo(1L);
        assertThat(result.get("avgLatencyMs")).isEqualTo(120);

        // 列表只走一次 selectList（分页）；摘要走 summarizeFiltered
        verify(usageLogMapper).summarizeFiltered(any(), isNull(), isNull(), isNull(), isNull(), isNull(), isNull());
        // 禁止再为 stats 拉全表（旧实现会 selectList 两次）
        verify(usageLogMapper, org.mockito.Mockito.times(1)).selectList(any());
    }

    @Test
    void totalCost_usesSumCostSince() {
        UsageLogMapper usageLogMapper = mock(UsageLogMapper.class);
        when(usageLogMapper.sumCostSince(any())).thenReturn(new BigDecimal("9.99"));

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

        BigDecimal cost = service.totalCost("today").block();
        assertThat(cost).isEqualByComparingTo(new BigDecimal("9.99"));
        verify(usageLogMapper).sumCostSince(any());
        verify(usageLogMapper, never()).selectList(any());
    }
}
