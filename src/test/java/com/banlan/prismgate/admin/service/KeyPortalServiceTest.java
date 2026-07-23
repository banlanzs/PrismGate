package com.banlan.prismgate.admin.service;

import com.banlan.prismgate.admin.dto.UsageLogSummary;
import com.banlan.prismgate.infra.entity.AppUser;
import com.banlan.prismgate.infra.mapper.AppUserMapper;
import com.banlan.prismgate.infra.mapper.UsageLogMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KeyPortalServiceTest {

    @Test
    void maskKey_hidesMiddle() {
        assertThat(KeyPortalService.maskKey("sk-1234567890abcd")).isEqualTo("sk-1******abcd");
        assertThat(KeyPortalService.maskKey("short")).isEqualTo("******");
        assertThat(KeyPortalService.maskKey(null)).isEqualTo("******");
    }

    @Test
    void queryStatus_returnsNullForMissingOrDisabledKey() {
        AppUserMapper userMapper = mock(AppUserMapper.class);
        UsageLogMapper logMapper = mock(UsageLogMapper.class);
        when(userMapper.selectOne(any())).thenReturn(null);
        KeyPortalService service = new KeyPortalService(userMapper, logMapper);
        assertThat(service.queryStatus("sk-not-exists-xxx", "today").block()).isEmpty();

        AppUser disabled = new AppUser();
        disabled.setId(1L);
        disabled.setStatus(0);
        when(userMapper.selectOne(any())).thenReturn(disabled);
        assertThat(service.queryStatus("sk-disabled-key1", "today").block()).isEmpty();
    }

    @Test
    void queryStatus_aggregatesUsageAndBalance() {
        AppUserMapper userMapper = mock(AppUserMapper.class);
        UsageLogMapper logMapper = mock(UsageLogMapper.class);
        AppUser user = new AppUser();
        user.setId(9L);
        user.setStatus(1);
        user.setApiKey("sk-test-key-abcdef");
        user.setQuotaToken(1000L);
        user.setUsedToken(200L);
        when(userMapper.selectOne(any())).thenReturn(user);

        UsageLogSummary period = new UsageLogSummary();
        period.setRequestCount(2L);
        period.setSuccessCount(1L);
        period.setPromptTokens(15L);
        period.setCompletionTokens(20L);
        period.setTotalTokens(35L);
        period.setEarliestAt(LocalDateTime.now().minusHours(2));
        UsageLogSummary lastMinute = new UsageLogSummary();
        lastMinute.setRequestCount(1L);
        lastMinute.setTotalTokens(30L);
        when(logMapper.summarizeForUser(eq(9L), any())).thenReturn(period, lastMinute);
        when(logMapper.selectCount(any(LambdaQueryWrapper.class))).thenReturn(2L);

        KeyPortalService service = new KeyPortalService(userMapper, logMapper);
        Map<String, Object> body = service.queryStatus("sk-test-key-abcdef", "today").block().orElseThrow();

        assertThat(body).isNotNull();
        assertThat(body.get("ok")).isEqualTo(true);
        assertThat(body.get("requestCount")).isEqualTo(2L);
        assertThat(body.get("successCount")).isEqualTo(1L);
        assertThat(body.get("totalTokens")).isEqualTo(35L);
        assertThat(body.get("remainingToken")).isEqualTo(800L);
        assertThat(body.get("unlimited")).isEqualTo(false);
        assertThat(body.get("rpm")).isEqualTo(1L);
        assertThat(body.get("tpm")).isEqualTo(30L);
        assertThat((String) body.get("keyMask")).isEqualTo(KeyPortalService.maskKey("sk-test-key-abcdef"));
        assertThat((String) body.get("keyMask")).doesNotContain("test-key-abcdef");
    }
}
