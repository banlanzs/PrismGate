package com.banlan.prismgate.admin.service;

import com.banlan.prismgate.infra.entity.AppUser;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.mapper.AppUserMapper;
import com.banlan.prismgate.infra.mapper.UsageLogMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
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

        UsageLog ok = new UsageLog();
        ok.setStatus(1);
        ok.setPromptTokens(10L);
        ok.setCompletionTokens(20L);
        ok.setTotalTokens(30L);
        ok.setCreatedAt(LocalDateTime.now().minusSeconds(10));
        UsageLog fail = new UsageLog();
        fail.setStatus(0);
        fail.setPromptTokens(5L);
        fail.setCompletionTokens(0L);
        fail.setTotalTokens(5L);
        fail.setCreatedAt(LocalDateTime.now().minusHours(2));
        when(logMapper.selectList(any(LambdaQueryWrapper.class))).thenReturn(List.of(ok, fail), List.of(ok));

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
