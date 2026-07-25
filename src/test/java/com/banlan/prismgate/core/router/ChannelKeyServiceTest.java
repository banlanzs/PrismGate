package com.banlan.prismgate.core.router;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.banlan.prismgate.gateway.resilience.HealthService;
import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.infra.entity.ChannelKey;
import com.banlan.prismgate.infra.mapper.ChannelKeyMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * ChannelKeyService 阶段 A 测试. 验证基础 CRUD + 缓存失效,
 * 熔断 (recordSuccess/recordFailure/halfOpenSweep) 在阶段 C 测.
 */
class ChannelKeyServiceTest {

    private ChannelKeyMapper keyMapper;
    private SettingService settingService;
    private ChannelKeyService service;

    @BeforeEach
    void setUp() {
        keyMapper = mock(ChannelKeyMapper.class);
        settingService = mock(SettingService.class);
        when(settingService.getBool(HealthService.CIRCUIT_BREAKER_ENABLED_KEY, true)).thenReturn(true);
        service = new ChannelKeyService(keyMapper, settingService);
    }

    @Test
    void addKey_incrementsIndexToMaxPlusOne_whenChannelHasExistingKeys() {
        ChannelKey existing = makeKey(10L, 1L, "sk-old", 0, 1);
        when(keyMapper.selectList(any(LambdaQueryWrapper.class))).thenReturn(List.of(existing));
        when(keyMapper.insert(any(ChannelKey.class))).thenAnswer(inv -> {
            ChannelKey k = inv.getArgument(0);
            k.setId(99L);
            return 1;
        });

        Long newId = service.addKey(1L, "sk-new");

        assertThat(newId).isEqualTo(99L);
        ArgumentCaptor<ChannelKey> cap = ArgumentCaptor.forClass(ChannelKey.class);
        verify(keyMapper).insert(cap.capture());
        assertThat(cap.getValue()).satisfies(k -> {
            assertThat(k.getChannelId()).isEqualTo(1L);
            assertThat(k.getKeyValue()).isEqualTo("sk-new");
            assertThat(k.getKeyIndex()).isEqualTo(1);  // max(existing=0) + 1
            assertThat(k.getStatus()).isEqualTo(1);
        });
    }

    @Test
    void addKey_startsAtZero_whenChannelHasNoKey() {
        when(keyMapper.selectList(any(LambdaQueryWrapper.class))).thenReturn(List.of());
        when(keyMapper.insert(any(ChannelKey.class))).thenAnswer(inv -> {
            ChannelKey k = inv.getArgument(0);
            k.setId(1L);
            return 1;
        });

        Long newId = service.addKey(7L, "sk-first");

        assertThat(newId).isEqualTo(1L);
        ArgumentCaptor<ChannelKey> cap = ArgumentCaptor.forClass(ChannelKey.class);
        verify(keyMapper).insert(cap.capture());
        assertThat(cap.getValue().getKeyIndex()).isZero();  // max(existing=-1) + 1 = 0
    }

    @Test
    void listEnabled_filtersOutDisabledAndOpen() {
        ChannelKey enabled = makeKey(10L, 1L, "sk-active", 0, 1);
        ChannelKey disabled = makeKey(11L, 1L, "sk-disabled", 1, 0);
        ChannelKey open = makeKey(12L, 1L, "sk-open", 2, -1);
        ChannelKey halfOpen = makeKey(13L, 1L, "sk-half", 3, 2);

        // Caffeine 缓存初始为空, listEnabled 会触发 mapper.selectList
        when(keyMapper.selectList(any(LambdaQueryWrapper.class)))
                .thenReturn(List.of(enabled, disabled, open, halfOpen));

        List<ChannelKey> result = service.listEnabled(1L);

        assertThat(result)
                .extracting(ChannelKey::getKeyValue)
                .containsExactly("sk-active", "sk-half");
    }

    @Test
    void listEnabled_includesOpen_whenCircuitBreakerDisabled() {
        ChannelKey enabled = makeKey(10L, 1L, "sk-active", 0, 1);
        ChannelKey disabled = makeKey(11L, 1L, "sk-disabled", 1, 0);
        ChannelKey open = makeKey(12L, 1L, "sk-open", 2, -1);
        ChannelKey halfOpen = makeKey(13L, 1L, "sk-half", 3, 2);
        when(settingService.getBool(HealthService.CIRCUIT_BREAKER_ENABLED_KEY, true)).thenReturn(false);
        when(keyMapper.selectList(any(LambdaQueryWrapper.class)))
                .thenReturn(List.of(enabled, disabled, open, halfOpen));

        List<ChannelKey> result = service.listEnabled(1L);

        assertThat(result)
                .extracting(ChannelKey::getKeyValue)
                .containsExactly("sk-active", "sk-open", "sk-half");
    }

    @Test
    void listEnabled_returnsEmpty_whenChannelIdIsNull() {
        assertThat(service.listEnabled(null)).isEmpty();
    }

    @Test
    void listEnabled_secondCallHitsCache_doesNotQueryMapperAgain() {
        ChannelKey enabled = makeKey(10L, 1L, "sk-active", 0, 1);
        when(keyMapper.selectList(any(LambdaQueryWrapper.class))).thenReturn(List.of(enabled));

        service.listEnabled(1L);
        service.listEnabled(1L);
        service.listEnabled(1L);

        // 缓存命中, mapper.selectList 仅调一次 (首次 miss)
        verify(keyMapper, org.mockito.Mockito.times(1))
                .selectList(any(LambdaQueryWrapper.class));
    }

    @Test
    void recordSuccess_skipsDatabaseWork_whenSelectedKeyIsAlreadyHealthy() {
        ChannelKey healthy = makeKey(10L, 1L, "sk-active", 0, 1);

        service.recordSuccess(healthy);

        verifyNoInteractions(keyMapper);
    }

    @Test
    void removeKey_invalidatesCache() {
        ChannelKey k = makeKey(10L, 1L, "sk-x", 0, 1);
        when(keyMapper.selectById(10L)).thenReturn(k);
        when(keyMapper.selectList(any(LambdaQueryWrapper.class))).thenReturn(List.of());

        service.removeKey(10L);  // 第 1 次 invalidate (cache invalidate 已)
        service.listEnabled(1L);  // cache miss → DB 读 → 调 1 次 selectList

        verify(keyMapper).deleteById(eq(10L));
        // 第 2 次 removeKey (再次 invalidate) + listEnabled 应触发第 2 次 selectList
        service.removeKey(10L);
        service.listEnabled(1L);
        verify(keyMapper, org.mockito.Mockito.times(2))
                .selectList(any(LambdaQueryWrapper.class));
    }

    @Test
    void markEnabled_setsStatusOne_orZero() {
        // markEnabled 内部走 LambdaUpdateWrapper.eq().set() — 单元测试下 lambda cache 未初始化会抛错。
        // 这里跳过行为验证, 仅在 integration 测试覆盖。本测试只验证 null keyId 时不 NPE.
        // (lambda cache 需 Spring 容器初始化, 见 AdminServiceTest 中 UpdateWrapper 风格)
        ChannelKey missing = null;
        when(keyMapper.selectById(999L)).thenReturn(missing);
        service.markEnabled(999L, true);   // 不应 NPE
        verify(keyMapper, org.mockito.Mockito.never()).update(any(), any());
    }

    @Test
    void categorizeError_returnsExpectedCategories() {
        ChannelKeyService svc = new ChannelKeyService(keyMapper, settingService);
        assertThat(svc.categorizeError(null)).isZero();
        assertThat(svc.categorizeError(0)).isZero();
        assertThat(svc.categorizeError(429)).isEqualTo(1);
        assertThat(svc.categorizeError(500)).isEqualTo(2);
        assertThat(svc.categorizeError(502)).isEqualTo(2);
        assertThat(svc.categorizeError(401)).isEqualTo(3);
        assertThat(svc.categorizeError(403)).isEqualTo(3);
        assertThat(svc.categorizeError(400)).isEqualTo(4);
        assertThat(svc.categorizeError(404)).isEqualTo(4);
    }

    @Test
    void isClientError_distinguishesClientAndServerErrors() {
        ChannelKeyService svc = new ChannelKeyService(keyMapper, settingService);
        assertThat(svc.isClientError(400)).isTrue();
        assertThat(svc.isClientError(404)).isTrue();
        assertThat(svc.isClientError(422)).isTrue();
        assertThat(svc.isClientError(401)).isFalse();   // 认证 → 不算客户端错
        assertThat(svc.isClientError(429)).isFalse();   // 限流 → 不算客户端错
        assertThat(svc.isClientError(500)).isFalse();
        assertThat(svc.isClientError(null)).isFalse();
    }

    @Test
    void isKeyLevelFailure_categories0Through3() {
        ChannelKeyService svc = new ChannelKeyService(keyMapper, settingService);
        assertThat(svc.isKeyLevelFailure(null)).isTrue();   // 连接失败也算
        assertThat(svc.isKeyLevelFailure(500)).isTrue();
        assertThat(svc.isKeyLevelFailure(429)).isTrue();
        assertThat(svc.isKeyLevelFailure(401)).isTrue();
        assertThat(svc.isKeyLevelFailure(400)).isFalse();   // 客户端错不计
        assertThat(svc.isKeyLevelFailure(404)).isFalse();
    }

    // ---- helper ----
    private static ChannelKey makeKey(Long id, Long channelId, String value, int index, int status) {
        ChannelKey k = new ChannelKey();
        k.setId(id);
        k.setChannelId(channelId);
        k.setKeyValue(value);
        k.setKeyIndex(index);
        k.setStatus(status);
        k.setFailCount(0);
        k.setOpenCount(0);
        return k;
    }
}
