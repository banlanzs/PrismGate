package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.infra.entity.AppUser;
import com.banlan.prismgate.infra.metrics.GatewayRequestMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;

class ConcurrencyGuardTest {

    @Test
    void recordsRejectionWhenPerIpBudgetIsExhausted() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        ConcurrencyGuard guard = new ConcurrencyGuard();
        ReflectionTestUtils.setField(guard, "ymlDefault", 1);
        ReflectionTestUtils.setField(guard, "requestMetrics", new GatewayRequestMetrics(registry));
        guard.init();

        String permit = guard.acquire(1L, "198.18.0.1");
        assertThat(permit).isNotNull();
        assertThat(guard.acquire(1L, "198.18.0.1")).isNull();
        assertThat(registry.find("prismgate.gateway.rejections")
                .tags("reason", "concurrency")
                .counter().count()).isEqualTo(1);

        guard.release(permit);
    }

    @Test
    void nullClientIp_canReleaseTheUnknownBucketPermit() {
        ConcurrencyGuard guard = new ConcurrencyGuard();
        ReflectionTestUtils.setField(guard, "ymlDefault", 1);
        guard.init();

        String first = guard.acquire(null, null);
        assertThat(first).isNotNull();
        guard.release(first);

        String second = guard.acquire(null, null);
        assertThat(second).isNotNull();
        guard.release(second);
    }

    @Test
    void globalDisabled_appliesPerTokenBudgetIndependently() {
        ConcurrencyGuard guard = new ConcurrencyGuard();
        ReflectionTestUtils.setField(guard, "ymlDefault", 99);
        guard.init();
        ReflectionTestUtils.setField(guard, "enabled", false);

        TokenPolicyService policies = new TokenPolicyService();
        policies.prime(tokenWithConcurrency(7L, 1));
        ReflectionTestUtils.setField(guard, "tokenPolicyService", policies);

        String permit = guard.acquire(7L, "198.18.0.1");
        assertThat(permit).isNotNull();
        // 该令牌的额度是 1，不再受 yml 的 99 影响
        assertThat(guard.acquire(7L, "198.18.0.1")).isNull();
        // 同 IP 但换一个令牌，桶独立；未配置策略的令牌直接放行
        assertThat(guard.acquire(8L, "198.18.0.1")).isNotNull();

        guard.release(permit);
        assertThat(guard.acquire(7L, "198.18.0.1")).isNotNull();
    }

    @Test
    void globalDisabled_tokenWithoutPolicyIsNotLimited() {
        ConcurrencyGuard guard = new ConcurrencyGuard();
        ReflectionTestUtils.setField(guard, "ymlDefault", 1);
        guard.init();
        ReflectionTestUtils.setField(guard, "enabled", false);
        ReflectionTestUtils.setField(guard, "tokenPolicyService", new TokenPolicyService());

        assertThat(guard.acquire(7L, "198.18.0.1")).isNotNull();
        assertThat(guard.acquire(7L, "198.18.0.1")).isNotNull();
        assertThat(guard.acquire(7L, "198.18.0.1")).isNotNull();
    }

    /**
     * acquire 返回 permit 而非 boolean 的理由：模式在 acquire 与 release 之间被切换时，
     * 若 release 重新推导 key 就会释放到另一个信号量上，让全局桶凭空多出一个许可。
     */
    @Test
    void permitReleasesOriginalBucketAfterModeSwitch() {
        ConcurrencyGuard guard = new ConcurrencyGuard();
        ReflectionTestUtils.setField(guard, "ymlDefault", 1);
        guard.init();

        String globalPermit = guard.acquire(7L, "198.18.0.1");
        assertThat(globalPermit).isNotNull();

        // 请求执行期间管理员关掉了全局开关，改走令牌级
        TokenPolicyService policies = new TokenPolicyService();
        policies.prime(tokenWithConcurrency(7L, 1));
        ReflectionTestUtils.setField(guard, "tokenPolicyService", policies);
        ReflectionTestUtils.setField(guard, "enabled", false);

        guard.release(globalPermit);

        // 令牌桶从未被占用，容量应完整；若 release 落到令牌桶上这里会拿到 2 个许可
        String tokenPermit = guard.acquire(7L, "198.18.0.1");
        assertThat(tokenPermit).isNotNull();
        assertThat(guard.acquire(7L, "198.18.0.1")).isNull();
        guard.release(tokenPermit);
    }

    private static AppUser tokenWithConcurrency(Long id, int max) {
        AppUser user = new AppUser();
        user.setId(id);
        user.setConcurrencyEnabled(1);
        user.setConcurrencyMax(max);
        return user;
    }
}
