package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.infra.entity.AppUser;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 全局开关与令牌级配置的优先级：开关开着走全局参数，关掉才读令牌自己的配置。
 * 全部用 lite 模式（无 Redis）的本地滑动窗口，语义与 Redis 版一致。
 */
class RateLimiterTokenScopeTest {

    @Test
    void globalUserRateOff_appliesPerTokenWindow() {
        RateLimiter limiter = liteLimiter(60, 60, 30, 60);
        ReflectionTestUtils.setField(limiter, "userEnabled", false);
        primePolicies(limiter, tokenWithUserRate(5L, 2, 60));

        assertThat(limiter.allow(5L).block()).isTrue();
        assertThat(limiter.allow(5L).block()).isTrue();
        assertThat(limiter.allow(5L).block()).isFalse();
        // 未配置限流的令牌不受影响
        assertThat(limiter.allow(6L).block()).isTrue();
        assertThat(limiter.allow(6L).block()).isTrue();
        assertThat(limiter.allow(6L).block()).isTrue();
    }

    @Test
    void globalUserRateOn_ignoresPerTokenWindow() {
        RateLimiter limiter = liteLimiter(1, 60, 30, 60);
        primePolicies(limiter, tokenWithUserRate(5L, 100, 60));

        assertThat(limiter.allow(5L).block()).isTrue();
        // 令牌自己配了 100，但全局开着，仍按全局的 1 次拒绝
        assertThat(limiter.allow(5L).block()).isFalse();
    }

    @Test
    void globalIpRateOff_scopesIpWindowPerToken() {
        RateLimiter limiter = liteLimiter(60, 60, 30, 60);
        ReflectionTestUtils.setField(limiter, "ipEnabled", false);
        primePolicies(limiter, tokenWithIpRate(5L, 1, 60), tokenWithIpRate(6L, 1, 60));

        assertThat(limiter.allowIp(5L, "198.18.0.1").block()).isTrue();
        assertThat(limiter.allowIp(5L, "198.18.0.1").block()).isFalse();
        // 同一个 IP 换令牌，窗口独立
        assertThat(limiter.allowIp(6L, "198.18.0.1").block()).isTrue();
    }

    @Test
    void globalIpRateOn_sharesIpWindowAcrossTokens() {
        RateLimiter limiter = liteLimiter(60, 60, 1, 60);

        assertThat(limiter.allowIp(5L, "198.18.0.2").block()).isTrue();
        // 全局模式下 key 只按 IP，换令牌也命中同一个窗口
        assertThat(limiter.allowIp(6L, "198.18.0.2").block()).isFalse();
    }

    @Test
    void globalOff_tokenWithoutPolicyIsNotLimited() {
        RateLimiter limiter = liteLimiter(1, 60, 1, 60);
        ReflectionTestUtils.setField(limiter, "userEnabled", false);
        ReflectionTestUtils.setField(limiter, "ipEnabled", false);
        primePolicies(limiter);

        for (int i = 0; i < 5; i++) {
            assertThat(limiter.allow(9L).block()).isTrue();
            assertThat(limiter.allowIp(9L, "198.18.0.3").block()).isTrue();
        }
    }

    private static RateLimiter liteLimiter(int userMax, int userWindow, int ipMax, int ipWindow) {
        RateLimiter limiter = new RateLimiter();
        ReflectionTestUtils.setField(limiter, "ymlUserMax", userMax);
        ReflectionTestUtils.setField(limiter, "ymlUserWindow", userWindow);
        ReflectionTestUtils.setField(limiter, "ymlIpMax", ipMax);
        ReflectionTestUtils.setField(limiter, "ymlIpWindow", ipWindow);
        limiter.init();
        return limiter;
    }

    private static void primePolicies(RateLimiter limiter, AppUser... users) {
        TokenPolicyService policies = new TokenPolicyService();
        for (AppUser user : users) {
            policies.prime(user);
        }
        ReflectionTestUtils.setField(limiter, "tokenPolicyService", policies);
    }

    private static AppUser tokenWithUserRate(Long id, int max, int window) {
        AppUser user = new AppUser();
        user.setId(id);
        user.setRateUserEnabled(1);
        user.setRateUserMax(max);
        user.setRateUserWindow(window);
        return user;
    }

    private static AppUser tokenWithIpRate(Long id, int max, int window) {
        AppUser user = new AppUser();
        user.setId(id);
        user.setRateIpEnabled(1);
        user.setRateIpMax(max);
        user.setRateIpWindow(window);
        return user;
    }
}
