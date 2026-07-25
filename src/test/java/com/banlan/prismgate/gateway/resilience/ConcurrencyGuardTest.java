package com.banlan.prismgate.gateway.resilience;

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

        assertThat(guard.tryAcquire("198.18.0.1")).isTrue();
        assertThat(guard.tryAcquire("198.18.0.1")).isFalse();
        assertThat(registry.find("prismgate.gateway.rejections")
                .tags("reason", "concurrency")
                .counter().count()).isEqualTo(1);

        guard.release("198.18.0.1");
    }

    @Test
    void nullClientIp_canReleaseTheUnknownBucketPermit() {
        ConcurrencyGuard guard = new ConcurrencyGuard();
        ReflectionTestUtils.setField(guard, "ymlDefault", 1);
        guard.init();

        assertThat(guard.tryAcquire(null)).isTrue();
        guard.release(null);

        assertThat(guard.tryAcquire(null)).isTrue();
        guard.release(null);
    }
}
