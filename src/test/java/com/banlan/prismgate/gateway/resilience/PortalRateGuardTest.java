package com.banlan.prismgate.gateway.resilience;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class PortalRateGuardTest {

    @Test
    void allowsUntilLimitThenBlocks() {
        PortalRateGuard guard = new PortalRateGuard();
        for (int i = 0; i < 20; i++) {
            assertThat(guard.allow("1.2.3.4")).isTrue();
        }
        assertThat(guard.allow("1.2.3.4")).isFalse();
        assertThat(guard.allow("5.6.7.8")).isTrue();
    }
}
