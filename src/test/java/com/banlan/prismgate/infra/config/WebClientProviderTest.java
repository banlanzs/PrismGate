package com.banlan.prismgate.infra.config;

import com.banlan.prismgate.gateway.resilience.SettingService;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class WebClientProviderTest {

    @Test
    void normalizesNoProxyCommaListAndKeepsLocalDefaults() {
        String pattern = WebClientProvider.normalizeNonProxyHosts("host.docker.internal,.example.com:443|mysql");

        assertThat(pattern).contains("localhost", "127.*", "host.docker.internal", "*.example.com", "mysql");
        assertThat(pattern).doesNotContain("example.com:443");
    }

    @Test
    void ignoresUnsupportedCidrEntriesWithoutDroppingOtherHosts() {
        String pattern = WebClientProvider.normalizeNonProxyHosts("10.0.0.0/8,redis");

        assertThat(pattern).contains("redis");
        assertThat(pattern).doesNotContain("10.0.0.0/8");
    }

    @Test
    void createsSeparateClientsAndConnectorsForShortAndStreamRequests() {
        WebClientProvider provider = new WebClientProvider(mock(SettingService.class));
        try {
            assertThat(provider.get()).isNotNull();
            assertThat(provider.getStream()).isNotNull().isNotSameAs(provider.get());
            assertThat(provider.getConnector()).isNotNull();
            assertThat(provider.getStreamConnector()).isNotNull().isNotSameAs(provider.getConnector());
        } finally {
            provider.dispose();
        }
    }
}

