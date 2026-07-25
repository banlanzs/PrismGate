package com.banlan.prismgate.infra.metrics;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class GatewayRequestMetricsTest {

    @Test
    void recordsBoundedRouteUpstreamTtftAndRejectionSeries() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        GatewayRequestMetrics metrics = new GatewayRequestMetrics(registry);

        metrics.requestStarted();
        assertThat(registry.get("prismgate.gateway.inflight").gauge().value()).isEqualTo(1);

        metrics.recordRoute("OPENAI_CHAT", false, 12, "success");
        metrics.recordUpstream("OPENAI_CHAT", false, 8, "success");
        metrics.recordTtft("OPENAI_CHAT", 5);
        metrics.recordRejected("concurrency");
        metrics.requestFinished();

        assertThat(registry.find("prismgate.gateway.route.duration")
                .tags("ingress_protocol", "openai_chat", "streaming", "false")
                .timer().count()).isEqualTo(1);
        assertThat(registry.find("prismgate.gateway.upstream.duration")
                .tags("egress_protocol", "openai_chat", "streaming", "false")
                .timer().totalTime(TimeUnit.NANOSECONDS)).isEqualTo(8);
        assertThat(registry.find("prismgate.gateway.ttft")
                .tags("ingress_protocol", "openai_chat")
                .timer().count()).isEqualTo(1);
        assertThat(registry.find("prismgate.gateway.requests")
                .tags("ingress_protocol", "openai_chat", "streaming", "false", "outcome", "success")
                .counter().count()).isEqualTo(1);
        assertThat(registry.find("prismgate.gateway.rejections")
                .tags("reason", "concurrency")
                .counter().count()).isEqualTo(1);
        assertThat(registry.get("prismgate.gateway.inflight").gauge().value()).isZero();
    }

    @Test
    void normalizesUnknownLabelsInsteadOfCreatingHighCardinalitySeries() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        GatewayRequestMetrics metrics = new GatewayRequestMetrics(registry);

        metrics.recordRoute("model-from-request", true, 1, "unexpected-outcome");
        metrics.recordRejected("user-input");

        assertThat(registry.find("prismgate.gateway.route.duration")
                .tags("ingress_protocol", "other", "streaming", "true")
                .timer().count()).isEqualTo(1);
        assertThat(registry.find("prismgate.gateway.requests")
                .tags("ingress_protocol", "other", "streaming", "true", "outcome", "unknown")
                .counter().count()).isEqualTo(1);
        assertThat(registry.find("prismgate.gateway.rejections")
                .tags("reason", "other")
                .counter().count()).isEqualTo(1);
    }
}
