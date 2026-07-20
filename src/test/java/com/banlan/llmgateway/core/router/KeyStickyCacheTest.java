package com.banlan.llmgateway.core.router;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class KeyStickyCacheTest {

    @Test
    void putAndGet_roundTrips() {
        KeyStickyCache cache = new KeyStickyCache();
        cache.put("trace-1", 100L, 50L);
        Optional<Long> got = cache.get("trace-1", 100L);
        assertThat(got).contains(50L);
    }

    @Test
    void get_returnsEmpty_whenChannelMismatch() {
        KeyStickyCache cache = new KeyStickyCache();
        cache.put("trace-1", 100L, 50L);
        assertThat(cache.get("trace-1", 999L)).isEmpty();
    }

    @Test
    void get_returnsEmpty_forBlankTrace() {
        KeyStickyCache cache = new KeyStickyCache();
        assertThat(cache.get(null, 100L)).isEmpty();
        assertThat(cache.get("", 100L)).isEmpty();
        assertThat(cache.get("trace", null)).isEmpty();
    }

    @Test
    void get_returnsEmpty_onMiss() {
        KeyStickyCache cache = new KeyStickyCache();
        assertThat(cache.get("never-put", 100L)).isEmpty();
    }

    @Test
    void stats_recordsHitAndMiss() {
        KeyStickyCache cache = new KeyStickyCache();
        cache.put("trace-A", 1L, 10L);
        cache.get("trace-A", 1L);   // hit
        cache.get("trace-B", 1L);   // miss

        var stats = cache.stats();
        assertThat(stats.hitCount()).isGreaterThanOrEqualTo(1);
        assertThat(stats.missCount()).isGreaterThanOrEqualTo(1);
    }
}