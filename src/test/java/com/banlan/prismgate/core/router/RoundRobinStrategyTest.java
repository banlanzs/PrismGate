package com.banlan.prismgate.core.router;

import com.banlan.prismgate.admin.dto.SelectedChannel;
import com.banlan.prismgate.infra.entity.Channel;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class RoundRobinStrategyTest {

    private final RoundRobinStrategy strategy = new RoundRobinStrategy();

    private SelectedChannel sc(long id, String model) {
        Channel ch = new Channel();
        ch.setId(id);
        ch.setStatus(1);
        ch.setWeight(1);
        return new SelectedChannel(ch, model);
    }

    @Test
    void empty_returnsNull() {
        assertThat(strategy.select(List.of(), "gpt-4o-mini")).isNull();
        assertThat(strategy.select(null, "gpt-4o-mini")).isNull();
    }

    @Test
    void single_alwaysSame() {
        SelectedChannel a = sc(1, "gpt-4o-mini");
        List<SelectedChannel> candidates = List.of(a);
        for (int i = 0; i < 5; i++) {
            assertThat(strategy.select(candidates, "gpt-4o-mini")).isSameAs(a);
        }
    }

    @Test
    void multiple_roundRobinUniform() {
        SelectedChannel a = sc(1, "m");
        SelectedChannel b = sc(2, "m");
        SelectedChannel c = sc(3, "m");
        List<SelectedChannel> candidates = List.of(a, b, c);

        // 前三次应各出现一次（顺序 a,b,c）
        assertThat(strategy.select(candidates, "gpt-4o-mini")).isSameAs(a);
        assertThat(strategy.select(candidates, "gpt-4o-mini")).isSameAs(b);
        assertThat(strategy.select(candidates, "gpt-4o-mini")).isSameAs(c);
        // 第四次回到 a
        assertThat(strategy.select(candidates, "gpt-4o-mini")).isSameAs(a);
        assertThat(strategy.select(candidates, "gpt-4o-mini")).isSameAs(b);
    }

    @Test
    void differentModels_independentCounters() {
        List<SelectedChannel> cands = List.of(sc(1, "m"), sc(2, "m"));
        assertThat(strategy.select(cands, "model-a")).isSameAs(cands.get(0));
        assertThat(strategy.select(cands, "model-b")).isSameAs(cands.get(0)); // model-b 独立计数
        assertThat(strategy.select(cands, "model-a")).isSameAs(cands.get(1)); // model-a 第二次
    }

    @Test
    void uniformDistribution_overManyCalls() {
        List<SelectedChannel> cands = List.of(sc(1, "m"), sc(2, "m"), sc(3, "m"));
        int[] counts = new int[3];
        for (int i = 0; i < 300; i++) {
            SelectedChannel s = strategy.select(cands, "dist-test");
            counts[Math.toIntExact(s.channel().getId() - 1)]++;
        }
        // 每个应约 100，允许 ±10 抖动
        for (int cnt : counts) {
            assertThat(cnt).isBetween(90, 110);
        }
    }
}
