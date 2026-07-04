package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.admin.dto.SelectedChannel;
import com.banlan.llmgateway.infra.entity.Channel;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class WeightedStrategyTest {

    private final WeightedStrategy strategy = new WeightedStrategy();

    private SelectedChannel sc(long id, Integer weight) {
        Channel ch = new Channel();
        ch.setId(id);
        ch.setWeight(weight);
        ch.setStatus(1);
        return new SelectedChannel(ch, "m");
    }

    @Test
    void empty_returnsNull() {
        assertThat(strategy.select(List.of(), "m")).isNull();
        assertThat(strategy.select(null, "m")).isNull();
    }

    @Test
    void single_alwaysSame() {
        SelectedChannel a = sc(1, 5);
        for (int i = 0; i < 5; i++) {
            assertThat(strategy.select(List.of(a), "m")).isSameAs(a);
        }
    }

    @Test
    void nullWeight_treatedAsOne() {
        // weight=null 与 weight=1 应等权
        SelectedChannel a = sc(1, null);
        SelectedChannel b = sc(2, 1);
        List<SelectedChannel> cands = List.of(a, b);
        int aCount = 0;
        for (int i = 0; i < 200; i++) {
            if (strategy.select(cands, "m").channel().getId() == 1) aCount++;
        }
        // 约各 100，允许 ±25
        assertThat(aCount).isBetween(75, 125);
    }

    @Test
    void weightedDistribution_roughlyProportional() {
        // a:weight=1, b:weight=3 → b 应约 75%
        SelectedChannel a = sc(1, 1);
        SelectedChannel b = sc(2, 3);
        List<SelectedChannel> cands = List.of(a, b);
        int bCount = 0;
        for (int i = 0; i < 400; i++) {
            if (strategy.select(cands, "m").channel().getId() == 2) bCount++;
        }
        // 期望 300，允许 ±40
        assertThat(bCount).isBetween(260, 340);
    }
}
