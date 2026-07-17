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
    void empty_returnsEmpty() {
        assertThat(strategy.order(List.of(), "m")).isEmpty();
        assertThat(strategy.order(null, "m")).isEmpty();
    }

    @Test
    void single_alwaysSame() {
        SelectedChannel a = sc(1, 5);
        for (int i = 0; i < 5; i++) {
            assertThat(strategy.order(List.of(a), "m").get(0)).isSameAs(a);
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
            if (strategy.order(cands, "m").get(0).channel().getId() == 1) aCount++;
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
            if (strategy.order(cands, "m").get(0).channel().getId() == 2) bCount++;
        }
        // 期望 300，允许 ±40
        assertThat(bCount).isBetween(260, 340);
    }

    @Test
    void priorityGroup_higherPriorityFirst() {
        // priority 数值小=高优先；priority=0 的 channel 应排在 priority=1 之前
        Channel chHigh = new Channel();
        chHigh.setId(1L);
        chHigh.setWeight(1);
        chHigh.setPriority(0);
        chHigh.setStatus(1);
        Channel chLow = new Channel();
        chLow.setId(2L);
        chLow.setWeight(100); // 低优先但权重高，仍应排后
        chLow.setPriority(1);
        chLow.setStatus(1);
        List<SelectedChannel> cands = List.of(
                new SelectedChannel(chLow, "m"),
                new SelectedChannel(chHigh, "m"));
        for (int i = 0; i < 10; i++) {
            assertThat(strategy.order(cands, "m").get(0).channel().getId()).isEqualTo(1L);
        }
    }
}
