package com.banlan.llmgateway.core.router;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * HRW (Rendezvous Hashing) 算法测试. 纯算法, 无 Mockito.
 *
 * <p>关键性质:</p>
 * <ul>
 *   <li>determinism — 同 trace + 同 key 数 → 恒定选同一 key 索引</li>
 *   <li>remapRate — 增/删 key 时, 受影响的请求重映射率 ≈ 1/N (vs round-robin 的 100%)</li>
 * </ul>
 */
class KeySelectorHrwTest {

    @Test
    void determinism_sameTraceSameKey() {
        int keyCount = 5;
        for (int i = 0; i < 200; i++) {
            String trace = "trace-" + i;
            int idx1 = KeySelector.rendezvousSelect(keyCount, trace);
            int idx2 = KeySelector.rendezvousSelect(keyCount, trace);
            assertThat(idx1).isEqualTo(idx2);
        }
    }

    @Test
    void remapRate_addOneKey_aboutOneOverN() {
        int initialCount = 5;
        int extendedCount = 6;
        int retain = 0;
        int total = 200;
        for (int i = 0; i < total; i++) {
            String t = "trace-" + i;
            int before = KeySelector.rendezvousSelect(initialCount, t);
            int after = KeySelector.rendezvousSelect(extendedCount, t);
            if (before == after) retain++;
        }
        // 5/6 ≈ 83%, 允许 ±10% 浮动
        assertThat(retain).isBetween((int) (total * 0.65), (int) (total * 0.95));
    }

    @Test
    void remapRate_removeOneKey_aboutOneOverN() {
        // 删除最后一个 key: 期望大部分保留 (1/N 重映射)
        int initialCount = 6;
        int reducedCount = 5;
        int retain = 0;
        int total = 200;
        for (int i = 0; i < total; i++) {
            String t = "trace-" + i;
            int before = KeySelector.rendezvousSelect(initialCount, t);
            int after = KeySelector.rendezvousSelect(reducedCount, t);
            if (before == after) retain++;
        }
        assertThat(retain).isBetween((int) (total * 0.65), (int) (total * 0.95));
    }

    @Test
    void edgeCases_returnsZero_forSingleKey() {
        assertThat(KeySelector.rendezvousSelect(1, "any-trace")).isZero();
    }

    @Test
    void edgeCases_returnsMinusOne_forZero() {
        assertThat(KeySelector.rendezvousSelect(0, "any-trace")).isEqualTo(-1);
    }

    @Test
    void distribution_isReasonablyEven_acrossManyTraces() {
        int keyCount = 5;
        int total = 1000;
        List<Integer> counts = new ArrayList<>(keyCount);
        for (int i = 0; i < keyCount; i++) counts.add(0);
        for (int i = 0; i < total; i++) {
            int idx = KeySelector.rendezvousSelect(keyCount, "trace-" + i);
            counts.set(idx, counts.get(idx) + 1);
        }
        // 期望每个 key 拿 ~200 次 (1000/5), 允许 ±30% 浮动
        int ideal = total / keyCount;
        for (int c : counts) {
            assertThat(c).isBetween((int) (ideal * 0.7), (int) (ideal * 1.3));
        }
    }
}