package exsim.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Boundary tests for promotion step 4 (plan 5.3) plus the buffer and chain history. */
class PromotionTest {
    private static final long C = 100;

    private static List<ShardProcessor.Entry> entries(long from, long to) {
        List<ShardProcessor.Entry> list = new ArrayList<>();
        for (long o = from; o <= to; o++) {
            list.add(new ShardProcessor.Entry(o, List.of(), o * 31));
        }
        return list;
    }

    private static List<Long> offsets(Promotion.Plan plan) {
        return plan.toPublish().stream().map(ShardProcessor.Entry::srcOffset).toList();
    }

    @Test
    void behindByFive_catchesUpDiscarding() {
        Promotion.Plan plan = Promotion.plan(C, C - 5, entries(C - 20, C - 5));
        assertEquals(List.of(), offsets(plan));
        assertEquals(C, plan.resumeAt(), "apply C-4..C-1 discarding, publish from C");
    }

    @Test
    void exactlyCaughtUp_nothingToPublishOrDiscard() {
        Promotion.Plan plan = Promotion.plan(C, C - 1, entries(C - 3, C - 1));
        assertEquals(List.of(), offsets(plan));
        assertEquals(C, plan.resumeAt());
    }

    @Test
    void oneAhead_publishesExactlyOffsetC() {
        Promotion.Plan plan = Promotion.plan(C, C, entries(C - 2, C));
        assertEquals(List.of(C), offsets(plan));
        assertEquals(C + 1, plan.resumeAt());
    }

    @Test
    void sixAhead_publishesCThroughCPlusFive() {
        Promotion.Plan plan = Promotion.plan(C, C + 5, entries(C - 10, C + 5));
        assertEquals(List.of(C, C + 1, C + 2, C + 3, C + 4, C + 5), offsets(plan));
        assertEquals(C + 6, plan.resumeAt());
    }

    @Test
    void bufferTrimsAndKeepsOrder() {
        StandbyBuffer b = new StandbyBuffer(10);
        entries(1, 8).forEach(b::add);
        b.trimTo(5);
        assertEquals(List.of(6L, 7L, 8L), b.snapshot().stream().map(ShardProcessor.Entry::srcOffset).toList());
        assertEquals(8, b.lastOffset());
        assertThrows(IllegalArgumentException.class, () -> b.add(new ShardProcessor.Entry(8, List.of(), 0)));
        entries(9, 15).forEach(b::add);
        assertTrue(b.full());
    }

    @Test
    void chainHistoryRingFindsRecentOffsetsWithGaps() {
        ChainHistory h = new ChainHistory(4);
        long[] offs = {3, 4, 7, 9, 12, 13};
        for (long o : offs) {
            h.put(o, o * 10);
        }
        assertNull(h.get(3), "evicted");
        assertNull(h.get(4), "evicted");
        assertEquals(70L, h.get(7));
        assertEquals(130L, h.get(13));
        assertNull(h.get(8), "gap");
        assertEquals(4, h.size());
    }
}
