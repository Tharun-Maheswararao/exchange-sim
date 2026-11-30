package exsim.gateway;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import exsim.gateway.StageLatency.Stage;
import org.junit.jupiter.api.Test;

class StageLatencyTest {

    private static final long MS = 1_000_000L;

    @Test
    void splitsOneResponseIntoStages() {
        StageLatency s = new StageLatency();
        long gw = 1_000 * MS;
        // receive -> poll 3 ms -> match 1 ms -> consume 10 ms -> flush 2 ms
        s.recordResponse(gw, gw + 3 * MS, gw + 4 * MS, gw + 14 * MS, gw + 16 * MS);
        assertEquals(3.0, s.percentileMs(Stage.GATEWAY_TO_POLL, 50), 0.01);
        assertEquals(1.0, s.percentileMs(Stage.POLL_TO_MATCH, 50), 0.01);
        assertEquals(10.0, s.percentileMs(Stage.MATCH_TO_CONSUME, 50), 0.01);
        assertEquals(2.0, s.percentileMs(Stage.CONSUME_TO_FLUSH, 50), 0.01);
        assertEquals(16.0, s.percentileMs(Stage.INTERNAL_TOTAL, 50), 0.02);
    }

    @Test
    void missingPollHeaderSkipsOnlyTheStagesThatNeedIt() {
        StageLatency s = new StageLatency();
        s.recordResponse(1_000 * MS, 0, 1_004 * MS, 1_014 * MS, 1_016 * MS);
        assertEquals(0, s.count(Stage.GATEWAY_TO_POLL));
        assertEquals(1, s.count(Stage.MATCH_TO_CONSUME));
        s.recordResponse(0, 0, 0, 1, 2); // no headers at all: nothing recorded
        assertEquals(1, s.count(Stage.INTERNAL_TOTAL));
    }

    @Test
    void negativeDurationsFromClockSkewAreDropped() {
        StageLatency s = new StageLatency();
        s.record(Stage.APPEND_ACK, -5 * MS);
        assertEquals(0, s.count(Stage.APPEND_ACK));
    }

    @Test
    void prometheusBucketsAreCumulative() {
        StageLatency s = new StageLatency();
        s.record(Stage.APPEND_ACK, 3 * MS);   // falls in le=0.005
        s.record(Stage.APPEND_ACK, 300 * MS); // falls in le=0.5
        String text = s.prometheus("gw-test");
        assertTrue(text.contains("gateway_stage_seconds_bucket{gateway=\"gw-test\",stage=\"append_ack\",le=\"0.002\"} 0"));
        assertTrue(text.contains("gateway_stage_seconds_bucket{gateway=\"gw-test\",stage=\"append_ack\",le=\"0.005\"} 1"));
        assertTrue(text.contains("gateway_stage_seconds_bucket{gateway=\"gw-test\",stage=\"append_ack\",le=\"0.5\"} 2"));
        assertTrue(text.contains("gateway_stage_seconds_count{gateway=\"gw-test\",stage=\"append_ack\"} 2"));
    }
}
