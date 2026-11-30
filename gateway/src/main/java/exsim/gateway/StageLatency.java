package exsim.gateway;

import java.time.Instant;
import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;
import org.HdrHistogram.Histogram;

/**
 * Per-stage latency of each client request, from the timestamps carried in Kafka headers
 * (plan section 15). Every stage is measured on the clocks of the containers involved;
 * on one host they share a clock, across hosts they assume chrony-synced clocks.
 *
 * <pre>
 *   gateway receive ─ append_ack ─▶ Kafka acked the order          (gateway producer callback)
 *   gateway receive ─ gateway_to_poll ─▶ engine polled the order    (poll-ns header)
 *   engine poll ───── poll_to_match ───▶ engine matched it          (eng-ns header)
 *   engine match ──── match_to_consume ▶ gateway consumed the report (transaction commit + fetch)
 *   gateway consume ─ consume_to_flush ▶ report flushed to the client socket
 *   gateway receive ─ internal_total ──▶ report flushed            (the plan's L2 latency)
 * </pre>
 *
 * The last five are recorded once per request, on its direct response.
 */
final class StageLatency {

    enum Stage {
        APPEND_ACK, GATEWAY_TO_POLL, POLL_TO_MATCH, MATCH_TO_CONSUME, CONSUME_TO_FLUSH, INTERNAL_TOTAL;

        String label() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /** One per process: the order log and the report router both record into it. */
    static final StageLatency GLOBAL = new StageLatency();

    private static final long MAX_MICROS = 3_600_000_000L;
    /** Prometheus histogram bucket bounds, seconds. */
    private static final double[] BUCKETS = {0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10};

    private final Map<Stage, Histogram> histograms = new EnumMap<>(Stage.class);

    StageLatency() {
        for (Stage s : Stage.values()) {
            histograms.put(s, new Histogram(MAX_MICROS, 3));
        }
    }

    static long epochNanos() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000_000L + now.getNano();
    }

    /** Records a duration in nanoseconds; negative values (clock skew) are dropped. */
    synchronized void record(Stage stage, long nanos) {
        if (nanos >= 0) {
            histograms.get(stage).recordValue(Math.min(Math.max(nanos / 1000, 1), MAX_MICROS));
        }
    }

    /** Records the per-request stages of one direct response. Zero means "header missing". */
    synchronized void recordResponse(long gatewayNs, long pollNs, long engineNs, long consumeNs, long flushNs) {
        if (gatewayNs <= 0 || engineNs <= 0) {
            return;
        }
        if (pollNs > 0) {
            record(Stage.GATEWAY_TO_POLL, pollNs - gatewayNs);
            record(Stage.POLL_TO_MATCH, engineNs - pollNs);
        }
        record(Stage.MATCH_TO_CONSUME, consumeNs - engineNs);
        record(Stage.CONSUME_TO_FLUSH, flushNs - consumeNs);
        record(Stage.INTERNAL_TOTAL, flushNs - gatewayNs);
    }

    synchronized long count(Stage stage) {
        return histograms.get(stage).getTotalCount();
    }

    /** Percentile in milliseconds. */
    synchronized double percentileMs(Stage stage, double p) {
        return histograms.get(stage).getValueAtPercentile(p) / 1000.0;
    }

    /** Prometheus histograms: gateway_stage_seconds{stage=...}. */
    synchronized String prometheus(String gatewayId) {
        StringBuilder b = new StringBuilder("# TYPE gateway_stage_seconds histogram\n");
        for (Stage s : Stage.values()) {
            Histogram h = histograms.get(s);
            String l = "gateway=\"" + gatewayId + "\",stage=\"" + s.label() + "\"";
            for (double le : BUCKETS) {
                long n = h.getTotalCount() == 0 ? 0 : h.getCountBetweenValues(0, (long) (le * 1_000_000));
                b.append(String.format(Locale.ROOT, "gateway_stage_seconds_bucket{%s,le=\"%s\"} %d%n", l, le, n));
            }
            b.append(String.format(Locale.ROOT, "gateway_stage_seconds_bucket{%s,le=\"+Inf\"} %d%n", l, h.getTotalCount()));
            b.append(String.format(Locale.ROOT, "gateway_stage_seconds_sum{%s} %.6f%n", l,
                    h.getMean() * h.getTotalCount() / 1_000_000.0));
            b.append(String.format(Locale.ROOT, "gateway_stage_seconds_count{%s} %d%n", l, h.getTotalCount()));
        }
        return b.toString();
    }

    /** Exact percentiles per stage, milliseconds: {"stage":{"count":..,"p50":..,...},...}. */
    synchronized String json() {
        StringBuilder b = new StringBuilder("{");
        boolean first = true;
        for (Stage s : Stage.values()) {
            Histogram h = histograms.get(s);
            b.append(first ? "" : ",").append(String.format(Locale.ROOT,
                    "\"%s\":{\"count\":%d,\"p50\":%.3f,\"p90\":%.3f,\"p99\":%.3f,\"p999\":%.3f,\"max\":%.3f}",
                    s.label(), h.getTotalCount(), h.getValueAtPercentile(50) / 1000.0,
                    h.getValueAtPercentile(90) / 1000.0, h.getValueAtPercentile(99) / 1000.0,
                    h.getValueAtPercentile(99.9) / 1000.0, h.getMaxValue() / 1000.0));
            first = false;
        }
        return b.append('}').toString();
    }
}
