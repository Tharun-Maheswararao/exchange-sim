package exsim.replayer;

import exsim.core.model.Output;
import exsim.core.model.Output.CancelRejected;
import exsim.core.model.Output.Cancelled;
import exsim.core.model.Output.Fill;
import exsim.core.model.Output.Rejected;
import exsim.core.model.Reject;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/** Thread-safe counters, the response log and paced latencies. */
final class Stats implements AutoCloseable {
    private final ConcurrentHashMap<String, LongAdder> counters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, LongAdder> executedShares = new ConcurrentHashMap<>();
    private final BufferedWriter responses;
    private long[] latencies = new long[1 << 16];
    private int latencyCount;

    private final BufferedWriter reportLog;

    Stats(Path outDir) throws IOException {
        responses = Files.newBufferedWriter(outDir.resolve("responses.csv"));
        responses.write("session,clOrdId,type,shard,offset,latencyNs\n");
        reportLog = Files.newBufferedWriter(outDir.resolve("reports.csv"));
        reportLog.write("session,shard,offset\n");
    }

    /** Every exec report a client accepted (after dropping repeats); used by verifier check 8. */
    synchronized void report(long session, int shard, long offset) {
        try {
            reportLog.write(session + "," + shard + "," + offset + "\n");
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    void count(String key) {
        counters.computeIfAbsent(key, k -> new LongAdder()).increment();
    }

    void onOutput(Output o) {
        String key = switch (o) {
            case Rejected r -> "Rejected." + r.reason();
            case CancelRejected r -> "CancelRejected." + r.reason();
            case Cancelled c -> "Cancelled." + c.reason();
            default -> o.getClass().getSimpleName();
        };
        count(key);
        if (o instanceof Fill f && f.aggressor()) {
            executedShares.computeIfAbsent(f.symbol(), k -> new LongAdder()).add(f.qty());
        }
        if (o instanceof CancelRejected r && r.reason() == Reject.UNKNOWN_ORDER) {
            count("divergence-events");
        }
    }

    synchronized void latency(long nanos) {
        if (latencyCount == latencies.length) {
            latencies = Arrays.copyOf(latencies, latencies.length * 2);
        }
        latencies[latencyCount++] = nanos;
    }

    synchronized void response(long session, long clOrdId, String type, int shard, long offset, long latencyNs) {
        try {
            responses.write(session + "," + clOrdId + "," + type + "," + shard + "," + offset + "," + latencyNs + "\n");
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    Map<String, Long> counters() {
        Map<String, Long> m = new TreeMap<>();
        counters.forEach((k, v) -> m.put(k, v.sum()));
        return m;
    }

    Map<String, Long> executedShares() {
        Map<String, Long> m = new TreeMap<>();
        executedShares.forEach((k, v) -> m.put(k, v.sum()));
        return m;
    }

    /** p50, p90, p99, p99.9, max in microseconds; empty if no samples. */
    synchronized double[] latencyPercentilesMicros() {
        if (latencyCount == 0) {
            return new double[0];
        }
        long[] sorted = Arrays.copyOf(latencies, latencyCount);
        Arrays.sort(sorted);
        double[] q = {0.50, 0.90, 0.99, 0.999};
        double[] r = new double[q.length + 1];
        for (int i = 0; i < q.length; i++) {
            r[i] = sorted[(int) Math.min(sorted.length - 1, Math.ceil(q[i] * sorted.length) - 1)] / 1000.0;
        }
        r[q.length] = sorted[sorted.length - 1] / 1000.0;
        return r;
    }

    synchronized int latencySamples() {
        return latencyCount;
    }

    @Override
    public synchronized void close() throws IOException {
        responses.close();
        reportLog.close();
    }
}
