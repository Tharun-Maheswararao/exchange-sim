package exsim.node;

import exsim.core.model.Output.BookDigest;
import exsim.core.model.SymbolDigest;
import java.util.Locale;

/** Point-in-time view of an engine node, served on /status (JSON) and /metrics (Prometheus). */
record Status(int shard, String node, String role, boolean leaseHeld, long lastOffset, long chain, long stateDigest,
              long publishedUpTo, long lag, int buffer, long divergence, long checkpointsVerified,
              long checkpointsUnverifiable, long promotions, long stepDowns, long fenced, long lastPromotionEpochMs,
              long txns, double avgCommitMs, long restoredFrom, long recoveryMs, long snapshotsWritten,
              BookDigest endOfDayDigest) {

    String toJson() {
        return String.format(Locale.ROOT,
                "{\"shard\":%d,\"node\":\"%s\",\"role\":\"%s\",\"leaseHeld\":%b,\"lastOffset\":%d,"
                        + "\"chain\":\"%016x\",\"stateDigest\":\"%016x\",\"publishedUpTo\":%d,\"lag\":%d,\"buffer\":%d,"
                        + "\"divergence\":%d,\"checkpointsVerified\":%d,\"checkpointsUnverifiable\":%d,"
                        + "\"promotions\":%d,\"stepDowns\":%d,\"fenced\":%d,\"lastPromotionEpochMs\":%d,"
                        + "\"txns\":%d,\"avgCommitMs\":%.2f,\"restoredFrom\":%d,\"recoveryMs\":%d,"
                        + "\"snapshotsWritten\":%d}",
                shard, node, role, leaseHeld, lastOffset, chain, stateDigest, publishedUpTo, lag, buffer, divergence,
                checkpointsVerified, checkpointsUnverifiable, promotions, stepDowns, fenced, lastPromotionEpochMs, txns,
                avgCommitMs, restoredFrom, recoveryMs, snapshotsWritten);
    }

    /**
     * This node's own EndOfDay book digests, for verifier check 7:
     * {"shard":0,"node":"..","endOfDay":true,"shardDigest":"..","symbols":{"AAPL":"..",...}}.
     */
    String toDigestsJson() {
        StringBuilder b = new StringBuilder(String.format(Locale.ROOT, "{\"shard\":%d,\"node\":\"%s\",\"endOfDay\":%b",
                shard, node, endOfDayDigest != null));
        if (endOfDayDigest != null) {
            b.append(String.format(Locale.ROOT, ",\"shardDigest\":\"%016x\",\"symbols\":{", endOfDayDigest.shardDigest()));
            boolean first = true;
            for (SymbolDigest d : endOfDayDigest.symbols()) {
                b.append(first ? "" : ",").append(String.format(Locale.ROOT, "\"%s\":\"%016x\"", d.symbol(), d.digest()));
                first = false;
            }
            b.append('}');
        }
        return b.append('}').toString();
    }

    String toPrometheus() {
        String l = String.format("{shard=\"%d\",node=\"%s\"}", shard, node);
        StringBuilder b = new StringBuilder();
        metric(b, "engine_is_primary", l, "PRIMARY".equals(role) ? 1 : 0);
        metric(b, "engine_last_offset", l, lastOffset);
        metric(b, "engine_published_up_to", l, publishedUpTo);
        metric(b, "engine_consumer_lag", l, lag);
        metric(b, "engine_standby_buffer_entries", l, buffer);
        metric(b, "engine_hash_divergence_total", l, divergence);
        metric(b, "engine_checkpoints_verified_total", l, checkpointsVerified);
        metric(b, "engine_promotions_total", l, promotions);
        metric(b, "engine_step_downs_total", l, stepDowns);
        metric(b, "engine_fenced_total", l, fenced);
        metric(b, "engine_transactions_total", l, txns);
        metric(b, "engine_snapshots_written_total", l, snapshotsWritten);
        metric(b, "engine_recovery_ms", l, recoveryMs);
        metric(b, "engine_lease_held", l, leaseHeld ? 1 : 0);
        b.append("engine_avg_commit_ms").append(l).append(' ').append(String.format(Locale.ROOT, "%.3f", avgCommitMs))
                .append('\n');
        b.append("engine_avg_commit_ms").append(l).append(' ').append(String.format(Locale.ROOT, "%.3f", avgCommitMs))
                .append('\n');
        return b.toString();
    }

    private static void metric(StringBuilder b, String name, String labels, long value) {
        b.append(name).append(labels).append(' ').append(value).append('\n');
    }
}
