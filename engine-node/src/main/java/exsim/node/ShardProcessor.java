package exsim.node;

import exsim.core.MatchingEngine;
import exsim.core.model.InputEvent;
import exsim.core.model.Output;
import exsim.protocol.EventCodec;
import exsim.protocol.ExecRecord;
import exsim.protocol.OutputCodec;
import exsim.protocol.Topics;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;

/**
 * Turns {@code orders} records into output records for one shard. No Kafka I/O, so it is
 * unit-testable and shared by both roles. Every applied offset's chain value is kept in
 * {@link ChainHistory} for checkpoint comparison.
 */
public final class ShardProcessor {

    /** Outputs of one input offset, and the chain value after it. */
    public record Entry(long srcOffset, List<ProducerRecord<byte[], byte[]>> records, long chain) {
    }

    private final int shard;
    private final MatchingEngine engine;
    private final ChainHistory history = new ChainHistory(1 << 18);
    /** The book digests this node computed at its last EndOfDay (null before any). */
    private volatile Output.BookDigest endOfDayDigest;
    /** When the batch being applied was polled (epoch ns); 0 if unknown. Telemetry only. */
    private long polledNs;

    public ShardProcessor(int shard) {
        this(shard, new MatchingEngine(shard));
    }

    /** Continues from a restored engine (cold restart from a snapshot). */
    public ShardProcessor(int shard, MatchingEngine engine) {
        this.shard = shard;
        this.engine = engine;
    }

    public MatchingEngine engine() {
        return engine;
    }

    public ChainHistory history() {
        return history;
    }

    /** Records when the next records were polled from Kafka (stage latency header). */
    public void polledAt(long epochNanos) {
        polledNs = epochNanos;
    }

    /** The per-symbol book digests from this node's own last EndOfDay, or null. */
    public Output.BookDigest endOfDayDigest() {
        return endOfDayDigest;
    }

    /** Applies a record whose outputs were already published. */
    public void replay(ConsumerRecord<byte[], byte[]> record) {
        remember(engine.apply(record.offset(), EventCodec.decode(record.value())));
        history.put(record.offset(), engine.chainValue());
    }

    private void remember(List<Output> outputs) {
        for (Output o : outputs) {
            if (o instanceof Output.BookDigest d) {
                endOfDayDigest = d;
            }
        }
    }

    /** Applies a record and returns its output records, routed by topic. */
    public Entry apply(ConsumerRecord<byte[], byte[]> rec) {
        InputEvent event = EventCodec.decode(rec.value());
        List<Output> outputs = engine.apply(rec.offset(), event);
        remember(outputs);
        history.put(rec.offset(), engine.chainValue());
        Header gw = rec.headers().lastHeader(Topics.HDR_GATEWAY_NS);
        long engineNs = epochNanos();
        List<ProducerRecord<byte[], byte[]>> out = new ArrayList<>(outputs.size() + 1);
        for (Output o : outputs) {
            byte[] value = new ExecRecord.Report(rec.offset(), o).encode();
            if (OutputCodec.isExecReport(o)) {
                long session = OutputCodec.sessionOf(o);
                out.add(record(Topics.EXEC_REPORTS, session >= 0 ? longBytes(session) : null, value, gw, engineNs));
            }
            if (OutputCodec.isMarketData(o)) {
                out.add(record(Topics.MD_UPDATES, null, value, gw, engineNs));
            }
        }
        return new Entry(rec.offset(), out, engine.chainValue());
    }

    /** Chain checkpoint record: the last record of every primary transaction. */
    public ProducerRecord<byte[], byte[]> checkpoint(long srcOffset, long chain) {
        return record(Topics.EXEC_REPORTS, null, new ExecRecord.Checkpoint(srcOffset, chain).encode(), null,
                epochNanos());
    }

    /** Applies a batch and returns all records for one transaction, checkpoint last. */
    public List<ProducerRecord<byte[], byte[]>> process(List<ConsumerRecord<byte[], byte[]>> batch) {
        List<ProducerRecord<byte[], byte[]>> out = new ArrayList<>();
        Entry last = null;
        for (ConsumerRecord<byte[], byte[]> rec : batch) {
            last = apply(rec);
            out.addAll(last.records());
        }
        if (last != null) {
            out.add(checkpoint(last.srcOffset(), last.chain()));
        }
        return out;
    }

    private ProducerRecord<byte[], byte[]> record(String topic, byte[] key, byte[] value, Header gw, long engineNs) {
        RecordHeaders headers = new RecordHeaders();
        if (gw != null) {
            headers.add(gw);
        }
        if (polledNs > 0) {
            headers.add(Topics.HDR_POLL_NS, longBytes(polledNs));
        }
        headers.add(Topics.HDR_ENGINE_NS, longBytes(engineNs));
        return new ProducerRecord<>(topic, shard, key, value, headers);
    }

    static byte[] longBytes(long v) {
        return ByteBuffer.allocate(8).putLong(v).array();
    }

    static long epochNanos() {
        java.time.Instant now = java.time.Instant.now();
        return now.getEpochSecond() * 1_000_000_000L + now.getNano();
    }
}
