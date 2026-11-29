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
 * Turns {@code orders} records into output records for one shard. Pure apart from the
 * telemetry header: no Kafka I/O, so it is unit-testable and shared by primary and
 * (from Week 3) standby.
 */
public final class ShardProcessor {
    private final int shard;
    private final MatchingEngine engine;

    public ShardProcessor(int shard) {
        this.shard = shard;
        this.engine = new MatchingEngine(shard);
    }

    public MatchingEngine engine() {
        return engine;
    }

    /** Applies a record whose outputs were already published (catch-up after restart). */
    public void replay(ConsumerRecord<byte[], byte[]> record) {
        engine.apply(record.offset(), EventCodec.decode(record.value()));
    }

    /**
     * Applies a batch and returns the records to publish in one transaction: every output,
     * routed by topic, followed by a chain checkpoint on {@code exec-reports}.
     */
    public List<ProducerRecord<byte[], byte[]>> process(List<ConsumerRecord<byte[], byte[]>> batch) {
        List<ProducerRecord<byte[], byte[]>> out = new ArrayList<>(batch.size() * 4 + 1);
        long engineNs = epochNanos();
        for (ConsumerRecord<byte[], byte[]> rec : batch) {
            InputEvent event = EventCodec.decode(rec.value());
            List<Output> outputs = engine.apply(rec.offset(), event);
            Header gw = rec.headers().lastHeader(Topics.HDR_GATEWAY_NS);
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
        }
        if (!batch.isEmpty()) {
            long last = batch.get(batch.size() - 1).offset();
            out.add(record(Topics.EXEC_REPORTS, null, new ExecRecord.Checkpoint(last, engine.chainValue()).encode(),
                    null, engineNs));
        }
        return out;
    }

    private ProducerRecord<byte[], byte[]> record(String topic, byte[] key, byte[] value, Header gw, long engineNs) {
        RecordHeaders headers = new RecordHeaders();
        if (gw != null) {
            headers.add(gw);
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
