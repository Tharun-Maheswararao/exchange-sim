package exsim.gateway;

import exsim.protocol.Topics;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One idempotent producer per gateway: every session's orders go through this single
 * FIFO path, so per-session order within a partition is preserved (retries included,
 * with at most 5 in-flight requests).
 */
final class KafkaOrderLog implements OrderLog {
    private static final Logger log = LoggerFactory.getLogger(KafkaOrderLog.class);
    private final KafkaProducer<byte[], byte[]> producer;

    KafkaOrderLog(String bootstrap) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "1");
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "20");
        p.put(ProducerConfig.BUFFER_MEMORY_CONFIG, Integer.toString(32 * 1024 * 1024));
        // Must be >= linger.ms + request.timeout.ms (30 s default).
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "45000");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        producer = new KafkaProducer<>(p);
    }

    /** Loads topic metadata so the first orders don't hit the short max.block.ms. */
    void warmUp(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            try {
                int partitions = producer.partitionsFor(Topics.ORDERS).size();
                log.info("orders topic has {} partitions", partitions);
                return;
            } catch (TimeoutException e) {
                if (System.nanoTime() > deadline) {
                    throw e;
                }
            }
        }
    }

    @Override
    public void append(int shard, long sessionId, byte[] value, long gatewayNs, Runnable onFailure) {
        RecordHeaders headers = new RecordHeaders();
        headers.add(Topics.HDR_GATEWAY_NS, ByteBuffer.allocate(8).putLong(gatewayNs).array());
        ProducerRecord<byte[], byte[]> rec = new ProducerRecord<>(Topics.ORDERS, shard,
                ByteBuffer.allocate(8).putLong(sessionId).array(), value, headers);
        try {
            producer.send(rec, (meta, ex) -> {
                if (ex != null) {
                    log.warn("append failed for session {}: {}", sessionId, ex.toString());
                    onFailure.run();
                } else {
                    StageLatency.GLOBAL.record(StageLatency.Stage.APPEND_ACK, StageLatency.epochNanos() - gatewayNs);
                }
            });
        } catch (TimeoutException e) { // includes BufferExhaustedException
            throw new BusyException(e);
        }
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }
}
