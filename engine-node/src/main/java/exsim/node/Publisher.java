package exsim.node;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The shard's transactional producer ({@code transactional.id = engine-shard-n}). Only the
 * lease holder ever creates one; {@link #init()} fences every older producer for the shard
 * and aborts any transaction it left open. A fenced publisher is never reused.
 */
final class Publisher implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(Publisher.class);
    static final String PAUSE_HOOK = "pause-before-commit";
    /**
     * In a transaction larger than this, the publisher flushes and renews the lease after
     * every this many records. EndOfDay on a busy shard is one input event with one output
     * record per resting order (about 225k in the chaos runs): sent in one go, its commit
     * outlasts the lease and causes a needless failover.
     */
    static final int LEASE_CHECK_RECORDS = 8192;

    private final KafkaProducer<byte[], byte[]> producer;
    private final TopicPartition ordersPartition;
    private final ConsumerGroupMetadata group;
    private final Path chaosDir;

    Publisher(Properties props, TopicPartition ordersPartition, ConsumerGroupMetadata group, Path chaosDir) {
        this.producer = new KafkaProducer<>(props);
        this.ordersPartition = ordersPartition;
        this.group = group;
        this.chaosDir = chaosDir;
    }

    void init() {
        producer.initTransactions();
    }

    /**
     * Publishes outputs, the checkpoint and the consumed offset in one transaction.
     * {@code keepLease} is called between chunks of a large transaction, after the chunk
     * is flushed; it renews the lease if due and returns false if the lease is gone, in
     * which case the transaction is aborted and nothing is committed.
     */
    void publish(List<ShardProcessor.Entry> entries, ProducerRecord<byte[], byte[]> checkpoint, long nextOffset,
                 BooleanSupplier keepLease) {
        producer.beginTransaction();
        int sinceCheck = 0;
        for (ShardProcessor.Entry e : entries) {
            for (ProducerRecord<byte[], byte[]> r : e.records()) {
                producer.send(r);
                if (++sinceCheck == LEASE_CHECK_RECORDS) {
                    sinceCheck = 0;
                    producer.flush();
                    if (!keepLease.getAsBoolean()) {
                        producer.abortTransaction();
                        throw new LeaseLostException();
                    }
                }
            }
        }
        producer.send(checkpoint);
        pauseIfRequested();
        producer.sendOffsetsToTransaction(Map.of(ordersPartition, new OffsetAndMetadata(nextOffset)), group);
        producer.commitTransaction();
    }

    /** The lease was lost in the middle of a transaction, which was aborted. */
    static final class LeaseLostException extends KafkaException {
        private static final long serialVersionUID = 1L;

        LeaseLostException() {
            super("lease lost during a large transaction; aborted");
        }
    }

    /**
     * Chaos test hook: if {@code <chaosDir>/pause-before-commit} exists, delete it and sleep
     * for the number of milliseconds it contains, after sending and before committing. This
     * reliably leaves an open transaction for the next primary to abort.
     */
    private void pauseIfRequested() {
        Path hook = chaosDir.resolve(PAUSE_HOOK);
        if (!Files.exists(hook)) {
            return;
        }
        long millis = 10_000;
        try {
            String content = Files.readString(hook).trim();
            if (!content.isEmpty()) {
                millis = Long.parseLong(content);
            }
            Files.deleteIfExists(hook);
        } catch (IOException | NumberFormatException e) {
            log.warn("chaos hook unreadable: {}", e.toString());
        }
        log.warn("chaos: pausing {} ms with a transaction open", millis);
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static boolean isFenced(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof ProducerFencedException || c instanceof InvalidProducerEpochException) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void close() {
        try {
            producer.close(Duration.ZERO);
        } catch (RuntimeException e) {
            log.debug("producer close: {}", e.toString());
        }
    }
}
