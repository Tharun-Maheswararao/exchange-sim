package exsim.node;

import exsim.protocol.Topics;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Engine process for one shard, primary role only (Week 2). Consumes its {@code orders}
 * partition and publishes outputs plus a chain checkpoint and the consumed offset in one
 * Kafka transaction per batch.
 *
 * <p>Restart recovery without snapshots: rebuild state by replaying the partition from the
 * beginning, discarding outputs below the committed offset C (already published), then
 * continue from C. Failover and fencing rules arrive in Week 3.
 */
public final class EngineNode {
    private static final Logger log = LoggerFactory.getLogger(EngineNode.class);

    private final int shard;
    private final String bootstrap;
    private final int batchMaxRecords;
    private final Duration pollTimeout;
    private final AtomicBoolean running = new AtomicBoolean(true);

    EngineNode(int shard, String bootstrap, int batchMaxRecords, int batchMaxMillis) {
        this.shard = shard;
        this.bootstrap = bootstrap;
        this.batchMaxRecords = batchMaxRecords;
        this.pollTimeout = Duration.ofMillis(batchMaxMillis);
    }

    public static void main(String[] args) {
        int shard = Integer.parseInt(env("SHARD", "0"));
        EngineNode node = new EngineNode(shard, env("BOOTSTRAP", "localhost:19092"),
                Integer.parseInt(env("BATCH_MAX_RECORDS", "256")), Integer.parseInt(env("BATCH_MAX_MS", "2")));
        node.run();
    }

    static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? fallback : v;
    }

    String groupId() {
        return "engine-shard-" + shard;
    }

    void run() {
        TopicPartition tp = new TopicPartition(Topics.ORDERS, shard);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerProps());
             KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(producerProps())) {
            Thread main = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                running.set(false);
                consumer.wakeup();
                try {
                    main.join(5_000);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }));

            producer.initTransactions(); // fences any earlier producer for this shard
            consumer.assign(List.of(tp));
            OffsetAndMetadata committed = consumer.committed(Set.of(tp)).get(tp);
            long resumeAt = committed == null ? 0 : committed.offset();
            consumer.seekToBeginning(List.of(tp));
            log.info("shard {} starting: committed offset {}, rebuilding state from the beginning", shard, resumeAt);

            ShardProcessor processor = new ShardProcessor(shard);
            ConsumerGroupMetadata group = new ConsumerGroupMetadata(groupId());
            long processed = 0;
            long replayed = 0;
            long lastLog = System.nanoTime();
            List<ConsumerRecord<byte[], byte[]>> batch = new ArrayList<>(batchMaxRecords);

            while (running.get()) {
                ConsumerRecords<byte[], byte[]> records;
                try {
                    records = consumer.poll(pollTimeout);
                } catch (WakeupException e) {
                    break;
                }
                for (ConsumerRecord<byte[], byte[]> rec : records.records(tp)) {
                    if (rec.offset() < resumeAt) {
                        processor.replay(rec);
                        replayed++;
                        continue;
                    }
                    batch.add(rec);
                    if (batch.size() == batchMaxRecords) {
                        publish(producer, processor, batch, tp, group);
                        processed += batch.size();
                        batch.clear();
                    }
                }
                if (!batch.isEmpty()) {
                    publish(producer, processor, batch, tp, group);
                    processed += batch.size();
                    batch.clear();
                }
                if (System.nanoTime() - lastLog > 5_000_000_000L) {
                    long txns = txnCount - lastTxnCount;
                    log.info("shard {}: processed {}, replayed {}, last offset {}, chain {}; last 5 s: {} txns, "
                                    + "avg batch {}, avg commit {} ms", shard, processed, replayed,
                            processor.engine().lastOffset(), Long.toHexString(processor.engine().chainValue()), txns,
                            txns == 0 ? 0 : (txnRecords - lastTxnRecords) / txns,
                            txns == 0 ? 0 : String.format("%.1f", (txnNanos - lastTxnNanos) / 1e6 / txns));
                    lastTxnCount = txnCount;
                    lastTxnRecords = txnRecords;
                    lastTxnNanos = txnNanos;
                    lastLog = System.nanoTime();
                }
            }
            log.info("shard {} stopping: processed {}, last offset {}, chain {}", shard, processed,
                    processor.engine().lastOffset(), Long.toHexString(processor.engine().chainValue()));
        }
    }

    private void publish(KafkaProducer<byte[], byte[]> producer, ShardProcessor processor,
                         List<ConsumerRecord<byte[], byte[]>> batch, TopicPartition tp, ConsumerGroupMetadata group) {
        List<ProducerRecord<byte[], byte[]>> out = processor.process(batch);
        long next = batch.get(batch.size() - 1).offset() + 1;
        // Any failure here is fatal in Week 2: the process exits, restarts, and recovers from
        // the committed offset. An aborted or fenced transaction is never visible to
        // read_committed consumers.
        long t0 = System.nanoTime();
        producer.beginTransaction();
        for (ProducerRecord<byte[], byte[]> r : out) {
            producer.send(r);
        }
        producer.sendOffsetsToTransaction(Map.of(tp, new OffsetAndMetadata(next)), group);
        producer.commitTransaction();
        txnNanos += System.nanoTime() - t0;
        txnCount++;
        txnRecords += batch.size();
    }

    // Transaction timing for the progress log (main thread only).
    private long txnCount;
    private long txnRecords;
    private long txnNanos;
    private long lastTxnCount;
    private long lastTxnRecords;
    private long lastTxnNanos;

    private Properties consumerProps() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, groupId());
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Integer.toString(Math.max(batchMaxRecords, 500)));
        p.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "5");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return p;
    }

    private Properties producerProps() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, groupId());
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "0");
        p.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, "10000");
        // Back-to-back transactions: the next transaction's first request often meets
        // CONCURRENT_TRANSACTIONS while the previous commit's markers are still being
        // written. With the 100 ms default backoff that capped each shard near 8 commits/s.
        p.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, Integer.toString(Integer.parseInt(env("RETRY_BACKOFF_MS", "5"))));
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return p;
    }
}
