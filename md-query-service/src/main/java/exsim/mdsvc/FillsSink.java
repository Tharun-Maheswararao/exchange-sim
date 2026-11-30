package exsim.mdsvc;

import exsim.core.model.Output.Fill;
import exsim.core.model.Side;
import exsim.protocol.ExecRecord;
import exsim.protocol.Topics;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Exactly-once fills sink (plan 9.2): fills and the next offset per partition are written
 * in one Postgres transaction; after any failure the sink reloads its offsets and seeks.
 */
@Component
public class FillsSink implements Runnable {
    static final String CONSUMER = "md-fills";
    private static final Logger log = LoggerFactory.getLogger(FillsSink.class);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final String bootstrap;
    private final int shards;
    private volatile boolean running = true;
    private volatile long fillsWritten;

    public FillsSink(JdbcTemplate jdbc, TransactionTemplate tx, @Value("${exsim.bootstrap}") String bootstrap,
                     @Value("${exsim.shards}") int shards) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.bootstrap = bootstrap;
        this.shards = shards;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        Thread t = new Thread(this, "fills-sink");
        t.setDaemon(true);
        t.start();
    }

    long fillsWritten() {
        return fillsWritten;
    }

    static String fillId(int shard, long srcOffset, Fill f) {
        return shard + "/" + srcOffset + "/" + f.matchSeq() + "/" + (f.aggressor() ? "A" : "P");
    }

    @Override
    public void run() {
        while (running) {
            try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props())) {
                List<TopicPartition> tps = new ArrayList<>();
                for (int s = 0; s < shards; s++) {
                    tps.add(new TopicPartition(Topics.EXEC_REPORTS, s));
                }
                consumer.assign(tps);
                Map<Integer, Long> stored = new HashMap<>();
                jdbc.query("SELECT topic_partition, next_offset FROM sink_offsets WHERE consumer = ?",
                        rs -> {
                            stored.put(rs.getInt(1), rs.getLong(2));
                        }, CONSUMER);
                for (TopicPartition tp : tps) {
                    consumer.seek(tp, stored.getOrDefault(tp.partition(), 0L));
                }
                log.info("fills sink resuming at {}", stored);
                while (running) {
                    ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofMillis(200));
                    if (!records.isEmpty()) {
                        write(records);
                    }
                }
            } catch (RuntimeException e) {
                log.warn("fills sink restarting after: {}", e.toString());
                try {
                    Thread.sleep(1_000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private void write(ConsumerRecords<byte[], byte[]> records) {
        List<Object[]> rows = new ArrayList<>();
        Map<Integer, Long> next = new HashMap<>();
        for (ConsumerRecord<byte[], byte[]> r : records) {
            if (ExecRecord.decode(r.value()) instanceof ExecRecord.Report rep && rep.output() instanceof Fill f) {
                rows.add(new Object[] {fillId(r.partition(), rep.srcOffset(), f), r.partition(), rep.srcOffset(),
                        f.matchSeq(), f.aggressor(), f.sessionId(), f.orderId(), f.symbol(),
                        f.side() == Side.BUY ? "B" : "S", f.price(), f.qty()});
            }
            next.put(r.partition(), r.offset() + 1);
        }
        tx.executeWithoutResult(status -> {
            if (!rows.isEmpty()) {
                jdbc.batchUpdate("""
                        INSERT INTO fills (fill_id, shard, src_offset, match_seq, aggressor, session, order_id, symbol,
                                           side, price, qty)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""", rows);
            }
            for (Map.Entry<Integer, Long> e : next.entrySet()) {
                jdbc.update("""
                        INSERT INTO sink_offsets (consumer, topic_partition, next_offset) VALUES (?, ?, ?)
                        ON CONFLICT (consumer, topic_partition) DO UPDATE SET next_offset = EXCLUDED.next_offset""",
                        CONSUMER, e.getKey(), e.getValue());
            }
        });
        fillsWritten += rows.size();
    }

    private Properties props() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "2000");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return p;
    }

    @PreDestroy
    public void stop() {
        running = false;
    }
}
