package exsim.risksvc;

import exsim.core.model.Output;
import exsim.core.model.Output.Accepted;
import exsim.core.model.Output.Cancelled;
import exsim.core.model.Output.Fill;
import exsim.core.model.Output.Replaced;
import exsim.core.model.Side;
import exsim.protocol.ExecRecord;
import exsim.protocol.OutputCodec;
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
 * Exactly-once positions sink (plan 8.3). Each poll's records are applied to
 * {@code positions} and {@code open_orders}, and the next offset per partition is stored in
 * {@code sink_offsets}, all in one Postgres transaction. After any failure (crash, Postgres
 * outage) the sink reloads its offsets from the database and seeks there, so a batch is
 * applied either once or not at all. Accounts equal sessions (one account per session).
 */
@Component
public class PositionsSink implements Runnable {
    static final String CONSUMER = "risk-positions";
    private static final Logger log = LoggerFactory.getLogger(PositionsSink.class);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final String bootstrap;
    private final int shards;
    private volatile boolean running = true;
    private volatile long applied;

    public PositionsSink(JdbcTemplate jdbc, TransactionTemplate tx, @Value("${exsim.bootstrap}") String bootstrap,
                         @Value("${exsim.shards}") int shards) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.bootstrap = bootstrap;
        this.shards = shards;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        Thread t = new Thread(this, "positions-sink");
        t.setDaemon(true);
        t.start();
    }

    long applied() {
        return applied;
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
                Map<Integer, Long> stored = loadOffsets();
                for (TopicPartition tp : tps) {
                    consumer.seek(tp, stored.getOrDefault(tp.partition(), 0L));
                }
                log.info("positions sink resuming at {}", stored);
                while (running) {
                    ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofMillis(200));
                    if (!records.isEmpty()) {
                        applyBatch(records);
                    }
                }
            } catch (RuntimeException e) {
                log.warn("positions sink restarting after: {}", e.toString());
                sleep(1_000);
            }
        }
    }

    private void applyBatch(ConsumerRecords<byte[], byte[]> records) {
        tx.executeWithoutResult(status -> {
            Map<Integer, Long> next = new HashMap<>();
            for (ConsumerRecord<byte[], byte[]> r : records) {
                if (ExecRecord.decode(r.value()) instanceof ExecRecord.Report rep) {
                    apply(rep.output());
                }
                next.put(r.partition(), r.offset() + 1);
            }
            for (Map.Entry<Integer, Long> e : next.entrySet()) {
                jdbc.update("""
                        INSERT INTO sink_offsets (consumer, topic_partition, next_offset) VALUES (?, ?, ?)
                        ON CONFLICT (consumer, topic_partition) DO UPDATE SET next_offset = EXCLUDED.next_offset""",
                        CONSUMER, e.getKey(), e.getValue());
            }
        });
        applied += records.count();
    }

    private void apply(Output o) {
        long account = OutputCodec.sessionOf(o);
        switch (o) {
            case Accepted a -> jdbc.update("""
                    INSERT INTO open_orders (order_id, account, symbol, side, price, leaves) VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT (order_id) DO NOTHING""",
                    a.orderId(), account, a.symbol(), side(a.side()), a.price(), a.qty());
            case Fill f -> {
                jdbc.update("""
                        INSERT INTO positions (account, symbol, qty) VALUES (?, ?, ?)
                        ON CONFLICT (account, symbol) DO UPDATE SET qty = positions.qty + EXCLUDED.qty""",
                        account, f.symbol(), f.side() == Side.BUY ? f.qty() : -f.qty());
                if (f.leavesQty() == 0) {
                    jdbc.update("DELETE FROM open_orders WHERE order_id = ?", f.orderId());
                } else {
                    jdbc.update("UPDATE open_orders SET leaves = ? WHERE order_id = ?", f.leavesQty(), f.orderId());
                }
            }
            case Cancelled c -> jdbc.update("DELETE FROM open_orders WHERE order_id = ?", c.orderId());
            case Replaced r -> jdbc.update("UPDATE open_orders SET price = ?, leaves = ? WHERE order_id = ?",
                    r.price(), r.leavesQty(), r.orderId());
            default -> {
                // rejects, duplicates, cancel rejects, digests: no position change
            }
        }
    }

    private static String side(Side s) {
        return s == Side.BUY ? "B" : "S";
    }

    private Map<Integer, Long> loadOffsets() {
        Map<Integer, Long> m = new HashMap<>();
        jdbc.query("SELECT topic_partition, next_offset FROM sink_offsets WHERE consumer = ?",
                rs -> {
                    m.put(rs.getInt(1), rs.getLong(2));
                }, CONSUMER);
        return m;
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

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @PreDestroy
    public void stop() {
        running = false;
    }
}
