package exsim.gateway;

import exsim.protocol.RiskLimits;
import exsim.protocol.Topics;
import exsim.risk.RiskBook;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads the compacted {@code risk-limits} topic from the beginning and keeps the risk book's
 * limits current. A kill switch reaches every gateway within one poll.
 */
final class LimitsConsumer implements Runnable {
    private static final Logger log = LoggerFactory.getLogger(LimitsConsumer.class);

    private final String bootstrap;
    private final RiskBook risk;
    private final CountDownLatch caughtUp = new CountDownLatch(1);
    private volatile boolean running = true;

    LimitsConsumer(String bootstrap, RiskBook risk) {
        this.bootstrap = bootstrap;
        this.risk = risk;
    }

    boolean awaitCaughtUp(Duration timeout) throws InterruptedException {
        return caughtUp.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    void stop() {
        running = false;
    }

    @Override
    public void run() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        TopicPartition tp = new TopicPartition(Topics.RISK_LIMITS, 0);
        try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(p)) {
            c.assign(List.of(tp));
            c.seekToBeginning(List.of(tp));
            long end = c.endOffsets(List.of(tp)).get(tp);
            long applied = 0;
            if (end == 0) {
                caughtUp.countDown();
            }
            while (running) {
                for (ConsumerRecord<byte[], byte[]> r : c.poll(Duration.ofMillis(100))) {
                    if (r.key() != null && r.value() != null) {
                        long account = RiskLimits.account(r.key());
                        RiskLimits l = RiskLimits.decode(r.value());
                        risk.setLimits(account, l);
                        applied++;
                        if (l.blocked()) {
                            log.warn("account {} is blocked (kill switch)", account);
                        }
                    }
                }
                if (caughtUp.getCount() > 0 && c.position(tp) >= end) {
                    log.info("risk limits loaded: {} records", applied);
                    caughtUp.countDown();
                }
            }
        } catch (RuntimeException e) {
            log.error("limits consumer stopped: {}", e.toString());
        }
    }
}
