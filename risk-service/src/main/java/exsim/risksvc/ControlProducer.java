package exsim.risksvc;

import exsim.core.model.InputEvent;
import exsim.core.model.InputEvent.EndOfDay;
import exsim.core.model.InputEvent.Halt;
import exsim.core.model.InputEvent.MassCancel;
import exsim.core.model.InputEvent.Resume;
import exsim.protocol.EventCodec;
import exsim.protocol.RiskLimits;
import exsim.protocol.ShardMap;
import exsim.protocol.Topics;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * Writes limits to {@code risk-limits} and control messages into {@code orders}, so every
 * engine replica and the golden model see them at the same offset (plan 4.5).
 */
@Component
public class ControlProducer {
    private static final Logger log = LoggerFactory.getLogger(ControlProducer.class);

    private final KafkaProducer<byte[], byte[]> producer;
    private final String bootstrap;
    private final ShardMap shardMap;
    private final int accounts;

    public ControlProducer(@Value("${exsim.bootstrap}") String bootstrap, @Value("${exsim.shards}") int shards,
                           @Value("${exsim.accounts}") int accounts) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        this.producer = new KafkaProducer<>(p);
        this.bootstrap = bootstrap;
        this.shardMap = new ShardMap(shards);
        this.accounts = accounts;
    }

    /** Seeds replay-profile limits for every account the first time the topic is empty. */
    @EventListener(ApplicationReadyEvent.class)
    public void seedLimits() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        TopicPartition tp = new TopicPartition(Topics.RISK_LIMITS, 0);
        try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(p)) {
            if (c.endOffsets(List.of(tp), Duration.ofSeconds(30)).get(tp) > 0) {
                return;
            }
        }
        for (long a = 1; a <= accounts; a++) {
            publishLimits(a, RiskLimits.REPLAY_PROFILE);
        }
        log.info("seeded replay-profile limits for {} accounts", accounts);
    }

    public void publishLimits(long account, RiskLimits limits) {
        send(new ProducerRecord<>(Topics.RISK_LIMITS, 0, RiskLimits.key(account), limits.encode()));
    }

    /** Kill switch, plan 8.3: block at every gateway, then cancel everything resting. */
    public void kill(long account, RiskLimits current) {
        publishLimits(account, current.withBlocked(true));
        // Gateways apply limits within one poll (100 ms). Waiting closes the window in which an
        // order checked just before the block could land after the MassCancel.
        try {
            Thread.sleep(1_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        toAllShards(new MassCancel(MassCancel.Scope.ACCOUNT, account));
        log.warn("kill switch: account {} blocked and mass-cancelled", account);
    }

    public void halt(String symbol, boolean halted) {
        InputEvent e = halted ? new Halt(symbol) : new Resume(symbol);
        send(new ProducerRecord<>(Topics.ORDERS, shardMap.shardOf(symbol), null, EventCodec.encode(e)));
    }

    public void endOfDay() {
        toAllShards(new EndOfDay());
    }

    private void toAllShards(InputEvent e) {
        for (int s = 0; s < shardMap.shards(); s++) {
            send(new ProducerRecord<>(Topics.ORDERS, s, null, EventCodec.encode(e)));
        }
    }

    private void send(ProducerRecord<byte[], byte[]> r) {
        try {
            producer.send(r).get(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("control write failed: " + e, e);
        }
    }

    @PreDestroy
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }
}
