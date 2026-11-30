package exsim.mdsvc;

import exsim.protocol.ExecRecord;
import exsim.protocol.Topics;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Single thread that owns the books: consumes {@code md-updates} (read_committed), fans
 * frames out to feed subscribers, and saves a book snapshot with its offsets to Postgres
 * every few seconds so a restart resumes without replaying the whole log.
 *
 * <p>Slow subscribers (plan 9.2): when a subscriber's queue is full, its queue is replaced
 * by a fresh snapshot (conflation). A second overflow within 10 s disconnects it.
 */
@Component
public class BookKeeper implements Runnable {
    private static final Logger log = LoggerFactory.getLogger(BookKeeper.class);
    private static final long OVERFLOW_WINDOW_NANOS = 10_000_000_000L;

    final BookState books = new BookState();
    private final JdbcTemplate jdbc;
    private final String bootstrap;
    private final int shards;
    private final int feedPort;
    private final int subscriberQueue;
    private final long snapshotIntervalNanos;
    private final List<Subscriber> subscribers = new CopyOnWriteArrayList<>();
    private final LinkedBlockingQueue<Subscriber> joining = new LinkedBlockingQueue<>();
    final AtomicLong conflations = new AtomicLong();
    final AtomicLong disconnects = new AtomicLong();
    final AtomicLong frames = new AtomicLong();
    final AtomicLong maxHeapUsed = new AtomicLong();
    private volatile Map<Integer, Long> offsets = new TreeMap<>();
    private volatile boolean running = true;
    private ServerSocket server;

    public BookKeeper(JdbcTemplate jdbc, @Value("${exsim.bootstrap}") String bootstrap,
                      @Value("${exsim.shards}") int shards, @Value("${exsim.feed-port}") int feedPort,
                      @Value("${exsim.subscriber-queue}") int subscriberQueue,
                      @Value("${exsim.snapshot-interval-ms}") long snapshotIntervalMs) {
        this.jdbc = jdbc;
        this.bootstrap = bootstrap;
        this.shards = shards;
        this.feedPort = feedPort;
        this.subscriberQueue = subscriberQueue;
        this.snapshotIntervalNanos = snapshotIntervalMs * 1_000_000L;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() throws IOException {
        server = new ServerSocket(feedPort);
        Thread accept = new Thread(this::acceptLoop, "feed-accept");
        accept.setDaemon(true);
        accept.start();
        Thread t = new Thread(this, "book-keeper");
        t.setDaemon(true);
        t.start();
        log.info("market data feed listening on {}", feedPort);
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket s = server.accept();
                s.setTcpNoDelay(true);
                joining.add(new Subscriber(s, subscriberQueue));
            } catch (IOException e) {
                if (running) {
                    log.warn("feed accept failed: {}", e.toString());
                }
            }
        }
    }

    Map<Integer, Long> offsets() {
        return offsets;
    }

    int subscriberCount() {
        return subscribers.size();
    }

    @Override
    public void run() {
        while (running) {
            Map<Integer, Long> next = restoreSnapshot();
            try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props())) {
                List<TopicPartition> tps = new ArrayList<>();
                for (int s = 0; s < shards; s++) {
                    TopicPartition tp = new TopicPartition(Topics.MD_UPDATES, s);
                    tps.add(tp);
                }
                consumer.assign(tps);
                for (TopicPartition tp : tps) {
                    consumer.seek(tp, next.getOrDefault(tp.partition(), 0L));
                }
                long lastSnapshot = System.nanoTime();
                while (running) {
                    admitSubscribers();
                    for (ConsumerRecord<byte[], byte[]> rec : consumer.poll(Duration.ofMillis(50))) {
                        if (ExecRecord.decode(rec.value()) instanceof ExecRecord.Report rep) {
                            broadcast(books.apply(rep.output(), rep.srcOffset(), timestamp(rec)));
                        }
                        next.put(rec.partition(), rec.offset() + 1);
                    }
                    offsets = new TreeMap<>(next);
                    subscribers.removeIf(Subscriber::dead);
                    if (System.nanoTime() - lastSnapshot > snapshotIntervalNanos) {
                        saveSnapshot(next);
                        lastSnapshot = System.nanoTime();
                        Runtime rt = Runtime.getRuntime();
                        maxHeapUsed.accumulateAndGet(rt.totalMemory() - rt.freeMemory(), Math::max);
                    }
                }
            } catch (RuntimeException e) {
                log.warn("book keeper restarting after: {}", e.toString());
                try {
                    Thread.sleep(1_000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private static long timestamp(ConsumerRecord<byte[], byte[]> rec) {
        Header h = rec.headers().lastHeader(Topics.HDR_ENGINE_NS);
        long epochNanos = h == null ? rec.timestamp() * 1_000_000L : ByteBuffer.wrap(h.value()).getLong();
        return FeedCodec.nanosSinceMidnight(epochNanos);
    }

    private void admitSubscribers() {
        Subscriber s;
        while ((s = joining.poll()) != null) {
            s.conflate(books.snapshotFrames(0));
            subscribers.add(s);
            log.info("feed subscriber {} joined", s.name);
        }
    }

    private void broadcast(List<byte[]> out) {
        for (byte[] f : out) {
            frames.incrementAndGet();
            for (Subscriber s : subscribers) {
                if (!s.dead() && !s.offer(f)) {
                    overflow(s);
                }
            }
        }
    }

    private void overflow(Subscriber s) {
        long now = System.nanoTime();
        if (s.lastOverflowNanos != 0 && now - s.lastOverflowNanos < OVERFLOW_WINDOW_NANOS) {
            log.warn("feed subscriber {} still too slow: disconnecting", s.name);
            disconnects.incrementAndGet();
            s.close();
            return;
        }
        s.lastOverflowNanos = now;
        conflations.incrementAndGet();
        log.warn("feed subscriber {} fell behind: replacing its queue with a snapshot", s.name);
        s.conflate(books.snapshotFrames(0));
    }

    private Map<Integer, Long> restoreSnapshot() {
        Map<Integer, Long> next = new TreeMap<>();
        try {
            jdbc.query("SELECT offsets, books FROM md_snapshots WHERE id = 1", rs -> {
                for (String part : rs.getString(1).split(",")) {
                    if (!part.isBlank()) {
                        String[] kv = part.split(":");
                        next.put(Integer.parseInt(kv[0]), Long.parseLong(kv[1]));
                    }
                }
                books.restore(rs.getBytes(2));
            });
            log.info("books restored at offsets {} ({} orders)", next, books.orderCount());
        } catch (RuntimeException e) {
            log.warn("no usable book snapshot ({}); replaying md-updates from the start", e.toString());
            next.clear();
            books.restore(new BookState().encode());
        }
        return next;
    }

    private void saveSnapshot(Map<Integer, Long> next) {
        StringBuilder sb = new StringBuilder();
        next.forEach((k, v) -> sb.append(k).append(':').append(v).append(','));
        try {
            jdbc.update("""
                    INSERT INTO md_snapshots (id, offsets, books, taken_at) VALUES (1, ?, ?, now())
                    ON CONFLICT (id) DO UPDATE SET offsets = EXCLUDED.offsets, books = EXCLUDED.books,
                                                   taken_at = EXCLUDED.taken_at""", sb.toString(), books.encode());
        } catch (RuntimeException e) {
            log.warn("book snapshot not saved: {}", e.toString());
        }
    }

    private Properties props() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return p;
    }

    @PreDestroy
    public void stop() throws IOException {
        running = false;
        if (server != null) {
            server.close();
        }
        subscribers.forEach(Subscriber::close);
    }
}
