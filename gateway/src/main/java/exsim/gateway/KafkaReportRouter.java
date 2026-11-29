package exsim.gateway;

import exsim.protocol.ExecRecord;
import exsim.protocol.OutputCodec;
import exsim.protocol.Topics;
import exsim.protocol.Wire;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads every {@code exec-reports} partition (read_committed) and forwards each report to
 * the session it belongs to. All routing state is owned by this one thread; other threads
 * talk to it through a control queue.
 *
 * <p>Resume: on attach, the router notes its current position P per partition, buffers the
 * session's live reports at or above P, and a helper thread replays the session's reports
 * from {@code resume[p]} up to P. When the replay finishes, the buffer is flushed and
 * the session goes live. Watermarks go out about once a second, always after the reports
 * they cover.
 */
final class KafkaReportRouter implements Delivery, Runnable {
    private static final Logger log = LoggerFactory.getLogger(KafkaReportRouter.class);
    private static final long WATERMARK_NANOS = 1_000_000_000L;

    private static final class State {
        final Session session;
        boolean live;
        List<Wire.Report> buffer;

        State(Session session) {
            this.session = session;
        }
    }

    private final String bootstrap;
    private final LinkedBlockingQueue<Runnable> control = new LinkedBlockingQueue<>();
    private final Map<Long, State> states = new HashMap<>();
    private final ExecutorService replays = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "resume-replay");
        t.setDaemon(true);
        return t;
    });
    private volatile boolean running = true;
    private KafkaConsumer<byte[], byte[]> consumer;
    private List<TopicPartition> partitions;

    KafkaReportRouter(String bootstrap) {
        this.bootstrap = bootstrap;
    }

    @Override
    public void attach(Session session, long[] resume) {
        control.add(() -> onAttach(session, resume));
    }

    @Override
    public void detach(Session session) {
        control.add(() -> {
            State st = states.get(session.sessionId);
            if (st != null && st.session == session) {
                states.remove(session.sessionId);
            }
        });
    }

    void stop() {
        running = false;
    }

    private Properties props() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "5");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return p;
    }

    @Override
    public void run() {
        consumer = new KafkaConsumer<>(props());
        try {
            partitions = consumer.partitionsFor(Topics.EXEC_REPORTS).stream()
                    .map(pi -> new TopicPartition(pi.topic(), pi.partition()))
                    .sorted((a, b) -> Integer.compare(a.partition(), b.partition()))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToEnd(partitions);
            log.info("routing exec reports from {} partitions", partitions.size());
            long lastWatermark = System.nanoTime();
            Set<Session> touched = new HashSet<>();
            while (running) {
                Runnable task;
                while ((task = control.poll()) != null) {
                    task.run();
                }
                for (ConsumerRecord<byte[], byte[]> rec : consumer.poll(Duration.ofMillis(20))) {
                    if (!(ExecRecord.decode(rec.value()) instanceof ExecRecord.Report rep)) {
                        continue;
                    }
                    State st = states.get(OutputCodec.sessionOf(rep.output()));
                    if (st == null) {
                        continue;
                    }
                    Wire.Report w = new Wire.Report(rec.partition(), rec.offset(), rep.output());
                    if (st.live) {
                        st.session.write(w);
                        touched.add(st.session);
                    } else {
                        st.buffer.add(w);
                    }
                }
                if (System.nanoTime() - lastWatermark > WATERMARK_NANOS) {
                    long[] pos = positions();
                    for (State st : states.values()) {
                        if (st.live) {
                            for (int p = 0; p < pos.length; p++) {
                                if (pos[p] > 0) {
                                    st.session.write(new Wire.Watermark(p, pos[p] - 1));
                                }
                            }
                            touched.add(st.session);
                        }
                    }
                    lastWatermark = System.nanoTime();
                }
                for (Session s : touched) {
                    s.flush();
                }
                touched.clear();
            }
        } finally {
            consumer.close();
            replays.shutdownNow();
        }
    }

    private long[] positions() {
        long[] pos = new long[partitions.size()];
        for (TopicPartition tp : partitions) {
            pos[tp.partition()] = consumer.position(tp);
        }
        return pos;
    }

    private void onAttach(Session session, long[] resume) {
        State st = new State(session);
        states.put(session.sessionId, st);
        long[] pos = positions();
        boolean needsReplay = false;
        for (int p = 0; p < pos.length; p++) {
            long from = p < resume.length ? resume[p] : Wire.NO_POSITION;
            needsReplay |= from != Wire.NO_POSITION && from < pos[p];
        }
        if (!needsReplay) {
            st.live = true;
            return;
        }
        st.buffer = new ArrayList<>();
        replays.submit(() -> {
            try {
                replay(session, resume, pos);
            } catch (RuntimeException e) {
                log.warn("resume replay failed for session {}: {}", session.sessionId, e.toString());
                session.channel.close();
            }
            control.add(() -> {
                if (states.get(session.sessionId) == st) {
                    for (Wire.Report w : st.buffer) {
                        session.write(w);
                    }
                    session.flush();
                    st.buffer = null;
                    st.live = true;
                }
            });
        });
    }

    private void replay(Session session, long[] resume, long[] until) {
        int sent = 0;
        try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(props())) {
            for (int p = 0; p < until.length; p++) {
                long from = p < resume.length ? resume[p] : Wire.NO_POSITION;
                if (from == Wire.NO_POSITION || from >= until[p]) {
                    continue;
                }
                TopicPartition tp = partitions.get(p);
                c.assign(List.of(tp));
                c.seek(tp, from);
                while (c.position(tp) < until[p]) {
                    for (ConsumerRecord<byte[], byte[]> rec : c.poll(Duration.ofMillis(100))) {
                        if (rec.offset() >= until[p]) {
                            break;
                        }
                        if (ExecRecord.decode(rec.value()) instanceof ExecRecord.Report rep
                                && OutputCodec.sessionOf(rep.output()) == session.sessionId) {
                            session.write(new Wire.Report(p, rec.offset(), rep.output()));
                            sent++;
                        }
                    }
                }
            }
        }
        session.flush();
        log.info("session {} resumed: replayed {} reports", session.sessionId, sent);
    }
}
