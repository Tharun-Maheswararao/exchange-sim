package exsim.gateway;

import exsim.core.model.Output;
import exsim.core.model.Output.Accepted;
import exsim.core.model.Output.CancelRejected;
import exsim.core.model.Output.Cancelled;
import exsim.core.model.Output.DuplicateIgnored;
import exsim.core.model.Output.Rejected;
import exsim.core.model.Output.Replaced;
import exsim.protocol.ExecRecord;
import exsim.protocol.OutputCodec;
import exsim.protocol.Topics;
import exsim.protocol.Wire;
import exsim.risk.RiskBook;
import java.nio.ByteBuffer;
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
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads every {@code exec-reports} partition (read_committed), keeps risk state current for
 * the accounts this gateway owns, and forwards each report to its session. All routing state
 * is owned by this one thread; other threads talk to it through a control queue.
 *
 * <p>Resume: on attach, the router notes its current position P per partition, buffers the
 * session's live reports at or above P, and a helper thread replays the session's reports
 * from {@code resume[p]} up to P. Then the buffer is flushed and the session goes live.
 *
 * <p>Risk rebuild (plan 8.2): when the gateway takes an account over, its risk state is
 * seeded from the risk service's snapshot, the helper applies the account's reports from the
 * snapshot's offsets up to P, and live reports for the account are held until that finishes,
 * so risk always sees the account's reports in log order.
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
    private final RiskBook risk;
    private final long resumeReadingBelow;
    private final LinkedBlockingQueue<Runnable> control = new LinkedBlockingQueue<>();
    private final Map<Long, State> states = new HashMap<>();
    private final Map<Long, List<Output>> riskHeld = new HashMap<>(); // accounts mid-rebuild
    private final ExecutorService replays = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "resume-replay");
        t.setDaemon(true);
        return t;
    });
    private volatile boolean running = true;
    private volatile long[] lastPositions = new long[0];
    private KafkaConsumer<byte[], byte[]> consumer;
    private List<TopicPartition> partitions;

    KafkaReportRouter(String bootstrap, RiskBook risk, long resumeReadingBelow) {
        this.bootstrap = bootstrap;
        this.risk = risk;
        this.resumeReadingBelow = resumeReadingBelow;
    }

    @Override
    public void attach(Session session, long[] resume, RiskSnapshotClient.Snapshot riskSeed) {
        control.add(() -> onAttach(session, resume, riskSeed));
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

    /** The account moved to another gateway: stop tracking its risk here. */
    void forgetAccount(long account) {
        control.add(() -> {
            riskHeld.remove(account);
            risk.forget(account);
        });
    }

    long[] positionsSnapshot() {
        return lastPositions.clone();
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

    /** A report that answers one client request (completes it for backpressure accounting). */
    static boolean isDirectResponse(Output o) {
        return o instanceof Accepted || o instanceof Rejected || o instanceof DuplicateIgnored || o instanceof Replaced
                || o instanceof CancelRejected || (o instanceof Cancelled c && c.requestClOrdId() > 0);
    }

    private void deliver(Session s, Wire.Report w) {
        s.write(w);
        if (isDirectResponse(w.output()) && s.outstanding.decrementAndGet() < resumeReadingBelow && s.paused()) {
            s.resumeReading();
        }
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
            List<long[]> timings = new ArrayList<>(); // gateway, poll, engine ns of this poll's direct responses
            while (running) {
                Runnable task;
                while ((task = control.poll()) != null) {
                    task.run();
                }
                ConsumerRecords<byte[], byte[]> polled = consumer.poll(Duration.ofMillis(20));
                long consumeNs = StageLatency.epochNanos();
                for (ConsumerRecord<byte[], byte[]> rec : polled) {
                    if (!(ExecRecord.decode(rec.value()) instanceof ExecRecord.Report rep)) {
                        continue;
                    }
                    long session = OutputCodec.sessionOf(rep.output());
                    if (session < 0) {
                        continue;
                    }
                    // Risk follows every report for owned accounts, connected or not.
                    List<Output> held = riskHeld.get(session);
                    if (held != null) {
                        held.add(rep.output());
                    } else if (risk.tracks(session)) {
                        risk.onReport(session, rep.output());
                    }
                    State st = states.get(session);
                    if (st == null) {
                        continue;
                    }
                    Wire.Report w = new Wire.Report(rec.partition(), rec.offset(), rep.output());
                    if (st.live) {
                        deliver(st.session, w);
                        touched.add(st.session);
                        if (isDirectResponse(rep.output())) {
                            timings.add(new long[] {header(rec, Topics.HDR_GATEWAY_NS), header(rec, Topics.HDR_POLL_NS),
                                    header(rec, Topics.HDR_ENGINE_NS)});
                        }
                    } else {
                        st.buffer.add(w);
                    }
                }
                long[] pos = positions();
                lastPositions = pos;
                if (System.nanoTime() - lastWatermark > WATERMARK_NANOS) {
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
                if (!timings.isEmpty()) {
                    long flushNs = StageLatency.epochNanos();
                    for (long[] t : timings) {
                        StageLatency.GLOBAL.recordResponse(t[0], t[1], t[2], consumeNs, flushNs);
                    }
                    timings.clear();
                }
            }
        } finally {
            consumer.close();
            replays.shutdownNow();
        }
    }

    private static long header(ConsumerRecord<byte[], byte[]> rec, String name) {
        Header h = rec.headers().lastHeader(name);
        return h == null || h.value().length != 8 ? 0 : ByteBuffer.wrap(h.value()).getLong();
    }

    private long[] positions() {
        long[] pos = new long[partitions.size()];
        for (TopicPartition tp : partitions) {
            pos[tp.partition()] = consumer.position(tp);
        }
        return pos;
    }

    private void onAttach(Session session, long[] resume, RiskSnapshotClient.Snapshot seed) {
        State st = new State(session);
        states.put(session.sessionId, st);
        long account = session.account;
        long[] pos = positions();
        boolean clientReplay = false;
        for (int p = 0; p < pos.length; p++) {
            long from = p < resume.length ? resume[p] : Wire.NO_POSITION;
            clientReplay |= from != Wire.NO_POSITION && from < pos[p];
        }
        boolean riskCatchUp = false;
        if (seed != null) {
            risk.seed(account, seed.positions(), seed.openOrders());
            for (int p = 0; p < pos.length; p++) {
                riskCatchUp |= seed.offsets().getOrDefault(p, 0L) < pos[p];
            }
            if (riskCatchUp) {
                riskHeld.put(account, new ArrayList<>());
            }
        }
        if (!clientReplay && !riskCatchUp) {
            st.live = true;
            return;
        }
        st.buffer = new ArrayList<>();
        boolean doClient = clientReplay;
        boolean doRisk = riskCatchUp;
        replays.submit(() -> {
            try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(props())) {
                if (doRisk) {
                    int applied = 0;
                    for (int p = 0; p < pos.length; p++) {
                        applied += scan(c, p, seed.offsets().getOrDefault(p, 0L), pos[p], account,
                                rep -> risk.onReport(account, rep.output()));
                    }
                    log.info("account {} risk rebuilt: snapshot plus {} reports", account, applied);
                }
                if (doClient) {
                    int sent = 0;
                    for (int p = 0; p < pos.length; p++) {
                        long from = p < resume.length ? resume[p] : Wire.NO_POSITION;
                        if (from != Wire.NO_POSITION) {
                            int part = p;
                            sent += scan(c, p, from, pos[p], session.sessionId,
                                    (ReportAt rep) -> session.write(new Wire.Report(part, rep.offset(), rep.output())));
                        }
                    }
                    session.flush();
                    log.info("session {} resumed: replayed {} reports", session.sessionId, sent);
                }
            } catch (RuntimeException e) {
                log.warn("attach replay failed for session {}: {}", session.sessionId, e.toString());
                session.channel.close();
            }
            control.add(() -> {
                List<Output> held = riskHeld.remove(account);
                if (held != null) {
                    held.forEach(o -> risk.onReport(account, o));
                }
                if (states.get(session.sessionId) == st) {
                    for (Wire.Report w : st.buffer) {
                        deliver(session, w);
                    }
                    session.flush();
                    st.buffer = null;
                    st.live = true;
                }
            });
        });
    }

    private record ReportAt(long offset, Output output) {
    }

    /** Scans one partition from {@code from} up to {@code until}, for reports of {@code session}. */
    private int scan(KafkaConsumer<byte[], byte[]> c, int p, long from, long until, long session,
                     Consumer<ReportAt> action) {
        if (from >= until) {
            return 0;
        }
        int n = 0;
        TopicPartition tp = partitions.get(p);
        c.assign(List.of(tp));
        c.seek(tp, from);
        while (c.position(tp) < until) {
            for (ConsumerRecord<byte[], byte[]> rec : c.poll(Duration.ofMillis(100))) {
                if (rec.offset() >= until) {
                    break;
                }
                if (ExecRecord.decode(rec.value()) instanceof ExecRecord.Report rep
                        && OutputCodec.sessionOf(rep.output()) == session) {
                    action.accept(new ReportAt(rec.offset(), rep.output()));
                    n++;
                }
            }
        }
        return n;
    }
}
