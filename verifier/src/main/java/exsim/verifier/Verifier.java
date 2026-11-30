package exsim.verifier;

import exsim.core.model.InputEvent;
import exsim.core.model.InputEvent.CancelOrder;
import exsim.core.model.InputEvent.EndOfDay;
import exsim.core.model.InputEvent.NewOrder;
import exsim.core.model.InputEvent.ReplaceOrder;
import exsim.core.model.Output;
import exsim.core.model.Output.Accepted;
import exsim.core.model.Output.BookDigest;
import exsim.core.model.Output.CancelRejected;
import exsim.core.model.Output.Cancelled;
import exsim.core.model.Output.DuplicateIgnored;
import exsim.core.model.Output.Fill;
import exsim.core.model.Output.Rejected;
import exsim.core.model.Output.Replaced;
import exsim.golden.GoldenEngine;
import exsim.protocol.EventCodec;
import exsim.protocol.ExecRecord;
import exsim.protocol.Topics;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.locks.LockSupport;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Post-run correctness checks (plan section 11). Week 3 implements checks 1, 2, 3, 5, 6,
 * 8 and 10; checks 4, 7 and 9 need the Postgres sinks and the C++ feed handler.
 *
 * <pre>
 *   verifier end-of-day --bootstrap localhost:19092 --shards 2
 *   verifier check --bootstrap localhost:19092 --shards 2 --replay build/replay
 *                  --engines localhost:9101,localhost:9102,localhost:9103,localhost:9104
 * </pre>
 */
public final class Verifier {

    record Result(String check, boolean pass, String detail) {
    }

    private record Status(String endpoint, int shard, String role, long lastOffset, long publishedUpTo, String chain,
                          String stateDigest, long divergence, long verified, long fenced, long stepDowns,
                          long promotions) {
    }

    private final Map<String, String> opts;
    private final List<Result> results = new ArrayList<>();
    /** The golden model's EndOfDay book digests, per shard (filled by check 5's replay). */
    private final Map<Integer, BookDigest> goldenDigests = new TreeMap<>();

    private Verifier(Map<String, String> opts) {
        this.opts = opts;
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("usage: verifier end-of-day|check [--option value ...]");
            System.exit(2);
        }
        Map<String, String> opts = new HashMap<>();
        for (int i = 1; i + 1 < args.length; i += 2) {
            opts.put(args[i].replaceFirst("^--", ""), args[i + 1]);
        }
        Verifier v = new Verifier(opts);
        switch (args[0]) {
            case "end-of-day" -> v.endOfDay();
            case "check" -> System.exit(v.check() ? 0 : 1);
            default -> throw new IllegalArgumentException("unknown command " + args[0]);
        }
    }

    private String bootstrap() {
        return opts.getOrDefault("bootstrap", "localhost:19092");
    }

    private int shards() {
        return Integer.parseInt(opts.getOrDefault("shards", "2"));
    }

    // ---- end-of-day ------------------------------------------------------------------------

    /** Stand-in for the risk service (Week 4): writes EndOfDay into every orders partition. */
    void endOfDay() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(p)) {
            List<java.util.concurrent.Future<?>> sends = new ArrayList<>();
            for (int s = 0; s < shards(); s++) {
                sends.add(producer.send(new ProducerRecord<>(Topics.ORDERS, s, null, EventCodec.encode(new EndOfDay()))));
            }
            producer.flush();
            for (var f : sends) {
                f.get(); // a failed write must not pass silently: the shard would never close
            }
        } catch (Exception e) {
            throw new IllegalStateException("EndOfDay write failed", e);
        }
        System.out.println("EndOfDay written to " + shards() + " orders partitions");
    }

    // ---- check -------------------------------------------------------------------------------

    boolean check() throws Exception {
        Path replay = Path.of(opts.getOrDefault("replay", "build/replay"));
        List<String> engines = List.of(opts.getOrDefault("engines",
                "localhost:9101,localhost:9102,localhost:9103,localhost:9104").split(","));
        long t0 = System.nanoTime();

        // Inputs: the log as it actually landed, plus the client-side logs.
        Map<Integer, List<ConsumerRecord<byte[], byte[]>>> orders = new TreeMap<>();
        Map<Integer, List<ConsumerRecord<byte[], byte[]>>> committed = new TreeMap<>();
        Map<Integer, Set<Long>> abortedOffsets = new TreeMap<>();
        for (int s = 0; s < shards(); s++) {
            orders.put(s, LogReader.readAll(bootstrap(), new TopicPartition(Topics.ORDERS, s), true));
        }
        Map<Integer, Long> lastOrderOffset = new TreeMap<>();
        orders.forEach((s, recs) -> lastOrderOffset.put(s, recs.isEmpty() ? -1 : recs.get(recs.size() - 1).offset()));
        List<Status> statuses = awaitEngines(engines, lastOrderOffset);

        for (int s = 0; s < shards(); s++) {
            TopicPartition tp = new TopicPartition(Topics.EXEC_REPORTS, s);
            List<ConsumerRecord<byte[], byte[]>> c = LogReader.readAll(bootstrap(), tp, true);
            committed.put(s, c);
            Set<Long> all = new HashSet<>();
            for (ConsumerRecord<byte[], byte[]> r : LogReader.readAll(bootstrap(), tp, false)) {
                all.add(r.offset());
            }
            for (ConsumerRecord<byte[], byte[]> r : c) {
                all.remove(r.offset());
            }
            abortedOffsets.put(s, all);
        }

        checkNoLostOrders(replay, orders);
        checkOneResponsePerRequest(orders, committed);
        checkTerminalStates(committed);
        checkNoDuplicateFills(committed);
        checkSinks(committed);
        Map<Integer, GoldenEngine> golden = checkHashHistory(orders, committed);
        checkFinalState(golden, statuses);
        checkFourWayDigests(committed, engines);
        checkAbortedHidden(replay, abortedOffsets, statuses);
        checkClientView(replay, orders, committed);
        if (opts.containsKey("killed-account")) {
            checkKillSwitch(Long.parseLong(opts.get("killed-account")), orders, committed);
        }
        checkNoLiveDivergence(statuses);

        boolean pass = results.stream().allMatch(Result::pass);
        StringBuilder json = new StringBuilder("{\"pass\":" + pass + ",\"seconds\":"
                + (System.nanoTime() - t0) / 1_000_000_000L + ",\"checks\":[");
        System.out.println("=== verifier ===");
        for (int i = 0; i < results.size(); i++) {
            Result r = results.get(i);
            System.out.printf("%-4s %-40s %s%n", r.pass() ? "PASS" : "FAIL", r.check(), r.detail());
            json.append(i == 0 ? "" : ",").append(String.format("{\"check\":\"%s\",\"pass\":%b,\"detail\":\"%s\"}",
                    r.check(), r.pass(), r.detail().replace("\"", "'")));
        }
        json.append("]}");
        Files.writeString(replay.resolve("verify.json"), json + "\n");
        System.out.println(pass ? "ALL CHECKS PASSED" : "CHECKS FAILED");
        return pass;
    }

    private void add(String check, boolean pass, String detail) {
        results.add(new Result(check, pass, detail));
    }

    // Check 1 -------------------------------------------------------------------------------------

    private void checkNoLostOrders(Path replay, Map<Integer, List<ConsumerRecord<byte[], byte[]>>> orders)
            throws IOException {
        Set<String> inLog = new HashSet<>();
        for (List<ConsumerRecord<byte[], byte[]>> recs : orders.values()) {
            for (ConsumerRecord<byte[], byte[]> r : recs) {
                InputEvent e = EventCodec.decode(r.value());
                String key = switch (e) {
                    case NewOrder o -> o.sessionId() + "/" + o.clOrdId();
                    case CancelOrder c -> c.sessionId() + "/" + c.clOrdId();
                    case ReplaceOrder c -> c.sessionId() + "/" + c.clOrdId();
                    default -> null;
                };
                if (key != null) {
                    inLog.add(key);
                }
            }
        }
        Set<String> busy = new HashSet<>();
        for (String[] f : csvRows(replay.resolve("responses.csv"))) {
            if (f[2].equals("Busy") || f[2].equals("RiskRejected")) {
                busy.add(f[0] + "/" + f[1]);
            }
        }
        long sent = 0;
        long lost = 0;
        String example = "";
        for (String[] f : csvRows(replay.resolve("sent.csv"))) {
            String key = f[0] + "/" + f[1];
            sent++;
            if (!inLog.contains(key) && !busy.contains(key)) {
                lost++;
                example = key;
            }
        }
        add("1 no lost orders", lost == 0, String.format("%,d sent, %,d in the log or rejected at the gateway, %,d lost%s", sent,
                sent - lost, lost, lost > 0 ? " (e.g. " + example + ")" : ""));
    }

    // Check 2 -------------------------------------------------------------------------------------

    /** Every client request in the log got exactly one direct response, at its own offset. */
    private void checkOneResponsePerRequest(Map<Integer, List<ConsumerRecord<byte[], byte[]>>> orders,
                                            Map<Integer, List<ConsumerRecord<byte[], byte[]>>> committed) {
        long requests = 0;
        long bad = 0;
        String example = "";
        for (int s : orders.keySet()) {
            Map<Long, List<Output>> bySrc = new HashMap<>();
            for (ConsumerRecord<byte[], byte[]> r : committed.get(s)) {
                if (ExecRecord.decode(r.value()) instanceof ExecRecord.Report rep) {
                    bySrc.computeIfAbsent(rep.srcOffset(), k -> new ArrayList<>()).add(rep.output());
                }
            }
            for (ConsumerRecord<byte[], byte[]> r : orders.get(s)) {
                InputEvent e = EventCodec.decode(r.value());
                long session;
                long cl;
                boolean isNew;
                switch (e) {
                    case NewOrder o -> { session = o.sessionId(); cl = o.clOrdId(); isNew = true; }
                    case CancelOrder c -> { session = c.sessionId(); cl = c.clOrdId(); isNew = false; }
                    case ReplaceOrder c -> { session = c.sessionId(); cl = c.clOrdId(); isNew = false; }
                    default -> { continue; }
                }
                requests++;
                int responses = 0;
                for (Output o : bySrc.getOrDefault(r.offset(), List.of())) {
                    boolean direct = switch (o) {
                        case Accepted a -> isNew && a.sessionId() == session && a.clOrdId() == cl;
                        case Rejected a -> a.sessionId() == session && a.clOrdId() == cl;
                        case DuplicateIgnored a -> a.sessionId() == session && a.clOrdId() == cl;
                        case Replaced a -> a.sessionId() == session && a.clOrdId() == cl;
                        case CancelRejected a -> a.sessionId() == session && a.clOrdId() == cl;
                        case Cancelled a -> !isNew && a.sessionId() == session && a.requestClOrdId() == cl;
                        default -> false;
                    };
                    if (direct) {
                        responses++;
                    }
                }
                if (responses != 1) {
                    bad++;
                    example = "shard " + s + " offset " + r.offset() + " has " + responses + " responses";
                }
            }
        }
        add("2a one response per request", bad == 0,
                String.format("%,d requests, %,d without exactly one response%s", requests, bad,
                        bad > 0 ? " (" + example + ")" : ""));
    }

    /** Every accepted order reaches exactly one terminal state (EndOfDay cancels the rest). */
    private void checkTerminalStates(Map<Integer, List<ConsumerRecord<byte[], byte[]>>> committed) {
        Map<Long, Boolean> open = new HashMap<>(); // orderId → still open
        long anomalies = 0;
        String example = "";
        for (List<ConsumerRecord<byte[], byte[]>> recs : committed.values()) {
            for (ConsumerRecord<byte[], byte[]> r : recs) {
                if (!(ExecRecord.decode(r.value()) instanceof ExecRecord.Report rep)) {
                    continue;
                }
                Output o = rep.output();
                String problem = switch (o) {
                    case Accepted a -> open.putIfAbsent(a.orderId(), true) == null ? null : "accepted twice";
                    case Fill f -> {
                        if (!Boolean.TRUE.equals(open.get(f.orderId()))) {
                            yield "fill on a closed order";
                        }
                        if (f.leavesQty() == 0) {
                            open.put(f.orderId(), false);
                        }
                        yield null;
                    }
                    case Cancelled c -> {
                        if (!Boolean.TRUE.equals(open.get(c.orderId()))) {
                            yield "cancel of a closed order";
                        }
                        open.put(c.orderId(), false);
                        yield null;
                    }
                    case Replaced p -> Boolean.TRUE.equals(open.get(p.orderId())) ? null : "replace of a closed order";
                    default -> null;
                };
                if (problem != null) {
                    anomalies++;
                    example = problem + " at shard " + r.partition() + " offset " + r.offset();
                }
            }
        }
        long stillOpen = open.values().stream().filter(b -> b).count();
        add("2b exactly one terminal state", anomalies == 0 && stillOpen == 0,
                String.format("%,d orders, %,d still open after EndOfDay, %,d anomalies%s", open.size(), stillOpen,
                        anomalies, anomalies > 0 ? " (" + example + ")" : ""));
    }

    // Check 3 -------------------------------------------------------------------------------------

    private void checkNoDuplicateFills(Map<Integer, List<ConsumerRecord<byte[], byte[]>>> committed) {
        Set<String> seen = new HashSet<>();
        long fills = 0;
        long dups = 0;
        for (Map.Entry<Integer, List<ConsumerRecord<byte[], byte[]>>> e : committed.entrySet()) {
            for (ConsumerRecord<byte[], byte[]> r : e.getValue()) {
                if (ExecRecord.decode(r.value()) instanceof ExecRecord.Report rep && rep.output() instanceof Fill f) {
                    fills++;
                    if (!seen.add(e.getKey() + "/" + rep.srcOffset() + "/" + f.matchSeq() + "/" + f.aggressor())) {
                        dups++;
                    }
                }
            }
        }
        add("3 no duplicate fills (Kafka)", dups == 0, String.format("%,d fills, %,d duplicates", fills, dups));
    }

    // Check 4 -------------------------------------------------------------------------------------

    /** Postgres sinks match Kafka: positions (risk service) and fills (md/query service). */
    private void checkSinks(Map<Integer, List<ConsumerRecord<byte[], byte[]>>> committed) throws Exception {
        String url = opts.getOrDefault("pg", "jdbc:postgresql://localhost:5432/exsim");
        Map<String, Long> kafkaPositions = new TreeMap<>();
        Set<String> kafkaFills = new HashSet<>();
        Map<Integer, Long> needed = new TreeMap<>();
        for (Map.Entry<Integer, List<ConsumerRecord<byte[], byte[]>>> e : committed.entrySet()) {
            List<ConsumerRecord<byte[], byte[]>> recs = e.getValue();
            needed.put(e.getKey(), recs.isEmpty() ? 0 : recs.get(recs.size() - 1).offset() + 1);
            for (ConsumerRecord<byte[], byte[]> r : recs) {
                if (ExecRecord.decode(r.value()) instanceof ExecRecord.Report rep && rep.output() instanceof Fill f) {
                    kafkaPositions.merge(f.sessionId() + "/" + f.symbol(),
                            f.side() == exsim.core.model.Side.BUY ? f.qty() : -f.qty(), Long::sum);
                    kafkaFills.add(e.getKey() + "/" + rep.srcOffset() + "/" + f.matchSeq() + "/"
                            + (f.aggressor() ? "A" : "P"));
                }
            }
        }
        kafkaPositions.values().removeIf(v -> v == 0);
        try (java.sql.Connection c = java.sql.DriverManager.getConnection(url, "exsim", "exsim-dev-only")) {
            boolean positionsCaughtUp = awaitSink(c, "risk-positions", needed);
            Map<String, Long> pgPositions = new TreeMap<>();
            try (var rs = c.createStatement().executeQuery("SELECT account, symbol, qty FROM positions WHERE qty <> 0")) {
                while (rs.next()) {
                    pgPositions.put(rs.getLong(1) + "/" + rs.getString(2), rs.getLong(3));
                }
            }
            long openOrders;
            try (var rs = c.createStatement().executeQuery("SELECT count(*) FROM open_orders")) {
                rs.next();
                openOrders = rs.getLong(1);
            }
            add("4a positions sink = Kafka", positionsCaughtUp && pgPositions.equals(kafkaPositions) && openOrders == 0,
                    String.format("%,d account/symbol positions in Postgres vs %,d from Kafka fills (%s), "
                                    + "%d open orders left after EndOfDay%s", pgPositions.size(), kafkaPositions.size(),
                            pgPositions.equals(kafkaPositions) ? "equal" : "DIFFERENT", openOrders,
                            positionsCaughtUp ? "" : "; sink did not catch up"));

            if (Boolean.parseBoolean(opts.getOrDefault("check-fills-sink", "true"))) {
                boolean fillsCaughtUp = awaitSink(c, "md-fills", needed);
                Set<String> pgFills = new HashSet<>();
                try (var rs = c.createStatement().executeQuery("SELECT fill_id FROM fills")) {
                    while (rs.next()) {
                        pgFills.add(rs.getString(1));
                    }
                }
                Set<String> missing = new HashSet<>(kafkaFills);
                missing.removeAll(pgFills);
                Set<String> extra = new HashSet<>(pgFills);
                extra.removeAll(kafkaFills);
                add("4b fills sink = Kafka", fillsCaughtUp && missing.isEmpty() && extra.isEmpty(),
                        String.format("%,d fills in Postgres, %,d in Kafka, %,d missing, %,d extra%s", pgFills.size(),
                                kafkaFills.size(), missing.size(), extra.size(),
                                fillsCaughtUp ? "" : "; sink did not catch up"));
            }
        }
    }

    /** Waits until a sink's stored offsets reach the end of the committed exec-reports. */
    private boolean awaitSink(java.sql.Connection c, String consumer, Map<Integer, Long> needed) throws Exception {
        long deadline = System.nanoTime() + 120_000_000_000L;
        while (System.nanoTime() < deadline) {
            Map<Integer, Long> stored = new TreeMap<>();
            try (var ps = c.prepareStatement(
                    "SELECT topic_partition, next_offset FROM sink_offsets WHERE consumer = ?")) {
                ps.setString(1, consumer);
                try (var rs = ps.executeQuery()) {
                    while (rs.next()) {
                        stored.put(rs.getInt(1), rs.getLong(2));
                    }
                }
            }
            boolean done = true;
            for (Map.Entry<Integer, Long> e : needed.entrySet()) {
                if (stored.getOrDefault(e.getKey(), 0L) < e.getValue()) {
                    done = false;
                }
            }
            if (done) {
                return true;
            }
            LockSupport.parkNanos(500_000_000L);
        }
        return false;
    }

    // Checks 5 and 6 ------------------------------------------------------------------------------

    private Map<Integer, GoldenEngine> checkHashHistory(Map<Integer, List<ConsumerRecord<byte[], byte[]>>> orders,
                                                       Map<Integer, List<ConsumerRecord<byte[], byte[]>>> committed) {
        Map<Integer, GoldenEngine> golden = new TreeMap<>();
        long checkpoints = 0;
        long mismatches = 0;
        long missing = 0;
        String example = "";
        for (int s : orders.keySet()) {
            Map<Long, Long> cps = new HashMap<>();
            for (ConsumerRecord<byte[], byte[]> r : committed.get(s)) {
                if (ExecRecord.decode(r.value()) instanceof ExecRecord.Checkpoint cp) {
                    Long prev = cps.put(cp.srcOffset(), cp.chain());
                    if (prev != null && prev != cp.chain()) {
                        mismatches++;
                        example = "two different checkpoints for shard " + s + " offset " + cp.srcOffset();
                    }
                }
            }
            GoldenEngine g = new GoldenEngine(s);
            for (ConsumerRecord<byte[], byte[]> r : orders.get(s)) {
                for (Output o : g.apply(r.offset(), EventCodec.decode(r.value()))) {
                    if (o instanceof BookDigest d) {
                        goldenDigests.put(s, d);
                    }
                }
                Long cp = cps.remove(r.offset());
                if (cp != null) {
                    checkpoints++;
                    if (cp != g.chainValue()) {
                        mismatches++;
                        example = "shard " + s + " offset " + r.offset();
                    }
                }
            }
            missing += cps.size(); // checkpoints for offsets that are not in the log
            golden.put(s, g);
        }
        add("5 full-history hash match", mismatches == 0 && missing == 0 && checkpoints > 0,
                String.format("%,d primary checkpoints compared with the golden model, %,d mismatches, %,d orphaned%s",
                        checkpoints, mismatches, missing, mismatches > 0 ? " (" + example + ")" : ""));
        return golden;
    }

    private void checkFinalState(Map<Integer, GoldenEngine> golden, List<Status> statuses) {
        long compared = 0;
        List<String> problems = new ArrayList<>();
        for (Status st : statuses) {
            GoldenEngine g = golden.get(st.shard());
            String chain = String.format("%016x", g.chainValue());
            String digest = String.format("%016x", g.stateDigest());
            compared++;
            if (st.lastOffset() != g.lastOffset() || !st.chain().equals(chain) || !st.stateDigest().equals(digest)) {
                problems.add(st.endpoint() + " (" + st.role() + ") at " + st.lastOffset());
            }
        }
        add("6 final state: golden = primary = standby", problems.isEmpty() && compared == statuses.size()
                        && compared >= 2L * shards(),
                problems.isEmpty() ? String.format("%d engine nodes match the golden chain and state digest", compared)
                        : "mismatch: " + problems);
    }

    // Check 7 -------------------------------------------------------------------------------------

    /**
     * At EndOfDay, every symbol's book digest is equal across four independent parties: the
     * golden model (replayed here), the primary (its committed BookDigest record), every engine
     * node's own computation (primary and standby, from /digests), and the C++ feed handler,
     * which rebuilt the books from the market data feed with both of its books.
     */
    private void checkFourWayDigests(Map<Integer, List<ConsumerRecord<byte[], byte[]>>> committed,
                                     List<String> engines) throws IOException {
        String feedFile = opts.get("feed-digests");
        if (feedFile == null) {
            return; // no feed handler in this run: check 7 is not reported
        }
        List<String> problems = new ArrayList<>();
        Map<String, Long> golden = new TreeMap<>();
        for (int s = 0; s < shards(); s++) {
            BookDigest g = goldenDigests.get(s);
            if (g == null) {
                problems.add("shard " + s + ": the golden model saw no EndOfDay");
                continue;
            }
            g.symbols().forEach(d -> golden.put(d.symbol(), d.digest()));
            BookDigest primary = null;
            for (ConsumerRecord<byte[], byte[]> r : committed.get(s)) {
                if (ExecRecord.decode(r.value()) instanceof ExecRecord.Report rep && rep.output() instanceof BookDigest d) {
                    primary = d;
                }
            }
            if (!g.equals(primary)) {
                problems.add("shard " + s + ": committed BookDigest differs from golden");
            }
        }

        // Every engine node's own digests.
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        int nodes = 0;
        for (String ep : engines) {
            String body = get(http, "http://" + ep + "/digests");
            if (body == null) {
                problems.add(ep + ": /digests unreachable");
                continue;
            }
            Matcher shard = Pattern.compile("\"shard\":(\\d+)").matcher(body);
            if (!shard.find() || !body.contains("\"endOfDay\":true")) {
                problems.add(ep + ": no EndOfDay digests");
                continue;
            }
            BookDigest g = goldenDigests.get(Integer.parseInt(shard.group(1)));
            Map<String, Long> mine = new TreeMap<>();
            Matcher m = Pattern.compile("\"([A-Z0-9.]{1,8})\":\"([0-9a-f]{16})\"").matcher(
                    body.substring(Math.max(0, body.indexOf("\"symbols\""))));
            while (m.find()) {
                mine.put(m.group(1), Long.parseUnsignedLong(m.group(2), 16));
            }
            Map<String, Long> expected = new TreeMap<>();
            if (g != null) {
                g.symbols().forEach(d -> expected.put(d.symbol(), d.digest()));
            }
            if (!mine.equals(expected)) {
                problems.add(ep + ": node digests differ from golden");
            }
            nodes++;
        }

        // The C++ feed handler.
        Path feedPath = Path.of(feedFile);
        String feed = Files.exists(feedPath) ? Files.readString(feedPath) : "";
        if (feed.isEmpty()) {
            problems.add("the feed handler wrote no digests (" + feedFile + ")");
        }
        Map<String, Long> engineOnFeed = new TreeMap<>();
        Map<String, Long> fifo = new TreeMap<>();
        Map<String, Long> fhGolden = new TreeMap<>();
        Matcher m = Pattern.compile("\\{\"symbol\": \"([^\"]+)\", \"engine\": \"([0-9a-f]{16})\", \"fifo\": "
                + "\"([0-9a-f]{16})\", \"golden\": \"([0-9a-f]{16})\"").matcher(feed);
        while (m.find()) {
            engineOnFeed.put(m.group(1), Long.parseUnsignedLong(m.group(2), 16));
            fifo.put(m.group(1), Long.parseUnsignedLong(m.group(3), 16));
            fhGolden.put(m.group(1), Long.parseUnsignedLong(m.group(4), 16));
        }
        long residual = feedLong(feed, "residualOrdersFifo") + feedLong(feed, "residualOrdersGolden");
        long anomalies = feedLong(feed, "unknownRefs") + feedLong(feed, "overfills");
        if (!feed.isEmpty()) { // an empty file is already reported above
            if (!feed.contains("\"finished\": true")) {
                problems.add("feed handler did not see EndOfDay on every shard");
            }
            if (!fifo.equals(golden)) {
                problems.add("C++ FifoBook digests differ from golden " + firstDifference(golden, fifo));
            }
            if (!fhGolden.equals(golden)) {
                problems.add("C++ GoldenFifoBook digests differ from golden " + firstDifference(golden, fhGolden));
            }
            if (!engineOnFeed.equals(golden)) {
                problems.add("digests carried on the feed differ from golden");
            }
            if (residual != 0) {
                problems.add(residual + " orders left in the C++ books after the EndOfDay cancels");
            }
            if (anomalies != 0 || !feed.contains("\"countersAgree\": true") || !feed.contains("\"capacityOk\": true")) {
                problems.add("C++ book anomalies (unknown refs, overfills, counters or capacity)");
            }
        }
        add("7 four-way book digest match", problems.isEmpty() && nodes >= 2 * shards() && !golden.isEmpty(),
                problems.isEmpty()
                        ? String.format("%d symbols: golden = primary = %d engine nodes = C++ FifoBook = C++ golden book; "
                                + "feed handler: %,d messages, %d snapshots, %d reconnects, 0 residual orders",
                                golden.size(), nodes, feedLong(feed, "messages"), feedLong(feed, "snapshots"),
                                feedLong(feed, "reconnects"))
                        : "mismatch: " + problems);
    }

    private static long feedLong(String json, String field) {
        Matcher m = Pattern.compile("\"" + field + "\": (\\d+)").matcher(json);
        return m.find() ? Long.parseLong(m.group(1)) : -1;
    }

    private static String firstDifference(Map<String, Long> expected, Map<String, Long> actual) {
        for (String k : expected.keySet()) {
            if (!expected.get(k).equals(actual.get(k))) {
                return "(first: " + k + ")";
            }
        }
        for (String k : actual.keySet()) {
            if (!expected.containsKey(k)) {
                return "(unexpected: " + k + ")";
            }
        }
        return "";
    }

    private static String get(HttpClient http, String url) {
        try {
            HttpResponse<String> resp = http.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(3))
                    .build(), HttpResponse.BodyHandlers.ofString());
            return resp.statusCode() == 200 ? resp.body() : null;
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    // Check 8 -------------------------------------------------------------------------------------

    private void checkAbortedHidden(Path replay, Map<Integer, Set<Long>> aborted, List<Status> statuses)
            throws IOException {
        long abortedCount = aborted.values().stream().mapToLong(Set::size).sum();
        long leaked = 0;
        for (String[] f : csvRows(replay.resolve("reports.csv"))) {
            Set<Long> a = aborted.get(Integer.parseInt(f[1]));
            if (a != null && a.contains(Long.parseLong(f[2]))) {
                leaked++;
            }
        }
        long fenced = statuses.stream().mapToLong(Status::fenced).sum();
        long stepDowns = statuses.stream().mapToLong(Status::stepDowns).sum();
        long promotions = statuses.stream().mapToLong(Status::promotions).sum();
        add("8 aborted writes stay hidden", leaked == 0,
                String.format("%,d aborted records in exec-reports, %,d delivered to clients; "
                                + "fenced publishes %d, step-downs %d, promotions %d (live nodes)", abortedCount, leaked,
                        fenced, stepDowns, promotions));
        boolean expectFencing = Boolean.parseBoolean(opts.getOrDefault("expect-fencing", "false"));
        if (expectFencing) {
            add("8 fencing was exercised", abortedCount > 0 || fenced > 0,
                    abortedCount > 0 ? "aborted transaction found in the log" : fenced > 0
                            ? "zombie hit a fenced publish" : "no evidence of fencing");
        }
    }

    // Check 9 -------------------------------------------------------------------------------------

    /**
     * Every session received exactly its committed reports: the (shard, offset) pairs in the
     * client's report log equal those in exec-reports. Reports produced by EndOfDay are
     * excluded: clients have disconnected by then.
     */
    private void checkClientView(Path replay, Map<Integer, List<ConsumerRecord<byte[], byte[]>>> orders,
                                 Map<Integer, List<ConsumerRecord<byte[], byte[]>>> committed) throws IOException {
        Map<Integer, Long> eod = new TreeMap<>();
        for (Map.Entry<Integer, List<ConsumerRecord<byte[], byte[]>>> e : orders.entrySet()) {
            for (ConsumerRecord<byte[], byte[]> r : e.getValue()) {
                if (EventCodec.decode(r.value()) instanceof EndOfDay) {
                    eod.putIfAbsent(e.getKey(), r.offset());
                }
            }
        }
        Set<String> expected = new HashSet<>();
        for (Map.Entry<Integer, List<ConsumerRecord<byte[], byte[]>>> e : committed.entrySet()) {
            long cutoff = eod.getOrDefault(e.getKey(), Long.MAX_VALUE);
            for (ConsumerRecord<byte[], byte[]> r : e.getValue()) {
                if (ExecRecord.decode(r.value()) instanceof ExecRecord.Report rep && rep.srcOffset() < cutoff) {
                    long session = exsim.protocol.OutputCodec.sessionOf(rep.output());
                    if (session >= 0) {
                        expected.add(session + "/" + e.getKey() + "/" + r.offset());
                    }
                }
            }
        }
        Set<String> received = new HashSet<>();
        long duplicates = 0;
        for (String[] f : csvRows(replay.resolve("reports.csv"))) {
            if (!received.add(f[0] + "/" + f[1] + "/" + f[2])) {
                duplicates++;
            }
        }
        Set<String> missing = new HashSet<>(expected);
        missing.removeAll(received);
        Set<String> unexpected = new HashSet<>(received);
        unexpected.removeAll(expected);
        add("9 client view complete", missing.isEmpty() && unexpected.isEmpty() && duplicates == 0,
                String.format("%,d reports owed to clients, %,d received, %,d missing, %,d unexpected, %,d delivered twice",
                        expected.size(), received.size(), missing.size(), unexpected.size(), duplicates));
    }

    // Check 11 ------------------------------------------------------------------------------------

    /** After an account's MassCancel, the gateways let none of its new orders into the log. */
    private void checkKillSwitch(long account, Map<Integer, List<ConsumerRecord<byte[], byte[]>>> orders,
                                 Map<Integer, List<ConsumerRecord<byte[], byte[]>>> committed) {
        int massCancels = 0;
        long lateOrders = 0;
        long cancelled = 0;
        for (Map.Entry<Integer, List<ConsumerRecord<byte[], byte[]>>> e : orders.entrySet()) {
            long killedAt = -1;
            for (ConsumerRecord<byte[], byte[]> r : e.getValue()) {
                InputEvent ev = EventCodec.decode(r.value());
                if (ev instanceof InputEvent.MassCancel m && m.scope() == InputEvent.MassCancel.Scope.ACCOUNT
                        && m.id() == account && killedAt < 0) {
                    killedAt = r.offset();
                    massCancels++;
                } else if (killedAt >= 0 && ev instanceof NewOrder o && o.account() == account) {
                    lateOrders++;
                }
            }
            for (ConsumerRecord<byte[], byte[]> r : committed.get(e.getKey())) {
                if (ExecRecord.decode(r.value()) instanceof ExecRecord.Report rep && rep.srcOffset() == killedAt
                        && rep.output() instanceof Cancelled) {
                    cancelled++;
                }
            }
        }
        add("11 kill switch", massCancels == shards() && lateOrders == 0,
                String.format("account %d: MassCancel on %d/%d shards cancelled %,d resting orders; "
                        + "%,d new orders reached the log afterwards", account, massCancels, shards(), cancelled,
                        lateOrders));
    }

    // Check 10 ------------------------------------------------------------------------------------

    private void checkNoLiveDivergence(List<Status> statuses) {
        long divergence = statuses.stream().mapToLong(Status::divergence).sum();
        long verified = statuses.stream().mapToLong(Status::verified).sum();
        add("10 no live divergence", divergence == 0,
                String.format("%,d checkpoints verified live by engine nodes, %d divergences", verified, divergence));
    }

    // ---- Engine status ---------------------------------------------------------------------------

    /** Waits until every engine node has applied its shard's last orders offset. */
    private List<Status> awaitEngines(List<String> endpoints, Map<Integer, Long> lastOffsets) throws Exception {
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        long deadline = System.nanoTime() + Long.parseLong(opts.getOrDefault("wait-seconds", "180")) * 1_000_000_000L;
        Map<String, Status> latest = new LinkedHashMap<>();
        while (true) {
            boolean done = true;
            for (String ep : endpoints) {
                Status st = fetch(http, ep);
                if (st != null) {
                    latest.put(ep, st);
                }
                // Applied is not enough: the outputs of the last event (EndOfDay's cancels) must be
                // committed too. A failover during that transaction aborts it and the new primary
                // commits it again, seconds later.
                long last = st == null ? 0 : lastOffsets.getOrDefault(st.shard(), -1L);
                if (st == null || st.lastOffset() != last || st.publishedUpTo() < last) {
                    done = false;
                }
            }
            if (done) {
                LockSupport.parkNanos(1_500_000_000L); // let a fresh status (digest) be published
                List<Status> fresh = new ArrayList<>();
                for (String ep : endpoints) {
                    Status st = fetch(http, ep);
                    fresh.add(st != null ? st : latest.get(ep));
                }
                return fresh;
            }
            if (System.nanoTime() > deadline) {
                System.err.println("engines did not catch up: " + latest.values());
                return new ArrayList<>(latest.values());
            }
            LockSupport.parkNanos(500_000_000L);
        }
    }

    private static final Pattern FIELD = Pattern.compile("\"(\\w+)\":(\"[^\"]*\"|[-\\w.]+)");

    private static Status fetch(HttpClient http, String endpoint) {
        try {
            HttpResponse<String> resp = http.send(HttpRequest.newBuilder(URI.create("http://" + endpoint + "/status"))
                    .timeout(Duration.ofSeconds(2)).build(), HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                return null;
            }
            Map<String, String> f = new HashMap<>();
            Matcher m = FIELD.matcher(resp.body());
            while (m.find()) {
                f.put(m.group(1), m.group(2).replace("\"", ""));
            }
            return new Status(endpoint, Integer.parseInt(f.get("shard")), f.get("role"), Long.parseLong(f.get("lastOffset")),
                    Long.parseLong(f.get("publishedUpTo")), f.get("chain"), f.get("stateDigest"), Long.parseLong(f.get("divergence")),
                    Long.parseLong(f.get("checkpointsVerified")), Long.parseLong(f.get("fenced")),
                    Long.parseLong(f.get("stepDowns")), Long.parseLong(f.get("promotions")));
        } catch (IOException | RuntimeException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /**
     * Data rows of a replayer CSV (header skipped). A replayer that died mid-write can leave a
     * truncated last line; rows with fewer fields than the header are skipped (the run then
     * fails other checks, for the orders it never finished).
     */
    static List<String[]> csvRows(Path file) throws IOException {
        List<String> lines = Files.readAllLines(file);
        List<String[]> rows = new ArrayList<>();
        if (lines.isEmpty()) {
            return rows;
        }
        int fields = lines.get(0).split(",").length;
        for (String line : lines.subList(1, lines.size())) {
            String[] f = line.split(",");
            if (f.length >= fields) {
                rows.add(f);
            }
        }
        return rows;
    }
}
