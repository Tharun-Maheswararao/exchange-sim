package exsim.verifier;

import exsim.core.model.InputEvent;
import exsim.core.model.InputEvent.CancelOrder;
import exsim.core.model.InputEvent.EndOfDay;
import exsim.core.model.InputEvent.NewOrder;
import exsim.core.model.InputEvent.ReplaceOrder;
import exsim.core.model.Output;
import exsim.core.model.Output.Accepted;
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

    private record Status(String endpoint, int shard, String role, long lastOffset, String chain, String stateDigest,
                          long divergence, long verified, long fenced, long stepDowns, long promotions) {
    }

    private final Map<String, String> opts;
    private final List<Result> results = new ArrayList<>();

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
            for (int s = 0; s < shards(); s++) {
                producer.send(new ProducerRecord<>(Topics.ORDERS, s, null, EventCodec.encode(new EndOfDay())));
            }
            producer.flush();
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
        Map<Integer, GoldenEngine> golden = checkHashHistory(orders, committed);
        checkFinalState(golden, statuses);
        checkAbortedHidden(replay, abortedOffsets, statuses);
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
        List<String> responses = Files.readAllLines(replay.resolve("responses.csv"));
        for (String line : responses.subList(1, responses.size())) {
            String[] f = line.split(",");
            if (f[2].equals("Busy")) {
                busy.add(f[0] + "/" + f[1]);
            }
        }
        long sent = 0;
        long lost = 0;
        String example = "";
        List<String> sentLines = Files.readAllLines(replay.resolve("sent.csv"));
        for (String line : sentLines.subList(1, sentLines.size())) {
            String[] f = line.split(",");
            String key = f[0] + "/" + f[1];
            sent++;
            if (!inLog.contains(key) && !busy.contains(key)) {
                lost++;
                example = key;
            }
        }
        add("1 no lost orders", lost == 0, String.format("%,d sent, %,d in the log or answered Busy, %,d lost%s", sent,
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
                g.apply(r.offset(), EventCodec.decode(r.value()));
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

    // Check 8 -------------------------------------------------------------------------------------

    private void checkAbortedHidden(Path replay, Map<Integer, Set<Long>> aborted, List<Status> statuses)
            throws IOException {
        long abortedCount = aborted.values().stream().mapToLong(Set::size).sum();
        long leaked = 0;
        List<String> lines = Files.readAllLines(replay.resolve("reports.csv"));
        for (String line : lines.subList(1, lines.size())) {
            String[] f = line.split(",");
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
                if (st == null || st.lastOffset() != lastOffsets.getOrDefault(st.shard(), -1L)) {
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
                    f.get("chain"), f.get("stateDigest"), Long.parseLong(f.get("divergence")),
                    Long.parseLong(f.get("checkpointsVerified")), Long.parseLong(f.get("fenced")),
                    Long.parseLong(f.get("stepDowns")), Long.parseLong(f.get("promotions")));
        } catch (IOException | RuntimeException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }
}
