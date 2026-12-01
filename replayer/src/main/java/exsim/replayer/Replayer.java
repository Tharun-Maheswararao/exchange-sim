package exsim.replayer;

import exsim.protocol.Wire;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.StringWriter;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.LockSupport;

/**
 * Replays an ITCH day as client order flow (spec/itch-mapping.md).
 *
 * <pre>
 *   replayer scan   --itch FILE [--until 10:00:00] [--top 20]
 *   replayer replay --itch FILE --symbols AAPL,MSFT [--start 09:30:00] [--minutes 5]
 *                   [--speed 1.0] [--ff-rate 20000] [--gateway localhost:7001,localhost:7002]
 *                   [--accounts 32] [--out build/replay]
 *   replayer resume-check [--session 1] [--shards 2] [--gateway localhost:7001] [--out build/replay]
 *   replayer filter --itch FILE --symbols AAPL,MSFT [--until 10:00:00] --out FILE
 * </pre>
 *
 * Messages before {@code --start} are sent as fast as {@code --ff-rate} allows, to build the
 * book. From {@code --start} on, each order is sent open-loop at its ITCH time divided by
 * {@code --speed}, and latency is measured from that intended time.
 */
public final class Replayer {

    private Replayer() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("usage: replayer scan|replay --itch FILE ...");
            System.exit(2);
        }
        Map<String, String> opts = new HashMap<>();
        for (int i = 1; i + 1 < args.length; i += 2) {
            if (!args[i].startsWith("--")) {
                throw new IllegalArgumentException("expected --option, got " + args[i]);
            }
            opts.put(args[i].substring(2), args[i + 1]);
        }
        switch (args[0]) {
            case "scan" -> scan(Path.of(require(opts, "itch")), nanosOf(opts.getOrDefault("until", "10:00:00")),
                    Integer.parseInt(opts.getOrDefault("top", "20")));
            case "replay" -> replay(Path.of(require(opts, "itch")), opts);
            case "resume-check" -> resumeCheck(opts);
            case "md-subscribe" -> mdSubscribe(opts);
            case "filter" -> filter(Path.of(require(opts, "itch")), opts);
            default -> throw new IllegalArgumentException("unknown mode " + args[0]);
        }
    }

    // ---- filter: a smaller ITCH file for the replayed symbols ----------------------------

    /**
     * Writes an ITCH file with only what a replay of {@code --symbols} reads: the messages
     * of those symbols (by stock locate), the market-wide ones (locate 0), up to
     * {@code --until}. Replaying the result gives the same orders as replaying the whole
     * day, from a file small enough to ship to a cluster.
     */
    static void filter(Path itch, Map<String, String> opts) throws IOException {
        Set<String> symbols = new LinkedHashSet<>(Arrays.asList(require(opts, "symbols").split(",")));
        long untilNs = nanosOf(opts.getOrDefault("until", "10:00:00"));
        Path out = Path.of(require(opts, "out"));
        boolean[] keep = new boolean[65536];
        keep[0] = true;
        long[] kept = new long[1];
        Set<String> found = new LinkedHashSet<>();
        try (java.io.DataOutputStream w = new java.io.DataOutputStream(
                new java.io.BufferedOutputStream(Files.newOutputStream(out), 1 << 20))) {
            long read = ItchReader.read(itch, (m, len) -> {
                if (ItchReader.timestamp(m) >= untilNs) {
                    return false;
                }
                int locate = ItchReader.u16(m, 1);
                if (m[0] == 'R' && symbols.contains(ItchReader.symbol(m, 11))) {
                    keep[locate] = true;
                    found.add(ItchReader.symbol(m, 11));
                }
                if (keep[locate]) {
                    w.writeShort(len);
                    w.write(m, 0, len);
                    kept[0]++;
                }
                return true;
            });
            System.out.printf("read %,d messages, kept %,d for %d of %d symbols -> %s%n", read, kept[0],
                    found.size(), symbols.size(), out);
        }
        if (found.size() != symbols.size()) {
            Set<String> missing = new LinkedHashSet<>(symbols);
            missing.removeAll(found);
            throw new IllegalArgumentException("symbols not in the ITCH directory: " + missing);
        }
    }

    // ---- md-subscribe: read the market data feed, optionally slowly ---------------------

    /**
     * Connects to the market data feed and reads frames for {@code --seconds}. With
     * {@code --sleep-ms} it sleeps that long after every {@code --frames-per-sleep} frames,
     * simulating a slow consumer (chaos scenario 9).
     */
    static void mdSubscribe(Map<String, String> opts) throws Exception {
        String[] hp = opts.getOrDefault("feed", "localhost:7100").split(":");
        long seconds = Long.parseLong(opts.getOrDefault("seconds", "60"));
        long sleepMs = Long.parseLong(opts.getOrDefault("sleep-ms", "0"));
        int perSleep = Integer.parseInt(opts.getOrDefault("frames-per-sleep", "1"));
        long frames = 0;
        long snapshots = 0;
        Map<Character, Long> types = new java.util.TreeMap<>();
        String ending = "time limit reached";
        long deadline = System.nanoTime() + seconds * 1_000_000_000L;
        try (java.net.Socket s = new java.net.Socket(hp[0], Integer.parseInt(hp[1]));
             java.io.DataInputStream in = new java.io.DataInputStream(new java.io.BufferedInputStream(s.getInputStream()))) {
            s.setSoTimeout(1_000);
            byte[] msg = new byte[256];
            while (System.nanoTime() < deadline) {
                int len;
                try {
                    len = in.readUnsignedShort();
                } catch (java.net.SocketTimeoutException e) {
                    continue;
                } catch (java.io.EOFException e) {
                    ending = "disconnected by the server";
                    break;
                }
                in.readFully(msg, 0, len);
                frames++;
                char type = (char) msg[0];
                types.merge(type, 1L, Long::sum);
                if (type == 'S' && msg[11] == 'R') {
                    snapshots++;
                }
                if (sleepMs > 0 && frames % perSleep == 0) {
                    Thread.sleep(sleepMs);
                }
            }
        } catch (java.net.SocketException e) {
            ending = "disconnected by the server (" + e.getMessage() + ")";
        }
        System.out.printf("md-subscribe: %,d frames, %d snapshots received, %s; by type %s%n", frames, snapshots,
                ending, types);
    }

    // ---- resume-check: reconnect one session from offset 0 after a replay ---------------

    /**
     * Logs a session on again with resume offset 0 on every shard and checks that the
     * gateway replays exactly as many reports as the session received live.
     */
    static void resumeCheck(Map<String, String> opts) throws Exception {
        List<java.net.InetSocketAddress> gw = gateways(opts);
        long session = Long.parseLong(opts.getOrDefault("session", "1"));
        int shards = Integer.parseInt(opts.getOrDefault("shards", "2"));
        Path out = Path.of(opts.getOrDefault("out", "build/replay"));
        long expected = -1;
        for (String line : Files.readAllLines(out.resolve("reports-per-session.csv"))) {
            String[] f = line.split(",");
            if (f[0].equals(Long.toString(session))) {
                expected = Long.parseLong(f[1]);
            }
        }
        if (expected < 0) {
            throw new IllegalArgumentException("session " + session + " not in reports-per-session.csv");
        }
        Path checkDir = Files.createDirectories(out.resolve("resume-check"));
        try (Stats stats = new Stats(checkDir)) {
            Client c = new Client(gw, session, stats, new long[shards]);
            long deadline = System.nanoTime() + 120_000_000_000L;
            // Watermarks are only sent once the session is live, i.e. after the replay.
            while (c.watermarks.size() < shards && System.nanoTime() < deadline) {
                LockSupport.parkNanos(50_000_000L);
            }
            long received = c.reports.get();
            c.close();
            boolean pass = received == expected;
            System.out.printf("session %d: replayed %,d reports after reconnect, received %,d live -> %s%n",
                    session, received, expected, pass ? "PASS" : "FAIL");
            if (!pass) {
                System.exit(1);
            }
        }
    }

    private static String require(Map<String, String> opts, String key) {
        String v = opts.get(key);
        if (v == null) {
            throw new IllegalArgumentException("missing --" + key);
        }
        return v;
    }

    /** {@code --gateway host:port[,host:port...]}; default: both local gateways. */
    static List<java.net.InetSocketAddress> gateways(Map<String, String> opts) {
        List<java.net.InetSocketAddress> list = new ArrayList<>();
        for (String hp : opts.getOrDefault("gateway", "localhost:7001,localhost:7002").split(",")) {
            String[] p = hp.trim().split(":");
            list.add(new java.net.InetSocketAddress(p[0], Integer.parseInt(p[1])));
        }
        return list;
    }

    static long nanosOf(String hhmmss) {
        return LocalTime.parse(hhmmss).toNanoOfDay();
    }

    // ---- scan: pick liquid symbols ------------------------------------------------

    static void scan(Path itch, long untilNs, int top) throws IOException {
        Map<Integer, String> locateToSymbol = new HashMap<>();
        Map<String, long[]> perSymbol = new HashMap<>(); // adds, executions, executed shares
        long t0 = System.nanoTime();
        long read = ItchReader.read(itch, (m, len) -> {
            char type = (char) m[0];
            if (type == 'R') {
                locateToSymbol.put(ItchReader.u16(m, 1), ItchReader.symbol(m, 11));
                return true;
            }
            if (ItchReader.timestamp(m) >= untilNs) {
                return false;
            }
            if (type == 'A' || type == 'F' || type == 'E' || type == 'C') {
                String sym = locateToSymbol.get(ItchReader.u16(m, 1));
                if (sym != null) {
                    long[] c = perSymbol.computeIfAbsent(sym, k -> new long[3]);
                    if (type == 'A' || type == 'F') {
                        c[0]++;
                    } else {
                        c[1]++;
                        c[2] += ItchReader.u32(m, 19);
                    }
                }
            }
            return true;
        });
        List<Map.Entry<String, long[]>> rows = new ArrayList<>(perSymbol.entrySet());
        rows.sort((a, b) -> Long.compare(b.getValue()[1], a.getValue()[1]));
        System.out.printf("read %,d messages in %.1f s; top %d symbols by executions:%n", read,
                (System.nanoTime() - t0) / 1e9, top);
        System.out.printf("%-8s %12s %12s %16s%n", "symbol", "adds", "executions", "executed shares");
        for (int i = 0; i < Math.min(top, rows.size()); i++) {
            long[] c = rows.get(i).getValue();
            System.out.printf("%-8s %,12d %,12d %,16d%n", rows.get(i).getKey(), c[0], c[1], c[2]);
        }
    }

    // ---- replay ----------------------------------------------------------------------

    private static void waitUntil(long deadline) {
        while (true) {
            long left = deadline - System.nanoTime();
            if (left <= 0) {
                return;
            }
            if (left > 200_000) {
                LockSupport.parkNanos(left - 100_000);
            } else {
                Thread.onSpinWait();
            }
        }
    }

    static void replay(Path itch, Map<String, String> opts) throws Exception {
        Set<String> symbols = new LinkedHashSet<>(Arrays.asList(require(opts, "symbols").split(",")));
        long startNs = nanosOf(opts.getOrDefault("start", "09:30:00"));
        long endNs = startNs + (long) (Double.parseDouble(opts.getOrDefault("minutes", "5")) * 60e9);
        double speed = Double.parseDouble(opts.getOrDefault("speed", "1.0"));
        double ffRate = Double.parseDouble(opts.getOrDefault("ff-rate", "20000"));
        List<java.net.InetSocketAddress> gw = gateways(opts);
        int accounts = Integer.parseInt(opts.getOrDefault("accounts", "32"));
        Path out = Path.of(opts.getOrDefault("out", "build/replay"));
        Files.createDirectories(out);

        Stats stats = new Stats(out);
        Client[] clients = new Client[accounts + 1];
        for (int s = 1; s <= accounts; s++) {
            clients[s] = new Client(gw, s, stats);
        }
        Thread heartbeats = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                for (int s = 1; s <= accounts; s++) {
                    clients[s].heartbeat();
                }
                LockSupport.parkNanos(1_000_000_000L);
            }
        }, "heartbeats");
        heartbeats.setDaemon(true);
        heartbeats.start();

        OrderMapper mapper = new OrderMapper(symbols, accounts);
        long[] counters = new long[3]; // sent, paced, fast-forward
        long[] pacedWallStart = {-1};
        long ffWallStart = System.nanoTime();
        long t0 = System.nanoTime();
        try (BufferedWriter sent = Files.newBufferedWriter(out.resolve("sent.csv"))) {
            sent.write("session,clOrdId,intendedNs,actualNs,paced\n");
            ItchReader.read(itch, (m, len) -> {
                if (ItchReader.timestamp(m) >= endNs) {
                    return false;
                }
                IOException[] failure = new IOException[1];
                mapper.onMessage(m, len, p -> {
                    boolean paced = p.itchNs() >= startNs;
                    long intended;
                    if (paced) {
                        if (pacedWallStart[0] < 0) {
                            pacedWallStart[0] = System.nanoTime();
                        }
                        intended = pacedWallStart[0] + (long) ((p.itchNs() - startNs) / speed);
                        counters[1]++;
                    } else {
                        intended = ffWallStart + (long) (counters[2] * 1e9 / ffRate);
                        counters[2]++;
                    }
                    waitUntil(intended);
                    Client c = clients[(int) p.sessionId()];
                    long cl = Client.clOrdIdOf(p.message());
                    try {
                        for (long[] retry : c.drainBusyRetries(() -> mapper.nextCl(c.sessionId))) {
                            sent.write(c.sessionId + "," + retry[1] + ",-1," + System.nanoTime() + ",retry-of-"
                                    + retry[0] + "\n");
                        }
                        long actual = System.nanoTime();
                        c.sendOrder(p.message(), cl, paced ? intended : -1L);
                        sent.write(p.sessionId() + "," + cl + "," + intended + "," + actual + "," + paced + "\n");
                    } catch (IOException e) {
                        failure[0] = e;
                    }
                    counters[0]++;
                });
                if (failure[0] != null) {
                    throw failure[0];
                }
                return true;
            });
        }
        long sendSeconds = (System.nanoTime() - t0) / 1_000_000_000L;

        long waitDeadline = System.nanoTime() + 120_000_000_000L;
        long outstanding;
        do {
            outstanding = 0;
            for (int s = 1; s <= accounts; s++) {
                Client c = clients[s];
                try {
                    c.ensureConnected();
                    c.drainBusyRetries(() -> mapper.nextCl(c.sessionId));
                } catch (IOException e) {
                    stats.count("drain-error");
                }
                outstanding += c.pendingCount();
            }
            if (outstanding > 0) {
                LockSupport.parkNanos(100_000_000L);
            }
        } while (outstanding > 0 && System.nanoTime() < waitDeadline);

        heartbeats.interrupt();
        StringBuilder perSession = new StringBuilder();
        for (int s = 1; s <= accounts; s++) {
            clients[s].close();
            perSession.append(s).append(',').append(clients[s].reports.get()).append('\n');
        }
        Files.writeString(out.resolve("reports-per-session.csv"), perSession);
        stats.close();

        String summary = summary(symbols, mapper, stats, counters, outstanding, sendSeconds, speed);
        System.out.print(summary);
        Files.writeString(out.resolve("summary.txt"), summary);
    }

    private static String summary(Set<String> symbols, OrderMapper mapper, Stats stats, long[] counters,
                                  long outstanding, long sendSeconds, double speed) {
        StringWriter buf = new StringWriter();
        PrintWriter w = new PrintWriter(buf);
        w.printf("=== replay summary ===%n");
        w.printf("symbols:            %s%n", symbols);
        w.printf("ITCH messages:      %s%n", mapper.itchCounts);
        w.printf("orders planned:     %s%n", mapper.planned);
        w.printf("orders sent:        %,d (fast-forward %,d, paced %,d at %.1fx) in %d s%n", counters[0], counters[2],
                counters[1], speed, sendSeconds);
        w.printf("no response:        %,d%n", outstanding);
        w.printf("responses:          %s%n", stats.counters());
        w.printf("%nexecuted shares (ours vs ITCH E+C for the replayed span):%n");
        Map<String, Long> ours = stats.executedShares();
        long totalOurs = 0;
        long totalItch = 0;
        for (String sym : symbols) {
            long o = ours.getOrDefault(sym, 0L);
            long i = mapper.itchExecutedShares.getOrDefault(sym, 0L);
            totalOurs += o;
            totalItch += i;
            w.printf("  %-8s %,14d %,14d   ratio %.3f%n", sym, o, i, i == 0 ? 0.0 : (double) o / i);
        }
        w.printf("  %-8s %,14d %,14d   ratio %.3f%n", "TOTAL", totalOurs, totalItch,
                totalItch == 0 ? 0.0 : (double) totalOurs / totalItch);
        double[] p = stats.latencyPercentilesMicros();
        if (p.length > 0) {
            w.printf("%nclient-observed latency, paced orders (%,d samples), microseconds:%n", stats.latencySamples());
            w.printf("  p50 %.0f   p90 %.0f   p99 %.0f   p99.9 %.0f   max %.0f%n", p[0], p[1], p[2], p[3], p[4]);
        }
        w.flush();
        return buf.toString();
    }
}
