package exsim.replayer;

import exsim.core.model.Output;
import exsim.core.model.Output.Accepted;
import exsim.core.model.Output.CancelRejected;
import exsim.core.model.Output.Cancelled;
import exsim.core.model.Output.DuplicateIgnored;
import exsim.core.model.Output.Rejected;
import exsim.core.model.Output.Replaced;
import exsim.protocol.Wire;
import exsim.protocol.WireCodec;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.concurrent.locks.LockSupport;

/**
 * One client session over a plain blocking socket, following spec/protocol.md section 4:
 * tracks the next wanted offset per shard, drops reports it has already seen, reconnects
 * with that resume vector, resends unanswered orders with their original clOrdId, and
 * retries {@code Busy} orders with a new clOrdId.
 */
final class Client implements AutoCloseable {

    record PendingOrder(Wire message, long intendedNanos) {
    }

    final long sessionId;
    private final List<InetSocketAddress> gateways;
    private final Stats stats;

    /**
     * Request clOrdId → message, in send order. Guarded by {@code pendingLock}, never by the
     * I/O monitor, so the reader thread can complete orders while a reconnect is in progress.
     */
    private final Object pendingLock = new Object();
    private final LinkedHashMap<Long, PendingOrder> pending = new LinkedHashMap<>();
    private final ArrayDeque<Wire> busyRetries = new ArrayDeque<>();
    private final Map<Long, Long> aliases = new HashMap<>(); // Busy clOrdId → retry clOrdId
    final AtomicLong reports = new AtomicLong();
    final AtomicLong reconnects = new AtomicLong();
    final ConcurrentHashMap<Integer, Long> watermarks = new ConcurrentHashMap<>();
    private volatile long[] nextWanted;

    private volatile Socket socket;
    private volatile OutputStream out;
    private volatile boolean connected;
    private volatile boolean closing;
    private volatile CountDownLatch loggedOn;
    private volatile boolean logonRejected;
    private volatile int shards;
    private int preferred; // index of the gateway that last accepted this session

    Client(List<InetSocketAddress> gateways, long sessionId, Stats stats) throws IOException {
        this(gateways, sessionId, stats, null);
    }

    /**
     * {@code resume} null: start live. Otherwise the next wanted offset per shard. The home
     * gateway is {@code (sessionId - 1) mod n}; the others are fallbacks.
     */
    Client(List<InetSocketAddress> gateways, long sessionId, Stats stats, long[] resume) throws IOException {
        this.gateways = List.copyOf(gateways);
        this.sessionId = sessionId;
        this.stats = stats;
        this.preferred = (int) ((sessionId - 1) % gateways.size());
        connectAny(resume == null ? new long[0] : resume);
    }

    /** Tries the preferred gateway first, then the others. */
    private void connectAny(long[] resume) throws IOException {
        IOException last = null;
        for (int i = 0; i < gateways.size(); i++) {
            int idx = (preferred + i) % gateways.size();
            try {
                connect(gateways.get(idx), resume);
                if (idx != preferred) {
                    stats.count("gateway-failovers");
                }
                preferred = idx;
                return;
            } catch (IOException e) {
                last = e;
            }
        }
        throw last;
    }

    private void connect(InetSocketAddress gateway, long[] resume) throws IOException {
        Socket s = new Socket();
        s.setTcpNoDelay(true);
        s.connect(gateway, 2_000);
        socket = s;
        out = new BufferedOutputStream(s.getOutputStream(), 1 << 16);
        DataInputStream in = new DataInputStream(new java.io.BufferedInputStream(s.getInputStream(), 1 << 16));
        loggedOn = new CountDownLatch(1);
        logonRejected = false;
        watermarks.clear();
        Thread reader = new Thread(() -> readLoop(s, in), "client-" + sessionId);
        reader.setDaemon(true);
        reader.start();
        write(new Wire.Logon(sessionId, new byte[WireCodec.CREDENTIAL_BYTES], resume));
        try {
            if (!loggedOn.await(15, TimeUnit.SECONDS) || logonRejected) {
                s.close();
                throw new IOException((logonRejected ? "logon rejected by " : "no logon ack from ") + gateway
                        + " for session " + sessionId);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted", e);
        }
        connected = true;
    }

    private void write(Wire m) throws IOException {
        out.write(WireCodec.encode(m));
        out.flush();
    }

    // ---- Sending -------------------------------------------------------------------------

    /** Sends an order, reconnecting first if the connection was lost. */
    synchronized void sendOrder(Wire m, long clOrdId, long intendedNanos) throws IOException {
        Wire resolved = resolveAliases(m);
        synchronized (pendingLock) {
            pending.put(clOrdId, new PendingOrder(resolved, intendedNanos));
        }
        if (!connected) {
            reconnect();
            return; // the reconnect resent everything pending, including this order
        }
        try {
            write(resolved);
        } catch (IOException e) {
            connected = false;
            reconnect();
        }
    }

    synchronized void heartbeat() {
        if (!connected) {
            return;
        }
        try {
            write(new Wire.Heartbeat());
        } catch (IOException e) {
            connected = false;
        }
    }

    /** Called by the sender thread: re-sends Busy orders with fresh clOrdIds. */
    synchronized List<long[]> drainBusyRetries(LongSupplier nextClOrdId) throws IOException {
        List<long[]> sent = new ArrayList<>();
        while (true) {
            Wire old;
            synchronized (pendingLock) {
                old = busyRetries.poll();
            }
            if (old == null) {
                break;
            }
            long oldCl = clOrdIdOf(old);
            long newCl = nextClOrdId.getAsLong();
            aliases.put(oldCl, newCl);
            Wire retry = withClOrdId(resolveAliases(old), newCl);
            stats.count("busy-retried");
            sendOrder(retry, newCl, -1);
            sent.add(new long[] {oldCl, newCl});
        }
        return sent;
    }

    /** Reconnects if needed (used while draining at the end of a run). */
    synchronized void ensureConnected() throws IOException {
        if (!connected && !closing) {
            reconnect();
        }
    }

    int pendingCount() {
        synchronized (pendingLock) {
            return pending.size();
        }
    }

    private void reconnect() throws IOException {
        IOException last = null;
        long deadline = System.nanoTime() + 60_000_000_000L;
        while (System.nanoTime() < deadline && !closing) {
            try {
                closeSocket();
                long[] resume = nextWanted == null ? new long[0] : nextWanted.clone();
                connectAny(resume);
                reconnects.incrementAndGet();
                stats.count("reconnects");
                awaitReplay();
                List<PendingOrder> toResend;
                synchronized (pendingLock) {
                    toResend = new ArrayList<>(pending.values());
                }
                for (PendingOrder p : toResend) {
                    write(p.message());
                    stats.count("resent");
                }
                return;
            } catch (IOException e) {
                last = e;
                connected = false;
                LockSupport.parkNanos(500_000_000L);
            }
        }
        throw last != null ? last : new IOException("closing");
    }

    /** The first watermark per shard means the gateway finished replaying (spec 4.3). */
    private void awaitReplay() {
        long deadline = System.nanoTime() + 15_000_000_000L;
        while (watermarks.size() < Math.max(1, shards) && System.nanoTime() < deadline) {
            LockSupport.parkNanos(20_000_000L);
        }
    }

    private Wire resolveAliases(Wire m) {
        return switch (m) {
            case Wire.CancelMsg c -> new Wire.CancelMsg(c.clOrdId(), alias(c.origClOrdId()), c.symbol());
            case Wire.ReplaceMsg r -> new Wire.ReplaceMsg(r.clOrdId(), alias(r.origClOrdId()), r.symbol(), r.newQty(),
                    r.newPrice());
            default -> m;
        };
    }

    private long alias(long cl) {
        Long a;
        while ((a = aliases.get(cl)) != null) {
            cl = a;
        }
        return cl;
    }

    static long clOrdIdOf(Wire m) {
        return switch (m) {
            case Wire.NewOrderMsg n -> n.clOrdId();
            case Wire.CancelMsg c -> c.clOrdId();
            case Wire.ReplaceMsg r -> r.clOrdId();
            default -> throw new IllegalArgumentException("not an order message: " + m);
        };
    }

    private static Wire withClOrdId(Wire m, long cl) {
        return switch (m) {
            case Wire.NewOrderMsg n -> new Wire.NewOrderMsg(cl, n.symbol(), n.side(), n.type(), n.qty(), n.price());
            case Wire.CancelMsg c -> new Wire.CancelMsg(cl, c.origClOrdId(), c.symbol());
            case Wire.ReplaceMsg r -> new Wire.ReplaceMsg(cl, r.origClOrdId(), r.symbol(), r.newQty(), r.newPrice());
            default -> throw new IllegalArgumentException("not an order message: " + m);
        };
    }

    // ---- Receiving -----------------------------------------------------------------------

    private void readLoop(Socket s, DataInputStream in) {
        byte[] body = new byte[WireCodec.MAX_FRAME];
        try {
            while (true) {
                int len = Short.toUnsignedInt(Short.reverseBytes(in.readShort()));
                in.readFully(body, 0, len);
                long now = System.nanoTime();
                switch (WireCodec.decode(body, 0, len)) {
                    case Wire.LogonAck a -> {
                        shards = a.shards();
                        if (nextWanted == null) {
                            nextWanted = new long[a.shards()];
                        }
                        loggedOn.countDown();
                    }
                    case Wire.LogonRejected r -> {
                        stats.count("logon-rejected");
                        logonRejected = true;
                        loggedOn.countDown();
                    }
                    case Wire.Report r -> onReport(r, now);
                    case Wire.Busy b -> onBusy(b);
                    case Wire.RiskRejected j -> {
                        stats.count("risk-rejected");
                        complete(j.clOrdId(), now, "RiskRejected", -1, -1);
                    }
                    case Wire.Watermark w -> {
                        long[] nw = nextWanted;
                        if (nw != null && w.shard() < nw.length) {
                            nw[w.shard()] = Math.max(nw[w.shard()], w.offset() + 1);
                        }
                        watermarks.put(w.shard(), w.offset());
                    }
                    case Wire.Heartbeat h -> { }
                    default -> stats.count("unexpected");
                }
            }
        } catch (IOException | RuntimeException e) {
            if (!closing && socket == s) {
                connected = false;
                stats.count("disconnected");
            }
        }
    }

    private void onReport(Wire.Report r, long now) {
        long[] nw = nextWanted;
        if (nw != null && r.shard() < nw.length) {
            if (r.offset() < nw[r.shard()]) {
                stats.count("duplicate-report-dropped");
                return; // already seen (replay overlap)
            }
            nw[r.shard()] = r.offset() + 1;
        }
        reports.incrementAndGet();
        stats.report(sessionId, r.shard(), r.offset());
        Output o = r.output();
        stats.onOutput(o);
        long request = switch (o) {
            case Accepted a -> a.clOrdId();
            case Rejected a -> a.clOrdId();
            case Replaced a -> a.clOrdId();
            case CancelRejected a -> a.clOrdId();
            case DuplicateIgnored a -> a.clOrdId();
            case Cancelled c -> c.requestClOrdId();
            default -> 0;
        };
        if (request > 0) {
            complete(request, now, o.getClass().getSimpleName(), r.shard(), r.offset());
        }
    }

    private void onBusy(Wire.Busy b) {
        stats.count("busy");
        PendingOrder p;
        synchronized (pendingLock) {
            p = pending.remove(b.clOrdId());
            if (p != null) {
                busyRetries.add(p.message());
            }
        }
        if (p != null) {
            stats.response(sessionId, b.clOrdId(), "Busy", -1, -1, -1);
        }
    }

    private void complete(long clOrdId, long now, String type, int shard, long offset) {
        PendingOrder p;
        synchronized (pendingLock) {
            p = pending.remove(clOrdId);
        }
        if (p == null) {
            return;
        }
        long latency = p.intendedNanos() >= 0 ? now - p.intendedNanos() : -1;
        if (latency >= 0) {
            stats.latency(latency);
        }
        stats.response(sessionId, clOrdId, type, shard, offset, latency);
    }

    long[] nextWanted() {
        long[] nw = nextWanted;
        return nw == null ? new long[0] : Arrays.copyOf(nw, nw.length);
    }

    private void closeSocket() {
        Socket s = socket;
        if (s != null) {
            try {
                s.close();
            } catch (IOException ignored) {
                // replacing it
            }
        }
    }

    @Override
    public synchronized void close() {
        closing = true;
        if (connected) {
            try {
                write(new Wire.Logout());
            } catch (IOException ignored) {
                // already gone
            }
        }
        connected = false;
        closeSocket();
    }
}
