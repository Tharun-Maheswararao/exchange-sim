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
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** One client session over a plain blocking socket. */
final class Client implements AutoCloseable {
    /** Request clOrdId → intended send time (System.nanoTime), or -1 if not paced. */
    final ConcurrentHashMap<Long, Long> pending = new ConcurrentHashMap<>();
    final long sessionId;
    private final Socket socket;
    private final OutputStream out;
    private final DataInputStream in;
    private final Stats stats;
    private final CountDownLatch loggedOn = new CountDownLatch(1);
    private volatile boolean closing;
    /** Every engine report received (exec reports of all kinds). */
    final java.util.concurrent.atomic.AtomicLong reports = new java.util.concurrent.atomic.AtomicLong();
    /** Latest watermark per shard. */
    final ConcurrentHashMap<Integer, Long> watermarks = new ConcurrentHashMap<>();

    Client(String host, int port, long sessionId, Stats stats) throws IOException {
        this(host, port, sessionId, stats, new long[0]);
    }

    Client(String host, int port, long sessionId, Stats stats, long[] resume) throws IOException {
        this.sessionId = sessionId;
        this.stats = stats;
        this.socket = new Socket();
        socket.setTcpNoDelay(true);
        socket.connect(new InetSocketAddress(host, port), 5_000);
        this.out = new BufferedOutputStream(socket.getOutputStream(), 1 << 16);
        this.in = new DataInputStream(socket.getInputStream());
        Thread reader = new Thread(this::readLoop, "client-" + sessionId);
        reader.setDaemon(true);
        reader.start();
        send(new Wire.Logon(sessionId, new byte[WireCodec.CREDENTIAL_BYTES], resume), true);
        try {
            if (!loggedOn.await(10, TimeUnit.SECONDS)) {
                throw new IOException("no logon ack for session " + sessionId);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted", e);
        }
    }

    synchronized void send(Wire m, boolean flush) throws IOException {
        out.write(WireCodec.encode(m));
        if (flush) {
            out.flush();
        }
    }

    synchronized void flush() throws IOException {
        out.flush();
    }

    private void readLoop() {
        byte[] body = new byte[WireCodec.MAX_FRAME];
        try {
            while (true) {
                int len = Short.toUnsignedInt(Short.reverseBytes(in.readShort()));
                in.readFully(body, 0, len);
                long now = System.nanoTime();
                Wire m = WireCodec.decode(body, 0, len);
                switch (m) {
                    case Wire.LogonAck a -> loggedOn.countDown();
                    case Wire.LogonRejected r -> {
                        stats.count("logon-rejected");
                        loggedOn.countDown();
                    }
                    case Wire.Report r -> onReport(r, now);
                    case Wire.Busy b -> {
                        stats.count("busy");
                        complete(b.clOrdId(), now, "busy", -1, -1);
                    }
                    case Wire.Watermark w -> {
                        stats.count("watermark");
                        watermarks.put(w.shard(), w.offset());
                    }
                    case Wire.Heartbeat h -> { }
                    default -> stats.count("unexpected");
                }
            }
        } catch (EOFException e) {
            if (!closing) {
                stats.count("disconnected");
            }
        } catch (IOException | RuntimeException e) {
            if (!closing) {
                stats.count("reader-error");
                System.err.println("session " + sessionId + " reader: " + e);
            }
        }
    }

    private void onReport(Wire.Report r, long now) {
        reports.incrementAndGet();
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

    private void complete(long clOrdId, long now, String type, int shard, long offset) {
        Long intended = pending.remove(clOrdId);
        if (intended == null) {
            return;
        }
        long latency = intended >= 0 ? now - intended : -1;
        if (latency >= 0) {
            stats.latency(latency);
        }
        stats.response(sessionId, clOrdId, type, shard, offset, latency);
    }

    @Override
    public void close() {
        closing = true;
        try {
            send(new Wire.Logout(), true);
        } catch (IOException ignored) {
            // already gone
        }
        try {
            socket.close();
        } catch (IOException ignored) {
            // closing anyway
        }
    }
}
