package exsim.gateway;

import exsim.protocol.Wire;
import exsim.protocol.WireCodec;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A logged-on client session. Writes are thread-safe: Netty queues them on the channel's
 * event loop. Backpressure (plan section 13): when a session has too many orders without a
 * response, the gateway stops reading its socket until responses catch up.
 */
final class Session {
    final long sessionId;
    final long account;
    final Channel channel;
    final AtomicLong outstanding = new AtomicLong();
    private volatile boolean paused;

    Session(long sessionId, long account, Channel channel) {
        this.sessionId = sessionId;
        this.account = account;
        this.channel = channel;
    }

    void write(Wire m) {
        channel.write(Unpooled.wrappedBuffer(WireCodec.encode(m)));
    }

    void flush() {
        channel.flush();
    }

    void send(Wire m) {
        channel.writeAndFlush(Unpooled.wrappedBuffer(WireCodec.encode(m)));
    }

    /** Returns true if this call paused reading. */
    boolean pauseReading() {
        if (paused) {
            return false;
        }
        paused = true;
        channel.config().setAutoRead(false);
        return true;
    }

    void resumeReading() {
        if (paused) {
            paused = false;
            channel.config().setAutoRead(true);
        }
    }

    boolean paused() {
        return paused;
    }
}
