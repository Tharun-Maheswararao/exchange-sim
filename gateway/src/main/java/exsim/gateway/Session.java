package exsim.gateway;

import exsim.protocol.Wire;
import exsim.protocol.WireCodec;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;

/** A logged-on client session. Writes are thread-safe: Netty queues them on the channel's event loop. */
final class Session {
    final long sessionId;
    final long account;
    final Channel channel;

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
}
