package exsim.gateway;

import exsim.core.model.InputEvent;
import exsim.core.model.InputEvent.CancelOrder;
import exsim.core.model.InputEvent.NewOrder;
import exsim.core.model.InputEvent.ReplaceOrder;
import exsim.protocol.EventCodec;
import exsim.protocol.ShardMap;
import exsim.protocol.Wire;
import exsim.protocol.Wire.CancelMsg;
import exsim.protocol.Wire.Heartbeat;
import exsim.protocol.Wire.Logon;
import exsim.protocol.Wire.Logout;
import exsim.protocol.Wire.NewOrderMsg;
import exsim.protocol.Wire.ReplaceMsg;
import exsim.protocol.WireCodec;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import java.time.Instant;
import java.util.concurrent.ConcurrentMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One instance per connection. Runs on the channel's event loop, so a session's messages
 * reach the order log in the order they arrived on the socket.
 */
final class GatewayHandler extends SimpleChannelInboundHandler<ByteBuf> {
    private static final Logger log = LoggerFactory.getLogger(GatewayHandler.class);

    private final ConcurrentMap<Long, Session> sessions;
    private final OrderLog orderLog;
    private final Delivery delivery;
    private final ShardMap shardMap;
    private Session session;

    GatewayHandler(ConcurrentMap<Long, Session> sessions, OrderLog orderLog, Delivery delivery, ShardMap shardMap) {
        this.sessions = sessions;
        this.orderLog = orderLog;
        this.delivery = delivery;
        this.shardMap = shardMap;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, ByteBuf frame) {
        byte[] body = new byte[frame.readableBytes()];
        frame.readBytes(body);
        Wire m;
        try {
            m = WireCodec.decode(body);
        } catch (IllegalArgumentException e) {
            violation(ctx, "malformed message: " + e.getMessage());
            return;
        }
        if (session == null) {
            if (m instanceof Logon logon) {
                logon(ctx, logon);
            } else {
                violation(ctx, "message before logon");
            }
            return;
        }
        try {
            switch (m) {
                case NewOrderMsg n -> submit(n.symbol(), n.clOrdId(), new NewOrder(session.sessionId, n.clOrdId(),
                        session.account, n.symbol(), n.side(), n.type(), n.qty(), n.price()));
                case CancelMsg c -> submit(c.symbol(), c.clOrdId(),
                        new CancelOrder(session.sessionId, c.clOrdId(), c.origClOrdId()));
                case ReplaceMsg r -> submit(r.symbol(), r.clOrdId(),
                        new ReplaceOrder(session.sessionId, r.clOrdId(), r.origClOrdId(), r.newQty(), r.newPrice()));
                case Heartbeat h -> { }
                case Logout o -> ctx.close();
                default -> violation(ctx, "unexpected message " + m.getClass().getSimpleName());
            }
        } catch (IllegalArgumentException e) {
            violation(ctx, e.getMessage());
        }
    }

    private void logon(ChannelHandlerContext ctx, Logon logon) {
        // Week 2: one account per session. Account ownership and risk arrive in Weeks 3-4.
        Session s = new Session(logon.sessionId(), logon.sessionId(), ctx.channel());
        if (sessions.putIfAbsent(s.sessionId, s) != null) {
            ctx.writeAndFlush(Unpooled.wrappedBuffer(WireCodec.encode(
                    new Wire.LogonRejected(Wire.LogonRejected.ALREADY_CONNECTED)))).addListener(ChannelFutureListener.CLOSE);
            return;
        }
        session = s;
        s.send(new Wire.LogonAck(shardMap.shards()));
        delivery.attach(s, logon.resume());
    }

    private void submit(String symbol, long clOrdId, InputEvent event) {
        try {
            orderLog.append(shardMap.shardOf(symbol), session.sessionId, EventCodec.encode(event), epochNanos(),
                    () -> session.channel.close());
        } catch (OrderLog.BusyException e) {
            session.send(new Wire.Busy(clOrdId));
        }
    }

    private void violation(ChannelHandlerContext ctx, String why) {
        log.warn("closing {}: {}", ctx.channel().remoteAddress(), why);
        ctx.close();
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent idle) {
            if (idle.state() == IdleState.READER_IDLE) {
                violation(ctx, "no heartbeat");
            } else if (idle.state() == IdleState.WRITER_IDLE && session != null) {
                session.send(new Heartbeat());
            }
            return;
        }
        super.userEventTriggered(ctx, evt);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        if (session != null) {
            sessions.remove(session.sessionId, session);
            delivery.detach(session);
        }
        super.channelInactive(ctx);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        violation(ctx, cause.toString());
    }

    private static long epochNanos() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000_000L + now.getNano();
    }
}
