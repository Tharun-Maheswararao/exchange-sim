package exsim.gateway;

import exsim.core.model.InputEvent;
import exsim.core.model.InputEvent.CancelOrder;
import exsim.core.model.InputEvent.NewOrder;
import exsim.core.model.InputEvent.ReplaceOrder;
import exsim.protocol.EventCodec;
import exsim.protocol.Wire;
import exsim.protocol.Wire.CancelMsg;
import exsim.protocol.Wire.Heartbeat;
import exsim.protocol.Wire.Logon;
import exsim.protocol.Wire.Logout;
import exsim.protocol.Wire.NewOrderMsg;
import exsim.protocol.Wire.ReplaceMsg;
import exsim.protocol.WireCodec;
import exsim.risk.RiskBook;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One instance per connection. Runs on the channel's event loop, so a session's messages
 * reach the order log in the order they arrived on the socket.
 *
 * <p>Logon runs off the event loop: it takes ownership of the account (waiting for another
 * gateway's lease to expire if needed), seeds the account's risk state from the risk
 * service if this gateway is taking it over, then acknowledges and attaches delivery.
 */
final class GatewayHandler extends SimpleChannelInboundHandler<ByteBuf> {
    private static final Logger log = LoggerFactory.getLogger(GatewayHandler.class);

    private final GatewayContext g;
    private final RiskBook risk;
    private Session session;
    private boolean logonPending;

    GatewayHandler(GatewayContext g) {
        this.g = g;
        this.risk = g.risk();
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
            if (m instanceof Logon logon && !logonPending) {
                logon(ctx, logon);
            } else if (!(m instanceof Heartbeat && logonPending)) {
                violation(ctx, "message before logon completed");
            }
            return;
        }
        try {
            switch (m) {
                case NewOrderMsg n -> {
                    NewOrder order = new NewOrder(session.sessionId, n.clOrdId(), session.account, n.symbol(), n.side(),
                            n.type(), n.qty(), n.price());
                    RiskBook.Decision d = risk.checkNewOrder(session.account, n.clOrdId(), n.symbol(), n.side(),
                            n.type(), n.qty(), n.price());
                    if (d != RiskBook.Decision.OK) {
                        g.metrics().riskRejected.incrementAndGet();
                        session.send(new Wire.RiskRejected(n.clOrdId(), d.wireCode));
                    } else {
                        submit(n.symbol(), n.clOrdId(), order);
                    }
                }
                case CancelMsg c -> submit(c.symbol(), c.clOrdId(),
                        new CancelOrder(session.sessionId, c.clOrdId(), c.origClOrdId()));
                case ReplaceMsg r -> {
                    RiskBook.Decision d = risk.checkReplace(session.account, r.newQty());
                    if (d != RiskBook.Decision.OK) {
                        g.metrics().riskRejected.incrementAndGet();
                        session.send(new Wire.RiskRejected(r.clOrdId(), d.wireCode));
                    } else {
                        submit(r.symbol(), r.clOrdId(), new ReplaceOrder(session.sessionId, r.clOrdId(),
                                r.origClOrdId(), r.newQty(), r.newPrice()));
                    }
                }
                case Heartbeat h -> { }
                case Logout o -> ctx.close();
                default -> violation(ctx, "unexpected message " + m.getClass().getSimpleName());
            }
        } catch (IllegalArgumentException e) {
            violation(ctx, e.getMessage());
        }
    }

    private void logon(ChannelHandlerContext ctx, Logon logon) {
        logonPending = true;
        long account = logon.sessionId(); // one account per session
        Channel ch = ctx.channel();
        g.logonExecutor().execute(() -> {
            if (!acquireOwnership(account)) {
                reject(ch, Wire.LogonRejected.OWNED_ELSEWHERE);
                return;
            }
            Session s = new Session(logon.sessionId(), account, ch);
            if (g.sessions().putIfAbsent(s.sessionId, s) != null) {
                reject(ch, Wire.LogonRejected.ALREADY_CONNECTED);
                return;
            }
            RiskSnapshotClient.Snapshot seed = null;
            if (!risk.tracks(account)) {
                seed = g.riskClient() == null ? null : g.riskClient().fetch(account).orElse(null);
                if (seed == null) {
                    if (g.riskClient() != null) {
                        log.warn("risk service unavailable: account {} starts with empty risk state", account);
                    }
                    risk.track(account);
                }
            }
            RiskSnapshotClient.Snapshot finalSeed = seed;
            ch.eventLoop().execute(() -> {
                if (!ch.isActive()) {
                    g.sessions().remove(s.sessionId, s);
                    return;
                }
                session = s;
                s.send(new Wire.LogonAck(g.shardMap().shards()));
                g.delivery().attach(s, logon.resume(), finalSeed);
            });
        });
    }

    /** Waits up to the configured time for another gateway's ownership lease to lapse. */
    private boolean acquireOwnership(long account) {
        if (g.ownership() == null) {
            return true;
        }
        long deadline = System.nanoTime() + g.ownershipWaitMillis() * 1_000_000L;
        while (true) {
            if (g.ownership().acquire(account)) {
                return true;
            }
            if (System.nanoTime() > deadline) {
                return false;
            }
            try {
                Thread.sleep(250);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    private void reject(Channel ch, int reason) {
        g.metrics().logonsRejected.incrementAndGet();
        ch.writeAndFlush(Unpooled.wrappedBuffer(WireCodec.encode(new Wire.LogonRejected(reason))))
                .addListener(ChannelFutureListener.CLOSE);
    }

    private void submit(String symbol, long clOrdId, InputEvent event) {
        try {
            g.orderLog().append(g.shardMap().shardOf(symbol), session.sessionId, EventCodec.encode(event), epochNanos(),
                    () -> session.channel.close());
            g.metrics().ordersAppended.incrementAndGet();
            if (session.outstanding.incrementAndGet() > g.maxOutstanding() && session.pauseReading()) {
                g.metrics().readPauses.incrementAndGet();
            }
        } catch (OrderLog.BusyException e) {
            g.metrics().busy.incrementAndGet();
            risk.release(session.account, clOrdId); // it never reached the log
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
            if (idle.state() == IdleState.READER_IDLE && !(logonPending && session == null)) {
                violation(ctx, "no heartbeat"); // clients only heartbeat once logged on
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
            g.sessions().remove(session.sessionId, session);
            g.delivery().detach(session);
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
