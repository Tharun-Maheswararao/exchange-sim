package exsim.gateway;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import exsim.core.model.InputEvent;
import exsim.core.model.InputEvent.CancelOrder;
import exsim.core.model.InputEvent.NewOrder;
import exsim.core.model.OrdType;
import exsim.core.model.Side;
import exsim.protocol.EventCodec;
import exsim.protocol.ShardMap;
import exsim.protocol.Wire;
import exsim.protocol.WireCodec;
import exsim.protocol.RiskLimits;
import exsim.risk.RiskBook;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.junit.jupiter.api.Test;

class GatewayHandlerTest {

    record Appended(int shard, long session, InputEvent event) {
    }

    static final class MemoryLog implements OrderLog {
        final List<Appended> records = new ArrayList<>();
        boolean busy;

        @Override
        public void append(int shard, long sessionId, byte[] value, long gatewayNs, Runnable onFailure) {
            if (busy) {
                throw new BusyException(null);
            }
            records.add(new Appended(shard, sessionId, EventCodec.decode(value)));
        }
    }

    static final class MemoryDelivery implements Delivery {
        final Map<Long, long[]> attached = new HashMap<>();
        final List<Long> detached = new ArrayList<>();

        @Override
        public void attach(Session session, long[] resume, RiskSnapshotClient.Snapshot seed) {
            attached.put(session.sessionId, resume);
        }

        @Override
        public void detach(Session session) {
            detached.add(session.sessionId);
        }
    }

    private final ConcurrentMap<Long, Session> sessions = new ConcurrentHashMap<>();
    private final MemoryLog orderLog = new MemoryLog();
    private final MemoryDelivery delivery = new MemoryDelivery();
    private final ShardMap shards = new ShardMap(4);
    private final RiskBook risk = new RiskBook(RiskLimits.REPLAY_PROFILE);

    private final GatewayMetrics metrics = new GatewayMetrics();
    private long maxOutstanding = 10_000;

    private EmbeddedChannel channel() {
        GatewayContext g = new GatewayContext(sessions, orderLog, delivery, shards, risk, null, null, metrics,
                Runnable::run, 0, maxOutstanding);
        return new EmbeddedChannel(GatewayServer.frameDecoder(), new GatewayHandler(g));
    }

    private static void send(EmbeddedChannel ch, Wire m) {
        ch.writeInbound(Unpooled.wrappedBuffer(WireCodec.encode(m)));
        ch.runPendingTasks(); // logon completes on the event loop
    }

    private static Wire receive(EmbeddedChannel ch) {
        ByteBuf buf = ch.readOutbound();
        byte[] frame = new byte[buf.readableBytes()];
        buf.readBytes(frame);
        buf.release();
        return WireCodec.decode(frame, 2, frame.length - 2);
    }

    private static Wire.Logon logon(long session, long... resume) {
        return new Wire.Logon(session, new byte[WireCodec.CREDENTIAL_BYTES], resume);
    }

    @Test
    void logonAcksAndAttachesWithResumeVector() {
        EmbeddedChannel ch = channel();
        send(ch, logon(7, 10, Wire.NO_POSITION, 3, 4));
        assertEquals(new Wire.LogonAck(4), receive(ch));
        assertEquals(10, delivery.attached.get(7L)[0]);
    }

    @Test
    void preservesPerSessionOrderAcrossInterleavedSessions() {
        List<EmbeddedChannel> channels = new ArrayList<>();
        for (long s = 1; s <= 3; s++) {
            EmbeddedChannel ch = channel();
            send(ch, logon(s));
            receive(ch);
            channels.add(ch);
        }
        for (long cl = 1; cl <= 200; cl++) {
            for (int s = 0; s < 3; s++) {
                send(channels.get(s), new Wire.NewOrderMsg(cl, "SYM" + (cl % 5), Side.BUY, OrdType.LIMIT, 10, 1_000_000));
            }
        }
        Map<String, Long> lastPerSessionAndShard = new HashMap<>();
        for (Appended a : orderLog.records) {
            NewOrder o = (NewOrder) a.event();
            assertEquals(a.session(), o.sessionId());
            assertEquals(a.session(), o.account(), "account comes from the session, not the client");
            assertEquals(shards.shardOf(o.symbol()), a.shard());
            String key = a.session() + "/" + a.shard();
            long prev = lastPerSessionAndShard.getOrDefault(key, 0L);
            assertTrue(o.clOrdId() > prev, "out of order for " + key);
            lastPerSessionAndShard.put(key, o.clOrdId());
        }
        assertEquals(600, orderLog.records.size());
    }

    @Test
    void cancelIsRoutedToTheSymbolsShard() {
        EmbeddedChannel ch = channel();
        send(ch, logon(5));
        receive(ch);
        send(ch, new Wire.CancelMsg(2, 1, "MSFT"));
        Appended a = orderLog.records.get(0);
        assertEquals(new CancelOrder(5, 2, 1), a.event());
        assertEquals(shards.shardOf("MSFT"), a.shard());
    }

    @Test
    void secondLogonForTheSameSessionIsRejected() {
        EmbeddedChannel first = channel();
        send(first, logon(9));
        receive(first);
        EmbeddedChannel second = channel();
        send(second, logon(9));
        assertEquals(new Wire.LogonRejected(Wire.LogonRejected.ALREADY_CONNECTED), receive(second));
        assertFalse(second.isOpen());
        assertTrue(first.isOpen());
    }

    @Test
    void busyLogRepliesBusyAndKeepsTheSession() {
        EmbeddedChannel ch = channel();
        send(ch, logon(3));
        receive(ch);
        orderLog.busy = true;
        send(ch, new Wire.NewOrderMsg(1, "AAPL", Side.SELL, OrdType.LIMIT, 10, 1_000_000));
        assertEquals(new Wire.Busy(1), receive(ch));
        assertTrue(ch.isOpen());
    }

    @Test
    void riskRejectNeverReachesTheLog() {
        risk.setLimits(12, new RiskLimits(100, 10_000_000, 10, 1_000_000, false));
        EmbeddedChannel ch = channel();
        send(ch, logon(12));
        receive(ch);
        send(ch, new Wire.NewOrderMsg(1, "AAPL", Side.BUY, OrdType.LIMIT, 101, 1_000_000));
        assertEquals(new Wire.RiskRejected(1, Wire.RiskRejected.MAX_ORDER_QTY), receive(ch));
        assertTrue(orderLog.records.isEmpty());
        risk.setLimits(12, RiskLimits.REPLAY_PROFILE.withBlocked(true));
        send(ch, new Wire.NewOrderMsg(2, "AAPL", Side.BUY, OrdType.LIMIT, 1, 1_000_000));
        assertEquals(new Wire.RiskRejected(2, Wire.RiskRejected.BLOCKED), receive(ch));
        send(ch, new Wire.CancelMsg(3, 1, "AAPL"));
        assertEquals(1, orderLog.records.size(), "cancels pass a blocked account");
    }

    @Test
    void busyReleasesTheRiskReservation() {
        EmbeddedChannel ch = channel();
        send(ch, logon(13));
        receive(ch);
        orderLog.busy = true;
        send(ch, new Wire.NewOrderMsg(1, "AAPL", Side.BUY, OrdType.LIMIT, 500, 1_000_000));
        receive(ch);
        assertEquals(0, risk.exposure(13, "AAPL", Side.BUY));
        assertEquals(0, risk.openOrders(13));
    }

    @Test
    void tooManyOutstandingOrdersPausesReading() {
        maxOutstanding = 3;
        EmbeddedChannel ch = channel();
        send(ch, logon(14));
        receive(ch);
        for (long cl = 1; cl <= 4; cl++) {
            send(ch, new Wire.NewOrderMsg(cl, "AAPL", Side.BUY, OrdType.LIMIT, 1, 1_000_000));
        }
        assertFalse(ch.config().isAutoRead(), "reading paused after the 4th unanswered order");
        assertEquals(1, metrics.readPauses.get());
        Session s = sessions.get(14L);
        s.outstanding.set(0);
        s.resumeReading();
        assertTrue(ch.config().isAutoRead());
    }

    @Test
    void orderBeforeLogonClosesTheConnection() {
        EmbeddedChannel ch = channel();
        send(ch, new Wire.NewOrderMsg(1, "AAPL", Side.SELL, OrdType.LIMIT, 10, 1_000_000));
        assertFalse(ch.isOpen());
        assertTrue(orderLog.records.isEmpty());
    }

    @Test
    void invalidClOrdIdClosesTheConnection() {
        EmbeddedChannel ch = channel();
        send(ch, logon(4));
        receive(ch);
        send(ch, new Wire.NewOrderMsg(0, "AAPL", Side.SELL, OrdType.LIMIT, 10, 1_000_000));
        assertFalse(ch.isOpen());
        assertTrue(orderLog.records.isEmpty());
    }

    @Test
    void disconnectDetachesAndFreesTheSession() {
        EmbeddedChannel ch = channel();
        send(ch, logon(11));
        receive(ch);
        ch.close();
        assertEquals(List.of(11L), delivery.detached);
        assertFalse(sessions.containsKey(11L));
        EmbeddedChannel again = channel();
        send(again, logon(11));
        assertInstanceOf(Wire.LogonAck.class, receive(again));
    }
}
