package exsim.protocol;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import exsim.core.MatchingEngine;
import exsim.core.model.InputEvent;
import exsim.core.model.InputEvent.CancelOrder;
import exsim.core.model.InputEvent.EndOfDay;
import exsim.core.model.InputEvent.Halt;
import exsim.core.model.InputEvent.MassCancel;
import exsim.core.model.InputEvent.NewOrder;
import exsim.core.model.InputEvent.ReplaceOrder;
import exsim.core.model.InputEvent.Resume;
import exsim.core.model.OrdType;
import exsim.core.model.Output;
import exsim.core.model.Side;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class CodecRoundTripTest {

    private static final List<InputEvent> EVENTS = List.of(
            new NewOrder(1, 1, 11, "AAA", Side.BUY, OrdType.LIMIT, 100, 1_000_000),
            new NewOrder(2, 1, 22, "AAA", Side.SELL, OrdType.LIMIT, 40, 1_000_000),
            new NewOrder(3, 1, 33, "AAA", Side.SELL, OrdType.IOC, 500, 990_000),
            new NewOrder(1, 2, 11, "BBB", Side.SELL, OrdType.MARKET, 10, 0),
            new NewOrder(1, 3, 11, "BBB", Side.SELL, OrdType.LIMIT, 0, 250_000),
            new NewOrder(4, 1, 44, "AAA", Side.SELL, OrdType.LIMIT, 50, 1_000_100),
            new ReplaceOrder(4, 2, 1, 30, 1_000_100),
            new ReplaceOrder(4, 3, 2, 30, 1_000_200),
            new CancelOrder(4, 4, 99),
            new NewOrder(4, 4, 44, "AAA", Side.SELL, OrdType.LIMIT, 1, 1_000_000),
            new Halt("BBB"),
            new Resume("BBB"),
            new NewOrder(5, 1, 55, "ZZZZZZZZ", Side.BUY, OrdType.LIMIT, 7, 5_000),
            new MassCancel(MassCancel.Scope.SESSION, 5),
            new EndOfDay());

    @Test
    void eventsRoundTrip() {
        for (InputEvent e : EVENTS) {
            assertEquals(e, EventCodec.decode(EventCodec.encode(e)));
        }
    }

    @Test
    void everyOutputTypeRoundTripsThroughAllEnvelopes() {
        MatchingEngine engine = new MatchingEngine(2);
        List<Output> outputs = new ArrayList<>();
        long offset = 0;
        for (InputEvent e : EVENTS) {
            outputs.addAll(engine.apply(offset++, e));
        }
        Set<Class<?>> seen = new HashSet<>();
        long src = 100;
        for (Output o : outputs) {
            seen.add(o.getClass());
            assertEquals(o, OutputCodec.decode(OutputCodec.encode(o)));
            assertEquals(new ExecRecord.Report(src, o), ExecRecord.decode(new ExecRecord.Report(src, o).encode()));
            Wire.Report wire = new Wire.Report(2, src, o);
            byte[] frame = WireCodec.encode(wire);
            assertEquals(wire, WireCodec.decode(frame, 2, frame.length - 2));
            src++;
        }
        assertTrue(seen.size() >= 12, "expected most output types, saw " + seen);
    }

    @Test
    void riskLimitsRoundTrip() {
        RiskLimits l = new RiskLimits(1_000, 250_000, 50, 10_000, true);
        assertEquals(l, RiskLimits.decode(l.encode()));
        assertEquals(42L, RiskLimits.account(RiskLimits.key(42)));
    }

    @Test
    void checkpointRoundTrips() {
        ExecRecord cp = new ExecRecord.Checkpoint(12_345, 0xDEADBEEFCAFEL);
        assertEquals(cp, ExecRecord.decode(cp.encode()));
    }

    @Test
    void clientMessagesRoundTrip() {
        List<Wire> messages = List.of(
                new Wire.Heartbeat(), new Wire.Logout(),
                new Wire.NewOrderMsg(7, "AAPL", Side.BUY, OrdType.IOC, 300, 1_234_500),
                new Wire.CancelMsg(8, 7, "AAPL"), new Wire.ReplaceMsg(9, 7, "AAPL", 200, 1_234_600),
                new Wire.LogonAck(4), new Wire.LogonRejected(Wire.LogonRejected.ALREADY_CONNECTED),
                new Wire.Busy(10), new Wire.Watermark(3, 987_654),
                new Wire.RiskRejected(11, Wire.RiskRejected.MAX_POSITION));
        for (Wire m : messages) {
            byte[] frame = WireCodec.encode(m);
            assertEquals(frame.length - 2, (frame[0] & 0xFF) | (frame[1] & 0xFF) << 8, "length prefix");
            assertEquals(m, WireCodec.decode(frame, 2, frame.length - 2));
        }
    }

    @Test
    void logonRoundTrips() {
        byte[] cred = new byte[16];
        cred[3] = 9;
        Wire.Logon logon = new Wire.Logon(42, cred, new long[] {Wire.NO_POSITION, 17, 0});
        byte[] frame = WireCodec.encode(logon);
        Wire.Logon back = assertInstanceOf(Wire.Logon.class, WireCodec.decode(frame, 2, frame.length - 2));
        assertEquals(42, back.sessionId());
        assertArrayEquals(cred, back.credentials());
        assertArrayEquals(logon.resume(), back.resume());
    }

    @Test
    void truncatedInputIsRejected() {
        byte[] frame = WireCodec.encode(new Wire.CancelMsg(8, 7, "AAPL"));
        assertThrows(IllegalArgumentException.class, () -> WireCodec.decode(frame, 2, frame.length - 3));
        byte[] event = EventCodec.encode(EVENTS.get(0));
        assertThrows(IllegalArgumentException.class, () -> EventCodec.decode(java.util.Arrays.copyOf(event, 20)));
    }

    @Test
    void shardMapIsStableAndInRange() {
        ShardMap map = new ShardMap(4);
        int[] counts = new int[4];
        for (int i = 0; i < 400; i++) {
            int s = map.shardOf("S" + i);
            assertEquals(s, new ShardMap(4).shardOf("S" + i));
            counts[s]++;
        }
        for (int c : counts) {
            assertTrue(c > 50, "skewed shard distribution");
        }
    }
}
