package exsim.replayer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import exsim.core.model.OrdType;
import exsim.core.model.Side;
import exsim.protocol.Wire;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Builds real ITCH 5.0 byte layouts and checks parsing and mapping end to end. */
class OrderMapperTest {

    private static ByteBuffer header(char type, int len, int locate, long ns) {
        ByteBuffer b = ByteBuffer.allocate(len);
        b.put((byte) type).putShort((short) locate).putShort((short) 0);
        b.putShort((short) (ns >>> 32)).putInt((int) ns);
        return b;
    }

    private static byte[] stock(String s) {
        return String.format("%-8s", s).getBytes(StandardCharsets.US_ASCII);
    }

    static byte[] add(long ns, long ref, char side, long shares, String sym, long price) {
        return header('A', 36, 1, ns).putLong(ref).put((byte) side).putInt((int) shares).put(stock(sym))
                .putInt((int) price).array();
    }

    static byte[] executed(long ns, long ref, long shares, long match) {
        return header('E', 31, 1, ns).putLong(ref).putInt((int) shares).putLong(match).array();
    }

    static byte[] executedWithPrice(long ns, long ref, long shares, long match, long price) {
        return header('C', 36, 1, ns).putLong(ref).putInt((int) shares).putLong(match).put((byte) 'Y')
                .putInt((int) price).array();
    }

    static byte[] cancel(long ns, long ref, long shares) {
        return header('X', 23, 1, ns).putLong(ref).putInt((int) shares).array();
    }

    static byte[] delete(long ns, long ref) {
        return header('D', 19, 1, ns).putLong(ref).array();
    }

    static byte[] replace(long ns, long ref, long newRef, long shares, long price) {
        return header('U', 35, 1, ns).putLong(ref).putLong(newRef).putInt((int) shares).putInt((int) price).array();
    }

    private static byte[] file(byte[]... messages) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] m : messages) {
            out.write(m.length >>> 8);
            out.write(m.length & 0xFF);
            out.writeBytes(m);
        }
        return out.toByteArray();
    }

    private static List<OrderMapper.Planned> run(OrderMapper mapper, byte[]... messages) throws Exception {
        List<OrderMapper.Planned> plan = new ArrayList<>();
        ItchReader.read(new ByteArrayInputStream(file(messages)), (m, len) -> {
            mapper.onMessage(m, len, plan::add);
            return true;
        });
        return plan;
    }

    @Test
    void parsesFieldsAndMapsTheOrderLifecycle() throws Exception {
        OrderMapper mapper = new OrderMapper(Set.of("AAPL"), 8);
        long t = 34_200_000_000_000L; // 09:30:00
        List<OrderMapper.Planned> plan = run(mapper,
                add(t, 1001, 'B', 300, "AAPL", 2_930_100),
                add(t + 1, 1002, 'S', 50, "MSFT", 1_570_000),          // not selected
                executed(t + 2, 1001, 100, 77),
                executedWithPrice(t + 3, 1001, 20, 78, 2_930_000),
                cancel(t + 4, 1001, 30),
                replace(t + 5, 1001, 2001, 500, 2_931_000),
                delete(t + 6, 2001),
                delete(t + 7, 1002));                                  // not tracked

        assertEquals(6, plan.size());
        long owner = mapper.accountForRef(1001);

        Wire.NewOrderMsg add = assertInstanceOf(Wire.NewOrderMsg.class, plan.get(0).message());
        assertEquals(new Wire.NewOrderMsg(1, "AAPL", Side.BUY, OrdType.LIMIT, 300, 2_930_100), add);
        assertEquals(owner, plan.get(0).sessionId());
        assertEquals(t, plan.get(0).itchNs());

        Wire.NewOrderMsg ioc = assertInstanceOf(Wire.NewOrderMsg.class, plan.get(1).message());
        assertEquals(Side.SELL, ioc.side());
        assertEquals(OrdType.IOC, ioc.type());
        assertEquals(100, ioc.qty());
        assertEquals(2_930_100, ioc.price(), "E executes at the resting order's price");
        assertNotEquals(owner, plan.get(1).sessionId(), "aggressor must be another account");

        Wire.NewOrderMsg iocC = assertInstanceOf(Wire.NewOrderMsg.class, plan.get(2).message());
        assertEquals(2_930_000, iocC.price(), "C executes at the printed price");

        // X: 300 - 30 cancelled = 270 total (120 executed, 150 remaining)
        assertEquals(new Wire.ReplaceMsg(2, 1, "AAPL", 270, 2_930_100), plan.get(3).message());
        // U: total = 120 executed + 500 new shares
        assertEquals(new Wire.ReplaceMsg(3, 2, "AAPL", 620, 2_931_000), plan.get(4).message());
        assertEquals(new Wire.CancelMsg(4, 3, "AAPL"), plan.get(5).message());
        assertEquals(0, mapper.restingTracked());
        assertEquals(120L, mapper.itchExecutedShares.get("AAPL"));
    }

    @Test
    void aggressorAccountAlwaysDiffers() {
        OrderMapper mapper = new OrderMapper(Set.of("X"), 5);
        for (long resting = 1; resting <= 5; resting++) {
            for (long match = 0; match < 200; match++) {
                long a = mapper.aggressorAccount(resting, match);
                assertNotEquals(resting, a);
                assertEquals(true, a >= 1 && a <= 5);
            }
        }
    }

    @Test
    void timestampsAreParsedAsNanosSinceMidnight() {
        byte[] m = add(57_600_123_456_789L, 1, 'B', 1, "A", 1);
        assertEquals(57_600_123_456_789L, ItchReader.timestamp(m));
    }
}
