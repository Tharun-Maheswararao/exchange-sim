package exsim.protocol;

import exsim.core.codec.Canonical;
import exsim.core.codec.CanonicalReader;
import java.nio.ByteBuffer;

/**
 * Per-account pre-trade limits, published on the compacted {@code risk-limits} topic
 * (key: i64 account). {@code maxNotional} is in whole dollars; prices carry 4 decimals.
 */
public record RiskLimits(long maxOrderQty, long maxNotional, long maxOpenOrders, long maxPosition, boolean blocked) {

    /** Limits that never bind on ITCH replay flow (plan 8.4, replay profile). */
    public static final RiskLimits REPLAY_PROFILE = new RiskLimits(10_000_000, 10_000_000_000L, 1_000_000, 1_000_000_000,
            false);

    public RiskLimits withBlocked(boolean b) {
        return new RiskLimits(maxOrderQty, maxNotional, maxOpenOrders, maxPosition, b);
    }

    public byte[] encode() {
        return new Canonical(40).u8(1).i64(maxOrderQty).i64(maxNotional).i64(maxOpenOrders).i64(maxPosition)
                .bool(blocked).toByteArray();
    }

    public static RiskLimits decode(byte[] value) {
        CanonicalReader r = new CanonicalReader(value);
        int version = r.u8();
        if (version != 1) {
            throw new IllegalArgumentException("unknown risk limits version " + version);
        }
        RiskLimits l = new RiskLimits(r.i64(), r.i64(), r.i64(), r.i64(), r.bool());
        if (r.remaining() != 0) {
            throw new IllegalArgumentException("trailing bytes in risk limits");
        }
        return l;
    }

    public static byte[] key(long account) {
        return ByteBuffer.allocate(8).putLong(account).array();
    }

    public static long account(byte[] key) {
        return ByteBuffer.wrap(key).getLong();
    }
}
