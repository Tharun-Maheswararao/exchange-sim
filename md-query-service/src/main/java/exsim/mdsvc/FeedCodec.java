package exsim.mdsvc;

import exsim.core.model.Side;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * ITCH 5.0-style feed messages (spec/md-feed.md). Big-endian, each framed as
 * {@code u16 length | message} like an ITCH file. Message layouts follow ITCH 5.0, so an
 * ITCH parser such as the C++ feed handler can read them; the 8-byte order reference is
 * the engine order id (shard in the top 8 bits, offset in the low 56).
 */
final class FeedCodec {
    static final char SNAPSHOT_START = 'R';
    static final char SNAPSHOT_END = 'r';
    static final char END_OF_DAY = 'C';

    private FeedCodec() {
    }

    private static ByteBuffer header(char type, int length, int locate, long ts) {
        ByteBuffer b = ByteBuffer.allocate(2 + length);
        b.putShort((short) length);
        b.put((byte) type).putShort((short) locate).putShort((short) 0);
        b.putShort((short) (ts >>> 32)).putInt((int) ts);
        return b;
    }

    private static byte[] stock(String symbol) {
        return String.format("%-8s", symbol).getBytes(StandardCharsets.US_ASCII);
    }

    private static int u32(long v) {
        if (v < 0 || v > 0xFFFF_FFFFL) {
            throw new IllegalArgumentException("does not fit u32: " + v);
        }
        return (int) v;
    }

    /** 'R' stock directory (39 bytes): only locate and stock are meaningful. */
    static byte[] directory(int locate, long ts, String symbol) {
        ByteBuffer b = header('R', 39, locate, ts);
        b.put(stock(symbol));
        return b.array(); // remaining ITCH fields left as zero
    }

    /** 'A' add order (36 bytes). */
    static byte[] add(int locate, long ts, long ref, Side side, long shares, String symbol, long price) {
        return header('A', 36, locate, ts).putLong(ref).put((byte) (side == Side.BUY ? 'B' : 'S')).putInt(u32(shares))
                .put(stock(symbol)).putInt(u32(price)).array();
    }

    /** 'E' order executed (31 bytes). */
    static byte[] executed(int locate, long ts, long ref, long shares, long matchNumber) {
        return header('E', 31, locate, ts).putLong(ref).putInt(u32(shares)).putLong(matchNumber).array();
    }

    /** 'X' order cancel, partial (23 bytes). */
    static byte[] cancel(int locate, long ts, long ref, long cancelledShares) {
        return header('X', 23, locate, ts).putLong(ref).putInt(u32(cancelledShares)).array();
    }

    /** 'D' order delete (19 bytes). */
    static byte[] delete(int locate, long ts, long ref) {
        return header('D', 19, locate, ts).putLong(ref).array();
    }

    /** 'H' stock trading action (25 bytes): 'H' halted, 'T' trading. */
    static byte[] trading(int locate, long ts, String symbol, boolean halted) {
        return header('H', 25, locate, ts).put(stock(symbol)).put((byte) (halted ? 'H' : 'T')).put((byte) 0)
                .put(new byte[4]).array();
    }

    /** 'S' system event (12 bytes). Codes: 'R' snapshot start, 'r' snapshot end, 'C' end of day. */
    static byte[] system(long ts, char code) {
        return header('S', 12, 0, ts).put((byte) code).array();
    }

    /** 'G' book digest (custom, 27 bytes): the engine's per-symbol digest at EndOfDay. */
    static byte[] digest(int locate, long ts, String symbol, long digest) {
        return header('G', 27, locate, ts).put(stock(symbol)).putLong(digest).array();
    }

    /** ITCH timestamps are nanoseconds since midnight (UTC here). */
    static long nanosSinceMidnight(long epochNanos) {
        return Math.floorMod(epochNanos, 86_400_000_000_000L);
    }
}
