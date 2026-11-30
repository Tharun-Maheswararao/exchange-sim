package exsim.protocol;

import exsim.core.codec.Canonical;
import exsim.core.codec.CanonicalReader;
import exsim.core.model.OrdType;
import exsim.core.model.Side;
import exsim.protocol.Wire.Busy;
import exsim.protocol.Wire.CancelMsg;
import exsim.protocol.Wire.Heartbeat;
import exsim.protocol.Wire.Logon;
import exsim.protocol.Wire.LogonAck;
import exsim.protocol.Wire.LogonRejected;
import exsim.protocol.Wire.Logout;
import exsim.protocol.Wire.NewOrderMsg;
import exsim.protocol.Wire.ReplaceMsg;
import exsim.protocol.Wire.Report;
import exsim.protocol.Wire.Watermark;

/**
 * Frames are {@code u16 length (little-endian) | u8 type | body}, where length counts the
 * type byte and body. Type letters: uppercase from the client, lowercase from the gateway.
 */
public final class WireCodec {
    public static final int CREDENTIAL_BYTES = 16;
    public static final int MAX_FRAME = 0xFFFF;

    private WireCodec() {
    }

    /** Full frame, including the 2-byte length prefix. */
    public static byte[] encode(Wire m) {
        Canonical body = new Canonical(128);
        switch (m) {
            case Logon l -> {
                body.u8('L').i64(l.sessionId()).bytes(l.credentials(), 0, CREDENTIAL_BYTES).u8(l.resume().length);
                for (long p : l.resume()) {
                    body.i64(p);
                }
            }
            case Heartbeat h -> body.u8('H');
            case Logout o -> body.u8('O');
            case NewOrderMsg n -> body.u8('N').i64(n.clOrdId()).symbol(n.symbol()).u8(n.side().code())
                    .u8(n.type().code()).i64(n.qty()).i64(n.price());
            case CancelMsg c -> body.u8('X').i64(c.clOrdId()).i64(c.origClOrdId()).symbol(c.symbol());
            case ReplaceMsg r -> body.u8('R').i64(r.clOrdId()).i64(r.origClOrdId()).symbol(r.symbol())
                    .i64(r.newQty()).i64(r.newPrice());
            case LogonAck a -> body.u8('l').u8(a.shards());
            case LogonRejected j -> body.u8('z').u8(j.reason());
            case Report r -> {
                body.u8('r').u8(r.shard()).i64(r.offset());
                r.output().encode(body);
            }
            case Busy b -> body.u8('b').i64(b.clOrdId());
            case Wire.RiskRejected j -> body.u8('j').i64(j.clOrdId()).u8(j.reason());
            case Watermark w -> body.u8('w').u8(w.shard()).i64(w.offset());
        }
        if (body.length() > MAX_FRAME) {
            throw new IllegalArgumentException("frame too large: " + body.length());
        }
        return new Canonical(body.length() + 2).u16(body.length()).bytes(body.array(), 0, body.length()).toByteArray();
    }

    /** Decodes one frame body: {@code bytes[off..off+len)} starts at the type byte. */
    public static Wire decode(byte[] bytes, int off, int len) {
        CanonicalReader r = new CanonicalReader(bytes, off, len);
        int type = r.u8();
        Wire m = switch (type) {
            case 'L' -> {
                long session = r.i64();
                byte[] cred = new byte[CREDENTIAL_BYTES];
                r.bytes(cred);
                long[] resume = new long[r.u8()];
                for (int i = 0; i < resume.length; i++) {
                    resume[i] = r.i64();
                }
                yield new Logon(session, cred, resume);
            }
            case 'H' -> new Heartbeat();
            case 'O' -> new Logout();
            case 'N' -> new NewOrderMsg(r.i64(), r.symbol(), Side.fromCode(r.u8()), OrdType.fromCode(r.u8()),
                    r.i64(), r.i64());
            case 'X' -> new CancelMsg(r.i64(), r.i64(), r.symbol());
            case 'R' -> new ReplaceMsg(r.i64(), r.i64(), r.symbol(), r.i64(), r.i64());
            case 'l' -> new LogonAck(r.u8());
            case 'z' -> new LogonRejected(r.u8());
            case 'r' -> new Report(r.u8(), r.i64(), OutputCodec.decode(r));
            case 'b' -> new Busy(r.i64());
            case 'j' -> new Wire.RiskRejected(r.i64(), r.u8());
            case 'w' -> new Watermark(r.u8(), r.i64());
            default -> throw new IllegalArgumentException("unknown message type " + type);
        };
        if (r.remaining() != 0) {
            throw new IllegalArgumentException("trailing bytes in message " + (char) type);
        }
        return m;
    }

    public static Wire decode(byte[] body) {
        return decode(body, 0, body.length);
    }
}
