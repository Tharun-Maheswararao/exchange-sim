package exsim.protocol;

import exsim.core.codec.Canonical;
import exsim.core.codec.CanonicalReader;
import exsim.core.model.InputEvent;
import exsim.core.model.InputEvent.CancelOrder;
import exsim.core.model.InputEvent.EndOfDay;
import exsim.core.model.InputEvent.Halt;
import exsim.core.model.InputEvent.MassCancel;
import exsim.core.model.InputEvent.NewOrder;
import exsim.core.model.InputEvent.ReplaceOrder;
import exsim.core.model.InputEvent.Resume;
import exsim.core.model.OrdType;
import exsim.core.model.Side;

/** Value encoding of {@code orders} records. Layout in spec/digest.md, section 7. */
public final class EventCodec {
    private EventCodec() {
    }

    public static byte[] encode(InputEvent event) {
        Canonical w = new Canonical(64);
        switch (event) {
            case NewOrder o -> w.u8(1).i64(o.sessionId()).i64(o.clOrdId()).i64(o.account()).symbol(o.symbol())
                    .u8(o.side().code()).u8(o.type().code()).i64(o.qty()).i64(o.price());
            case CancelOrder c -> w.u8(2).i64(c.sessionId()).i64(c.clOrdId()).i64(c.origClOrdId());
            case ReplaceOrder r -> w.u8(3).i64(r.sessionId()).i64(r.clOrdId()).i64(r.origClOrdId())
                    .i64(r.newQty()).i64(r.newPrice());
            case MassCancel m -> w.u8(10).u8(m.scope().ordinal() + 1).i64(m.id());
            case Halt h -> w.u8(11).symbol(h.symbol());
            case Resume r -> w.u8(12).symbol(r.symbol());
            case EndOfDay e -> w.u8(13);
        }
        return w.toByteArray();
    }

    public static InputEvent decode(byte[] value) {
        CanonicalReader r = new CanonicalReader(value);
        int tag = r.u8();
        InputEvent event = switch (tag) {
            case 1 -> new NewOrder(r.i64(), r.i64(), r.i64(), r.symbol(), Side.fromCode(r.u8()),
                    OrdType.fromCode(r.u8()), r.i64(), r.i64());
            case 2 -> new CancelOrder(r.i64(), r.i64(), r.i64());
            case 3 -> new ReplaceOrder(r.i64(), r.i64(), r.i64(), r.i64(), r.i64());
            case 10 -> new MassCancel(scope(r.u8()), r.i64());
            case 11 -> new Halt(r.symbol());
            case 12 -> new Resume(r.symbol());
            case 13 -> new EndOfDay();
            default -> throw new IllegalArgumentException("unknown event tag " + tag);
        };
        if (r.remaining() != 0) {
            throw new IllegalArgumentException("trailing bytes in event tag " + tag);
        }
        return event;
    }

    private static MassCancel.Scope scope(int code) {
        MassCancel.Scope[] all = MassCancel.Scope.values();
        if (code < 1 || code > all.length) {
            throw new IllegalArgumentException("bad scope code " + code);
        }
        return all[code - 1];
    }
}
