package exsim.protocol;

import exsim.core.codec.Canonical;
import exsim.core.codec.CanonicalReader;
import exsim.core.model.CancelReason;
import exsim.core.model.OrdType;
import exsim.core.model.Output;
import exsim.core.model.Output.Accepted;
import exsim.core.model.Output.BookDigest;
import exsim.core.model.Output.CancelRejected;
import exsim.core.model.Output.Cancelled;
import exsim.core.model.Output.DuplicateIgnored;
import exsim.core.model.Output.Fill;
import exsim.core.model.Output.MdAdd;
import exsim.core.model.Output.MdDelete;
import exsim.core.model.Output.MdExecute;
import exsim.core.model.Output.MdHalt;
import exsim.core.model.Output.MdReduce;
import exsim.core.model.Output.Rejected;
import exsim.core.model.Output.Replaced;
import exsim.core.model.Reject;
import exsim.core.model.Side;
import exsim.core.model.SymbolDigest;
import java.util.ArrayList;
import java.util.List;

/** Decodes the canonical {@link Output} encoding (spec/digest.md, section 2). */
public final class OutputCodec {
    private OutputCodec() {
    }

    public static byte[] encode(Output o) {
        Canonical w = new Canonical(96);
        o.encode(w);
        return w.toByteArray();
    }

    public static Output decode(CanonicalReader r) {
        int tag = r.u8();
        return switch (tag) {
            case 1 -> new Accepted(r.i64(), r.i64(), r.i64(), r.symbol(), Side.fromCode(r.u8()),
                    OrdType.fromCode(r.u8()), r.i64(), r.i64());
            case 2 -> new Rejected(r.i64(), r.i64(), Reject.fromCode(r.u8()));
            case 3 -> new Fill(r.i64(), r.i64(), r.i64(), r.symbol(), Side.fromCode(r.u8()), r.i64(), r.i64(),
                    r.i64(), r.bool(), r.i32());
            case 4 -> new Cancelled(r.i64(), r.i64(), r.i64(), r.i64(), r.i64(), CancelReason.fromCode(r.u8()));
            case 5 -> new Replaced(r.i64(), r.i64(), r.i64(), r.i64(), r.i64(), r.i64(), r.i64(), r.bool());
            case 6 -> new CancelRejected(r.i64(), r.i64(), r.i64(), Reject.fromCode(r.u8()));
            case 7 -> new DuplicateIgnored(r.i64(), r.i64());
            case 20 -> new MdAdd(r.symbol(), r.i64(), r.i64(), Side.fromCode(r.u8()), r.i64(), r.i64());
            case 21 -> new MdExecute(r.symbol(), r.i64(), r.i64(), r.i64(), r.i64(), r.i32());
            case 22 -> new MdReduce(r.symbol(), r.i64(), r.i64(), r.i64());
            case 23 -> new MdDelete(r.symbol(), r.i64(), r.i64());
            case 24 -> new MdHalt(r.symbol(), r.i64(), r.bool());
            case 30 -> {
                int n = r.i32();
                if (n < 0) {
                    throw new IllegalArgumentException("negative digest count");
                }
                List<SymbolDigest> digests = new ArrayList<>(n);
                for (int i = 0; i < n; i++) {
                    digests.add(new SymbolDigest(r.symbol(), r.i64()));
                }
                yield new BookDigest(digests, r.i64());
            }
            default -> throw new IllegalArgumentException("unknown output tag " + tag);
        };
    }

    public static Output decode(byte[] bytes) {
        CanonicalReader r = new CanonicalReader(bytes);
        Output o = decode(r);
        if (r.remaining() != 0) {
            throw new IllegalArgumentException("trailing bytes after output");
        }
        return o;
    }

    /** Session an exec report belongs to, or -1 for market data and digests. */
    public static long sessionOf(Output o) {
        return switch (o) {
            case Accepted a -> a.sessionId();
            case Rejected a -> a.sessionId();
            case Fill a -> a.sessionId();
            case Cancelled a -> a.sessionId();
            case Replaced a -> a.sessionId();
            case CancelRejected a -> a.sessionId();
            case DuplicateIgnored a -> a.sessionId();
            default -> -1;
        };
    }

    /** True for outputs that go to {@code md-updates}. BookDigest goes to both topics. */
    public static boolean isMarketData(Output o) {
        return o instanceof MdAdd || o instanceof MdExecute || o instanceof MdReduce || o instanceof MdDelete
                || o instanceof MdHalt || o instanceof BookDigest;
    }

    /** True for outputs that go to {@code exec-reports}. */
    public static boolean isExecReport(Output o) {
        return sessionOf(o) >= 0 || o instanceof BookDigest;
    }
}
