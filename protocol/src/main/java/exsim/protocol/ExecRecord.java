package exsim.protocol;

import exsim.core.codec.Canonical;
import exsim.core.codec.CanonicalReader;
import exsim.core.model.Output;

/**
 * Value of an {@code exec-reports} or {@code md-updates} record. Every record starts with
 * the {@code orders} offset that produced it, so a standby can trim its buffer and a
 * verifier can line records up with input events.
 */
public sealed interface ExecRecord {
    int CHECKPOINT_TAG = 40;

    long srcOffset();

    byte[] encode();

    /** One engine output produced by input offset {@code srcOffset}. */
    record Report(long srcOffset, Output output) implements ExecRecord {
        @Override
        public byte[] encode() {
            Canonical w = new Canonical(104);
            w.i64(srcOffset);
            output.encode(w);
            return w.toByteArray();
        }
    }

    /** Last record of every primary transaction: chain value after {@code srcOffset}. */
    record Checkpoint(long srcOffset, long chain) implements ExecRecord {
        @Override
        public byte[] encode() {
            return new Canonical(17).i64(srcOffset).u8(CHECKPOINT_TAG).i64(chain).toByteArray();
        }
    }

    static ExecRecord decode(byte[] value) {
        CanonicalReader r = new CanonicalReader(value);
        long src = r.i64();
        if (value.length > 8 && (value[8] & 0xFF) == CHECKPOINT_TAG) {
            r.u8();
            long chain = r.i64();
            if (r.remaining() != 0) {
                throw new IllegalArgumentException("trailing bytes after checkpoint");
            }
            return new Checkpoint(src, chain);
        }
        Output o = OutputCodec.decode(r);
        if (r.remaining() != 0) {
            throw new IllegalArgumentException("trailing bytes after report");
        }
        return new Report(src, o);
    }
}
