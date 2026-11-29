package exsim.replayer;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Reads a Nasdaq TotalView-ITCH 5.0 file: a sequence of {@code u16 big-endian length |
 * message}. Field offsets follow the ITCH 5.0 specification; all integers are big-endian.
 */
final class ItchReader {

    @FunctionalInterface
    interface Handler {
        /** Returns false to stop reading. {@code msg[0]} is the message type. */
        boolean onMessage(byte[] msg, int len) throws IOException;
    }

    private ItchReader() {
    }

    static long read(Path file, Handler handler) throws IOException {
        try (InputStream raw = Files.newInputStream(file)) {
            return read(raw, handler);
        }
    }

    static long read(InputStream raw, Handler handler) throws IOException {
        long count = 0;
        byte[] msg = new byte[256];
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(raw, 1 << 22))) {
            while (true) {
                int len;
                try {
                    len = in.readUnsignedShort();
                } catch (EOFException e) {
                    return count;
                }
                if (len > msg.length) {
                    msg = new byte[len];
                }
                in.readFully(msg, 0, len);
                count++;
                if (!handler.onMessage(msg, len)) {
                    return count;
                }
            }
        }
    }

    // ---- Field helpers (common header: type 1, locate 2, tracking 2, timestamp 6) ----

    static int u16(byte[] b, int off) {
        return (b[off] & 0xFF) << 8 | (b[off + 1] & 0xFF);
    }

    static long u32(byte[] b, int off) {
        return (long) (b[off] & 0xFF) << 24 | (b[off + 1] & 0xFF) << 16 | (b[off + 2] & 0xFF) << 8 | (b[off + 3] & 0xFF);
    }

    static long u48(byte[] b, int off) {
        return (long) u16(b, off) << 32 | u32(b, off + 2);
    }

    static long u64(byte[] b, int off) {
        return u32(b, off) << 32 | u32(b, off + 4);
    }

    /** Nanoseconds since midnight. */
    static long timestamp(byte[] b) {
        return u48(b, 5);
    }

    static String symbol(byte[] b, int off) {
        int n = 8;
        while (n > 0 && b[off + n - 1] == ' ') {
            n--;
        }
        return new String(b, off, n, StandardCharsets.US_ASCII);
    }
}
