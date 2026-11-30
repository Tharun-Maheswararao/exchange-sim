package exsim.protocol;

import exsim.core.model.OrdType;
import exsim.core.model.Output;
import exsim.core.model.Side;

/** Order entry messages between a client and a gateway (spec/protocol.md). */
public sealed interface Wire {

    /** No resume position for a shard: start live at the current end. */
    long NO_POSITION = -1;

    // ---- Client to gateway -------------------------------------------------------

    /** {@code resume[s]} = next exec-reports offset wanted on shard s (0 = from the start), or NO_POSITION. */
    record Logon(long sessionId, byte[] credentials, long[] resume) implements Wire {
        public Logon {
            if (credentials.length != WireCodec.CREDENTIAL_BYTES) {
                throw new IllegalArgumentException("credentials must be 16 bytes");
            }
        }
    }

    record Heartbeat() implements Wire {
    }

    record Logout() implements Wire {
    }

    record NewOrderMsg(long clOrdId, String symbol, Side side, OrdType type, long qty, long price) implements Wire {
    }

    /** The symbol routes the cancel to the shard that holds the original order. */
    record CancelMsg(long clOrdId, long origClOrdId, String symbol) implements Wire {
    }

    record ReplaceMsg(long clOrdId, long origClOrdId, String symbol, long newQty, long newPrice) implements Wire {
    }

    // ---- Gateway to client -------------------------------------------------------

    record LogonAck(int shards) implements Wire {
    }

    record LogonRejected(int reason) implements Wire {
        public static final int ALREADY_CONNECTED = 1;
        public static final int BAD_LOGON = 2;
        public static final int OWNED_ELSEWHERE = 3;
    }

    /** An engine output from {@code exec-reports} partition {@code shard} at {@code offset}. */
    record Report(int shard, long offset, Output output) implements Wire {
    }

    /** The order never reached the log; retry with a new clOrdId. */
    record Busy(long clOrdId) implements Wire {
    }

    /** Rejected by the gateway's pre-trade risk check; the order never reached the log. */
    record RiskRejected(long clOrdId, int reason) implements Wire {
        public static final int MAX_ORDER_QTY = 1;
        public static final int MAX_NOTIONAL = 2;
        public static final int MAX_OPEN_ORDERS = 3;
        public static final int MAX_POSITION = 4;
        public static final int BLOCKED = 5;
    }

    /** Everything up to and including {@code offset} on {@code shard} has been delivered. */
    record Watermark(int shard, long offset) implements Wire {
    }
}
