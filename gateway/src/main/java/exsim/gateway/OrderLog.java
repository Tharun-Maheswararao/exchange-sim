package exsim.gateway;

/** Appends encoded client messages to the {@code orders} log. */
interface OrderLog extends AutoCloseable {

    /** Thrown when the log cannot accept the record without blocking the I/O thread. */
    final class BusyException extends RuntimeException {
        BusyException(Throwable cause) {
            super("order log is busy", cause, false, false);
        }
    }

    /**
     * Appends asynchronously. Calls for one session must come from one thread, in order:
     * the duplicate check in the engine relies on per-session order within a partition.
     *
     * @param onFailure run if the append fails after it was accepted (outcome unknown)
     * @throws BusyException if the record was not accepted; it never reached the log
     */
    void append(int shard, long sessionId, byte[] value, long gatewayNs, Runnable onFailure);

    @Override
    default void close() {
    }
}
