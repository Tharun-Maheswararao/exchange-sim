package exsim.protocol;

/** Kafka topic and header names shared by every service. */
public final class Topics {
    public static final String ORDERS = "orders";
    public static final String EXEC_REPORTS = "exec-reports";
    public static final String MD_UPDATES = "md-updates";
    /** Compacted, key = account: per-account limits and the kill-switch flag. */
    public static final String RISK_LIMITS = "risk-limits";

    /** Gateway receive time, epoch nanoseconds. Telemetry only: never hashed. */
    public static final String HDR_GATEWAY_NS = "gw-ns";
    /** Engine publish time, epoch nanoseconds. Telemetry only: never hashed. */
    public static final String HDR_ENGINE_NS = "eng-ns";
    /** Time the engine polled the order's batch from Kafka, epoch nanoseconds. Telemetry only. */
    public static final String HDR_POLL_NS = "poll-ns";

    private Topics() {
    }
}
