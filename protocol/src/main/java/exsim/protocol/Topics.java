package exsim.protocol;

/** Kafka topic and header names shared by every service. */
public final class Topics {
    public static final String ORDERS = "orders";
    public static final String EXEC_REPORTS = "exec-reports";
    public static final String MD_UPDATES = "md-updates";

    /** Gateway receive time, epoch nanoseconds. Telemetry only: never hashed. */
    public static final String HDR_GATEWAY_NS = "gw-ns";
    /** Engine publish time, epoch nanoseconds. Telemetry only: never hashed. */
    public static final String HDR_ENGINE_NS = "eng-ns";

    private Topics() {
    }
}
