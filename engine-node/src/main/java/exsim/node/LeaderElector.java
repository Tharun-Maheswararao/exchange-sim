package exsim.node;

/**
 * Decides who should be primary. Correctness never depends on it being perfect: two nodes
 * may briefly both believe they hold the lease, but Kafka fencing lets only the newest
 * producer commit.
 */
public interface LeaderElector extends AutoCloseable {

    /** Acquires the lease if free or expired, or renews it if already held. */
    boolean tryAcquire();

    /** True while the last successful acquire or renewal is still locally valid. */
    boolean held();

    /** Gives the lease up so another node can take it at once. */
    void release();

    @Override
    void close();
}
