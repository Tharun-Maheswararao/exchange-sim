package exsim.gateway;

/** Delivers exec reports to logged-on sessions. */
interface Delivery {

    /**
     * Starts delivery, first replaying each shard's reports from its resume offset. If
     * {@code riskSeed} is given, the account's risk state was just seeded from the risk
     * service and must catch up from the snapshot's offsets before live reports apply.
     */
    void attach(Session session, long[] resume, RiskSnapshotClient.Snapshot riskSeed);

    void detach(Session session);
}
