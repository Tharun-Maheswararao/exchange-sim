package exsim.gateway;

/** Delivers exec reports to logged-on sessions. */
interface Delivery {

    /** Starts delivery, first replaying each shard's reports from its resume offset. */
    void attach(Session session, long[] resume);

    void detach(Session session);
}
