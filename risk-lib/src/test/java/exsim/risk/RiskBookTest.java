package exsim.risk;

import static exsim.core.model.Side.BUY;
import static exsim.core.model.Side.SELL;
import static org.junit.jupiter.api.Assertions.assertEquals;

import exsim.core.model.CancelReason;
import exsim.core.model.OrdType;
import exsim.core.model.Output;
import exsim.core.model.Reject;
import exsim.protocol.RiskLimits;
import exsim.risk.RiskBook.Decision;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Risk profile tests (plan 8.4): tight limits on synthetic flow. */
class RiskBookTest {
    private static final long ACCT = 7;
    private static final long PX = 1_000_000; // $100.00

    private RiskBook book(RiskLimits l) {
        RiskBook b = new RiskBook(RiskLimits.REPLAY_PROFILE);
        b.setLimits(ACCT, l);
        b.track(ACCT);
        return b;
    }

    private static Decision buy(RiskBook b, long cl, long qty) {
        return b.checkNewOrder(ACCT, cl, "AAA", BUY, OrdType.LIMIT, qty, PX);
    }

    @Test
    void enforcesOrderSizeAndNotional() {
        RiskBook b = book(new RiskLimits(500, 30_000, 100, 1_000_000, false));
        assertEquals(Decision.MAX_ORDER_QTY, buy(b, 1, 501));
        assertEquals(Decision.MAX_NOTIONAL, buy(b, 2, 301)); // 301 x $100 = $30,100
        assertEquals(Decision.OK, buy(b, 3, 300));
        assertEquals(Decision.OK, b.checkNewOrder(ACCT, 4, "AAA", BUY, OrdType.MARKET, 400, 0),
                "market orders have no price to value");
    }

    @Test
    void exposureIsCountedAtSendSoBurstsCannotOvershoot() {
        RiskBook b = book(new RiskLimits(1_000, 10_000_000, 100, 1_000, false));
        assertEquals(Decision.OK, buy(b, 1, 600));
        // No report yet: the first order is still in flight, but it already counts.
        assertEquals(Decision.MAX_POSITION, buy(b, 2, 500));
        assertEquals(Decision.OK, buy(b, 3, 400));
        assertEquals(1_000, b.exposure(ACCT, "AAA", BUY));
    }

    @Test
    void rejectsAndDuplicatesReleaseTheReservation() {
        RiskBook b = book(new RiskLimits(1_000, 10_000_000, 2, 1_000_000, false));
        buy(b, 1, 100);
        buy(b, 2, 100);
        assertEquals(Decision.MAX_OPEN_ORDERS, buy(b, 3, 100));
        b.onReport(ACCT, new Output.Rejected(ACCT, 1, Reject.HALTED));
        b.onReport(ACCT, new Output.DuplicateIgnored(ACCT, 2));
        assertEquals(0, b.openOrders(ACCT));
        assertEquals(0, b.exposure(ACCT, "AAA", BUY));
        assertEquals(Decision.OK, buy(b, 4, 100));
    }

    @Test
    void fillsMoveExposureIntoPositionAndCancelsReleaseTheRest() {
        RiskBook b = book(new RiskLimits(1_000, 10_000_000, 10, 250, false));
        buy(b, 1, 200);
        b.onReport(ACCT, new Output.Accepted(ACCT, 1, 99, "AAA", BUY, OrdType.LIMIT, 200, PX));
        b.onReport(ACCT, new Output.Fill(ACCT, 1, 99, "AAA", BUY, PX, 150, 50, false, 1));
        assertEquals(150, b.position(ACCT, "AAA"));
        assertEquals(50, b.exposure(ACCT, "AAA", BUY));
        assertEquals(Decision.MAX_POSITION, buy(b, 2, 51)); // 150 + 50 + 51 > 250
        b.onReport(ACCT, new Output.Cancelled(ACCT, 1, 3, 99, 50, CancelReason.REQUESTED));
        assertEquals(0, b.exposure(ACCT, "AAA", BUY));
        assertEquals(0, b.openOrders(ACCT));
        assertEquals(Decision.OK, buy(b, 4, 100));
    }

    @Test
    void sellSideLimitsShortPositions() {
        RiskBook b = book(new RiskLimits(1_000, 10_000_000, 10, 300, false));
        assertEquals(Decision.OK, b.checkNewOrder(ACCT, 1, "AAA", SELL, OrdType.LIMIT, 300, PX));
        assertEquals(Decision.MAX_POSITION, b.checkNewOrder(ACCT, 2, "AAA", SELL, OrdType.LIMIT, 1, PX));
        assertEquals(Decision.OK, b.checkNewOrder(ACCT, 3, "BBB", SELL, OrdType.LIMIT, 300, PX), "per symbol");
    }

    @Test
    void replacesAdjustExposure() {
        RiskBook b = book(new RiskLimits(1_000, 10_000_000, 10, 1_000_000, false));
        buy(b, 1, 200);
        b.onReport(ACCT, new Output.Accepted(ACCT, 1, 5, "AAA", BUY, OrdType.LIMIT, 200, PX));
        b.onReport(ACCT, new Output.Replaced(ACCT, 2, 1, 5, 80, PX, 80, true));
        assertEquals(80, b.exposure(ACCT, "AAA", BUY));
        assertEquals(Decision.MAX_ORDER_QTY, b.checkReplace(ACCT, 1_001));
    }

    @Test
    void blockedAccountRejectsNewRiskButNotCancels() {
        RiskBook b = book(RiskLimits.REPLAY_PROFILE.withBlocked(true));
        assertEquals(Decision.BLOCKED, buy(b, 1, 1));
        assertEquals(Decision.BLOCKED, b.checkReplace(ACCT, 1));
    }

    @Test
    void busyReleaseAndSeedFromSnapshot() {
        RiskBook b = book(new RiskLimits(1_000, 10_000_000, 10, 1_000, false));
        buy(b, 1, 500);
        b.release(ACCT, 1);
        assertEquals(0, b.exposure(ACCT, "AAA", BUY));
        b.seed(ACCT, Map.of("AAA", 700L), List.of(new RiskBook.OpenOrder(42, "AAA", BUY, 250)));
        assertEquals(700, b.position(ACCT, "AAA"));
        assertEquals(Decision.MAX_POSITION, buy(b, 2, 51));
        assertEquals(Decision.OK, buy(b, 3, 50));
    }
}
