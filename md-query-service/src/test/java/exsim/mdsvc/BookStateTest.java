package exsim.mdsvc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import exsim.core.MatchingEngine;
import exsim.core.model.InputEvent;
import exsim.core.model.InputEvent.CancelOrder;
import exsim.core.model.InputEvent.EndOfDay;
import exsim.core.model.InputEvent.Halt;
import exsim.core.model.InputEvent.NewOrder;
import exsim.core.model.InputEvent.ReplaceOrder;
import exsim.core.model.OrdType;
import exsim.core.model.Output;
import exsim.core.model.Side;
import exsim.protocol.OutputCodec;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

class BookStateTest {

    /** A feed consumer rebuilding books from market data alone must match the engine's digests. */
    @Test
    void rebuiltBooksMatchTheEngineDigestAtEndOfDay() {
        MatchingEngine engine = new MatchingEngine(0);
        BookState books = new BookState();
        Random rnd = new Random(7);
        String[] syms = {"AAA", "BBB", "CCC"};
        List<InputEvent> events = new ArrayList<>();
        long cl = 0;
        for (int i = 0; i < 20_000; i++) {
            long session = 1 + rnd.nextInt(5);
            String sym = syms[rnd.nextInt(3)];
            int r = rnd.nextInt(10);
            if (r < 6) {
                events.add(new NewOrder(session, ++cl, session, sym, rnd.nextBoolean() ? Side.BUY : Side.SELL,
                        rnd.nextInt(10) == 0 ? OrdType.IOC : OrdType.LIMIT, 1 + rnd.nextInt(300),
                        1_000_000 + (rnd.nextInt(21) - 10) * 100L));
            } else if (r < 8) {
                events.add(new CancelOrder(session, ++cl, Math.max(1, cl - rnd.nextInt(50))));
            } else if (r < 9) {
                events.add(new ReplaceOrder(session, ++cl, Math.max(1, cl - rnd.nextInt(50)), 1 + rnd.nextInt(300),
                        1_000_000 + (rnd.nextInt(21) - 10) * 100L));
            } else if (rnd.nextInt(50) == 0) {
                events.add(new Halt(sym));
            }
        }
        events.add(new EndOfDay());
        long offset = 0;
        for (InputEvent e : events) {
            for (Output o : engine.apply(offset, e)) {
                if (OutputCodec.isMarketData(o)) {
                    books.apply(o, offset, 0);
                }
            }
            offset++;
        }
        assertTrue(books.digestMatches() >= 1, "digests compared");
        assertEquals(0, books.digestMismatches());
        assertEquals(0, books.orderCount(), "EndOfDay deletes every resting order");
    }

    @Test
    void framesHaveItchLengthsAndSnapshotsRoundTrip() {
        assertEquals(2 + 36, FeedCodec.add(1, 0, 5, Side.BUY, 10, "AAPL", 1_234_500).length);
        assertEquals(2 + 31, FeedCodec.executed(1, 0, 5, 10, 99).length);
        assertEquals(2 + 23, FeedCodec.cancel(1, 0, 5, 3).length);
        assertEquals(2 + 19, FeedCodec.delete(1, 0, 5).length);
        assertEquals(2 + 25, FeedCodec.trading(1, 0, "AAPL", true).length);
        assertEquals(2 + 39, FeedCodec.directory(1, 0, "AAPL").length);

        BookState a = new BookState();
        a.apply(new Output.MdAdd("AAA", 1, 11, Side.BUY, 1_000_000, 50), 0, 0);
        a.apply(new Output.MdAdd("AAA", 2, 12, Side.SELL, 1_000_100, 70), 1, 0);
        BookState b = new BookState();
        b.restore(a.encode());
        assertArrayEquals(a.encode(), b.encode());
        assertEquals(2, b.orderCount());
        assertEquals(5, b.snapshotFrames(0).size(), "snapshot start, directory, two adds, snapshot end");
    }
}
