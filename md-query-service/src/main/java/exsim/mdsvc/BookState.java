package exsim.mdsvc;

import exsim.core.codec.Canonical;
import exsim.core.codec.CanonicalReader;
import exsim.core.model.Output;
import exsim.core.model.Output.BookDigest;
import exsim.core.model.Output.MdAdd;
import exsim.core.model.Output.MdDelete;
import exsim.core.model.Output.MdExecute;
import exsim.core.model.Output.MdHalt;
import exsim.core.model.Output.MdReduce;
import exsim.core.model.Side;
import exsim.core.model.SymbolDigest;
import exsim.core.state.BookDigests;
import exsim.core.state.OrderView;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Order-level books rebuilt purely from {@code md-updates}, the way a feed consumer would.
 * Arrival order within a price level is kept by a running sequence, which matches engine
 * priority (an order that loses priority is deleted and re-added). At EndOfDay the service
 * checks its own per-symbol digests against the engine's.
 *
 * <p>Methods are synchronized: the book keeper thread applies updates; REST reads.
 */
final class BookState {

    static final class Order {
        final long id;
        final Side side;
        final long price;
        final long arrival;
        long qty;

        Order(long id, Side side, long price, long qty, long arrival) {
            this.id = id;
            this.side = side;
            this.price = price;
            this.qty = qty;
            this.arrival = arrival;
        }
    }

    static final class SymbolBook {
        final String symbol;
        final int locate;
        boolean halted;
        final LinkedHashMap<Long, Order> orders = new LinkedHashMap<>();

        SymbolBook(String symbol, int locate) {
            this.symbol = symbol;
            this.locate = locate;
        }
    }

    private final TreeMap<String, SymbolBook> books = new TreeMap<>();
    private long arrivals;
    private long digestMatches;
    private long digestMismatches;

    private SymbolBook book(String symbol, List<byte[]> frames, long ts) {
        SymbolBook b = books.get(symbol);
        if (b == null) {
            b = new SymbolBook(symbol, books.size() + 1);
            books.put(symbol, b);
            frames.add(FeedCodec.directory(b.locate, ts, symbol));
        }
        return b;
    }

    /** Applies one engine output and returns the feed frames it produces. */
    synchronized List<byte[]> apply(Output o, long srcOffset, long ts) {
        List<byte[]> frames = new ArrayList<>(2);
        switch (o) {
            case MdAdd a -> {
                SymbolBook b = book(a.symbol(), frames, ts);
                b.orders.put(a.orderId(), new Order(a.orderId(), a.side(), a.price(), a.qty(), ++arrivals));
                frames.add(FeedCodec.add(b.locate, ts, a.orderId(), a.side(), a.qty(), a.symbol(), a.price()));
            }
            case MdExecute e -> {
                SymbolBook b = book(e.symbol(), frames, ts);
                Order ord = b.orders.get(e.orderId());
                if (ord != null) {
                    ord.qty -= e.qty();
                    if (ord.qty <= 0) {
                        b.orders.remove(e.orderId());
                    }
                }
                frames.add(FeedCodec.executed(b.locate, ts, e.orderId(), e.qty(), (srcOffset << 8) | e.matchSeq()));
            }
            case MdReduce r -> {
                SymbolBook b = book(r.symbol(), frames, ts);
                Order ord = b.orders.get(r.orderId());
                long cancelled = ord == null ? 0 : ord.qty - r.newQty();
                if (ord != null) {
                    ord.qty = r.newQty();
                }
                frames.add(FeedCodec.cancel(b.locate, ts, r.orderId(), Math.max(0, cancelled)));
            }
            case MdDelete d -> {
                SymbolBook b = book(d.symbol(), frames, ts);
                b.orders.remove(d.orderId());
                frames.add(FeedCodec.delete(b.locate, ts, d.orderId()));
            }
            case MdHalt h -> {
                SymbolBook b = book(h.symbol(), frames, ts);
                b.halted = h.halted();
                frames.add(FeedCodec.trading(b.locate, ts, h.symbol(), h.halted()));
            }
            case BookDigest bd -> {
                for (SymbolDigest sd : bd.symbols()) {
                    SymbolBook b = book(sd.symbol(), frames, ts);
                    if (digest(b) == sd.digest()) {
                        digestMatches++;
                    } else {
                        digestMismatches++;
                    }
                    frames.add(FeedCodec.digest(b.locate, ts, sd.symbol(), sd.digest()));
                }
                frames.add(FeedCodec.system(ts, FeedCodec.END_OF_DAY));
            }
            default -> {
                // exec-only outputs never appear on md-updates
            }
        }
        return frames;
    }

    /** Orders of one book in canonical order: BUY then SELL, best price first, then arrival. */
    private static List<Order> canonical(SymbolBook b) {
        List<Order> list = new ArrayList<>(b.orders.values());
        list.sort(Comparator.<Order>comparingInt(o -> o.side == Side.BUY ? 0 : 1)
                .thenComparing((x, y) -> x.side == Side.BUY ? Long.compare(y.price, x.price) : Long.compare(x.price, y.price))
                .thenComparingLong(o -> o.arrival));
        return list;
    }

    private static long digest(SymbolBook b) {
        List<OrderView> views = new ArrayList<>();
        for (Order o : canonical(b)) {
            views.add(new OrderView(b.symbol, o.side, o.price, o.arrival, o.id, 0, 0, 0, o.qty, 0));
        }
        return BookDigests.symbolDigest(b.symbol, views);
    }

    /** Full snapshot as feed frames: directory, trading state, then every order. */
    synchronized List<byte[]> snapshotFrames(long ts) {
        List<byte[]> frames = new ArrayList<>();
        frames.add(FeedCodec.system(ts, FeedCodec.SNAPSHOT_START));
        for (SymbolBook b : books.values()) {
            frames.add(FeedCodec.directory(b.locate, ts, b.symbol));
            if (b.halted) {
                frames.add(FeedCodec.trading(b.locate, ts, b.symbol, true));
            }
            for (Order o : canonical(b)) {
                frames.add(FeedCodec.add(b.locate, ts, o.id, o.side, o.qty, b.symbol, o.price));
            }
        }
        frames.add(FeedCodec.system(ts, FeedCodec.SNAPSHOT_END));
        return frames;
    }

    /** Top levels for REST: price → [total qty, order count]. */
    synchronized Map<String, Object> levels(String symbol, int depth) {
        SymbolBook b = books.get(symbol);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("symbol", symbol);
        if (b == null) {
            return out;
        }
        out.put("halted", b.halted);
        for (Side side : Side.values()) {
            Comparator<Long> order = side == Side.BUY ? Comparator.reverseOrder() : Comparator.naturalOrder();
            TreeMap<Long, long[]> lv = new TreeMap<>(order);
            for (Order o : b.orders.values()) {
                if (o.side == side) {
                    long[] l = lv.computeIfAbsent(o.price, p -> new long[2]);
                    l[0] += o.qty;
                    l[1]++;
                }
            }
            List<long[]> rows = new ArrayList<>();
            lv.entrySet().stream().limit(depth).forEach(e -> rows.add(new long[] {e.getKey(), e.getValue()[0],
                    e.getValue()[1]}));
            out.put(side == Side.BUY ? "bids" : "asks", rows);
        }
        return out;
    }

    synchronized long digestMatches() {
        return digestMatches;
    }

    synchronized long digestMismatches() {
        return digestMismatches;
    }

    synchronized int orderCount() {
        return books.values().stream().mapToInt(b -> b.orders.size()).sum();
    }

    // ---- Persistence ----------------------------------------------------------------------

    synchronized byte[] encode() {
        Canonical w = new Canonical(1 << 16);
        w.i64(arrivals).i32(books.size());
        for (SymbolBook b : books.values()) {
            w.symbol(b.symbol).i32(b.locate).bool(b.halted).i32(b.orders.size());
            for (Order o : b.orders.values()) {
                w.i64(o.id).u8(o.side.code()).i64(o.price).i64(o.qty).i64(o.arrival);
            }
        }
        return w.toByteArray();
    }

    synchronized void restore(byte[] bytes) {
        CanonicalReader r = new CanonicalReader(bytes);
        books.clear();
        arrivals = r.i64();
        int n = r.i32();
        for (int i = 0; i < n; i++) {
            SymbolBook b = new SymbolBook(r.symbol(), r.i32());
            b.halted = r.bool();
            int orders = r.i32();
            for (int j = 0; j < orders; j++) {
                Order o = new Order(r.i64(), Side.fromCode(r.u8()), r.i64(), r.i64(), 0);
                long arrival = r.i64();
                b.orders.put(o.id, new Order(o.id, o.side, o.price, o.qty, arrival));
            }
            books.put(b.symbol, b);
        }
    }
}
